#!/usr/bin/env python3
# telegram_toobit_futures_alert_bot.py
# Python 3.10+

import asyncio
import os
from datetime import datetime, timezone
from typing import Dict, List, Optional
from decimal import Decimal, InvalidOperation, getcontext

import aiosqlite
import aiohttp
from aiohttp import ClientResponseError
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes

# -------------------- Настройки --------------------
BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "8249679332:AAGSU2OXT-isYKemcfUxo4l5ym6r8nHghzM")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "60"))     # как часто проверяем цены (сек)
DB_PATH = os.getenv("DB_PATH", "alerts.db")
USER_AGENT = "ToobitFuturesAlertBot/1.7 (+https://t.me)"
TOOBIT_BASE = os.getenv("TOOBIT_BASE", "https://api.toobit.com")
QUOTE_ASSET = os.getenv("QUOTE_ASSET", "USDT").upper()    # чем дополнять односимвольные тикеры: BTC -> BTCUSDT

# Точность Decimal
getcontext().prec = 28

# -------------------- БД --------------------
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    chat_id INTEGER NOT NULL,
    symbol TEXT NOT NULL,
    target REAL NOT NULL,
    direction TEXT NOT NULL CHECK(direction IN ('above','below')),
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alerts_symbol ON alerts(symbol);
CREATE INDEX IF NOT EXISTS idx_alerts_user ON alerts(user_id);
"""

async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executescript(SCHEMA_SQL)
        await db.commit()

# -------------------- Утилиты чисел --------------------
def parse_decimal(s: str) -> Decimal:
    s = s.strip().replace(",", ".")
    try:
        return Decimal(s)
    except InvalidOperation:
        raise ValueError("bad_decimal")

def fmt_num(x: Decimal | float, max_places: int = 8) -> str:
    d = Decimal(str(x)) if isinstance(x, float) else x
    quant = Decimal("1." + "0" * max_places)
    s = str(d.quantize(quant).normalize())
    if "E" in s or "e" in s:
        s = f"{d:.{max_places}f}".rstrip("0").rstrip(".")
    if s == "-0":
        s = "0"
    return s

# -------------------- Направление: лонг/шорт ↔ above/below --------------------
LONG_TOKENS = {"лонг", "long", "above"}
SHORT_TOKENS = {"шорт", "short", "below"}

def word_to_dir(token: str) -> Optional[str]:
    t = token.lower()
    if t in LONG_TOKENS:
        return "above"
    if t in SHORT_TOKENS:
        return "below"
    return None

def dir_to_word(direction: str) -> str:
    return "лонг" if direction == "above" else "шорт"

def dir_symbol(direction: str) -> str:
    return "≥" if direction == "above" else "≤"

# -------------------- Toobit клиент --------------------
def normalize_toobit_symbol(user_input: str) -> List[str]:
    """
    Кандидаты символов Toobit Futures:
      - если 'BTC-SWAP-USDT' или похожее -> берём как есть
      - если 'BTCUSDT' или 'BTC-USDT' -> пробуем популярные форматы перпетуалов
      - если просто 'BTC' -> дополняем 'BTC'+QUOTE_ASSET -> 'BTCUSDT' и дальше как выше
    """
    s = user_input.strip().upper().replace(" ", "")
    s = s.replace("_", "-")
    # если просто базовый актив без суффикса котировки -> дополняем
    if "-" not in s and not s.endswith(QUOTE_ASSET):
        s = f"{s}{QUOTE_ASSET}"

    cands: List[str] = []
    if "-" in s:
        cands.append(s)
        # иногда перестановка сегментов помогает
        if s.endswith(f"-{QUOTE_ASSET}"):
            base = s.split("-", 1)[0]
            cands.append(f"{base}-USDT-SWAP".replace("USDT", QUOTE_ASSET))
    else:
        # 'BTCUSDT' → базовое имя
        if s.endswith(QUOTE_ASSET):
            base = s[: -len(QUOTE_ASSET)]
            cands.append(f"{base}-SWAP-{QUOTE_ASSET}")   # основной кандидат перпетуала
            cands.append(f"{base}-{QUOTE_ASSET}-SWAP")   # запасной
        cands.append(s)  # иногда API принимает без дефисов
        # вариант с дефисом посередине
        if s.endswith(QUOTE_ASSET) and len(s) > len(QUOTE_ASSET):
            base2 = s[: -len(QUOTE_ASSET)]
            cands.append(f"{base2}-{QUOTE_ASSET}")

    # уникализируем
    out, seen = [], set()
    for x in cands:
        if x not in seen:
            out.append(x)
            seen.add(x)
    return out

class ToobitClient:
    def __init__(self, base_url: str = TOOBIT_BASE, user_agent: str = USER_AGENT):
        self.base = base_url.rstrip("/")
        self.headers = {"User-Agent": user_agent}

    async def _get_json(self, session: aiohttp.ClientSession, path: str, params: Dict[str, str]) -> Optional[dict]:
        url = f"{self.base}{path}"
        try:
            async with session.get(url, params=params, headers=self.headers, timeout=20) as r:
                if r.status in (400, 404, 422):
                    return None
                r.raise_for_status()
                try:
                    return await r.json()
                except Exception:
                    return None
        except ClientResponseError:
            return None
        except Exception:
            return None

    async def fetch_mark_price_once(self, session: aiohttp.ClientSession, symbol_candidate: str) -> Optional[Decimal]:
        # 1) Mark Price: symbolId
        data = await self._get_json(session, "/quote/v1/markPrice", {"symbolId": symbol_candidate})
        if data and "price" in data:
            try:
                return Decimal(str(data["price"]))
            except Exception:
                pass

        # 2) Mark Price: symbol
        data = await self._get_json(session, "/quote/v1/markPrice", {"symbol": symbol_candidate})
        if data and "price" in data:
            try:
                return Decimal(str(data["price"]))
            except Exception:
                pass

        # 3) 24h ticker: symbolId
        data = await self._get_json(session, "/quote/v1/ticker/24hr", {"symbolId": symbol_candidate})
        if isinstance(data, dict):
            for k in ("markPrice", "lastPrice", "price"):
                if k in data:
                    try:
                        return Decimal(str(data[k]))
                    except Exception:
                        pass

        # 4) 24h ticker: symbol
        data = await self._get_json(session, "/quote/v1/ticker/24hr", {"symbol": symbol_candidate})
        if isinstance(data, dict):
            for k in ("markPrice", "lastPrice", "price"):
                if k in data:
                    try:
                        return Decimal(str(data[k]))
                    except Exception:
                        pass

        # 5) Символьный прайс (если поддерживается)
        data = await self._get_json(session, "/quote/v1/ticker/price", {"symbolId": symbol_candidate})
        if isinstance(data, dict):
            for k in ("price", "lastPrice", "markPrice"):
                if k in data:
                    try:
                        return Decimal(str(data[k]))
                    except Exception:
                        pass

        data = await self._get_json(session, "/quote/v1/ticker/price", {"symbol": symbol_candidate})
        if isinstance(data, dict):
            for k in ("price", "lastPrice", "markPrice"):
                if k in data:
                    try:
                        return Decimal(str(data[k]))
                    except Exception:
                        pass

        return None

    async def futures_price(self, session: aiohttp.ClientSession, user_symbol: str) -> Optional[Decimal]:
        for cand in normalize_toobit_symbol(user_symbol):
            p = await self.fetch_mark_price_once(session, cand)
            if isinstance(p, Decimal):
                return p
        return None

toobit = ToobitClient()

# -------------------- Команды Telegram --------------------
HELP_TEXT = (
    "\nКоманды:\n"
    f"/alert <SYMBOL> <PRICE> [лонг|шорт]\n"
    f"или: /alert <SYMBOL> [лонг|шорт] <PRICE>\n"
    f"Примеры: /alert BTC 0.009 лонг   или   /alert AI16Z шорт 0.0919\n"
    f"/list — список ваших алертов\n"
    f"/remove <ID> — удалить алерт\n"
    f"/price <SYMBOL> — текущий (mark) для диагностики\n"
)

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Привет! Я присылаю уведомления по фьючерсам Toobit (mark price)."
        + HELP_TEXT
    )

async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(HELP_TEXT)

async def cmd_price(update: Update, context: ContextTypes.DEFAULT_TYPE):
    parts = update.message.text.split()
    if len(parts) < 2:
        return await update.message.reply_text("Формат: /price SYMBOL\nНапр.: /price BTC  (авто → BTCUSDT)")
    symbol = parts[1].upper().strip()
    async with aiohttp.ClientSession() as session:
        price = await toobit.futures_price(session, symbol)
    if price is None:
        return await update.message.reply_text("Не смог получить цену. Проверь символ (BTC, BTCUSDT, BTC-SWAP-USDT)")
    await update.message.reply_text(f"{normalize_toobit_symbol(symbol)[0]}: mark ≈ {fmt_num(price)} {QUOTE_ASSET}")

def parse_alert_args(parts: List[str]) -> Optional[tuple]:
    """
    Поддерживает оба порядка:
      /alert SYMBOL PRICE [лонг|шорт]
      /alert SYMBOL [лонг|шорт] PRICE
    Возвращает (symbol_raw:str, target:Decimal, direction:str) или None при ошибке.
    direction внутри: 'above' для лонга, 'below' для шорта.
    """
    if len(parts) < 3:
        return None

    symbol_raw = parts[1].upper().strip()
    direction = None
    target_dec = None

    for tok in parts[2:]:
        # сначала пробуем распознать направление (лонг/шорт/long/short/above/below)
        d = word_to_dir(tok)
        if d and direction is None:
            direction = d
            continue
        # затем пытаемся распарсить цену
        if target_dec is None:
            try:
                target_dec = parse_decimal(tok)
                continue
            except ValueError:
                pass

    if target_dec is None:
        return None
    if direction is None:
        direction = "above"  # по умолчанию лонг

    return (symbol_raw, target_dec, direction)

async def cmd_alert(update: Update, context: ContextTypes.DEFAULT_TYPE):
    parts = update.message.text.split()
    parsed = parse_alert_args(parts)
    if not parsed:
        return await update.message.reply_text(
            "Формат: /alert SYMBOL PRICE [лонг|шорт]\nили:   /alert SYMBOL [лонг|шорт] PRICE\n"
            "Примеры: /alert BTC 0.009 лонг  •  /alert AI16Z шорт 0.0919"
        )

    symbol_raw, target_dec, direction = parsed

    # Проверим символ (получим текущий mark price)
    async with aiohttp.ClientSession() as session:
        price = await toobit.futures_price(session, symbol_raw)

    if price is None:
        return await update.message.reply_text(
            f"Не удалось определить символ на Toobit.\n"
            f"Попробуйте: BTC, BTC{QUOTE_ASSET}, или BTC-SWAP-{QUOTE_ASSET}"
        )

    symbol_canonical = normalize_toobit_symbol(symbol_raw)[0]
    dir_word = dir_to_word(direction)
    sign = dir_symbol(direction)

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO alerts(user_id, chat_id, symbol, target, direction, created_at) "
            "VALUES(?,?,?,?,?,?)",
            (
                update.effective_user.id,
                update.effective_chat.id,
                symbol_canonical,
                float(target_dec),
                direction,  # in-DB: 'above'/'below'
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        await db.commit()
        cur = await db.execute("SELECT last_insert_rowid()")
        (rowid,) = await cur.fetchone()

    await update.message.reply_text(
        f"✅ Алерт #{rowid}\n"
        f"Инструмент: {symbol_canonical}\n"
        f"Режим: {dir_word} (цель {sign} {fmt_num(target_dec)} {QUOTE_ASSET})\n"
        f"Текущая (mark): {fmt_num(price)} {QUOTE_ASSET}"
    )

async def cmd_list(update: Update, context: ContextTypes.DEFAULT_TYPE):
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT id, symbol, target, direction, created_at FROM alerts WHERE user_id=? ORDER BY id DESC",
            (update.effective_user.id,),
        )
        rows = await cur.fetchall()
    if not rows:
        return await update.message.reply_text("У вас нет активных алертов.")
    lines = []
    for r in rows:
        _id, sym, tgt, dirn, created = r
        lines.append(
            f"#{_id}: {sym} — {dir_to_word(dirn)} (цель {dir_symbol(dirn)} {fmt_num(Decimal(str(tgt)))} {QUOTE_ASSET}) "
            f"· {created[:19].replace('T',' ')}"
        )
    await update.message.reply_text("\n".join(lines))

async def cmd_remove(update: Update, context: ContextTypes.DEFAULT_TYPE):
    parts = update.message.text.split()
    if len(parts) < 2:
        return await update.message.reply_text("Формат: /remove <ID>")
    try:
        alert_id = int(parts[1])
    except ValueError:
        return await update.message.reply_text("ID должно быть числом")
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "DELETE FROM alerts WHERE id=? AND user_id=?",
            (alert_id, update.effective_user.id),
        )
        await db.commit()
        ok = cur.rowcount > 0
    await update.message.reply_text("Удалено." if ok else "Не нашёл такой алерт.")

# -------------------- Фоновая проверка --------------------
async def notifier(app: Application):
    await init_db()
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with aiosqlite.connect(DB_PATH) as db:
                    cur = await db.execute("SELECT id, chat_id, symbol, target, direction FROM alerts")
                    alerts = await cur.fetchall()

                if not alerts:
                    await asyncio.sleep(POLL_INTERVAL)
                    continue

                price_cache: Dict[str, Optional[Decimal]] = {}
                to_delete: List[int] = []

                for (alert_id, chat_id, symbol, target_float, direction) in alerts:
                    if symbol not in price_cache:
                        price_cache[symbol] = await toobit.futures_price(session, symbol)
                        await asyncio.sleep(0.05)  # смягчим нагрузку на API

                    price = price_cache[symbol]
                    if price is None:
                        continue

                    target = Decimal(str(target_float))
                    hit = (price >= target) if direction == "above" else (price <= target)
                    if hit:
                        text = (
                            f"🎯 {symbol}\n"
                            f"Режим: {dir_to_word(direction)} (цель {dir_symbol(direction)} {fmt_num(target)} {QUOTE_ASSET})\n"
                            f"Mark price: {fmt_num(price)} {QUOTE_ASSET}\n"
                            f"Алерт #{alert_id} сработал."
                        )
                        try:
                            await app.bot.send_message(chat_id=chat_id, text=text)
                        except Exception:
                            pass
                        to_delete.append(alert_id)

                if to_delete:
                    async with aiosqlite.connect(DB_PATH) as db:
                        q = ",".join(["?"] * len(to_delete))
                        await db.execute(f"DELETE FROM alerts WHERE id IN ({q})", to_delete)
                        await db.commit()

            except Exception as e:
                print("notifier error:", e)

            await asyncio.sleep(POLL_INTERVAL)

# -------------------- Запуск --------------------
def main():
    if not BOT_TOKEN:
        raise RuntimeError("TELEGRAM_BOT_TOKEN не задан в окружении")

    app = Application.builder().token(BOT_TOKEN).build()

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("alert", cmd_alert))
    app.add_handler(CommandHandler("list", cmd_list))
    app.add_handler(CommandHandler("remove", cmd_remove))
    app.add_handler(CommandHandler("price", cmd_price))

    async def _post_init(application: Application):
        asyncio.create_task(notifier(application))
    app.post_init = _post_init

    # Синхронный запуск без asyncio.run вокруг
    app.run_polling()

if __name__ == "__main__":
    main()