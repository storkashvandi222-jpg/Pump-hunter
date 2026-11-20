
import os
import time
import requests
import ccxt
import pandas as pd
import numpy as np
from datetime import datetime, timezone

# ================= SETTINGS =================

BOT_TOKEN = os.getenv("BOT_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")

TIMEFRAME = "1h"
LIMIT = 250

# ================= BINANCE =================

exchange = ccxt.binanceusdm({
    "enableRateLimit": True,
    "options": {"defaultType": "future"}
})

# ================= INDICATORS =================

def calc_rsi(close, period=14):
    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(alpha=1/period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1/period, adjust=False).mean()

    rs = avg_gain / avg_loss.replace(0, np.nan)
    return 100 - 100 / (1 + rs)


def calc_atr(df, period=14):
    prev = df["close"].shift(1)

    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - prev).abs(),
        (df["low"] - prev).abs()
    ], axis=1).max(axis=1)

    return tr.ewm(alpha=1/period, adjust=False).mean()


def cooldown(signal, bars):
    result = pd.Series(False, index=signal.index)
    last = -999999

    for i in range(len(signal)):
        if bool(signal.iloc[i]) and i - last > bars:
            result.iloc[i] = True
            last = i

    return result


# ================= TELEGRAM =================

def send_telegram(message):
    if not BOT_TOKEN or not CHAT_ID:
        print("ERROR: BOT_TOKEN or CHAT_ID missing")
        return

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    for start in range(0, len(message), 3900):
        response = requests.post(
            url,
            data={
                "chat_id": CHAT_ID,
                "text": message[start:start+3900]
            },
            timeout=30
        )
        response.raise_for_status()


# ================= HTF TREND =================

def get_htf_bull(symbol):
    try:
        data = exchange.fetch_ohlcv(symbol, "4h", limit=230)
        h = pd.DataFrame(
            data,
            columns=["time", "open", "high", "low", "close", "volume"]
        )

        h = h.iloc[:-1]

        if len(h) < 205:
            return False

        ema200 = h["close"].ewm(span=200, adjust=False).mean()
        return bool(h["close"].iloc[-1] > ema200.iloc[-1])

    except Exception:
        return False


# ================= PERIOD HIGHS =================

def previous_period_high(symbol, timeframe):
    try:
        data = exchange.fetch_ohlcv(symbol, timeframe, limit=4)
        if len(data) >= 2:
            return float(data[-2][2])
    except Exception:
        pass

    return np.nan


# ================= SCAN ONE SYMBOL =================

def scan_symbol(symbol):

    try:
        data = exchange.fetch_ohlcv(
            symbol, TIMEFRAME, limit=LIMIT
        )

        if len(data) < 100:
            return None

        df = pd.DataFrame(
            data,
            columns=[
                "time", "open", "high",
                "low", "close", "volume"
            ]
        )

        # حذف کندل در حال تشکیل
        df = df.iloc[:-1].copy().reset_index(drop=True)

        if len(df) < 100:
            return None

        # Indicators
        df["ema20"] = df["close"].ewm(span=20, adjust=False).mean()
        df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()
        df["ema200"] = df["close"].ewm(span=200, adjust=False).mean()

        df["rsi"] = calc_rsi(df["close"])
        df["atr"] = calc_atr(df)

        df["vol_avg"] = df["volume"].rolling(20).mean()
        df["rvol"] = df["volume"] / df["vol_avg"].replace(0, np.nan)

        # Bollinger width
        basis = df["close"].rolling(20).mean()
        deviation = df["close"].rolling(20).std()

        upper = basis + 2 * deviation
        lower = basis - 2 * deviation

        df["bb_width"] = (upper - lower) / basis.replace(0, np.nan)

        atr_avg = df["atr"].rolling(20).mean()
        bb_avg = df["bb_width"].rolling(20).mean()

        df["compression"] = (
            (df["atr"] < atr_avg * 0.95) |
            (df["bb_width"] < bb_avg * 0.85)
        )

        candle_range = (df["high"] - df["low"]).replace(0, np.nan)

        df["bullish"] = df["close"] > df["open"]

        df["close_position"] = (
            (df["close"] - df["low"]) / candle_range
        )

        # Pivots
        pivot_len = 3
        window = pivot_len * 2 + 1

        pivot_low = (
            df["low"].shift(pivot_len) ==
            df["low"].rolling(window).min()
        )

        pivot_high = (
            df["high"].shift(pivot_len) ==
            df["high"].rolling(window).max()
        )

        pivot_low_value = df["low"].shift(pivot_len).where(pivot_low)
        pivot_high_value = df["high"].shift(pivot_len).where(pivot_high)

        last_low = pivot_low_value.ffill()
        last_high = pivot_high_value.ffill()

        df["higher_low"] = (
            pivot_low &
            (pivot_low_value > last_low.shift(1))
        )

        # Liquidity sweep
        previous_low = df["low"].rolling(12).min().shift(1)

        df["sweep"] = (
            (df["low"] < previous_low) &
            (df["close"] > previous_low)
        )

        df["recent_sweep"] = (
            df["sweep"].rolling(12).max().fillna(0) > 0
        )

        # BOS
        df["bos"] = (
            (df["close"] > last_high) &
            (df["close"].shift(1) <= last_high.shift(1))
        )

        # Approximate OB retest
        previous_bearish = (
            df["close"].shift(1) < df["open"].shift(1)
        )

        previous_mid = (
            df["open"].shift(1) + df["close"].shift(1)
        ) / 2

        df["ob_retest"] = (
            previous_bearish &
            (df["low"] <= df["high"].shift(1)) &
            (df["close"] > previous_mid) &
            df["bullish"]
        )

        # HTF
        htf_bull = get_htf_bull(symbol)

        # ================= EARLY =================

        structure = (
            df["recent_sweep"] |
            df["higher_low"] |
            df["bos"]
        ).astype(int)

        volume_ok = (
            (df["rvol"] >= 1.2) &
            df["bullish"] &
            (df["close_position"] >= 0.60)
        ).astype(int)

        early_score = (
            structure +
            volume_ok +
            df["compression"].astype(int)
        )

        early_raw = (
            (early_score >= 2) &
            df["rsi"].between(40, 78) &
            (df["close"] > df["ema200"]) &
            (df["close"] > df["ema50"])
        )

        df["EARLY"] = cooldown(early_raw, 8)

        # ================= EARLY WARNING =================

        fast_raw = (
            (
                df["recent_sweep"] |
                df["higher_low"] |
                df["ob_retest"]
            ) &
            df["rsi"].between(45, 75) &
            (df["rvol"] >= 1.0) &
            df["bullish"] &
            (df["close_position"] >= 0.60) &
            htf_bull
        )

        df["EARLY ⚡"] = cooldown(fast_raw, 8)

        # ================= PUMP =================

        pump_raw = (
            df["bos"] &
            df["rsi"].between(45, 75) &
            (df["rvol"] >= 1.3) &
            htf_bull
        )

        df["PUMP"] = cooldown(pump_raw, 10)

        # ================= BOS BUY =================

        bos_raw = (
            (df["recent_sweep"] | df["higher_low"]) &
            df["bos"] &
            df["bullish"]
        )

        df["BOS BUY"] = cooldown(bos_raw, 10)

        # ================= HUNTER =================

        squeeze_recent = (
            df["compression"].shift(1)
            .rolling(10).max().fillna(0) > 0
        )

        support = df["low"].rolling(30).min()

        distance = (
            (df["close"] - support) /
            support.replace(0, np.nan)
        ) * 100

        near_support = distance <= 5

        strong_body = (
            (df["close"] - df["open"]) >= df["atr"] * 1.5
        )

        strong_close = df["close_position"] >= 0.70

        range_break = (
            df["close"] > df["high"].rolling(10).max().shift(1)
        )

        low24 = df["low"].rolling(24).min().shift(1)

        rise_before = (
            (df["close"].shift(1) - low24) /
            low24.replace(0, np.nan)
        ) * 100

        hunter_raw = (
            squeeze_recent &
            near_support &
            strong_body &
            strong_close &
            (df["rvol"] >= 2.5) &
            (df["bos"] | range_break) &
            (rise_before <= 10)
        )

        df["HUNTER 🏹"] = cooldown(hunter_raw, 12)

        # ================= BREAKOUT =================

        weekly_high = previous_period_high(symbol, "1w")
        monthly_high = previous_period_high(symbol, "1M")

        prev_close = df["close"].shift(1)

        week_break = (
            pd.notna(weekly_high) &
            (df["close"] > weekly_high) &
            (prev_close <= weekly_high)
        )

        month_break = (
            pd.notna(monthly_high) &
            (df["close"] > monthly_high) &
            (prev_close <= monthly_high)
        )

        bo_raw = (
            (week_break | month_break) &
            (df["rvol"] > 1.5) &
            df["bullish"]
        )

        df["BO"] = cooldown(bo_raw, 10)

        # Latest closed candle
        last = df.iloc[-1]

        signal_names = [
            "EARLY",
            "BOS BUY",
            "PUMP",
            "EARLY ⚡",
            "HUNTER 🏹",
            "BO"
        ]

        signals = [
            name for name in signal_names
            if bool(last[name])
        ]

        if not signals:
            return None

        return {
            "symbol": symbol,
            "price": float(last["close"]),
            "rsi": float(last["rsi"]),
            "rvol": float(last["rvol"]),
            "signals": signals
        }

    except Exception as error:
        print("Scan error:", symbol, str(error)[:120])
        return None


# ================= MAIN SCAN =================

print("PUMP HUNTER STARTED")
print("Time:", datetime.now(timezone.utc))

markets = exchange.load_markets()

symbols = [
    symbol for symbol, market in markets.items()
    if market.get("active")
    and market.get("swap")
    and market.get("linear")
    and market.get("quote") == "USDT"
    and market.get("settle") == "USDT"
]

results = []

for number, symbol in enumerate(symbols, 1):

    result = scan_symbol(symbol)

    if result:
        results.append(result)

    if number % 25 == 0:
        print(
            "Scanned:", number,
            "/", len(symbols),
            "| Signals:", len(results)
        )

    time.sleep(0.05)

# Sort by relative volume
results.sort(
    key=lambda item: item["rvol"],
    reverse=True
)

# Save CSV
output = pd.DataFrame(results)
output.to_csv(
    "PUMP_HUNTER_RESULTS.csv",
    index=False,
    encoding="utf-8-sig"
)

# Telegram report
if results:

    message = (
        "🔍 PUMP HUNTER BINANCE\n"
        "⏱ TIMEFRAME: 1H\n"
        "🟢 LONG ONLY\n"
        "━━━━━━━━━━━━━━\n"
    )

    for item in results:
        message += (
            f"\n🪙 {item['symbol']}\n"
            f"💰 Price: {item['price']:.8g}\n"
            f"📊 RSI: {item['rsi']:.2f}\n"
            f"🔥 RVOL: {item['rvol']:.2f}x\n"
            f"🎯 {', '.join(item['signals'])}\n"
            "━━━━━━━━━━━━━━\n"
        )

else:
    message = (
        "🔍 PUMP HUNTER BINANCE\n"
        "⏱ 1H | LONG ONLY\n\n"
        "امروز ارزی با شرایط سیگنال پیدا نشد."
    )

send_telegram(message)

print("SCAN FINISHED")
print("Found:", len(results))
