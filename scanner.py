
import os
import time
import requests
import ccxt
import pandas as pd
import numpy as np
from datetime import datetime, timezone, timedelta

# ================= SETTINGS =================

BOT_TOKEN = os.getenv("BOT_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")

TIMEFRAME = "1h"
LIMIT = 250
SCAN_TOP = 80

# ================= OKX =================

exchange = ccxt.myokx({
    "enableRateLimit": True,
    "timeout": 30000,
    "options": {"defaultType": "swap"}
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


def make_df(data):
    if not data or len(data) < 2:
        return None
    df = pd.DataFrame(
        data,
        columns=["time", "open", "high", "low", "close", "volume"]
    )
    # حذف کندل در حال تشکیل
    return df.iloc[:-1].copy().reset_index(drop=True)


# ================= TELEGRAM =================

def send_telegram(message):
    if not BOT_TOKEN or not CHAT_ID:
        print("ERROR: Telegram secrets missing")
        return

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    for start in range(0, len(message), 3900):
        response = requests.post(
            url,
            data={
                "chat_id": CHAT_ID,
                "text": message[start:start + 3900]
            },
            timeout=30
        )
        response.raise_for_status()


# ================= TOP 80 MARKETS =================

def get_top_symbols():
    print("Loading OKX markets...")

    markets = exchange.load_markets()

    symbols = [
        symbol for symbol, market in markets.items()
        if market.get("active")
        and market.get("swap")
        and market.get("linear")
        and market.get("quote") == "USDT"
        and market.get("settle") == "USDT"
        and market.get("base")
    ]

    print("Eligible USDT swaps:", len(symbols))
    print("Loading OKX tickers...")

    tickers = exchange.fetch_tickers()

    ranked = []

    for symbol in symbols:
        ticker = tickers.get(symbol)

        if not ticker:
            continue

        last = ticker.get("last")
        quote_volume = ticker.get("quoteVolume")
        base_volume = ticker.get("baseVolume")

        if quote_volume is not None:
            volume = float(quote_volume or 0)
        elif base_volume is not None and last is not None:
            volume = float(base_volume) * float(last)
        else:
            volume = 0

        if volume > 0:
            ranked.append((symbol, volume))

    ranked.sort(key=lambda x: x[1], reverse=True)

    selected = [item[0] for item in ranked[:SCAN_TOP]]

    print("Selected top markets:", len(selected))
    return selected


# ================= HTF TREND =================

def get_htf_bull(symbol):
    try:
        data = exchange.fetch_ohlcv(symbol, "4h", limit=220)
        h = make_df(data)

        if h is None or len(h) < 205:
            return False

        ema200 = h["close"].ewm(span=200, adjust=False).mean()

        return bool(h["close"].iloc[-1] > ema200.iloc[-1])

    except Exception as error:
        print("HTF error:", symbol, str(error)[:80])
        return False


# ================= WEEK / MONTH LEVELS =================

def get_period_highs(symbol):
    try:
        data = exchange.fetch_ohlcv(symbol, "1d", limit=40)
        d = make_df(data)

        if d is None or len(d) < 10:
            return np.nan, np.nan

        now = datetime.now(timezone.utc)

        # Current UTC week starts Monday
        week_start = datetime(
            now.year, now.month, now.day,
            tzinfo=timezone.utc
        )
        week_start -= timedelta(days=week_start.weekday())
        prev_week_start = week_start - timedelta(days=7)

        # Current UTC month starts on day 1
        month_start = datetime(
            now.year, now.month, 1,
            tzinfo=timezone.utc
        )

        if month_start.month == 1:
            prev_month_start = datetime(
                month_start.year - 1, 12, 1,
                tzinfo=timezone.utc
            )
        else:
            prev_month_start = datetime(
                month_start.year,
                month_start.month - 1,
                1,
                tzinfo=timezone.utc
            )

        timestamps = pd.to_datetime(
            d["time"], unit="ms", utc=True
        )

        week_mask = (
            (timestamps >= prev_week_start) &
            (timestamps < week_start)
        )

        month_mask = (
            (timestamps >= prev_month_start) &
            (timestamps < month_start)
        )

        weekly_high = (
            float(d.loc[week_mask, "high"].max())
            if week_mask.any() else np.nan
        )

        monthly_high = (
            float(d.loc[month_mask, "high"].max())
            if month_mask.any() else np.nan
        )

        return weekly_high, monthly_high

    except Exception as error:
        print("Period error:", symbol, str(error)[:80])
        return np.nan, np.nan


# ================= SCAN ONE SYMBOL =================

def scan_symbol(symbol):

    try:
        data = exchange.fetch_ohlcv(
            symbol, TIMEFRAME, limit=LIMIT
        )

        df = make_df(data)

        if df is None or len(df) < 100:
            return None

        # Indicators
        df["ema20"] = df["close"].ewm(span=20, adjust=False).mean()
        df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()
        df["ema200"] = df["close"].ewm(span=200, adjust=False).mean()

        df["rsi"] = calc_rsi(df["close"])
        df["atr"] = calc_atr(df)

        df["vol_avg"] = df["volume"].rolling(20).mean()
        df["rvol"] = (
            df["volume"] /
            df["vol_avg"].replace(0, np.nan)
        )

        # Compression
        basis = df["close"].rolling(20).mean()
        deviation = df["close"].rolling(20).std()

        upper = basis + 2 * deviation
        lower = basis - 2 * deviation

        df["bb_width"] = (
            (upper - lower) /
            basis.replace(0, np.nan)
        )

        atr_avg = df["atr"].rolling(20).mean()
        bb_avg = df["bb_width"].rolling(20).mean()

        df["compression"] = (
            (df["atr"] < atr_avg * 0.95) |
            (df["bb_width"] < bb_avg * 0.85)
        )

        candle_range = (
            df["high"] - df["low"]
        ).replace(0, np.nan)

        df["bullish"] = df["close"] > df["open"]

        df["close_position"] = (
            (df["close"] - df["low"]) /
            candle_range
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

        pivot_low_value = (
            df["low"].shift(pivot_len).where(pivot_low)
        )

        pivot_high_value = (
            df["high"].shift(pivot_len).where(pivot_high)
        )

        last_low = pivot_low_value.ffill()
        last_high = pivot_high_value.ffill()

        df["higher_low"] = (
            pivot_low &
            (pivot_low_value > last_low.shift(1))
        )

        # Liquidity sweep
        previous_low = (
            df["low"].rolling(12).min().shift(1)
        )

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
            df["open"].shift(1) +
            df["close"].shift(1)
        ) / 2

        df["ob_retest"] = (
            previous_bearish &
            (df["low"] <= df["high"].shift(1)) &
            (df["close"] > previous_mid) &
            df["bullish"]
        )

        # HTF
        htf_bull = get_htf_bull(symbol)

        # EARLY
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

        # EARLY WARNING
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

        # PUMP
        pump_raw = (
            df["bos"] &
            df["rsi"].between(45, 75) &
            (df["rvol"] >= 1.3) &
            htf_bull
        )

        df["PUMP"] = cooldown(pump_raw, 10)

        # BOS BUY
        bos_raw = (
            (df["recent_sweep"] | df["higher_low"]) &
            df["bos"] &
            df["bullish"]
        )

        df["BOS BUY"] = cooldown(bos_raw, 10)

        # HUNTER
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
            (df["close"] - df["open"]) >=
            df["atr"] * 1.5
        )

        strong_close = df["close_position"] >= 0.70

        range_break = (
            df["close"] >
            df["high"].rolling(10).max().shift(1)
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

        # BREAKOUT
        weekly_high, monthly_high = get_period_highs(symbol)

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


# ================= MAIN =================

def main():

    print("PUMP HUNTER OKX STARTED")
    print("UTC:", datetime.now(timezone.utc))

    symbols = get_top_symbols()

    results = []

    total = len(symbols)

    for number, symbol in enumerate(symbols, 1):

        result = scan_symbol(symbol)

        if result:
            results.append(result)

        if number % 10 == 0:
            print(
                "Scanned:", number, "/", total,
                "| Signals:", len(results)
            )

    results.sort(
        key=lambda item: item["rvol"],
        reverse=True
    )

    # CSV
    output = pd.DataFrame(results)
    output.to_csv(
        "PUMP_HUNTER_RESULTS.csv",
        index=False,
        encoding="utf-8-sig"
    )

    # Telegram
    if results:

        message = (
            "🔍 PUMP HUNTER OKX\n"
            "⏱ TIMEFRAME: 1H\n"
            "🟢 LONG ONLY\n"
            "📊 TOP 80 USDT SWAPS\n"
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
            "🔍 PUMP HUNTER OKX\n"
            "⏱ 1H | LONG ONLY\n"
            "📊 TOP 80 USDT SWAPS\n\n"
            "در این اسکن سیگنالی پیدا نشد."
        )

    send_telegram(message)

    print("SCAN FINISHED")
    print("Markets scanned:", total)
    print("Signals found:", len(results))


if __name__ == "__main__":
    main()
