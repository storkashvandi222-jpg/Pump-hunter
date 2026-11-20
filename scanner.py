
import os
import time
import requests
import ccxt
import pandas as pd

# ==================================================
# SETTINGS
# ==================================================

SCAN_TOP = 200
TIMEFRAME = "1h"
MIN_RVOL = 1.0
MAX_RESULTS = 60

BOT_TOKEN = os.getenv("BOT_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")

exchange = ccxt.myokx({
    "enableRateLimit": True,
    "timeout": 30000,
    "options": {"defaultType": "swap"}
})


# ==================================================
# EXCLUDED STOCK / ETF TOKENS
# ==================================================

EXCLUDED = {
    "SOXS", "SQQQ", "SDS", "SPXU", "SPXS",
    "TQQQ", "UPRO", "UVXY", "VXX", "BOIL",
    "KOLD", "UNG", "USO", "GLD", "SLV",
    "KO", "PEP", "MCD", "NKE", "DIS",
    "TSLA", "AAPL", "MSFT", "AMZN", "NVDA",
    "GOOGL", "META", "NFLX", "COIN"
}


# ==================================================
# TELEGRAM
# ==================================================

def send_telegram(message):
    if not BOT_TOKEN or not CHAT_ID:
        print("Telegram secrets are missing.")
        print(message)
        return

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    chunks = []

    while len(message) > 3500:
        cut = message.rfind("\n", 0, 3500)
        if cut <= 0:
            cut = 3500
        chunks.append(message[:cut])
        message = message[cut:]

    chunks.append(message)

    for chunk in chunks:
        try:
            response = requests.post(
                url,
                data={"chat_id": CHAT_ID, "text": chunk},
                timeout=20
            )
            print("Telegram status:", response.status_code)
        except Exception as e:
            print("Telegram error:", e)


# ==================================================
# TOP 200 CRYPTO USDT SWAPS
# ==================================================

def get_top_symbols():
    print("Loading OKX markets...")
    markets = exchange.load_markets()

    print("Loading tickers...")
    tickers = exchange.fetch_tickers()

    ranked = []

    for symbol, market in markets.items():
        try:
            if not market.get("active"):
                continue

            if not market.get("swap"):
                continue

            if market.get("quote") != "USDT":
                continue

            if market.get("settle") != "USDT":
                continue

            base = str(market.get("base", "")).upper()

            if base in EXCLUDED:
                continue

            ticker = tickers.get(symbol)

            if not ticker:
                continue

            volume = ticker.get("quoteVolume")

            if not volume:
                volume = (
                    (ticker.get("baseVolume") or 0)
                    * (ticker.get("last") or 0)
                )

            if volume and float(volume) > 0:
                ranked.append((symbol, float(volume)))

        except Exception:
            continue

    ranked.sort(key=lambda x: x[1], reverse=True)

    selected = ranked[:SCAN_TOP]

    print("Selected crypto candidates:", len(selected))

    return selected


# ==================================================
# DATA AND INDICATORS
# ==================================================

def prepare_data(candles):
    if not candles or len(candles) < 55:
        return None

    df = pd.DataFrame(
        candles,
        columns=[
            "timestamp", "open", "high",
            "low", "close", "volume"
        ]
    )

    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df.dropna(inplace=True)

    # Remove unfinished candle
    df = df.iloc[:-1].copy()

    if len(df) < 50:
        return None

    df["ema20"] = df["close"].ewm(
        span=20, adjust=False
    ).mean()

    df["ema50"] = df["close"].ewm(
        span=50, adjust=False
    ).mean()

    delta = df["close"].diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1 / 14, adjust=False
    ).mean()

    avg_loss = loss.ewm(
        alpha=1 / 14, adjust=False
    ).mean()

    rs = avg_gain / avg_loss.replace(0, float("nan"))

    df["rsi"] = 100 - (100 / (1 + rs))
    df.loc[avg_loss == 0, "rsi"] = 100

    ema12 = df["close"].ewm(
        span=12, adjust=False
    ).mean()

    ema26 = df["close"].ewm(
        span=26, adjust=False
    ).mean()

    df["macd"] = ema12 - ema26

    df["macd_signal"] = df["macd"].ewm(
        span=9, adjust=False
    ).mean()

    df["vol_avg"] = df["volume"].rolling(20).mean()

    df["rvol"] = (
        df["volume"] /
        df["vol_avg"].replace(0, float("nan"))
    )

    df["high10"] = df["high"].rolling(10).max().shift(1)
    df["high20"] = df["high"].rolling(20).max().shift(1)
    df["low30"] = df["low"].rolling(30).min()

    return df


# ==================================================
# SIGNAL ANALYSIS
# ==================================================

def analyze_symbol(symbol, quote_volume):
    try:
        candles = exchange.fetch_ohlcv(
            symbol,
            timeframe=TIMEFRAME,
            limit=100
        )

        df = prepare_data(candles)

        if df is None:
            return None

        last = df.iloc[-1]
        prev = df.iloc[-2]

        close = float(last["close"])
        open_price = float(last["open"])
        rsi = float(last["rsi"])
        rvol = float(last["rvol"])

        if pd.isna(rsi) or pd.isna(rvol):
            return None

        if rvol < MIN_RVOL:
            return None

        bullish_candle = close > open_price
        above_ema = close > last["ema20"]
        trend = last["ema20"] > last["ema50"]
        macd_bull = last["macd"] > last["macd_signal"]

        if not (45 <= rsi <= 78):
            return None

        signals = []

        # EARLY
        if (
            bullish_candle
            and above_ema
            and rsi >= 48
            and macd_bull
        ):
            signals.append("EARLY")

        # BOS BUY
        if (
            close > last["high10"]
            and prev["close"] <= prev["high10"]
            and bullish_candle
            and rvol >= 1.2
        ):
            signals.append("BOS BUY")

        # PUMP
        body = abs(close - open_price)

        candle_range = max(
            float(last["high"] - last["low"]),
            1e-10
        )

        if (
            bullish_candle
            and body / candle_range >= 0.60
            and rvol >= 1.5
            and close > last["high20"]
        ):
            signals.append("PUMP")

        # EARLY LIGHTNING
        if (
            bullish_candle
            and above_ema
            and macd_bull
            and rvol >= 1.8
            and 50 <= rsi <= 72
        ):
            signals.append("EARLY ⚡")

        # HUNTER
        near_support = (
            close > last["low30"]
            and (close - last["low30"]) / close <= 0.025
        )

        if (
            near_support
            and bullish_candle
            and rvol >= 1.2
            and rsi >= 45
        ):
            signals.append("HUNTER 🏹")

        # BO
        if (
            close > last["high20"]
            and prev["close"] <= prev["high20"]
            and rvol >= 1.3
            and bullish_candle
        ):
            signals.append("BO")

        if not signals:
            return None

        return {
            "symbol": symbol,
            "price": close,
            "rsi": rsi,
            "rvol": rvol,
            "volume": quote_volume,
            "signals": signals,
            "trend": "BULLISH" if trend else "WEAK"
        }

    except Exception as e:
        print("Symbol error:", symbol, str(e)[:120])
        return None


# ==================================================
# MAIN
# ==================================================

def main():
    started = time.time()

    print("================================")
    print("PUMP HUNTER OKX")
    print("TIMEFRAME:", TIMEFRAME)
    print("TOP SYMBOLS:", SCAN_TOP)
    print("LONG ONLY")
    print("================================")

    try:
        symbols = get_top_symbols()

    except Exception as e:
        error_message = (
            "❌ PUMP HUNTER OKX\n"
            "Market loading failed:\n"
            + str(e)[:1000]
        )
        print(error_message)
        send_telegram(error_message)
        raise

    results = []
    total = len(symbols)

    for index, item in enumerate(symbols, start=1):
        symbol, quote_volume = item

        print(f"[{index}/{total}] Scanning {symbol}")

        result = analyze_symbol(symbol, quote_volume)

        if result:
            results.append(result)
            print("SIGNAL:", result["signals"])

        time.sleep(0.05)

    results.sort(
        key=lambda x: x["rvol"],
        reverse=True
    )

    results = results[:MAX_RESULTS]

    elapsed = round(time.time() - started, 1)

    header = (
        "🔍 PUMP HUNTER OKX\n"
        "⏱ TIMEFRAME: 1H\n"
        "🟢 LONG ONLY\n"
        f"📊 TOP {SCAN_TOP} USDT SWAPS\n"
        f"🔎 SCANNED: {total}\n"
        f"⏳ TIME: {elapsed} seconds\n"
        "━━━━━━━━━━━━━━━━━━\n"
    )

    if not results:
        message = (
            header
            + "\n⚪ NO LONG SIGNAL FOUND\n"
            + "No matching setup in this scan."
        )

    else:
        message = header

        for item in results:
            message += (
                f"\n🪙 {item['symbol']}\n"
                f"💰 Price: {item['price']:.8g}\n"
                f"📊 RSI: {item['rsi']:.2f}\n"
                f"🔥 RVOL: {item['rvol']:.2f}x\n"
                f"📈 1H Trend: {item['trend']}\n"
                f"🎯 SIGNAL: {' + '.join(item['signals'])}\n"
                f"💵 24H Volume: {item['volume']:,.0f} USDT\n"
                "━━━━━━━━━━━━━━━━━━\n"
            )

    print(message)
    send_telegram(message)

    print("Scan completed in", elapsed, "seconds.")


if __name__ == "__main__":
    main()
