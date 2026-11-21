
import os
import time
import requests
import ccxt
import pandas as pd
import numpy as np

# ==================================================
# SETTINGS
# ==================================================

SCAN_TOP = 200
TIMEFRAME = "1h"
MIN_RVOL = 1.0
MAX_RESULTS = 60

# Compatible with existing GitHub Secrets
BOT_TOKEN = (
    os.getenv("BOT_TOKEN")
    or os.getenv("TELEGRAM_BOT_TOKEN")
)

CHAT_ID = (
    os.getenv("CHAT_ID")
    or os.getenv("TELEGRAM_CHAT_ID")
)

# Binance USDT-M Futures
exchange = ccxt.binanceusdm({
    "enableRateLimit": True,
    "timeout": 30000,
    "options": {
        "defaultType": "future",
        "adjustForTimeDifference": True
    }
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
                data={
                    "chat_id": CHAT_ID,
                    "text": chunk
                },
                timeout=20
            )

            print("Telegram status:", response.status_code)

            if response.status_code != 200:
                print(response.text[:300])

        except Exception as e:
            print("Telegram error:", e)


# ==================================================
# TOP 200 BINANCE USDT-M PERPETUALS
# ==================================================

def get_top_symbols():

    print("Loading Binance Futures markets...")

    markets = exchange.load_markets()

    print("Loading Binance tickers...")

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

            base = str(
                market.get("base", "")
            ).upper()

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

                ranked.append(
                    (symbol, float(volume))
                )

        except Exception:
            continue

    ranked.sort(
        key=lambda x: x[1],
        reverse=True
    )

    selected = ranked[:SCAN_TOP]

    print(
        "Selected Binance candidates:",
        len(selected)
    )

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
            "timestamp",
            "open",
            "high",
            "low",
            "close",
            "volume"
        ]
    )

    for col in [
        "open", "high", "low", "close", "volume"
    ]:

        df[col] = pd.to_numeric(
            df[col],
            errors="coerce"
        )

    df.dropna(inplace=True)

    # Remove unfinished 1H candle
    df = df.iloc[:-1].copy()

    if len(df) < 50:
        return None

    # EMA
    df["ema20"] = df["close"].ewm(
        span=20,
        adjust=False
    ).mean()

    df["ema50"] = df["close"].ewm(
        span=50,
        adjust=False
    ).mean()

    # RSI
    delta = df["close"].diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1/14,
        adjust=False
    ).mean()

    avg_loss = loss.ewm(
        alpha=1/14,
        adjust=False
    ).mean()

    rs = (
        avg_gain /
        avg_loss.replace(0, float("nan"))
    )

    df["rsi"] = 100 - (100 / (1 + rs))

    df.loc[avg_loss == 0, "rsi"] = 100

    # MACD
    ema12 = df["close"].ewm(
        span=12,
        adjust=False
    ).mean()

    ema26 = df["close"].ewm(
        span=26,
        adjust=False
    ).mean()

    df["macd"] = ema12 - ema26

    df["macd_signal"] = df["macd"].ewm(
        span=9,
        adjust=False
    ).mean()

    # RVOL
    # Compare current volume with previous 20 candles
    df["vol_avg"] = (
        df["volume"]
        .rolling(20)
        .mean()
        .shift(1)
    )

    df["rvol"] = (
        df["volume"] /
        df["vol_avg"].replace(0, float("nan"))
    )

    # Highs and Lows
    df["high10"] = (
        df["high"]
        .rolling(10)
        .max()
        .shift(1)
    )

    df["high20"] = (
        df["high"]
        .rolling(20)
        .max()
        .shift(1)
    )

    df["low30"] = (
        df["low"]
        .rolling(30)
        .min()
    )

    # ATR
    high_low = df["high"] - df["low"]

    high_close = np.abs(
        df["high"] - df["close"].shift()
    )

    low_close = np.abs(
        df["low"] - df["close"].shift()
    )

    ranges = pd.concat(
        [
            high_low,
            high_close,
            low_close
        ],
        axis=1
    )

    true_range = ranges.max(axis=1)

    df["atr"] = true_range.rolling(14).mean()

    # ADX
    up = df["high"] - df["high"].shift(1)

    down = (
        df["low"].shift(1) - df["low"]
    )

    plus_dm = np.where(
        (up > down) & (up > 0),
        up,
        0.0
    )

    minus_dm = np.where(
        (down > up) & (down > 0),
        down,
        0.0
    )

    tr_smooth = true_range.ewm(
        alpha=1/14,
        adjust=False
    ).mean()

    plus_di = 100 * (
        pd.Series(
            plus_dm,
            index=df.index
        ).ewm(
            alpha=1/14,
            adjust=False
        ).mean() /
        tr_smooth.replace(0, float("nan"))
    )

    minus_di = 100 * (
        pd.Series(
            minus_dm,
            index=df.index
        ).ewm(
            alpha=1/14,
            adjust=False
        ).mean() /
        tr_smooth.replace(0, float("nan"))
    )

    di_sum = (plus_di + minus_di).replace(
        0,
        float("nan")
    )

    dx = (
        100 * np.abs(plus_di - minus_di)
        / di_sum
    )

    df["adx"] = dx.ewm(
        alpha=1/14,
        adjust=False
    ).mean()

    # Compression
    df["atr_avg"] = (
        df["atr"]
        .rolling(20)
        .mean()
    )

    df["squeeze"] = (
        df["atr"] <
        (df["atr_avg"] * 0.95)
    )

    return df


# ==================================================
# HIGHER TIMEFRAME CONFIRMATION
# ==================================================

def check_higher_tf(symbol):

    try:

        tf_4h = exchange.fetch_ohlcv(
            symbol,
            timeframe="4h",
            limit=30
        )

        tf_1d = exchange.fetch_ohlcv(
            symbol,
            timeframe="1d",
            limit=30
        )

        tf_1w = exchange.fetch_ohlcv(
            symbol,
            timeframe="1w",
            limit=30
        )

        def is_bull(candles):

            if not candles or len(candles) < 11:
                return False

            df = pd.DataFrame(
                candles,
                columns=[
                    "t", "o", "h", "l", "c", "v"
                ]
            )

            # Remove unfinished HTF candle
            df = df.iloc[:-1].copy()

            if len(df) < 10:
                return False

            df["c"] = pd.to_numeric(
                df["c"],
                errors="coerce"
            )

            df.dropna(subset=["c"], inplace=True)

            if len(df) < 10:
                return False

            ema10 = df["c"].ewm(
                span=10,
                adjust=False
            ).mean().iloc[-1]

            return df["c"].iloc[-1] > ema10

        count = 0

        if is_bull(tf_4h):
            count += 1

        if is_bull(tf_1d):
            count += 1

        if is_bull(tf_1w):
            count += 1

        return count

    except Exception as e:

        print(
            "HTF error:",
            symbol,
            str(e)[:100]
        )

        return 0


# ==================================================
# SIGNAL ANALYSIS - LONG ONLY
# ==================================================

def analyze_symbol(symbol, quote_volume):

    try:

        # First fetch 1H data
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
        high = float(last["high"])
        low = float(last["low"])

        rsi = float(last["rsi"])
        rvol = float(last["rvol"])
        adx = float(last["adx"])
        atr = float(last["atr"])

        body = abs(close - open_price)

        candle_range = max(
            high - low,
            1e-10
        )

        close_pos = (
            close - low
        ) / candle_range

        if (
            pd.isna(rsi)
            or pd.isna(rvol)
            or pd.isna(adx)
            or pd.isna(atr)
        ):
            return None

        # Global filters
        if rvol < MIN_RVOL:
            return None

        if adx < 25:
            return None

        if not (45 <= rsi <= 78):
            return None

        bullish_candle = close > open_price

        above_ema = close > last["ema20"]

        trend = last["ema20"] > last["ema50"]

        macd_bull = (
            last["macd"] >
            last["macd_signal"]
        )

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
            and
            (close - last["low30"]) / close <= 0.025
        )

        squeeze_recent = (
            last["squeeze"]
            or prev["squeeze"]
        )

        explosive_candle = (
            body >= (atr * 1.5)
            and close_pos >= 0.70
        )

        if (
            near_support
            and squeeze_recent
            and explosive_candle
            and bullish_candle
            and rvol >= 2.5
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

        # One signal is enough
        if len(signals) == 0:
            return None

        # HTF check only for 1H candidates
        htf_bull_count = check_higher_tf(symbol)

        if htf_bull_count < 2:
            return None

        return {
            "symbol": symbol,
            "price": close,
            "rsi": rsi,
            "rvol": rvol,
            "adx": adx,
            "volume": quote_volume,
            "signals": signals,
            "trend": (
                "BULLISH"
                if trend
                else "WEAK"
            ),
            "htf": htf_bull_count
        }

    except Exception as e:

        print(
            "Symbol error:",
            symbol,
            str(e)[:120]
        )

        return None


# ==================================================
# MAIN
# ==================================================

def main():

    started = time.time()

    print("================================")
    print("PUMP HUNTER BINANCE (PRO)")
    print("TIMEFRAME:", TIMEFRAME)
    print("TOP SYMBOLS:", SCAN_TOP)
    print("LONG ONLY")
    print("================================")

    try:

        symbols = get_top_symbols()

    except Exception as e:

        error_message = (
            "❌ PUMP HUNTER BINANCE\n"
            "Market loading failed:\n"
            + str(e)[:1000]
        )

        print(error_message)

        send_telegram(error_message)

        raise

    results = []

    total = len(symbols)

    for index, item in enumerate(
        symbols,
        start=1
    ):

        symbol, quote_volume = item

        print(
            f"[{index}/{total}] Scanning {symbol}"
        )

        result = analyze_symbol(
            symbol,
            quote_volume
        )

        if result:

            results.append(result)

            print(
                "SIGNAL:",
                result["signals"]
            )

        time.sleep(0.05)

    results.sort(
        key=lambda x: x["rvol"],
        reverse=True
    )

    results = results[:MAX_RESULTS]

    elapsed = round(
        time.time() - started,
        1
    )

    header = (
        "🔍 PUMP HUNTER BINANCE (PRO)\n"
        "⏱ TIMEFRAME: 1H\n"
        "🟢 LONG ONLY\n"
        f"📊 TOP {SCAN_TOP} USDT-M PERPETUALS\n"
        f"🔎 SCANNED: {total}\n"
        f"⏳ TIME: {elapsed} seconds\n"
        "━━━━━━━━━━━━━━━━━━\n"
    )

    if not results:

        message = (
            header
            + "\n⚪ NO STRONG LONG SIGNAL FOUND\n"
        )

    else:

        message = header

        for item in results:

            message += (
                f"\n🪙 {item['symbol']}\n"
                f"💰 Price: {item['price']:.8g}\n"
                f"📊 RSI: {item['rsi']:.2f} | ADX: {item['adx']:.2f}\n"
                f"🔥 RVOL: {item['rvol']:.2f}x\n"
                f"📈 1H Trend: {item['trend']}\n"
                f"🌐 HTF Align: {item['htf']}/3 🟢\n"
                f"🎯 SIGNAL: {' + '.join(item['signals'])}\n"
                f"💵 24H Volume: {item['volume']:,.0f} USDT\n"
                "━━━━━━━━━━━━━━━━━━\n"
            )

    print(message)

    send_telegram(message)

    print(
        "Scan completed in",
        elapsed,
        "seconds."
    )


if __name__ == "__main__":
    main()
