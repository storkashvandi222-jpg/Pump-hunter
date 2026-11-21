
import os
import time
import json
import base64
import requests
import ccxt
import pandas as pd
import numpy as np

# =========================================================
# PUMP HUNTER OKX PRO V2
# 1H | LONG ONLY | TOP 200 USDT SWAPS
# 8 SIGNAL ENGINES | TELEGRAM | GITHUB STATE
# =========================================================

SCAN_TOP = 200
TIMEFRAME = "1h"
OHLCV_LIMIT = 260
MIN_RVOL = 1.0
MAX_RESULTS = 60

BOT_TOKEN = os.getenv("BOT_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")
GITHUB_REPOSITORY = os.getenv("GITHUB_REPOSITORY")
GITHUB_REF_NAME = os.getenv("GITHUB_REF_NAME", "main")

STATE_FILE = "signal_state.json"

# =========================================================
# OKX CONNECTION
# =========================================================

exchange = ccxt.okx({
    "enableRateLimit": True,
    "timeout": 30000,
    "options": {
        "defaultType": "swap"
    }
})


# =========================================================
# TELEGRAM
# =========================================================

def send_telegram(message):

    if not BOT_TOKEN or not CHAT_ID:
        print("ERROR: BOT_TOKEN or CHAT_ID is missing.")
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    try:
        response = requests.post(
            url,
            data={
                "chat_id": CHAT_ID,
                "text": message,
                "disable_web_page_preview": True
            },
            timeout=20
        )

        result = response.json()

        if response.status_code == 200 and result.get("ok") is True:
            print("Telegram message sent successfully.")
            return True

        print("Telegram error:", result)
        return False

    except Exception as error:
        print("Telegram connection error:", error)
        return False


# =========================================================
# GITHUB HEADERS
# =========================================================

def github_headers():

    return {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28"
    }


# =========================================================
# LOAD SIGNAL STATE
# =========================================================

def load_state():

    if not GITHUB_TOKEN or not GITHUB_REPOSITORY:

        print("GitHub state unavailable; using local state.")

        try:
            with open(STATE_FILE, "r", encoding="utf-8") as file:
                return json.load(file), None

        except Exception:
            return {}, None

    url = (
        f"https://api.github.com/repos/{GITHUB_REPOSITORY}"
        f"/contents/{STATE_FILE}"
    )

    try:

        response = requests.get(
            url,
            headers=github_headers(),
            params={"ref": GITHUB_REF_NAME},
            timeout=20
        )

        if response.status_code == 404:
            print("State file not found. Creating new state.")
            return {}, None

        response.raise_for_status()

        data = response.json()

        content = base64.b64decode(
            data["content"].replace("\n", "")
        ).decode("utf-8")

        return json.loads(content), data.get("sha")

    except Exception as error:

        print("Could not load GitHub state:", error)
        return {}, None


# =========================================================
# SAVE SIGNAL STATE
# =========================================================

def save_state(state, sha=None):

    try:

        with open(STATE_FILE, "w", encoding="utf-8") as file:
            json.dump(
                state,
                file,
                ensure_ascii=False,
                indent=2
            )

    except Exception as error:

        print("Local state save error:", error)

    if not GITHUB_TOKEN or not GITHUB_REPOSITORY:

        print("GitHub credentials missing.")
        return False

    url = (
        f"https://api.github.com/repos/{GITHUB_REPOSITORY}"
        f"/contents/{STATE_FILE}"
    )

    content = json.dumps(
        state,
        ensure_ascii=False,
        indent=2
    )

    encoded_content = base64.b64encode(
        content.encode("utf-8")
    ).decode("utf-8")

    payload = {
        "message": "Update pump hunter signal state",
        "content": encoded_content,
        "branch": GITHUB_REF_NAME
    }

    if sha:
        payload["sha"] = sha

    try:

        response = requests.put(
            url,
            headers=github_headers(),
            json=payload,
            timeout=30
        )

        if response.status_code in (200, 201):

            print("GitHub signal state updated.")
            return True

        print("GitHub state save error:", response.text)
        return False

    except Exception as error:

        print("GitHub state connection error:", error)
        return False


# =========================================================
# RSI
# =========================================================

def calculate_rsi(series, period=14):

    delta = series.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1 / period,
        min_periods=period,
        adjust=False
    ).mean()

    avg_loss = loss.ewm(
        alpha=1 / period,
        min_periods=period,
        adjust=False
    ).mean()

    rs = avg_gain / avg_loss.replace(0, np.nan)

    rsi = 100 - (100 / (1 + rs))

    rsi = rsi.mask(
        (avg_loss == 0) & (avg_gain > 0),
        100
    )

    rsi = rsi.mask(
        (avg_loss == 0) & (avg_gain == 0),
        50
    )

    return rsi.fillna(50)


# =========================================================
# ADX
# =========================================================

def calculate_adx(df, period=14):

    high = df["high"]
    low = df["low"]
    close = df["close"]

    plus_dm = high.diff()
    minus_dm = -low.diff()

    plus_dm = plus_dm.where(
        (plus_dm > minus_dm) & (plus_dm > 0),
        0
    )

    minus_dm = minus_dm.where(
        (minus_dm > plus_dm) & (minus_dm > 0),
        0
    )

    tr1 = high - low
    tr2 = (high - close.shift()).abs()
    tr3 = (low - close.shift()).abs()

    tr = pd.concat(
        [tr1, tr2, tr3],
        axis=1
    ).max(axis=1)

    atr = tr.ewm(
        alpha=1 / period,
        adjust=False
    ).mean()

    plus_di = 100 * (
        plus_dm.ewm(alpha=1 / period, adjust=False).mean()
        / atr.replace(0, np.nan)
    )

    minus_di = 100 * (
        minus_dm.ewm(alpha=1 / period, adjust=False).mean()
        / atr.replace(0, np.nan)
    )

    dx = (
        (plus_di - minus_di).abs()
        / (plus_di + minus_di).replace(0, np.nan)
    ) * 100

    adx = dx.ewm(
        alpha=1 / period,
        adjust=False
    ).mean()

    return adx.fillna(0)


# =========================================================
# PREPARE DATA
# =========================================================

def prepare_data(ohlcv):

    df = pd.DataFrame(
        ohlcv,
        columns=[
            "timestamp",
            "open",
            "high",
            "low",
            "close",
            "volume"
        ]
    )

    if len(df) < 220:
        return None

    # Remove unfinished 1H candle
    df = df.iloc[:-1].copy()

    if len(df) < 210:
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

    df["ema200"] = df["close"].ewm(
        span=200,
        adjust=False
    ).mean()

    # RSI
    df["rsi"] = calculate_rsi(df["close"], 14)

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

    df["macd_hist"] = (
        df["macd"] - df["macd_signal"]
    )

    # ATR
    tr1 = df["high"] - df["low"]

    tr2 = (
        df["high"] - df["close"].shift()
    ).abs()

    tr3 = (
        df["low"] - df["close"].shift()
    ).abs()

    df["tr"] = pd.concat(
        [tr1, tr2, tr3],
        axis=1
    ).max(axis=1)

    df["atr"] = df["tr"].ewm(
        alpha=1 / 14,
        adjust=False
    ).mean()

    # ADX
    df["adx"] = calculate_adx(df, 14)

    # Relative volume
    df["vol_avg"] = (
        df["volume"].rolling(20).mean().shift(1)
    )

    df["rvol"] = (
        df["volume"] /
        df["vol_avg"].replace(0, np.nan)
    )

    df["rvol"] = (
        df["rvol"]
        .replace([np.inf, -np.inf], np.nan)
        .fillna(0)
    )

    # Previous resistance
    df["high10"] = (
        df["high"].rolling(10).max().shift(1)
    )

    df["high20"] = (
        df["high"].rolling(20).max().shift(1)
    )

    # Support
    df["low20"] = (
        df["low"].rolling(20).min()
    )

    df["low20_prev"] = (
        df["low"].rolling(20).min().shift(1)
    )

    df["low30_prev"] = (
        df["low"].rolling(30).min().shift(1)
    )

    df["low30"] = (
        df["low"].rolling(30).min()
    )

    # Squeeze
    bb_mid = df["close"].rolling(20).mean()

    bb_std = df["close"].rolling(20).std()

    bb_upper = bb_mid + 2 * bb_std
    bb_lower = bb_mid - 2 * bb_std

    kc_mid = df["close"].ewm(
        span=20,
        adjust=False
    ).mean()

    kc_upper = kc_mid + 1.5 * df["atr"]
    kc_lower = kc_mid - 1.5 * df["atr"]

    df["squeeze"] = (
        (bb_upper < kc_upper) &
        (bb_lower > kc_lower)
    )

    # Liquidity sweep
    df["sweep"] = (
        (df["low"] < df["low20_prev"]) &
        (df["close"] > df["low20_prev"])
    )

    required_columns = [
        "ema20",
        "ema50",
        "ema200",
        "rsi",
        "macd",
        "macd_signal",
        "atr",
        "adx",
        "high10",
        "high20",
        "low20",
        "low20_prev",
        "low30",
        "low30_prev",
        "rvol"
    ]

    df = df.dropna(
        subset=required_columns
    )

    if len(df) < 2:
        return None

    return df


# =========================================================
# HIGHER TIMEFRAME CONFIRMATION
# =========================================================

def check_higher_tf(symbol):

    results = {}

    for tf in ["4h", "1d", "1w"]:

        try:

            candles = exchange.fetch_ohlcv(
                symbol,
                timeframe=tf,
                limit=30
            )

            if len(candles) < 12:

                results[tf] = False
                continue

            htf = pd.DataFrame(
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

            # Remove unfinished HTF candle
            htf = htf.iloc[:-1].copy()

            if len(htf) < 11:

                results[tf] = False
                continue

            ema10 = htf["close"].ewm(
                span=10,
                adjust=False
            ).mean()

            results[tf] = bool(
                htf["close"].iloc[-1] > ema10.iloc[-1]
            )

        except Exception as error:

            print(
                f"HTF error {symbol} {tf}: {error}"
            )

            results[tf] = False

    bullish_count = sum(results.values())

    return bullish_count >= 2, results


# =========================================================
# SWEEP AGE
# =========================================================

def get_sweep_age(df):

    sweep_positions = np.flatnonzero(
        df["sweep"].fillna(False).to_numpy()
    )

    if len(sweep_positions) == 0:
        return 999

    return (
        len(df) - 1 -
        int(sweep_positions[-1])
    )


# =========================================================
# ANALYZE SYMBOL
# =========================================================

def analyze_symbol(symbol):

    try:

        ohlcv = exchange.fetch_ohlcv(
            symbol,
            timeframe=TIMEFRAME,
            limit=OHLCV_LIMIT
        )

        df = prepare_data(ohlcv)

        if df is None or len(df) < 2:
            return None

        last = df.iloc[-1]
        prev = df.iloc[-2]

        close = float(last["close"])
        open_price = float(last["open"])
        high = float(last["high"])
        low = float(last["low"])

        candle_range = max(
            high - low,
            1e-12
        )

        body = abs(
            close - open_price
        )

        body_ratio = (
            body / candle_range
        )

        close_pos = (
            (close - low) / candle_range
        )

        bullish = (
            close > open_price
        )

        rsi = float(last["rsi"])
        adx = float(last["adx"])
        rvol = float(last["rvol"])

        macd_bullish = (
            last["macd"] > last["macd_signal"]
        )

        above_ema20 = (
            close > last["ema20"]
        )

        signals = []

        # =================================================
        # ORIGINAL GLOBAL FILTER
        # Applies to original six signals only
        # =================================================

        original_filter = (
            rvol >= MIN_RVOL
            and adx >= 25
            and 45 <= rsi <= 78
        )

        # =================================================
        # 1. EARLY
        # =================================================

        if original_filter:

            if (
                bullish
                and above_ema20
                and rsi >= 48
                and macd_bullish
            ):

                signals.append("🟢 EARLY")

        # =================================================
        # 2. BOS BUY
        # =================================================

        if original_filter:

            bos_buy = (
                close > last["high10"]
                and prev["close"] <= prev["high10"]
                and bullish
                and rvol >= 1.2
            )

            if bos_buy:

                signals.append("🚀 BOS BUY")

        # =================================================
        # 3. PUMP
        # =================================================

        if original_filter:

            pump = (
                bullish
                and body_ratio >= 0.60
                and rvol >= 1.5
                and close > last["high20"]
            )

            if pump:

                signals.append("🔥 PUMP")

        # =================================================
        # 4. EARLY FAST
        # =================================================

        if original_filter:

            early_fast = (
                bullish
                and above_ema20
                and macd_bullish
                and rvol >= 1.8
                and 50 <= rsi <= 72
            )

            if early_fast:

                signals.append("⚡ EARLY")

        # =================================================
        # 5. HUNTER
        # Preserve original low30 behavior
        # =================================================

        if original_filter:

            support_distance_for_hunter = (
                (close - last["low30"]) / close
                if close > 0 else 999
            )

            hunter = (
                support_distance_for_hunter <= 0.025
                and (
                    bool(last["squeeze"])
                    or bool(prev["squeeze"])
                )
                and body >= 1.5 * last["atr"]
                and close_pos >= 0.70
                and bullish
                and rvol >= 2.5
                and rsi >= 45
            )

            if hunter:

                signals.append("🏹 HUNTER")

        # =================================================
        # 6. BO
        # =================================================

        if original_filter:

            breakout = (
                close > last["high20"]
                and prev["close"] <= prev["high20"]
                and rvol >= 1.3
                and bullish
            )

            if breakout:

                signals.append("💥 BO")

        # =================================================
        # NEW SIGNAL ENGINE
        # Independent from original global filter
        # =================================================

        sweep_age = get_sweep_age(df)

        support = float(
            last["low30_prev"]
        )

        support_distance = (
            ((close - support) / close) * 100
            if close > 0 else 999
        )

        ema200_distance = (
            ((close - last["ema200"]) / close) * 100
            if close > 0 else 999
        )

        # =================================================
        # 7. EARLY HUNTER
        # =================================================

        recent_sweep = (
            sweep_age <= 12
        )

        near_support = (
            support_distance <= 3.0
        )

        bullish_structure = (
            close > prev["high"]
            or (
                close > prev["close"]
                and close > last["ema20"]
            )
        )

        early_hunter = (
            bullish
            and (recent_sweep or near_support)
            and bullish_structure
            and macd_bullish
            and rvol >= 1.0
            and 45 <= rsi <= 80
        )

        if early_hunter:

            signals.append("🎯 EARLY HUNTER")

        # =================================================
        # 8. MOMENTUM PUMP
        # =================================================

        momentum_breakout = (
            close > last["high10"]
            and prev["close"] <= prev["high10"]
        )

        momentum_pump = (
            bullish
            and body_ratio >= 0.50
            and close_pos >= 0.70
            and above_ema20
            and macd_bullish
            and rvol >= 1.5
            and adx >= 20
            and 50 <= rsi <= 85
            and momentum_breakout
        )

        if momentum_pump:

            signals.append("🚀 MOMENTUM PUMP")

        # =================================================
        # NO SIGNAL
        # =================================================

        if not signals:
            return None

        # =================================================
        # HIGHER TIMEFRAME CONFIRMATION
        # =================================================

        htf_ok, htf_details = check_higher_tf(symbol)

        if not htf_ok:
            return None

        # =================================================
        # RESULT
        # =================================================

        timestamp = int(
            last["timestamp"]
        )

        return {
            "symbol": symbol,
            "price": close,
            "rsi": rsi,
            "adx": adx,
            "rvol": rvol,
            "ema200_distance": ema200_distance,
            "support_distance": support_distance,
            "sweep_age": sweep_age,
            "signals": signals,
            "timestamp": timestamp,
            "htf": htf_details
        }

    except Exception as error:

        print(
            f"Analyze error {symbol}: {error}"
        )

        return None


# =========================================================
# TOP 200 USDT SWAPS
# =========================================================

def get_top_symbols():

    markets = exchange.load_markets()

    tickers = exchange.fetch_tickers()

    candidates = []

    for symbol, market in markets.items():

        try:

            if not market.get("active"):
                continue

            if not market.get("swap"):
                continue

            if market.get("quote") != "USDT":
                continue

            ticker = tickers.get(symbol)

            if not ticker:
                continue

            quote_volume = ticker.get("quoteVolume")

            if quote_volume is None:
                continue

            quote_volume = float(
                quote_volume
            )

            if quote_volume <= 0:
                continue

            candidates.append(
                (symbol, quote_volume)
            )

        except Exception:

            continue

    candidates.sort(
        key=lambda item: item[1],
        reverse=True
    )

    return [
        symbol
        for symbol, volume in candidates[:SCAN_TOP]
    ]


# =========================================================
# BUILD TELEGRAM MESSAGE
# =========================================================

def build_message(results):

    lines = [
        "🔍 PUMP HUNTER OKX PRO V2",
        "⏱ TIMEFRAME: 1H",
        "🟢 LONG ONLY",
        f"📊 TOP {SCAN_TOP} USDT SWAPS",
        f"🎯 NEW SIGNALS: {len(results)}",
        "━━━━━━━━━━━━━━━━━━"
    ]

    for item in results[:MAX_RESULTS]:

        symbol = item["symbol"].replace(
            ":USDT",
            ""
        )

        htf = item["htf"]

        htf_text = (
            f"4H {'🟢' if htf.get('4h') else '🔴'} | "
            f"1D {'🟢' if htf.get('1d') else '🔴'} | "
            f"1W {'🟢' if htf.get('1w') else '🔴'}"
        )

        lines.extend([
            "",
            f"🪙 {symbol}",
            f"💰 Price: {item['price']:.8g}",
            (
                f"📊 RSI: {item['rsi']:.1f} | "
                f"ADX: {item['adx']:.1f}"
            ),
            f"🔥 RVOL: {item['rvol']:.2f}x",
            (
                f"📍 Support Distance: "
                f"{item['support_distance']:.2f}%"
            ),
            (
                f"📈 EMA200 Distance: "
                f"{item['ema200_distance']:.2f}%"
            ),
            (
                f"🧹 Sweep Age: "
                f"{item['sweep_age']} bars"
            ),
            f"🌐 HTF: {htf_text}",
            "🎯 SIGNALS:"
        ])

        for signal in item["signals"]:

            lines.append(
                f"  {signal}"
            )

        lines.append(
            "━━━━━━━━━━━━━━━━━━"
        )

    lines.append(
        "\n⚠️ Technical screening alerts, not guaranteed entries."
    )

    return "\n".join(lines)


# =========================================================
# MAIN
# =========================================================

def main():

    start_time = time.time()

    print("=" * 55)
    print("PUMP HUNTER OKX PRO V2")
    print("TIMEFRAME: 1H | LONG ONLY")
    print(f"TOP {SCAN_TOP} USDT SWAPS")
    print("=" * 55)

    state, state_sha = load_state()

    if not isinstance(state, dict):
        state = {}

    try:

        symbols = get_top_symbols()

    except Exception as error:

        print("Could not fetch symbols:", error)
        return

    print(
        f"Symbols selected: {len(symbols)}"
    )

    scanned = 0
    found = []
    new_results = []

    for index, symbol in enumerate(
        symbols,
        start=1
    ):

        scanned += 1

        print(
            f"[{index}/{len(symbols)}] Scanning {symbol}"
        )

        result = analyze_symbol(symbol)

        if result is None:
            continue

        found.append(result)

        candle_key = str(
            result["timestamp"]
        )

        previous_candle = state.get(
            result["symbol"]
        )

        if previous_candle == candle_key:

            print(
                f"Duplicate signal skipped: {result['symbol']}"
            )

            continue

        new_results.append(result)

    print("-" * 55)
    print(f"SCANNED: {scanned}")
    print(f"SIGNALS FOUND: {len(found)}")
    print(f"NEW SIGNALS: {len(new_results)}")

    # No new signal = no Telegram message
    if not new_results:

        print("⚪ NO NEW LONG SIGNAL FOUND")

        print(
            f"TIME: {time.time() - start_time:.1f} seconds"
        )

        return

    message = build_message(
        new_results
    )

    print(message)

    # Send Telegram
    sent = send_telegram(
        message
    )

    # Update state only after successful Telegram delivery
    if sent:

        for result in new_results:

            state[result["symbol"]] = str(
                result["timestamp"]
            )

        save_state(
            state,
            state_sha
        )

    else:

        print(
            "Telegram delivery failed. "
            "Signal state was NOT updated."
        )

    print(
        f"TOTAL TIME: {time.time() - start_time:.1f} seconds"
    )


# =========================================================
# RUN
# =========================================================

if __name__ == "__main__":

    main()
