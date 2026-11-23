
import os
import json
import time
import logging
from pathlib import Path

import requests
import numpy as np
import pandas as pd

# =========================================================
# PUMP HUNTER LBANK PRO V1
# LONG ONLY | BINANCE FUTURES DATA | LBANK CONTRACTS
# 1H CLOSED CANDLES + 4H TREND
# =========================================================

LBANK = "https://lbkperp.lbank.com"
BINANCE = "https://fapi.binance.com"

PRODUCT_GROUP = os.getenv("LBANK_PRODUCT_GROUP", "SwapU")
SCAN_TOP = int(os.getenv("SCAN_TOP", "200"))
MIN_TURNOVER = float(os.getenv("MIN_24H_TURNOVER_USDT", "100000"))
MAX_GAP = float(os.getenv("MAX_PRICE_GAP_PCT", "3"))
MAX_ALERTS = int(os.getenv("MAX_ALERTS", "60"))

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
CHAT_ID = os.getenv("CHAT_ID", "")

STATE_FILE = Path("state.json")
TIMEOUT = 20
PAUSE = 0.06

RSI_MIN, RSI_MAX = 45, 75
PIVOT_LEN = 5
SUPPORT_LEN = 30
SWEEP_BARS = 10

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
log = logging.getLogger("PUMP_HUNTER")

S = requests.Session()
S.headers.update({"User-Agent": "PumpHunterLBankPro/1.0"})


# -------------------- HTTP --------------------

def get_json(url, params=None):
    last_error = None

    for attempt in range(3):
        try:
            r = S.get(url, params=params, timeout=TIMEOUT)
            r.raise_for_status()
            data = r.json()
            time.sleep(PAUSE)

            if isinstance(data, dict):
                if data.get("success") is False:
                    raise RuntimeError(str(data))
                if data.get("result") is False:
                    raise RuntimeError(str(data))

            return data

        except Exception as e:
            last_error = e
            time.sleep(attempt + 1)

    raise RuntimeError(f"API error: {url} | {last_error}")


def rows_from_response(data):
    if isinstance(data, list):
        return data

    if isinstance(data, dict):
        body = data.get("data", data)

        if isinstance(body, list):
            return body

        if isinstance(body, dict):
            for value in body.values():
                if isinstance(value, list):
                    return value

            return [body]

    return []


def clean_symbol(value):
    return "".join(
        ch for ch in str(value).upper()
        if ch.isalnum()
    )


# -------------------- LBANK CONTRACTS --------------------

def get_lbank_contracts():

    instruments = rows_from_response(
        get_json(
            f"{LBANK}/cfd/openApi/v1/pub/instrument",
            {"productGroup": PRODUCT_GROUP}
        )
    )

    tickers = rows_from_response(
        get_json(
            f"{LBANK}/cfd/openApi/v1/pub/marketData",
            {"productGroup": PRODUCT_GROUP}
        )
    )

    if not instruments or not tickers:
        raise RuntimeError(
            "LBank returned no contract data. "
            "Check productGroup and API response."
        )

    ticker_map = {
        clean_symbol(x.get("symbol")): x
        for x in tickers
        if isinstance(x, dict)
    }

    contracts = {}

    for item in instruments:

        if not isinstance(item, dict):
            continue

        base = clean_symbol(item.get("baseCurrency"))
        quote = clean_symbol(item.get("clearCurrency"))

        if not base or quote != "USDT":
            continue

        symbol = base + "USDT"
        raw_symbol = item.get("symbol", symbol)

        ticker = ticker_map.get(clean_symbol(raw_symbol))

        if ticker is None:
            ticker = ticker_map.get(clean_symbol(symbol))

        if not ticker:
            continue

        try:
            price = float(ticker.get("lastPrice", 0))
            turnover = float(ticker.get("turnover", 0))
        except (TypeError, ValueError):
            continue

        if price <= 0 or turnover < MIN_TURNOVER:
            continue

        contracts[symbol] = {
            "symbol": raw_symbol,
            "price": price,
            "turnover": turnover
        }

    if not contracts:
        raise RuntimeError(
            "No LBank USDT contracts passed the turnover filter."
        )

    return contracts


# -------------------- BINANCE SYMBOLS --------------------

def get_binance_symbols():

    data = get_json(f"{BINANCE}/fapi/v1/exchangeInfo")

    result = set()

    for item in data.get("symbols", []):

        if (
            item.get("status") == "TRADING"
            and item.get("contractType") == "PERPETUAL"
            and item.get("quoteAsset") == "USDT"
            and item.get("marginAsset") == "USDT"
        ):
            result.add(item["symbol"])

    return result


# -------------------- BINANCE CANDLES --------------------

def get_klines(symbol, interval, limit):

    raw = get_json(
        f"{BINANCE}/fapi/v1/klines",
        {
            "symbol": symbol,
            "interval": interval,
            "limit": limit
        }
    )

    if not isinstance(raw, list) or len(raw) < 30:
        raise RuntimeError(f"Not enough candles: {symbol} {interval}")

    columns = [
        "open_time", "open", "high", "low", "close",
        "volume", "close_time", "quote_volume", "trades",
        "taker_buy_base", "taker_buy_quote", "ignore"
    ]

    df = pd.DataFrame(raw, columns=columns)

    for col in [
        "open", "high", "low", "close",
        "volume", "quote_volume"
    ]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["open_time"] = pd.to_datetime(
        df["open_time"], unit="ms", utc=True
    )

    df["close_time"] = pd.to_numeric(
        df["close_time"], errors="coerce"
    )

    df = df.dropna(
        subset=["open", "high", "low", "close", "volume"]
    )

    df = df.sort_values("open_time")
    df = df.drop_duplicates("open_time")

    # حذف کندل باز
    now_ms = int(time.time() * 1000)
    df = df[df["close_time"] < now_ms].copy()

    df.reset_index(drop=True, inplace=True)

    return df


# -------------------- INDICATORS --------------------

def ema(series, length):
    return series.ewm(
        span=length,
        adjust=False,
        min_periods=length
    ).mean()


def rma(series, length):
    return series.ewm(
        alpha=1 / length,
        adjust=False,
        min_periods=length
    ).mean()


def add_indicators(df):

    x = df.copy()

    close = x["close"]
    high = x["high"]
    low = x["low"]

    # RSI
    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = rma(gain, 14)
    avg_loss = rma(loss, 14)

    rs = avg_gain / avg_loss.replace(0, np.nan)
    x["rsi"] = 100 - 100 / (1 + rs)

    # EMA
    x["ema20"] = ema(close, 20)
    x["ema50"] = ema(close, 50)
    x["ema200"] = ema(close, 200)

    # ATR
    prev = close.shift(1)

    tr = pd.concat(
        [
            high - low,
            (high - prev).abs(),
            (low - prev).abs()
        ],
        axis=1
    ).max(axis=1)

    x["atr"] = rma(tr, 14)
    x["atr_pct"] = x["atr"] / close * 100

    # ADX
    up = high.diff()
    down = -low.diff()

    plus_dm = pd.Series(
        np.where((up > down) & (up > 0), up, 0),
        index=x.index
    )

    minus_dm = pd.Series(
        np.where((down > up) & (down > 0), down, 0),
        index=x.index
    )

    plus_di = 100 * rma(plus_dm, 14) / x["atr"].replace(0, np.nan)
    minus_di = 100 * rma(minus_dm, 14) / x["atr"].replace(0, np.nan)

    dx = (
        100 * (plus_di - minus_di).abs()
        / (plus_di + minus_di).replace(0, np.nan)
    )

    x["adx"] = rma(dx, 14)

    # Relative volume
    x["rvol"] = (
        x["volume"]
        / x["volume"].rolling(20).mean().replace(0, np.nan)
    )

    # Support
    x["support"] = low.rolling(SUPPORT_LEN).min()

    x["support_dist"] = (
        (close - x["support"]) / close * 100
    )

    # Candle position
    candle_range = (high - low).replace(0, np.nan)

    x["close_pos"] = (
        (close - low) / candle_range
    )

    x["body"] = (close - x["open"]).abs()

    # Compression
    basis = close.rolling(20).mean()
    deviation = close.rolling(20).std(ddof=1)

    x["bb_width"] = (
        4 * deviation / basis.replace(0, np.nan)
    )

    width_limit = x["bb_width"].rolling(
        100, min_periods=40
    ).quantile(0.25)

    atr_limit = x["atr_pct"].rolling(
        100, min_periods=40
    ).quantile(0.35)

    x["compression"] = (
        (x["bb_width"] < width_limit)
        & (x["atr_pct"] < atr_limit)
    )

    # Confirmed pivots
    n = PIVOT_LEN

    rolling_high = high.rolling(
        2 * n + 1, center=True
    ).max()

    rolling_low = low.rolling(
        2 * n + 1, center=True
    ).min()

    pivot_high = (
        (high == rolling_high)
        & high.notna()
    ).astype(float).where(
        (high == rolling_high), np.nan
    )

    pivot_low = (
        (low == rolling_low)
        & low.notna()
    ).astype(float).where(
        (low == rolling_low), np.nan
    )

    # Pivot becomes known only after n bars to its right
    x["pivot_high"] = high.where(
        pivot_high.notna()
    ).shift(n)

    x["pivot_low"] = low.where(
        pivot_low.notna()
    ).shift(n)

    x["last_pivot_high"] = x["pivot_high"].ffill()
    x["last_pivot_low"] = x["pivot_low"].ffill()

    # BOS
    previous_level = x["last_pivot_high"].shift(1)

    x["bos"] = (
        (close > previous_level)
        & (close.shift(1) <= previous_level)
    )

    # Liquidity sweep
    previous_floor = low.shift(1).rolling(
        SWEEP_BARS
    ).min()

    x["sweep"] = (
        (low < previous_floor)
        & (close > previous_floor)
    )

    x["recent_sweep"] = (
        x["sweep"]
        .rolling(SWEEP_BARS)
        .max()
        .fillna(0)
        .astype(bool)
    )

    # Higher Low from the last two confirmed pivot lows
    pivot_values = x["pivot_low"].dropna()

    higher_low = False

    if len(pivot_values) >= 2:
        higher_low = (
            pivot_values.iloc[-1] > pivot_values.iloc[-2]
        )

    x["higher_low_now"] = higher_low

    return x


# -------------------- 4H TREND --------------------

def is_4h_bullish(df4h):

    if len(df4h) < 205:
        return False

    e200 = ema(df4h["close"], 200)

    if pd.isna(e200.iloc[-1]):
        return False

    return bool(
        df4h["close"].iloc[-1] > e200.iloc[-1]
    )


# -------------------- SIGNAL ENGINE --------------------

def calculate_signals(df1h, df4h):

    if len(df1h) < 220:
        return None

    x = add_indicators(df1h)

    c = x.iloc[-1]
    p = x.iloc[-2]

    required = [
        c["rsi"], c["ema200"], c["rvol"],
        c["atr"], c["close_pos"]
    ]

    if any(pd.isna(v) for v in required):
        return None

    rsi = float(c["rsi"])
    rvol = float(c["rvol"])
    close_pos = float(c["close_pos"])

    rsi_ok = RSI_MIN <= rsi <= RSI_MAX

    trend_ok = (
        c["close"] > c["ema200"]
    )

    bullish_candle = (
        c["close"] > c["open"]
    )

    recent_sweep = bool(c["recent_sweep"])
    higher_low = bool(c["higher_low_now"])
    bos = bool(c["bos"])

    htf_ok = is_4h_bullish(df4h)

    # EARLY score
    score = 0

    if recent_sweep or higher_low:
        score += 1

    if bos:
        score += 1

    if (
        rvol >= 1.20
        and bullish_candle
        and close_pos >= 0.60
    ):
        score += 1

    recent_compression = bool(
        x["compression"].iloc[-11:-1].any()
    )

    if recent_compression:
        score += 1

    early = (
        score >= 2
        and rsi_ok
        and trend_ok
    )

    # BOS BUY
    bos_buy = (
        bos
        and rsi_ok
        and trend_ok
        and (recent_sweep or higher_low)
    )

    # PUMP
    pump = (
        bos
        and rsi_ok
        and trend_ok
        and rvol >= 1.30
        and htf_ok
    )

    # EARLY WARNING
    warning = (
        (recent_sweep or higher_low)
        and rsi_ok
        and rvol >= 1.0
        and bullish_candle
        and close_pos >= 0.60
        and trend_ok
    )

    # HUNTER
    support_dist = float(c["support_dist"])

    body_ok = (
        float(c["body"])
        >= 1.50 * float(c["atr"])
    )

    previous_high = x["high"].iloc[-11:-1].max()

    breakout_now = (
        c["close"] > previous_high
    )

    rise_10 = (
        c["close"] / x["close"].iloc[-11] - 1
    ) * 100

    hunter = (
        recent_compression
        and support_dist <= 5.0
        and body_ok
        and close_pos >= 0.70
        and rvol >= 2.50
        and (bos or breakout_now)
        and trend_ok
        and rise_10 <= 10
    )

    # BREAKOUT
    old_high = x["high"].iloc[-21:-1].max()

    breakout = (
        c["close"] > old_high
        and p["close"] <= old_high
        and rvol >= 1.50
        and trend_ok
    )

    signals = []

    if early:
        signals.append("EARLY E")

    if warning:
        signals.append("EARLY WARNING")

    if bos_buy:
        signals.append("BOS BUY")

    if pump:
        signals.append("PUMP")

    if hunter:
        signals.append("HUNTER")

    if breakout:
        signals.append("BREAKOUT")

    if not signals:
        return None

    return {
        "signals": signals,
        "price": float(c["close"]),
        "rsi": rsi,
        "rvol": rvol,
        "adx": float(c["adx"]) if pd.notna(c["adx"]) else 0,
        "support_dist": support_dist,
        "htf": "BULLISH" if htf_ok else "NOT BULLISH",
        "ema_stack": bool(
            c["close"] > c["ema50"] > c["ema200"]
        ),
        "score": score,
        "candle_time": str(c["open_time"])
    }


# -------------------- STATE / COOLDOWN --------------------

COOLDOWNS = {
    "EARLY E": 8,
    "EARLY WARNING": 8,
    "BOS BUY": 10,
    "PUMP": 10,
    "HUNTER": 12,
    "BREAKOUT": 10
}


def load_state():

    try:
        return json.loads(
            STATE_FILE.read_text(encoding="utf-8")
        )
    except Exception:
        return {}


def save_state(state):

    STATE_FILE.write_text(
        json.dumps(state, indent=2),
        encoding="utf-8"
    )


def filter_new_signals(state, symbol, signals, candle_time):

    timestamp = int(
        pd.Timestamp(candle_time).timestamp() * 1000
    )

    fresh = []

    for signal in signals:

        key = f"{symbol}:{signal}"

        previous = int(state.get(key, 0))
        cooldown = COOLDOWNS.get(signal, 8)

        if (
            previous == 0
            or timestamp - previous >= cooldown * 3600000
        ):
            fresh.append(signal)
            state[key] = timestamp

    return fresh


# -------------------- TELEGRAM --------------------

def send_telegram(message):

    if not BOT_TOKEN or not CHAT_ID:
        log.warning(
            "BOT_TOKEN or CHAT_ID missing. Alert printed only."
        )
        print(message)
        return

    url = (
        f"https://api.telegram.org/bot"
        f"{BOT_TOKEN}/sendMessage"
    )

    response = S.post(
        url,
        json={
            "chat_id": CHAT_ID,
            "text": message,
            "disable_web_page_preview": True
        },
        timeout=TIMEOUT
    )

    response.raise_for_status()


def make_message(symbol, lbank, result, gap):

    return (
        "🎯 PUMP HUNTER LBANK PRO V1\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🪙 {symbol}\n"
        f"🏦 LBank Contract: {lbank['symbol']}\n"
        "⏱ TIMEFRAME: 1H CLOSED\n"
        "🟢 LONG ONLY\n"
        f"💰 Binance Price: {result['price']:.10g}\n"
        f"💰 LBank Price: {lbank['price']:.10g}\n"
        f"📏 Price Gap: {gap:.2f}%\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🔥 SIGNALS: {len(result['signals'])}\n"
        f"🏹 {' | '.join(result['signals'])}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"📊 RSI: {result['rsi']:.2f}\n"
        f"📈 RVOL: {result['rvol']:.2f}x\n"
        f"ADX: {result['adx']:.2f}\n"
        f"📍 Support Distance: {result['support_dist']:.2f}%\n"
        f"🧭 4H Trend: {result['htf']}\n"
        f"📐 EMA Stack: {'YES' if result['ema_stack'] else 'NO'}\n"
        f"🕯 Candle: {result['candle_time']}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "⚠️ Candle data: Binance USDT-M Futures\n"
        "⚠️ Contract/price check: LBank Futures\n"
        "Check LBank spread and order book before entry."
    )


# -------------------- MAIN SCAN --------------------

def main():

    start = time.time()

    log.info("PUMP HUNTER LBANK PRO V1 STARTED")

    lbank_contracts = get_lbank_contracts()
    binance_symbols = get_binance_symbols()

    common = [
        (symbol, info)
        for symbol, info in lbank_contracts.items()
        if symbol in binance_symbols
    ]

    common.sort(
        key=lambda item: item[1]["turnover"],
        reverse=True
    )

    common = common[:SCAN_TOP]

    log.info(
        "LBank=%d | Binance=%d | Common=%d",
        len(lbank_contracts),
        len(binance_symbols),
        len(common)
    )

    if not common:
        raise RuntimeError(
            "No common USDT perpetual contracts found."
        )

    state = load_state()

    checked = 0
    alerts = 0
    errors = 0

    for symbol, lbank in common:

        try:

            df1h = get_klines(symbol, "1h", 300)
            df4h = get_klines(symbol, "4h", 230)

            if len(df1h) < 220 or len(df4h) < 205:
                continue

            binance_price = float(
                df1h["close"].iloc[-1]
            )

            gap = (
                abs(binance_price - lbank["price"])
                / lbank["price"] * 100
            )

            if gap > MAX_GAP:
                log.info(
                    "%s skipped: price gap %.2f%%",
                    symbol, gap
                )
                continue

            checked += 1

            result = calculate_signals(
                df1h, df4h
            )

            if not result:
                continue

            fresh = filter_new_signals(
                state,
                symbol,
                result["signals"],
                df1h["open_time"].iloc[-1]
            )

            if not fresh:
                continue

            result["signals"] = fresh

            message = make_message(
                symbol,
                lbank,
                result,
                gap
            )

            send_telegram(message)

            alerts += 1

            log.info(
                "%s => %s",
                symbol,
                ",".join(fresh)
            )

            if alerts >= MAX_ALERTS:
                break

        except Exception as e:

            errors += 1
            log.warning("%s error: %s", symbol, e)

    save_state(state)

    log.info(
        "SCAN COMPLETE | checked=%d | alerts=%d | errors=%d | %.1fs",
        checked,
        alerts,
        errors,
        time.time() - start
    )


if __name__ == "__main__":
    main()
