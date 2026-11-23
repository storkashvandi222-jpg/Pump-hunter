
import os
import time
import json
import logging
import requests
import numpy as np
import pandas as pd

from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# PUMP HUNTER LBANK PRO V8
# LONG ONLY | CLOSED 1H + 4H
# LBank contracts | Gate -> Bitget -> OKX candles
# Pine-aligned signal logic
# =========================================================

VERSION = "PUMP HUNTER LBANK PRO V8"

SCAN_TOP = 200
OHLC_LIMIT = 300
MIN_CANDLES = 220
MAX_WORKERS = 8

TIMEFRAME_1H = "1h"
TIMEFRAME_4H = "4h"

PRICE_GAP_LIMIT = 0.035
MIN_TURNOVER_USDT = 0

COOLDOWN = {
    "EARLY E": 8,
    "EARLY WARNING": 8,
    "BOS BUY": 10,
    "PUMP": 10,
    "HUNTER": 12,
    "BREAKOUT": 10,
}

STATE_FILE = "signal_state.json"

LBANK_BASE = "https://lbkperp.lbank.com"
GATE_BASE = "https://api.gateio.ws/api/v4"
BITGET_BASE = "https://api.bitget.com"
OKX_BASE = "https://www.okx.com"

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
CHAT_ID = os.getenv("CHAT_ID", "")

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 PUMP-HUNTER-V8",
    "Accept": "application/json",
})

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("PUMP-HUNTER")


# =========================================================
# HTTP
# =========================================================

def get_json(url, params=None, timeout=15):
    response = SESSION.get(
        url,
        params=params,
        timeout=timeout,
    )
    response.raise_for_status()
    return response.json()


def rows_from_response(data):
    if isinstance(data, list):
        return data

    if not isinstance(data, dict):
        return []

    for key in ("data", "result", "list", "rows", "tickers"):
        value = data.get(key)

        if isinstance(value, list):
            return value

        if isinstance(value, dict):
            for subkey in ("list", "rows", "data", "result"):
                subvalue = value.get(subkey)
                if isinstance(subvalue, list):
                    return subvalue

    return []


def safe_float(value, default=0.0):
    try:
        if value is None or value == "":
            return default
        result = float(value)
        if not np.isfinite(result):
            return default
        return result
    except (ValueError, TypeError):
        return default


def first_value(row, keys, default=None):
    for key in keys:
        if key in row and row[key] is not None:
            return row[key]
    return default


# =========================================================
# L BANK CONTRACTS
# =========================================================

def get_lbank_contracts():
    url = LBANK_BASE + "/cfd/openApi/v1/pub/instrument"

    data = get_json(url, params={"productGroup": "SwapU"})
    rows = rows_from_response(data)

    if not rows:
        raise RuntimeError(
            "LBank instrument API returned no contracts"
        )

    contracts = []

    for row in rows:
        if not isinstance(row, dict):
            continue

        symbol = first_value(
            row,
            ["symbol", "instrumentId", "contractCode", "name"],
        )

        if not symbol:
            continue

        symbol = str(symbol).upper().replace("/", "").replace("-", "")

        base = first_value(
            row,
            ["baseCurrency", "baseCoin", "baseAsset"],
        )

        quote = first_value(
            row,
            ["quoteCurrency", "quoteCoin", "quoteAsset"],
            "USDT",
        )

        if base:
            base = str(base).upper()
        else:
            base = symbol.replace("USDT", "")

        if str(quote).upper() != "USDT":
            continue

        if not base or not symbol:
            continue

        if not symbol.endswith("USDT"):
            continue

        if any(x in symbol for x in ("_UMCBL", "_DMCBL")):
            continue

        contracts.append({
            "symbol": symbol,
            "base": base,
            "quote": "USDT",
            "raw": row,
        })

    unique = {}
    for item in contracts:
        unique[item["symbol"]] = item

    result = list(unique.values())

    log.info("LBank valid USDT contracts: %s", len(result))
    return result


def get_lbank_prices():
    """
    Reads LBank public market data.
    Supports multiple possible response field names.
    """

    url = LBANK_BASE + "/cfd/openApi/v1/pub/marketData"

    data = get_json(
        url,
        params={"productGroup": "SwapU"},
    )

    rows = rows_from_response(data)
    prices = {}

    for row in rows:
        if not isinstance(row, dict):
            continue

        symbol = first_value(
            row,
            ["symbol", "instrumentId", "contractCode"],
        )

        price = first_value(
            row,
            ["lastPrice", "last", "close", "price", "markPrice"],
        )

        if not symbol or price is None:
            continue

        symbol = str(symbol).upper().replace("/", "").replace("-", "")
        price = safe_float(price)

        if price > 0:
            prices[symbol] = price

    log.info("LBank market prices: %s", len(prices))
    return prices


# =========================================================
# SYMBOL MAPPING
# =========================================================

def gate_symbol(base):
    return base + "_USDT"


def bitget_symbol(base):
    return base + "USDT"


def okx_symbol(base):
    return base + "-USDT-SWAP"


# =========================================================
# EXCHANGE SYMBOL LISTS
# =========================================================

def get_gate_symbols():
    url = GATE_BASE + "/futures/usdt/contracts"
    rows = get_json(url)

    result = set()

    for row in rows:
        name = str(row.get("name", "")).upper()
        if name.endswith("_USDT"):
            result.add(name)

    log.info("Gate USDT futures symbols: %s", len(result))
    return result


def get_bitget_symbols():
    url = BITGET_BASE + "/api/v2/mix/market/contracts"

    data = get_json(
        url,
        params={"productType": "USDT-FUTURES"},
    )

    rows = rows_from_response(data)
    result = set()

    for row in rows:
        symbol = str(row.get("symbol", "")).upper()
        if symbol.endswith("USDT"):
            result.add(symbol)

    log.info("Bitget USDT futures symbols: %s", len(result))
    return result


def get_okx_symbols():
    url = OKX_BASE + "/api/v5/public/instruments"

    data = get_json(
        url,
        params={"instType": "SWAP"},
    )

    rows = rows_from_response(data)
    result = set()

    for row in rows:
        symbol = str(row.get("instId", "")).upper()

        if symbol.endswith("-USDT-SWAP"):
            result.add(symbol)

    log.info("OKX USDT swap symbols: %s", len(result))
    return result


# =========================================================
# CANDLE NORMALIZATION
# =========================================================

def normalize_candles(rows, timestamp_unit="ms"):
    parsed = []

    for row in rows:
        try:
            if isinstance(row, dict):
                timestamp = first_value(
                    row,
                    ["t", "ts", "timestamp", "time"],
                )
                open_price = first_value(row, ["o", "open"])
                high = first_value(row, ["h", "high"])
                low = first_value(row, ["l", "low"])
                close = first_value(row, ["c", "close"])
                volume = first_value(
                    row,
                    ["sum", "quoteVolume", "volCcyQuote", "volume", "v"],
                    0,
                )

            elif isinstance(row, (list, tuple)) and len(row) >= 6:
                timestamp = row[0]
                open_price = row[1]
                high = row[2]
                low = row[3]
                close = row[4]
                volume = row[6] if len(row) > 6 else row[5]

            else:
                continue

            timestamp = int(float(timestamp))

            if timestamp_unit == "s":
                timestamp *= 1000

            parsed.append({
                "timestamp": timestamp,
                "open": safe_float(open_price),
                "high": safe_float(high),
                "low": safe_float(low),
                "close": safe_float(close),
                "volume": safe_float(volume),
            })

        except Exception:
            continue

    if not parsed:
        return pd.DataFrame()

    df = pd.DataFrame(parsed)
    df = df.drop_duplicates("timestamp")
    df = df.sort_values("timestamp")
    df = df.reset_index(drop=True)

    now_ms = int(time.time() * 1000)

    # Remove the currently forming candle.
    return df[
        df["timestamp"] + 60_000 <= now_ms
    ].reset_index(drop=True)


def validate_ohlc(df, label):
    if df is None or len(df) < MIN_CANDLES:
        count = 0 if df is None else len(df)
        raise ValueError(
            f"{label}: insufficient candles: {count}"
        )

    required = [
        "open", "high", "low", "close", "volume"
    ]

    for column in required:
        if column not in df.columns:
            raise ValueError(f"{label}: missing {column}")

    df = df.replace([np.inf, -np.inf], np.nan)
    df = df.dropna(subset=required)

    if len(df) < MIN_CANDLES:
        raise ValueError(
            f"{label}: insufficient valid candles: {len(df)}"
        )

    return df.reset_index(drop=True)


# =========================================================
# GATE CANDLES
# =========================================================

def fetch_gate_candles(base, timeframe):
    interval = "1h" if timeframe == "1h" else "4h"

    url = GATE_BASE + "/futures/usdt/candlesticks"

    data = get_json(
        url,
        params={
            "contract": gate_symbol(base),
            "interval": interval,
            "limit": OHLC_LIMIT,
        },
    )

    df = normalize_candles(data, timestamp_unit="s")
    return validate_ohlc(df, "Gate")


# =========================================================
# BITGET CANDLES
# =========================================================

def fetch_bitget_candles(base, timeframe):
    granularity = "1H" if timeframe == "1h" else "4H"

    url = BITGET_BASE + "/api/v2/mix/market/candles"

    data = get_json(
        url,
        params={
            "symbol": bitget_symbol(base),
            "productType": "USDT-FUTURES",
            "granularity": granularity,
            "limit": 1000,
        },
    )

    if str(data.get("code")) != "00000":
        raise RuntimeError(
            "Bitget API error: " + str(data.get("msg"))
        )

    df = normalize_candles(
        rows_from_response(data),
        timestamp_unit="ms",
    )

    return validate_ohlc(df, "Bitget")


# =========================================================
# OKX CANDLES
# =========================================================

def fetch_okx_candles(base, timeframe):
    bar = "1H" if timeframe == "1h" else "4H"

    url = OKX_BASE + "/api/v5/market/candles"

    data = get_json(
        url,
        params={
            "instId": okx_symbol(base),
            "bar": bar,
            "limit": str(OHLC_LIMIT),
        },
    )

    if str(data.get("code")) != "0":
        raise RuntimeError(
            "OKX API error: " + str(data.get("msg"))
        )

    rows = rows_from_response(data)
    df = normalize_candles(rows, timestamp_unit="ms")

    return validate_ohlc(df, "OKX")


# =========================================================
# MULTI-SOURCE CANDLE FETCH
# =========================================================

def fetch_candles(base, timeframe):
    errors = []

    sources = [
        ("Gate", fetch_gate_candles),
        ("Bitget", fetch_bitget_candles),
        ("OKX", fetch_okx_candles),
    ]

    for source_name, fetch_function in sources:
        try:
            df = fetch_function(base, timeframe)

            if len(df) >= MIN_CANDLES:
                return df, source_name

        except Exception as exc:
            errors.append(f"{source_name}: {exc}")

    raise RuntimeError(" | ".join(errors))


# =========================================================
# INDICATORS
# =========================================================

def ema(series, length):
    return series.ewm(
        span=length,
        adjust=False,
        min_periods=length,
    ).mean()


def wilder_rma(series, length):
    values = series.astype(float).to_numpy()
    output = np.full(len(values), np.nan)

    valid = np.where(np.isfinite(values))[0]

    if len(valid) < length:
        return pd.Series(output, index=series.index)

    first = valid[0]
    seed_positions = valid[:length]

    if len(seed_positions) < length:
        return pd.Series(output, index=series.index)

    seed_index = seed_positions[-1]
    output[seed_index] = np.mean(values[seed_positions])

    for i in range(seed_index + 1, len(values)):
        if np.isfinite(values[i]):
            output[i] = (
                output[i - 1] * (length - 1) + values[i]
            ) / length
        else:
            output[i] = output[i - 1]

    return pd.Series(output, index=series.index)


def calculate_rsi(close, length=14):
    delta = close.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = wilder_rma(gain, length)
    avg_loss = wilder_rma(loss, length)

    rs = avg_gain / avg_loss.replace(0, np.nan)
    rsi = 100 - (100 / (1 + rs))

    rsi = rsi.where(avg_loss != 0, 100)
    rsi = rsi.where(avg_gain != 0, 0)

    return rsi


def calculate_atr(df, length=14):
    high = df["high"]
    low = df["low"]
    close = df["close"]

    previous_close = close.shift(1)

    tr = pd.concat([
        high - low,
        (high - previous_close).abs(),
        (low - previous_close).abs(),
    ], axis=1).max(axis=1)

    return wilder_rma(tr, length)


def calculate_adx(df, length=14):
    high = df["high"]
    low = df["low"]

    up_move = high.diff()
    down_move = -low.diff()

    plus_dm = pd.Series(
        np.where(
            (up_move > down_move) & (up_move > 0),
            up_move,
            0.0,
        ),
        index=df.index,
    )

    minus_dm = pd.Series(
        np.where(
            (down_move > up_move) & (down_move > 0),
            down_move,
            0.0,
        ),
        index=df.index,
    )

    atr = calculate_atr(df, length)

    plus_di = 100 * wilder_rma(
        plus_dm, length
    ) / atr.replace(0, np.nan)

    minus_di = 100 * wilder_rma(
        minus_dm, length
    ) / atr.replace(0, np.nan)

    dx = (
        100 * (plus_di - minus_di).abs()
        / (plus_di + minus_di).replace(0, np.nan)
    )

    return wilder_rma(dx, length)


def add_indicators(df):
    df = df.copy()

    df["ema20"] = ema(df["close"], 20)
    df["ema50"] = ema(df["close"], 50)
    df["ema200"] = ema(df["close"], 200)

    df["rsi"] = calculate_rsi(df["close"], 14)
    df["atr"] = calculate_atr(df, 14)
    df["adx"] = calculate_adx(df, 14)

    df["vol_ma"] = df["volume"].rolling(20).mean()
    df["rvol"] = (
        df["volume"] / df["vol_ma"].replace(0, np.nan)
    )

    df["support"] = df["low"].rolling(30).min()

    atr_ma = df["atr"].rolling(20).mean()
    atr_compression = df["atr"] < atr_ma * 0.95

    bb_mid = df["close"].rolling(20).mean()
    bb_std = df["close"].rolling(20).std(ddof=0)

    bb_width = (
        4 * bb_std / bb_mid.replace(0, np.nan)
    )

    bb_compression = (
        bb_width < bb_width.rolling(20).mean() * 0.85
    )

    df["compression"] = (
        atr_compression | bb_compression
    ).fillna(False)

    candle_range = (
        df["high"] - df["low"]
    ).replace(0, np.nan)

    df["close_position"] = (
        (df["close"] - df["low"]) / candle_range
    ).fillna(0)

    return df


# =========================================================
# PINE-STYLE MARKET STRUCTURE
# =========================================================

def add_structure(df, pivot_length=5):
    df = df.copy()

    high = df["high"]
    low = df["low"]
    close = df["close"]

    center_high = high.shift(pivot_length)
    center_low = low.shift(pivot_length)

    left_high = (
        high.shift(pivot_length + 1)
        .rolling(pivot_length)
        .max()
    )

    right_high = high.rolling(pivot_length).max()

    left_low = (
        low.shift(pivot_length + 1)
        .rolling(pivot_length)
        .min()
    )

    right_low = low.rolling(pivot_length).min()

    pivot_high_event = (
        center_high.notna()
        & (center_high >= left_high)
        & (center_high > right_high)
    )

    pivot_low_event = (
        center_low.notna()
        & (center_low <= left_low)
        & (center_low < right_low)
    )

    pivot_high_value = center_high.where(pivot_high_event)
    pivot_low_value = center_low.where(pivot_low_event)

    df["last_pivot_high"] = pivot_high_value.ffill()
    df["last_pivot_low"] = pivot_low_value.ffill()

    df["higher_low"] = (
        pivot_low_event
        & (
            center_low
            > df["last_pivot_low"].shift(1)
        )
    ).fillna(False)

    df["bos"] = (
        df["last_pivot_high"].notna()
        & (close > df["last_pivot_high"])
        & (close.shift(1) <= df["last_pivot_high"])
    ).fillna(False)

    previous_low_20 = low.rolling(20).min().shift(1)

    df["sweep"] = (
        (low < previous_low_20)
        & (close > df["last_pivot_low"])
        & (close > df["open"])
    ).fillna(False)

    df["recent_sweep"] = (
        df["sweep"].rolling(10).max().fillna(0) > 0
    )

    return df


# =========================================================
# ORDER BLOCK
# =========================================================

def add_order_block(df):
    df = df.copy()

    ob_top = np.nan
    ob_bottom = np.nan

    tops = []
    bottoms = []

    for i in range(len(df)):
        row = df.iloc[i]

        body = abs(row["close"] - row["open"])
        atr_value = row["atr"]

        strong_bull = (
            row["close"] > row["open"]
            and np.isfinite(atr_value)
            and body >= 0.5 * atr_value
        )

        volume_ok = (
            np.isfinite(row["vol_ma"])
            and row["volume"] >= 1.2 * row["vol_ma"]
        )

        if row["bos"] and strong_bull and volume_ok:
            for offset in range(1, min(11, i + 1)):
                previous = df.iloc[i - offset]

                if previous["close"] < previous["open"]:
                    ob_top = previous["open"]
                    ob_bottom = previous["low"]
                    break

        tops.append(ob_top)
        bottoms.append(ob_bottom)

    df["ob_top"] = tops
    df["ob_bottom"] = bottoms

    df["ob_retest"] = (
        df["ob_top"].notna()
        & (df["low"] <= df["ob_top"])
        & (df["close"] >= df["ob_bottom"])
    )

    return df


# =========================================================
# WEEKLY / MONTHLY BREAKOUT
# =========================================================

def previous_period_high(df4, last_timestamp, period):
    temp = df4.copy()

    temp["date"] = pd.to_datetime(
        temp["timestamp"],
        unit="ms",
        utc=True,
    )

    last_date = pd.to_datetime(
        last_timestamp,
        unit="ms",
        utc=True,
    )

    if period == "week":
        temp["period"] = temp["date"].dt.to_period("W-SUN")
        current_period = last_date.tz_localize(None).to_period("W-SUN")
    else:
        temp["period"] = temp["date"].dt.to_period("M")
        current_period = last_date.tz_localize(None).to_period("M")

    grouped = temp.groupby("period")["high"].max()

    previous_period = current_period - 1

    if previous_period in grouped.index:
        return safe_float(grouped.loc[previous_period], np.nan)

    return np.nan


# =========================================================
# SIGNAL ENGINE
# =========================================================

def analyze_signal(df1, df4):
    df1 = add_indicators(df1)
    df1 = add_structure(df1)
    df1 = add_order_block(df1)

    last = df1.iloc[-1]
    previous = df1.iloc[-2]

    price = safe_float(last["close"])
    rsi = safe_float(last["rsi"], 50)
    rvol = safe_float(last["rvol"], 0)
    adx = safe_float(last["adx"], 0)
    atr = safe_float(last["atr"], 0)

    bullish = last["close"] > last["open"]

    ema50_ok = last["close"] > last["ema50"]
    ema200_ok = last["close"] > last["ema200"]

    recent_sweep = bool(last["recent_sweep"])
    higher_low = bool(last["higher_low"])
    bos = bool(last["bos"])

    compression = bool(last["compression"])

    close_position = safe_float(
        last["close_position"], 0
    )

    signals = []

    # ---------------- EARLY E ----------------

    structure_score = int(
        recent_sweep or higher_low or bos
    )

    volume_score = int(
        rvol >= 1.2
        and bullish
        and close_position >= 0.60
    )

    compression_score = int(compression)

    early_score = (
        structure_score
        + volume_score
        + compression_score
    )

    early = (
        early_score >= 2
        and 40 <= rsi <= 78
        and ema200_ok
        and ema50_ok
    )

    if early:
        signals.append("EARLY E")

    # ---------------- BOS BUY ----------------

    bos_buy = (
        (recent_sweep or higher_low)
        and bos
        and bullish
    )

    if bos_buy:
        signals.append("BOS BUY")

    # ---------------- PUMP ----------------

    pump = (
        bos
        and 45 <= rsi <= 75
        and rvol >= 1.3
        and ema200_ok
    )

    if pump:
        signals.append("PUMP")

    # ---------------- EARLY WARNING ----------------

    ob_retest = bool(last["ob_retest"])

    early_warning = (
        (recent_sweep or higher_low or ob_retest)
        and 45 <= rsi <= 75
        and rvol >= 1.0
        and bullish
        and close_position >= 0.60
        and ema200_ok
    )

    if early_warning:
        signals.append("EARLY WARNING")

    # ---------------- HUNTER ----------------

    previous_atr = safe_float(previous["atr"], 0)
    body = abs(last["close"] - last["open"])

    support = safe_float(last["support"], 0)

    support_distance = (
        (price - support) / support * 100
        if support > 0 else 999
    )

    squeeze_recent = (
        df1["compression"].iloc[-11:-1].any()
    )

    previous_24_low = safe_float(
        df1["low"].iloc[-25:-1].min(),
        price,
    )

    rise_before = (
        (safe_float(previous["close"]) - previous_24_low)
        / previous_24_low * 100
        if previous_24_low > 0 else 999
    )

    range_high = df1["high"].iloc[-11:-1].max()

    range_break = price > range_high

    hunter_structure = bos or range_break

    hunter = (
        rvol >= 2.5
        and previous_atr > 0
        and body >= 1.5 * previous_atr
        and support_distance <= 5
        and squeeze_recent
        and rise_before <= 10
        and close_position >= 0.70
        and hunter_structure
    )

    if hunter:
        signals.append("HUNTER")

    # ---------------- WEEKLY / MONTHLY BREAKOUT ----------------

    timestamp = int(last["timestamp"])

    previous_week_high = previous_period_high(
        df4, timestamp, "week"
    )

    previous_month_high = previous_period_high(
        df4, timestamp, "month"
    )

    weekly_break = (
        np.isfinite(previous_week_high)
        and price > previous_week_high
        and previous["close"] <= previous_week_high
    )

    monthly_break = (
        np.isfinite(previous_month_high)
        and price > previous_month_high
        and previous["close"] <= previous_month_high
    )

    breakout = (
        (weekly_break or monthly_break)
        and rvol >= 1.5
        and bullish
    )

    if breakout:
        signals.append("BREAKOUT")

    # ---------------- 4H DASHBOARD ----------------

    df4 = df4.copy()
    df4["ema50"] = ema(df4["close"], 50)

    last4 = df4.iloc[-1]

    trend4h = (
        "BULLISH"
        if last4["close"] > last4["ema50"]
        else "BEARISH"
    )

    return {
        "price": price,
        "rsi": rsi,
        "rvol": rvol,
        "adx": adx,
        "atr": atr,
        "signals": signals,
        "trend4h": trend4h,
        "support": support,
        "support_distance": support_distance,
        "early_score": early_score,
        "source_note": "",
    }


# =========================================================
# STATE / COOLDOWN
# =========================================================

def load_state():
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as file:
            return json.load(file)
    except Exception:
        return {}


def save_state(state):
    temporary = STATE_FILE + ".tmp"

    with open(temporary, "w", encoding="utf-8") as file:
        json.dump(state, file, ensure_ascii=False, indent=2)

    os.replace(temporary, STATE_FILE)


def fresh_signals(symbol, signals, state, now):
    result = []

    for signal in signals:
        key = f"{symbol}:{signal}"
        previous_time = safe_float(state.get(key), 0)

        cooldown_hours = COOLDOWN.get(signal, 10)

        if now - previous_time >= cooldown_hours * 3600:
            result.append(signal)
            state[key] = now

    return result


# =========================================================
# TELEGRAM
# =========================================================

def send_telegram(message):
    if not BOT_TOKEN or not CHAT_ID:
        log.warning("Telegram credentials are missing")
        return False

    url = (
        f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    )

    try:
        response = SESSION.post(
            url,
            json={
                "chat_id": CHAT_ID,
                "text": message,
                "disable_web_page_preview": True,
            },
            timeout=15,
        )

        response.raise_for_status()
        return True

    except Exception as exc:
        log.error("Telegram send failed: %s", exc)
        return False


def format_signal(symbol, result, source1, source4):
    signal_text = "\n".join(
        f"🔥 {signal}"
        for signal in result["signals"]
    )

    return (
        "🎯 PUMP HUNTER LBANK PRO V8\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🪙 {symbol}\n"
        "⏱ TIMEFRAME: 1H\n"
        "🟢 LONG ONLY\n"
        f"💰 Price: {result['price']:.10g}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"{signal_text}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"📊 RSI: {result['rsi']:.2f}\n"
        f"📈 RVOL: {result['rvol']:.2f}x\n"
        f"ADX: {result['adx']:.2f}\n"
        f"📍 Support: {result['support']:.10g}\n"
        f"📏 Support distance: "
        f"{result['support_distance']:.2f}%\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🕓 4H Trend: {result['trend4h']}\n"
        f"📡 1H Source: {source1}\n"
        f"📡 4H Source: {source4}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "⚠️ Signal based on closed candles"
    )


# =========================================================
# SYMBOL ANALYSIS
# =========================================================

def analyze_symbol(contract, lbank_prices):
    symbol = contract["symbol"]
    base = contract["base"]

    try:
        price_lbank = safe_float(
            lbank_prices.get(symbol)
        )

        df1, source1 = fetch_candles(base, "1h")
        df4, source4 = fetch_candles(base, "4h")

        result = analyze_signal(df1, df4)

        price_signal = result["price"]

        if price_lbank > 0 and price_signal > 0:
            gap = abs(
                price_lbank - price_signal
            ) / price_lbank

            if gap > PRICE_GAP_LIMIT:
                return {
                    "status": "PRICE_GAP",
                    "symbol": symbol,
                    "gap": gap,
                }

        result["lbank_price"] = price_lbank
        result["signals"] = list(result["signals"])

        return {
            "status": "OK",
            "symbol": symbol,
            "result": result,
            "source1": source1,
            "source4": source4,
        }

    except Exception as exc:
        return {
            "status": "ERROR",
            "symbol": symbol,
            "error": str(exc),
        }


# =========================================================
# MAIN
# =========================================================

def main():
    start_time = time.time()

    log.info("=============== %s ===============", VERSION)

    contracts = get_lbank_contracts()
    lbank_prices = get_lbank_prices()

    # Load source symbol lists once per scan.
    gate_symbols = set()
    bitget_symbols = set()
    okx_symbols = set()

    try:
        gate_symbols = get_gate_symbols()
    except Exception as exc:
        log.error("Gate symbol list failed: %s", exc)

    try:
        bitget_symbols = get_bitget_symbols()
    except Exception as exc:
        log.error("Bitget symbol list failed: %s", exc)

    try:
        okx_symbols = get_okx_symbols()
    except Exception as exc:
        log.error("OKX symbol list failed: %s", exc)

    log.info(
        "Source symbols | Gate: %s | Bitget: %s | OKX: %s",
        len(gate_symbols),
        len(bitget_symbols),
        len(okx_symbols),
    )

    # Rank LBank contracts by available LBank turnover if possible.
    def contract_turnover(contract):
        row = contract["raw"]

        return safe_float(first_value(
            row,
            [
                "turnover",
                "quoteVolume",
                "volume24h",
                "amount",
                "volume",
            ],
            0,
        ))

    contracts.sort(
        key=contract_turnover,
        reverse=True,
    )

    selected = contracts[:SCAN_TOP]

    gate_count = 0
    bitget_count = 0
    okx_count = 0
    neither_count = 0

    for contract in selected:
        base = contract["base"]

        has_gate = gate_symbol(base) in gate_symbols
        has_bitget = bitget_symbol(base) in bitget_symbols
        has_okx = okx_symbol(base) in okx_symbols

        gate_count += int(has_gate)
        bitget_count += int(has_bitget)
        okx_count += int(has_okx)

        if not (has_gate or has_bitget or has_okx):
            neither_count += 1

    log.info("Selected LBank contracts: %s", len(selected))
    log.info(
        "Coverage | Gate: %s | Bitget: %s | OKX: %s | Neither: %s",
        gate_count,
        bitget_count,
        okx_count,
        neither_count,
    )

    state = load_state()
    now = time.time()

    scanned = 0
    errors = 0
    price_rejected = 0
    signals_found = 0

    results = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(
                analyze_symbol,
                contract,
                lbank_prices,
            ): contract
            for contract in selected
        }

        for future in as_completed(futures):
            try:
                item = future.result()
                results.append(item)
            except Exception as exc:
                errors += 1
                log.error("Worker error: %s", exc)

    for item in results:
        if item["status"] == "ERROR":
            errors += 1
            log.warning(
                "DATA ERROR | %s | %s",
                item["symbol"],
                item["error"],
            )
            continue

        if item["status"] == "PRICE_GAP":
            price_rejected += 1
            log.warning(
                "PRICE GAP REJECTED | %s | %.2f%%",
                item["symbol"],
                item["gap"] * 100,
            )
            continue

        scanned += 1

        result = item["result"]

        if not result["signals"]:
            continue

        fresh = fresh_signals(
            item["symbol"],
            result["signals"],
            state,
            now,
        )

        if not fresh:
            continue

        result["signals"] = fresh

        message = format_signal(
            item["symbol"],
            result,
            item["source1"],
            item["source4"],
        )

        if send_telegram(message):
            signals_found += len(fresh)
            log.info(
                "SIGNAL SENT | %s | %s",
                item["symbol"],
                ",".join(fresh),
            )

        time.sleep(0.15)

    save_state(state)

    log.info("================ SCAN RESULTS ================")
    log.info("Selected: %s", len(selected))
    log.info("Scanned: %s", scanned)
    log.info("Errors: %s", errors)
    log.info("Price gap rejected: %s", price_rejected)
    log.info("Signals sent: %s", signals_found)
    log.info(
        "Duration: %.1f seconds",
        time.time() - start_time,
    )
    log.info("================ SCAN COMPLETE ===============")


if __name__ == "__main__":
    main()
