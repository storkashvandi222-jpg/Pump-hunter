import os
import time
import logging
import requests
import numpy as np
import pandas as pd

from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed


# =========================================================
# PUMP HUNTER OKX PRO V20
# OKX ONLY | USDT PERPETUAL SWAPS
# LONG ONLY | CLOSED 1H + 4H + 1D
# BTC MARKET REGIME FILTER
# NO COOLDOWN | NO DUPLICATE FILTER
# =========================================================

VERSION = "PUMP HUNTER OKX PRO V20"

OKX_BASE = "https://www.okx.com"

TIMEFRAME_1H = "1H"
TIMEFRAME_4H = "4H"
TIMEFRAME_1D = "1D"

SCAN_TOP = 200
OHLC_LIMIT = 300
DAILY_LIMIT = 100

MIN_CANDLES_1H = 220
MIN_CANDLES_4H = 220
MIN_CANDLES_1D = 60

MAX_WORKERS = 4
REQUEST_TIMEOUT = 15

PRICE_GAP_LIMIT = 0.035

SUPPORT_LENGTH = 30
PIVOT_LENGTH = 5
SWEEP_BARS = 10

RECENT_HL_BARS = 10
RECENT_COMPRESSION_BARS = 5

# EARLY
EARLY_MIN_RVOL = 0.80
EARLY_VOLUME_RVOL = 1.00
EARLY_VOLUME_CLOSE_POS = 0.55
EARLY_MIN_ADX = 15
EARLY_MIN_SCORE = 2

# WARNING
WARNING_MIN_RVOL = 0.80
WARNING_CLOSE_POSITION = 0.50

# PUMP
PUMP_MIN_RVOL = 1.20

# RANGE BREAK
RANGE_BREAK_LOOKBACK = 20
RANGE_BREAK_MIN_RVOL = 1.50

# HUNTER
HUNTER_VOL_MULT = 1.80
HUNTER_BODY_ATR = 1.20
HUNTER_MAX_DIST = 5.0
HUNTER_MAX_RISE = 10.0
HUNTER_CLOSE_POS = 0.60
HUNTER_RANGE_LOOKBACK = 10

# BTC REGIME
BTC_INST_ID = "BTC-USDT-SWAP"
BTC_STRONG_MIN_SCORE = 2
BTC_EARLY_MIN_SCORE = 1


# =========================================================
# LOGGING
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("PUMP_HUNTER")


# =========================================================
# ENVIRONMENT
# =========================================================

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

SESSION = requests.Session()

SESSION.headers.update({
    "User-Agent": "PumpHunterOKX/20.0",
    "Accept": "application/json"
})


# =========================================================
# GENERAL HELPERS
# =========================================================

def get_json(url, params=None, timeout=REQUEST_TIMEOUT):

    try:
        response = SESSION.get(
            url,
            params=params,
            timeout=timeout
        )

        response.raise_for_status()

        data = response.json()

        if not isinstance(data, dict):
            return None

        if str(data.get("code", "0")) != "0":
            logger.warning(
                "API ERROR | %s",
                data.get("msg", "Unknown")
            )
            return None

        return data

    except Exception as exc:

        logger.warning(
            "REQUEST ERROR | %s | %s",
            url,
            exc
        )

        return None


def rows_from_response(data):

    if not data:
        return []

    return data.get("data", [])


def safe_float(value, default=0.0):

    try:

        result = float(value)

        if not np.isfinite(result):
            return default

        return result

    except Exception:

        return default


def safe_bool(value):

    return bool(value)


def percent(value):

    return safe_float(value) * 100.0


def utc_now_ms():

    return int(time.time() * 1000)


def timeframe_ms(timeframe):

    values = {
        "1H": 60 * 60 * 1000,
        "4H": 4 * 60 * 60 * 1000,
        "1D": 24 * 60 * 60 * 1000
    }

    return values[timeframe]


# =========================================================
# OKX INSTRUMENTS
# =========================================================

def get_okx_usdt_swaps():

    url = f"{OKX_BASE}/api/v5/public/instruments"

    data = get_json(
        url,
        params={"instType": "SWAP"}
    )

    rows = rows_from_response(data)

    symbols = []

    for item in rows:

        inst_id = item.get("instId", "")

        if not inst_id.endswith("-USDT-SWAP"):
            continue

        if item.get("settleCcy") != "USDT":
            continue

        if item.get("state") != "live":
            continue

        symbols.append(inst_id)

    logger.info(
        "ACTIVE USDT SWAPS: %s",
        len(symbols)
    )

    return symbols


# =========================================================
# OKX TICKERS
# =========================================================

def get_okx_tickers():

    url = f"{OKX_BASE}/api/v5/market/tickers"

    data = get_json(
        url,
        params={"instType": "SWAP"}
    )

    rows = rows_from_response(data)

    result = {}

    for item in rows:

        inst_id = item.get("instId", "")

        if not inst_id.endswith("-USDT-SWAP"):
            continue

        last_price = safe_float(item.get("last"))

        volume_24h = safe_float(
            item.get("volCcy24h")
        )

        if last_price <= 0:
            continue

        result[inst_id] = {
            "price": last_price,
            "volume_24h": volume_24h
        }

    logger.info(
        "OKX TICKERS: %s",
        len(result)
    )

    return result


# =========================================================
# TOP SYMBOL SELECTION
# =========================================================

def select_top_symbols(symbols, tickers):

    candidates = []

    for symbol in symbols:

        ticker = tickers.get(symbol)

        if not ticker:
            continue

        volume = ticker["volume_24h"]

        if volume <= 0:
            continue

        candidates.append((
            symbol,
            volume
        ))

    candidates.sort(
        key=lambda x: x[1],
        reverse=True
    )

    selected = [
        item[0]
        for item in candidates[:SCAN_TOP]
    ]

    logger.info(
        "SELECTED TOP SYMBOLS: %s",
        len(selected)
    )

    return selected


# =========================================================
# OKX CANDLES
# =========================================================

def fetch_okx_candles(
    inst_id,
    timeframe,
    limit=OHLC_LIMIT,
    enforce_minimum=True
):

    url = f"{OKX_BASE}/api/v5/market/candles"

    data = get_json(
        url,
        params={
            "instId": inst_id,
            "bar": timeframe,
            "limit": str(limit)
        }
    )

    rows = rows_from_response(data)

    if not rows:
        return None

    parsed = []

    now = utc_now_ms()
    duration = timeframe_ms(timeframe)

    for row in rows:

        if len(row) < 9:
            continue

        timestamp = safe_float(row[0])

        if timestamp <= 0:
            continue

        # فقط کندل کاملاً بسته‌شده
        if str(row[8]) != "1":
            continue

        if timestamp + duration > now:
            continue

        parsed.append({
            "timestamp": int(timestamp),
            "open": safe_float(row[1]),
            "high": safe_float(row[2]),
            "low": safe_float(row[3]),
            "close": safe_float(row[4]),
            "volume": safe_float(row[5]),
            "vol_ccy": safe_float(row[6]),
            "vol_quote": safe_float(row[7])
        })

    if not parsed:
        return None

    df = pd.DataFrame(parsed)

    df = df.sort_values(
        "timestamp"
    ).drop_duplicates(
        subset=["timestamp"]
    )

    df = df.reset_index(drop=True)

    minimums = {
        "1H": MIN_CANDLES_1H,
        "4H": MIN_CANDLES_4H,
        "1D": MIN_CANDLES_1D
    }

    minimum = minimums.get(timeframe, 50)

    if enforce_minimum and len(df) < minimum:
        return None

    if len(df) < 30:
        return None

    return df


# =========================================================
# INDICATORS
# =========================================================

def ema(series, length):

    return series.ewm(
        span=length,
        adjust=False
    ).mean()


def rma(series, length):

    return series.ewm(
        alpha=1.0 / length,
        adjust=False
    ).mean()


def calculate_rsi(series, length=14):

    delta = series.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = rma(gain, length)
    avg_loss = rma(loss, length)

    rs = avg_gain / avg_loss.replace(0, np.nan)

    result = 100 - (
        100 / (1 + rs)
    )

    result = result.where(
        avg_loss != 0,
        100
    )

    result = result.where(
        avg_gain != 0,
        0
    )

    return result.fillna(50)


def calculate_atr(df, length=14):

    high = df["high"]
    low = df["low"]
    close = df["close"]

    previous_close = close.shift(1)

    tr = pd.concat(
        [
            high - low,
            (high - previous_close).abs(),
            (low - previous_close).abs()
        ],
        axis=1
    ).max(axis=1)

    return rma(tr, length)


def calculate_adx(df, length=14):

    high = df["high"]
    low = df["low"]

    up_move = high.diff()

    down_move = -low.diff()

    plus_dm = pd.Series(
        np.where(
            (up_move > down_move) & (up_move > 0),
            up_move,
            0
        ),
        index=df.index
    )

    minus_dm = pd.Series(
        np.where(
            (down_move > up_move) & (down_move > 0),
            down_move,
            0
        ),
        index=df.index
    )

    atr_value = calculate_atr(
        df,
        length
    ).replace(0, np.nan)

    plus_di = (
        100 * rma(plus_dm, length) / atr_value
    )

    minus_di = (
        100 * rma(minus_dm, length) / atr_value
    )

    denominator = (
        plus_di + minus_di
    ).replace(0, np.nan)

    dx = (
        100 * (plus_di - minus_di).abs()
        / denominator
    )

    return rma(
        dx.fillna(0),
        length
    )


# =========================================================
# ADD INDICATORS
# =========================================================

def add_indicators(df):

    df = df.copy()

    close = df["close"]
    high = df["high"]
    low = df["low"]
    volume = df["volume"]

    df["ema20"] = ema(close, 20)
    df["ema50"] = ema(close, 50)
    df["ema200"] = ema(close, 200)

    df["rsi"] = calculate_rsi(
        close,
        14
    )

    df["atr"] = calculate_atr(
        df,
        14
    )

    df["adx"] = calculate_adx(
        df,
        14
    )

    df["vol_ma20"] = volume.rolling(
        20
    ).mean()

    df["rvol"] = (
        volume /
        df["vol_ma20"].replace(0, np.nan)
    ).fillna(0)

    df["support"] = low.rolling(
        SUPPORT_LENGTH
    ).min()

    # Bollinger width
    bb_mid = close.rolling(20).mean()

    bb_std = close.rolling(20).std()

    bb_upper = bb_mid + 2 * bb_std
    bb_lower = bb_mid - 2 * bb_std

    df["bb_width"] = (
        (bb_upper - bb_lower)
        / bb_mid.replace(0, np.nan)
    )

    df["atr_percent"] = (
        df["atr"] /
        close.replace(0, np.nan)
    )

    df["compression"] = (
        df["bb_width"] < 0.08
    ) & (
        df["atr_percent"] < 0.06
    )

    candle_range = (
        high - low
    ).replace(0, np.nan)

    df["close_position"] = (
        (close - low) / candle_range
    ).fillna(0.5)

    df["bullish"] = (
        close > df["open"]
    )

    # این بخش همان منطق SMA9/26 نسخه قبلی است،
    # نه محاسبه کامل ابر ایچیموکو.
    df["tenkan"] = close.rolling(9).mean()
    df["kijun"] = close.rolling(26).mean()

    df["ichi_bull"] = (
        df["tenkan"] > df["kijun"]
    )

    df["ichi_cross"] = (
        (df["tenkan"] > df["kijun"]) &
        (
            df["tenkan"].shift(1)
            <= df["kijun"].shift(1)
        )
    )

    df = df.replace(
        [np.inf, -np.inf],
        np.nan
    )

    return df
    # =========================================================
# MARKET STRUCTURE
# =========================================================

def add_structure(df, pivot_length=PIVOT_LENGTH):

    df = df.copy()

    high = df["high"]
    low = df["low"]
    close = df["close"]

    window = pivot_length * 2 + 1

    pivot_high = (
        high.shift(pivot_length)
        .rolling(window)
        .max()
    )

    pivot_low = (
        low.shift(pivot_length)
        .rolling(window)
        .min()
    )

    df["pivot_high"] = np.where(
        high.shift(pivot_length) == pivot_high,
        high.shift(pivot_length),
        np.nan
    )

    df["pivot_low"] = np.where(
        low.shift(pivot_length) == pivot_low,
        low.shift(pivot_length),
        np.nan
    )

    df["last_pivot_high"] = (
        pd.Series(df["pivot_high"], index=df.index)
        .ffill()
    )

    df["last_pivot_low"] = (
        pd.Series(df["pivot_low"], index=df.index)
        .ffill()
    )

    previous_pivot_high = (
        df["last_pivot_high"].shift(1)
    )

    previous_pivot_low = (
        df["last_pivot_low"].shift(1)
    )

    df["bos"] = (
        (close > previous_pivot_high) &
        (close.shift(1) <= previous_pivot_high)
    ).fillna(False)

    # Liquidity sweep:
    # قیمت زیر کف قبلی می‌رود اما بالای آن بسته می‌شود.
    reference_low = low.shift(1).rolling(
        SWEEP_BARS
    ).min()

    df["sweep"] = (
        (low < reference_low) &
        (close > reference_low)
    ).fillna(False)

    # Higher Low
    df["higher_low"] = (
        (low > previous_pivot_low) &
        (low.shift(1) <= previous_pivot_low)
    ).fillna(False)

    df["recent_sweep"] = (
        df["sweep"]
        .rolling(SWEEP_BARS)
        .max()
        .fillna(0)
        .astype(bool)
    )

    df["recent_higher_low"] = (
        df["higher_low"]
        .rolling(RECENT_HL_BARS)
        .max()
        .fillna(0)
        .astype(bool)
    )

    df["recent_bos"] = (
        df["bos"]
        .rolling(RECENT_HL_BARS)
        .max()
        .fillna(0)
        .astype(bool)
    )

    df["recent_compression"] = (
        df["compression"]
        .shift(1)
        .rolling(RECENT_COMPRESSION_BARS)
        .max()
        .fillna(0)
        .astype(bool)
    )

    return df


# =========================================================
# BULLISH ORDER BLOCK
# =========================================================

def add_order_block(df):

    df = df.copy()

    df["ob_bull"] = False
    df["ob_retest"] = False
    df["ob_low"] = np.nan
    df["ob_high"] = np.nan

    if len(df) < 5:
        return df

    for i in range(2, len(df)):

        current = df.iloc[i]

        previous = df.iloc[i - 1]

        if not bool(current.get("bos", False)):
            continue

        atr_value = safe_float(
            current.get("atr")
        )

        vol_ma = safe_float(
            current.get("vol_ma20")
        )

        body = abs(
            safe_float(current["close"])
            - safe_float(current["open"])
        )

        volume = safe_float(
            current["volume"]
        )

        if atr_value <= 0 or vol_ma <= 0:
            continue

        if body < atr_value * 0.50:
            continue

        if volume < vol_ma * 1.20:
            continue

        # کندل قبل از شکست باید نزولی باشد.
        if safe_float(previous["close"]) >= safe_float(previous["open"]):
            continue

        ob_low = safe_float(previous["low"])
        ob_high = safe_float(previous["open"])

        if ob_high <= ob_low:
            continue

        df.loc[df.index[i], "ob_bull"] = True

        df.loc[df.index[i], "ob_low"] = ob_low

        df.loc[df.index[i], "ob_high"] = ob_high

        # بررسی برگشت قیمت به محدوده OB
        recent_start = max(0, i - 5)

        for j in range(recent_start, i + 1):

            candle = df.iloc[j]

            candle_low = safe_float(candle["low"])
            candle_high = safe_float(candle["high"])

            touched = (
                candle_low <= ob_high
                and candle_high >= ob_low
            )

            if touched:

                df.loc[df.index[i], "ob_retest"] = True

                break

    return df


# =========================================================
# WEEKLY / MONTHLY PREVIOUS HIGH
# =========================================================

def previous_period_high(df, period="W"):

    if df is None or len(df) < 10:
        return np.nan

    work = df.copy()

    work["date"] = pd.to_datetime(
        work["timestamp"],
        unit="ms",
        utc=True
    )

    work = work.set_index("date")

    try:

        grouped = work["high"].resample(
            period
        ).max()

        if len(grouped) < 2:
            return np.nan

        return safe_float(
            grouped.iloc[-2],
            np.nan
        )

    except Exception:

        return np.nan


# =========================================================
# BTC MARKET REGIME
# =========================================================

def calculate_btc_regime():

    logger.info(
        "BTC REGIME CHECK STARTED"
    )

    df_1h = fetch_okx_candles(
        BTC_INST_ID,
        "1H",
        limit=230,
        enforce_minimum=False
    )

    df_4h = fetch_okx_candles(
        BTC_INST_ID,
        "4H",
        limit=230,
        enforce_minimum=False
    )

    df_1d = fetch_okx_candles(
        BTC_INST_ID,
        "1D",
        limit=70,
        enforce_minimum=False
    )

    if (
        df_1h is None
        or df_4h is None
        or df_1d is None
    ):
        raise RuntimeError(
            "BTC DATA UNAVAILABLE - SCAN ABORTED"
        )

    if (
        len(df_1h) < 205
        or len(df_4h) < 205
        or len(df_1d) < 55
    ):
        raise RuntimeError(
            "BTC CANDLE HISTORY INSUFFICIENT - SCAN ABORTED"
        )

    df_1h = add_indicators(df_1h)
    df_4h = add_indicators(df_4h)
    df_1d = add_indicators(df_1d)

    last_1h = df_1h.iloc[-1]
    last_4h = df_4h.iloc[-1]
    last_1d = df_1d.iloc[-1]

    bull_1h = (
        safe_float(last_1h["close"])
        > safe_float(last_1h["ema50"])
    )

    bull_4h = (
        safe_float(last_4h["close"])
        > safe_float(last_4h["ema50"])
    )

    bull_1d = (
        safe_float(last_1d["close"])
        > safe_float(last_1d["ema50"])
    )

    score = sum([
        int(bull_1h),
        int(bull_4h),
        int(bull_1d)
    ])

    if score == 3:
        regime = "BULLISH"
    elif score == 2:
        regime = "MIXED-BULLISH"
    elif score == 1:
        regime = "WEAK"
    else:
        regime = "BEARISH"

    result = {
        "score": score,
        "regime": regime,
        "bull_1h": bool(bull_1h),
        "bull_4h": bool(bull_4h),
        "bull_1d": bool(bull_1d),
        "price": safe_float(last_1h["close"])
    }

    logger.info(
        "BTC REGIME | %s | SCORE %s/3 | 1H=%s | 4H=%s | 1D=%s",
        regime,
        score,
        bull_1h,
        bull_4h,
        bull_1d
    )

    return result
    # =========================================================
# DIAGNOSTICS
# =========================================================

DIAG_KEYS = [
    # EARLY
    "E_RVOL",
    "E_ADX",
    "E_RSI",
    "E_EMA50",
    "E_BULLISH",
    "E_SCORE",
    "E_HTF",
    "E_BTC",
    "E_FINAL",

    # WARNING
    "W_STRUCTURE",
    "W_RSI",
    "W_RVOL",
    "W_BULLISH",
    "W_CLOSEPOS",
    "W_EMA50",
    "W_HTF",
    "W_BTC",
    "W_FINAL",

    # BOS
    "BOS_STRUCTURE",
    "BOS_BREAK",
    "BOS_BULLISH",
    "BOS_HTF",
    "BOS_BTC",
    "BOS_FINAL",

    # PUMP
    "PUMP_BOS",
    "PUMP_RSI",
    "PUMP_RVOL",
    "PUMP_HTF",
    "PUMP_BTC",
    "PUMP_FINAL",

    # HUNTER
    "H_SQUEEZE",
    "H_SUPPORT",
    "H_EXPLOSIVE",
    "H_RVOL",
    "H_STRUCTURE",
    "H_RISE",
    "H_CLOSEPOS",
    "H_BTC",
    "H_FINAL",

    # RANGE BREAK
    "R_BREAK",
    "R_RVOL",
    "R_BULLISH",
    "R_CLOSEPOS",
    "R_RSI",
    "R_HTF",
    "R_BTC",
    "R_FINAL",

    # WEEKLY / MONTHLY BO
    "BO_BREAK",
    "BO_RVOL",
    "BO_BULLISH",
    "BO_HTF",
    "BO_BTC",
    "BO_FINAL",

    # CUMULATIVE PASSES
    "E_PASS_01_RVOL",
    "E_PASS_02_ADX",
    "E_PASS_03_RSI",
    "E_PASS_04_EMA50",
    "E_PASS_05_BULLISH",
    "E_PASS_06_SCORE",
    "E_PASS_07_HTF",
    "E_PASS_08_BTC",

    "W_PASS_01_STRUCTURE",
    "W_PASS_02_RSI",
    "W_PASS_03_RVOL",
    "W_PASS_04_BULLISH",
    "W_PASS_05_CLOSEPOS",
    "W_PASS_06_EMA50",
    "W_PASS_07_HTF",
    "W_PASS_08_BTC",

    "BOS_PASS_01_STRUCTURE",
    "BOS_PASS_02_BREAK",
    "BOS_PASS_03_BULLISH",
    "BOS_PASS_04_HTF",
    "BOS_PASS_05_BTC",

    "PUMP_PASS_01_BOS",
    "PUMP_PASS_02_RSI",
    "PUMP_PASS_03_RVOL",
    "PUMP_PASS_04_HTF",
    "PUMP_PASS_05_BTC",

    "H_PASS_01_SQUEEZE",
    "H_PASS_02_SUPPORT",
    "H_PASS_03_EXPLOSIVE",
    "H_PASS_04_RVOL",
    "H_PASS_05_STRUCTURE",
    "H_PASS_06_RISE",
    "H_PASS_07_CLOSEPOS",
    "H_PASS_08_BTC",

    "R_PASS_01_BREAK",
    "R_PASS_02_RVOL",
    "R_PASS_03_BULLISH",
    "R_PASS_04_CLOSEPOS",
    "R_PASS_05_RSI",
    "R_PASS_06_HTF",
    "R_PASS_07_BTC",

    "BO_PASS_01_BREAK",
    "BO_PASS_02_RVOL",
    "BO_PASS_03_BULLISH",
    "BO_PASS_04_HTF",
    "BO_PASS_05_BTC"
]


DIAG_GROUPS = {
    "EARLY": [
        "E_RVOL", "E_ADX", "E_RSI", "E_EMA50",
        "E_BULLISH", "E_SCORE", "E_HTF", "E_BTC",
        "E_FINAL"
    ],

    "WARNING": [
        "W_STRUCTURE", "W_RSI", "W_RVOL",
        "W_BULLISH", "W_CLOSEPOS", "W_EMA50",
        "W_HTF", "W_BTC", "W_FINAL"
    ],

    "BOS": [
        "BOS_STRUCTURE", "BOS_BREAK",
        "BOS_BULLISH", "BOS_HTF",
        "BOS_BTC", "BOS_FINAL"
    ],

    "PUMP": [
        "PUMP_BOS", "PUMP_RSI", "PUMP_RVOL",
        "PUMP_HTF", "PUMP_BTC", "PUMP_FINAL"
    ],

    "HUNTER": [
        "H_SQUEEZE", "H_SUPPORT", "H_EXPLOSIVE",
        "H_RVOL", "H_STRUCTURE", "H_RISE",
        "H_CLOSEPOS", "H_BTC", "H_FINAL"
    ],

    "RANGE_BREAK": [
        "R_BREAK", "R_RVOL", "R_BULLISH",
        "R_CLOSEPOS", "R_RSI", "R_HTF",
        "R_BTC", "R_FINAL"
    ],

    "BO": [
        "BO_BREAK", "BO_RVOL", "BO_BULLISH",
        "BO_HTF", "BO_BTC", "BO_FINAL"
    ]
}


def new_diagnostics():

    return {
        key: 0
        for key in DIAG_KEYS
    }


def cumulative_pass(diag, prefix, gates):

    passed = True

    for index, (name, condition) in enumerate(gates, 1):

        passed = passed and bool(condition)

        key = (
            f"{prefix}_PASS_{index:02d}_{name}"
        )

        if passed and key in diag:
            diag[key] += 1


def add_diag(diag, key, condition):

    if condition:
        diag[key] += 1


# =========================================================
# SIGNAL ANALYSIS
# =========================================================

def analyze_signal(
    df_1h,
    df_4h,
    df_1d,
    btc
):

    df_1h = add_indicators(df_1h)
    df_1h = add_structure(df_1h)
    df_1h = add_order_block(df_1h)

    df_4h = add_indicators(df_4h)
    df_1d = add_indicators(df_1d)

    if (
        len(df_1h) < 205
        or len(df_4h) < 205
        or len(df_1d) < 55
    ):
        return None

    last = df_1h.iloc[-1]
    prev = df_1h.iloc[-2]

    last_4h = df_4h.iloc[-1]
    last_1d = df_1d.iloc[-1]

    price = safe_float(last["close"])

    if price <= 0:
        return None

    rsi_value = safe_float(last["rsi"])
    rvol = safe_float(last["rvol"])
    adx_value = safe_float(last["adx"])

    close_pos = safe_float(
        last["close_position"]
    )

    atr_value = safe_float(last["atr"])

    ema50 = safe_float(last["ema50"])

    bullish = safe_bool(last["bullish"])

    above_ema50 = price > ema50

    # HTF SCORE
    htf_score = sum([
        int(
            price > safe_float(last["ema200"])
        ),
        int(
            safe_float(last_4h["close"])
            > safe_float(last_4h["ema50"])
        ),
        int(
            safe_float(last_1d["close"])
            > safe_float(last_1d["ema50"])
        )
    ])

    # BTC CONTEXT
    btc_score = int(btc["score"])

    btc_early_ok = (
        btc_score >= BTC_EARLY_MIN_SCORE
    )

    btc_strong_ok = (
        btc_score >= BTC_STRONG_MIN_SCORE
    )

    recent_sweep = safe_bool(
        last["recent_sweep"]
    )

    recent_hl = safe_bool(
        last["recent_higher_low"]
    )

    recent_bos = safe_bool(
        last["recent_bos"]
    )

    bos_now = safe_bool(
        last["bos"]
    )

    ob_retest = safe_bool(
        last["ob_retest"]
    )

    recent_compression = safe_bool(
        last["recent_compression"]
    )

    # =====================================================
    # EARLY SCORE
    # =====================================================

    early_structure_score = sum([
        int(recent_sweep),
        int(recent_hl),
        int(recent_bos),
        int(ob_retest)
    ])

    early_volume_score = int(
        rvol >= EARLY_VOLUME_RVOL
        and bullish
        and close_pos >= EARLY_VOLUME_CLOSE_POS
    )

    early_compression_score = int(
        recent_compression
    )

    early_score = (
        early_structure_score
        + early_volume_score
        + early_compression_score
    )

    # =====================================================
    # EARLY E GATES
    # =====================================================

    early_gates = [
        ("RVOL", rvol >= EARLY_MIN_RVOL),
        ("ADX", adx_value >= EARLY_MIN_ADX),
        ("RSI", 40 <= rsi_value <= 78),
        ("EMA50", above_ema50),
        ("BULLISH", bullish),
        ("SCORE", early_score >= EARLY_MIN_SCORE),
        ("HTF", htf_score >= 1),
        ("BTC", btc_early_ok)
    ]

    for name, condition in early_gates:

        add_diag(
            diag={},
            key="",
            condition=False
        )

    diag = new_diagnostics()

    for key, condition in zip(
        [
            "E_RVOL",
            "E_ADX",
            "E_RSI",
            "E_EMA50",
            "E_BULLISH",
            "E_SCORE",
            "E_HTF",
            "E_BTC"
        ],
        [item[1] for item in early_gates]
    ):
        add_diag(diag, key, condition)

    cumulative_pass(
        diag,
        "E",
        early_gates
    )

    early_signal = all(
        condition
        for _, condition in early_gates
    )

    add_diag(
        diag,
        "E_FINAL",
        early_signal
    )

    # =====================================================
    # WARNING
    # =====================================================

    warning_structure = (
        recent_sweep
        or recent_hl
        or ob_retest
        or recent_bos
    )

    warning_gates = [
        ("STRUCTURE", warning_structure),
        ("RSI", 45 <= rsi_value <= 78),
        ("RVOL", rvol >= WARNING_MIN_RVOL),
        ("BULLISH", bullish),
        ("CLOSEPOS", close_pos >= WARNING_CLOSE_POSITION),
        ("EMA50", above_ema50),
        ("HTF", htf_score >= 1),
        ("BTC", btc_early_ok)
    ]

    warning_keys = [
        "W_STRUCTURE", "W_RSI", "W_RVOL",
        "W_BULLISH", "W_CLOSEPOS", "W_EMA50",
        "W_HTF", "W_BTC"
    ]

    for key, (_, condition) in zip(
        warning_keys,
        warning_gates
    ):
        add_diag(diag, key, condition)

    cumulative_pass(
        diag,
        "W",
        warning_gates
    )

    warning_signal = all(
        condition
        for _, condition in warning_gates
    )

    add_diag(
        diag,
        "W_FINAL",
        warning_signal
    )

    # =====================================================
    # BOS BUY
    # =====================================================

    bos_structure = (
        recent_sweep or recent_hl
    )

    bos_gates = [
        ("STRUCTURE", bos_structure),
        ("BREAK", bos_now),
        ("BULLISH", bullish),
        ("HTF", htf_score >= 2),
        ("BTC", btc_strong_ok)
    ]

    bos_keys = [
        "BOS_STRUCTURE",
        "BOS_BREAK",
        "BOS_BULLISH",
        "BOS_HTF",
        "BOS_BTC"
    ]

    for key, (_, condition) in zip(
        bos_keys,
        bos_gates
    ):
        add_diag(diag, key, condition)

    cumulative_pass(
        diag,
        "BOS",
        bos_gates
    )

    bos_signal = all(
        condition
        for _, condition in bos_gates
    )

    add_diag(
        diag,
        "BOS_FINAL",
        bos_signal
    )

    # =====================================================
    # PUMP
    # =====================================================

    pump_gates = [
        ("BOS", bos_now),
        ("RSI", 45 <= rsi_value <= 75),
        ("RVOL", rvol >= PUMP_MIN_RVOL),
        ("HTF", htf_score >= 2),
        ("BTC", btc_strong_ok)
    ]

    pump_keys = [
        "PUMP_BOS",
        "PUMP_RSI",
        "PUMP_RVOL",
        "PUMP_HTF",
        "PUMP_BTC"
    ]

    for key, (_, condition) in zip(
        pump_keys,
        pump_gates
    ):
        add_diag(diag, key, condition)

    cumulative_pass(
        diag,
        "PUMP",
        pump_gates
    )

    pump_signal = all(
        condition
        for _, condition in pump_gates
    )

    add_diag(
        diag,
        "PUMP_FINAL",
        pump_signal
    )

    # =====================================================
    # HUNTER
    # =====================================================

    recent = df_1h.iloc[-HUNTER_RANGE_LOOKBACK-1:-1]

    squeeze = bool(
        recent["compression"].any()
    ) if len(recent) else False

    support = safe_float(
        last["support"]
    )

    support_distance = (
        abs(price - support) / price * 100
        if support > 0 else 999
    )

    previous_atr = safe_float(
        prev["atr"]
    )

    candle_body = abs(
        safe_float(last["close"])
        - safe_float(last["open"])
    )

    explosive = (
        previous_atr > 0
        and candle_body >= previous_atr * HUNTER_BODY_ATR
    )

    hunter_rvol = (
        rvol >= HUNTER_VOL_MULT
    )

    hunter_structure = (
        bos_now
        or (
            price > safe_float(
                df_1h["high"].iloc[-HUNTER_RANGE_LOOKBACK-1:-1].max()
            )
        )
    )

    lookback_close = safe_float(
        df_1h["close"].iloc[-HUNTER_RANGE_LOOKBACK-1]
    )

    rise_before = (
        (price / lookback_close - 1) * 100
        if lookback_close > 0 else 999
    )

    hunter_gates = [
        ("SQUEEZE", squeeze),
        ("SUPPORT", support_distance <= HUNTER_MAX_DIST),
        ("EXPLOSIVE", explosive),
        ("RVOL", hunter_rvol),
        ("STRUCTURE", hunter_structure),
        ("RISE", rise_before <= HUNTER_MAX_RISE),
        ("CLOSEPOS", close_pos >= HUNTER_CLOSE_POS),
        ("BTC", btc_strong_ok)
    ]

    hunter_keys = [
        "H_SQUEEZE",
        "H_SUPPORT",
        "H_EXPLOSIVE",
        "H_RVOL",
        "H_STRUCTURE",
        "H_RISE",
        "H_CLOSEPOS",
        "H_BTC"
    ]

    for key, (_, condition) in zip(
        hunter_keys,
        hunter_gates
    ):
        add_diag(diag, key, condition)

    cumulative_pass(
        diag,
        "H",
        hunter_gates
    )

    hunter_signal = all(
        condition
        for _, condition in hunter_gates
    )

    add_diag(
        diag,
        "H_FINAL",
        hunter_signal
    )

    # =====================================================
    # RANGE BREAK
    # =====================================================

    previous_range = df_1h[
        "high"
    ].iloc[-RANGE_BREAK_LOOKBACK-1:-1].max()

    range_break = (
        price > safe_float(previous_range)
        and safe_float(prev["close"])
        <= safe_float(previous_range)
    )

    range_gates = [
        ("BREAK", range_break),
        ("RVOL", rvol >= RANGE_BREAK_MIN_RVOL),
        ("BULLISH", bullish),
        ("CLOSEPOS", close_pos >= 0.60),
        ("RSI", 45 <= rsi_value <= 78),
        ("HTF", htf_score >= 2),
        ("BTC", btc_strong_ok)
    ]

    range_keys = [
        "R_BREAK", "R_RVOL", "R_BULLISH",
        "R_CLOSEPOS", "R_RSI", "R_HTF",
        "R_BTC"
    ]

    for key, (_, condition) in zip(
        range_keys,
        range_gates
    ):
        add_diag(diag, key, condition)

    cumulative_pass(
        diag,
        "R",
        range_gates
    )

    range_signal = all(
        condition
        for _, condition in range_gates
    )

    add_diag(
        diag,
        "R_FINAL",
        range_signal
    )

    # =====================================================
    # WEEKLY / MONTHLY BREAKOUT
    # =====================================================

    weekly_high = previous_period_high(
        df_1h,
        "W"
    )

    monthly_high = previous_period_high(
        df_1h,
        "MS"
    )

    weekly_break = (
        np.isfinite(weekly_high)
        and price > weekly_high
    )

    monthly_break = (
        np.isfinite(monthly_high)
        and price > monthly_high
    )

    bo_break = (
        weekly_break or monthly_break
    )

    bo_gates = [
        ("BREAK", bo_break),
        ("RVOL", rvol >= 1.30),
        ("BULLISH", bullish),
        ("HTF", htf_score >= 2),
        ("BTC", btc_strong_ok)
    ]

    bo_keys = [
        "BO_BREAK",
        "BO_RVOL",
        "BO_BULLISH",
        "BO_HTF",
        "BO_BTC"
    ]

    for key, (_, condition) in zip(
        bo_keys,
        bo_gates
    ):
        add_diag(diag, key, condition)

    cumulative_pass(
        diag,
        "BO",
        bo_gates
    )

    bo_signal = all(
        condition
        for _, condition in bo_gates
    )

    add_diag(
        diag,
        "BO_FINAL",
        bo_signal
    )

    # =====================================================
    # SIGNAL LIST
    # =====================================================

    signals = []

    if early_signal:
        signals.append("EARLY E")

    if warning_signal:
        signals.append("EARLY⚡")

    if bos_signal:
        signals.append("BOS BUY")

    if pump_signal:
        signals.append("PUMP")

    if hunter_signal:
        signals.append("HUNTER")

    if range_signal:
        signals.append("RANGE BREAK")

    if bo_signal:
        signals.append("BO")

    # =====================================================
    # HUNTER STOP LOSS / TARGETS
    # =====================================================

    stop_loss = np.nan
    target_1 = np.nan
    target_2 = np.nan

    if hunter_signal and atr_value > 0:

        stop_loss = price - atr_value * 1.5

        risk = price - stop_loss

        target_1 = price + risk * 1.5

        target_2 = price + risk * 3.0

    return {
        "price": price,
        "rsi": rsi_value,
        "rvol": rvol,
        "adx": adx_value,
        "close_position": close_pos,
        "htf_score": htf_score,
        "btc_score": btc_score,
        "btc_regime": btc["regime"],
        "btc_1h": btc["bull_1h"],
        "btc_4h": btc["bull_4h"],
        "btc_1d": btc["bull_1d"],
        "early_score": early_score,
        "signals": signals,
        "strength": 0,
        "stop_loss": stop_loss,
        "target_1": target_1,
        "target_2": target_2,
        "weekly_high": weekly_high,
        "monthly_high": monthly_high,
        "support": support,
        "diagnostics": diag
    }
    # =========================================================
# SIGNAL STRENGTH
# =========================================================

def calculate_signal_strength(result):

    signals = result.get("signals", [])

    score = 0

    weights = {
        "EARLY E": 15,
        "EARLY⚡": 10,
        "BOS BUY": 20,
        "PUMP": 25,
        "HUNTER": 25,
        "RANGE BREAK": 20,
        "BO": 15
    }

    for signal in signals:
        score += weights.get(signal, 0)

    rvol = safe_float(result.get("rvol"))
    adx = safe_float(result.get("adx"))
    htf = int(result.get("htf_score", 0))
    btc = int(result.get("btc_score", 0))

    if rvol >= 1.5:
        score += 8
    elif rvol >= 1.2:
        score += 5
    elif rvol >= 1.0:
        score += 3

    if adx >= 30:
        score += 6
    elif adx >= 25:
        score += 4
    elif adx >= 20:
        score += 2

    score += htf * 3
    score += btc * 2

    if result.get("early_score", 0) >= 3:
        score += 4

    if "HUNTER" in signals:
        score += 5

    if "PUMP" in signals:
        score += 4

    return min(100, int(score))


# =========================================================
# TELEGRAM FORMAT
# =========================================================

def format_price(value):

    value = safe_float(value)

    if value <= 0:
        return "N/A"

    if value >= 1000:
        return f"{value:,.2f}"

    if value >= 1:
        return f"{value:.5f}".rstrip("0").rstrip(".")

    return f"{value:.8f}".rstrip("0").rstrip(".")


def signal_emoji(signal):

    emojis = {
        "EARLY E": "🟢",
        "EARLY⚡": "⚡",
        "BOS BUY": "🚀",
        "PUMP": "🔥",
        "HUNTER": "🎯",
        "RANGE BREAK": "📈",
        "BO": "💥"
    }

    return emojis.get(signal, "🟢")


def build_telegram_message(symbol, result):

    signals = result.get("signals", [])

    signal_text = "\n".join(
        f"{signal_emoji(signal)} <b>{signal}</b>"
        for signal in signals
    )

    price = format_price(
        result["price"]
    )

    rsi = safe_float(result["rsi"])
    rvol = safe_float(result["rvol"])
    adx = safe_float(result["adx"])

    strength = int(
        result.get("strength", 0)
    )

    btc_regime = result.get(
        "btc_regime",
        "UNKNOWN"
    )

    htf_score = result.get(
        "htf_score",
        0
    )

    btc_score = result.get(
        "btc_score",
        0
    )

    if strength >= 80:
        strength_emoji = "🔥"
    elif strength >= 60:
        strength_emoji = "🟢"
    elif strength >= 40:
        strength_emoji = "🟡"
    else:
        strength_emoji = "⚪"

    lines = [
        "━━━━━━━━━━━━━━━━━━",
        f"🪙 <b>{symbol}</b>",
        "━━━━━━━━━━━━━━━━━━",
        "",
        signal_text,
        "",
        f"💰 Price: <code>{price}</code>",
        f"📊 RSI: <b>{rsi:.1f}</b>",
        f"📦 RVOL: <b>{rvol:.2f}x</b>",
        f"💪 ADX: <b>{adx:.1f}</b>",
        f"{strength_emoji} Strength: <b>{strength}/100</b>",
        "",
        f"⏱ HTF Score: <b>{htf_score}/3</b>",
        f"₿ BTC Regime: <b>{btc_regime}</b>",
        f"BTC Score: <b>{btc_score}/3</b>",
        (
            "BTC 1H / 4H / 1D: "
            f"{'🟢' if result['btc_1h'] else '🔴'} / "
            f"{'🟢' if result['btc_4h'] else '🔴'} / "
            f"{'🟢' if result['btc_1d'] else '🔴'}"
        )
    ]

    if "HUNTER" in signals:

        lines.extend([
            "",
            "━━━━━━━━━━━━━━━━━━",
            "🎯 <b>HUNTER TRADE LEVELS</b>",
            f"🛑 SL: <code>{format_price(result['stop_loss'])}</code>",
            f"🎯 TP1: <code>{format_price(result['target_1'])}</code>",
            f"🚀 TP2: <code>{format_price(result['target_2'])}</code>"
        ])

    if np.isfinite(
        safe_float(result.get("weekly_high"), np.nan)
    ):
        lines.append(
            "📅 Weekly High: "
            f"<code>{format_price(result['weekly_high'])}</code>"
        )

    if np.isfinite(
        safe_float(result.get("monthly_high"), np.nan)
    ):
        lines.append(
            "🗓 Monthly High: "
            f"<code>{format_price(result['monthly_high'])}</code>"
        )

    lines.extend([
        "",
        "━━━━━━━━━━━━━━━━━━",
        f"<i>{VERSION}</i>"
    ])

    return "\n".join(lines)


# =========================================================
# TELEGRAM SENDER
# =========================================================

def send_telegram(message):

    if not TELEGRAM_BOT_TOKEN:
        logger.warning(
            "TELEGRAM_BOT_TOKEN NOT CONFIGURED"
        )
        return False

    if not TELEGRAM_CHAT_ID:
        logger.warning(
            "TELEGRAM_CHAT_ID NOT CONFIGURED"
        )
        return False

    url = (
        "https://api.telegram.org/bot"
        f"{TELEGRAM_BOT_TOKEN}/sendMessage"
    )

    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "HTML",
        "disable_web_page_preview": True
    }

    try:

        response = SESSION.post(
            url,
            json=payload,
            timeout=REQUEST_TIMEOUT
        )

        response.raise_for_status()

        data = response.json()

        if not data.get("ok"):
            logger.error(
                "TELEGRAM ERROR: %s",
                data
            )
            return False

        return True

    except Exception as exc:

        logger.error(
            "TELEGRAM SEND FAILED: %s",
            exc
        )

        return False


# =========================================================
# ANALYZE ONE SYMBOL
# =========================================================

def analyze_symbol(symbol, ticker, btc):

    try:

        df_1h = fetch_okx_candles(
            symbol,
            TIMEFRAME_1H,
            OHLC_LIMIT
        )

        df_4h = fetch_okx_candles(
            symbol,
            TIMEFRAME_4H,
            OHLC_LIMIT
        )

        df_1d = fetch_okx_candles(
            symbol,
            TIMEFRAME_1D,
            DAILY_LIMIT
        )

        if (
            df_1h is None
            or df_4h is None
            or df_1d is None
        ):
            return None

        result = analyze_signal(
            df_1h,
            df_4h,
            df_1d,
            btc
        )

        if result is None:
            return None

        # اختلاف قیمت تیکر با آخرین کندل بسته‌شده
        ticker_price = safe_float(
            ticker.get("price")
        )

        candle_price = safe_float(
            result["price"]
        )

        if ticker_price <= 0 or candle_price <= 0:
            return None

        price_gap = abs(
            ticker_price - candle_price
        ) / candle_price

        if price_gap > PRICE_GAP_LIMIT:

            logger.warning(
                "PRICE GAP REJECTED | %s | %.2f%%",
                symbol,
                price_gap * 100
            )

            return None

        if not result["signals"]:
            return {
                "symbol": symbol,
                "result": result
            }

        result["strength"] = (
            calculate_signal_strength(result)
        )

        return {
            "symbol": symbol,
            "result": result
        }

    except Exception as exc:

        logger.warning(
            "ANALYZE ERROR | %s | %s",
            symbol,
            exc
        )

        return None


# =========================================================
# DIAGNOSTIC REPORT
# =========================================================

def print_diagnostic_report(
    diag_counts,
    analyzed_count
):

    logger.info("")
    logger.info("=" * 55)
    logger.info("PUMP HUNTER DIAGNOSTIC REPORT")
    logger.info("ANALYZED SYMBOLS: %s", analyzed_count)
    logger.info("=" * 55)

    for group, keys in DIAG_GROUPS.items():

        logger.info("")
        logger.info("[%s]", group)

        for key in keys:

            value = diag_counts.get(
                key,
                0
            )

            logger.info(
                "%-28s : %s",
                key,
                value
            )

    logger.info("")
    logger.info("=" * 55)


# =========================================================
# MAIN SCANNER
# =========================================================

def main():

    started = time.time()

    logger.info("=" * 60)
    logger.info(VERSION)
    logger.info("LONG ONLY | OKX ONLY")
    logger.info("CLOSED 1H + 4H + 1D")
    logger.info("=" * 60)

    # -----------------------------------------------------
    # STEP 1: BTC REGIME
    # -----------------------------------------------------

    try:

        btc = calculate_btc_regime()

    except Exception as exc:

        logger.error(
            "BTC FILTER FAILED: %s",
            exc
        )

        logger.error(
            "SCAN ABORTED - NO SIGNALS SENT"
        )

        return

    # -----------------------------------------------------
    # STEP 2: OKX CONTRACTS
    # -----------------------------------------------------

    symbols = get_okx_usdt_swaps()

    if not symbols:

        logger.error(
            "NO ACTIVE OKX USDT SWAPS"
        )

        return

    # -----------------------------------------------------
    # STEP 3: TICKERS
    # -----------------------------------------------------

    tickers = get_okx_tickers()

    if not tickers:

        logger.error(
            "NO OKX TICKERS"
        )

        return

    # -----------------------------------------------------
    # STEP 4: TOP 200
    # -----------------------------------------------------

    selected = select_top_symbols(
        symbols,
        tickers
    )

    if not selected:

        logger.error(
            "NO SYMBOLS SELECTED"
        )

        return

    logger.info(
        "SCAN START | SYMBOLS=%s | BTC=%s",
        len(selected),
        btc["regime"]
    )

    # -----------------------------------------------------
    # STEP 5: DIAGNOSTICS
    # -----------------------------------------------------

    diag_counts = {
        key: 0
        for key in DIAG_KEYS
    }

    analyzed_count = 0
    error_count = 0
    signal_count = 0

    signal_summary = {
        "EARLY E": 0,
        "EARLY⚡": 0,
        "BOS BUY": 0,
        "PUMP": 0,
        "HUNTER": 0,
        "RANGE BREAK": 0,
        "BO": 0
    }

    # -----------------------------------------------------
    # STEP 6: PARALLEL SCAN
    # -----------------------------------------------------

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {
            executor.submit(
                analyze_symbol,
                symbol,
                tickers[symbol],
                btc
            ): symbol

            for symbol in selected
            if symbol in tickers
        }

        for future in as_completed(futures):

            symbol = futures[future]

            try:

                item = future.result()

                if item is None:

                    error_count += 1
                    continue

                result = item["result"]

                analyzed_count += 1

                for key, value in result[
                    "diagnostics"
                ].items():

                    if value:
                        diag_counts[key] += value

                signals = result["signals"]

                if not signals:
                    continue

                signal_count += 1

                for signal in signals:

                    signal_summary[signal] += 1

                message = build_telegram_message(
                    symbol,
                    result
                )

                logger.info(
                    "SIGNAL | %s | %s | STRENGTH=%s",
                    symbol,
                    ",".join(signals),
                    result["strength"]
                )

                send_telegram(message)

                # جلوگیری از فشار بیش از حد به تلگرام
                time.sleep(0.15)

            except Exception as exc:

                error_count += 1

                logger.warning(
                    "FUTURE ERROR | %s | %s",
                    symbol,
                    exc
                )

    # -----------------------------------------------------
    # STEP 7: FINAL REPORT
    # -----------------------------------------------------

    logger.info("")
    logger.info("=" * 60)
    logger.info("SCAN COMPLETED")
    logger.info("=" * 60)

    logger.info(
        "VERSION: %s",
        VERSION
    )

    logger.info(
        "ACTIVE SWAPS: %s",
        len(symbols)
    )

    logger.info(
        "TICKERS: %s",
        len(tickers)
    )

    logger.info(
        "SELECTED: %s",
        len(selected)
    )

    logger.info(
        "ANALYZED: %s",
        analyzed_count
    )

    logger.info(
        "ERRORS / REJECTED: %s",
        error_count
    )

    logger.info(
        "SYMBOLS WITH SIGNALS: %s",
        signal_count
    )

    logger.info(
        "BTC REGIME: %s (%s/3)",
        btc["regime"],
        btc["score"]
    )

    logger.info("")
    logger.info("SIGNAL SUMMARY")

    for signal, count in signal_summary.items():

        logger.info(
            "%-15s : %s",
            signal,
            count
        )

    print_diagnostic_report(
        diag_counts,
        analyzed_count
    )

    logger.info(
        "TOTAL TIME: %.1f seconds",
        time.time() - started
    )

    logger.info(
        "SCAN FINISHED"
    )


# =========================================================
# ENTRY POINT
# =========================================================

if __name__ == "__main__":

    main()
