
import os
import time
import threading
import logging
import requests
import numpy as np
import pandas as pd
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

VERSION = "PUMP HUNTER OKX PRO V25.8 (STAR)"
OKX_BASE = "https://www.okx.com"
HUNT_MODE = os.getenv("HUNT_MODE", "1").strip() == "1"
TV_PARITY_MODE = (
    os.getenv("TV_PARITY_MODE", "1" if HUNT_MODE else "0").strip() == "1"
)
MATCH_INDICATOR_MODE = (
    os.getenv(
        "MATCH_INDICATOR_MODE",
        "1" if TV_PARITY_MODE else "0"
    ).strip() == "1"
)

SCAN_TOP = int(os.getenv("SCAN_TOP", "200"))
OHLC_LIMIT = int(os.getenv("OHLC_LIMIT", "300"))
DAILY_LIMIT = int(os.getenv("DAILY_LIMIT", "120"))
MIN_1H_CANDLES = int(os.getenv("MIN_1H_CANDLES", "220"))
MIN_4H_CANDLES = int(os.getenv("MIN_4H_CANDLES", "220"))
MIN_AGE_DAYS = int(os.getenv("MIN_AGE_DAYS", "60"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "4"))
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "15"))
TELEGRAM_RETRIES = int(os.getenv("TELEGRAM_RETRIES", "3"))

PRICE_GAP_LIMIT = float(
    os.getenv("PRICE_GAP_LIMIT", "0.20" if HUNT_MODE else "0.035")
)
MIN_VOLUME_24H = float(
    os.getenv(
        "MIN_VOLUME_24H",
        "0" if MATCH_INDICATOR_MODE else "3000000"
    )
)

EXCLUDED_NON_CRYPTO_BASES = {
    "NG", "AAPL", "MRNA", "SQQQ", "UVXY", "SOXL", "SOXS",
    "SPY", "QQQ", "FLNC", "ANTHROPIC", "INTW", "SKUU", "MUU",
    "USO", "UNG", "BOIL", "KOLD", "OIL", "GAS",
    "XAU", "XAG", "XPT", "XPD",
}

SUPPORT_LENGTH = int(os.getenv("SUPPORT_LENGTH", "30"))
PIVOT_LENGTH = int(os.getenv("PIVOT_LENGTH", "5"))
SWEEP_LOOKBACK = int(os.getenv("SWEEP_LOOKBACK", "20"))
SWEEP_BARS = int(os.getenv("SWEEP_BARS", "10"))
RECENT_STRUCTURE_BARS = int(os.getenv("RECENT_STRUCTURE_BARS", "10"))
COMPRESSION_BARS = int(os.getenv("COMPRESSION_BARS", "5"))

EARLY_MIN_RVOL = float(
    os.getenv("EARLY_MIN_RVOL", "1.0" if HUNT_MODE else "1.2")
)
EARLY_RVOL_FLOOR = float(
    os.getenv("EARLY_RVOL_FLOOR", "0.75" if HUNT_MODE else "0.85")
)
EARLY_MIN_CLOSE_POS = float(os.getenv("EARLY_MIN_CLOSE_POS", "0.60"))
EARLY_MIN_SCORE = int(os.getenv("EARLY_MIN_SCORE", "2"))
EARLY2_MIN_RVOL = float(
    os.getenv("EARLY2_MIN_RVOL", "0.75" if HUNT_MODE else "1.0")
)
EARLY_SUPPORT_FILTER = os.getenv("EARLY_SUPPORT_FILTER", "1") == "1"
EARLY_MAX_SUPPORT_DIST = float(os.getenv("EARLY_MAX_SUPPORT_DIST", "10"))

PUMP_MIN_RVOL = float(os.getenv("PUMP_MIN_RVOL", "1.3"))
PUMP_MAX_RSI = float(
    os.getenv("PUMP_MAX_RSI", "85" if HUNT_MODE else "75")
)
RANGE_MIN_RVOL = float(os.getenv("RANGE_MIN_RVOL", "1.5"))
BO_MIN_RVOL = float(os.getenv("BO_MIN_RVOL", "1.5"))

HUNTER_VOLUME_MULT = float(os.getenv("HUNTER_VOLUME_MULT", "2.5"))
HUNTER_BODY_ATR = float(os.getenv("HUNTER_BODY_ATR", "1.5"))
HUNTER_MAX_SUPPORT_DIST = float(os.getenv("HUNTER_MAX_SUPPORT_DIST", "5"))
HUNTER_MAX_RISE = float(os.getenv("HUNTER_MAX_RISE", "10"))
HUNTER_MIN_CLOSE_POS = float(os.getenv("HUNTER_MIN_CLOSE_POS", "0.70"))
HUNTER_RANGE_LOOKBACK = int(os.getenv("HUNTER_RANGE_LOOKBACK", "10"))
HUNTER_SQUEEZE_BARS = int(os.getenv("HUNTER_SQUEEZE_BARS", "10"))
HUNTER_NEED_TREND = os.getenv("HUNTER_NEED_TREND", "0") == "1"

STAR_ADX_MIN = float(os.getenv("STAR_ADX_MIN", "26"))
STAR_ADX_MAX = float(os.getenv("STAR_ADX_MAX", "40"))
STAR_RSI_MIN = float(os.getenv("STAR_RSI_MIN", "56"))
STAR_RSI_MAX = float(os.getenv("STAR_RSI_MAX", "76"))
STAR_RVOL_MIN = float(os.getenv("STAR_RVOL_MIN", "0.75"))
STAR_RVOL_MAX = float(os.getenv("STAR_RVOL_MAX", "1.70"))
STAR_MAX_SIGNALS = int(os.getenv("STAR_MAX_SIGNALS", "2"))
STAR_MAX_STRENGTH = float(os.getenv("STAR_MAX_STRENGTH", "90"))

RS_BARS = int(os.getenv("RS_BARS", "24"))
RS_MIN = float(os.getenv("RS_MIN", "3.0"))

STOP_ATR_MULT = float(os.getenv("STOP_ATR_MULT", "1.5"))
MAX_STOP_PERCENT = float(os.getenv("MAX_STOP_PERCENT", "8"))
TP1_R_MULT = float(os.getenv("TP1_R_MULT", "1.5"))
TP2_R_MULT = float(os.getenv("TP2_R_MULT", "3.0"))

EARLY_MIN_ADX = float(
    os.getenv("EARLY_MIN_ADX", "0" if HUNT_MODE else "12")
)
EARLY_MIN_HTF = int(
    os.getenv("EARLY_MIN_HTF", "1" if HUNT_MODE else "2")
)
STRONG_MIN_HTF = int(
    os.getenv("STRONG_MIN_HTF", "1" if HUNT_MODE else "2")
)
MIN_STRENGTH_TO_SEND = float(
    os.getenv("MIN_STRENGTH_TO_SEND", "0" if HUNT_MODE else "45")
)

DEDUPE_BY_CANDLE = os.getenv("DEDUPE_BY_CANDLE", "1") == "1"

LOG_FILE = os.getenv("LOG_FILE", "signals_log.csv")
STATE_FILE = os.getenv("STATE_FILE", "signal_state.json")
DIAGNOSTICS_FILE = os.getenv("DIAGNOSTICS_FILE", "diagnostics.csv")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger("PUMP_HUNTER")

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 PumpHunter/25.8",
    "Accept": "application/json",
})

STATE_LOCK = threading.Lock()
LOG_LOCK = threading.Lock()


def safe_float(value, default=0.0):
    try:
        result = float(value)
        if np.isfinite(result):
            return result
    except (TypeError, ValueError, OverflowError):
        pass
    return default


def safe_int(value, default=0):
    try:
        return int(float(value))
    except (TypeError, ValueError, OverflowError):
        return default


def clamp(value, low, high):
    return max(low, min(high, value))


def now_ms():
    return int(time.time() * 1000)


def timeframe_ms(timeframe):
    mapping = {
        "1H": 60 * 60 * 1000,
        "4H": 4 * 60 * 60 * 1000,
        "1D": 24 * 60 * 60 * 1000,
        "1W": 7 * 24 * 60 * 60 * 1000,
    }
    return mapping.get(timeframe.upper(), 60 * 60 * 1000)


def http_get(path, params=None):
    url = OKX_BASE + path
    response = SESSION.get(
        url,
        params=params,
        timeout=REQUEST_TIMEOUT
    )
    response.raise_for_status()
    payload = response.json()

    if not isinstance(payload, dict):
        raise ValueError("Invalid OKX response")

    if str(payload.get("code", "0")) != "0":
        raise RuntimeError(
            f"OKX API error: {payload.get('code')} "
            f"{payload.get('msg', '')}"
        )

    return payload.get("data", [])


def get_instruments():
    data = http_get(
        "/api/v5/public/instruments",
        {"instType": "SWAP"}
    )

    instruments = []
    for item in data:
        if not isinstance(item, dict):
            continue

        inst_id = str(item.get("instId", "")).upper()
        if not is_allowed_crypto_swap(item):
            continue

        instruments.append(item)

    return instruments


def is_allowed_crypto_swap(item):
    if not isinstance(item, dict):
        return False

    inst_id = str(item.get("instId", "")).upper()
    quote = str(item.get("settleCcy", "")).upper()
    inst_type = str(item.get("instType", "")).upper()
    ct_type = str(item.get("ctType", "")).lower()

    if not inst_id.endswith("-USDT-SWAP"):
        return False

    parts = inst_id.split("-")
    if len(parts) != 3:
        return False

    base = parts[0]
    if base in EXCLUDED_NON_CRYPTO_BASES:
        return False

    if quote and quote != "USDT":
        return False

    if inst_type and inst_type != "SWAP":
        return False

    if ct_type and ct_type not in ("linear", "inverse"):
        return False

    return True


def get_tickers():
    data = http_get("/api/v5/market/tickers", {"instType": "SWAP"})
    result = {}

    for item in data:
        if not isinstance(item, dict):
            continue

        inst_id = str(item.get("instId", "")).upper()
        if not inst_id.endswith("-USDT-SWAP"):
            continue

        result[inst_id] = item

    return result


def get_candles(inst_id, bar="1H", limit=300):
    data = http_get(
        "/api/v5/market/history-candles",
        {
            "instId": inst_id,
            "bar": bar,
            "limit": str(limit),
        }
    )

    if not data:
        return pd.DataFrame()

    rows = []
    duration = timeframe_ms(bar)
    current_time = now_ms()

    for row in data:
        if not isinstance(row, (list, tuple)) or len(row) < 9:
            continue

        ts = safe_int(row[0])
        if ts <= 0:
            continue

        confirm = str(row[8]).strip()
        if confirm != "1":
            continue

        if ts + duration > current_time:
            continue

        rows.append({
            "timestamp": ts,
            "open": safe_float(row[1]),
            "high": safe_float(row[2]),
            "low": safe_float(row[3]),
            "close": safe_float(row[4]),
            "volume": safe_float(row[5]),
            "vol_ccy": safe_float(row[6]),
            "vol_quote": safe_float(row[7]),
        })

    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame(rows)
    df = df.drop_duplicates(subset=["timestamp"])
    df = df.sort_values("timestamp").reset_index(drop=True)

    for col in ("open", "high", "low", "close", "volume"):
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.dropna(
        subset=["open", "high", "low", "close", "volume"]
    ).reset_index(drop=True)

    return df


def candles_fresh(df, timeframe):
    if df is None or df.empty:
        return False

    duration = timeframe_ms(timeframe)
    latest_ts = safe_int(df.iloc[-1]["timestamp"])
    age = now_ms() - (latest_ts + duration)

    return 0 <= age < duration


def calculate_ema(series, length):
    return series.ewm(
        span=length,
        adjust=False,
        min_periods=length
    ).mean()


def calculate_rsi(series, length=14):
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1 / length,
        adjust=False,
        min_periods=length
    ).mean()

    avg_loss = loss.ewm(
        alpha=1 / length,
        adjust=False,
        min_periods=length
    ).mean()

    rs = avg_gain / avg_loss.replace(0, np.nan)
    rsi = 100 - (100 / (1 + rs))
    return rsi.fillna(50)


def calculate_atr(df, length=14):
    high = df["high"]
    low = df["low"]
    close = df["close"]

    prev_close = close.shift(1)

    tr = pd.concat(
        [
            high - low,
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1
    ).max(axis=1)

    return tr.ewm(
        alpha=1 / length,
        adjust=False,
        min_periods=length
    ).mean()


def calculate_adx(df, length=14):
    high = df["high"]
    low = df["low"]
    close = df["close"]

    up_move = high.diff()
    down_move = -low.diff()

    plus_dm = pd.Series(
        np.where(
            (up_move > down_move) & (up_move > 0),
            up_move,
            0.0
        ),
        index=df.index
    )

    minus_dm = pd.Series(
        np.where(
            (down_move > up_move) & (down_move > 0),
            down_move,
            0.0
        ),
        index=df.index
    )

    prev_close = close.shift(1)
    tr = pd.concat(
        [
            high - low,
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1
    ).max(axis=1)

    atr = tr.ewm(
        alpha=1 / length,
        adjust=False,
        min_periods=length
    ).mean()

    plus_di = 100 * (
        plus_dm.ewm(
            alpha=1 / length,
            adjust=False,
            min_periods=length
        ).mean() / atr.replace(0, np.nan)
    )

    minus_di = 100 * (
        minus_dm.ewm(
            alpha=1 / length,
            adjust=False,
            min_periods=length
        ).mean() / atr.replace(0, np.nan)
    )

    dx = 100 * (
        (plus_di - minus_di).abs()
        / (plus_di + minus_di).replace(0, np.nan)
    )

    adx = dx.ewm(
        alpha=1 / length,
        adjust=False,
        min_periods=length
    ).mean()

    return adx.fillna(0), plus_di.fillna(0), minus_di.fillna(0)


def calculate_bollinger_width(df, length=20, mult=2):
    close = df["close"]
    basis = close.rolling(length).mean()
    deviation = close.rolling(length).std()
    upper = basis + mult * deviation
    lower = basis - mult * deviation
    return (upper - lower) / basis.replace(0, np.nan)


def calculate_indicators(df):
    if df is None or df.empty:
        return df

    result = df.copy()

    result["ema20"] = calculate_ema(result["close"], 20)
    result["ema50"] = calculate_ema(result["close"], 50)
    result["ema200"] = calculate_ema(result["close"], 200)
    result["rsi"] = calculate_rsi(result["close"], 14)
    result["atr"] = calculate_atr(result, 14)

    adx, plus_di, minus_di = calculate_adx(result, 14)
    result["adx"] = adx
    result["plus_di"] = plus_di
    result["minus_di"] = minus_di

    result["vol_ma20"] = result["volume"].rolling(20).mean()
    result["rvol"] = (
        result["volume"]
        / result["vol_ma20"].replace(0, np.nan)
    ).fillna(0)

    result["bb_width"] = calculate_bollinger_width(result)

    candle_range = (result["high"] - result["low"]).replace(0, np.nan)
    result["close_pos"] = (
        (result["close"] - result["low"]) / candle_range
    ).fillna(0.5)

    result["body"] = (result["close"] - result["open"]).abs()
    result["body_atr"] = (
        result["body"] / result["atr"].replace(0, np.nan)
    ).fillna(0)

    result["bullish"] = result["close"] > result["open"]
    result["bearish"] = result["close"] < result["open"]

    return result


def calculate_support(df, length=SUPPORT_LENGTH):
    if df is None or len(df) < length + 2:
        return np.nan

    return safe_float(
        df["low"].iloc[-length - 1:-1].min(),
        np.nan
    )


def calculate_support_distance(price, support):
    if not np.isfinite(support) or support <= 0:
        return 999.0

    return ((price - support) / support) * 100


def find_pivot_high(df, left=PIVOT_LENGTH, right=PIVOT_LENGTH):
    if df is None or len(df) < left + right + 2:
        return None

    highs = df["high"].values
    pivots = []

    for i in range(left, len(highs) - right):
        window = highs[i - left:i + right + 1]
        if highs[i] == np.max(window):
            pivots.append((i, float(highs[i])))

    return pivots


def find_pivot_low(df, left=PIVOT_LENGTH, right=PIVOT_LENGTH):
    if df is None or len(df) < left + right + 2:
        return None

    lows = df["low"].values
    pivots = []

    for i in range(left, len(lows) - right):
        window = lows[i - left:i + right + 1]
        if lows[i] == np.min(window):
            pivots.append((i, float(lows[i])))

    return pivots


def detect_bos(df):
    if df is None or len(df) < 30:
        return False, np.nan

    pivots = find_pivot_high(df)
    if not pivots:
        return False, np.nan

    last_pivot_index, last_pivot_price = pivots[-1]
    current_close = safe_float(df.iloc[-1]["close"])

    bos = (
        current_close > last_pivot_price
        and last_pivot_index < len(df) - 1
    )

    return bos, last_pivot_price


def detect_sweep(df, lookback=SWEEP_LOOKBACK):
    if df is None or len(df) < lookback + 3:
        return False

    recent = df.iloc[-lookback - 1:-1]
    current = df.iloc[-1]

    previous_low = safe_float(recent["low"].min())
    current_low = safe_float(current["low"])
    current_close = safe_float(current["close"])

    return (
        current_low < previous_low
        and current_close > previous_low
    )


def detect_recent_higher_low(df, bars=RECENT_STRUCTURE_BARS):
    if df is None or len(df) < bars + 10:
        return False

    pivots = find_pivot_low(df)
    if not pivots or len(pivots) < 2:
        return False

    recent_pivots = [
        item for item in pivots
        if item[0] >= len(df) - bars - PIVOT_LENGTH - 1
    ]

    if len(recent_pivots) < 2:
        return False

    return recent_pivots[-1][1] > recent_pivots[-2][1]


def detect_bullish_ob(df):
    if df is None or len(df) < 30:
        return False, np.nan

    atr = safe_float(df.iloc[-1].get("atr", 0))
    if atr <= 0:
        return False, np.nan

    start = max(0, len(df) - 20)
    for i in range(len(df) - 2, start - 1, -1):
        candle = df.iloc[i]
        body = abs(
            safe_float(candle["close"])
            - safe_float(candle["open"])
        )
        vol_ma = safe_float(candle.get("vol_ma20", 0))
        volume = safe_float(candle["volume"])

        if (
            candle["close"] > candle["open"]
            and body >= 0.5 * atr
            and vol_ma > 0
            and volume >= 1.2 * vol_ma
        ):
            return True, safe_float(candle["low"])

    return False, np.nan


def detect_compression(df, bars=COMPRESSION_BARS):
    if df is None or len(df) < 30:
        return False

    atr = df["atr"]
    current_atr = safe_float(atr.iloc[-1])
    average_atr = safe_float(atr.rolling(20).mean().iloc[-1])

    bb_width = df["bb_width"]
    current_width = safe_float(bb_width.iloc[-1])
    average_width = safe_float(bb_width.rolling(20).mean().iloc[-1])

    atr_compressed = (
        average_atr > 0
        and current_atr < average_atr * 0.95
    )

    bb_compressed = (
        average_width > 0
        and current_width < average_width * 0.85
    )

    return atr_compressed or bb_compressed


def detect_fvg_4h(df):
    if df is None or len(df) < 5:
        return False

    for i in range(max(2, len(df) - 10), len(df)):
        if i < 2:
            continue

        previous_high = safe_float(df.iloc[i - 2]["high"])
        current_low = safe_float(df.iloc[i]["low"])

        if current_low > previous_high:
            return True

    return False


def calculate_weekly_display_status(daily_df):
    if daily_df is None or daily_df.empty or len(daily_df) < 30:
        return "UNKNOWN"

    frame = daily_df.copy()
    frame["date"] = pd.to_datetime(
        frame["timestamp"],
        unit="ms",
        utc=True
    )
    frame = frame.set_index("date")

    weekly = frame.resample("W").agg({
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        "volume": "sum",
    }).dropna()

    if len(weekly) < 12:
        return "UNKNOWN"

    # هفته جاری ناقص است و نباید در وضعیت هفتگی استفاده شود.
    weekly = weekly.iloc[:-1]

    if len(weekly) < 11:
        return "UNKNOWN"

    ema10 = calculate_ema(weekly["close"], 10)
    last_close = safe_float(weekly["close"].iloc[-1])
    last_ema = safe_float(ema10.iloc[-1])

    if last_close > last_ema:
        return "BULLISH"

    return "BEARISH"


def calculate_htf_status(df):
    if df is None or df.empty or len(df) < 205:
        return False

    last = df.iloc[-1]
    close = safe_float(last["close"])
    ema200 = safe_float(last["ema200"])

    return close > ema200


def calculate_htf_score(df_1h, df_4h, df_1d):
    score = 0

    for df, ema_name in (
        (df_1h, "ema200"),
        (df_4h, "ema50"),
        (df_1d, "ema50"),
    ):
        if df is None or df.empty:
            continue

        close = safe_float(df.iloc[-1]["close"])
        ema = safe_float(df.iloc[-1].get(ema_name, 0))

        if ema > 0 and close > ema:
            score += 1

    return score


def calculate_btc_regime():
    try:
        df = get_candles("BTC-USDT-SWAP", "1H", OHLC_LIMIT)
        if df.empty or len(df) < 205:
            return {
                "score": 0,
                "bullish": False,
                "change": 0.0,
            }

        df = calculate_indicators(df)
        last = df.iloc[-1]
        close = safe_float(last["close"])
        ema50 = safe_float(last["ema50"])
        ema200 = safe_float(last["ema200"])
        rsi = safe_float(last["rsi"])

        change = 0.0
        if len(df) > RS_BARS:
            old = safe_float(df.iloc[-RS_BARS]["close"])
            if old > 0:
                change = (close / old - 1) * 100

        score = 0

        if close > ema50:
            score += 1
        if close > ema200:
            score += 1
        if rsi >= 50:
            score += 1
        if change > 0:
            score += 1

        return {
            "score": score,
            "bullish": score >= 2,
            "change": change,
        }

    except Exception as exc:
        logger.warning("BTC regime error: %s", exc)
        return {
            "score": 0,
            "bullish": False,
            "change": 0.0,
        }


def calculate_relative_strength(df, btc_change):
    if df is None or len(df) <= RS_BARS:
        return 0.0

    old_price = safe_float(df.iloc[-RS_BARS]["close"])
    current_price = safe_float(df.iloc[-1]["close"])

    if old_price <= 0:
        return 0.0

    coin_change = (current_price / old_price - 1) * 100
    return coin_change - safe_float(btc_change)


def calculate_stop_targets(price, atr):
    price = safe_float(price)
    atr = safe_float(atr)

    if price <= 0 or atr <= 0:
        return 0.0, 0.0, 0.0

    stop_distance = atr * STOP_ATR_MULT
    max_distance = price * MAX_STOP_PERCENT / 100
    stop_distance = min(stop_distance, max_distance)

    stop = price - stop_distance
    risk = price - stop

    tp1 = price + risk * TP1_R_MULT
    tp2 = price + risk * TP2_R_MULT

    return stop, tp1, tp2


def calculate_strength(
    signals,
    rvol,
    adx,
    htf_score,
    btc,
    rs,
    bos,
    sweep,
    higher_low,
    plus_di,
    minus_di
):
    strength = 0.0

    weights = {
        "EARLY": 18,
        "EARLY⚡": 20,
        "EARLY_2": 12,
        "BOS BUY": 20,
        "PUMP": 18,
        "HUNTER": 22,
        "RANGE BREAK": 16,
        "BO": 18,
    }

    for signal in signals:
        strength += weights.get(signal, 0)

    if rvol >= 2.5:
        strength += 12
    elif rvol >= 1.5:
        strength += 8
    elif rvol >= 1.0:
        strength += 4

    if adx >= 30:
        strength += 8
    elif adx >= 20:
        strength += 5

    strength += htf_score * 4

    btc_score = safe_int(btc.get("score", 0))
    if btc_score >= 3:
        strength += 5
    elif btc_score <= 1:
        strength -= 3

    if rs >= 5:
        strength += 8
    elif rs >= RS_MIN:
        strength += 5

    if bos:
        strength += 5
    if sweep:
        strength += 4
    if higher_low:
        strength += 3

    if plus_di > minus_di:
        strength += 3

    if "PUMP" in signals:
        strength += 3
    if "HUNTER" in signals:
        strength += 5

    return clamp(strength, 0, 100)


def is_star_setup(signals, adx, rsi, rvol, strength):
    return (
        "EARLY" in signals
        and len(signals) <= STAR_MAX_SIGNALS
        and STAR_ADX_MIN <= adx <= STAR_ADX_MAX
        and STAR_RSI_MIN <= rsi <= STAR_RSI_MAX
        and STAR_RVOL_MIN <= rvol <= STAR_RVOL_MAX
        and strength <= STAR_MAX_STRENGTH
    )


def compute_tags(signals, adx, rsi, rvol, strength):
    tags = []

    if is_star_setup(signals, adx, rsi, rvol, strength):
        tags.append("STAR")

    if rvol >= 2 and rsi <= 75:
        tags.append("HQ")

    if rsi >= 75:
        tags.append("RSI75")

    if "EARLY" in signals and strength < 40:
        tags.append("WEAK_EARLY")

    return tags


def analyze_signal(
    symbol,
    df_1h,
    df_4h,
    df_1d,
    btc
):
    if (
        df_1h is None or df_4h is None or df_1d is None
        or df_1h.empty or df_4h.empty or df_1d.empty
    ):
        return None

    if (
        len(df_1h) < MIN_1H_CANDLES
        or len(df_4h) < MIN_4H_CANDLES
        or len(df_1d) < 30
    ):
        return None

    if not candles_fresh(df_1h, "1H"):
        return None
    if not candles_fresh(df_4h, "4H"):
        return None
    if not candles_fresh(df_1d, "1D"):
        return None

    df_1h = calculate_indicators(df_1h)
    df_4h = calculate_indicators(df_4h)
    df_1d = calculate_indicators(df_1d)

    if (
        df_1h.iloc[-1][["ema200", "atr", "rsi"]].isna().any()
        or df_4h.iloc[-1][["ema50"]].isna().any()
        or df_1d.iloc[-1][["ema50"]].isna().any()
    ):
        return None

    last = df_1h.iloc[-1]
    previous = df_1h.iloc[-2]

    price = safe_float(last["close"])
    open_price = safe_float(last["open"])
    high = safe_float(last["high"])
    low = safe_float(last["low"])
    atr = safe_float(last["atr"])
    rsi = safe_float(last["rsi"])
    adx = safe_float(last["adx"])
    rvol = safe_float(last["rvol"])
    close_pos = safe_float(last["close_pos"])
    ema20 = safe_float(last["ema20"])
    ema50 = safe_float(last["ema50"])
    ema200 = safe_float(last["ema200"])
    plus_di = safe_float(last["plus_di"])
    minus_di = safe_float(last["minus_di"])

    if price <= 0 or atr <= 0:
        return None

    htf_1h = price > ema200
    htf_4h = (
        safe_float(df_4h.iloc[-1]["close"])
        > safe_float(df_4h.iloc[-1]["ema50"])
    )
    htf_1d = (
        safe_float(df_1d.iloc[-1]["close"])
        > safe_float(df_1d.iloc[-1]["ema50"])
    )

    htf_score = calculate_htf_score(df_1h, df_4h, df_1d)

    # در حالت HUNT، تأیید HTF فقط به روند 1H محدود می‌شود.
    htf_gate = htf_1h if (HUNT_MODE or TV_PARITY_MODE) else (
        htf_score >= EARLY_MIN_HTF
    )

    support = calculate_support(df_1h)
    support_dist = calculate_support_distance(price, support)

    bos, bos_level = detect_bos(df_1h)
    sweep = detect_sweep(df_1h)
    higher_low = detect_recent_higher_low(df_1h)
    compression = detect_compression(df_1h)
    ob_found, ob_price = detect_bullish_ob(df_1h)
    fvg_4h = detect_fvg_4h(df_4h)

    bullish_candle = (
        safe_float(last["close"]) > safe_float(last["open"])
    )

    ema20_context = price > ema20
    ema50_context = (
        True if (HUNT_MODE or TV_PARITY_MODE) else price > ema50
    )
    ema200_context = (
        True if (HUNT_MODE or TV_PARITY_MODE) else price > ema200
    )

    btc_soft = True

    structure_score = sum([
        bool(bos),
        bool(sweep),
        bool(higher_low),
        bool(ob_found),
        bool(fvg_4h),
    ])

    compression_score = bool(compression)

    early_score = (
        int(bool(bos or sweep or higher_low))
        + int(rvol >= 1.2)
        + int(compression_score)
        + int(ob_found)
        + int(fvg_4h)
    )

    support_ok = (
        not EARLY_SUPPORT_FILTER
        or support_dist <= EARLY_MAX_SUPPORT_DIST
    )

    early_signal = (
        rvol >= EARLY_MIN_RVOL
        and rvol >= EARLY_RVOL_FLOOR
        and adx >= EARLY_MIN_ADX
        and 40 <= rsi <= 78
        and ema20_context
        and ema50_context
        and ema200_context
        and bullish_candle
        and close_pos >= EARLY_MIN_CLOSE_POS
        and early_score >= EARLY_MIN_SCORE
        and htf_gate
        and btc_soft
        and support_ok
    )

    early2_signal = (
        rvol >= EARLY2_MIN_RVOL
        and rsi >= 45
        and rsi <= 80
        and bullish_candle
        and close_pos >= 0.55
        and (bos or sweep or higher_low)
        and price > ema20
    )

    bos_signal = (
        bos
        and bullish_candle
        and close_pos >= 0.55
        and rvol >= 0.8
    )

    pump_signal = (
        rvol >= PUMP_MIN_RVOL
        and rsi >= 55
        and rsi <= PUMP_MAX_RSI
        and bullish_candle
        and close_pos >= 0.65
        and price > ema20
    )

    range_high = safe_float(
        df_1h["high"].iloc[-HUNTER_RANGE_LOOKBACK - 1:-1].max()
    )

    range_break_signal = (
        price > range_high
        and rvol >= RANGE_MIN_RVOL
        and bullish_candle
        and close_pos >= 0.65
    )

    recent_low = safe_float(
        df_1h["low"].iloc[-HUNTER_SQUEEZE_BARS:].min()
    )

    rise_from_recent_low = (
        (price / recent_low - 1) * 100
        if recent_low > 0 else 999
    )

    hunter_trend_ok = (
        (price > ema50 and price > ema200)
        if HUNTER_NEED_TREND else True
    )

    hunter_signal = (
        safe_float(last["volume"])
        >= safe_float(last["vol_ma20"]) * HUNTER_VOLUME_MULT
        and safe_float(last["body_atr"]) >= HUNTER_BODY_ATR
        and support_dist <= HUNTER_MAX_SUPPORT_DIST
        and rise_from_recent_low <= HUNTER_MAX_RISE
        and close_pos >= HUNTER_MIN_CLOSE_POS
        and bullish_candle
        and hunter_trend_ok
    )

    previous_week_high = np.nan
    previous_month_high = np.nan

    try:
        daily = df_1d.copy()
        daily["date"] = pd.to_datetime(
            daily["timestamp"],
            unit="ms",
            utc=True
        )
        daily = daily.set_index("date")

        weekly = daily.resample("W").agg({
            "high": "max",
            "close": "last",
            "volume": "sum",
        }).dropna()

        monthly = daily.resample("ME").agg({
            "high": "max",
            "close": "last",
            "volume": "sum",
        }).dropna()

        if len(weekly) >= 2:
            previous_week_high = safe_float(
                weekly["high"].iloc[-2]
            )

        if len(monthly) >= 2:
            previous_month_high = safe_float(
                monthly["high"].iloc[-2]
            )

    except Exception as exc:
        logger.debug("Higher period calculation: %s", exc)

    previous_week_break = (
        np.isfinite(previous_week_high)
        and price > previous_week_high
        and rvol >= BO_MIN_RVOL
    )

    previous_month_break = (
        np.isfinite(previous_month_high)
        and price > previous_month_high
        and rvol >= BO_MIN_RVOL
    )

    bo_signal = previous_week_break or previous_month_break

    signals = []

    if early_signal:
        signals.append("EARLY")

    if early2_signal:
        signals.append("EARLY_2")

    if bos_signal:
        signals.append("BOS BUY")

    if pump_signal:
        signals.append("PUMP")

    if hunter_signal:
        signals.append("HUNTER")

    if range_break_signal:
        signals.append("RANGE BREAK")

    if bo_signal:
        signals.append("BO")

    if not signals:
        return None

    rs = calculate_relative_strength(
        df_1h,
        safe_float(btc.get("change", 0))
    )

    strength = calculate_strength(
        signals=signals,
        rvol=rvol,
        adx=adx,
        htf_score=htf_score,
        btc=btc,
        rs=rs,
        bos=bos,
        sweep=sweep,
        higher_low=higher_low,
        plus_di=plus_di,
        minus_di=minus_di,
    )

    if strength < MIN_STRENGTH_TO_SEND:
        return None

    tags = compute_tags(
        signals,
        adx,
        rsi,
        rvol,
        strength
    )

    stop, tp1, tp2 = calculate_stop_targets(price, atr)

    change_1h = 0.0
    change_4h = 0.0
    change_24h = 0.0

    if len(df_1h) > 1:
        old = safe_float(df_1h.iloc[-2]["close"])
        if old > 0:
            change_1h = (price / old - 1) * 100

    if len(df_1h) > 4:
        old = safe_float(df_1h.iloc[-5]["close"])
        if old > 0:
            change_4h = (price / old - 1) * 100

    if len(df_1h) > 24:
        old = safe_float(df_1h.iloc[-25]["close"])
        if old > 0:
            change_24h = (price / old - 1) * 100

    weekly_status = calculate_weekly_display_status(df_1d)

    return {
        "symbol": symbol,
        "price": price,
        "signals": signals,
        "tags": tags,
        "strength": round(strength, 1),
        "rsi": round(rsi, 1),
        "adx": round(adx, 1),
        "rvol": round(rvol, 2),
        "htf_score": htf_score,
        "htf_1h": htf_1h,
        "htf_4h": htf_4h,
        "htf_1d": htf_1d,
        "weekly_status": weekly_status,
        "btc_score": safe_int(btc.get("score", 0)),
        "btc_change": safe_float(btc.get("change", 0)),
        "rs": round(rs, 2),
        "support": support,
        "support_dist": round(support_dist, 2),
        "bos_level": bos_level,
        "ob_price": ob_price,
        "stop": stop,
        "tp1": tp1,
        "tp2": tp2,
        "change_1h": round(change_1h, 2),
        "change_4h": round(change_4h, 2),
        "change_24h": round(change_24h, 2),
        "candle_ts": safe_int(last["timestamp"]),
        "candle_time": pd.to_datetime(
            safe_int(last["timestamp"]),
            unit="ms",
            utc=True
        ).strftime("%Y-%m-%d %H:%M UTC"),
        "volume_24h": 0.0,
    }


def read_json_file(path, default=None):
    import json

    if default is None:
        default = {}

    if not os.path.exists(path):
        return default

    try:
        with open(path, "r", encoding="utf-8") as file:
            data = json.load(file)
        return data
    except Exception as exc:
        logger.warning("Cannot read %s: %s", path, exc)
        return default


def write_json_file(path, data):
    import json

    temp_path = path + ".tmp"

    try:
        with open(temp_path, "w", encoding="utf-8") as file:
            json.dump(data, file, ensure_ascii=False, indent=2)

        os.replace(temp_path, path)
        return True

    except Exception as exc:
        logger.error("Cannot write %s: %s", path, exc)
        try:
            if os.path.exists(temp_path):
                os.remove(temp_path)
        except OSError:
            pass
        return False


def load_state():
    return read_json_file(STATE_FILE, {})


def save_state(state):
    return write_json_file(STATE_FILE, state)


def load_signal_log():
    if not os.path.exists(LOG_FILE):
        return pd.DataFrame()

    try:
        return pd.read_csv(LOG_FILE)
    except Exception as exc:
        logger.warning("Cannot read signal log: %s", exc)
        return pd.DataFrame()


def append_signal_log(row):
    with LOG_LOCK:
        try:
            frame = pd.DataFrame([row])
            header = not os.path.exists(LOG_FILE)

            frame.to_csv(
                LOG_FILE,
                mode="a",
                header=header,
                index=False,
                encoding="utf-8"
            )
            return True

        except Exception as exc:
            logger.error("Cannot append signal log: %s", exc)
            return False


def get_recent_signal_history(symbol, hours=24):
    frame = load_signal_log()
    if frame.empty or "symbol" not in frame.columns:
        return []

    if "logged_at" not in frame.columns:
        return []

    try:
        frame["logged_at_dt"] = pd.to_datetime(
            frame["logged_at"],
            errors="coerce",
            utc=True
        )

        cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(hours=hours)

        subset = frame[
            (frame["symbol"] == symbol)
            & (frame["logged_at_dt"] >= cutoff)
        ]

        if subset.empty:
            return []

        return subset.sort_values("logged_at_dt").to_dict("records")

    except Exception as exc:
        logger.debug("History error for %s: %s", symbol, exc)
        return []


def format_price(value):
    value = safe_float(value)

    if value == 0:
        return "—"

    if value >= 1000:
        return f"{value:,.2f}"
    if value >= 1:
        return f"{value:.4f}"
    if value >= 0.01:
        return f"{value:.6f}"

    return f"{value:.8f}"


def format_percent(value):
    value = safe_float(value)
    sign = "+" if value >= 0 else ""
    return f"{sign}{value:.2f}%"


def trend_icon(is_bullish):
    return "🟢" if is_bullish else "🔴"


def signal_emoji(signal):
    mapping = {
        "EARLY": "🟡",
        "EARLY⚡": "⚡",
        "EARLY_2": "🟠",
        "BOS BUY": "🚀",
        "PUMP": "🔥",
        "HUNTER": "🎯",
        "RANGE BREAK": "📈",
        "BO": "💥",
    }
    return mapping.get(signal, "🔹")


def build_repeat_text(symbol, current_price):
    history = get_recent_signal_history(symbol, 24)

    if not history:
        return "🆕 First signal in last 24h"

    previous = history[-1]
    previous_price = safe_float(previous.get("price", 0))

    count = len(history)

    if previous_price > 0:
        change = (current_price / previous_price - 1) * 100
        change_text = format_percent(change)
    else:
        change_text = "—"

    return (
        f"🔁 Repeated: {count + 1}x / 24h\n"
        f"↳ Previous price: `{format_price(previous_price)}`\n"
        f"↳ Change since previous: **{change_text}**"
    )


def build_telegram_message(result):
    symbol = result["symbol"]
    price = result["price"]
    signals = result["signals"]
    tags = result.get("tags", [])

    signal_lines = [
        f"{signal_emoji(signal)} **{signal}**"
        for signal in signals
    ]

    tag_text = " ".join(
        f"`{tag}`" for tag in tags
    )

    htf_text = (
        f"1H {trend_icon(result['htf_1h'])}  "
        f"4H {trend_icon(result['htf_4h'])}  "
        f"1D {trend_icon(result['htf_1d'])}  "
        f"1W {trend_icon(result['weekly_status'] == 'BULLISH')}"
    )

    message = (
        f"🪙 **{symbol}**\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"{chr(10).join(signal_lines)}\n"
        f"{tag_text}\n"
        f"\n"
        f"💰 **Price:** `{format_price(price)}`\n"
        f"📊 **RSI:** {result['rsi']}  |  "
        f"**ADX:** {result['adx']}  |  "
        f"**RVOL:** {result['rvol']}x\n"
        f"💪 **Strength:** {result['strength']}/100\n"
        f"📈 **RS vs BTC:** {format_percent(result['rs'])}\n"
        f"🧭 **HTF:** {htf_text}\n"
        f"₿ **BTC Score:** {result['btc_score']}/4\n"
        f"\n"
        f"🛑 **SL:** `{format_price(result['stop'])}`\n"
        f"🎯 **TP1:** `{format_price(result['tp1'])}`\n"
        f"🎯 **TP2:** `{format_price(result['tp2'])}`\n"
        f"\n"
        f"📉 **1H:** {format_percent(result['change_1h'])}  "
        f"**4H:** {format_percent(result['change_4h'])}  "
        f"**24H:** {format_percent(result['change_24h'])}\n"
        f"\n"
        f"{build_repeat_text(symbol, price)}\n"
        f"\n"
        f"🕒 Candle close: `{result['candle_time']}`\n"
        f"⚙️ `{VERSION}`"
    )

    return message


def send_telegram(message):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("Telegram credentials are missing")
        return False

    url = (
        f"https://api.telegram.org/bot"
        f"{TELEGRAM_BOT_TOKEN}/sendMessage"
    )

    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "Markdown",
        "disable_web_page_preview": True,
    }

    for attempt in range(1, TELEGRAM_RETRIES + 1):
        try:
            response = SESSION.post(
                url,
                json=payload,
                timeout=REQUEST_TIMEOUT
            )

            response.raise_for_status()
            data = response.json()

            if data.get("ok"):
                return True

            logger.warning(
                "Telegram API rejected message: %s",
                data
            )

        except Exception as exc:
            logger.warning(
                "Telegram attempt %s/%s failed: %s",
                attempt,
                TELEGRAM_RETRIES,
                exc
            )

        if attempt < TELEGRAM_RETRIES:
            time.sleep(attempt * 2)

    return False


def get_instrument_volume(ticker):
    if not isinstance(ticker, dict):
        return 0.0

    last = safe_float(ticker.get("last"))
    vol_ccy24h = safe_float(ticker.get("volCcy24h"))

    if last <= 0 or vol_ccy24h <= 0:
        return 0.0

    return last * vol_ccy24h


def fetch_symbol_data(symbol):
    try:
        df_1h = get_candles(symbol, "1H", OHLC_LIMIT)
        if df_1h.empty or len(df_1h) < MIN_1H_CANDLES:
            return None

        df_4h = get_candles(symbol, "4H", OHLC_LIMIT)
        if df_4h.empty or len(df_4h) < MIN_4H_CANDLES:
            return None

        df_1d = get_candles(symbol, "1D", DAILY_LIMIT)
        if df_1d.empty or len(df_1d) < 30:
            return None

        if not candles_fresh(df_1h, "1H"):
            return None
        if not candles_fresh(df_4h, "4H"):
            return None
        if not candles_fresh(df_1d, "1D"):
            return None

        return df_1h, df_4h, df_1d

    except Exception as exc:
        logger.debug("%s candle fetch failed: %s", symbol, exc)
        return None


def check_symbol_age(symbol):
    try:
        data = http_get(
            "/api/v5/public/instruments",
            {
                "instType": "SWAP",
                "instId": symbol,
            }
        )

        if not data:
            return False

        item = data[0]
        listing = safe_int(item.get("listTime", 0))

        if listing <= 0:
            return True

        age_days = (now_ms() - listing) / 86400000
        return age_days >= MIN_AGE_DAYS

    except Exception:
        return True


def get_market_candidates():
    instruments = get_instruments()
    tickers = get_tickers()

    candidates = []

    for item in instruments:
        symbol = str(item.get("instId", "")).upper()
        ticker = tickers.get(symbol)

        if not ticker:
            continue

        volume = get_instrument_volume(ticker)

        if volume < MIN_VOLUME_24H:
            continue

        last = safe_float(ticker.get("last"))
        if last <= 0:
            continue

        open24h = safe_float(ticker.get("open24h"))
        if open24h > 0:
            gap = abs(last / open24h - 1)
            if gap > PRICE_GAP_LIMIT:
                continue

        candidates.append({
            "symbol": symbol,
            "volume": volume,
            "last": last,
        })

    candidates.sort(
        key=lambda item: item["volume"],
        reverse=True
    )

    return candidates[:SCAN_TOP]


def process_candidate(candidate, btc):
    symbol = candidate["symbol"]

    if not check_symbol_age(symbol):
        return None

    data = fetch_symbol_data(symbol)
    if data is None:
        return None

    df_1h, df_4h, df_1d = data

    result = analyze_signal(
        symbol,
        df_1h,
        df_4h,
        df_1d,
        btc
    )

    if result is None:
        return None

    result["volume_24h"] = candidate["volume"]
    return result


def signal_key(result):
    if DEDUPE_BY_CANDLE:
        return (
            result["symbol"],
            result["candle_ts"],
            tuple(sorted(result["signals"]))
        )

    return (
        result["symbol"],
        tuple(sorted(result["signals"]))
    )


def filter_duplicates(results, state):
    sent_keys = set(state.get("sent_keys", []))
    new_results = []

    for result in results:
        key = signal_key(result)
        key_string = "|".join([
            str(key[0]),
            str(key[1]),
            str(key[2]),
        ])

        if key_string in sent_keys:
            continue

        result["_state_key"] = key_string
        new_results.append(result)

    return new_results


def update_state(state, results):
    sent_keys = state.get("sent_keys", [])

    for result in results:
        key = result.get("_state_key")
        if key:
            sent_keys.append(key)

    # نگهداری آخرین 3000 کلید برای محدود ماندن فایل
    state["sent_keys"] = sent_keys[-3000:]
    state["updated_at"] = int(time.time())

    return state


def build_log_row(result, delivery):
    return {
        "logged_at": pd.Timestamp.now(tz="UTC").strftime(
            "%Y-%m-%d %H:%M:%S"
        ),
        "symbol": result["symbol"],
        "candle_ts": result["candle_ts"],
        "signals": "|".join(result["signals"]),
        "tags": "|".join(result.get("tags", [])),
        "price": result["price"],
        "strength": result["strength"],
        "btc_score": result["btc_score"],
        "rs": result["rs"],
        "rvol": result["rvol"],
        "adx": result["adx"],
        "rsi": result["rsi"],
        "htf": result["htf_score"],
        "stop": result["stop"],
        "tp1": result["tp1"],
        "tp2": result["tp2"],
        "r1h": result["change_1h"],
        "r4h": result["change_4h"],
        "r24h": result["change_24h"],
        "status": "SIGNAL",
        "delivery": delivery,
        "candle_time": result["candle_time"],
        "volume_24h": result["volume_24h"],
    }


def write_diagnostics(rows):
    if not rows:
        return

    try:
        frame = pd.DataFrame(rows)
        header = not os.path.exists(DIAGNOSTICS_FILE)

        frame.to_csv(
            DIAGNOSTICS_FILE,
            mode="a",
            header=header,
            index=False,
            encoding="utf-8"
        )

    except Exception as exc:
        logger.warning("Diagnostics write failed: %s", exc)


def summarize_results(results):
    counts = Counter()

    for result in results:
        for signal in result.get("signals", []):
            counts[signal] += 1

    return counts


def main():
    started = time.time()

    logger.info("=" * 65)
    logger.info("%s", VERSION)
    logger.info("HUNT_MODE=%s", HUNT_MODE)
    logger.info("TV_PARITY_MODE=%s", TV_PARITY_MODE)
    logger.info("MATCH_INDICATOR_MODE=%s", MATCH_INDICATOR_MODE)
    logger.info("SCAN_TOP=%s", SCAN_TOP)
    logger.info("=" * 65)

    state = load_state()

    try:
        candidates = get_market_candidates()
    except Exception as exc:
        logger.exception("Cannot load market candidates: %s", exc)
        return

    logger.info("Candidates selected: %s", len(candidates))

    try:
        btc = calculate_btc_regime()
    except Exception as exc:
        logger.warning("BTC regime failed: %s", exc)
        btc = {
            "score": 0,
            "bullish": False,
            "change": 0.0,
        }

    logger.info(
        "BTC regime: score=%s change=%s",
        btc["score"],
        btc["change"]
    )

    results = []
    diagnostics = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(process_candidate, candidate, btc): candidate
            for candidate in candidates
        }

        for future in as_completed(futures):
            candidate = futures[future]

            try:
                result = future.result()

                if result:
                    results.append(result)
                    logger.info(
                        "SIGNAL %s | %s | strength=%s | rvol=%s",
                        result["symbol"],
                        ",".join(result["signals"]),
                        result["strength"],
                        result["rvol"]
                    )

            except Exception as exc:
                logger.warning(
                    "Candidate error %s: %s",
                    candidate.get("symbol"),
                    exc
                )

    results.sort(
        key=lambda item: (
            item["strength"],
            item["rvol"]
        ),
        reverse=True
    )

    logger.info("Signals found: %s", len(results))

    new_results = filter_duplicates(results, state)

    logger.info(
        "New signals after dedupe: %s",
        len(new_results)
    )

    sent = 0
    failed_delivery = 0
    below_strength = 0
    duplicates = len(results) - len(new_results)

    for result in new_results:
        if result["strength"] < MIN_STRENGTH_TO_SEND:
            below_strength += 1
            continue

        message = build_telegram_message(result)
        delivered = send_telegram(message)

        if delivered:
            sent += 1
            delivery = "SENT"
        else:
            failed_delivery += 1
            delivery = "FAILED"

        row = build_log_row(result, delivery)
        append_signal_log(row)

        diagnostics.append({
            "symbol": result["symbol"],
            "signals": "|".join(result["signals"]),
            "strength": result["strength"],
            "rvol": result["rvol"],
            "adx": result["adx"],
            "rsi": result["rsi"],
            "htf": result["htf_score"],
            "btc_score": result["btc_score"],
            "rs": result["rs"],
            "delivery": delivery,
            "candle_ts": result["candle_ts"],
        })

    state = update_state(state, new_results)
    save_state(state)

    write_diagnostics(diagnostics)

    signal_summary = summarize_results(results)

    elapsed = time.time() - started

    logger.info("=" * 65)
    logger.info("SCAN SUMMARY")
    logger.info("Candidates: %s", len(candidates))
    logger.info("Signals: %s", len(results))
    logger.info("New: %s", len(new_results))
    logger.info("Sent: %s", sent)
    logger.info("Failed delivery: %s", failed_delivery)
    logger.info("Duplicates: %s", duplicates)
    logger.info("Below strength: %s", below_strength)
    logger.info("Signal types: %s", dict(signal_summary))
    logger.info("BTC: %s", btc)
    logger.info("Elapsed: %.1f seconds", elapsed)
    logger.info("TOTAL TIME: %.1f seconds", elapsed)


if __name__ == "__main__":
    main()
