# =========================================================
# SMART MONEY V1
# INDEPENDENT OKX LONG SCANNER
# =========================================================

import os
import time
import json
import logging
import threading
import requests
import numpy as np
import pandas as pd

from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================================================
# CONFIGURATION
# =========================================================

VERSION = "SMART MONEY V1.0"

OKX_BASE = "https://www.okx.com"

QUOTE = "USDT"

TOP_N = 180

MIN_VOLUME_24H = 3_000_000

MAX_WORKERS = 5

REQUEST_TIMEOUT = 15

CANDLE_LIMIT = 220

TELEGRAM_RETRIES = 3

# =========================================================
# SIGNAL SETTINGS
# =========================================================

MIN_SCORE = 55

MIN_RVOL = 1.15

MAX_RSI = 78

MIN_CLOSE_POSITION = 0.60

# =========================================================
# RISK SETTINGS
# =========================================================

ATR_PERIOD = 14

SL_ATR = 1.5

TP1_R = 1.5

TP2_R = 3.0

# =========================================================
# FILE SETTINGS
# =========================================================

LOG_FILE = "smart_money_signals.csv"

STATE_FILE = "smart_money_state.json"

DIAG_FILE = "smart_money_diagnostics.csv"

# =========================================================
# TELEGRAM
# =========================================================

TELEGRAM_BOT_TOKEN = os.getenv(
    "TELEGRAM_BOT_TOKEN", ""
)

TELEGRAM_CHAT_ID = os.getenv(
    "TELEGRAM_CHAT_ID", ""
)

# =========================================================
# LOGGING
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("SMART_MONEY")

# =========================================================
# HTTP SESSION
# =========================================================

SESSION = requests.Session()

SESSION.headers.update({
    "User-Agent": "SMART-MONEY-V1"
})

SESSION_LOCK = threading.Lock()

# =========================================================
# TIMEFRAME SETTINGS
# =========================================================

TF_MS = {
    "1H": 60 * 60 * 1000,
    "4H": 4 * 60 * 60 * 1000,
    "1D": 24 * 60 * 60 * 1000,
}

# =========================================================
# BASIC HELPERS
# =========================================================

def safe_float(value, default=0.0):

    try:

        result = float(value)

        if not np.isfinite(result):
            return default

        return result

    except Exception:

        return default


def utc_now_ms():

    return int(time.time() * 1000)


def make_key(symbol, candle_ts):

    return f"{symbol}:{int(candle_ts)}"


# =========================================================
# HTTP REQUEST
# =========================================================

def get_json(path, params=None, retries=3):

    url = OKX_BASE + path

    for attempt in range(retries):

        try:

            response = SESSION.get(
                url,
                params=params,
                timeout=REQUEST_TIMEOUT
            )

            if response.status_code == 429:

                time.sleep(2 * (attempt + 1))

                continue

            response.raise_for_status()

            data = response.json()

            if data.get("code") != "0":

                logger.warning(
                    "OKX ERROR: %s",
                    data.get("msg")
                )

                return None

            return data.get("data", [])

        except Exception as exc:

            logger.warning(
                "REQUEST ERROR | %s | %s",
                path,
                exc
            )

            time.sleep(1.5 * (attempt + 1))

    return None


# =========================================================
# OKX INSTRUMENTS
# =========================================================


EXCLUDED_NON_CRYPTO_BASES = {
    "WTI", "BRENT", "OIL", "CRUDE", "USOIL", "UKOIL", "XTI", "XBR",
    "NATGAS", "NG", "GAS", "LNG",
    "AAPL", "TSLA", "NVDA", "MSFT", "AMZN", "META", "GOOGL", "GOOG", "NFLX", "COIN",
    "MSTR", "AMD", "INTC", "ORCL", "IBM", "CRM", "AVGO", "QCOM", "MU", "ADBE",
    "CSCO", "PYPL", "SHOP", "UBER", "ABNB", "DIS", "NKE", "BA", "JPM", "BAC",
    "WFC", "C", "GS", "MS", "V", "MA", "XOM", "CVX", "PFE", "MRNA", "JNJ",
    "LLY", "UNH", "COST", "WMT", "KO", "PEP", "MCD", "SBUX", "T", "VZ",
    "F", "GM", "CAT", "GE", "PLTR", "SNOW", "PANW", "CRWD", "ARM", "SMCI",
    "DELL", "SPX", "SP500", "NDX", "NASDAQ", "DJI", "DJIA", "US30", "US500",
    "US100", "DAX", "FTSE", "NIKKEI", "HSI","ANTHROPIC", "SNDK", "AAOI"
}

def is_allowed_crypto_swap(inst_id):

    if not isinstance(inst_id, str):
        return False

    parts = inst_id.upper().split("-")

    if len(parts) != 3:
        return False

    base, quote, contract_type = parts

    if quote != "USDT" or contract_type != "SWAP":
        return False

    if base in EXCLUDED_NON_CRYPTO_BASES:
        return False

    return True



def get_okx_symbols():

    rows = get_json(
        "/api/v5/public/instruments",
        {"instType": "SWAP"}
    )

    if not rows:
        return []

    symbols = []
    excluded_count = 0

    for item in rows:

        inst = item.get("instId", "")

        # فیلتر اختصاصی بازار کریپتو
        if not is_allowed_crypto_swap(inst):
            excluded_count += 1
            continue

        if item.get("settleCcy") != "USDT":
            continue

        if item.get("ctType") != "linear":
            continue

        if item.get("state") != "live":
            continue

        symbols.append(inst)

    logger.info(
        "OKX SYMBOLS: %s | EXCLUDED: %s",
        len(symbols),
        excluded_count
    )

    return symbols



# =========================================================
# OKX TICKERS
# =========================================================

def get_okx_tickers():

    rows = get_json(
        "/api/v5/market/tickers",
        {"instType": "SWAP"}
    )

    if not rows:

        return {}

    tickers = {}

    for item in rows:

        symbol = item.get("instId", "")

        if not symbol.endswith("-USDT-SWAP"):
            continue

        price = safe_float(item.get("last"))

        volume = safe_float(item.get("volCcy24h"))

        if price <= 0:
            continue

        turnover = volume * price

        open_price = safe_float(
            item.get("open24h")
        )

        change = 0.0

        if open_price > 0:

            change = (
                price / open_price - 1
            ) * 100

        tickers[symbol] = {

            "price": price,

            "volume_24h": turnover,

            "change_24h": change

        }

    return tickers


# =========================================================
# SELECT SYMBOLS
# =========================================================

def select_symbols(symbols, tickers):

    selected = []

    for symbol in symbols:

        ticker = tickers.get(symbol)

        if not ticker:
            continue

        if ticker["volume_24h"] < MIN_VOLUME_24H:
            continue

        selected.append(symbol)

    selected.sort(
        key=lambda s: tickers[s]["volume_24h"],
        reverse=True
    )

    return selected[:TOP_N]


# =========================================================
# CLOSED CANDLES
# =========================================================

def fetch_candles(symbol, timeframe, limit=CANDLE_LIMIT):

    rows = get_json(
        "/api/v5/market/candles",
        {
            "instId": symbol,
            "bar": timeframe,
            "limit": str(limit)
        }
    )

    if not rows:
        return None

    candles = []

    now = utc_now_ms()

    duration = TF_MS[timeframe]

    for row in rows:

        if len(row) < 9:
            continue

        timestamp = int(row[0])

        confirm = str(row[8])

        # Only fully closed candles
        if confirm != "1":
            continue

        if timestamp + duration > now:
            continue

        candles.append({

            "timestamp": timestamp,

            "open": safe_float(row[1]),

            "high": safe_float(row[2]),

            "low": safe_float(row[3]),

            "close": safe_float(row[4]),

            "volume": safe_float(row[5]),

            "volume_usdt": safe_float(row[7])

        })

    if len(candles) < 60:
        return None

    df = pd.DataFrame(candles)

    df = df.sort_values("timestamp")

    df = df.drop_duplicates("timestamp")

    return df.reset_index(drop=True)
# =========================================================
# INDICATORS
# =========================================================

def ema(series, period):
    return series.ewm(span=period, adjust=False).mean()


def rsi(series, period=14):

    delta = series.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1 / period,
        adjust=False
    ).mean()

    avg_loss = loss.ewm(
        alpha=1 / period,
        adjust=False
    ).mean()

    rs = avg_gain / avg_loss.replace(0, np.nan)

    return (100 - 100 / (1 + rs)).fillna(50)


def atr(df, period=14):

    prev_close = df["close"].shift(1)

    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - prev_close).abs(),
        (df["low"] - prev_close).abs()
    ], axis=1).max(axis=1)

    return tr.ewm(
        alpha=1 / period,
        adjust=False
    ).mean()


def add_indicators(df):

    d = df.copy()

    d["ema20"] = ema(d["close"], 20)
    d["ema50"] = ema(d["close"], 50)
    d["ema200"] = ema(d["close"], 200)

    d["rsi"] = rsi(d["close"])

    d["atr"] = atr(d)

    d["vol_ma"] = d["volume"].rolling(20).mean()

    d["rvol"] = (
        d["volume"] /
        d["vol_ma"].replace(0, np.nan)
    )

    d["previous_high20"] = (
        d["high"].shift(1).rolling(20).max()
    )

    d["previous_low20"] = (
        d["low"].shift(1).rolling(20).min()
    )

    candle_range = (
        d["high"] - d["low"]
    ).replace(0, np.nan)

    d["close_position"] = (
        (d["close"] - d["low"]) / candle_range
    )

    d["body_atr"] = (
        (d["close"] - d["open"]).abs() /
        d["atr"].replace(0, np.nan)
    )

    d["atr_pct"] = (
        d["atr"] / d["close"] * 100
    )

    d["atr_pct_avg"] = d["atr_pct"].rolling(20).mean()

    d["compression"] = (
        d["atr_pct"] <
        d["atr_pct_avg"] * 0.90
    )

    return d.replace(
        [np.inf, -np.inf],
        np.nan
    )


# =========================================================
# MARKET STRUCTURE
# =========================================================

def detect_structure(df):

    d = df.copy()

    d["swing_high"] = False
    d["swing_low"] = False

    pivot = 3

    for i in range(pivot, len(d) - pivot):

        high = d["high"].iloc[i]
        low = d["low"].iloc[i]

        left_high = d["high"].iloc[i-pivot:i]
        right_high = d["high"].iloc[i+1:i+pivot+1]

        left_low = d["low"].iloc[i-pivot:i]
        right_low = d["low"].iloc[i+1:i+pivot+1]

        if high > left_high.max() and high >= right_high.max():
            d.loc[d.index[i], "swing_high"] = True

        if low < left_low.min() and low <= right_low.min():
            d.loc[d.index[i], "swing_low"] = True

    return d


def get_last_swing_levels(df):

    highs = df.loc[
        df["swing_high"], "high"
    ]

    lows = df.loc[
        df["swing_low"], "low"
    ]

    last_high = (
        safe_float(highs.iloc[-1])
        if len(highs) else np.nan
    )

    last_low = (
        safe_float(lows.iloc[-1])
        if len(lows) else np.nan
    )

    previous_high = (
        safe_float(highs.iloc[-2])
        if len(highs) >= 2 else np.nan
    )

    previous_low = (
        safe_float(lows.iloc[-2])
        if len(lows) >= 2 else np.nan
    )

    return {
        "last_high": last_high,
        "last_low": last_low,
        "previous_high": previous_high,
        "previous_low": previous_low
    }


# =========================================================
# LIQUIDITY SWEEP
# =========================================================

def detect_sweep(df):

    if len(df) < 25:
        return False

    current = df.iloc[-1]

    previous_low = safe_float(
        df["low"].iloc[-21:-1].min()
    )

    return bool(
        current["low"] < previous_low
        and current["close"] > previous_low
        and current["close"] > current["open"]
    )


# =========================================================
# BOS / CHOCH
# =========================================================

def detect_bos(df):

    if len(df) < 30:
        return False

    current = df.iloc[-1]

    previous_high = safe_float(
        df["high"].iloc[-21:-1].max()
    )

    return bool(
        current["close"] > previous_high
        and current["close"] > current["open"]
    )


def detect_local_choch(df):

    if len(df) < 15:
        return False

    current = df.iloc[-1]

    recent_high = safe_float(
        df["high"].iloc[-8:-1].max()
    )

    return bool(
        current["close"] > recent_high
        and current["close"] > current["open"]
    )


# =========================================================
# HIGHER LOW
# =========================================================

def detect_higher_low(df):

    if len(df) < 20:
        return False

    recent = df["low"].iloc[-10:]

    first_low = safe_float(
        recent.iloc[:5].min()
    )

    second_low = safe_float(
        recent.iloc[5:].min()
    )

    return bool(
        second_low > first_low
    )


# =========================================================
# COMPRESSION
# =========================================================

def detect_compression(df):

    if len(df) < 25:
        return False

    recent = df["compression"].iloc[-6:-1]

    return bool(recent.fillna(False).any())

# =========================================================
# ENGINE 1: REVERSAL
# =========================================================

def reversal_engine(df):

    current = df.iloc[-1]

    sweep = detect_sweep(df)

    choch = detect_local_choch(df)

    bos = detect_bos(df)

    bullish_candle = (
        current["close"] > current["open"]
    )

    volume_ok = (
        safe_float(current["rvol"]) >= 1.0
    )

    close_ok = (
        safe_float(current["close_position"]) >= 0.60
    )

    signal = (
        sweep
        and choch
        and bullish_candle
        and volume_ok
        and close_ok
    )

    return {
        "active": bool(signal),
        "sweep": sweep,
        "choch": choch,
        "bos": bos,
        "name": "REVERSAL"
    }


# =========================================================
# ENGINE 2: CONTINUATION
# =========================================================

def continuation_engine(df):

    current = df.iloc[-1]
    previous = df.iloc[-2]

    trend = (
        current["close"] > current["ema20"]
        and current["ema20"] > current["ema50"]
    )

    higher_low = detect_higher_low(df)

    recovery = (
        current["close"] > current["open"]
        and current["close"] >= previous["high"] * 0.998
    )

    volume_ok = (
        safe_float(current["rvol"]) >= MIN_RVOL
    )

    signal = (
        trend
        and higher_low
        and recovery
        and volume_ok
    )

    return {
        "active": bool(signal),
        "higher_low": higher_low,
        "trend": trend,
        "recovery": recovery,
        "name": "CONTINUATION"
    }


# =========================================================
# ENGINE 3: BREAKOUT
# =========================================================

def breakout_engine(df):

    current = df.iloc[-1]
    previous = df.iloc[-2]

    resistance = safe_float(
        current["previous_high20"]
    )

    breakout = (
        resistance > 0
        and current["close"] > resistance
        and previous["close"] <= safe_float(
            previous["previous_high20"],
            resistance
        )
    )

    volume_ok = (
        safe_float(current["rvol"]) >= 1.35
    )

    close_ok = (
        safe_float(current["close_position"]) >= 0.65
    )

    bullish = (
        current["close"] > current["open"]
    )

    signal = (
        breakout
        and volume_ok
        and close_ok
        and bullish
    )

    return {
        "active": bool(signal),
        "breakout": breakout,
        "resistance": resistance,
        "volume_ok": volume_ok,
        "name": "BREAKOUT"
    }


# =========================================================
# RUN ALL ENGINES
# =========================================================

def run_engines(df):

    return {
        "REVERSAL": reversal_engine(df),
        "CONTINUATION": continuation_engine(df),
        "BREAKOUT": breakout_engine(df)
    }

# =========================================================
# OPEN INTEREST
# =========================================================

def get_open_interest(symbol):

    rows = get_json(
        "/api/v5/public/open-interest",
        {
            "instType": "SWAP",
            "instId": symbol
        }
    )

    if not rows:
        return None

    return safe_float(
        rows[0].get("oiCcy"),
        None
    )


def calculate_oi_change(symbol):

    current = get_open_interest(symbol)

    if current is None or current <= 0:
        return None

    state = load_state()

    previous = safe_float(
        state.get("oi", {}).get(symbol)
    )

    state.setdefault("oi", {})[symbol] = current

    save_state(state)

    if previous <= 0:
        return None

    return (
        (current / previous) - 1
    ) * 100


# =========================================================
# FUNDING RATE
# =========================================================

def get_funding_rate(symbol):

    rows = get_json(
        "/api/v5/public/funding-rate",
        {"instId": symbol}
    )

    if not rows:
        return None

    return safe_float(
        rows[0].get("fundingRate"),
        None
    )


# =========================================================
# RECENT TRADE FLOW
# =========================================================

def get_trade_flow(inst_id):

    rows = get_json(
        "/api/v5/market/trades",
        {
            "instId": inst_id,
            "limit": "500"
        }
    )

    if not rows:
        return None

    buy = 0.0
    sell = 0.0

    for item in rows:

        price = safe_float(item.get("px"))
        size = safe_float(item.get("sz"))

        notional = price * size

        if item.get("side") == "buy":
            buy += notional

        elif item.get("side") == "sell":
            sell += notional

    total = buy + sell

    if total <= 0:
        return None

    return (buy - sell) / total


# =========================================================
# SPOT AND FUTURES FLOW
# =========================================================

def get_spot_swap_flow(symbol):

    base = symbol.replace(
        "-USDT-SWAP", ""
    )

    spot_symbol = base + "-USDT"

    spot_flow = get_trade_flow(
        spot_symbol
    )

    swap_flow = get_trade_flow(
        symbol
    )

    return {
        "spot_flow": spot_flow,
        "swap_flow": swap_flow
    }


# =========================================================
# EVIDENCE SCORE
# =========================================================

def evaluate_money_flow(
    rvol,
    oi_change,
    funding,
    spot_flow,
    swap_flow
):

    score = 0

    reasons = []

    # Relative volume
    if rvol >= 2.0:

        score += 15
        reasons.append("حجم بسیار بالاتر از میانگین")

    elif rvol >= MIN_RVOL:

        score += 8
        reasons.append("افزایش حجم معاملات")

    # Open Interest
    if oi_change is not None:

        if oi_change >= 1.0:

            score += 12
            reasons.append("افزایش Open Interest")

        elif oi_change <= -1.0:

            score -= 5
            reasons.append("کاهش Open Interest")

    else:

        reasons.append("اطلاعات OI ناکافی")

    # Funding
    if funding is not None:

        if funding < 0:

            score += 3
            reasons.append("Funding منفی")

        elif funding > 0.0015:

            score -= 6
            reasons.append("ازدحام احتمالی لانگ")

    # Spot flow
    if spot_flow is not None:

        if spot_flow > 0.10:

            score += 12
            reasons.append("غلبه خرید در اسپات")

        elif spot_flow < -0.10:

            score -= 8
            reasons.append("غلبه فروش در اسپات")

    # Futures flow
    if swap_flow is not None:

        if swap_flow > 0.10:

            score += 5
            reasons.append("غلبه خرید در فیوچرز")

        elif swap_flow < -0.10:

            score -= 5
            reasons.append("غلبه فروش در فیوچرز")

    # Detect leveraged impulse
    if (
        spot_flow is not None
        and swap_flow is not None
        and swap_flow > 0.20
        and spot_flow <= 0
    ):

        score -= 8

        reasons.append(
            "حرکت فیوچرز محور؛ نیازمند احتیاط"
        )

    return score, reasons

# =========================================================
# HTF ANALYSIS
# =========================================================

def analyze_higher_timeframes(df_4h, df_1d):

    h4 = df_4h.iloc[-1]
    d1 = df_1d.iloc[-1]

    h4_bull = (
        h4["close"] > h4["ema50"]
    )

    d1_bull = (
        d1["close"] > d1["ema50"]
    )

    score = int(h4_bull) + int(d1_bull)

    return {
        "h4_bull": bool(h4_bull),
        "d1_bull": bool(d1_bull),
        "htf_score": score
    }


# =========================================================
# TECHNICAL SCORE
# =========================================================

def calculate_technical_score(
    df,
    engine_results,
    htf
):

    current = df.iloc[-1]

    score = 0

    reasons = []

    rvol = safe_float(current["rvol"])
    rsi_value = safe_float(current["rsi"])
    close_position = safe_float(
        current["close_position"]
    )

    # Engine score
    active_engines = [
        name for name, result in engine_results.items()
        if result["active"]
    ]

    score += min(
        len(active_engines) * 12,
        30
    )

    for engine in active_engines:

        reasons.append(
            f"موتور فعال: {engine}"
        )

    # Volume
    if rvol >= 2.0:

        score += 15
        reasons.append("RVOL بالای 2")

    elif rvol >= MIN_RVOL:

        score += 8
        reasons.append("RVOL مناسب")

    # RSI
    if 45 <= rsi_value <= 70:

        score += 10
        reasons.append("RSI سالم")

    elif rsi_value > 75:

        score -= 8
        reasons.append("RSI بالا")

    # Close position
    if close_position >= 0.75:

        score += 8
        reasons.append("بسته‌شدن نزدیک سقف کندل")

    # Higher timeframe
    if htf["htf_score"] == 2:

        score += 15
        reasons.append("هر دو تایم‌فریم بالاتر صعودی")

    elif htf["htf_score"] == 1:

        score += 7
        reasons.append("یک تایم‌فریم بالاتر صعودی")

    return score, reasons


# =========================================================
# FINAL SCORE
# =========================================================

def calculate_final_score(
    technical_score,
    money_score
):

    raw = technical_score + money_score

    return max(
        0,
        min(100, int(raw))
    )


# =========================================================
# SIGNAL QUALITY
# =========================================================

def classify_quality(score):

    if score >= 80:
        return "A", "⭐⭐⭐"

    if score >= 65:
        return "B", "⭐⭐"

    if score >= 55:
        return "C", "⭐"

    return "LOW", "—"

# =========================================================
# STATE MANAGEMENT
# =========================================================

STATE_LOCK = threading.Lock()


def load_state():

    try:

        with open(
            STATE_FILE,
            "r",
            encoding="utf-8"
        ) as f:

            return json.load(f)

    except Exception:

        return {
            "oi": {},
            "sent": {}
        }


def save_state(state):

    with STATE_LOCK:

        temp = STATE_FILE + ".tmp"

        with open(
            temp,
            "w",
            encoding="utf-8"
        ) as f:

            json.dump(
                state,
                f,
                ensure_ascii=False
            )

        os.replace(
            temp,
            STATE_FILE
        )


# =========================================================
# RISK CALCULATION
# =========================================================

def calculate_risk(price, atr_value):

    risk = min(
        atr_value * SL_ATR,
        price * 0.08
    )

    stop = price - risk

    tp1 = price + risk * TP1_R

    tp2 = price + risk * TP2_R

    return {
        "stop": stop,
        "tp1": tp1,
        "tp2": tp2,
        "risk_pct": (
            risk / price * 100
            if price > 0 else 0
        )
    }


# =========================================================
# CSV LOG
# =========================================================

LOG_COLUMNS = [
    "logged_at",
    "symbol",
    "candle_ts",
    "engines",
    "score",
    "quality",
    "price",
    "stop",
    "tp1",
    "tp2",
    "rvol",
    "rsi",
    "htf_score",
    "oi_change",
    "funding",
    "spot_flow",
    "swap_flow",
    "reasons",
    "delivery"
]


def record_signal(data):

    row = pd.DataFrame(
        [data],
        columns=LOG_COLUMNS
    )

    header = not os.path.exists(
        LOG_FILE
    )

    row.to_csv(
        LOG_FILE,
        mode="a",
        header=header,
        index=False,
        encoding="utf-8-sig"
    )


# =========================================================
# TELEGRAM
# =========================================================

def send_telegram(message):

    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:

        logger.warning(
            "TELEGRAM NOT CONFIGURED"
        )

        return False

    url = (
        "https://api.telegram.org/bot"
        + TELEGRAM_BOT_TOKEN
        + "/sendMessage"
    )

    for attempt in range(
        TELEGRAM_RETRIES
    ):

        try:

            response = SESSION.post(
                url,
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": message,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True
                },
                timeout=REQUEST_TIMEOUT
            )

            if response.status_code == 429:

                time.sleep(
                    2 * (attempt + 1)
                )

                continue

            response.raise_for_status()

            result = response.json()

            if result.get("ok"):

                return True

        except Exception as exc:

            logger.warning(
                "TELEGRAM ERROR: %s",
                exc
            )

            time.sleep(
                attempt + 1
            )

    return False


# =========================================================
# MESSAGE FORMAT
# =========================================================

def format_price(value):

    value = safe_float(value)

    if value >= 1000:
        return f"{value:,.2f}"

    if value >= 1:
        return f"{value:.5f}".rstrip("0").rstrip(".")

    return f"{value:.10f}".rstrip("0").rstrip(".")


def build_message(result):

    quality, stars = classify_quality(
        result["score"]
    )

    reasons = "\n".join(
        "• " + str(x)
        for x in result["reasons"]
    )

    return (
        f"🧠 <b>SMART MONEY | {result['symbol']}</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"{stars} <b>کیفیت: {quality}</b>\n"
        f"💪 امتیاز: <b>{result['score']}/100</b>\n"
        f"🎯 موتور: <b>{' + '.join(result['engines'])}</b>\n"
        f"💰 قیمت: <code>{format_price(result['price'])}</code>\n"
        f"📊 RSI: {result['rsi']:.1f} | RVOL: {result['rvol']:.2f}x\n"
        f"📅 HTF: {result['htf_score']}/2\n"
        f"📈 OI: {result['oi_change'] if result['oi_change'] is not None else 'N/A'}\n"
        f"💸 Funding: {result['funding'] if result['funding'] is not None else 'N/A'}\n"
        f"🟢 Spot Flow: {result['spot_flow'] if result['spot_flow'] is not None else 'N/A'}\n"
        f"🔵 Swap Flow: {result['swap_flow'] if result['swap_flow'] is not None else 'N/A'}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🛑 SL: <code>{format_price(result['stop'])}</code>\n"
        f"🎯 TP1: <code>{format_price(result['tp1'])}</code>\n"
        f"🎯 TP2: <code>{format_price(result['tp2'])}</code>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"<b>شواهد:</b>\n{reasons}\n"
        "⚠️ امتیاز، تضمین سود یا پامپ نیست.\n"
        f"<i>{VERSION}</i>"
    )

# =========================================================
# ANALYZE ONE SYMBOL
# =========================================================

def analyze_symbol(symbol, ticker):

    try:

        df_1h = fetch_candles(
            symbol,
            "1H"
        )

        df_4h = fetch_candles(
            symbol,
            "4H"
        )

        df_1d = fetch_candles(
            symbol,
            "1D",
            120
        )

        if any(
            x is None
            for x in [df_1h, df_4h, df_1d]
        ):

            return None

        df_1h = add_indicators(df_1h)

        df_4h = add_indicators(df_4h)

        df_1d = add_indicators(df_1d)

        df_1h = detect_structure(df_1h)

        if len(df_1h) < 60:
            return None

        current = df_1h.iloc[-1]

        price = safe_float(
            current["close"]
        )

        if price <= 0:
            return None

        # Ignore extreme RSI
        rsi_value = safe_float(
            current["rsi"]
        )

        if rsi_value > MAX_RSI:
            return None

        # Run three independent engines
        engines = run_engines(
            df_1h
        )

        active = [
            name
            for name, value in engines.items()
            if value["active"]
        ]

        if not active:
            return None

        # Higher timeframe
        htf = analyze_higher_timeframes(
            df_4h,
            df_1d
        )

        # Technical score
        tech_score, tech_reasons = (
            calculate_technical_score(
                df_1h,
                engines,
                htf
            )
        )

        # Smart money evidence
        oi_change = calculate_oi_change(
            symbol
        )

        funding = get_funding_rate(
            symbol
        )

        flow = get_spot_swap_flow(
            symbol
        )

        spot_flow = flow["spot_flow"]

        swap_flow = flow["swap_flow"]

        money_score, money_reasons = (
            evaluate_money_flow(
                safe_float(current["rvol"]),
                oi_change,
                funding,
                spot_flow,
                swap_flow
            )
        )

        final_score = calculate_final_score(
            tech_score,
            money_score
        )

        if final_score < MIN_SCORE:
            return None

        risk = calculate_risk(
            price,
            safe_float(current["atr"])
        )

        reasons = (
            tech_reasons
            + money_reasons
        )

        return {

            "symbol": symbol,

            "price": price,

            "candle_ts": int(
                current["timestamp"]
            ),

            "engines": active,

            "score": final_score,

            "quality": classify_quality(
                final_score
            )[0],

            "rsi": rsi_value,

            "rvol": safe_float(
                current["rvol"]
            ),

            "htf_score": htf["htf_score"],

            "oi_change": oi_change,

            "funding": funding,

            "spot_flow": spot_flow,

            "swap_flow": swap_flow,

            "reasons": reasons,

            **risk

        }

    except Exception as exc:

        logger.warning(
            "ANALYZE ERROR | %s | %s",
            symbol,
            exc
        )

        return None


# =========================================================
# DEDUPLICATION
# =========================================================

def is_already_sent(symbol, candle_ts):

    state = load_state()

    key = make_key(
        symbol,
        candle_ts
    )

    return key in state.get(
        "sent",
        {}
    )


def mark_as_sent(symbol, candle_ts):

    state = load_state()

    key = make_key(
        symbol,
        candle_ts
    )

    state.setdefault(
        "sent",
        {}
    )[key] = True

    sent = state["sent"]

    if len(sent) > 5000:

        keys = list(sent.keys())[-3000:]

        state["sent"] = {
            k: sent[k]
            for k in keys
        }

    save_state(state)


# =========================================================
# SCAN SYMBOLS
# =========================================================

def scan_symbols():

    symbols = get_okx_symbols()

    tickers = get_okx_tickers()

    selected = select_symbols(
        symbols,
        tickers
    )

    logger.info(
        "SELECTED SYMBOLS: %s",
        len(selected)
    )

    results = []

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {

            executor.submit(
                analyze_symbol,
                symbol,
                tickers[symbol]
            ): symbol

            for symbol in selected

        }

        for future in as_completed(futures):

            try:

                result = future.result()

                if result:
                    results.append(result)

            except Exception as exc:

                logger.warning(
                    "FUTURE ERROR: %s",
                    exc
                )

    results.sort(
        key=lambda x: x["score"],
        reverse=True
    )

    return results

# =========================================================
# MAIN
# =========================================================

def main():

    started = time.time()

    logger.info("=" * 60)

    logger.info(
        "%s STARTED",
        VERSION
    )

    logger.info("=" * 60)

    results = scan_symbols()

    sent = 0

    for result in results:

        symbol = result["symbol"]

        candle_ts = result["candle_ts"]

        if is_already_sent(
            symbol,
            candle_ts
        ):

            continue

        message = build_message(
            result
        )

        delivery = send_telegram(
            message
        )

        record_signal({

            "logged_at": datetime.now(
                timezone.utc
            ).isoformat(),

            "symbol": symbol,

            "candle_ts": candle_ts,

            "engines": "+".join(
                result["engines"]
            ),

            "score": result["score"],

            "quality": result["quality"],

            "price": result["price"],

            "stop": result["stop"],

            "tp1": result["tp1"],

            "tp2": result["tp2"],

            "rvol": result["rvol"],

            "rsi": result["rsi"],

            "htf_score": result["htf_score"],

            "oi_change": result["oi_change"],

            "funding": result["funding"],

            "spot_flow": result["spot_flow"],

            "swap_flow": result["swap_flow"],

            "reasons": " | ".join(
                result["reasons"]
            ),

            "delivery": (
                "sent" if delivery else "failed"
            )

        })

        if delivery:

            mark_as_sent(
                symbol,
                candle_ts
            )

            sent += 1

        time.sleep(0.2)

    elapsed = time.time() - started

    logger.info("=" * 60)

    logger.info(
        "SCAN COMPLETED"
    )

    logger.info(
        "CANDIDATES: %s",
        len(results)
    )

    logger.info(
        "SENT: %s",
        sent
    )

    logger.info(
        "TIME: %.1f seconds",
        elapsed
    )

    logger.info("=" * 60)


# =========================================================
# ENTRY POINT
# =========================================================

if __name__ == "__main__":

    main()
