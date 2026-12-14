import os
import time
import logging
from html import escape as html_escape
from collections import Counter

import requests
import numpy as np
import pandas as pd

# =========================================================
# TEST DUAL SCANNER V3 — LONG + SHORT
# Signal logic is intentionally kept equivalent to V2.
# Changes: safer outcome tracking, direction-aware returns,
# ambiguity flags, richer telemetry, and entry-model tracking.
# =========================================================

OKX_BASE = "https://www.okx.com"
BTC_INST_ID = "BTC-USDT-SWAP"
VERSION = "TEST_DUAL_SCANNER_V3_TELEMETRY"

SCAN_TOP = int(os.getenv("SCAN_TOP", "400"))
OHLC_LIMIT = 300
MIN_CANDLES_1H = 220
MIN_CANDLES_4H = 220
MIN_AGE_DAYS = 60
MIN_VOLUME_24H_USDT = float(os.getenv("MIN_VOLUME_24H_USDT", "1000000"))

MIN_BODY_ATR = float(os.getenv("MIN_BODY_ATR", "0.5"))
MIN_RVOL = float(os.getenv("MIN_RVOL", "1.5"))
STOP_ATR = float(os.getenv("STOP_ATR", "0.2"))
MAX_SL_PCT = 0.08

TL_RSI_MIN = float(os.getenv("TL_RSI_MIN", "45"))
TL_MAX_DIST_EMA200 = float(os.getenv("TL_MAX_DIST_EMA200", "3.0"))
TS_RSI_MAX = float(os.getenv("TS_RSI_MAX", "55"))
TS_MAX_DIST_EMA200 = float(os.getenv("TS_MAX_DIST_EMA200", "3.0"))

TP1_R = 1.5
TP2_R = 3.0
OUTCOME_HORIZONS = (1, 4, 24)
HISTORY_DAYS = int(os.getenv("HISTORY_DAYS", "90"))  # retention only; no historical signal backfill

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

LOG_FILE = os.getenv("TEST_DUAL_LOG", "test_dual_signals.csv")
LOG_COLUMNS = [
    "signal_id", "version", "logged_at", "symbol", "direction",
    "candle_ts", "candle_time_utc", "signal_close", "entry_close",
    "next_open", "pullback_025_atr", "pullback_050_atr", "pullback_100_atr",
    "price", "stop", "tp1", "tp2", "risk_pct", "rvol", "rsi", "atr",
    "body_atr", "body_pct", "upper_wick_pct", "lower_wick_pct",
    "range_atr", "close_position", "vol_ma20", "volume",
    "ema50_1h", "ema200_1h", "dist_ema50_1h_pct", "dist_ema200_pct",
    "ema50_slope_1h_pct", "ema50_4h", "ema200_4h", "dist_ema50_4h_pct",
    "ema50_slope_4h_pct", "ema50_1d", "ema200_1d", "dist_ema50_1d_pct",
    "ema50_slope_1d_pct", "rsi_4h", "rsi_1d", "atr_pct",
    "btc_regime", "btc_score", "btc_close_1h", "btc_close_4h", "btc_close_1d",
    "btc_ema50_1h", "btc_ema50_4h", "btc_ema50_1d",
    "trend_1d", "trend_4h", "session_utc", "hour_utc",
    "structure_type", "entry_model",
    "out_1h", "out_4h", "out_24h", "r_1h", "r_4h", "r_24h",
    "mfe_1h", "mae_1h", "mfe_4h", "mae_4h", "mfe_24h", "mae_24h",
    "mfe", "mae", "first_touch_24h", "first_touch_bar_24h",
    "ambiguous_1h", "ambiguous_4h", "ambiguous_24h",
    "bars_to_tp1", "bars_to_tp2", "bars_to_sl",
    "data_complete_1h", "data_complete_4h", "data_complete_24h",
    "status", "data_quality"
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("TEST_DUAL")
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "TestDualScanner/3.0", "Accept": "application/json"})
TF_MS = {"1H": 3_600_000, "4H": 14_400_000, "1D": 86_400_000}
OKX_BAR = {"1H": "1H", "4H": "4H", "1D": "1Dutc"}
SCAN_REF_MS = None


# =========================================================
# HELPERS / DATA
# =========================================================
def get_json(url, params=None, retries=3):
    for attempt in range(retries):
        try:
            response = SESSION.get(url, params=params, timeout=15)
            if response.status_code == 429:
                time.sleep(1.5 * (attempt + 1))
                continue
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict) or str(data.get("code", "0")) != "0":
                return None
            return data
        except Exception as exc:
            if attempt == retries - 1:
                logger.warning("REQUEST ERROR | %s | %s", url, exc)
            else:
                time.sleep(0.5 * (attempt + 1))
    return None


def rows(data):
    return data.get("data", []) if data else []


def sf(value, default=0.0):
    try:
        number = float(value)
        return number if np.isfinite(number) else default
    except Exception:
        return default


def utc_now_ms():
    return int(time.time() * 1000)


def fetch_candles(inst_id, tf, limit=OHLC_LIMIT, enforce=True):
    data = get_json(
        f"{OKX_BASE}/api/v5/market/candles",
        {"instId": inst_id, "bar": OKX_BAR[tf], "limit": str(limit)}
    )
    raw = rows(data)
    if not raw:
        return None

    now = SCAN_REF_MS or utc_now_ms()
    duration = TF_MS[tf]
    parsed = []
    for row in raw:
        if len(row) < 9:
            continue
        ts = sf(row[0])
        if ts <= 0 or str(row[8]) != "1":
            continue
        if ts + duration > now:
            continue
        parsed.append({
            "timestamp": int(ts),
            "open": sf(row[1]),
            "high": sf(row[2]),
            "low": sf(row[3]),
            "close": sf(row[4]),
            "volume": sf(row[5])
        })

    if not parsed:
        return None

    frame = (pd.DataFrame(parsed).sort_values("timestamp")
             .drop_duplicates("timestamp").reset_index(drop=True))
    minimums = {"1H": MIN_CANDLES_1H, "4H": MIN_CANDLES_4H, "1D": MIN_AGE_DAYS}
    if enforce and len(frame) < minimums.get(tf, 50):
        return None
    if len(frame) < 30:
        return None
    return frame


def get_swaps():
    data = get_json(f"{OKX_BASE}/api/v5/public/instruments", {"instType": "SWAP"})
    instruments = []
    for item in rows(data):
        inst_id = item.get("instId", "")
        category = str(item.get("instCategory", "") or "")
        if category in ("3", "4", "5", "6"):
            continue
        if (inst_id.endswith("-USDT-SWAP")
                and item.get("settleCcy") == "USDT"
                and item.get("state") == "live"):
            instruments.append(inst_id)
    return instruments


def get_tickers():
    data = get_json(f"{OKX_BASE}/api/v5/market/tickers", {"instType": "SWAP"})
    result = {}
    for item in rows(data):
        inst_id = item.get("instId", "")
        if not inst_id.endswith("-USDT-SWAP"):
            continue
        price = sf(item.get("last"))
        volume_base = sf(item.get("volCcy24h"))
        if price > 0:
            result[inst_id] = {"price": price, "volume_24h": volume_base * price}
    return result


def select_symbols(swaps, tickers):
    candidates = [
        (symbol, tickers[symbol]["volume_24h"])
        for symbol in swaps
        if symbol in tickers and tickers[symbol]["volume_24h"] >= MIN_VOLUME_24H_USDT
    ]
    candidates.sort(key=lambda item: item[1], reverse=True)
    if SCAN_TOP > 0:
        candidates = candidates[:SCAN_TOP]
    return [item[0] for item in candidates]


# =========================================================
# INDICATORS / TELEMETRY
# =========================================================
def ema(series, length):
    return series.ewm(span=length, adjust=False).mean()


def rma(series, length):
    source = pd.Series(series, index=series.index, dtype=float)
    output = pd.Series(np.nan, index=source.index, dtype=float)
    seed = source.rolling(length, min_periods=length).mean()
    valid = np.flatnonzero(seed.notna().to_numpy())
    if len(valid) == 0:
        return output
    first = int(valid[0])
    output.iloc[first] = seed.iloc[first]
    for i in range(first + 1, len(source)):
        previous = output.iloc[i - 1]
        current = source.iloc[i]
        if not np.isfinite(previous):
            continue
        output.iloc[i] = previous if not np.isfinite(current) else previous + (current - previous) / length
    return output


def rsi(series, length=14):
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain, avg_loss = rma(gain, length), rma(loss, length)
    output = pd.Series(50.0, index=series.index)
    relative = avg_gain / avg_loss.replace(0, np.nan)
    mask = (avg_gain > 0) & (avg_loss > 0)
    output.loc[mask] = 100 - 100 / (1 + relative.loc[mask])
    output.loc[(avg_gain > 0) & (avg_loss == 0)] = 100
    output.loc[(avg_gain == 0) & (avg_loss > 0)] = 0
    return output.fillna(50)


def atr(frame, length=14):
    previous_close = frame["close"].shift(1)
    true_range = pd.concat([
        frame["high"] - frame["low"],
        (frame["high"] - previous_close).abs(),
        (frame["low"] - previous_close).abs()
    ], axis=1).max(axis=1)
    return rma(true_range, length)


def add_indicators(frame):
    frame = frame.copy()
    frame["ema20"] = ema(frame["close"], 20)
    frame["ema50"] = ema(frame["close"], 50)
    frame["ema200"] = ema(frame["close"], 200)
    frame["rsi"] = rsi(frame["close"], 14)
    frame["atr"] = atr(frame, 14)
    frame["vol_ma20"] = frame["volume"].rolling(20, min_periods=20).mean()
    frame["rvol"] = (frame["volume"] / frame["vol_ma20"].replace(0, np.nan)).fillna(0)
    frame["ema50_slope_pct"] = (frame["ema50"] / frame["ema50"].shift(5) - 1) * 100
    frame["atr_pct"] = frame["atr"] / frame["close"] * 100
    return frame.replace([np.inf, -np.inf], np.nan)


def pct_distance(price, reference):
    return (price / reference - 1) * 100 if reference and np.isfinite(reference) else np.nan


def candle_telemetry(last, prev):
    open_price = sf(last["open"])
    high = sf(last["high"])
    low = sf(last["low"])
    close = sf(last["close"])
    atr_value = sf(last["atr"])
    candle_range = max(high - low, 0)
    body = abs(close - open_price)
    upper_wick = max(high - max(open_price, close), 0)
    lower_wick = max(min(open_price, close) - low, 0)
    return {
        "body_pct": body / open_price * 100 if open_price > 0 else np.nan,
        "upper_wick_pct": upper_wick / candle_range * 100 if candle_range > 0 else np.nan,
        "lower_wick_pct": lower_wick / candle_range * 100 if candle_range > 0 else np.nan,
        "range_atr": candle_range / atr_value if atr_value > 0 else np.nan,
        "close_position": (close - low) / candle_range if candle_range > 0 else np.nan,
    }


# =========================================================
# BTC REGIME — unavailable is not mislabeled bearish
# =========================================================
def btc_regime():
    d1h = fetch_candles(BTC_INST_ID, "1H", 230, False)
    d4h = fetch_candles(BTC_INST_ID, "4H", 230, False)
    d1d = fetch_candles(BTC_INST_ID, "1D", 70, False)
    if any(frame is None for frame in (d1h, d4h, d1d)):
        return {"score": -1, "regime": "UNAVAILABLE"}

    d1h, d4h, d1d = add_indicators(d1h), add_indicators(d4h), add_indicators(d1d)
    bullish = [
        bool(d1h["close"].iloc[-1] > d1h["ema50"].iloc[-1]),
        bool(d4h["close"].iloc[-1] > d4h["ema50"].iloc[-1]),
        bool(d1d["close"].iloc[-1] > d1d["ema50"].iloc[-1])
    ]
    score = sum(bullish)
    regime = {3: "BULLISH", 2: "MIXED-BULLISH", 1: "WEAK", 0: "BEARISH"}[score]
    return {
        "score": score, "regime": regime,
        "close_1h": sf(d1h["close"].iloc[-1]),
        "close_4h": sf(d4h["close"].iloc[-1]),
        "close_1d": sf(d1d["close"].iloc[-1]),
        "ema50_1h": sf(d1h["ema50"].iloc[-1]),
        "ema50_4h": sf(d4h["ema50"].iloc[-1]),
        "ema50_1d": sf(d1d["ema50"].iloc[-1])
    }


# =========================================================
# SESSION / DETECTORS — V2 signal conditions retained
# =========================================================
def session_for_timestamp(ts):
    hour = int(((ts + TF_MS["1H"]) // TF_MS["1H"]) % 24)
    # Fixed UTC buckets as in V2; daylight-saving conversion is not applied.
    session = "ASIA" if hour < 7 else "LONDON" if hour < 13 else "NEW_YORK" if hour < 21 else "LATE"
    return session, hour


def common_signal_data(last, prev, d1h, d4h, d1d, btc, direction, stop, price, body_now):
    ts = int(last["timestamp"])
    session, hour = session_for_timestamp(ts)
    atr_value = sf(last["atr"])
    risk = abs(price - stop)
    ema200_1h = sf(last["ema200"], np.nan)
    dist_ema200 = pct_distance(price, ema200_1h)
    candle = candle_telemetry(last, prev)

    return {
        "price": price, "candle_ts": ts, "atr": atr_value,
        "rsi": sf(last["rsi"]), "rvol": sf(last["rvol"]),
        "body_atr": body_now / atr_value if atr_value > 0 else np.nan,
        "stop": stop,
        "tp1": price + risk * TP1_R if direction == "LONG" else price - risk * TP1_R,
        "tp2": price + risk * TP2_R if direction == "LONG" else price - risk * TP2_R,
        "btc_regime": btc["regime"], "btc_score": btc["score"],
        "btc": btc,
        "bull_1d": direction == "LONG", "bull_4h": direction == "LONG",
        "trend_1d": "BULL" if direction == "LONG" else "BEAR",
        "trend_4h": "BULL" if direction == "LONG" else "BEAR",
        "session": session, "hour_utc": hour,
        "dist_ema200_pct": dist_ema200,
        "structure_type": "BULL_ENGULF" if direction == "LONG" else "BEAR_ENGULF",
        "telemetry": {
            **candle,
            "signal_close": price,
            "volume": sf(last["volume"]),
            "vol_ma20": sf(last["vol_ma20"]),
            "ema50_1h": sf(last["ema50"]),
            "ema200_1h": ema200_1h,
            "dist_ema50_1h_pct": pct_distance(price, sf(last["ema50"])),
            "ema50_slope_1h_pct": sf(last["ema50_slope_pct"], np.nan),
            "ema50_4h": sf(d4h["ema50"].iloc[-1]),
            "ema200_4h": sf(d4h["ema200"].iloc[-1]),
            "dist_ema50_4h_pct": pct_distance(sf(d4h["close"].iloc[-1]), sf(d4h["ema50"].iloc[-1])),
            "ema50_slope_4h_pct": sf(d4h["ema50_slope_pct"].iloc[-1], np.nan),
            "ema50_1d": sf(d1d["ema50"].iloc[-1]),
            "ema200_1d": sf(d1d["ema200"].iloc[-1]),
            "dist_ema50_1d_pct": pct_distance(sf(d1d["close"].iloc[-1]), sf(d1d["ema50"].iloc[-1])),
            "ema50_slope_1d_pct": sf(d1d["ema50_slope_pct"].iloc[-1], np.nan),
            "rsi_4h": sf(d4h["rsi"].iloc[-1]),
            "rsi_1d": sf(d1d["rsi"].iloc[-1]),
            "atr_pct": sf(last["atr_pct"]),
        }
    }


def detect_test_long(df_1h, df_4h, df_1d, btc):
    last, prev = df_1h.iloc[-1], df_1h.iloc[-2]
    price = sf(last["close"])
    if price <= 0:
        return None
    atr_l = sf(last["atr"])
    if atr_l <= 0:
        return None

    o_now, c_now = sf(last["open"]), price
    o_prev, c_prev = sf(prev["open"]), sf(prev["close"])
    body_now = c_now - o_now
    body_prev = c_prev - o_prev
    if not (body_now > 0 and body_prev < 0):
        return None
    if c_now <= o_prev or o_now >= c_prev:
        return None
    if body_now < MIN_BODY_ATR * atr_l:
        return None
    rvol = sf(last["rvol"])
    if rvol < MIN_RVOL or sf(last["rsi"]) < TL_RSI_MIN:
        return None
    atr_avg50 = float(np.nanmean(df_1h["atr"].to_numpy()[-50:]))
    if not (np.isfinite(atr_avg50) and atr_l > atr_avg50):
        return None
    ema200 = sf(last["ema200"], np.nan)
    dist_ema200 = pct_distance(price, ema200)
    if np.isfinite(dist_ema200) and dist_ema200 > TL_MAX_DIST_EMA200:
        return None
    bull_1d = sf(df_1d["close"].iloc[-1]) > sf(df_1d["ema50"].iloc[-1])
    bull_4h = sf(df_4h["close"].iloc[-1]) > sf(df_4h["ema50"].iloc[-1])
    if not (bull_1d and bull_4h):
        return None
    stop = min(sf(last["low"]), sf(prev["low"])) - STOP_ATR * atr_l
    if not (price > stop > 0) or (price - stop) > price * MAX_SL_PCT:
        return None
    return common_signal_data(last, prev, df_1h, df_4h, df_1d, btc,
                              "LONG", stop, price, body_now)


def detect_test_short(df_1h, df_4h, df_1d, btc):
    last, prev = df_1h.iloc[-1], df_1h.iloc[-2]
    price = sf(last["close"])
    if price <= 0:
        return None
    atr_l = sf(last["atr"])
    if atr_l <= 0:
        return None

    o_now, c_now = sf(last["open"]), price
    o_prev, c_prev = sf(prev["open"]), sf(prev["close"])
    body_now = o_now - c_now
    body_prev = c_prev - o_prev
    if not (body_now > 0 and body_prev > 0):
        return None
    if c_now >= o_prev or o_now <= c_prev:
        return None
    if body_now < MIN_BODY_ATR * atr_l:
        return None
    rvol = sf(last["rvol"])
    if rvol < MIN_RVOL or sf(last["rsi"]) > TS_RSI_MAX:
        return None
    atr_avg50 = float(np.nanmean(df_1h["atr"].to_numpy()[-50:]))
    if not (np.isfinite(atr_avg50) and atr_l > atr_avg50):
        return None
    ema200 = sf(last["ema200"], np.nan)
    dist_ema200 = pct_distance(price, ema200)
    if np.isfinite(dist_ema200) and dist_ema200 < -TS_MAX_DIST_EMA200:
        return None
    bear_1d = sf(df_1d["close"].iloc[-1]) < sf(df_1d["ema50"].iloc[-1])
    bear_4h = sf(df_4h["close"].iloc[-1]) < sf(df_4h["ema50"].iloc[-1])
    if not (bear_1d and bear_4h):
        return None
    stop = max(sf(last["high"]), sf(prev["high"])) + STOP_ATR * atr_l
    if not (stop > price > 0) or (stop - price) > price * MAX_SL_PCT:
        return None
    return common_signal_data(last, prev, df_1h, df_4h, df_1d, btc,
                              "SHORT", stop, price, body_now)


# =========================================================
# TELEGRAM
# =========================================================
def fmt(value):
    value = sf(value)
    if value <= 0:
        return "N/A"
    if value >= 1000:
        return f"{value:,.1f}"
    if value >= 1:
        return f"{value:.4f}".rstrip("0").rstrip(".")
    return f"{value:.4g}" if value >= 1e-4 else f"{value:.3e}"


def send_telegram(message):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("TELEGRAM NOT CONFIGURED")
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    for attempt in range(3):
        try:
            response = SESSION.post(
                url,
                json={"chat_id": TELEGRAM_CHAT_ID, "text": message,
                      "parse_mode": "HTML", "disable_web_page_preview": True},
                timeout=15
            )
            if response.status_code == 429:
                time.sleep(2)
                continue
            response.raise_for_status()
            if response.json().get("ok"):
                return True
        except Exception as exc:
            logger.warning("TELEGRAM %s FAILED: %s", attempt + 1, exc)
        time.sleep(1.5 * (attempt + 1))
    return False


def build_message(symbol, signal, direction):
    base = symbol.replace("-USDT-SWAP", "")
    link = f'<a href="https://www.okx.com/trade-swap/{html_escape(symbol.lower())}">{html_escape(base)}</a>'
    risk = signal["price"] - signal["stop"] if direction == "LONG" else signal["stop"] - signal["price"]
    rr = lambda target: ((target - signal["price"]) / risk if direction == "LONG"
                         else (signal["price"] - target) / risk)
    pct = lambda value: (value / signal["price"] - 1) * 100
    emoji = "🟢" if direction == "LONG" else "🔴"
    title = f"{emoji} <b>TEST {direction}</b> | 1H"
    return "\n".join([
        title, f"🔵 {link}", "",
        f"{emoji} Entry: <code>{fmt(signal['price'])}</code>",
        f"🛑 SL: <code>{fmt(signal['stop'])}</code> ({pct(signal['stop']):.1f}%)",
        f"🎯 TP1: <code>{fmt(signal['tp1'])}</code> ({pct(signal['tp1']):.1f}%) | {rr(signal['tp1']):.2f}R",
        f"🎯 TP2: <code>{fmt(signal['tp2'])}</code> ({pct(signal['tp2']):.1f}%) | {rr(signal['tp2']):.2f}R",
        "",
        f"📊 Vol {signal['rvol']:.1f}x | RSI {signal['rsi']:.1f} | Body {signal['body_atr']:.1f} ATR",
        f"📅 4H + 1D aligned | {signal['session']} ({signal['hour_utc']:02d} UTC)",
        f"₿ BTC: {signal['btc_regime']} ({signal['btc_score']}/3)"
    ])


# =========================================================
# CSV LOG / DEDUP
# =========================================================
def load_log():
    if not os.path.exists(LOG_FILE):
        return pd.DataFrame(columns=LOG_COLUMNS)
    try:
        frame = pd.read_csv(LOG_FILE)
        for column in LOG_COLUMNS:
            if column not in frame.columns:
                frame[column] = ""
        return frame[LOG_COLUMNS]
    except Exception as exc:
        logger.error("LOG READ FAILED: %s", exc)
        # Do not silently overwrite an unreadable log.
        raise


def save_log(frame):
    frame = frame.reindex(columns=LOG_COLUMNS)
    temp_path = LOG_FILE + ".tmp"
    frame.to_csv(temp_path, index=False)
    os.replace(temp_path, LOG_FILE)


def signal_id_for(symbol, candle_ts, direction):
    return f"{symbol}|{direction}|{int(candle_ts)}"


def already_sent(symbol, candle_ts, direction):
    frame = load_log()
    if frame.empty:
        return False
    mask = (
        (frame["symbol"].astype(str) == symbol) &
        (frame["direction"].astype(str) == direction) &
        (pd.to_numeric(frame["candle_ts"], errors="coerce") == candle_ts)
    )
    return bool(mask.any())


def log_signal(symbol, signal, direction):
    ts = int(signal["candle_ts"])
    price = sf(signal["price"])
    atr_value = sf(signal["atr"])
    risk = abs(price - sf(signal["stop"]))
    telemetry = signal["telemetry"]
    next_open = np.nan
    pullback_025 = np.nan
    pullback_050 = np.nan
    pullback_100 = np.nan

    # These are candidate entry levels, not assumed fills.
    if direction == "LONG":
        pullback_025 = price - 0.25 * atr_value
        pullback_050 = price - 0.50 * atr_value
        pullback_100 = price - 1.00 * atr_value
    else:
        pullback_025 = price + 0.25 * atr_value
        pullback_050 = price + 0.50 * atr_value
        pullback_100 = price + 1.00 * atr_value

    btc = signal.get("btc", {})
    row = {
        "signal_id": signal_id_for(symbol, ts, direction),
        "version": VERSION,
        "logged_at": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
        "symbol": symbol, "direction": direction,
        "candle_ts": ts,
        "candle_time_utc": pd.Timestamp(ts + TF_MS["1H"], unit="ms", tz="UTC").strftime("%Y-%m-%d %H:%M"),
        "signal_close": price, "entry_close": price, "next_open": next_open,
        "pullback_025_atr": pullback_025, "pullback_050_atr": pullback_050,
        "pullback_100_atr": pullback_100, "price": price,
        "stop": signal["stop"], "tp1": signal["tp1"], "tp2": signal["tp2"],
        "risk_pct": risk / price * 100 if price > 0 else np.nan,
        "rvol": signal["rvol"], "rsi": signal["rsi"], "atr": atr_value,
        "body_atr": signal["body_atr"], "structure_type": signal["structure_type"],
        "btc_regime": signal["btc_regime"], "btc_score": signal["btc_score"],
        "trend_1d": signal["trend_1d"], "trend_4h": signal["trend_4h"],
        "bull_1d": int(direction == "LONG"), "bull_4h": int(direction == "LONG"),
        "session_utc": signal["session"], "hour_utc": signal["hour_utc"],
        "dist_ema200_pct": signal["dist_ema200_pct"],
        "out_1h": "", "out_4h": "", "out_24h": "",
        "r_1h": "", "r_4h": "", "r_24h": "",
        "mfe_1h": "", "mae_1h": "", "mfe_4h": "", "mae_4h": "",
        "mfe_24h": "", "mae_24h": "", "mfe": "", "mae": "",
        "first_touch_24h": "", "first_touch_bar_24h": "",
        "ambiguous_1h": "", "ambiguous_4h": "", "ambiguous_24h": "",
        "bars_to_tp1": "", "bars_to_tp2": "", "bars_to_sl": "",
        "data_complete_1h": 0, "data_complete_4h": 0, "data_complete_24h": 0,
        "status": "pending", "data_quality": "WAITING"
    }
    row.update(telemetry)
    row.update({
        "btc_close_1h": btc.get("close_1h", ""),
        "btc_close_4h": btc.get("close_4h", ""),
        "btc_close_1d": btc.get("close_1d", ""),
        "btc_ema50_1h": btc.get("ema50_1h", ""),
        "btc_ema50_4h": btc.get("ema50_4h", ""),
        "btc_ema50_1d": btc.get("ema50_1d", "")
    })

    frame = load_log()
    if not frame.empty and (frame["signal_id"].astype(str) == row["signal_id"]).any():
        return
    frame = pd.concat([frame, pd.DataFrame([row])], ignore_index=True)
    save_log(frame)


# =========================================================
# OUTCOME TRACKING
# Conservative OHLC rule: if SL and target are both touched
# inside the same candle, classify as ambiguous, not as a win.
# =========================================================
def directional_return(direction, entry, close):
    if entry <= 0:
        return np.nan
    if direction == "LONG":
        return (close / entry - 1) * 100
    return (entry / close - 1) * 100 if close > 0 else np.nan


def excursion(direction, entry, window):
    if window.empty or entry <= 0:
        return np.nan, np.nan
    if direction == "LONG":
        mfe = (window["high"].max() / entry - 1) * 100
        mae = (window["low"].min() / entry - 1) * 100
    else:
        mfe = (entry / window["low"].min() - 1) * 100
        mae = (entry / window["high"].max() - 1) * 100
    return round(float(mfe), 4), round(float(mae), 4)


def classify_window(direction, entry, stop, tp1, tp2, window):
    """Returns label, ambiguous flag, first-touch bar index, bars-to-level map."""
    if window.empty:
        return "", 0, "", {"SL": "", "TP1": "", "TP2": ""}
    bars_to = {"SL": "", "TP1": "", "TP2": ""}
    first_label = "NONE"
    first_bar = ""
    ambiguous = 0

    for bar_number, candle in enumerate(window.itertuples(index=False), start=1):
        high, low = float(candle.high), float(candle.low)
        if direction == "LONG":
            hit_sl = low <= stop
            hit_tp1 = high >= tp1
            hit_tp2 = high >= tp2
        else:
            hit_sl = high >= stop
            hit_tp1 = low <= tp1
            hit_tp2 = low <= tp2

        if hit_sl and bars_to["SL"] == "":
            bars_to["SL"] = bar_number
        if hit_tp1 and bars_to["TP1"] == "":
            bars_to["TP1"] = bar_number
        if hit_tp2 and bars_to["TP2"] == "":
            bars_to["TP2"] = bar_number

        # OHLC cannot reveal intrabar order when both stop and a target are touched.
        if hit_sl and (hit_tp1 or hit_tp2):
            first_label = "AMBIGUOUS"
            first_bar = bar_number
            ambiguous = 1
            break
        if hit_sl:
            first_label, first_bar = "SL", bar_number
            break
        if hit_tp2:
            first_label, first_bar = "TP2", bar_number
            break
        if hit_tp1:
            first_label, first_bar = "TP1", bar_number
            break

    return first_label, ambiguous, first_bar, bars_to


def update_outcomes():
    frame = load_log()
    if frame.empty:
        return

    frame["candle_ts"] = pd.to_numeric(frame["candle_ts"], errors="coerce")
    now = utc_now_ms()
    changed = False
    cache = {}

    for idx, row in frame.iterrows():
        if str(row.get("status", "")) == "done":
            continue
        if pd.isna(row["candle_ts"]):
            continue

        ts = int(row["candle_ts"])
        symbol = str(row["symbol"])
        direction = str(row.get("direction", "LONG")).upper()
        entry, stop = sf(row["price"]), sf(row["stop"])
        tp1, tp2 = sf(row["tp1"]), sf(row["tp2"])
        if entry <= 0 or stop <= 0 or tp1 <= 0 or tp2 <= 0:
            frame.at[idx, "data_quality"] = "INVALID_LEVELS"
            changed = True
            continue

        # Need up to 24 complete bars after the signal candle.
        if now < ts + 25 * TF_MS["1H"]:
            # Still update any fully completed shorter horizon.
            pass

        if symbol not in cache:
            cache[symbol] = fetch_candles(symbol, "1H", 300, enforce=False)
            time.sleep(0.08)
        candles = cache[symbol]
        if candles is None:
            frame.at[idx, "data_quality"] = "NO_CANDLE_DATA"
            changed = True
            continue

        after = candles[candles["timestamp"] > ts].sort_values("timestamp").reset_index(drop=True)
        if after.empty:
            continue

        # Require consecutive hourly candles from the first candle after signal.
        expected_first = ts + TF_MS["1H"]
        after = after[after["timestamp"] >= expected_first].reset_index(drop=True)
        if after.empty:
            continue

        for hours in OUTCOME_HORIZONS:
            horizon_end = ts + (hours + 1) * TF_MS["1H"]
            if now < horizon_end:
                continue
            sub = after[after["timestamp"] <= ts + hours * TF_MS["1H"]].head(hours)
            complete = (
                len(sub) == hours and
                int(sub["timestamp"].iloc[0]) == expected_first and
                bool(np.all(np.diff(sub["timestamp"].to_numpy()) == TF_MS["1H"]))
            )
            frame.at[idx, f"data_complete_{hours}h"] = int(complete)
            if not complete:
                frame.at[idx, "data_quality"] = "INCOMPLETE_CANDLES"
                continue

            close = sf(sub["close"].iloc[-1])
            frame.at[idx, f"r_{hours}h"] = round(directional_return(direction, entry, close), 4)
            mfe, mae = excursion(direction, entry, sub)
            frame.at[idx, f"mfe_{hours}h"] = mfe
            frame.at[idx, f"mae_{hours}h"] = mae

            outcome, ambiguous, first_bar, bars_to = classify_window(
                direction, entry, stop, tp1, tp2, sub
            )
            frame.at[idx, f"out_{hours}h"] = outcome
            frame.at[idx, f"ambiguous_{hours}h"] = ambiguous

            if hours == 24:
                frame.at[idx, "first_touch_24h"] = outcome
                frame.at[idx, "first_touch_bar_24h"] = first_bar
                frame.at[idx, "bars_to_sl"] = bars_to["SL"]
                frame.at[idx, "bars_to_tp1"] = bars_to["TP1"]
                frame.at[idx, "bars_to_tp2"] = bars_to["TP2"]
                frame.at[idx, "mfe"] = mfe
                frame.at[idx, "mae"] = mae

        complete_24 = str(frame.at[idx, "data_complete_24h"]) == "1"
        if complete_24:
            frame.at[idx, "status"] = "done"
            frame.at[idx, "data_quality"] = "OK"
        else:
            frame.at[idx, "status"] = "pending"

        changed = True

    if changed:
        save_log(frame)
        logger.info("OUTCOMES UPDATED")


# =========================================================
# CANDLE SYNC
# =========================================================
def wait_for_candle_close(max_wait=150):
    hour = TF_MS["1H"]
    now = utc_now_ms()
    next_boundary = hour - (now % hour)
    if next_boundary <= 180_000:
        expected_close = (now // hour) * hour + hour
        extra = next_boundary / 1000
    else:
        expected_close = (now // hour) * hour
        extra = 0

    deadline = time.time() + extra + max_wait
    expected_ts = expected_close - hour
    while time.time() < deadline:
        data = get_json(
            f"{OKX_BASE}/api/v5/market/candles",
            {"instId": BTC_INST_ID, "bar": "1H", "limit": "3"},
            retries=2
        )
        for candle in rows(data):
            if len(candle) >= 9 and str(candle[8]) == "1" and int(sf(candle[0])) == expected_ts:
                return expected_close
        time.sleep(3)

    logger.warning("CANDLE SYNC TIMEOUT; using latest completed candle boundary")
    return expected_close - hour


# =========================================================
# SCAN
# =========================================================
def scan():
    global SCAN_REF_MS
    SCAN_REF_MS = wait_for_candle_close()
    logger.info("SCAN REF: %s", pd.Timestamp(SCAN_REF_MS, unit="ms", tz="UTC"))

    btc = btc_regime()
    logger.info("BTC: %s (%s/3)", btc["regime"], btc["score"])

    swaps = get_swaps()
    tickers = get_tickers()
    symbols = select_symbols(swaps, tickers)
    logger.info("SYMBOLS: %s", len(symbols))

    stats = Counter()
    signals = []

    for index, symbol in enumerate(symbols, 1):
        try:
            d1h = fetch_candles(symbol, "1H")
            d4h = fetch_candles(symbol, "4H")
            d1d = fetch_candles(symbol, "1D")
            if any(data is None for data in (d1h, d4h, d1d)):
                stats["no_data"] += 1
                continue
            if len(d1h) < 220 or len(d4h) < 220:
                stats["short"] += 1
                continue

            d1h, d4h, d1d = add_indicators(d1h), add_indicators(d4h), add_indicators(d1d)
            long_signal = detect_test_long(d1h, d4h, d1d, btc)
            short_signal = detect_test_short(d1h, d4h, d1d, btc)

            for signal, direction in ((long_signal, "LONG"), (short_signal, "SHORT")):
                if signal:
                    if not already_sent(symbol, signal["candle_ts"], direction):
                        signals.append((symbol, signal, direction))
                        logger.info("SIGNAL | %s | %s", direction, symbol)
                    else:
                        stats[f"dedup_{direction.lower()}"] += 1

            if not long_signal and not short_signal:
                stats["no_signal"] += 1

        except Exception as exc:
            stats["error"] += 1
            logger.warning("ERROR | %s | %s", symbol, exc)

        if index % 25 == 0:
            logger.info("PROGRESS %s/%s | signals=%s", index, len(symbols), len(signals))

    logger.info("STATS: %s", dict(stats))
    logger.info("SIGNALS: %s", len(signals))

    for symbol, signal, direction in signals:
        message = build_message(symbol, signal, direction)
        if send_telegram(message):
            try:
                log_signal(symbol, signal, direction)
                logger.info("SENT + LOGGED | %s %s", direction, symbol)
            except Exception as exc:
                logger.exception("LOG FAILED AFTER TELEGRAM SEND | %s %s | %s", direction, symbol, exc)
        else:
            logger.warning("SEND FAILED | %s %s", direction, symbol)


def main():
    logger.info("=" * 60)
    logger.info("TEST DUAL SCANNER %s", VERSION)
    logger.info("=" * 60)
    try:
        update_outcomes()
    except Exception as exc:
        logger.exception("OUTCOMES UPDATE FAILED: %s", exc)
    scan()
    logger.info("DONE")


if __name__ == "__main__":
    main()
