import os
import time
import json
import logging
from collections import Counter
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
import numpy as np
import pandas as pd

# ============================================================
# SMC HUNTER V3 - OKX USDT PERPETUAL LONG SCANNER
# Main TF: 1H | Confirmation TF: 4H, 1D
# Logic: Liquidity Sweep -> CHoCH -> candle/volume/RSI/4H gates
#        -> optional-quality score -> compact Telegram message
# Stop = below the sweep low (structural). Every signal is logged
# and tracked for 72 hourly bars (returns, MFE/MAE, first SL/TP hit).
# NOT backtested as a whole. Use DRY_RUN=1 to collect data without
# sending Telegram messages.
# ============================================================

VERSION = "SMC HUNTER V3.1 + BASE BREAK + FVG"
BASE_URL = "https://www.okx.com"

# ---------------- configuration ----------------
SCAN_TOP = int(os.getenv("SCAN_TOP", "300"))
MIN_24H_TURNOVER = float(os.getenv("MIN_24H_TURNOVER", "1000000"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "5"))
REQUEST_TIMEOUT = 15
WAIT_FOR_CANDLE_SEC = int(os.getenv("WAIT_FOR_CANDLE_SEC", "150"))
DRY_RUN = os.getenv("DRY_RUN", "0").strip() == "1"
SEND_STATUS = os.getenv("SEND_STATUS", "1").strip() == "1"

SWEEP_BARS = int(os.getenv("SWEEP_BARS", "5"))
SWEEP_LOOKBACK = 20
CHOCH_LOOKBACK = 10
MIN_RVOL = float(os.getenv("MIN_RVOL", "1.5"))
MIN_BODY_ATR = float(os.getenv("MIN_BODY_ATR", "0.5"))
MIN_CLOSE_POS = float(os.getenv("MIN_CLOSE_POS", "0.60"))
RSI_MIN, RSI_MAX = 40.0, 75.0
MIN_SCORE = int(os.getenv("SMC_MIN_SCORE", "2"))   # score is 0..6 (optional factors only)
MAX_SCORE = 6

SL_ATR_BUFFER = 0.20
MAX_SL_PCT = 0.08
ALLOW_WIDE_STOP = os.getenv("ALLOW_WIDE_STOP", "1").strip() == "1"   # 1 = send signals whose structural stop is > MAX_SL_PCT with a warning; 0 = skip them (old behaviour)
TP1_R = 1.5
TP2_R = 3.0
OI_RISE_PCT = float(os.getenv("OI_RISE_PCT", "0.5"))
TRACK_BARS = 72

# ---- BASE BREAK (flat base -> explosive breakout). No SL/TP by design. ----
BASE_ENABLED = os.getenv("BASE_ENABLED", "1").strip() == "1"
BASE_DRY_RUN = DRY_RUN or os.getenv("BASE_DRY_RUN", "0").strip() == "1"
BASE_BARS = int(os.getenv("BASE_BARS", "24"))
BASE_MAX_RANGE_PCT = float(os.getenv("BASE_MAX_RANGE_PCT", "6.0"))
BASE_CALM_ATR = float(os.getenv("BASE_CALM_ATR", "2.0"))        # no base candle with body > 2 ATR
BASE_MIN_BODY_ATR = float(os.getenv("BASE_MIN_BODY_ATR", "3.0"))
BASE_MIN_MOVE_PCT = float(os.getenv("BASE_MIN_MOVE_PCT", "4.0"))  # signal candle body >= 4% of open
BASE_MIN_RVOL = float(os.getenv("BASE_MIN_RVOL", "3.0"))
BASE_MIN_CLOSE_POS = 0.70
BASE_LATE_MOVE_PCT = 15.0   # message warning only
BASE_COOLDOWN_BARS = 24

# ---- FVG (display + log only; never used in any signal rule) ----
FVG_LOOKBACK = 30
FVG_MIN_PCT = 0.10      # ignore gaps smaller than 0.10% of price
FVG_COLUMNS = ["fvg_bottom", "fvg_top", "fvg_dist_pct", "fvg_bars_ago", "fvg_touched", "fvg_retest", "fvg_retest_bar"]

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

CSV_FILE = os.getenv("SMC_CSV", "smc_hunter_v2_signals.csv")
STATE_FILE = os.getenv("SMC_STATE", "smc_hunter_v2_state.json")
BASE_CSV_FILE = os.getenv("BASE_CSV", "base_break_signals.csv")
BASE_COLUMNS = [
    "logged_at", "symbol", "candle_ts", "candle_time", "price", "base_high", "base_low",
    "base_range_pct", "move_pct", "body_atr", "rvol", "rsi", "change_24h", "turnover_24h",
    "btc_score", "hour_utc", "upper_wick_pct", "ext_ema20_atr", "dist_vwap_pct", "above_vwap",
    "n_signals_hour", "delivery", "status", "bars_tracked", "r1h", "r4h", "r24h", "r72h", "mfe", "mae",
    "fvg_bottom", "fvg_top", "fvg_dist_pct", "fvg_bars_ago", "fvg_touched", "fvg_retest", "fvg_retest_bar",
]

H1 = 3_600_000
CSV_COLUMNS = [
    "logged_at", "symbol", "candle_ts", "candle_time", "price", "stop", "tp1", "tp2",
    "support_dist", "score", "rvol", "rsi", "htf_score", "daily_bull", "weekly_bull",
    "oi_rising", "sweep_bars_ago", "sweep_level", "choch_level", "change_24h",
    "nth_today", "delivery", "status", "bars_tracked", "r1h", "r4h", "r24h", "r72h",
    "mfe", "mae", "first_hit",
    "fvg_bottom", "fvg_top", "fvg_dist_pct", "fvg_bars_ago", "fvg_touched", "fvg_retest", "fvg_retest_bar",
    "wide_stop",
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("SMC_HUNTER")

session = requests.Session()
session.headers.update({"User-Agent": "SMC-HUNTER-V3/1.0", "Accept": "application/json"})

STATS = Counter()
BASE_CANDIDATES = []

EXCLUDED_NON_CRYPTO_BASES = {
    "WTI", "BRENT", "OIL", "CRUDE", "USOIL", "UKOIL", "XTI", "XBR", "NATGAS", "NG", "GAS", "LNG",
    "AAPL", "TSLA", "NVDA", "MSFT", "AMZN", "META", "GOOGL", "GOOG", "NFLX", "COIN", "MSTR",
    "AMD", "INTC", "ORCL", "IBM", "CRM", "AVGO", "QCOM", "MU", "ADBE", "CSCO", "PYPL", "SHOP",
    "UBER", "ABNB", "DIS", "NKE", "BA", "JPM", "BAC", "WFC", "C", "GS", "MS", "V", "MA", "XOM",
    "CVX", "PFE", "MRNA", "JNJ", "LLY", "UNH", "COST", "WMT", "KO", "PEP", "MCD", "SBUX", "T",
    "VZ", "F", "GM", "CAT", "GE", "PLTR", "SNOW", "PANW", "CRWD", "ARM", "SMCI", "DELL", "SPX",
    "SP500", "NDX", "NASDAQ", "DJI", "DJIA", "US30", "US500", "US100", "DAX", "FTSE", "NIKKEI",
    "HSI", "XAU", "XAG", "SPCX",
}


# ---------------- helpers ----------------
def safe_float(value, default=0.0):
    try:
        result = float(value)
        return result if np.isfinite(result) else default
    except Exception:
        return default


def utc_now_ms():
    return int(time.time() * 1000)


def okx_get(path, params=None, retries=3):
    last_exc = None
    for attempt in range(retries):
        try:
            response = session.get(BASE_URL + path, params=params, timeout=REQUEST_TIMEOUT)
            if response.status_code == 429:
                time.sleep(1.5 * (attempt + 1))
                continue
            response.raise_for_status()
            payload = response.json()
            if str(payload.get("code")) != "0":
                raise RuntimeError(f"OKX API error: {payload.get('msg')}")
            return payload.get("data", [])
        except Exception as exc:
            last_exc = exc
            time.sleep(0.6 * (attempt + 1))
    raise RuntimeError(f"OKX request failed: {path} | {last_exc}")


def is_allowed_crypto_swap(inst_id):
    if not isinstance(inst_id, str):
        return False
    parts = inst_id.upper().split("-")
    if len(parts) != 3:
        return False
    base, quote, kind = parts
    return quote == "USDT" and kind == "SWAP" and base not in EXCLUDED_NON_CRYPTO_BASES


def get_universe():
    instruments = okx_get("/api/v5/public/instruments", {"instType": "SWAP"})
    tickers = okx_get("/api/v5/market/tickers", {"instType": "SWAP"})
    ticker_map = {x.get("instId"): x for x in tickers}
    universe = []
    for inst in instruments:
        inst_id = inst.get("instId", "")
        if not is_allowed_crypto_swap(inst_id) or inst.get("state") != "live":
            continue
        if inst.get("settleCcy") != "USDT":
            continue
        # instCategory 3-6 = stocks / commodities / forex / bonds: not crypto
        if str(inst.get("instCategory", "") or "") in ("3", "4", "5", "6"):
            STATS["non_crypto_category"] += 1
            continue
        t = ticker_map.get(inst_id)
        if not t:
            continue
        last = safe_float(t.get("last"))
        open24 = safe_float(t.get("open24h"))
        turnover = safe_float(t.get("volCcy24h")) * last
        if last <= 0 or turnover < MIN_24H_TURNOVER:
            continue
        change = ((last / open24 - 1) * 100) if open24 > 0 else 0.0
        universe.append({"symbol": inst_id, "turnover": turnover, "last": last, "change_24h": change})
    universe.sort(key=lambda x: x["turnover"], reverse=True)
    return universe[:SCAN_TOP]


def get_candles(inst_id, bar, limit):
    raw = okx_get("/api/v5/market/candles", {"instId": inst_id, "bar": bar, "limit": str(limit)})
    if not raw:
        return None
    raw = list(reversed(raw))                      # chronological
    rows = []
    for r in raw:
        if len(r) < 9 or str(r[8]) != "1":         # confirmed candles only
            continue
        rows.append({
            "ts": int(safe_float(r[0])), "open": safe_float(r[1]), "high": safe_float(r[2]),
            "low": safe_float(r[3]), "close": safe_float(r[4]), "volume": safe_float(r[5]),
        })
    if len(rows) < 40:
        return None
    return pd.DataFrame(rows).reset_index(drop=True)


def wait_for_candle_close(max_wait=WAIT_FOR_CANDLE_SEC):
    """Return the open timestamp (ms) of the newest 1H candle that must be closed now."""
    now = utc_now_ms()
    to_boundary = H1 - (now % H1)
    if to_boundary <= 180_000:                      # started just before the hour: wait for it
        expected_close = (now // H1) * H1 + H1
        extra_wait = to_boundary / 1000.0
    else:
        expected_close = (now // H1) * H1
        extra_wait = 0.0
    expected_ts = expected_close - H1
    if (now - expected_close) / 1000.0 > 600:
        log.info("CANDLE SYNC | late start: %.1f min after close", (now - expected_close) / 60000.0)
        return expected_ts
    deadline = time.time() + extra_wait + max_wait
    while True:
        try:
            data = okx_get("/api/v5/market/candles", {"instId": "BTC-USDT-SWAP", "bar": "1H", "limit": "3"}, retries=1)
            if any(len(r) >= 9 and str(r[8]) == "1" and int(safe_float(r[0])) == expected_ts for r in data):
                log.info("CANDLE SYNC | confirmed | %.1f sec after close", (utc_now_ms() - expected_close) / 1000.0)
                return expected_ts
        except Exception:
            pass
        if time.time() >= deadline:
            break
        time.sleep(3)
    STATS["candle_not_confirmed"] += 1
    log.warning("CANDLE SYNC | candle not confirmed in time, using previous closed candle")
    return expected_ts - H1


# ---------------- indicators ----------------
def ema(series, period):
    return series.ewm(span=period, adjust=False).mean()


def rsi(series, period=14):
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    return (100 - (100 / (1 + rs))).fillna(50)


def atr(df, period=14):
    prev_close = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - prev_close).abs(),
                    (df["low"] - prev_close).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()


def add_indicators(df):
    df = df.copy()
    df["ema20"] = ema(df["close"], 20)
    df["ema50"] = ema(df["close"], 50)
    df["rsi"] = rsi(df["close"], 14)
    df["atr"] = atr(df, 14)
    df["rvol"] = df["volume"] / df["volume"].rolling(20).mean().replace(0, np.nan)
    return df


def weekly_bull(df_1d, expected_close_ms):
    """Last COMPLETED weekly close above weekly EMA10."""
    try:
        if df_1d is None or len(df_1d) < 60:
            return False
        w = df_1d.copy()
        w.index = pd.to_datetime(w["ts"], unit="ms", utc=True)
        weekly = w.resample("W-SUN").agg({"open": "first", "high": "max", "low": "min",
                                          "close": "last", "volume": "sum"}).dropna()
        now_ts = pd.Timestamp(expected_close_ms, unit="ms", tz="UTC")
        current_week = pd.Series([0], index=[now_ts]).resample("W-SUN").max().index[-1]
        weekly = weekly[weekly.index < current_week]
        if len(weekly) < 10:
            return False
        e = ema(weekly["close"], 10)
        return bool(weekly["close"].iloc[-1] > e.iloc[-1] > 0)
    except Exception:
        return False


# ---------------- SMC logic ----------------
def find_recent_sweep(df, max_bars=SWEEP_BARS):
    """Most recent bullish sweep in the last max_bars + current candle: wick below the prior
    20-bar low, close back above it, bullish candle closing in the upper half. A sweep is
    discarded if price has since made a lower low than the sweep low (setup already failed)."""
    last_idx = len(df) - 1
    first_idx = max(SWEEP_LOOKBACK, last_idx - max_bars)
    for i in range(last_idx, first_idx - 1, -1):
        ref_low = float(df["low"].iloc[i - SWEEP_LOOKBACK:i].min())
        c = df.iloc[i]
        if ref_low <= 0:
            continue
        rng = max(float(c["high"] - c["low"]), 1e-12)
        close_pos = float((c["close"] - c["low"]) / rng)
        if not (c["close"] > c["open"] and c["low"] < ref_low < c["close"] and close_pos >= 0.50):
            continue
        sweep_low = float(c["low"])
        if i < last_idx and float(df["low"].iloc[i + 1:].min()) < sweep_low:
            continue
        return {"index": i, "bars_ago": last_idx - i, "level": ref_low, "sweep_low": sweep_low}
    return None


def detect_choch(df):
    """Fresh close above the prior 10-bar structure high (previous candle had not closed above)."""
    if len(df) < 20:
        return None
    last, prev = df.iloc[-1], df.iloc[-2]
    ref_high = float(df["high"].iloc[-(CHOCH_LOOKBACK + 2):-2].max())
    if prev["close"] <= ref_high < last["close"]:
        return {"level": ref_high}
    return None


def detect_bos20(df):
    return bool(df["close"].iloc[-1] > df["high"].iloc[-21:-1].max())


def htf_4h_score(df4):
    last, prev = df4.iloc[-1], df4.iloc[-2]
    above50 = bool(last["close"] > last["ema50"])
    score = int(above50)
    if above50 and (last["ema20"] > last["ema50"] or
                    (last["close"] > prev["close"] and last["ema20"] >= prev["ema20"])):
        score += 1
    return score, above50


def analyze_symbol(item, expected_ts, oi_now, state, expected_close_ms):
    sym = item["symbol"]
    try:
        df1 = get_candles(sym, "1H", 100)
        if df1 is None:
            STATS["no_data"] += 1
            return None
        if int(df1["ts"].iloc[-1]) != expected_ts:
            STATS["stale_candle"] += 1
            return None
        df1 = add_indicators(df1)

        if BASE_ENABLED:
            try:
                base_sig = detect_base_break(df1, item)
                if base_sig:
                    BASE_CANDIDATES.append(base_sig)
            except Exception as exc:
                STATS["base_exception"] += 1
                log.warning("BASE ERROR | %s | %s", sym, exc)

        sweep = find_recent_sweep(df1)
        if sweep is None:
            STATS["no_sweep"] += 1
            return None
        choch = detect_choch(df1)
        if choch is None:
            STATS["no_choch"] += 1
            return None

        last = df1.iloc[-1]
        atr_v = safe_float(last["atr"])
        rng = max(float(last["high"] - last["low"]), 1e-12)
        body = float(last["close"] - last["open"])
        close_pos = float((last["close"] - last["low"]) / rng)
        rvol = safe_float(last["rvol"])
        rsi_v = safe_float(last["rsi"], 50.0)
        if not (atr_v > 0 and body >= MIN_BODY_ATR * atr_v and close_pos >= MIN_CLOSE_POS):
            STATS["weak_candle"] += 1
            return None
        if rvol < MIN_RVOL:
            STATS["low_rvol"] += 1
            return None
        if not (RSI_MIN <= rsi_v <= RSI_MAX):
            STATS["rsi_out"] += 1
            return None

        entry = float(last["close"])
        stop = float(sweep["sweep_low"]) - SL_ATR_BUFFER * atr_v
        risk = entry - stop
        wide_stop = bool(risk > 0 and risk / entry > MAX_SL_PCT)
        if risk <= 0 or (wide_stop and not ALLOW_WIDE_STOP):
            STATS["stop_too_far"] += 1          # structural stop too wide: skip, do not clamp
            return None
        if wide_stop:
            STATS["wide_stop_allowed"] += 1     # sent with a warning; flagged in the CSV

        df4 = get_candles(sym, "4H", 100)
        if df4 is None:
            STATS["no_data"] += 1
            return None
        df4 = add_indicators(df4)
        htf, above50 = htf_4h_score(df4)
        if not above50:
            STATS["htf_bear"] += 1
            return None

        df1d = get_candles(sym, "1D", 120)
        daily_bull = bool(df1d is not None and
                          df1d["close"].iloc[-1] > ema(df1d["close"], 50).iloc[-1])
        weekly = weekly_bull(df1d, expected_close_ms)

        oi_val = oi_now.get(sym)
        prev = state.get("oi", {}).get(sym)
        oi_rising = False
        if oi_val is not None and prev and prev.get("v", 0) > 0:
            age = utc_now_ms() - int(prev.get("t", 0))
            if 20 * 60_000 <= age <= 6 * 3_600_000:
                oi_rising = oi_val > prev["v"] * (1 + OI_RISE_PCT / 100.0)

        bos = detect_bos20(df1)
        score = 0
        score += int(bos)
        score += int(rvol >= 3.0)
        score += int(htf == 2)
        score += int(daily_bull)
        score += int(oi_rising)
        score += int(sweep["bars_ago"] <= 2)
        if score < MIN_SCORE:
            STATS["low_score"] += 1
            return None

        candle_ts = int(last["ts"])
        return {
            "symbol": sym, "turnover": item["turnover"], "change_24h": item["change_24h"],
            "price": entry, "stop": stop, "tp1": entry + TP1_R * risk, "tp2": entry + TP2_R * risk,
            "support_dist": (entry - float(sweep["sweep_low"])) / float(sweep["sweep_low"]) * 100.0,
            "score": score, "rvol": rvol, "rsi": rsi_v, "htf_score": htf,
            "daily_bull": daily_bull, "weekly_bull": weekly, "oi_rising": oi_rising,
            "sweep_bars_ago": sweep["bars_ago"], "sweep_level": float(sweep["level"]),
            "choch_level": float(choch["level"]), "candle_ts": candle_ts,
            "candle_time": datetime.fromtimestamp((candle_ts + H1) / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M"),
            "above50_4h": above50,
            "fvg": find_fvg(df1, entry),
            "wide_stop": wide_stop,
        }
    except Exception as exc:
        STATS["exception"] += 1
        log.warning("ANALYZE ERROR | %s | %s", sym, exc)
        return None


# ---------------- state / csv ----------------
def load_state():
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            data.setdefault("oi", {})
            data.setdefault("sent", {})
            data.setdefault("base_sent", {})
            return data
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return {"oi": {}, "sent": {}, "base_sent": {}}


def save_state(state):
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False)
    os.replace(tmp, STATE_FILE)


def load_csv():
    if not os.path.exists(CSV_FILE):
        return pd.DataFrame(columns=CSV_COLUMNS)
    try:
        df = pd.read_csv(CSV_FILE, encoding="utf-8-sig")
    except Exception as exc:
        log.warning("CSV READ ERROR: %s", exc)
        return pd.DataFrame(columns=CSV_COLUMNS)
    for col in CSV_COLUMNS:
        if col not in df.columns:
            df[col] = np.nan
    return df[CSV_COLUMNS]


def save_csv(df):
    tmp = CSV_FILE + ".tmp"
    df.to_csv(tmp, index=False, encoding="utf-8-sig")
    os.replace(tmp, CSV_FILE)


def count_signals_24h(df, symbol):
    if df.empty:
        return 0
    cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(hours=24)
    t = pd.to_datetime(df["logged_at"], errors="coerce", utc=True)
    mask = (df["symbol"] == symbol) & (t >= cutoff) & (df["delivery"].isin(["SENT", "DRY"]))
    return int(mask.sum())


def csv_row(sig, delivery, nth):
    return {
        "logged_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "symbol": sig["symbol"], "candle_ts": sig["candle_ts"], "candle_time": sig["candle_time"],
        "price": sig["price"], "stop": sig["stop"], "tp1": sig["tp1"], "tp2": sig["tp2"],
        "support_dist": round(sig["support_dist"], 2), "score": sig["score"],
        "rvol": round(sig["rvol"], 2), "rsi": round(sig["rsi"], 1), "htf_score": sig["htf_score"],
        "daily_bull": sig["daily_bull"], "weekly_bull": sig["weekly_bull"],
        "oi_rising": sig["oi_rising"], "sweep_bars_ago": sig["sweep_bars_ago"],
        "sweep_level": sig["sweep_level"], "choch_level": sig["choch_level"],
        "change_24h": round(sig["change_24h"], 2), "nth_today": nth, "delivery": delivery,
        "status": "pending", "bars_tracked": 0, "r1h": np.nan, "r4h": np.nan, "r24h": np.nan,
        "r72h": np.nan, "mfe": np.nan, "mae": np.nan, "first_hit": "",
        "wide_stop": int(bool(sig.get("wide_stop"))),
        **fvg_fields(sig),
    }


# ---------------- outcome tracking ----------------
def evaluate_outcome(row, bars):
    """bars = DataFrame of confirmed 1H candles strictly after the signal candle (chronological)."""
    entry, stop = float(row["price"]), float(row["stop"])
    tp1, tp2 = float(row["tp1"]), float(row["tp2"])
    bars = bars.iloc[:TRACK_BARS]
    n = len(bars)
    out = {"bars_tracked": n}
    if n == 0:
        return out
    closes = bars["close"].to_numpy()
    for k, name in ((1, "r1h"), (4, "r4h"), (24, "r24h"), (72, "r72h")):
        out[name] = round((closes[k - 1] / entry - 1) * 100, 2) if n >= k else np.nan
    out["mfe"] = round((bars["high"].max() / entry - 1) * 100, 2)
    out["mae"] = round((bars["low"].min() / entry - 1) * 100, 2)
    out.update(fvg_retest_fields(row, bars))
    first_hit = ""
    for _, b in bars.iterrows():
        if b["low"] <= stop:                       # conservative: stop first if both touched in one bar
            first_hit = "SL"
            break
        if b["high"] >= tp2:
            first_hit = "TP2"
            break
        if b["high"] >= tp1:
            first_hit = "TP1"
            break
    out["first_hit"] = first_hit
    return out


def update_outcomes(df):
    if df.empty:
        return df
    pending = df[(df["status"] == "pending") & (df["delivery"].isin(["SENT", "DRY"]))]
    if pending.empty:
        return df
    cache = {}
    updated = 0
    for idx, row in pending.iterrows():
        sym = row["symbol"]
        try:
            if sym not in cache:
                cache[sym] = get_candles(sym, "1H", 100)
            candles = cache[sym]
            if candles is None:
                continue
            ts = int(row["candle_ts"])
            age_bars = (utc_now_ms() - ts) // H1
            after = candles[candles["ts"] > ts]
            if age_bars > 95 and len(after) < TRACK_BARS:   # history no longer reachable
                df.at[idx, "status"] = "expired"
                continue
            res = evaluate_outcome(row, after)
            for k, v in res.items():
                df.at[idx, k] = v
            if res.get("bars_tracked", 0) >= TRACK_BARS:
                df.at[idx, "status"] = "done"
            updated += 1
        except Exception as exc:
            log.warning("OUTCOME ERROR | %s | %s", sym, exc)
    log.info("OUTCOMES UPDATED: %s rows", updated)
    return df


# ---------------- FVG (information only) ----------------
def find_fvg(df, price):
    """Most recent bullish Fair Value Gap in the last FVG_LOOKBACK bars that is not fully filled
    and whose bottom is below the current price. Gap = high[i-2] < low[i]; zone = [high[i-2], low[i]]."""
    try:
        highs = df["high"].to_numpy(dtype=float)
        lows = df["low"].to_numpy(dtype=float)
        last = len(df) - 1
        for i in range(last, max(2, last - FVG_LOOKBACK) - 1, -1):
            bottom, top = float(highs[i - 2]), float(lows[i])
            if top <= bottom or price <= 0:
                continue
            if (top - bottom) / price * 100.0 < FVG_MIN_PCT:
                continue
            if bottom >= price:
                continue
            later = lows[i + 1:]
            if len(later) and float(later.min()) <= bottom:
                continue                                   # fully filled
            touched = bool(len(later) and float(later.min()) <= top)
            return {"bottom": bottom, "top": top, "bars_ago": last - i,
                    "dist_pct": (price / top - 1) * 100.0, "touched": touched}
    except Exception as exc:
        log.warning("FVG ERROR: %s", exc)
    return None


def fvg_line(fvg):
    if not fvg:
        return "🟦 FVG: ندارد"
    where = ("قیمت داخل منطقه" if fvg["dist_pct"] < 0 else f"{fvg['dist_pct']:.1f}% زیر قیمت")
    age = "همین کندل" if fvg["bars_ago"] == 0 else f"{fvg['bars_ago']} کندل قبل"
    touched = " · لمس‌شده" if fvg["touched"] else ""
    return (f"🟦 FVG: <code>{format_price(fvg['bottom'])}</code> – <code>{format_price(fvg['top'])}</code> "
            f"({where} | {age}{touched})")


def fvg_fields(sig):
    f = sig.get("fvg")
    if not f:
        return {"fvg_bottom": "", "fvg_top": "", "fvg_dist_pct": "", "fvg_bars_ago": "", "fvg_touched": "",
                "fvg_retest": np.nan, "fvg_retest_bar": np.nan}
    return {"fvg_bottom": f["bottom"], "fvg_top": f["top"], "fvg_dist_pct": round(f["dist_pct"], 2),
            "fvg_bars_ago": f["bars_ago"], "fvg_touched": int(f["touched"]),
            "fvg_retest": np.nan, "fvg_retest_bar": np.nan}


def fvg_retest_fields(row, bars):
    top = safe_float(row.get("fvg_top"), 0.0)
    if top <= 0 or len(bars) == 0:
        return {}
    hit = np.flatnonzero(bars["low"].to_numpy(dtype=float) <= top)
    return {"fvg_retest": int(len(hit) > 0), "fvg_retest_bar": (int(hit[0]) + 1 if len(hit) else np.nan)}


# ---------------- telegram ----------------
def format_price(value):
    value = safe_float(value)
    if value <= 0:
        return "N/A"
    if value >= 1000:
        return f"{value:,.2f}"
    if value >= 1:
        return f"{value:.5f}".rstrip("0").rstrip(".")
    return f"{value:.10f}".rstrip("0").rstrip(".")


def dot(flag):
    return "🟢" if flag else "🔴"


def build_message(sig, nth):
    names = {1: "اول", 2: "دوم", 3: "سوم"}
    nth_text = names.get(nth, f"{nth}ام")
    rvol = sig["rvol"]
    rvol_text = f"{rvol:.1f}x" if rvol < 10 else f"{rvol:.0f}x"
    ch = sig["change_24h"]
    sl_pct = (sig["stop"] / sig["price"] - 1) * 100
    lines = [
        f"💎 <b>SMC</b> · سیگنال {nth_text} امروز",
        f"<b>{sig['symbol'].replace('-USDT-SWAP', '')}</b>",
        f"💰 <code>{format_price(sig['price'])}</code>  ({'🟢 +' if ch >= 0 else '🔴 '}{ch:.1f}% در ۲۴ ساعت)",
        f"📊 حجم <b>{rvol_text}</b> | RSI <b>{sig['rsi']:.1f}</b>",
        f"💪 قدرت <b>{sig['score']}/{MAX_SCORE}</b>",
        f"📅 4H {dot(sig['above50_4h'])} | روزانه {dot(sig['daily_bull'])} | هفتگی {dot(sig['weekly_bull'])}",
        f"🛡 فاصله تا حمایت (کف sweep): <b>{sig['support_dist']:.1f}%</b>",
        fvg_line(sig.get("fvg")),
        f"🛑 حد ضرر: <code>{format_price(sig['stop'])}</code> ({sl_pct:.1f}%)",
    ]
    if sig.get("wide_stop"):
        lines.append(f"⚠️ حد ضرر ساختاری دور ({abs(sl_pct):.0f}٪)؛ ورود دیر و ریسک برگشت بالا")
    return "\n".join(lines)


def telegram_send(message):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        log.error("Telegram secrets missing")
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    for attempt in range(3):
        try:
            r = session.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": message,
                                        "parse_mode": "HTML", "disable_web_page_preview": True},
                             timeout=REQUEST_TIMEOUT)
            if r.status_code == 429:
                try:
                    wait = safe_float(r.json().get("parameters", {}).get("retry_after", 2), 2)
                except Exception:
                    wait = 2
                time.sleep(max(1, wait))
                continue
            data = r.json()
            if r.status_code == 200 and data.get("ok") is True:
                return True
            log.error("Telegram rejected message: %s", data)
        except Exception as exc:
            log.warning("Telegram attempt %s failed: %s", attempt + 1, exc)
        time.sleep(1.5 * (attempt + 1))
    return False


# ---------------- BASE BREAK ----------------
def detect_base_break(df, item):
    """Flat 24-bar base, then the FIRST explosive candle closing above the base high.
    No RSI cap and no distance-from-support cap (those would reject exactly this pattern)."""
    n = BASE_BARS
    if len(df) < n + 30:
        return None
    last, prev = df.iloc[-1], df.iloc[-2]
    base = df.iloc[-(n + 1):-1]
    base_high, base_low = float(base["high"].max()), float(base["low"].min())
    close, open_ = float(last["close"]), float(last["open"])
    if base_low <= 0 or close <= base_high:
        return None
    range_pct = (base_high - base_low) / base_low * 100.0
    calm = not bool(((base["close"] - base["open"]).abs() > BASE_CALM_ATR * base["atr"]).any())
    if range_pct > BASE_MAX_RANGE_PCT or not calm:
        STATS["base_not_flat"] += 1
        return None
    prev_atr = safe_float(prev["atr"])
    high, low = float(last["high"]), float(last["low"])
    rng = max(high - low, 1e-12)
    body = close - open_
    close_pos = (close - low) / rng
    if not (prev_atr > 0 and body >= BASE_MIN_BODY_ATR * prev_atr and close_pos >= BASE_MIN_CLOSE_POS):
        STATS["base_weak_candle"] += 1
        return None
    move_pct = body / open_ * 100.0 if open_ > 0 else 0.0
    if move_pct < BASE_MIN_MOVE_PCT:
        STATS["base_small_move"] += 1
        return None
    rvol = safe_float(last["rvol"])
    if rvol < BASE_MIN_RVOL:
        STATS["base_low_rvol"] += 1
        return None

    atr_v = safe_float(last["atr"])
    ema20 = safe_float(last["ema20"])
    ts = df["ts"].to_numpy(dtype=float)
    tp = ((df["high"] + df["low"] + df["close"]) / 3.0).to_numpy(dtype=float)
    vol = df["volume"].to_numpy(dtype=float)
    day_start = (int(ts[-1]) // 86_400_000) * 86_400_000
    m = ts >= day_start
    v_sum = vol[m].sum()
    vwap = (tp[m] * vol[m]).sum() / v_sum if v_sum > 0 else np.nan
    candle_ts = int(last["ts"])
    return {
        "symbol": item["symbol"], "turnover": item["turnover"], "change_24h": item["change_24h"],
        "price": close, "base_high": base_high, "base_low": base_low, "base_range_pct": range_pct,
        "move_pct": move_pct, "body_atr": body / prev_atr, "rvol": rvol, "rsi": safe_float(last["rsi"], 50.0),
        "candle_ts": candle_ts,
        "candle_time": datetime.fromtimestamp((candle_ts + H1) / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M"),
        "hour_utc": int(((candle_ts + H1) // H1) % 24),
        "upper_wick_pct": (high - max(open_, close)) / rng * 100.0,
        "ext_ema20_atr": ((close - ema20) / atr_v) if (atr_v > 0 and ema20 > 0) else np.nan,
        "dist_vwap_pct": ((close / vwap - 1) * 100.0) if (np.isfinite(vwap) and vwap > 0) else np.nan,
        "above_vwap": int(np.isfinite(vwap) and close > vwap),
        "fvg": find_fvg(df, close),
    }


def btc_context():
    """BTC regime 0..3 = 1H/4H/1D close above EMA50 (same labels as HUNTER)."""
    try:
        score = 0
        for bar, limit in (("1H", 100), ("4H", 100), ("1D", 120)):
            d = get_candles("BTC-USDT-SWAP", bar, limit)
            if d is None:
                return {"score": None, "regime": "UNAVAILABLE"}
            score += int(d["close"].iloc[-1] > ema(d["close"], 50).iloc[-1])
        return {"score": score, "regime": {3: "BULLISH", 2: "MIXED-BULLISH", 1: "WEAK", 0: "BEARISH"}[score]}
    except Exception as exc:
        log.warning("BTC CONTEXT ERROR: %s", exc)
        return {"score": None, "regime": "UNAVAILABLE"}


def btc_status_text(regime):
    return {
        "BULLISH": "🟢 صعودی قوی (۳/۳)",
        "MIXED-BULLISH": "🟡 صعودی ضعیف (۲/۳) - با احتیاط",
        "WEAK": "🟠 ضعیف (۱/۳) - ریسک بالا",
        "BEARISH": "🔴 نزولی (۰/۳) - ریسک بسیار بالا",
    }.get(regime, "⚪ نامشخص")


def build_base_message(sig, btc):
    rvol = sig["rvol"]
    rvol_text = f"{rvol:.1f}x" if rvol < 10 else f"{rvol:.0f}x"
    ch = sig["change_24h"]
    lines = [
        "💥 <b>BASE BREAK</b> · انفجار از پایه",
        f"<b>{sig['symbol'].replace('-USDT-SWAP', '')}</b>",
        f"💰 <code>{format_price(sig['price'])}</code>  ({'🟢 +' if ch >= 0 else '🔴 '}{ch:.1f}% در ۲۴ ساعت)",
        f"🚀 حرکت کندل: <b>+{sig['move_pct']:.1f}%</b> | حجم <b>{rvol_text}</b> | RSI <b>{sig['rsi']:.1f}</b>",
        f"🧱 پایه ۲۴ ساعته: دامنه <b>{sig['base_range_pct']:.1f}%</b> | سقف پایه (سطح ریتست): <code>{format_price(sig['base_high'])}</code>",
        fvg_line(sig.get("fvg")),
        f"₿ <b>وضعیت بیت‌کوین:</b> {btc_status_text(btc.get('regime'))}",
    ]
    if sig["move_pct"] > BASE_LATE_MOVE_PCT:
        lines.append("⚠️ حرکت کندل بزرگ است؛ ورود دیر و ریسک برگشت بالا")
    return "\n".join(lines)


def load_base_csv():
    if not os.path.exists(BASE_CSV_FILE):
        return pd.DataFrame(columns=BASE_COLUMNS)
    try:
        df = pd.read_csv(BASE_CSV_FILE, encoding="utf-8-sig")
    except Exception as exc:
        log.warning("BASE CSV READ ERROR: %s", exc)
        return pd.DataFrame(columns=BASE_COLUMNS)
    for col in BASE_COLUMNS:
        if col not in df.columns:
            df[col] = np.nan
    return df[BASE_COLUMNS]


def save_base_csv(df):
    tmp = BASE_CSV_FILE + ".tmp"
    df[BASE_COLUMNS].to_csv(tmp, index=False, encoding="utf-8-sig")
    os.replace(tmp, BASE_CSV_FILE)


def base_csv_row(sig, delivery, btc, n_hour):
    def r(v, d):
        return round(float(v), d) if v is not None and np.isfinite(v) else ""
    return {
        "logged_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "symbol": sig["symbol"], "candle_ts": sig["candle_ts"], "candle_time": sig["candle_time"],
        "price": sig["price"], "base_high": sig["base_high"], "base_low": sig["base_low"],
        "base_range_pct": r(sig["base_range_pct"], 2), "move_pct": r(sig["move_pct"], 2),
        "body_atr": r(sig["body_atr"], 2), "rvol": r(sig["rvol"], 2), "rsi": r(sig["rsi"], 1),
        "change_24h": r(sig["change_24h"], 2), "turnover_24h": round(sig["turnover"]),
        "btc_score": ("" if btc.get("score") is None else btc["score"]), "hour_utc": sig["hour_utc"],
        "upper_wick_pct": r(sig["upper_wick_pct"], 1), "ext_ema20_atr": r(sig["ext_ema20_atr"], 2),
        "dist_vwap_pct": r(sig["dist_vwap_pct"], 2), "above_vwap": sig["above_vwap"],
        "n_signals_hour": n_hour, "delivery": delivery, "status": "pending", "bars_tracked": 0,
        "r1h": np.nan, "r4h": np.nan, "r24h": np.nan, "r72h": np.nan, "mfe": np.nan, "mae": np.nan,
        **fvg_fields(sig),
    }


def evaluate_base_outcome(row, bars):
    entry = float(row["price"])
    bars = bars.iloc[:TRACK_BARS]
    n = len(bars)
    out = {"bars_tracked": n}
    if n == 0:
        return out
    closes = bars["close"].to_numpy()
    for k, name in ((1, "r1h"), (4, "r4h"), (24, "r24h"), (72, "r72h")):
        out[name] = round((closes[k - 1] / entry - 1) * 100, 2) if n >= k else np.nan
    out["mfe"] = round((bars["high"].max() / entry - 1) * 100, 2)
    out["mae"] = round((bars["low"].min() / entry - 1) * 100, 2)
    out.update(fvg_retest_fields(row, bars))
    return out


def update_base_outcomes(df):
    if df.empty:
        return df
    pending = df[(df["status"] == "pending") & (df["delivery"].isin(["SENT", "DRY"]))]
    cache = {}
    for idx, row in pending.iterrows():
        sym = row["symbol"]
        try:
            if sym not in cache:
                cache[sym] = get_candles(sym, "1H", 100)
            candles = cache[sym]
            if candles is None:
                continue
            ts = int(row["candle_ts"])
            age_bars = (utc_now_ms() - ts) // H1
            after = candles[candles["ts"] > ts]
            if age_bars > 95 and len(after) < TRACK_BARS:
                df.at[idx, "status"] = "expired"
                continue
            res = evaluate_base_outcome(row, after)
            for k, v in res.items():
                df.at[idx, k] = v
            if res.get("bars_tracked", 0) >= TRACK_BARS:
                df.at[idx, "status"] = "done"
        except Exception as exc:
            log.warning("BASE OUTCOME ERROR | %s | %s", sym, exc)
    return df


def process_base_break(state, expected_ts):
    """Returns (found, sent). Independent of the SMC flow: any failure here is contained."""
    found = sent = 0
    try:
        base_df = load_base_csv()
        cands = sorted(BASE_CANDIDATES, key=lambda x: x["move_pct"], reverse=True)
        base_sent = state["base_sent"]
        fresh = [c for c in cands if (int(c["candle_ts"]) - int(safe_float(base_sent.get(c["symbol"], 0)))) >= BASE_COOLDOWN_BARS * H1]
        found = len(fresh)
        if fresh:
            btc = btc_context()
            rows = []
            for sig in fresh:
                delivery = "DRY" if BASE_DRY_RUN else ("SENT" if telegram_send(build_base_message(sig, btc)) else "FAILED")
                rows.append(base_csv_row(sig, delivery, btc, found))
                if delivery in ("SENT", "DRY"):
                    sent += 1
                    base_sent[sig["symbol"]] = str(sig["candle_ts"])
                    log.info("BASE %s: %s | move=%.1f%% | rvol=%.1f", delivery, sig["symbol"], sig["move_pct"], sig["rvol"])
                time.sleep(0.3)
            base_df = pd.concat([base_df, pd.DataFrame(rows, columns=BASE_COLUMNS)], ignore_index=True)
        base_df = update_base_outcomes(base_df)
        if len(base_df) or os.path.exists(BASE_CSV_FILE):
            save_base_csv(base_df)
        cutoff = expected_ts - 3 * 24 * H1
        state["base_sent"] = {s: k for s, k in base_sent.items() if safe_float(k) >= cutoff}
    except Exception as exc:
        log.warning("BASE PROCESS ERROR: %s", exc)
    return found, sent


# ---------------- main ----------------
def fetch_open_interest():
    """One bulk call for every SWAP: {instId: contracts}."""
    try:
        data = okx_get("/api/v5/public/open-interest", {"instType": "SWAP"})
        return {x.get("instId"): safe_float(x.get("oi")) for x in data if x.get("instId")}
    except Exception as exc:
        log.warning("OI unavailable: %s", exc)
        return {}


def main():
    started = time.time()
    log.info("%s STARTED | DRY_RUN=%s", VERSION, DRY_RUN)
    expected_ts = wait_for_candle_close()
    expected_close_ms = expected_ts + H1
    lag_min = (utc_now_ms() - expected_close_ms) / 60000.0

    state = load_state()
    universe = get_universe()
    if not universe:
        log.error("NO SYMBOLS SELECTED")
        return
    oi_now = fetch_open_interest()
    log.info("SELECTED %s SYMBOLS | OI readings: %s", len(universe), len(oi_now))

    candidates, analyzed = [], 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futures = [ex.submit(analyze_symbol, it, expected_ts, oi_now, state, expected_close_ms) for it in universe]
        for fut in as_completed(futures):
            analyzed += 1
            res = fut.result()
            if res:
                candidates.append(res)
    candidates.sort(key=lambda x: (x["score"], x["rvol"], x["turnover"]), reverse=True)
    log.info("CANDIDATES FOUND: %s", len(candidates))

    df = load_csv()
    sent_state = state["sent"]
    sent = failed = dup = 0
    new_rows = []
    for sig in candidates:
        key = str(sig["candle_ts"])
        if sent_state.get(sig["symbol"]) == key:
            dup += 1
            continue
        nth = count_signals_24h(pd.concat([df, pd.DataFrame(new_rows, columns=CSV_COLUMNS)]) if new_rows else df,
                                sig["symbol"]) + 1
        if DRY_RUN:
            delivery = "DRY"
        else:
            delivery = "SENT" if telegram_send(build_message(sig, nth)) else "FAILED"
        new_rows.append(csv_row(sig, delivery, nth))
        if delivery in ("SENT", "DRY"):
            sent += 1
            sent_state[sig["symbol"]] = key
            log.info("%s: %s | score=%s", delivery, sig["symbol"], sig["score"])
        else:
            failed += 1
        time.sleep(0.3)

    if new_rows:
        df = pd.concat([df, pd.DataFrame(new_rows, columns=CSV_COLUMNS)], ignore_index=True)
    df = update_outcomes(df)
    if len(df) or os.path.exists(CSV_FILE):
        save_csv(df)

    base_found, base_sent_n = (process_base_break(state, expected_ts) if BASE_ENABLED else (0, 0))

    now_ms = utc_now_ms()
    state["oi"] = {s: {"v": v, "t": now_ms} for s, v in oi_now.items() if v > 0}
    cutoff = expected_ts - 3 * 24 * H1
    state["sent"] = {s: k for s, k in sent_state.items() if safe_float(k) >= cutoff}
    save_state(state)

    elapsed = time.time() - started
    log.info("SCAN COMPLETED | Candidates: %s | Sent: %s | Dup: %s | Failed: %s | %.1fs | rejects=%s",
             len(candidates), sent, dup, failed, elapsed, dict(STATS))
    if SEND_STATUS and not DRY_RUN:
        telegram_send(
            f"📡 <b>{VERSION}</b> ({elapsed:.0f}s)\n"
            f"🔍 {analyzed}/{len(universe)} | 📨 {sent} | ♻️ {dup} | ❌ {failed}\n"
            f"🕒 lag {lag_min:.1f} دقیقه"
            + (f"\n💥 BASE: {base_found} | 📨 {base_sent_n}" if BASE_ENABLED else "")
        )


if __name__ == "__main__":
    main()
