"""Standalone 1H DUAL scanner for OKX SWAP:
1) Exact existing LONG signals (pullback + sweep reversal, untouched logic).
2) Strict quality SHORT_SCALP_DIR signals (Logic 2 + log-backed quality gate).
Sends both with explicit LONG / SHORT labels to Telegram and logs them.
"""
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from html import escape

import numpy as np
import pandas as pd
import requests

OKX = "https://www.okx.com"
H1 = 3_600_000
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
CHANNEL_ID = os.getenv("TELEGRAM_CHANNEL_ID", "").strip()

# --- تنظیمات لانگ (منطق تشخیص تغییر نمی‌کند) ---
SCAN_MODE = os.getenv("LONG_MODE", "both").strip().lower()  # pullback | sweep | both
MIN_TURNOVER = float(os.getenv("LONG_MIN_TURNOVER", "500000"))
MAX_ATR_PCT = float(os.getenv("LONG_MAX_ATR_PCT", "5.0"))
ZONE_TOL_PCT = float(os.getenv("LONG_ZONE_TOL_PCT", "2.5"))
MIN_TREND_PCT = float(os.getenv("LONG_MIN_TREND_PCT", "1.5"))
SL_ATR_BUF = float(os.getenv("LONG_SL_ATR_BUF", "0.6"))
MIN_SL_PCT = float(os.getenv("LONG_MIN_SL_PCT", "2.0"))
MAX_SL_PCT = float(os.getenv("LONG_MAX_SL_PCT", "6.0"))
RR_T1 = float(os.getenv("LONG_RR_T1", "1.5"))
RR_T2 = float(os.getenv("LONG_RR_T2", "3.0"))
MIN_RR_T1 = float(os.getenv("LONG_MIN_RR_T1", "1.2"))

REQUIRE_EMA50 = os.getenv("LONG_REQUIRE_EMA50", "1") == "1"
REQUIRE_TREND_12H = os.getenv("LONG_REQUIRE_TREND_12H", "0") == "1"
REQUIRE_RED_PREV = os.getenv("LONG_REQUIRE_RED_PREV", "1") == "1"
SUPPORT_LOOKBACK = int(os.getenv("LONG_SUPPORT_LOOKBACK", "48"))

SWEEP_LOOKBACK = int(os.getenv("LONG_SWEEP_LOOKBACK", "36"))
SWEEP_DROP_MIN_PCT = float(os.getenv("LONG_SWEEP_DROP_PCT", "4.0"))
SWEEP_MIN_WICK_ATR = float(os.getenv("LONG_SWEEP_WICK_ATR", "0.9"))
SWEEP_MIN_CLOSE_POS = float(os.getenv("LONG_SWEEP_CLOSE_POS", "0.62"))
SWEEP_RR_T1 = float(os.getenv("LONG_SWEEP_RR_T1", "1.8"))
SWEEP_RR_T2 = float(os.getenv("LONG_SWEEP_RR_T2", "3.2"))

# --- تنظیمات شورت سخت‌گیرانه کیفی ---
ENABLE_SHORT = os.getenv("DUAL_ENABLE_SHORT", "1") == "1"
ENABLE_LONG = os.getenv("DUAL_ENABLE_LONG", "1") == "1"
SHORT_QUALITY_GATE = os.getenv("SHORT_QUALITY_GATE", "1") == "1"
SHORT_BLOCK_SQUEEZE = os.getenv("SHORT_BLOCK_SQUEEZE", "1") == "1"
SHORT_MIN_ATR_PCT = float(os.getenv("SHORT_MIN_ATR_PCT", "2.0"))
SHORT_MIN_OI_CHG_4H = float(os.getenv("SHORT_MIN_OI_CHG_4H", "5.0"))
SHORT_MIN_VOL_RATIO_20 = float(os.getenv("SHORT_MIN_VOL_RATIO_20", "3.0"))
SHORT_REQUIRE_BOTH_OI_VOL = os.getenv("SHORT_REQUIRE_BOTH_OI_VOL", "0") == "1"
SHORT_STOP_PCT = float(os.getenv("SHORT_STOP_PCT", "5.0"))

# --- عمومی و لاگ ---
LOG_FILE = os.getenv("DUAL_LOG_FILE", os.getenv("LONG_LOG_FILE", "dual_scanner_log.csv"))
RETENTION_DAYS = int(os.getenv("LONG_RETENTION_DAYS", "90"))
MAX_PER_SCAN = int(os.getenv("LONG_MAX_PER_SCAN", "5"))
MAX_SHORT_PER_SCAN = int(os.getenv("SHORT_MAX_PER_SCAN", "5"))

WATCHLIST = [
    s.strip().upper()
    for s in os.getenv("SCALP_WATCHLIST", "").split(",")
    if s.strip() and s.strip().upper() != "ALL"
]

COLUMNS = [
    "time_utc", "candle_ts", "hour_tehran", "symbol", "side", "setup_type", "quality_tag",
    "signal_price", "entry_low", "entry_high", "price_at_send", "atr_pct",
    "turnover_24h", "support_ref", "stop_price", "sl_pct", "target_1", "target_2",
    "rr_t1", "rr_t2", "close_pos", "lower_wick_atr", "upper_wick_atr", "prev_body_atr",
    "trend_12h_pct", "btc_state", "oi_chg_4h", "vol_ratio_20", "funding_rate",
    "delivery", "status",
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("dual_scanner")
session = requests.Session()
diag_lock = threading.Lock()


def normalize_swap_symbol(sym: str) -> str:
    s = sym.strip().upper().replace(".P", "").replace("PERP", "")
    if s.endswith("-USDT-SWAP"):
        return s
    if s.endswith("USDT"):
        s = s[:-4]
    return f"{s}-USDT-SWAP"


def get(path: str, params: dict):
    for attempt in range(4):
        try:
            r = session.get(OKX + path, params=params, timeout=15)
            if r.status_code != 429:
                r.raise_for_status()
                body = r.json()
                if body.get("code") == "0":
                    return body.get("data", [])
        except Exception as exc:
            log.warning("GET %s failed: %s", path, exc)
        time.sleep(1.5 * (attempt + 1))
    return []


def stat_rows(path: str, symbol: str):
    for attempt in range(2):
        try:
            r = session.get(OKX + path, params={"instId": symbol, "period": "1H"}, timeout=10)
            body = r.json()
            if body.get("code") == "0":
                return sorted(body.get("data", []), key=lambda x: int(x[0]), reverse=True)
        except Exception as exc:
            log.warning("STATS %s %s: %s", path, symbol, exc)
        time.sleep(1.5)
    return []


def candles(symbol: str, bar: str = "1H", limit: int = 300):
    rows = [
        r for r in get("/api/v5/market/candles", {"instId": symbol, "bar": bar, "limit": str(limit)})
        if len(r) >= 9 and r[8] == "1"
    ]
    if not rows:
        return None
    df = pd.DataFrame(
        [[int(r[0]), *map(float, r[1:6])] for r in rows],
        columns=["ts", "open", "high", "low", "close", "vol"],
    )
    return df.sort_values("ts").drop_duplicates("ts").reset_index(drop=True)


def btc_state_info() -> str:
    h1 = candles("BTC-USDT-SWAP", "1H", 100)
    h4 = candles("BTC-USDT-SWAP", "4H", 100)
    daily = candles("BTC-USDT-SWAP", "1Dutc", 100)
    if h1 is None or len(h1) < 25:
        return "?"
    chg4 = (h1["close"].iloc[-1] / h1["close"].iloc[-5] - 1) * 100
    if chg4 >= 1.5:
        return "Short Squeeze"
    strong = all(
        d is not None and len(d) >= 50 and d["close"].iloc[-1] > d["close"].ewm(span=50, adjust=False).mean().iloc[-1]
        for d in (h4, daily)
    )
    return "Strong" if strong else "Weak"


def snapshot_funding(symbol: str):
    data = get("/api/v5/public/funding-rate", {"instId": symbol})
    try:
        return float(data[0]["fundingRate"])
    except Exception:
        return None


def flow_metrics(symbol: str, df: pd.DataFrame):
    close_time = int(df["ts"].iloc[-1]) + H1
    oi_chg_4h = None
    try:
        oi = {
            int(x[0]): float(x[2])
            for x in stat_rows("/api/v5/rubik/stat/contracts/open-interest-history", symbol)
            if int(x[0]) <= close_time
        }
        if oi:
            now = max(oi)
            if oi.get(now - 4 * H1):
                oi_chg_4h = round((oi[now] / oi[now - 4 * H1] - 1) * 100, 3)
    except Exception as exc:
        log.warning("OI %s: %s", symbol, exc)

    base_vol = df["vol"].iloc[-21:-1].mean()
    vol_ratio_20 = round(float(df["vol"].iloc[-1] / base_vol), 2) if base_vol > 0 else None
    return oi_chg_4h, vol_ratio_20


def universe():
    out = []
    for t in get("/api/v5/market/tickers", {"instType": "SWAP"}):
        sym = t.get("instId", "")
        if not sym.endswith("-USDT-SWAP"):
            continue
        price = float(t.get("last") or 0)
        vol_ccy = float(t.get("volCcy24h") or 0)
        turnover = price * vol_ccy
        if price > 0:
            out.append((sym, price, turnover))

    if WATCHLIST:
        wanted = {normalize_swap_symbol(s) for s in WATCHLIST}
        by_sym = {sym: (sym, price, turnover) for sym, price, turnover in out}
        return [by_sym[s] for s in wanted if s in by_sym]

    filtered = [x for x in out if x[2] >= MIN_TURNOVER]
    return sorted(filtered, key=lambda x: x[2], reverse=True)


# ================= مدل ۱: منطق لانگ بدون تغییر =================
def build_targets(entry_ref: float, stop_price: float, res_24: float, rr1: float, rr2: float):
    risk_abs = max(entry_ref - stop_price, entry_ref * 0.005)
    t1_rr = entry_ref + rr1 * risk_abs
    if t1_rr * 0.85 <= res_24 <= entry_ref + (rr2 * 0.85) * risk_abs:
        t1 = res_24
    else:
        t1 = t1_rr
    t2 = entry_ref + rr2 * risk_abs
    return t1, t2, (t1 - entry_ref) / risk_abs, (t2 - entry_ref) / risk_abs


def detect_long_pullback(df: pd.DataFrame, diag: dict | None = None):
    def bump(key: str):
        if diag is not None:
            with diag_lock:
                diag[key] = diag.get(key, 0) + 1

    min_len = max(85, SUPPORT_LOOKBACK + 10)
    if df is None or len(df) < min_len:
        bump("short_df")
        return None

    o = df["open"].to_numpy(dtype=float)
    h = df["high"].to_numpy(dtype=float)
    l = df["low"].to_numpy(dtype=float)
    c = df["close"].to_numpy(dtype=float)

    prev_c = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - prev_c), np.abs(l - prev_c)))
    atr = pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().to_numpy()
    ema50 = pd.Series(c).ewm(span=50, adjust=False).mean().to_numpy()

    i = len(df) - 1
    if atr[i] <= 0 or c[i] <= 0:
        bump("bad_atr")
        return None

    atr_pct = atr[i] / c[i] * 100
    if atr_pct > MAX_ATR_PCT:
        bump("atr")
        return None

    trend_12h_pct = (c[i] / c[i - 12] - 1) * 100
    ema_ok = (c[i] > ema50[i]) if REQUIRE_EMA50 else True
    trend_12h_ok = (trend_12h_pct >= MIN_TREND_PCT) if REQUIRE_TREND_12H else True
    if not (ema_ok and trend_12h_ok):
        bump("trend")
        return None

    rng = h[i] - l[i]
    close_pos = (c[i] - l[i]) / rng if rng > 0 else 0.0
    lower_wick_atr = (min(o[i], c[i]) - l[i]) / atr[i]
    prev_red_ok = (c[i - 1] < o[i - 1]) if REQUIRE_RED_PREV else True
    bounce_candle = prev_red_ok and (c[i] > o[i]) and (close_pos >= 0.55 or lower_wick_atr >= 0.65)
    if not bounce_candle:
        bump("candle")
        return None

    lb_start = max(1, i - SUPPORT_LOOKBACK)
    support_ref = float(np.min(l[lb_start:i - 4]))
    dist_sup_pct = (l[i] / support_ref - 1) * 100
    near_support = (-ZONE_TOL_PCT <= dist_sup_pct <= ZONE_TOL_PCT) and (c[i] >= support_ref * 0.995)
    if not near_support:
        bump("support")
        return None

    signal_price = float(c[i])
    entry_low = max(support_ref * 0.998, min(signal_price, (o[i] + c[i]) * 0.5))
    entry_high = signal_price
    entry_ref = (entry_low + entry_high) * 0.5

    struct_stop = min(l[i], support_ref) - SL_ATR_BUF * atr[i]
    sl_pct = (1.0 - struct_stop / entry_ref) * 100.0
    stop_price = entry_ref * (1.0 - np.clip(sl_pct, MIN_SL_PCT, MAX_SL_PCT) / 100.0)
    sl_pct = (1.0 - stop_price / entry_ref) * 100.0

    res_24 = float(np.max(h[i - 24:i]))
    t1, t2, rr_t1, rr_t2 = build_targets(entry_ref, stop_price, res_24, RR_T1, RR_T2)
    if rr_t1 < MIN_RR_T1:
        bump("low_rr")
        return None

    okb_like = (close_pos >= 0.62) and (lower_wick_atr >= 0.70) and (dist_sup_pct <= 1.2)
    bump("hit")

    return {
        "side": "LONG",
        "setup_type": "LONG_PULLBACK",
        "okb_like": okb_like,
        "signal_price": round(signal_price, 8),
        "entry_low": round(entry_low, 8),
        "entry_high": round(entry_high, 8),
        "atr_pct": round(atr_pct, 3),
        "support_ref": round(support_ref, 8),
        "stop_price": round(stop_price, 8),
        "sl_pct": round(sl_pct, 2),
        "target_1": round(t1, 8),
        "target_2": round(t2, 8),
        "rr_t1": round(rr_t1, 2),
        "rr_t2": round(rr_t2, 2),
        "close_pos": round(close_pos, 3),
        "lower_wick_atr": round(lower_wick_atr, 3),
        "trend_12h_pct": round(trend_12h_pct, 2),
    }


def detect_sweep_reversal(df: pd.DataFrame, diag: dict | None = None):
    def bump(key: str):
        if diag is not None:
            with diag_lock:
                diag[key] = diag.get(key, 0) + 1

    min_len = max(85, SWEEP_LOOKBACK + 10)
    if df is None or len(df) < min_len:
        return None

    o = df["open"].to_numpy(dtype=float)
    h = df["high"].to_numpy(dtype=float)
    l = df["low"].to_numpy(dtype=float)
    c = df["close"].to_numpy(dtype=float)

    prev_c = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - prev_c), np.abs(l - prev_c)))
    atr = pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().to_numpy()

    i = len(df) - 1
    if atr[i] <= 0 or c[i] <= 0:
        return None

    atr_pct = atr[i] / c[i] * 100
    if atr_pct > MAX_ATR_PCT * 1.4:
        return None

    drop_8h_pct = (c[i - 1] / np.max(h[max(0, i - 8):i]) - 1) * 100
    trend_12h_pct = (c[i] / c[i - 12] - 1) * 100
    if drop_8h_pct > -SWEEP_DROP_MIN_PCT:
        bump("sweep_no_drop")
        return None

    prev_low = float(np.min(l[max(1, i - SWEEP_LOOKBACK):i - 1]))
    swept = l[i] < prev_low * 0.998
    reclaimed = c[i] > prev_low

    rng = h[i] - l[i]
    close_pos = (c[i] - l[i]) / rng if rng > 0 else 0.0
    lower_wick_atr = (min(o[i], c[i]) - l[i]) / atr[i]
    bull_reclaim = (c[i] > o[i]) and (close_pos >= SWEEP_MIN_CLOSE_POS) and (lower_wick_atr >= SWEEP_MIN_WICK_ATR)

    if not (swept and reclaimed and bull_reclaim):
        bump("sweep_fail")
        return None

    signal_price = float(c[i])
    entry_low = max(prev_low * 0.999, min(signal_price, (l[i] + c[i]) * 0.5))
    entry_high = signal_price
    entry_ref = (entry_low + entry_high) * 0.5

    struct_stop = l[i] - 0.35 * atr[i]
    sl_pct = (1.0 - struct_stop / entry_ref) * 100.0
    stop_price = entry_ref * (1.0 - np.clip(sl_pct, MIN_SL_PCT * 0.85, MAX_SL_PCT * 1.15) / 100.0)
    sl_pct = (1.0 - stop_price / entry_ref) * 100.0

    res_24 = float(np.max(h[i - 24:i]))
    t1, t2, rr_t1, rr_t2 = build_targets(entry_ref, stop_price, res_24, SWEEP_RR_T1, SWEEP_RR_T2)
    if rr_t1 < max(MIN_RR_T1, 1.5):
        bump("low_rr")
        return None

    okb_like = (close_pos >= 0.70) and (lower_wick_atr >= 1.2)
    bump("sweep_hit")

    return {
        "side": "LONG",
        "setup_type": "LONG_SWEEP_REVERSAL",
        "okb_like": okb_like,
        "signal_price": round(signal_price, 8),
        "entry_low": round(entry_low, 8),
        "entry_high": round(entry_high, 8),
        "atr_pct": round(atr_pct, 3),
        "support_ref": round(prev_low, 8),
        "stop_price": round(stop_price, 8),
        "sl_pct": round(sl_pct, 2),
        "target_1": round(t1, 8),
        "target_2": round(t2, 8),
        "rr_t1": round(rr_t1, 2),
        "rr_t2": round(rr_t2, 2),
        "close_pos": round(close_pos, 3),
        "lower_wick_atr": round(lower_wick_atr, 3),
        "trend_12h_pct": round(trend_12h_pct, 2),
    }


def detect_long_signal(df: pd.DataFrame, diag: dict | None = None):
    candidates = []
    if SCAN_MODE in ("pullback", "both"):
        s = detect_long_pullback(df, diag)
        if s:
            candidates.append(s)
    if SCAN_MODE in ("sweep", "both"):
        s = detect_sweep_reversal(df, diag)
        if s:
            candidates.append(s)
    if not candidates:
        return None
    return max(candidates, key=lambda x: (x["okb_like"], x["rr_t1"]))


# ================= مدل ۲: سیگنال شورت سخت‌گیرانه کیفی =================
def red_arrow(df: pd.DataFrame, h_smooth: float = 8.0, mult: float = 3.0) -> bool:
    src = df["close"].to_numpy(dtype=float)[-500:][::-1]
    n = len(src)
    if n < 252:
        return False
    idx = np.arange(n, dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * h_smooth * h_smooth))
    y = (k @ src) / k.sum(axis=1)
    sae = float(np.abs(src - y).sum()) / (n - 1) * mult
    return bool(src[0] > y[0] + sae and src[1] < y[0] + sae)


def detect_strict_short_candidate(df: pd.DataFrame, diag: dict | None = None):
    def bump(key: str):
        if diag is not None:
            with diag_lock:
                diag[key] = diag.get(key, 0) + 1

    if df is None or len(df) < 252:
        return None
    o = df["open"].to_numpy(dtype=float)
    h = df["high"].to_numpy(dtype=float)
    l = df["low"].to_numpy(dtype=float)
    c = df["close"].to_numpy(dtype=float)

    prev_c = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - prev_c), np.abs(l - prev_c)))
    atr = pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().to_numpy()
    i = len(df) - 1
    rng = h[i] - l[i]
    if not (atr[i] > 0 and rng > 0 and c[i] > 0):
        return None

    body_atr = abs(c[i] - o[i]) / atr[i]
    close_pos = (c[i] - l[i]) / rng
    prev_body_atr = abs(c[i - 1] - o[i - 1]) / atr[i]
    if not (body_atr >= 1.0 and close_pos >= 0.8 and prev_body_atr <= 0.9):
        return None
    if not red_arrow(df):
        return None

    atr_pct = atr[i] / c[i] * 100
    upper_wick_atr = (h[i] - max(o[i], c[i])) / atr[i]
    trend_12h_pct = (c[i] / c[i - 13] - 1) * 100 if i >= 13 else 0.0
    signal_price = float(c[i])
    stop_price = signal_price * (1.0 + SHORT_STOP_PCT / 100.0)
    bump("short_raw_hit")

    return {
        "side": "SHORT",
        "setup_type": "SHORT_SCALP_DIR_STRICT",
        "okb_like": False,
        "signal_price": round(signal_price, 8),
        "entry_low": round(signal_price, 8),
        "entry_high": round(signal_price, 8),
        "atr_pct": round(atr_pct, 3),
        "support_ref": "",
        "stop_price": round(stop_price, 8),
        "sl_pct": round(SHORT_STOP_PCT, 2),
        "target_1": "",
        "target_2": "",
        "rr_t1": "",
        "rr_t2": "",
        "close_pos": round(close_pos, 3),
        "lower_wick_atr": "",
        "upper_wick_atr": round(upper_wick_atr, 3),
        "prev_body_atr": round(prev_body_atr, 3),
        "trend_12h_pct": round(trend_12h_pct, 2),
    }


def passes_short_quality_gate(btc_state: str, atr_pct: float, oi_chg_4h, vol_ratio_20):
    if not SHORT_QUALITY_GATE:
        return True, "gate_off"
    if SHORT_BLOCK_SQUEEZE and btc_state == "Short Squeeze":
        return False, "btc_short_squeeze"
    if atr_pct < SHORT_MIN_ATR_PCT:
        return False, f"atr<{SHORT_MIN_ATR_PCT}"
    oi_ok = oi_chg_4h is not None and oi_chg_4h >= SHORT_MIN_OI_CHG_4H
    vol_ok = vol_ratio_20 is not None and vol_ratio_20 >= SHORT_MIN_VOL_RATIO_20
    if SHORT_REQUIRE_BOTH_OI_VOL:
        if not (oi_ok and vol_ok):
            return False, "oi_and_vol"
    else:
        if not (oi_ok or vol_ok):
            return False, "oi_or_vol"
    return True, "ok"


# ================= لاگ و تلگرام =================
def load_log() -> pd.DataFrame:
    if not os.path.exists(LOG_FILE):
        return pd.DataFrame(columns=COLUMNS).astype(object)
    df = pd.read_csv(LOG_FILE)
    missing = [c for c in COLUMNS if c not in df.columns]
    if missing:
        pad = pd.DataFrame(np.nan, index=df.index, columns=missing)
        df = pd.concat([df, pad], axis=1)
    return df[COLUMNS + [c for c in df.columns if c not in COLUMNS]].copy().astype(object)


def save_log(df: pd.DataFrame):
    if not df.empty:
        cutoff = (time.time() - RETENTION_DAYS * 86400) * 1000
        df = df[pd.to_numeric(df["candle_ts"], errors="coerce") >= cutoff]
    os.makedirs(os.path.dirname(LOG_FILE) or ".", exist_ok=True)
    df.to_csv(LOG_FILE + ".tmp", index=False)
    os.replace(LOG_FILE + ".tmp", LOG_FILE)


def send_to(chat_id: str, text: str) -> bool:
    for attempt in range(3):
        try:
            r = session.post(
                f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
                timeout=15,
            )
            if r.ok and r.json().get("ok"):
                return True
            if r.status_code == 429:
                time.sleep(float(r.json().get("parameters", {}).get("retry_after", 5)))
        except Exception as exc:
            log.warning("TELEGRAM FAILED: %s", type(exc).__name__)
        time.sleep(2 * (attempt + 1))
    return False


def send_alert(text: str) -> str:
    chats = [(name, cid) for name, cid in (("bot", CHAT_ID), ("channel", CHANNEL_ID)) if cid]
    if not TOKEN or not chats:
        return "skipped_no_telegram"
    results = [send_to(cid, text) for _, cid in chats]
    return "sent" if all(results) else "partial" if any(results) else "failed"


def fmt(price: float) -> str:
    return np.format_float_positional(float(f"{price:.6g}"), trim="-")


def format_message(x: dict, tehran) -> str:
    name = escape(x["symbol"].replace("-USDT-SWAP", ""))
    clock = time.strftime("%H:%M", tehran)
    if x["side"] == "LONG":
        badge = "⚡ SWEEP REVERSAL" if x["setup_type"] == "LONG_SWEEP_REVERSAL" else "🟢 LONG PULLBACK"
        tag_txt = f" [{x['quality_tag']}]" if x["quality_tag"] != "STD" else ""
        return (
            f"🟢 <b>لانگ</b> · {badge}  |  <b>#{name}</b>{tag_txt}\n"
            f"━━━━━━━━━━━━━━\n"
            f"📥 محدوده ورود: <code>{fmt(x['entry_low'])}</code> – <code>{fmt(x['entry_high'])}</code> (بسته: <code>{fmt(x['signal_price'])}</code>)\n"
            f"🛡️ حمایت/کف جارو: <code>{fmt(x['support_ref'])}</code>\n"
            f"🛑 حد ضرر: <code>{fmt(x['stop_price'])}</code> ({x['sl_pct']:.1f}%)\n"
            f"🎯 هدف ۱: <code>{fmt(x['target_1'])}</code> ({x['rr_t1']:.1f}R)  |  هدف ۲: <code>{fmt(x['target_2'])}</code> ({x['rr_t2']:.1f}R)\n"
            f"📊 ATR: {x['atr_pct']:.2f}%  |  روند ۱۲ساعته: {x['trend_12h_pct']:+.1f}%\n"
            f"حجم ۲۴ ساعت: {x['turnover_24h'] / 1e6:.1f}M دلار\n"
            f"🕐 {clock} تهران"
        )
    oi_txt = f"{x['oi_chg_4h']:+.1f}%" if x["oi_chg_4h"] != "" else "?"
    vol_txt = f"{x['vol_ratio_20']:.1f}x" if x["vol_ratio_20"] != "" else "?"
    return (
        f"🔻 <b>شورت</b> · STRICT QUALITY  |  <b>#{name}</b>\n"
        f"━━━━━━━━━━━━━━\n"
        f"💰 قیمت سیگنال: <code>{fmt(x['signal_price'])}</code>\n"
        f"🛑 حد ضرر پیشنهادی: <code>{fmt(x['stop_price'])}</code> (+{x['sl_pct']:.1f}%)\n"
        f"📈 BTC: {x['btc_state']}  |  OI 4h: {oi_txt}  |  Vol: {vol_txt}\n"
        f"📊 ATR: {x['atr_pct']:.2f}%  |  روند ۱۲ساعته: {x['trend_12h_pct']:+.1f}%\n"
        f"حجم ۲۴ ساعت: {x['turnover_24h'] / 1e6:.1f}M دلار\n"
        f"🕐 {clock} تهران"
    )


def main():
    now_ms = int(time.time() * 1000)
    if now_ms % H1 < 40_000:
        time.sleep((40_000 - now_ms % H1) / 1000)
        now_ms = int(time.time() * 1000)
    candle_ts = now_ms // H1 * H1 - H1

    df = load_log()
    if not df.empty and (pd.to_numeric(df["candle_ts"], errors="coerce") == candle_ts).any() and not WATCHLIST:
        log.info("DUAL_SCANNER | this candle was already reported")
        return

    btc_state = btc_state_info() if ENABLE_SHORT else "?"
    coins = universe()
    log.info("DUAL_SCANNER | long=%s | short=%s | btc=%s | checked=%s", ENABLE_LONG, ENABLE_SHORT, btc_state, len(coins))
    if not coins:
        return

    long_hits, short_hits = [], []
    diag = {
        "ts_mismatch": 0, "short_df": 0, "atr": 0, "trend": 0, "candle": 0,
        "support": 0, "low_rr": 0, "hit": 0, "sweep_no_drop": 0, "sweep_fail": 0, "sweep_hit": 0,
        "short_raw_hit": 0, "short_gate_skip": 0, "short_pass": 0,
    }
    min_req_len = max(85, SUPPORT_LOOKBACK + 10, SWEEP_LOOKBACK + 10)

    def check(item):
        sym, price, turnover = item
        limit = 300 if ENABLE_SHORT else 200
        d = candles(sym, "1H", limit)
        if d is None or len(d) < min_req_len:
            with diag_lock:
                diag["short_df"] += 1
            return []
        if int(d["ts"].iloc[-1]) != candle_ts:
            with diag_lock:
                diag["ts_mismatch"] += 1
            return []

        out = []
        if ENABLE_LONG:
            lsig = detect_long_signal(d, diag)
            if lsig:
                liq_tag = "OKB_GRADE" if (turnover >= 5_000_000 and lsig["okb_like"]) else ("LOW_LIQ" if turnover < 1_000_000 else "STD")
                out.append({
                    "symbol": sym,
                    "quality_tag": liq_tag,
                    "price_at_send": price,
                    "turnover_24h": round(turnover),
                    "btc_state": btc_state,
                    "oi_chg_4h": "",
                    "vol_ratio_20": "",
                    "funding_rate": "",
                    **lsig,
                })

        if ENABLE_SHORT:
            ssig = detect_strict_short_candidate(d, diag)
            if ssig:
                oi_chg_4h, vol_ratio_20 = flow_metrics(sym, d)
                ok, reason = passes_short_quality_gate(btc_state, ssig["atr_pct"], oi_chg_4h, vol_ratio_20)
                if not ok:
                    with diag_lock:
                        diag["short_gate_skip"] += 1
                    log.info("SHORT_SKIP %s | %s", sym, reason)
                else:
                    with diag_lock:
                        diag["short_pass"] += 1
                    funding = snapshot_funding(sym)
                    out.append({
                        "symbol": sym,
                        "quality_tag": "STRICT_SHORT",
                        "price_at_send": price,
                        "turnover_24h": round(turnover),
                        "btc_state": btc_state,
                        "oi_chg_4h": oi_chg_4h if oi_chg_4h is not None else "",
                        "vol_ratio_20": vol_ratio_20 if vol_ratio_20 is not None else "",
                        "funding_rate": funding if funding is not None else "",
                        **ssig,
                    })
        return out

    with ThreadPoolExecutor(max_workers=5) as pool:
        for res in pool.map(check, coins):
            for item in res:
                if item["side"] == "LONG":
                    long_hits.append(item)
                else:
                    short_hits.append(item)

    long_hits.sort(key=lambda x: (x["quality_tag"] == "OKB_GRADE", x["rr_t1"], x["turnover_24h"]), reverse=True)
    short_hits.sort(key=lambda x: (float(x["oi_chg_4h"] or -1e9), float(x["vol_ratio_20"] or 0), x["turnover_24h"]), reverse=True)

    if MAX_PER_SCAN > 0:
        long_hits = long_hits[:MAX_PER_SCAN]
    if MAX_SHORT_PER_SCAN > 0:
        short_hits = short_hits[:MAX_SHORT_PER_SCAN]

    final_hits = long_hits + short_hits
    if not final_hits:
        log.info("DUAL_SCANNER | no signals | diag=%s", diag)
        return

    signal_time = (candle_ts + H1) / 1000
    utc_str = time.strftime("%Y-%m-%d %H:%M", time.gmtime(signal_time))
    tehran = time.gmtime(signal_time + 3.5 * 3600)
    rows = []

    for x in final_hits:
        msg = format_message(x, tehran)
        delivery = send_alert(msg)
        rows.append({
            **x,
            "time_utc": utc_str,
            "candle_ts": candle_ts,
            "hour_tehran": tehran.tm_hour,
            "delivery": delivery,
            "status": "pending",
        })
        time.sleep(1.0)

    new_df = pd.DataFrame(rows).reindex(columns=COLUMNS).astype(object)
    save_log(new_df if df.empty else pd.concat([df, new_df], ignore_index=True))


if __name__ == "__main__":
    main()
