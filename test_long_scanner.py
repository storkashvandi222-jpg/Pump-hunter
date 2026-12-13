"""
TEST DUAL SCANNER V2 — اسکنر مستقل دوگانه (LONG + SHORT)
ستاپ LONG: هم‌سویی روزانه + ۴ ساعته + کندل پوشای صعودی
ستاپ SHORT: هم‌سویی روزانه + ۴ ساعته + کندل پوشای نزولی
همراه با ثبت کامل اطلاعات (Telemetry) برای تحلیل و بک‌تست
"""
import os, time, logging
from html import escape as html_escape
import requests
import numpy as np
import pandas as pd
from collections import Counter

# =========================================================
# CONFIG
# =========================================================
OKX_BASE = "https://www.okx.com"
BTC_INST_ID = "BTC-USDT-SWAP"
VERSION = "TEST_DUAL_SCANNER_V2"

SCAN_TOP = int(os.getenv("SCAN_TOP", "400"))
OHLC_LIMIT = 300
MIN_CANDLES_1H = 220
MIN_CANDLES_4H = 220
MIN_AGE_DAYS = 60
MIN_VOLUME_24H_USDT = float(os.getenv("MIN_VOLUME_24H_USDT", "3000000"))

# تنظیمات مشترک LONG و SHORT
MIN_BODY_ATR    = float(os.getenv("MIN_BODY_ATR", "0.5"))
MIN_RVOL        = float(os.getenv("MIN_RVOL", "1.5"))
STOP_ATR        = float(os.getenv("STOP_ATR", "0.2"))
MAX_SL_PCT      = 0.08

# تنظیمات اختصاصی LONG
TL_RSI_MIN         = float(os.getenv("TL_RSI_MIN", "45"))
TL_MAX_DIST_EMA200 = float(os.getenv("TL_MAX_DIST_EMA200", "3.0"))

# تنظیمات اختصاصی SHORT
TS_RSI_MAX         = float(os.getenv("TS_RSI_MAX", "55"))
TS_MAX_DIST_EMA200 = float(os.getenv("TS_MAX_DIST_EMA200", "3.0"))

TP1_R = 1.5
TP2_R = 3.0

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID   = os.getenv("TELEGRAM_CHAT_ID", "").strip()

LOG_FILE = os.getenv("TEST_DUAL_LOG", "test_dual_signals.csv")
LOG_COLUMNS = [
    "logged_at", "symbol", "direction", "candle_ts", "candle_time_utc", "price",
    "stop", "tp1", "tp2", "rvol", "rsi", "atr", "body_atr",
    "btc_regime", "btc_score", "bull_1d", "bull_4h", "session_utc", "hour_utc",
    "dist_ema200_pct", "structure_type",
    "out_1h", "out_4h", "out_24h", "r_1h", "r_4h", "r_24h", "mfe", "mae", "status"
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("TEST_DUAL")
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "TestDualScanner/2.0", "Accept": "application/json"})
TF_MS = {"1H": 3_600_000, "4H": 14_400_000, "1D": 86_400_000}
OKX_BAR = {"1H": "1H", "4H": "4H", "1D": "1Dutc"}
SCAN_REF_MS = None

# =========================================================
# HELPERS
# =========================================================
def get_json(url, params=None, retries=3):
    for attempt in range(retries):
        try:
            r = SESSION.get(url, params=params, timeout=15)
            if r.status_code == 429:
                time.sleep(1.5 * (attempt + 1)); continue
            r.raise_for_status()
            d = r.json()
            if not isinstance(d, dict) or str(d.get("code", "0")) != "0":
                return None
            return d
        except Exception as exc:
            if attempt == retries - 1: logger.warning("REQUEST ERROR | %s | %s", url, exc)
            else: time.sleep(0.5 * (attempt + 1))
    return None

def rows(d): return d.get("data", []) if d else []

def sf(v, default=0.0):
    try:
        x = float(v); return x if np.isfinite(x) else default
    except Exception: return default

def utc_now_ms(): return int(time.time() * 1000)

# =========================================================
# DATA
# =========================================================
def fetch_candles(inst_id, tf, limit=OHLC_LIMIT, enforce=True):
    d = get_json(f"{OKX_BASE}/api/v5/market/candles",
                 {"instId": inst_id, "bar": OKX_BAR[tf], "limit": str(limit)})
    raw = rows(d)
    if not raw: return None
    now = SCAN_REF_MS or utc_now_ms()
    dur = TF_MS[tf]
    parsed = []
    for row in raw:
        if len(row) < 9: continue
        ts = sf(row[0])
        if ts <= 0 or str(row[8]) != "1": continue
        if ts + dur > now: continue
        parsed.append({"timestamp": int(ts), "open": sf(row[1]), "high": sf(row[2]),
                       "low": sf(row[3]), "close": sf(row[4]), "volume": sf(row[5])})
    if not parsed: return None
    df = pd.DataFrame(parsed).sort_values("timestamp").drop_duplicates("timestamp").reset_index(drop=True)
    mins = {"1H": MIN_CANDLES_1H, "4H": MIN_CANDLES_4H, "1D": MIN_AGE_DAYS}
    if enforce and len(df) < mins.get(tf, 50): return None
    if len(df) < 30: return None
    return df

def get_swaps():
    d = get_json(f"{OKX_BASE}/api/v5/public/instruments", {"instType": "SWAP"})
    out = []
    for item in rows(d):
        iid = item.get("instId", "")
        cat = str(item.get("instCategory", "") or "")
        if cat in ("3","4","5","6"): continue
        if iid.endswith("-USDT-SWAP") and item.get("settleCcy") == "USDT" and item.get("state") == "live":
            out.append(iid)
    return out

def get_tickers():
    d = get_json(f"{OKX_BASE}/api/v5/market/tickers", {"instType": "SWAP"})
    res = {}
    for item in rows(d):
        iid = item.get("instId", "")
        if not iid.endswith("-USDT-SWAP"): continue
        price = sf(item.get("last"))
        vol_base = sf(item.get("volCcy24h"))
        if price <= 0: continue
        res[iid] = {"price": price, "volume_24h": vol_base * price}
    return res

def select_symbols(swaps, tickers):
    cands = [(s, tickers[s]["volume_24h"]) for s in swaps
             if s in tickers and tickers[s]["volume_24h"] >= MIN_VOLUME_24H_USDT]
    cands.sort(key=lambda x: x[1], reverse=True)
    if SCAN_TOP > 0: cands = cands[:SCAN_TOP]
    return [c[0] for c in cands]

# =========================================================
# INDICATORS
# =========================================================
def ema(s, n): return s.ewm(span=n, adjust=False).mean()

def rma(s, n):
    src = pd.Series(s, index=s.index, dtype=float)
    out = pd.Series(np.nan, index=src.index, dtype=float)
    seed = src.rolling(n, min_periods=n).mean()
    valid = np.flatnonzero(seed.notna().to_numpy())
    if len(valid) == 0: return out
    first = int(valid[0]); out.iloc[first] = seed.iloc[first]
    for i in range(first+1, len(src)):
        prev = out.iloc[i-1]; cur = src.iloc[i]
        if not np.isfinite(prev): continue
        out.iloc[i] = prev if not np.isfinite(cur) else prev + (cur - prev)/n
    return out

def rsi(s, n=14):
    delta = s.diff()
    gain = delta.clip(lower=0); loss = -delta.clip(upper=0)
    ag, al = rma(gain, n), rma(loss, n)
    out = pd.Series(50.0, index=s.index)
    rs = ag / al.replace(0, np.nan)
    mask = (ag>0)&(al>0)
    out.loc[mask] = 100 - 100/(1+rs.loc[mask])
    out.loc[(ag>0)&(al==0)] = 100
    out.loc[(ag==0)&(al>0)] = 0
    return out.fillna(50)

def atr(df, n=14):
    pc = df["close"].shift(1)
    tr = pd.concat([df["high"]-df["low"], (df["high"]-pc).abs(), (df["low"]-pc).abs()], axis=1).max(axis=1)
    return rma(tr, n)

def add_indicators(df):
    df = df.copy()
    df["ema50"]  = ema(df["close"], 50)
    df["ema200"] = ema(df["close"], 200)
    df["rsi"]    = rsi(df["close"], 14)
    df["atr"]    = atr(df, 14)
    df["vol_ma20"] = df["volume"].rolling(20, min_periods=20).mean()
    df["rvol"]   = (df["volume"] / df["vol_ma20"].replace(0, np.nan)).fillna(0)
    return df.replace([np.inf, -np.inf], np.nan)

# =========================================================
# BTC REGIME
# =========================================================
def btc_regime():
    d1h = fetch_candles(BTC_INST_ID, "1H", 230, False)
    d4h = fetch_candles(BTC_INST_ID, "4H", 230, False)
    d1d = fetch_candles(BTC_INST_ID, "1D", 70, False)
    if any(x is None for x in (d1h, d4h, d1d)): return {"score":0, "regime":"UNAVAILABLE"}
    d1h, d4h, d1d = add_indicators(d1h), add_indicators(d4h), add_indicators(d1d)
    b1 = d1h["close"].iloc[-1] > d1h["ema50"].iloc[-1]
    b4 = d4h["close"].iloc[-1] > d4h["ema50"].iloc[-1]
    bd = d1d["close"].iloc[-1] > d1d["ema50"].iloc[-1]
    score = int(b1)+int(b4)+int(bd)
    regime = {3:"BULLISH",2:"MIXED-BULLISH",1:"WEAK",0:"BEARISH"}[score]
    return {"score":score, "regime":regime}

# =========================================================
# DETECTORS (LONG & SHORT)
# =========================================================
def detect_test_long(df_1h, df_4h, df_1d, btc):
    last = df_1h.iloc[-1]; prev = df_1h.iloc[-2]
    price = sf(last["close"])
    if price <= 0: return None
    atr_l = sf(last["atr"])
    if atr_l <= 0: return None

    o_now, c_now = sf(last["open"]), price
    o_prev, c_prev = sf(prev["open"]), sf(prev["close"])
    body_now = c_now - o_now
    body_prev = c_prev - o_prev
    if not (body_now > 0 and body_prev < 0): return None
    if c_now <= o_prev or o_now >= c_prev: return None # کندل پوشا
    if body_now < MIN_BODY_ATR * atr_l: return None

    rvol = sf(last["rvol"])
    if rvol < MIN_RVOL: return None

    if sf(last["rsi"]) < TL_RSI_MIN: return None

    atr_avg50 = float(np.nanmean(df_1h["atr"].to_numpy()[-50:]))
    if not (np.isfinite(atr_avg50) and atr_l > atr_avg50): return None

    ema200 = sf(last["ema200"], np.nan)
    dist_ema200_pct = ((price/ema200 - 1)*100) if ema200 > 0 else np.nan
    if np.isfinite(dist_ema200_pct) and dist_ema200_pct > TL_MAX_DIST_EMA200: return None

    bull_1d = sf(df_1d["close"].iloc[-1]) > sf(df_1d["ema50"].iloc[-1])
    bull_4h = sf(df_4h["close"].iloc[-1]) > sf(df_4h["ema50"].iloc[-1])
    if not (bull_1d and bull_4h): return None

    ts = int(last["timestamp"])
    hour_utc = int(((ts + TF_MS["1H"]) // TF_MS["1H"]) % 24)
    session = "ASIA" if hour_utc < 7 else "LONDON" if hour_utc < 13 else "NEW_YORK" if hour_utc < 21 else "LATE"

    stop = min(sf(last["low"]), sf(prev["low"])) - STOP_ATR * atr_l
    if not (price > stop > 0): return None
    if (price - stop) > price * MAX_SL_PCT: return None

    risk = price - stop
    return {
        "price": price, "candle_ts": ts, "atr": atr_l, "rsi": sf(last["rsi"]),
        "rvol": rvol, "body_atr": body_now/atr_l, "stop": stop,
        "tp1": price + risk*TP1_R, "tp2": price + risk*TP2_R,
        "btc_regime": btc["regime"], "bull_1d": bull_1d, "bull_4h": bull_4h,
        "session": session, "hour_utc": hour_utc, "dist_ema200_pct": dist_ema200_pct,
        "direction": "LONG", "structure_type": "BULL_ENGULF"
    }

def detect_test_short(df_1h, df_4h, df_1d, btc):
    last = df_1h.iloc[-1]; prev = df_1h.iloc[-2]
    price = sf(last["close"])
    if price <= 0: return None
    atr_l = sf(last["atr"])
    if atr_l <= 0: return None

    o_now, c_now = sf(last["open"]), price
    o_prev, c_prev = sf(prev["open"]), sf(prev["close"])
    body_now = o_now - c_now     # بدنه قرمز
    body_prev = c_prev - o_prev  # بدنه سبز قبلی
    if not (body_now > 0 and body_prev > 0): return None
    if c_now >= o_prev or o_now <= c_prev: return None # کندل پوشای نزولی
    if body_now < MIN_BODY_ATR * atr_l: return None

    rvol = sf(last["rvol"])
    if rvol < MIN_RVOL: return None

    if sf(last["rsi"]) > TS_RSI_MAX: return None

    atr_avg50 = float(np.nanmean(df_1h["atr"].to_numpy()[-50:]))
    if not (np.isfinite(atr_avg50) and atr_l > atr_avg50): return None

    ema200 = sf(last["ema200"], np.nan)
    dist_ema200_pct = ((price/ema200 - 1)*100) if ema200 > 0 else np.nan
    if np.isfinite(dist_ema200_pct) and dist_ema200_pct < -TS_MAX_DIST_EMA200: return None

    bear_1d = sf(df_1d["close"].iloc[-1]) < sf(df_1d["ema50"].iloc[-1])
    bear_4h = sf(df_4h["close"].iloc[-1]) < sf(df_4h["ema50"].iloc[-1])
    if not (bear_1d and bear_4h): return None

    ts = int(last["timestamp"])
    hour_utc = int(((ts + TF_MS["1H"]) // TF_MS["1H"]) % 24)
    session = "ASIA" if hour_utc < 7 else "LONDON" if hour_utc < 13 else "NEW_YORK" if hour_utc < 21 else "LATE"

    stop = max(sf(last["high"]), sf(prev["high"])) + STOP_ATR * atr_l
    if not (stop > price > 0): return None
    if (stop - price) > price * MAX_SL_PCT: return None

    risk = stop - price
    return {
        "price": price, "candle_ts": ts, "atr": atr_l, "rsi": sf(last["rsi"]),
        "rvol": rvol, "body_atr": body_now/atr_l, "stop": stop,
        "tp1": price - risk*TP1_R, "tp2": price - risk*TP2_R,
        "btc_regime": btc["regime"], "bull_1d": bear_1d, "bull_4h": bear_4h, # اسم bull رو نگه داشتم که تو لاگ هم‌شکل باشه
        "session": session, "hour_utc": hour_utc, "dist_ema200_pct": dist_ema200_pct,
        "direction": "SHORT", "structure_type": "BEAR_ENGULF"
    }

# =========================================================
# TELEGRAM
# =========================================================
def fmt(v):
    v = sf(v)
    if v <= 0: return "N/A"
    if v >= 1000: return f"{v:,.1f}"
    if v >= 1: return f"{v:.4f}".rstrip("0").rstrip(".")
    return f"{v:.4g}" if v >= 1e-4 else f"{v:.3e}"

def send_telegram(msg):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("TELEGRAM NOT CONFIGURED"); return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    for attempt in range(3):
        try:
            r = SESSION.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": msg,
                                       "parse_mode": "HTML", "disable_web_page_preview": True}, timeout=15)
            if r.status_code == 429:
                time.sleep(2); continue
            r.raise_for_status()
            if r.json().get("ok"): return True
        except Exception as exc:
            logger.warning("TELEGRAM %s FAILED: %s", attempt+1, exc)
        time.sleep(1.5*(attempt+1))
    return False

def build_message(symbol, s, direction):
    base = symbol.replace("-USDT-SWAP", "")
    link = f'<a href="https://www.okx.com/trade-swap/{html_escape(symbol.lower())}">{html_escape(base)}</a>'
    
    if direction == "LONG":
        risk = s["price"] - s["stop"]
        rr = lambda x: f"{(x - s['price'])/risk:.2f}".rstrip("0").rstrip(".")
        title = "🟢 <b>TEST LONG</b> | 1H | LONG"
        entry_emoji = "🟢"
        trend_emoji = "🟢"
    else:
        risk = s["stop"] - s["price"]
        rr = lambda x: f"{(s['price'] - x)/risk:.2f}".rstrip("0").rstrip(".")
        title = "🔴 <b>TEST SHORT</b> | 1H | SHORT"
        entry_emoji = "🔴"
        trend_emoji = "🔴"

    pct = lambda x: (x/s["price"] - 1)*100
    return "\n".join([
        title,
        f"🔵 {link}",
        "",
        f"{entry_emoji} Entry: <code>{fmt(s['price'])}</code>",
        f"🛑 SL: <code>{fmt(s['stop'])}</code> ({pct(s['stop']):.1f}%)",
        f"🎯 TP1: <code>{fmt(s['tp1'])}</code> ({pct(s['tp1']):.1f}%) | {rr(s['tp1'])}R",
        f"🎯 TP2: <code>{fmt(s['tp2'])}</code> ({pct(s['tp2']):.1f}%) | {rr(s['tp2'])}R",
        "",
        f"📊 Vol {s['rvol']:.1f}x | RSI {s['rsi']:.1f} | Body {s['body_atr']:.1f} ATR",
        f"📅 4H {trend_emoji} | 1D {trend_emoji} | Session {s['session']} ({s['hour_utc']:02d} UTC)",
        f"₿ BTC: {s['btc_regime']}",
    ])

# =========================================================
# LOG
# =========================================================
def load_log():
    if not os.path.exists(LOG_FILE): return pd.DataFrame(columns=LOG_COLUMNS)
    try:
        df = pd.read_csv(LOG_FILE)
        for c in LOG_COLUMNS:
            if c not in df.columns: df[c] = None
        return df[LOG_COLUMNS]
    except Exception:
        return pd.DataFrame(columns=LOG_COLUMNS)

def save_log(df):
    df = df.reindex(columns=LOG_COLUMNS)
    df.to_csv(LOG_FILE + ".tmp", index=False)
    os.replace(LOG_FILE + ".tmp", LOG_FILE)

def already_sent(symbol, candle_ts, direction):
    df = load_log()
    if df.empty: return False
    return ((df["symbol"] == symbol) &
            (df["direction"] == direction) &
            (pd.to_numeric(df["candle_ts"], errors="coerce") == candle_ts)).any()

def log_signal(symbol, s, direction):
    row = {
        "logged_at": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
        "symbol": symbol, "direction": direction, "candle_ts": s["candle_ts"],
        "candle_time_utc": pd.Timestamp(s["candle_ts"] + TF_MS["1H"], unit="ms", tz="UTC").strftime("%Y-%m-%d %H:%M"),
        "price": s["price"], "stop": s["stop"], "tp1": s["tp1"], "tp2": s["tp2"],
        "rvol": round(s["rvol"], 2), "rsi": round(s["rsi"], 1), "atr": s["atr"],
        "body_atr": round(s["body_atr"], 2), "btc_regime": s["btc_regime"], "btc_score": s.get("btc_score", 0),
        "bull_1d": int(s["bull_1d"]), "bull_4h": int(s["bull_4h"]),
        "session_utc": s["session"], "hour_utc": s["hour_utc"],
        "dist_ema200_pct": round(s["dist_ema200_pct"], 2) if np.isfinite(s["dist_ema200_pct"]) else "",
        "structure_type": s["structure_type"],
        "out_1h": "", "out_4h": "", "out_24h": "",
        "r_1h": "", "r_4h": "", "r_24h": "", "mfe": "", "mae": "",
        "status": "pending",
    }
    df = load_log()
    df = pd.concat([df, pd.DataFrame([row])], ignore_index=True)
    save_log(df)

# =========================================================
# OUTCOME TRACKING
# =========================================================
def update_outcomes():
    df = load_log()
    if df.empty: return
    df["candle_ts"] = pd.to_numeric(df["candle_ts"], errors="coerce")
    df = df.astype(object)
    now = utc_now_ms(); changed = False
    cache = {}

    for idx, row in df.iterrows():
        if str(row.get("status")) == "done": continue
        ts = row.get("candle_ts")
        if pd.isna(ts): continue
        ts = int(ts)
        if now < ts + TF_MS["1H"]: continue
        sym = row["symbol"]
        if sym not in cache:
            cache[sym] = fetch_candles(sym, "1H", 200, enforce=False)
            time.sleep(0.1)
        candles = cache[sym]
        if candles is None: continue

        after = candles[candles["timestamp"] > ts].reset_index(drop=True)
        if after.empty: continue
        entry = sf(row["price"]); stop = sf(row["stop"]); tp1 = sf(row["tp1"]); tp2 = sf(row["tp2"])
        direction = str(row.get("direction", "LONG")).upper()
        if entry <= 0 or stop <= 0: continue
        H = TF_MS["1H"]

        upto = lambda n: after[after["timestamp"] <= ts + n*H]
        complete = lambda n: now >= ts + (n+1)*H

        def ret(n):
            sub = upto(n)
            return round((sub["close"].iloc[-1]/entry - 1)*100, 2) if len(sub) else 0.0

        if complete(1):  df.at[idx, "r_1h"]  = ret(1)
        if complete(4):  df.at[idx, "r_4h"]  = ret(4)
        if complete(24): df.at[idx, "r_24h"] = ret(24)

        w = upto(24)
        if len(w):
            if direction == "LONG":
                df.at[idx, "mfe"] = round((w["high"].max()/entry - 1)*100, 2)
                df.at[idx, "mae"] = round((w["low"].min()/entry - 1)*100, 2)
            else:
                df.at[idx, "mfe"] = round((entry/w["low"].min() - 1)*100, 2)
                df.at[idx, "mae"] = round((entry/w["high"].max() - 1)*100, 2)

        for hrs, col in ((1,"out_1h"), (4,"out_4h"), (24,"out_24h")):
            if not complete(hrs): continue
            sub = upto(hrs)
            if sub.empty: continue
            hi, lo = sub["high"].to_numpy(), sub["low"].to_numpy()
            hit = None
            for k in range(len(hi)):
                if direction == "LONG":
                    if lo[k] <= stop: hit = "SL"; break
                    if hi[k] >= tp2:  hit = "TP2"; break
                    if hi[k] >= tp1:  hit = "TP1"; break
                else:
                    if hi[k] >= stop: hit = "SL"; break
                    if lo[k] <= tp2:  hit = "TP2"; break
                    if lo[k] <= tp1:  hit = "TP1"; break
            df.at[idx, col] = hit or "none"

        if complete(24):
            df.at[idx, "status"] = "done"
        changed = True

    if changed:
        save_log(df)
        logger.info("OUTCOMES UPDATED")

# =========================================================
# CANDLE SYNC
# =========================================================
def wait_for_candle_close(max_wait=150):
    hour = TF_MS["1H"]; now = utc_now_ms()
    to_boundary = hour - (now % hour)
    if to_boundary <= 180_000:
        expected_close = (now // hour)*hour + hour
        extra = to_boundary/1000
    else:
        expected_close = (now // hour)*hour; extra = 0
    since_close = (now - expected_close)/1000
    if since_close > 600: return expected_close
    deadline = time.time() + extra + max_wait
    expected_ts = expected_close - hour
    while time.time() < deadline:
        d = get_json(f"{OKX_BASE}/api/v5/market/candles",
                     {"instId": BTC_INST_ID, "bar": "1H", "limit": "3"}, retries=2)
        for row in rows(d):
            if len(row) >= 9 and str(row[8]) == "1" and int(sf(row[0])) == expected_ts:
                return expected_close
        time.sleep(3)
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

    swaps = get_swaps(); tickers = get_tickers()
    symbols = select_symbols(swaps, tickers)
    logger.info("SYMBOLS: %s", len(symbols))

    stats = Counter(); signals = []
    for i, sym in enumerate(symbols, 1):
        try:
            d1h = fetch_candles(sym, "1H"); d4h = fetch_candles(sym, "4H"); d1d = fetch_candles(sym, "1D")
            if not all([d1h is not None, d4h is not None, d1d is not None]):
                stats["no_data"] += 1; continue
            if len(d1h) < 220 or len(d4h) < 220: stats["short"] += 1; continue
            d1h = add_indicators(d1h); d4h = add_indicators(d4h); d1d = add_indicators(d1d)
            
            # تشخیص LONG
            s_long = detect_test_long(d1h, d4h, d1d, btc)
            if s_long:
                if not already_sent(sym, s_long["candle_ts"], "LONG"):
                    s_long["btc_score"] = btc["score"]
                    signals.append((sym, s_long, "LONG"))
                    logger.info("✅ LONG SIGNAL | %s | %s", sym, pd.Timestamp(s_long["candle_ts"], unit="ms", tz="UTC"))
                else:
                    stats["dedup_long"] += 1

            # تشخیص SHORT
            s_short = detect_test_short(d1h, d4h, d1d, btc)
            if s_short:
                if not already_sent(sym, s_short["candle_ts"], "SHORT"):
                    s_short["btc_score"] = btc["score"]
                    signals.append((sym, s_short, "SHORT"))
                    logger.info("✅ SHORT SIGNAL | %s | %s", sym, pd.Timestamp(s_short["candle_ts"], unit="ms", tz="UTC"))
                else:
                    stats["dedup_short"] += 1

            if not s_long and not s_short:
                stats["no_signal"] += 1

        except Exception as exc:
            stats["error"] += 1; logger.warning("ERROR | %s | %s", sym, exc)
        if i % 25 == 0:
            logger.info("PROGRESS %s/%s | signals=%s", i, len(symbols), len(signals))

    logger.info("STATS: %s", dict(stats))
    logger.info("SIGNALS: %s", len(signals))
    for sym, s, direction in signals:
        msg = build_message(sym, s, direction)
        if send_telegram(msg):
            log_signal(sym, s, direction)
            logger.info("SENT + LOGGED | %s %s", direction, sym)
        else:
            logger.warning("SEND FAILED | %s %s", direction, sym)

# =========================================================
# MAIN
# =========================================================
def main():
    logger.info("="*60)
    logger.info("TEST DUAL SCANNER %s", VERSION)
    logger.info("="*60)
    try:
        update_outcomes()
    except Exception as exc:
        logger.warning("OUTCOMES UPDATE FAILED: %s", exc)
    scan()
    logger.info("DONE")

if __name__ == "__main__":
    main()
