"""Standalone DUAL-DIRECTION 1H scalp scanner (LONG + SHORT) — OKX crypto only.

Fixed:
  - No artificial distance clamping in find_zone (real ATR distance kept)
  - Recent-touch lookback reduced to 3 candles, max real distance 1.5 ATR
  - SL capped by MAX_RISK_PCT / MAX_SL_ATR (no more 24% stops)
  - Confidence starts at 30 and penalises chase / huge risk
  - BATCH_MAX prevents spam when the whole market pumps together
"""
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from html import escape

import numpy as np
import pandas as pd
import requests

OKX = "https://www.okx.com"
H1 = 3_600_000
M15 = 900_000
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
LOG_FILE = os.getenv("SCALP_LOG", "dual_scalp_log.csv")
UNIVERSE = int(os.getenv("SCALP_UNIVERSE", "0"))
MAX_PER_SCAN = int(os.getenv("SCALP_MAX_PER_SCAN", "0"))
BATCH_MAX = int(os.getenv("SCALP_BATCH_MAX", "4"))   # > this many signals same hour -> summary
RETENTION_DAYS = int(os.getenv("SCALP_RETENTION_DAYS", "90"))
MIN_CONFIDENCE = int(os.getenv("SCALP_MIN_CONFIDENCE", "55"))

BODY_ATR_MIN = 1.0
CLOSE_POS_LONG = 0.70
CLOSE_POS_SHORT = 0.30
VOL_RATIO_MIN = 1.1
MAX_FLIPS = 2
ICHI_FRESH_BARS = 4
MAX_WICK_ATR = 1.0
ZONE_TOL_ATR = 1.5          # max real distance from zone edge
ZONE_RECENT_LOOKBACK = 3    # only 3 candles back for recent touch
MAX_SL_ATR = 1.8            # max SL distance in ATR from entry
MAX_RISK_PCT = 7.0          # max SL % from entry

EXCLUDED = set("""WTI BRENT OIL CRUDE USOIL UKOIL XTI XBR NATGAS NG GAS LNG AAPL TSLA NVDA MSFT AMZN META
GOOGL GOOG NFLX COIN MSTR AMD INTC ORCL IBM CRM AVGO QCOM MU ADBE CSCO PYPL SHOP UBER ABNB DIS NKE BA JPM
BAC WFC C GS MS V MA XOM CVX PFE MRNA JNJ LLY UNH COST WMT KO PEP MCD SBUX T VZ F GM CAT GE PLTR SNOW PANW
CRWD ARM SMCI DELL SPX SP500 NDX NASDAQ DJI DJIA US30 US500 US100 DAX FTSE NIKKEI HSI""".split())

COLUMNS = ["time_utc", "candle_ts", "symbol", "direction", "signal_price", "price_at_send",
           "confidence", "confidence_label", "confidence_reasons",
           "entry", "sl", "tp1", "tp2", "rr", "risk_pct",
           "zone_low", "zone_high", "zone_dist_atr", "zone_type",
           "ichi_age", "ichi_flips", "ichi_slope",
           "body_atr", "close_pos", "upper_wick_atr", "lower_wick_atr",
           "vol_ratio", "atr_pct", "chg_24h",
           "btc_state", "coin_4h_ema50_up",
           "delivery", "status", "r1h", "r4h", "mfe_4h", "mae_4h",
           "high_1h", "low_1h", "market_up_pct", "n_signals",
           "hour_tehran", "weekday"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("dual_scalp")
session = requests.Session()


def get(path, params):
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


def candles(symbol, bar="1H", limit=100):
    rows = [r for r in get("/api/v5/market/candles", {"instId": symbol, "bar": bar, "limit": str(limit)})
            if len(r) >= 9 and r[8] == "1"]
    if not rows:
        return None
    df = pd.DataFrame([[int(r[0]), *map(float, r[1:6])] for r in rows],
                      columns=["ts", "open", "high", "low", "close", "vol"])
    return df.sort_values("ts").drop_duplicates("ts").reset_index(drop=True)


def universe():
    crypto = set()
    for i in get("/api/v5/public/instruments", {"instType": "SWAP"}):
        if i.get("settleCcy") != "USDT" or i.get("state") != "live":
            continue
        category = str(i.get("instCategory", "") or "")
        if category == "3" or category in ("4", "5", "6"):
            continue
        sym = i["instId"]
        if sym.split("-")[0] in EXCLUDED:
            continue
        crypto.add(sym)
    out = []
    for t in get("/api/v5/market/tickers", {"instType": "SWAP"}):
        sym = t.get("instId", "")
        if sym not in crypto or not sym.endswith("-USDT-SWAP"):
            continue
        price, vol = float(t.get("last") or 0), float(t.get("volCcy24h") or 0)
        if price > 0:
            out.append((sym, price, price * vol))
    return sorted(out, key=lambda x: x[2], reverse=True)[:UNIVERSE or None]


def pine_rma(x, length):
    out = np.full(len(x), np.nan)
    if len(x) >= length:
        out[length - 1] = x[:length].mean()
        for i in range(length, len(x)):
            out[i] = (out[i - 1] * (length - 1) + x[i]) / length
    return out


def superichi_line(df, length, mult):
    high, low, close = (df[k].to_numpy(dtype=float) for k in ("high", "low", "close"))
    pc = np.r_[close[0], close[:-1]]
    tr = np.maximum(high - low, np.maximum(np.abs(high - pc), np.abs(low - pc)))
    tr[0] = high[0] - low[0]
    atr = pine_rma(tr, length)
    out = np.full(len(df), np.nan)
    upper = lower = max_v = min_v = spt_prev = np.nan
    os_val = 0
    for i in range(len(df)):
        a = atr[i] if np.isfinite(atr[i]) else high[i] - low[i]
        hl2 = 0.5 * (high[i] + low[i])
        up, dn = hl2 + a * mult, hl2 - a * mult
        if i == 0 or not np.isfinite(upper):
            upper, lower, max_v, min_v = up, dn, close[i], close[i]
            os_val, spt = 0, up
        else:
            upper = min(up, upper) if close[i - 1] < upper else up
            lower = max(dn, lower) if close[i - 1] > lower else dn
            if close[i] > upper:
                os_val = 1
            elif close[i] < lower:
                os_val = 0
            spt = lower if os_val == 1 else upper
            ref = spt_prev if np.isfinite(spt_prev) else spt
            crossed = (close[i] > spt and close[i - 1] <= ref) or (close[i] < spt and close[i - 1] >= ref)
            max_v = max(close[i], max_v) if (crossed or os_val == 1) else spt
            min_v = min(close[i], min_v) if (crossed or os_val == 0) else spt
        spt_prev = spt
        out[i] = 0.5 * (max_v + min_v)
    return out


def atr_of(h, l, c):
    pc = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    return float(pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])


def structure_boxes(df, sensitivity=15, max_boxes=50):
    o, h, l, c = (df[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close"))
    sens = sensitivity / 100.0
    pc = np.full(len(df), np.nan)
    pc[4:] = (o[4:] - o[:-4]) / o[:-4] * 100
    boxes = []
    bear_on = bull_on = False
    cross_at = None
    for t in range(5, len(df)):
        prev_cross = cross_at
        if pc[t] < -sens and pc[t - 1] >= -sens:
            bear_on, cross_at = True, t
        if pc[t] > sens and pc[t - 1] <= sens:
            bull_on, cross_at = True, t
        fresh = cross_at is not None and (prev_cross is None or cross_at - prev_cross > 5)
        for on, is_bear in ((bear_on, True), (bull_on, False)):
            if not (on and fresh):
                continue
            for i in range(4, 16):
                j = t - i
                if j >= 0 and (c[j] > o[j] if is_bear else c[j] < o[j]):
                    boxes.append((is_bear, float(l[j]), float(h[j])))
                    break
        boxes = [b for b in boxes if not (c[t - 1] > b[2] if b[0] else c[t - 1] < b[1])][-max_boxes:]
    boxes = [b for b in boxes if not (c[-1] > b[2] if b[0] else c[-1] < b[1])]
    return [b[1:] for b in boxes if b[0]], [b[1:] for b in boxes if not b[0]]


def swing_highs(df, side=3):
    if df is None or len(df) < 2 * side + 1:
        return []
    h, c = df["high"].to_numpy(dtype=float), df["close"].to_numpy(dtype=float)
    return [float(h[i]) for i in range(side, len(df) - side)
            if h[i] > h[i - side:i].max() and h[i] >= h[i + 1:i + side + 1].max() and not (c[i + 1:] > h[i]).any()]


def swing_lows(df, side=3):
    if df is None or len(df) < 2 * side + 1:
        return []
    l, c = df["low"].to_numpy(dtype=float), df["close"].to_numpy(dtype=float)
    return [float(l[i]) for i in range(side, len(df) - side)
            if l[i] < l[i - side:i].min() and l[i] <= l[i + 1:i + side + 1].min() and not (c[i + 1:] < l[i]).any()]


def cluster_levels(levels, atr, max_dist_atr=0.5):
    if not levels:
        return []
    levels = sorted([float(x) for x in levels if x is not None and np.isfinite(x)])
    zones = []
    for lvl in levels:
        if zones and lvl - zones[-1][1] <= max_dist_atr * atr:
            zones[-1][1] = max(zones[-1][1], lvl)
        else:
            zones.append([lvl, lvl])
    return [(z[0], z[1]) for z in zones]


def long_history(symbol, pages=3):
    rows, after = [], None
    for _ in range(pages):
        params = {"instId": symbol, "bar": "1H", "limit": "300"}
        if after:
            params["after"] = after
        page = get("/api/v5/market/candles", params)
        if not page:
            break
        rows += [r for r in page if len(r) >= 9 and r[8] == "1"]
        after = page[-1][0]
        if len(page) < 300:
            break
    if not rows:
        return None
    df = pd.DataFrame([[int(r[0]), *map(float, r[1:5])] for r in rows],
                      columns=["ts", "open", "high", "low", "close"])
    return df.sort_values("ts").drop_duplicates("ts").reset_index(drop=True)


def get_zones(df1h, hist_df):
    high = df1h["high"].to_numpy(dtype=float)
    low = df1h["low"].to_numpy(dtype=float)
    close = df1h["close"].to_numpy(dtype=float)
    atr = atr_of(high, low, close)
    bear_boxes, bull_boxes = structure_boxes(hist_df) if hist_df is not None and len(hist_df) > 20 else ([], [])
    swing_h = swing_highs(df1h, side=3)
    swing_l = swing_lows(df1h, side=3)
    high_24 = float(df1h["high"].iloc[-25:-1].max()) if len(df1h) >= 25 else None
    low_24 = float(df1h["low"].iloc[-25:-1].min()) if len(df1h) >= 25 else None
    high_7d = float(df1h["high"].iloc[-169:-1].max()) if len(df1h) >= 169 else None
    low_7d = float(df1h["low"].iloc[-169:-1].min()) if len(df1h) >= 169 else None
    supply_levels = swing_h + [x for x in (high_24, high_7d) if x is not None]
    demand_levels = swing_l + [x for x in (low_24, low_7d) if x is not None]
    supply_zones = bear_boxes + cluster_levels(supply_levels, atr)
    demand_zones = bull_boxes + cluster_levels(demand_levels, atr)
    return demand_zones, supply_zones, atr


def find_zone(zones, price, atr, direction, df1h=None, lookback=ZONE_RECENT_LOOKBACK):
    """Find nearest zone. Real distance is kept; recent touch only allows small gap."""
    best = None
    recent_low = recent_high = None
    if df1h is not None and len(df1h) >= lookback + 1:
        recent_low = float(df1h["low"].iloc[-(lookback + 1):-1].min())
        recent_high = float(df1h["high"].iloc[-(lookback + 1):-1].max())

    for low, high in zones:
        if direction == "LONG":
            if price < low - 0.25 * atr:
                continue
            if low <= price <= high:
                dist = 0.0
            elif price > high:
                dist = (price - high) / atr
            else:
                dist = (low - price) / atr
            # recent touch: only help if real dist is modest (<= 2x tolerance)
            if dist > ZONE_TOL_ATR and dist <= ZONE_TOL_ATR * 2.0 and recent_low is not None:
                if recent_low <= high + 0.25 * atr and recent_low >= low - 0.5 * atr:
                    dist = dist * 0.8   # slight discount, not artificial 0.5
        else:
            if price > high + 0.25 * atr:
                continue
            if low <= price <= high:
                dist = 0.0
            elif price < low:
                dist = (low - price) / atr
            else:
                dist = (price - high) / atr
            if dist > ZONE_TOL_ATR and dist <= ZONE_TOL_ATR * 2.0 and recent_high is not None:
                if recent_high >= low - 0.25 * atr and recent_high <= high + 0.5 * atr:
                    dist = dist * 0.8
        if dist <= ZONE_TOL_ATR:
            if best is None or dist < best[0]:
                best = (dist, low, high)
    return best


def ichi_metrics(diff):
    if len(diff) < 2:
        return 0, 999
    sign = np.where(diff >= 0, 1, -1)
    span = MAX_FLIPS + 9
    flips = int(np.sum(sign[-span:][1:] != sign[-span:][:-1])) if len(sign) >= span else 0
    last_change = None
    for i in range(len(sign) - 1, 0, -1):
        if sign[i] != sign[i - 1]:
            last_change = i
            break
    age = 999 if last_change is None else len(sign) - 1 - last_change
    return flips, age


def check_basic(item, candle_ts):
    sym, price, turnover = item
    try:
        df = candles(sym, "1H", 300)
        if df is None or len(df) < 60 or int(df["ts"].iloc[-1]) != candle_ts:
            return None
        high = df["high"].to_numpy(dtype=float)
        low = df["low"].to_numpy(dtype=float)
        close = df["close"].to_numpy(dtype=float)
        atr = atr_of(high, low, close)
        if not atr > 0:
            return None
        last = df.iloc[-1]
        open_ = float(last["open"])
        high_ = float(last["high"])
        low_ = float(last["low"])
        close_ = float(last["close"])
        body = abs(close_ - open_)
        body_atr = body / atr
        rng = high_ - low_
        close_pos = (close_ - low_) / rng if rng > 0 else 0.5
        upper_wick_atr = (high_ - max(open_, close_)) / atr
        lower_wick_atr = (min(open_, close_) - low_) / atr
        vol_base = float(df["vol"].iloc[-21:-1].mean())
        vol_ratio = float(df["vol"].iloc[-1]) / vol_base if vol_base > 0 else 0.0
        fast = superichi_line(df, 3, 1.0)
        slow = superichi_line(df, 5, 2.0)
        if not (np.isfinite(fast[-1]) and np.isfinite(slow[-1])):
            return None
        diff = fast - slow
        flips, age = ichi_metrics(diff)
        slope_fast = (fast[-1] - fast[-2]) / atr if len(fast) >= 2 else 0.0
        dist_fast_atr = abs(close_ - fast[-1]) / atr
        long_ok = (diff[-1] > 0 and (age <= ICHI_FRESH_BARS or slope_fast > 0.05)
                   and flips <= MAX_FLIPS
                   and body_atr >= BODY_ATR_MIN and close_pos >= CLOSE_POS_LONG
                   and upper_wick_atr <= MAX_WICK_ATR and vol_ratio >= VOL_RATIO_MIN)
        short_ok = (diff[-1] < 0 and (age <= ICHI_FRESH_BARS or slope_fast < -0.05)
                    and flips <= MAX_FLIPS
                    and body_atr >= BODY_ATR_MIN and close_pos <= CLOSE_POS_SHORT
                    and lower_wick_atr <= MAX_WICK_ATR and vol_ratio >= VOL_RATIO_MIN)
        if not (long_ok or short_ok):
            return None
        direction = "LONG" if long_ok else "SHORT"
        return {
            "symbol": sym, "direction": direction, "signal_price": close_,
            "atr": atr, "atr_pct": round(atr / close_ * 100, 3),
            "body_atr": round(body_atr, 3), "close_pos": round(close_pos, 3),
            "upper_wick_atr": round(upper_wick_atr, 3), "lower_wick_atr": round(lower_wick_atr, 3),
            "vol_ratio": round(vol_ratio, 2),
            "ichi_age": int(age), "ichi_flips": int(flips),
            "ichi_slope": round(slope_fast, 3), "dist_fast_atr": round(dist_fast_atr, 3),
            "turnover_24h": round(turnover),
            "_df": df,
        }
    except Exception as exc:
        log.warning("CHECK %s: %s", sym, exc)
        return None


def confidence_score(cand, btc_st):
    """Starts at 30 so 100/100 requires truly exceptional alignment."""
    score = 30
    reasons = []
    direction = cand["direction"]
    coin_4h_up = cand.get("coin_4h_ema50_up")
    if coin_4h_up is not None:
        aligned = (direction == "LONG" and coin_4h_up == 1) or (direction == "SHORT" and coin_4h_up == 0)
        if aligned:
            score += 15
            reasons.append("4h_align")
        else:
            score -= 20
            reasons.append("4h_opp")
    zd = cand["zone_dist_atr"]
    if zd <= 0.25:
        score += 10
        reasons.append("zone_in")
    elif zd <= 0.75:
        score += 5
        reasons.append("zone_near")
    elif zd > 1.2:
        score -= 15
        reasons.append(f"zone_far={zd:.2f}")
    vr = cand["vol_ratio"]
    if vr >= 2.0:
        score += 10
        reasons.append(f"vol={vr:.1f}")
    elif vr >= 1.5:
        score += 6
        reasons.append(f"vol={vr:.1f}")
    elif vr >= 1.1:
        score += 3
        reasons.append(f"vol={vr:.1f}")
    if cand["body_atr"] >= 1.5:
        score += 6
        reasons.append("body_big")
    elif cand["body_atr"] >= 1.2:
        score += 3
        reasons.append("body_ok")
    if direction == "LONG" and cand["close_pos"] >= 0.85:
        score += 4
        reasons.append("close_strong")
    if direction == "SHORT" and cand["close_pos"] <= 0.15:
        score += 4
        reasons.append("close_strong")
    if cand["ichi_age"] <= 2:
        score += 10
        reasons.append("cross_fresh")
    elif cand["ichi_age"] <= 4:
        score += 5
        reasons.append("cross_recent")
    if cand["ichi_flips"] == 0:
        score += 4
        reasons.append("no_flips")
    elif cand["ichi_flips"] >= 2:
        score -= 10
        reasons.append(f"flips={cand['ichi_flips']}")
    if direction == "SHORT" and btc_st == "Weak":
        score += 3
    if direction == "LONG" and btc_st == "Strong":
        score += 3
    if direction == "SHORT" and btc_st == "Short Squeeze":
        score -= 8
        reasons.append("btc_squeeze")
    if cand.get("dist_fast_atr", 0) > 2.0:
        score -= 12
        reasons.append("extended")
    # risk penalty
    rp = cand.get("risk_pct", 0)
    if rp > 8.0:
        score -= 25
        reasons.append(f"risk={rp:.1f}%")
    elif rp > 6.0:
        score -= 12
        reasons.append(f"risk={rp:.1f}%")
    score = max(0, min(100, int(round(score))))
    label = "HIGH" if score >= 70 else "MEDIUM" if score >= 55 else "LOW"
    return score, label, "|".join(reasons) if reasons else "neutral"


def enrich_candidate(cand, candle_ts, btc_st):
    sym = cand["symbol"]
    df1h = cand.pop("_df")
    price = cand["signal_price"]
    atr = cand["atr"]
    direction = cand["direction"]

    hist = long_history(sym, pages=3)
    if hist is None:
        log.info("DROP %s %s | hist=None", sym, direction)
        return None
    hist = hist[hist["ts"] <= candle_ts].reset_index(drop=True)

    demand_zones, supply_zones, _ = get_zones(df1h, hist)
    zones = demand_zones if direction == "LONG" else supply_zones
    z = find_zone(zones, price, atr, direction, df1h=df1h)
    if z is None:
        log.info("DROP %s %s | no_zone price=%.6g atr=%.6g demand=%d supply=%d",
                 sym, direction, price, atr, len(demand_zones), len(supply_zones))
        return None

    zone_dist, zone_low, zone_high = z
    entry = price
    if direction == "LONG":
        structural_sl = min(zone_low, entry - 1.0 * atr) - 0.5 * atr
        sl = max(structural_sl, entry - MAX_SL_ATR * atr)
        sl = max(sl, entry * (1 - MAX_RISK_PCT / 100))
        risk = entry - sl
        tp1 = entry + 1.5 * risk
        tp2 = entry + 2.5 * risk
    else:
        structural_sl = max(zone_high, entry + 1.0 * atr) + 0.5 * atr
        sl = min(structural_sl, entry + MAX_SL_ATR * atr)
        sl = min(sl, entry * (1 + MAX_RISK_PCT / 100))
        risk = sl - entry
        tp1 = entry - 1.5 * risk
        tp2 = entry - 2.5 * risk
    rr = abs(tp1 - entry) / risk if risk > 0 else 0.0
    risk_pct = risk / entry * 100 if entry else 0

    d4 = candles(sym, "4H", 100)
    coin_4h_up = None
    if d4 is not None and len(d4) >= 50:
        ema = d4["close"].ewm(span=50, adjust=False).mean().iloc[-1]
        coin_4h_up = int(d4["close"].iloc[-1] > ema)
    chg_24h = round((df1h["close"].iloc[-1] / df1h["close"].iloc[-25] - 1) * 100, 3) if len(df1h) >= 25 else None

    cand.update({
        "zone_low": round(zone_low, 8), "zone_high": round(zone_high, 8),
        "zone_dist_atr": round(zone_dist, 3),
        "zone_type": "demand" if direction == "LONG" else "supply",
        "entry": round(entry, 8), "sl": round(sl, 8),
        "tp1": round(tp1, 8), "tp2": round(tp2, 8),
        "rr": round(rr, 2), "risk_pct": round(risk_pct, 2),
        "coin_4h_ema50_up": coin_4h_up,
        "chg_24h": chg_24h, "btc_state": btc_st,
    })
    conf, label, reasons = confidence_score(cand, btc_st)
    cand.update({"confidence": conf, "confidence_label": label, "confidence_reasons": reasons})
    return cand


def btc_state():
    h1 = candles("BTC-USDT-SWAP", "1H", 100)
    h4 = candles("BTC-USDT-SWAP", "4H", 100)
    d = candles("BTC-USDT-SWAP", "1Dutc", 100)
    strong = False
    if h4 is not None and len(h4) >= 50 and d is not None and len(d) >= 50:
        ema4 = h4["close"].ewm(span=50, adjust=False).mean().iloc[-1]
        emad = d["close"].ewm(span=50, adjust=False).mean().iloc[-1]
        strong = h4["close"].iloc[-1] > ema4 and d["close"].iloc[-1] > emad
    chg4 = None
    if h1 is not None and len(h1) >= 5:
        chg4 = (h1["close"].iloc[-1] / h1["close"].iloc[-5] - 1) * 100
    if chg4 is not None and chg4 >= 1.5:
        return "Short Squeeze"
    return "Strong" if strong else "Weak"


def load_log():
    if not os.path.exists(LOG_FILE):
        return pd.DataFrame(columns=COLUMNS)
    df = pd.read_csv(LOG_FILE)
    for col in COLUMNS:
        if col not in df.columns:
            df[col] = np.nan
    return df[COLUMNS + [c for c in df.columns if c not in COLUMNS]].astype(object)


def save_log(df):
    if not df.empty:
        cutoff = (time.time() - RETENTION_DAYS * 86400) * 1000
        df = df[pd.to_numeric(df["candle_ts"], errors="coerce") >= cutoff]
    os.makedirs(os.path.dirname(LOG_FILE) or ".", exist_ok=True)
    df.to_csv(LOG_FILE + ".tmp", index=False)
    os.replace(LOG_FILE + ".tmp", LOG_FILE)


def update_results(df, now_ms):
    cache = {}
    for idx, row in df[df["status"] == "pending"].iterrows():
        entry = int(float(row["candle_ts"])) + H1
        if now_ms < entry + M15:
            continue
        sym = row["symbol"]
        if sym not in cache:
            cache[sym] = candles(sym, "15m", 300)
            time.sleep(0.1)
        data = cache[sym]
        after = data[data["ts"] >= entry] if data is not None else None
        if after is not None and len(after) and int(after["ts"].iloc[0]) == entry:
            base = float(row["signal_price"])
            direction = row["direction"]
            pct = lambda v: round((float(v) / base - 1) * 100, 3)
            if now_ms >= entry + 4 * M15:
                win1 = after[after["ts"] < entry + 4 * M15]
                if len(win1) >= 4:
                    df.at[idx, "r1h"] = pct(win1["close"].iloc[-1])
                    df.at[idx, "high_1h"] = pct(win1["high"].max())
                    df.at[idx, "low_1h"] = pct(win1["low"].min())
            if now_ms >= entry + 16 * M15:
                win4 = after[after["ts"] < entry + 16 * M15]
                if len(win4) >= 16:
                    df.at[idx, "r4h"] = pct(win4["close"].iloc[-1])
                    if direction == "LONG":
                        df.at[idx, "mfe_4h"] = max(0.0, pct(win4["high"].max()))
                        df.at[idx, "mae_4h"] = max(0.0, -pct(win4["low"].min()))
                    else:
                        df.at[idx, "mfe_4h"] = max(0.0, -pct(win4["low"].min()))
                        df.at[idx, "mae_4h"] = max(0.0, pct(win4["high"].max()))
                    df.at[idx, "status"] = "done"
            if df.at[idx, "status"] == "pending" and now_ms > entry + 8 * H1:
                df.at[idx, "status"] = "expired"
    return df


def send_to(chat_id, text):
    for attempt in range(3):
        try:
            r = session.post(f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                             json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"}, timeout=15)
            if r.ok and r.json().get("ok"):
                return True
            log.warning("TELEGRAM HTTP %s: %s", r.status_code, r.text[:200])
            if r.status_code == 429:
                time.sleep(float(r.json().get("parameters", {}).get("retry_after", 5)))
        except Exception as exc:
            log.warning("TELEGRAM FAILED: %s", type(exc).__name__)
        time.sleep(2 * (attempt + 1))
    return False


def send(text):
    if not TOKEN or not CHAT_ID:
        log.warning("TELEGRAM NOT CONFIGURED")
        return "failed"
    ok = send_to(CHAT_ID, text)
    return "sent" if ok else "failed"


def fmt(price):
    return np.format_float_positional(float(f"{price:.6g}"), trim="-")


def build_message(cand, tehran_time, name):
    direction = cand["direction"]
    emoji = "🔺 LONG" if direction == "LONG" else "🔻 SHORT"
    risk_pct = cand["risk_pct"]
    aligned = None
    if cand.get("coin_4h_ema50_up") is not None:
        aligned = (direction == "LONG" and cand["coin_4h_ema50_up"] == 1) or \
                  (direction == "SHORT" and cand["coin_4h_ema50_up"] == 0)
    aligned_txt = "🟢 aligned" if aligned else "🔴 opposite" if aligned is False else "⚪"
    ichi_txt = "Bull" if direction == "LONG" else "Bear"
    return (
        f"{emoji}  |  <b>#{name}</b>\n"
        f"━━━━━━━━━━━━━━\n"
        f"🎯 Confidence: <b>{cand['confidence']}/100 ({cand['confidence_label']})</b>\n"
        f"<i>{escape(cand['confidence_reasons'])}</i>\n"
        f"💰 Entry: <code>{fmt(cand['entry'])}</code>\n"
        f"🛑 SL: <code>{fmt(cand['sl'])}</code>  (risk {risk_pct:.1f}%)\n"
        f"🎯 TP1: <code>{fmt(cand['tp1'])}</code>  |  TP2: <code>{fmt(cand['tp2'])}</code>\n"
        f"📦 Zone: {cand['zone_type']} <code>{fmt(cand['zone_low'])}</code> – <code>{fmt(cand['zone_high'])}</code> "
        f"(dist {cand['zone_dist_atr']:.2f} ATR)\n"
        f"📈 Ichi: {ichi_txt}  |  age {cand['ichi_age']}  |  flips {cand['ichi_flips']}  |  slope {cand['ichi_slope']:+.2f}\n"
        f"📊 Vol {cand['vol_ratio']:.2f}x  |  ATR {cand['atr_pct']:.2f}%  |  24h {cand['chg_24h']:+.1f}%\n"
        f"🔭 4H: {aligned_txt}\n"
        f"₿ BTC: {cand['btc_state']}\n"
        f"🕐 {time.strftime('%H:%M', tehran_time)} (Tehran)"
    )


def main():
    now_ms = int(time.time() * 1000)
    if now_ms % H1 < 40_000:
        time.sleep((40_000 - now_ms % H1) / 1000)
        now_ms = int(time.time() * 1000)
    candle_ts = now_ms // H1 * H1 - H1

    df = update_results(load_log(), now_ms)
    save_log(df)

    if (pd.to_numeric(df["candle_ts"], errors="coerce") == candle_ts).any():
        log.info("DUAL_SCALP | this candle was already reported")
        return

    btc_st = btc_state()
    log.info("BTC state: %s | MIN_CONFIDENCE=%s", btc_st, MIN_CONFIDENCE)
    coins = universe()
    moves = []

    def worker(item):
        sym = item[0]
        d = candles(sym, "1H", 300)
        if d is not None and len(d) >= 2:
            moves.append(float(d["close"].iloc[-1]) > float(d["open"].iloc[-1]))
        return check_basic(item, candle_ts)

    with ThreadPoolExecutor(max_workers=5) as pool:
        raw = [x for x in pool.map(worker, coins) if x is not None]

    raw = sorted(raw, key=lambda x: x["turnover_24h"], reverse=True)[:MAX_PER_SCAN or None]
    log.info("DUAL_SCALP | checked=%s | raw_candidates=%s", len(coins), len(raw))
    if not raw:
        return

    last = {t.get("instId"): float(t.get("last") or 0) for t in get("/api/v5/market/tickers", {"instType": "SWAP"})}
    for x in raw:
        x["price_at_send"] = last.get(x["symbol"], x["signal_price"])

    signal_time = (candle_ts + H1) / 1000
    utc = time.strftime("%Y-%m-%d %H:%M", time.gmtime(signal_time))
    tehran = time.gmtime(signal_time + 3.5 * 3600)
    market_up = round(100 * sum(moves) / len(moves), 1) if moves else ""
    rows = []
    sent_n = skip_n = drop_n = 0

    # first pass: enrich everything
    enriched_list = []
    for cand in raw:
        try:
            enriched = enrich_candidate(cand, candle_ts, btc_st)
        except Exception as exc:
            log.warning("ENRICH %s: %s", cand["symbol"], exc)
            enriched = None
        if enriched is None:
            drop_n += 1
            continue
        enriched_list.append(enriched)

    # batch guard: if too many to send, keep top N by confidence
    to_send = [e for e in enriched_list if e["confidence"] >= MIN_CONFIDENCE and e["confidence_label"] != "LOW"]
    if BATCH_MAX and len(to_send) > BATCH_MAX:
        to_send = sorted(to_send, key=lambda x: (x["confidence"], x["turnover_24h"]), reverse=True)[:BATCH_MAX]
        send(f"⚠️ <b>اسپم سیگنال همزمان</b>: بیش از {BATCH_MAX} سیگنال در یک ساعت — فقط {BATCH_MAX} مورد برتر ارسال شد.")

    send_ids = {id(e) for e in to_send}

    for enriched in enriched_list:
        if id(enriched) in send_ids:
            name = escape(enriched["symbol"].replace("-USDT-SWAP", ""))
            msg = build_message(enriched, tehran, name)
            enriched["delivery"] = send(msg)
            sent_n += 1
            log.info("SENT %s %s conf=%s %s | %s", enriched["symbol"], enriched["direction"],
                     enriched["confidence"], enriched["confidence_label"], enriched["confidence_reasons"])
            time.sleep(1.1)
        else:
            enriched["delivery"] = "skipped"
            skip_n += 1
            log.info("SKIP %s %s conf=%s %s | %s", enriched["symbol"], enriched["direction"],
                     enriched["confidence"], enriched["confidence_label"], enriched["confidence_reasons"])

        enriched.update({
            "time_utc": utc, "candle_ts": candle_ts,
            "price_at_send": enriched.get("price_at_send", enriched["signal_price"]),
            "status": "pending", "market_up_pct": market_up, "n_signals": len(raw),
            "hour_tehran": tehran.tm_hour, "weekday": time.strftime("%a", tehran),
        })
        rows.append({k: enriched.get(k, np.nan) for k in COLUMNS})

    log.info("DUAL_SCALP | sent=%d skipped=%d dropped=%d", sent_n, skip_n, drop_n)

    if rows:
        new = pd.DataFrame(rows).reindex(columns=list(dict.fromkeys(list(df.columns) + COLUMNS))).astype(object)
        save_log(new if df.empty else pd.concat([df, new], ignore_index=True))


if __name__ == "__main__":
    main()
