"""Standalone LONG-ONLY 1H scalp scanner — OKX crypto only.

Logic based on BITPROFIT charts (VVV, HOME, HYPE, STRK, ZEC, UNI, GMT):
  - Superichi Bull (3/1 vs 5/2): fast > slow, fresh cross or positive slope
  - Ribbon whipsaw guard: allows up to 3 flips inside a tight base, otherwise 2
  - Confirmation candle: bullish, body >= 0.7 ATR (1.0 for breakout), close high
  - Volume >= 1.0x average 20
  - Origin: demand zone OR tight recent base (<= 2.0 ATR range)
  - Anti-chase:
      * demand entry: close within 2.5 ATR of zone edge
      * base  entry: close within 1.2 ATR of base high (rejects vertical candles like TURBO)
      * close within 2.0 ATR of Ichi fast line
  - Structural SL, never clamped:
      * SL = min(zone_low, signal_low) - 0.3 ATR
      * DROP if SL is > MAX_RISK_PCT (7%) OR > MAX_SL_ATR (3.0 ATR) away
      * DROP if SL lands inside/above base high
  - Room to next unbroken supply >= 1.2R
  - 4H EMA50 + 4H Superichi alignment as confidence
  - Bull hammer / lower-wick rejection bonus in demand/base
  - Telegram bot only + CSV log for future analysis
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
LOG_FILE = os.getenv("SCALP_LOG", "long_scalp_log.csv")
UNIVERSE = int(os.getenv("SCALP_UNIVERSE", "0"))
MAX_PER_SCAN = int(os.getenv("SCALP_MAX_PER_SCAN", "0"))
BATCH_MAX = int(os.getenv("SCALP_BATCH_MAX", "4"))
RETENTION_DAYS = int(os.getenv("SCALP_RETENTION_DAYS", "90"))
MIN_CONFIDENCE = int(os.getenv("SCALP_MIN_CONFIDENCE", "55"))

BODY_ATR_MIN_BASE = 0.70
BODY_ATR_MIN_BREAK = 1.00
BODY_ATR_MAX = 2.40
CLOSE_POS_LONG = 0.65
VOL_RATIO_MIN = 1.00
MAX_FLIPS_NORMAL = 2
MAX_FLIPS_BASE = 3
ICHI_FLIPS_LOOKBACK = 8
ICHI_FRESH_BARS = 6
MAX_UPPER_WICK_ATR = 1.20
MAX_DEMAND_CLOSE_ATR = 2.50
MAX_BASE_CLOSE_ATR = 1.20       # anti-chase: base breakout must be near base edge
MAX_ZONE_OPEN_ATR = 1.20
MAX_DIST_RIBBON_ATR = 2.00
MAX_SL_ATR = 3.00               # noise safety (was 1.80 — too tight for valid demand entries)
MAX_RISK_PCT = 7.00             # real risk cap
MIN_ROOM_R = 1.20

EXCLUDED = set("""WTI BRENT OIL CRUDE USOIL UKOIL XTI XBR NATGAS NG GAS LNG AAPL TSLA NVDA MSFT AMZN META
GOOGL GOOG NFLX COIN MSTR AMD INTC ORCL IBM CRM AVGO QCOM MU ADBE CSCO PYPL SHOP UBER ABNB DIS NKE BA JPM
BAC WFC C GS MS V MA XOM CVX PFE MRNA JNJ LLY UNH COST WMT KO PEP MCD SBUX T VZ F GM CAT GE PLTR SNOW PANW
CRWD ARM SMCI DELL SPX SP500 NDX NASDAQ DJI DJIA US30 US500 US100 DAX FTSE NIKKEI HSI""".split())

COLUMNS = [
    "time_utc", "candle_ts", "symbol", "direction", "signal_price", "price_at_send",
    "confidence", "confidence_label", "confidence_reasons",
    "entry", "sl", "tp1", "tp2", "rr", "risk_pct", "room_r",
    "zone_low", "zone_high", "zone_dist_atr", "zone_type",
    "base_low", "base_high", "base_range_atr",
    "ichi_age", "ichi_flips", "ichi_slope", "dist_ribbon_atr",
    "body_atr", "close_pos", "upper_wick_atr", "lower_wick_atr",
    "vol_ratio", "atr_pct", "chg_24h",
    "btc_state", "coin_4h_ema50_up", "coin_4h_ichi_up",
    "delivery", "status", "r1h", "r4h", "mfe_4h", "mae_4h",
    "high_1h", "low_1h", "market_up_pct", "n_signals",
    "hour_tehran", "weekday",
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("long_scalp")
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


def ichi_metrics(diff, lookback=ICHI_FLIPS_LOOKBACK):
    if len(diff) < 2:
        return 0, 999
    sign = np.where(diff >= 0, 1, -1)
    span = min(len(sign), lookback + 1)
    flips = int(np.sum(sign[-span:][1:] != sign[-span:][:-1])) if span >= 2 else 0
    last_change = None
    for i in range(len(sign) - 1, 0, -1):
        if sign[i] != sign[i - 1]:
            last_change = i
            break
    age = 999 if last_change is None else len(sign) - 1 - last_change
    return flips, age


def recent_base(df1h, atr):
    prev = df1h.iloc[:-1]
    if len(prev) < 4:
        return None
    best = None
    for k in range(4, min(15, len(prev) + 1)):
        win = prev.iloc[-k:]
        lo = float(win["low"].min())
        hi = float(win["high"].max())
        rng_atr = (hi - lo) / atr if atr > 0 else 99
        if rng_atr <= 2.0:
            best = (lo, hi, k, rng_atr)
            break
    if best is None:
        lo = float(prev.iloc[-6:]["low"].min())
        hi = float(prev.iloc[-6:]["high"].max())
        best = (lo, hi, 6, (hi - lo) / atr if atr > 0 else 99)
    return {
        "base_low": best[0],
        "base_high": best[1],
        "base_bars": best[2],
        "base_range_atr": round(float(best[3]), 2),
    }


def find_long_origin(demand_zones, df1h, price, open_, low_, atr):
    """Return (zone_dist_close_atr, zone_low, zone_high, zone_type, base_info) or None.

    Separate max close distances:
      - demand zone: MAX_DEMAND_CLOSE_ATR (2.5)
      - base breakout: MAX_BASE_CLOSE_ATR (1.2) — anti-chase
    """
    base = recent_base(df1h, atr)
    best = None

    for low, high in demand_zones:
        if (low - 0.5 * atr <= open_ <= high + 0.8 * atr) or \
           (low - 0.5 * atr <= low_ <= high + 0.8 * atr):
            dist_open = 0.0 if low - 0.3 * atr <= open_ <= high + 0.5 * atr else \
                        min(abs(open_ - low), abs(open_ - high)) / atr
            dist_close = 0.0 if low <= price <= high else (price - high) / atr if price > high else (low - price) / atr
            if dist_open <= MAX_ZONE_OPEN_ATR and dist_close <= MAX_DEMAND_CLOSE_ATR:
                score = dist_open + dist_close * 0.5
                if best is None or score < best[0]:
                    best = (score, dist_close, low, high, "demand")

    if base is not None:
        lo, hi = base["base_low"], base["base_high"]
        if open_ <= hi + 0.4 * atr and low_ <= hi + 0.5 * atr and price > hi:
            dist_close = (price - hi) / atr
            if dist_close <= MAX_BASE_CLOSE_ATR:
                score = dist_close * 0.5
                if best is None or score < best[0]:
                    best = (score, dist_close, lo, hi, "base")

    if best is None:
        return None
    _, dist_close, zlow, zhigh, ztype = best
    return dist_close, zlow, zhigh, ztype, base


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
        if close_ <= open_:
            return None

        body = close_ - open_
        body_atr = body / atr
        if body_atr < BODY_ATR_MIN_BASE or body_atr > BODY_ATR_MAX:
            return None

        rng = high_ - low_
        close_pos = (close_ - low_) / rng if rng > 0 else 0.5
        upper_wick_atr = (high_ - close_) / atr
        lower_wick_atr = (min(open_, close_) - low_) / atr
        if close_pos < CLOSE_POS_LONG or upper_wick_atr > MAX_UPPER_WICK_ATR:
            return None

        vol_base = float(df["vol"].iloc[-21:-1].mean())
        vol_ratio = float(df["vol"].iloc[-1]) / vol_base if vol_base > 0 else 0.0
        if vol_ratio < VOL_RATIO_MIN:
            return None

        fast = superichi_line(df, 3, 1.0)
        slow = superichi_line(df, 5, 2.0)
        if not (np.isfinite(fast[-1]) and np.isfinite(slow[-1])):
            return None
        diff = fast - slow
        if diff[-1] <= 0:
            return None

        flips, age = ichi_metrics(diff)
        base = recent_base(df, atr)
        tight_base = base is not None and base["base_range_atr"] <= 1.5
        flip_cap = MAX_FLIPS_BASE if tight_base else MAX_FLIPS_NORMAL
        if flips > flip_cap:
            return None

        slope_fast = (fast[-1] - fast[-2]) / atr if len(fast) >= 2 else 0.0
        if not (age <= ICHI_FRESH_BARS or slope_fast > 0.05):
            return None

        dist_fast_atr = (close_ - fast[-1]) / atr
        if dist_fast_atr > MAX_DIST_RIBBON_ATR or dist_fast_atr < -0.5:
            return None

        return {
            "symbol": sym,
            "direction": "LONG",
            "signal_price": close_,
            "atr": atr,
            "atr_pct": round(atr / close_ * 100, 3),
            "body_atr": round(body_atr, 3),
            "close_pos": round(close_pos, 3),
            "upper_wick_atr": round(upper_wick_atr, 3),
            "lower_wick_atr": round(lower_wick_atr, 3),
            "vol_ratio": round(vol_ratio, 2),
            "ichi_age": int(age),
            "ichi_flips": int(flips),
            "ichi_slope": round(slope_fast, 3),
            "dist_ribbon_atr": round(dist_fast_atr, 3),
            "turnover_24h": round(turnover),
            "_df": df,
        }
    except Exception as exc:
        log.warning("CHECK %s: %s", sym, exc)
        return None


def confidence_score(cand, btc_st):
    score = 35
    reasons = []

    if cand.get("coin_4h_ema50_up") == 1:
        score += 12
        reasons.append("4h_ema_up")
    elif cand.get("coin_4h_ema50_up") == 0:
        score -= 18
        reasons.append("4h_ema_down")

    if cand.get("coin_4h_ichi_up") == 1:
        score += 10
        reasons.append("4h_ichi_bull")
    elif cand.get("coin_4h_ichi_up") == 0:
        score -= 10
        reasons.append("4h_ichi_bear")

    ztype = cand.get("zone_type", "")
    if ztype == "base":
        score += 12
        reasons.append("base_break")
    elif ztype == "demand":
        score += 10
        reasons.append("demand_zone")

    zd = cand["zone_dist_atr"]
    if zd <= 1.0:
        score += 6
        reasons.append(f"zone={zd:.2f}atr")
    elif zd > 1.8:
        score -= 8
        reasons.append(f"zone_far={zd:.2f}atr")

    vr = cand["vol_ratio"]
    if vr >= 2.0:
        score += 10
        reasons.append(f"vol={vr:.1f}")
    elif vr >= 1.5:
        score += 7
        reasons.append(f"vol={vr:.1f}")
    else:
        score += 3
        reasons.append(f"vol={vr:.1f}")

    if cand["body_atr"] >= 1.5:
        score += 6
        reasons.append("body_big")
    if cand["close_pos"] >= 0.85:
        score += 4
        reasons.append("close_strong")

    if cand["ichi_age"] <= 2:
        score += 8
        reasons.append("cross_fresh")
    elif cand["ichi_age"] <= 4:
        score += 4
        reasons.append("cross_recent")
    if cand["ichi_flips"] == 0:
        score += 4
        reasons.append("no_flips")
    elif cand["ichi_flips"] == 3:
        score -= 2
        reasons.append("3_flips_base")

    if cand.get("lower_wick_atr", 0) >= 0.40:
        score += 5
        reasons.append("bull_wick")
    if cand.get("base_range_atr", 99) <= 1.5:
        score += 4
        reasons.append("tight_base")

    room_r = cand.get("room_r")
    if room_r is not None:
        if room_r >= 2.0:
            score += 8
            reasons.append(f"room={room_r:.1f}R")
        elif room_r >= MIN_ROOM_R:
            score += 4
            reasons.append(f"room={room_r:.1f}R")
        else:
            score -= 12
            reasons.append(f"room_low={room_r:.1f}R")

    rp = cand.get("risk_pct", 0)
    if rp > 6.0:
        score -= 12
        reasons.append(f"risk={rp:.1f}%")

    if cand.get("dist_ribbon_atr", 0) > 1.6:
        score -= 10
        reasons.append("extended")

    if btc_st == "Strong":
        score += 3
        reasons.append("btc_strong")
    elif btc_st == "Short Squeeze":
        score -= 8
        reasons.append("btc_squeeze")

    score = max(0, min(100, int(round(score))))
    label = "HIGH" if score >= 70 else "MEDIUM" if score >= 55 else "LOW"
    return score, label, "|".join(reasons) if reasons else "neutral"


def enrich_candidate(cand, candle_ts, btc_st):
    sym = cand["symbol"]
    df1h = cand.pop("_df")
    price = cand["signal_price"]
    atr = cand["atr"]
    last = df1h.iloc[-1]
    open_ = float(last["open"])
    low_ = float(last["low"])

    hist = long_history(sym, pages=3)
    if hist is None:
        log.info("DROP %s LONG | hist=None", sym)
        return None
    hist = hist[hist["ts"] <= candle_ts].reset_index(drop=True)

    demand_zones, supply_zones, _ = get_zones(df1h, hist)
    origin = find_long_origin(demand_zones, df1h, price, open_, low_, atr)
    if origin is None:
        log.info("DROP %s LONG | no_origin open=%.6g low=%.6g close=%.6g atr=%.6g demand=%d",
                 sym, open_, low_, price, atr, len(demand_zones))
        return None

    zone_dist, zone_low, zone_high, zone_type, base = origin
    base = base or {}
    base_low = base.get("base_low", zone_low)
    base_high = base.get("base_high", zone_high)

    if zone_type == "base" and cand["body_atr"] < BODY_ATR_MIN_BREAK:
        log.info("DROP %s LONG | weak_breakout_body=%.2f", sym, cand["body_atr"])
        return None

    # --- Structural SL (real, never clamped) ---
    structural_sl = min(zone_low, low_) - 0.30 * atr
    risk_struct = price - structural_sl
    if risk_struct <= 0:
        log.info("DROP %s LONG | zero_risk", sym)
        return None

    max_sl_dist = min(MAX_SL_ATR * atr, price * MAX_RISK_PCT / 100)
    if risk_struct > max_sl_dist:
        log.info(
            "DROP %s LONG | sl_too_wide_struct=%.2f%% (max=%.2f%%) dist_base=%.2fATR",
            sym, risk_struct / price * 100, MAX_RISK_PCT,
            (price - base_high) / atr if atr > 0 else 0,
        )
        return None

    sl = structural_sl
    # Safety: SL must sit strictly below base_high / zone_low (structure intact)
    if zone_type == "base" and sl >= base_high - 0.10 * atr:
        log.info("DROP %s LONG | sl_inside_base sl=%.6g base_high=%.6g", sym, sl, base_high)
        return None

    risk = price - sl
    tp1 = price + 1.5 * risk
    tp2 = price + 2.5 * risk
    rr = (tp1 - price) / risk if risk > 0 else 0.0
    risk_pct = risk / price * 100

    above_supply = sorted([z for z in supply_zones if z[0] > price + 0.15 * atr], key=lambda z: z[0])
    room_r = None
    if above_supply:
        nearest_sup_low = above_supply[0][0]
        room = nearest_sup_low - price
        room_r = round(room / risk, 2) if risk > 0 else None
        if room_r is not None and room_r < 0.8:
            log.info("DROP %s LONG | room_too_small room_r=%.2f supply_low=%.6g", sym, room_r, nearest_sup_low)
            return None

    d4 = candles(sym, "4H", 100)
    coin_4h_ema_up = coin_4h_ichi_up = None
    if d4 is not None and len(d4) >= 50:
        ema = d4["close"].ewm(span=50, adjust=False).mean().iloc[-1]
        coin_4h_ema_up = int(d4["close"].iloc[-1] > ema)
        f4, s4 = superichi_line(d4, 3, 1.0), superichi_line(d4, 5, 2.0)
        if np.isfinite(f4[-1]) and np.isfinite(s4[-1]):
            coin_4h_ichi_up = int(f4[-1] > s4[-1])

    chg_24h = round((df1h["close"].iloc[-1] / df1h["close"].iloc[-25] - 1) * 100, 3) if len(df1h) >= 25 else None

    cand.update({
        "zone_low": round(zone_low, 8),
        "zone_high": round(zone_high, 8),
        "zone_dist_atr": round(zone_dist, 3),
        "zone_type": zone_type,
        "base_low": round(base_low, 8),
        "base_high": round(base_high, 8),
        "base_range_atr": base.get("base_range_atr", np.nan),
        "entry": round(price, 8),
        "sl": round(sl, 8),
        "tp1": round(tp1, 8),
        "tp2": round(tp2, 8),
        "rr": round(rr, 2),
        "risk_pct": round(risk_pct, 2),
        "room_r": room_r,
        "coin_4h_ema50_up": coin_4h_ema_up,
        "coin_4h_ichi_up": coin_4h_ichi_up,
        "chg_24h": chg_24h,
        "btc_state": btc_st,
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
                    df.at[idx, "mfe_4h"] = max(0.0, pct(win4["high"].max()))
                    df.at[idx, "mae_4h"] = max(0.0, -pct(win4["low"].min()))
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
    ema4 = cand.get("coin_4h_ema50_up")
    ichi4 = cand.get("coin_4h_ichi_up")
    trend_txt = "🟢" if (ema4 == 1 and ichi4 == 1) else "🟡" if (ema4 == 1 or ichi4 == 1) else "🔴"
    room = cand.get("room_r")
    room_txt = f"{room:.1f}R" if room is not None else "open"
    return (
        f"🔺 LONG  |  <b>#{name}</b>\n"
        f"━━━━━━━━━━━━━━\n"
        f"🎯 Confidence: <b>{cand['confidence']}/100 ({cand['confidence_label']})</b>\n"
        f"<i>{escape(cand['confidence_reasons'])}</i>\n"
        f"💰 Entry: <code>{fmt(cand['entry'])}</code>\n"
        f"🛑 SL: <code>{fmt(cand['sl'])}</code>  (risk {cand['risk_pct']:.1f}%)\n"
        f"🎯 TP1: <code>{fmt(cand['tp1'])}</code>  |  TP2: <code>{fmt(cand['tp2'])}</code>\n"
        f"📦 Origin: {cand['zone_type']} <code>{fmt(cand['zone_low'])}</code> – <code>{fmt(cand['zone_high'])}</code> "
        f"(dist {cand['zone_dist_atr']:.2f} ATR)\n"
        f"🧱 Base: <code>{fmt(cand['base_low'])}</code> – <code>{fmt(cand['base_high'])}</code>\n"
        f"📈 Ichi: Bull  |  age {cand['ichi_age']}  |  flips {cand['ichi_flips']}  |  dist {cand['dist_ribbon_atr']:+.2f} ATR\n"
        f"📊 Vol {cand['vol_ratio']:.2f}x  |  ATR {cand['atr_pct']:.2f}%  |  24h {cand['chg_24h']:+.1f}%\n"
        f"🛣 Room to supply: {room_txt}\n"
        f"🔭 4H: {trend_txt}  |  ₿ BTC: {cand['btc_state']}\n"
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
        log.info("LONG_SCALP | this candle was already reported")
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
    log.info("LONG_SCALP | checked=%s | raw_candidates=%s", len(coins), len(raw))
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

    to_send = [e for e in enriched_list if e["confidence"] >= MIN_CONFIDENCE and e["confidence_label"] != "LOW"]
    if BATCH_MAX and len(to_send) > BATCH_MAX:
        to_send = sorted(to_send, key=lambda x: (x["confidence"], x["turnover_24h"]), reverse=True)[:BATCH_MAX]
        send(f"⚠️ <b>اسپم سیگنال LONG</b>: بیش از {BATCH_MAX} سیگنال در یک ساعت — فقط {BATCH_MAX} مورد برتر ارسال شد.")

    send_ids = {id(e) for e in to_send}

    for enriched in enriched_list:
        if id(enriched) in send_ids:
            name = escape(enriched["symbol"].replace("-USDT-SWAP", ""))
            msg = build_message(enriched, tehran, name)
            enriched["delivery"] = send(msg)
            sent_n += 1
            log.info("SENT %s LONG conf=%s %s | %s", enriched["symbol"],
                     enriched["confidence"], enriched["confidence_label"], enriched["confidence_reasons"])
            time.sleep(1.1)
        else:
            enriched["delivery"] = "skipped"
            skip_n += 1
            log.info("SKIP %s LONG conf=%s %s | %s", enriched["symbol"],
                     enriched["confidence"], enriched["confidence_label"], enriched["confidence_reasons"])

        enriched.update({
            "time_utc": utc, "candle_ts": candle_ts,
            "price_at_send": enriched.get("price_at_send", enriched["signal_price"]),
            "status": "pending", "market_up_pct": market_up, "n_signals": len(raw),
            "hour_tehran": tehran.tm_hour, "weekday": time.strftime("%a", tehran),
        })
        rows.append({k: enriched.get(k, np.nan) for k in COLUMNS})

    log.info("LONG_SCALP | sent=%d skipped=%d dropped=%d", sent_n, skip_n, drop_n)

    if rows:
        new = pd.DataFrame(rows).reindex(columns=list(dict.fromkeys(list(df.columns) + COLUMNS))).astype(object)
        save_log(new if df.empty else pd.concat([df, new], ignore_index=True))


if __name__ == "__main__":
    main()
