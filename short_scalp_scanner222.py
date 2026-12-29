"""Optimized 1H SHORT_SCALP_DIR scanner.
Adds strict quality filters (allow_short_signal), dynamic structural stop-loss,
and refined risk labeling while preserving full CSV logging for backtesting.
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
CHANNEL_ID = os.getenv("TELEGRAM_CHANNEL_ID", "").strip()
STOCKS_ENABLED = os.getenv("SCALP_STOCKS", "1") == "1"
STOCKS = set()
LIST_TIME = {}
LOG_FILE = os.getenv("SCALP_LOG", "scalp_log.csv")
BIG_VOLUME = float(os.getenv("SCALP_BIG_VOLUME", "10000000"))
UNIVERSE = int(os.getenv("SCALP_UNIVERSE", "0"))
MAX_PER_SCAN = int(os.getenv("SCALP_MAX_PER_SCAN", "0"))
RETENTION_DAYS = int(os.getenv("SCALP_RETENTION_DAYS", "90"))

# --- Filter & Risk Thresholds (Configurable via Env) ---
STRICT_FILTER = os.getenv("SCALP_STRICT_FILTER", "1") == "1"
LOG_FILTERED = os.getenv("SCALP_LOG_FILTERED", "0") == "1"
MAX_ATR_PCT = float(os.getenv("SCALP_MAX_ATR_PCT", "1.75"))
MIN_TURNOVER = float(os.getenv("SCALP_MIN_TURNOVER", "500000"))  # $500k min 24h vol
MAX_ZONE_WIDTH_PCT = float(os.getenv("SCALP_MAX_ZONE_WIDTH", "10.0"))
MIN_STOP_PCT = float(os.getenv("SCALP_STOP_PCT", "3.5"))
STOP_ATR_BUF = float(os.getenv("SCALP_STOP_ATR_BUF", "0.5"))
ALLOW_ABOVE_BOX = os.getenv("SCALP_ALLOW_ABOVE_BOX", "0") == "1"
MAX_CHG4_PCT = float(os.getenv("SCALP_MAX_CHG4_PCT", "25.0"))
MIN_RES_REJECTIONS = int(os.getenv("SCALP_MIN_RES_REJECTIONS", "1"))

EXCLUDED = set("""WTI BRENT OIL CRUDE USOIL UKOIL XTI XBR NATGAS NG GAS LNG AAPL TSLA NVDA MSFT AMZN META
GOOGL GOOG NFLX COIN MSTR AMD INTC ORCL IBM CRM AVGO QCOM MU ADBE CSCO PYPL SHOP UBER ABNB DIS NKE BA JPM
BAC WFC C GS MS V MA XOM CVX PFE MRNA JNJ LLY UNH COST WMT KO PEP MCD SBUX T VZ F GM CAT GE PLTR SNOW PANW
CRWD ARM SMCI DELL SPX SP500 NDX NASDAQ DJI DJIA US30 US500 US100 DAX FTSE NIKKEI HSI""".split())

COLUMNS = [
    "time_utc", "candle_ts", "symbol", "signal_price", "price_at_send", "btc_state",
    "atr_pct", "turnover_24h", "delivery", "r1h", "high_1h", "low_1h", "status", "logic",
    "hour_tehran", "weekday", "body_atr", "close_pos", "prev_body_atr", "upper_wick_atr", "band_dist_atr",
    "chg_24h", "dist_high24h", "ema50_dist_atr", "rs_btc_4h", "rs_btc_24h", "btc_chg_24h",
    "funding_rate", "oi_usd", "market_up_pct", "n_signals",
    "ob_low", "ob_high", "ob_dist_pct", "ob_inside", "ob_touch_1h", "ob_touch_4h", "ob_touch_24h",
    "r15m", "r4h", "r24h", "mfe_4h", "mae_4h", "mfe_24h", "mae_24h", "path_4h",
    "oi_chg_4h", "ls_ratio", "breakout_24h", "vol_ratio_20", "squeeze_score", "squeeze_checks",
    "res_price", "res_top", "res_dist_pct", "res_touches", "res_score", "res_strength", "res_source",
    "res_quality_score", "res_status", "res_rejections", "res_avg_reaction_atr", "res_last_reaction_atr",
    "res_avg_rejection_rvol", "res_freshness_bars", "res_independent_sources", "res_htf_confirm", "res_volume_confirm",
    "asset", "risk", "third_signal", "big_volume",
    "sup_price", "sup_dist_pct", "sup_touches", "sup_score", "sup_source",
    "chg_3d", "chg_7d", "dist_high7d", "dist_low7d", "ema200_1h_pct", "ema200_4h_pct",
    "oi_chg_1h", "taker_buy_sell", "listing_age_days", "prev_signals_7d", "hours_since_prev",
    "send_delay_min", "ichi_up", "ichi_bull_bars", "ichi_bear_bars", "green_arrow_bars",
    "t_mfe_4h_min", "t_mae_4h_min", "t_mfe_24h_min", "t_mae_24h_min",
    "zone_res_low", "zone_res_high", "zone_res_dist_pct", "zone_sup_low", "zone_sup_high",
    "zone_sup_dist_pct", "zone_bars", "arrow_w4",
    "ch_slope_atr", "ch_width_pct", "reg48_slope_atr", "reg48_pos", "reg168_slope_atr", "reg168_pos",
    "sq_hist_count", "sq_hist_max_pct", "sq_hist_hours_since", "sq_hist_bars",
    "res_flag", "entry_limit", "stop_price", "filter_pass", "filter_reason",
    "res_valid", "res_broken_low", "res_broken_top",
]
SQUEEZE_RISE = 10.0
WIDE_ZONE_PCT = MAX_ZONE_WIDTH_PCT
BIG_SPIKE_PCT = 20.0
RES_REACTION_ATR = 1.0
RES_MAX_DIST = 0.10
TFS = ("15m", "1H", "4H")
TF_FIELDS = ("chg1", "chg4", "rsi", "rvol", "ema50_up")
COLUMNS += [f"{who}_{tf.lower()}_{f}" for who in ("coin", "btc") for tf in TFS for f in TF_FIELDS]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("scalp")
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
    crypto, stocks = set(), set()
    for i in get("/api/v5/public/instruments", {"instType": "SWAP"}):
        if i.get("settleCcy") != "USDT" or i.get("state") != "live":
            continue
        category = str(i.get("instCategory", "") or "")
        if category == "3":
            stocks.add(i["instId"])
        elif category not in ("4", "5", "6") and i["instId"].split("-")[0] not in EXCLUDED:
            crypto.add(i["instId"])
        LIST_TIME[i["instId"]] = i.get("listTime", "")
    STOCKS.clear()
    STOCKS.update(stocks if STOCKS_ENABLED else ())
    live = crypto | STOCKS
    out = []
    for t in get("/api/v5/market/tickers", {"instType": "SWAP"}):
        sym = t.get("instId", "")
        if sym not in live or not sym.endswith("-USDT-SWAP"):
            continue
        price, vol = float(t.get("last") or 0), float(t.get("volCcy24h") or 0)
        if price > 0:
            out.append((sym, price, price * vol))
    return sorted(out, key=lambda x: x[2], reverse=True)[:UNIVERSE or None]


def tf_stats(df):
    if df is None or len(df) < 55:
        return {}
    c = df["close"]
    d = c.diff()
    up = d.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean().iloc[-1]
    down = (-d.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean().iloc[-1]
    base_vol = df["vol"].iloc[-21:-1].mean()
    return {
        "chg1": round((c.iloc[-1] / c.iloc[-2] - 1) * 100, 3),
        "chg4": round((c.iloc[-1] / c.iloc[-5] - 1) * 100, 3),
        "rsi": round(100 * up / (up + down), 1) if up + down > 0 else 50.0,
        "rvol": round(df["vol"].iloc[-1] / base_vol, 2) if base_vol > 0 else "",
        "ema50_up": int(c.iloc[-1] > c.ewm(span=50, adjust=False).mean().iloc[-1]),
    }


def flat_stats(who, stats):
    return {f"{who}_{tf.lower()}_{f}": stats.get(tf, {}).get(f, "") for tf in TFS for f in TF_FIELDS}


def btc_info():
    data = {tf: candles("BTC-USDT-SWAP", tf, 100) for tf in TFS}
    daily = candles("BTC-USDT-SWAP", "1Dutc", 100)
    strong = all(d is not None and d["close"].iloc[-1] > d["close"].ewm(span=50, adjust=False).mean().iloc[-1]
                 for d in (data["4H"], daily))
    h1 = data["1H"]
    chg4 = chg24 = None
    if h1 is not None and len(h1) >= 25:
        chg4 = (h1["close"].iloc[-1] / h1["close"].iloc[-5] - 1) * 100
        chg24 = (h1["close"].iloc[-1] / h1["close"].iloc[-25] - 1) * 100
    state = "?" if h1 is None else "Short Squeeze" if chg4 is not None and chg4 >= 1.5 else "Strong" if strong else "Weak"
    return {"state": state, "chg4": chg4, "chg24": chg24, "tf": {tf: tf_stats(d) for tf, d in data.items()}}


def bearish_order_block(df):
    o, h, l, c = (df[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close"))
    prev = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - prev).abs(), (df["low"] - prev).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / 14, adjust=False).mean().to_numpy()
    price, best = c[-1], None
    for i in range(10, len(df) - 1):
        if not (c[i] > o[i] and c[i + 1] < o[i + 1] and h[i] >= price):
            continue
        swing = l[i - 10:i + 1].min()
        for j in range(i + 1, min(i + 6, len(df))):
            if c[j] < swing and h[i] - c[j] >= 1.5 * atr[i]:
                if not (c[j + 1:] > h[i]).any() and (best is None or l[i] < best[0]):
                    best = (float(l[i]), float(h[i]))
                break
    return best


def swing_highs(df, side=3):
    if df is None or len(df) < 2 * side + 1:
        return []
    h, c = df["high"].to_numpy(dtype=float), df["close"].to_numpy(dtype=float)
    return [float(h[i]) for i in range(side, len(df) - side)
            if h[i] > h[i - side:i].max() and h[i] >= h[i + 1:i + side + 1].max() and not (c[i + 1:] > h[i]).any()]


def resistance_quality(d1, low, top, source_names, levels=()):
    empty = {
        "res_quality_score": "", "res_status": "UNCONFIRMED", "res_rejections": 0,
        "res_avg_reaction_atr": "", "res_last_reaction_atr": "", "res_avg_rejection_rvol": "",
        "res_freshness_bars": "", "res_independent_sources": 0, "res_htf_confirm": 0, "res_volume_confirm": 0,
    }
    if d1 is None or len(d1) < 20:
        return empty
    h, l, c, v = (d1[k].to_numpy(dtype=float) for k in ("high", "low", "close", "vol"))
    prev = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - prev), np.abs(l - prev)))
    atr = pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().to_numpy()
    if not np.isfinite(atr[-1]) or atr[-1] <= 0:
        return empty

    visits = []
    for i in range(3, len(d1)):
        tolerance = max(atr[i] * 0.25, low * 0.001)
        if not (h[i] >= low - tolerance and l[i] <= top + tolerance):
            continue
        between = l[visits[-1][1] + 1:i] if visits else None
        if visits and (not between.size or between.min() > low - RES_REACTION_ATR * atr[i]):
            visits[-1][1] = i
        else:
            visits.append([i, i])

    built = [i for i in range(len(d1)) if any(abs(h[i] - x) <= x * 1e-9 for x in levels)]
    if built:
        visits = [x for x in visits if not x[0] <= built[0] <= x[1]]

    events = []
    for first, last in visits:
        if last >= len(d1) - 4 or c[first:last + 1].max() > top:
            continue
        a = atr[last]
        reaction = (low - l[last + 1:last + 5].min()) / a
        if not (reaction >= RES_REACTION_ATR and c[last + 1:last + 5].min() < low):
            continue
        peak = first + int(np.argmax(h[first:last + 1]))
        base_vol = float(np.mean(v[max(0, peak - 20):peak])) if peak else 0.0
        events.append((last, float(reaction), float(v[peak] / base_vol) if base_vol > 0 else np.nan))

    sources = list(dict.fromkeys(source_names))
    htf = int(any(x in sources for x in ("4H high", "4H OB", "1D OB", "Prev day high", "7d high")))
    out = dict(empty, res_rejections=len(events), res_independent_sources=len(sources), res_htf_confirm=htf)
    score = min(15, max(0, (len(sources) - 1) * 7.5)) + 15 * htf + min(20, len(events) * 7)
    status = "UNCONFIRMED"
    if events:
        reactions = [x[1] for x in events]
        volumes = [x[2] for x in events if np.isfinite(x[2])]
        avg = float(np.mean(reactions))
        freshness = len(d1) - 5 - events[-1][0]
        score += min(25, avg * 10) + max(0, 10 - freshness / 6)
        out.update(res_avg_reaction_atr=round(avg, 3), res_last_reaction_atr=round(reactions[-1], 3),
                   res_freshness_bars=freshness)
        if volumes:
            rvol = float(np.mean(volumes))
            score += min(15, max(0, (rvol - 0.8) * 10))
            out.update(res_avg_rejection_rvol=round(rvol, 2), res_volume_confirm=int(rvol >= 1.2))
        status = "WEAKENING" if len(events) >= 2 and reactions[-1] < avg * 0.60 else "ACTIVE"
    out.update(res_status=status, res_quality_score=max(0, min(100, int(round(score)))))
    return out


def pivot_highs(df, side=3):
    if df is None or len(df) < 2 * side + 1:
        return []
    h = df["high"].to_numpy(dtype=float)
    return [float(h[i]) for i in range(side, len(df) - side)
            if h[i] > h[i - side:i].max() and h[i] >= h[i + 1:i + side + 1].max()]


def cluster(items, atr):
    zones = []
    for item in sorted(items):
        if zones and item[0] - zones[-1][0][0] <= 0.5 * atr:
            zones[-1].append(item)
        else:
            zones.append([item])
    return zones


def judge_zone(d1, zone):
    names = [x[3] for x in zone]
    sources = list(dict.fromkeys(x[3] for x in sorted(zone, key=lambda x: -x[2])))
    low, top = min(x[0] for x in zone), max(x[1] for x in zone)
    touches = max(1, names.count("1H high"), names.count("4H high"))
    score = max(x[2] for x in zone) + touches - 1 + int(len(sources) > 1)
    quality = resistance_quality(d1, low, top, sources, [x[1] for x in zone])
    major = any(x in sources for x in ("Prev day high", "7d high", "1D OB"))
    valid = int(quality["res_rejections"] >= 2 or major)
    return {"low": low, "top": top, "touches": touches, "score": int(score),
            "strength": "Strong" if score >= 4 else "Medium", "source": " + ".join(sources[:3]),
            "valid": valid, **quality}


def important_resistance(d1, d4, daily):
    price = float(d1["close"].iloc[-1])
    prev = d1["close"].shift(1)
    tr = pd.concat([d1["high"] - d1["low"], (d1["high"] - prev).abs(), (d1["low"] - prev).abs()], axis=1).max(axis=1)
    atr = float(tr.ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])
    if atr <= 0:
        return None
    items = [(v, v, 1, "1H high") for v in swing_highs(d1)] + [(v, v, 2, "4H high") for v in swing_highs(d4)]
    if daily is not None and len(daily):
        items.append((float(daily["high"].iloc[-1]),) * 2 + (2, "Prev day high"))
        if len(daily) >= 7:
            items.append((float(daily["high"].iloc[-7:].max()),) * 2 + (3, "7d high"))
    for df, weight, name in ((d4, 2, "4H OB"), (daily, 3, "1D OB")):
        ob = bearish_order_block(df) if df is not None and len(df) > 12 else None
        if ob:
            items.append((ob[0], ob[1], weight, name))
    items = [x for x in items if x[1] > price and x[0] <= price * (1 + RES_MAX_DIST)]
    zones = [judge_zone(d1, z) for z in cluster(items, atr)]
    if not zones:
        return None
    return max(zones, key=lambda z: (z["valid"], z["res_quality_score"] or 0, z["score"], -z["low"]))


def broken_resistance(d1, d4, daily):
    c = d1["close"].to_numpy(dtype=float)
    if len(c) < 30:
        return None
    price = float(c[-1])
    prev = d1["close"].shift(1)
    tr = pd.concat([d1["high"] - d1["low"], (d1["high"] - prev).abs(), (d1["low"] - prev).abs()], axis=1).max(axis=1)
    atr = float(tr.ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])
    if atr <= 0:
        return None
    items = [(v, v, 1, "1H high") for v in pivot_highs(d1)] + [(v, v, 2, "4H high") for v in pivot_highs(d4)]
    if daily is not None and len(daily):
        items.append((float(daily["high"].iloc[-1]),) * 2 + (2, "Prev day high"))
        if len(daily) >= 7:
            items.append((float(daily["high"].iloc[-7:].max()),) * 2 + (3, "7d high"))
    items = [x for x in items if price * (1 - RES_MAX_DIST) <= x[1] < price]
    found = []
    for zone in cluster(items, atr):
        top = max(x[1] for x in zone)
        if c[-1] > top and c[-2] > top and c[-26:-2].min() <= top:
            z = judge_zone(d1, zone)
            if z["valid"]:
                found.append(z)
    return max(found, key=lambda z: z["top"]) if found else None


def resistance_info(symbol, d, d4):
    daily = candles(symbol, "1Dutc", 100)
    if daily is not None:
        daily = daily[daily["ts"] + 24 * H1 <= int(d["ts"].iloc[-1])].reset_index(drop=True)
    res = important_resistance(d, d4, daily)
    broken = broken_resistance(d, d4, daily)
    gone = {"res_broken_low": broken["low"], "res_broken_top": broken["top"]} if broken else {}
    if not res:
        return {
            "res_strength": "none", "res_status": "BROKEN" if broken else "NONE",
            "res_quality_score": "", "res_rejections": 0, "res_valid": 0, **gone,
        }
    price = float(d["close"].iloc[-1])
    return {
        **gone, "res_valid": res["valid"], "res_price": res["low"], "res_top": res["top"],
        "res_dist_pct": round((res["low"] / price - 1) * 100, 3), "res_touches": res["touches"],
        "res_score": res["score"], "res_strength": res["strength"], "res_source": res["source"],
        "res_quality_score": res["res_quality_score"], "res_status": res["res_status"],
        "res_rejections": res["res_rejections"], "res_avg_reaction_atr": res["res_avg_reaction_atr"],
        "res_last_reaction_atr": res["res_last_reaction_atr"], "res_avg_rejection_rvol": res["res_avg_rejection_rvol"],
        "res_freshness_bars": res["res_freshness_bars"], "res_independent_sources": res["res_independent_sources"],
        "res_htf_confirm": res["res_htf_confirm"], "res_volume_confirm": res["res_volume_confirm"],
    }


def long_history(symbol, pages=5):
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
    df = pd.DataFrame([[int(r[0]), *map(float, r[1:5])] for r in rows], columns=["ts", "open", "high", "low", "close"])
    return df.sort_values("ts").drop_duplicates("ts").reset_index(drop=True)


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


def nearest_zone(boxes, price, above):
    side = [b for b in boxes if (b[1] >= price if above else b[0] <= price)]
    if not side:
        return None
    low, high = min(side) if above else max(side, key=lambda b: b[1])
    grown = True
    while grown:
        grown = False
        for a, b in side:
            if a <= high and b >= low and (a < low or b > high):
                low, high, grown = min(a, low), max(b, high), True
    return low, high


def channel_info(d):
    h, l, c = (d[k].to_numpy(dtype=float) for k in ("high", "low", "close"))
    if len(c) < 62:
        return {}
    pc = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    atr = float(pd.Series(tr[:-1]).ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])
    if not atr > 0:
        return {}
    src = c[:-1][-500:][::-1]
    idx = np.arange(len(src), dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * 8.0 * 8.0))
    y = (k @ src) / k.sum(axis=1)
    out = {"ch_slope_atr": round(float((y[0] - y[12]) / atr), 3),
           "ch_width_pct": round(float(np.abs(src - y).sum() / (len(src) - 1) * 3.0 / src[0] * 100), 3)}
    for n in (48, 168):
        if len(c) <= n:
            continue
        x, past = np.arange(n, dtype=float), c[-n - 1:-1]
        slope, start = np.polyfit(x, past, 1)
        dev = float(np.std(past - (slope * x + start)))
        out[f"reg{n}_slope_atr"] = round(float(slope * 24 / atr), 3)
        if dev > 0:
            out[f"reg{n}_pos"] = round(float((c[-1] - (slope * n + start)) / dev), 3)
    return out


def squeeze_history(hist, rise=SQUEEZE_RISE):
    h, c = (hist[k].to_numpy(dtype=float)[:-4] for k in ("high", "close"))
    out = {"sq_hist_bars": len(c)}
    if len(c) < 24:
        return out
    up = np.array([(h[i] / c[max(0, i - 4):i].min() - 1) * 100 for i in range(1, len(c))])
    count, last = 0, None
    for i in np.flatnonzero(up >= rise):
        if last is None or i - last > 24:
            count += 1
        last = i
    out.update(sq_hist_count=count, sq_hist_max_pct=round(float(up.max()), 3))
    if last is not None:
        out["sq_hist_hours_since"] = int(len(up) - 1 - last) + 4
    return out


def zone_info(symbol, d):
    out = {"arrow_w4": int(red_arrow(d, mult=4.0))}
    hist = long_history(symbol)
    if hist is None:
        return out
    hist = hist[hist["ts"] <= int(d["ts"].iloc[-1])].reset_index(drop=True)
    price = float(d["close"].iloc[-1])
    try:
        out.update(squeeze_history(hist))
    except Exception as exc:
        log.warning("SQUEEZE HISTORY %s: %s", symbol, exc)
    bear, bull = structure_boxes(hist)
    out["zone_bars"] = len(hist)
    for key, zone in (("res", nearest_zone(bear, price, True)), ("sup", nearest_zone(bull, price, False))):
        if zone:
            edge = zone[0] if key == "res" else zone[1]
            out.update({f"zone_{key}_low": zone[0], f"zone_{key}_high": zone[1],
                        f"zone_{key}_dist_pct": round((edge / price - 1) * 100, 3)})
    return out


def zone_text(details, price):
    if "res_status" not in details:
        return "?"
    if details.get("res_valid"):
        low, high = float(details["res_price"]), float(details["res_top"])
        if price < low:
            where = f"{(low / price - 1) * 100:+.1f}%"
        elif price <= high:
            where = "inside"
        else:
            where = "price above it"
        n = details.get("res_rejections", 0)
        return (f"<code>{fmt(low)}</code> – <code>{fmt(high)}</code> ({where})\n"
                f"Status:   <b>{details['res_status']}</b>  |  {n} rejection{'' if n == 1 else 's'}")
    if details.get("res_broken_low", "") != "":
        return (f"<code>{fmt(float(details['res_broken_low']))}</code> – "
                f"<code>{fmt(float(details['res_broken_top']))}</code>\nStatus:   <b>BROKEN</b>")
    return "no valid level"


def trade_plan(details, price, atr=0.0):
    """Dynamic entry (limit on upper wick / resistance edge) and structural stop-loss."""
    flag, limit = "", ""
    low = details.get("zone_res_low", "")
    high = details.get("zone_res_high", "")
    if details.get("zone_bars", "") != "":
        if low == "":
            flag = "none"
        elif low <= price * 1.01 and high != "" and high > low * (1 + WIDE_ZONE_PCT / 100):
            flag = "wide"
        elif low <= price * 1.01:
            flag = "on"
        if low != "" and price < low <= price * 1.03:
            limit = low

    entry_ref = price if limit == "" else limit
    min_stop = entry_ref * (1 + MIN_STOP_PCT / 100)
    res_top = details.get("res_top", high if high != "" else "")
    if res_top != "" and float(res_top) > entry_ref:
        box_stop = float(res_top) + (atr * STOP_ATR_BUF if atr > 0 else 0.0)
        stop = max(min_stop, box_stop)
    else:
        stop = min_stop

    return {"res_flag": flag, "entry_limit": limit, "stop_price": float(f"{stop:.8g}")}


def allow_short_signal(x, details, price):
    """Empirical quality gate derived from winning vs. losing short setups.
    Returns (allowed: bool, reason: str).
    """
    if not STRICT_FILTER:
        return True, "filter_disabled"

    atr_pct = float(x.get("atr_pct", 0.0))
    turnover = float(x.get("turnover_24h", 0.0))

    if atr_pct > MAX_ATR_PCT:
        return False, f"high_atr({atr_pct:.2f}%>{MAX_ATR_PCT}%)"
    if turnover < MIN_TURNOVER:
        return False, f"low_vol(${turnover / 1e6:.2f}M<${MIN_TURNOVER / 1e6:.2f}M)"

    chg4 = details.get("coin_1h_chg4", "")
    if chg4 != "" and not pd.isna(chg4) and float(chg4) > MAX_CHG4_PCT:
        return False, f"parabolic_4h({float(chg4):.1f}%>{MAX_CHG4_PCT}%)"

    if details.get("res_status") == "BROKEN":
        return False, "resistance_broken"

    rejections = int(details.get("res_rejections", 0) or 0)
    if rejections < MIN_RES_REJECTIONS:
        return False, f"weak_resistance_rejections({rejections}<{MIN_RES_REJECTIONS})"

    res_low = details.get("zone_res_low", "")
    res_high = details.get("zone_res_high", "")
    if res_low != "" and res_high != "":
        low_f, high_f = float(res_low), float(res_high)
        if low_f > 0:
            width_pct = (high_f / low_f - 1) * 100
            if width_pct > MAX_ZONE_WIDTH_PCT:
                return False, f"wide_zone({width_pct:.1f}%>{MAX_ZONE_WIDTH_PCT}%)"
        if not ALLOW_ABOVE_BOX and price > high_f:
            return False, "price_above_box_top"

    return True, "ok"


def swing_lows(df, side=3):
    if df is None or len(df) < 2 * side + 1:
        return []
    l, c = df["low"].to_numpy(dtype=float), df["close"].to_numpy(dtype=float)
    return [float(l[i]) for i in range(side, len(df) - side)
            if l[i] < l[i - side:i].min() and l[i] <= l[i + 1:i + side + 1].min() and not (c[i + 1:] < l[i]).any()]


def support_info(d, d4, daily):
    price = float(d["close"].iloc[-1])
    prev = d["close"].shift(1)
    tr = pd.concat([d["high"] - d["low"], (d["high"] - prev).abs(), (d["low"] - prev).abs()], axis=1).max(axis=1)
    atr = float(tr.ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])
    items = [(v, 1, "1H low") for v in swing_lows(d)] + [(v, 2, "4H low") for v in swing_lows(d4)]
    if daily is not None and len(daily):
        items.append((float(daily["low"].iloc[-1]), 2, "Prev day low"))
        if len(daily) >= 7:
            items.append((float(daily["low"].iloc[-7:].min()), 3, "7d low"))
    zones = []
    for item in sorted((x for x in items if x[0] < price), reverse=True):
        if zones and zones[-1][0][0] - item[0] <= 0.5 * atr:
            zones[-1].append(item)
        else:
            zones.append([item])
    for zone in zones:
        names = [x[2] for x in zone]
        touches = max(1, names.count("1H low"), names.count("4H low"))
        score = max(x[1] for x in zone) + touches - 1 + (len(set(names)) > 1)
        if score >= 2:
            sources = [x[2] for x in sorted(zone, key=lambda x: -x[1])]
            return {"sup_price": zone[0][0], "sup_dist_pct": round((zone[0][0] / price - 1) * 100, 3),
                    "sup_touches": touches, "sup_score": int(score),
                    "sup_source": " + ".join(list(dict.fromkeys(sources))[:2])}
    return {"sup_source": "none"}


def history_info(d, d4):
    c = d["close"]
    price = float(c.iloc[-1])
    pct = lambda ref: round((price / float(ref) - 1) * 100, 3)
    out = {}
    for name, hours in (("chg_3d", 72), ("chg_7d", 168)):
        if len(c) > hours:
            out[name] = pct(c.iloc[-1 - hours])
    if len(d) >= 168:
        out["dist_high7d"] = pct(d["high"].iloc[-168:].max())
        out["dist_low7d"] = pct(d["low"].iloc[-168:].min())
    for name, df in (("ema200_1h_pct", d), ("ema200_4h_pct", d4)):
        if df is not None and len(df) >= 200:
            out[name] = pct(df["close"].ewm(span=200, adjust=False).mean().iloc[-1])
    return out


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


def indicator_info(d):
    fast, slow = superichi_line(d, 3, 1.0), superichi_line(d, 5, 2.0)
    out = {"ichi_up": int(fast[-1] > slow[-1])}
    last = len(d) - 1
    for name, up in (("ichi_bull_bars", True), ("ichi_bear_bars", False)):
        for i in range(last, max(0, last - 48), -1):
            a, b = fast[i - 1] - slow[i - 1], fast[i] - slow[i]
            if (a <= 0 < b) if up else (a >= 0 > b):
                out[name] = last - i
                break
    close = d["close"].to_numpy(dtype=float)
    for back in range(24):
        src = close[:len(close) - back][-500:][::-1]
        if len(src) < 250:
            break
        idx = np.arange(len(src), dtype=float)
        k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * 8.0 * 8.0))
        y = (k @ src) / k.sum(axis=1)
        sae = float(np.abs(src - y).sum()) / (len(src) - 1) * 3.0
        if src[0] < y[0] - sae and src[1] > y[0] - sae:
            out["green_arrow_bars"] = back
            break
    return out


def taker_ratio(symbol, candle_ts):
    for row in stat_rows("/api/v5/rubik/stat/taker-volume-contract", symbol):
        if int(row[0]) == candle_ts and float(row[1]) > 0:
            return round(float(row[2]) / float(row[1]), 3)
    return ""


def context_info(symbol, d, d4):
    candle_ts = int(d["ts"].iloc[-1])
    daily = None

    def closed_days():
        nonlocal daily
        daily = candles(symbol, "1Dutc", 100)
        if daily is not None:
            daily = daily[daily["ts"] + 24 * H1 <= candle_ts].reset_index(drop=True)
        return support_info(d, d4, daily)

    def age():
        listed = LIST_TIME.get(symbol)
        return {"listing_age_days": round((candle_ts - int(listed)) / 86_400_000, 1)} if listed else {}

    out = {}
    for name, part in (
        ("support", closed_days), ("history", lambda: history_info(d, d4)),
        ("indicators", lambda: indicator_info(d)), ("age", age),
        ("channel", lambda: channel_info(d)),
        ("taker", lambda: {"taker_buy_sell": taker_ratio(symbol, candle_ts)}),
    ):
        try:
            out.update(part())
        except Exception as exc:
            log.warning("CONTEXT %s %s: %s", name, symbol, exc)
    return out


def previous_signals(df, symbol, candle_ts):
    ts = pd.to_numeric(df.loc[df["symbol"] == symbol, "candle_ts"], errors="coerce")
    ts = ts[(ts < candle_ts) & (ts >= candle_ts - 7 * 24 * H1)]
    return {"prev_signals_7d": len(ts), "hours_since_prev": "" if ts.empty else round((candle_ts - ts.max()) / H1, 1)}


def band_distance(df, atr, h_smooth=8.0, mult=3.0):
    src = df["close"].to_numpy(dtype=float)[-500:][::-1]
    idx = np.arange(len(src), dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * h_smooth * h_smooth))
    y = (k @ src) / k.sum(axis=1)
    return float((src[0] - y[0] - np.abs(src - y).sum() / (len(src) - 1) * mult) / atr)


def snapshot(path, symbol, field, **extra):
    data = get(path, dict(instId=symbol, **extra))
    try:
        return float(data[0][field])
    except Exception:
        return ""


def stat_rows(path, symbol):
    for attempt in range(2):
        try:
            r = session.get(OKX + path, params={"instId": symbol, "period": "1H"}, timeout=10)
            body = r.json()
            if body.get("code") == "0":
                return sorted(body.get("data", []), key=lambda x: int(x[0]), reverse=True)
            log.warning("STATS %s %s: HTTP %s code %s %s", path, symbol, r.status_code, body.get("code"), body.get("msg"))
        except Exception as exc:
            log.warning("STATS %s %s: %s", path, symbol, exc)
        time.sleep(1.5)
    return []


def squeeze_info(symbol, d, funding):
    close_time = int(d["ts"].iloc[-1]) + H1
    oi_chg = oi_chg_1h = ls = ""
    try:
        oi = {int(x[0]): float(x[2]) for x in stat_rows("/api/v5/rubik/stat/contracts/open-interest-history", symbol)
              if int(x[0]) <= close_time}
        if oi:
            now = max(oi)
            if oi.get(now - H1):
                oi_chg_1h = round((oi[now] / oi[now - H1] - 1) * 100, 3)
            if oi.get(now - 4 * H1):
                oi_chg = round((oi[now] / oi[now - 4 * H1] - 1) * 100, 3)
    except Exception as exc:
        log.warning("OI %s: %s", symbol, exc)
    try:
        rows = [x for x in stat_rows("/api/v5/rubik/stat/contracts/long-short-account-ratio-contract", symbol)
                if int(x[0]) <= close_time]
        if rows:
            ls = float(rows[0][1])
    except Exception as exc:
        log.warning("LS %s: %s", symbol, exc)
    breakout = int(d["close"].iloc[-1] > d["high"].iloc[-25:-1].max())
    base_vol = d["vol"].iloc[-21:-1].mean()
    vol_ratio = round(float(d["vol"].iloc[-1] / base_vol), 2) if base_vol > 0 else ""
    signs = [
        None if funding == "" else funding < -0.0005,
        None if oi_chg == "" else oi_chg >= 10,
        None if ls == "" else ls < 1,
        None if vol_ratio == "" else bool(breakout and vol_ratio >= 2),
    ]
    return {"oi_chg_1h": oi_chg_1h, "oi_chg_4h": oi_chg, "ls_ratio": ls, "breakout_24h": breakout,
            "vol_ratio_20": vol_ratio, "squeeze_score": sum(1 for x in signs if x),
            "squeeze_checks": sum(1 for x in signs if x is not None)}


def signal_details(symbol, d, sig, btc):
    c = float(d["close"].iloc[-1])
    last = d.iloc[-1]
    d4 = candles(symbol, "4H", 300)
    stats = {"15m": tf_stats(candles(symbol, "15m", 100)), "1H": tf_stats(d),
             "4H": tf_stats(None if d4 is None else d4.tail(100).reset_index(drop=True))}
    chg4 = (c / d["close"].iloc[-5] - 1) * 100
    chg24 = (c / d["close"].iloc[-25] - 1) * 100
    ob = bearish_order_block(d)
    out = {
        "body_atr": round(sig["body_atr"], 3), "close_pos": round(sig["close_pos"], 3),
        "prev_body_atr": round(sig["prev_body_atr"], 3),
        "upper_wick_atr": round((last["high"] - max(last["open"], last["close"])) / sig["atr"], 3),
        "band_dist_atr": round(band_distance(d, sig["atr"]), 3),
        "chg_24h": round(chg24, 3), "dist_high24h": round((c / d["high"].iloc[-24:].max() - 1) * 100, 3),
        "ema50_dist_atr": round((c - d["close"].ewm(span=50, adjust=False).mean().iloc[-1]) / sig["atr"], 3),
        "rs_btc_4h": "" if btc["chg4"] is None else round(chg4 - btc["chg4"], 3),
        "rs_btc_24h": "" if btc["chg24"] is None else round(chg24 - btc["chg24"], 3),
        "btc_chg_24h": "" if btc["chg24"] is None else round(btc["chg24"], 3),
        "funding_rate": snapshot("/api/v5/public/funding-rate", symbol, "fundingRate"),
        "oi_usd": snapshot("/api/v5/public/open-interest", symbol, "oiUsd", instType="SWAP"),
        "ob_low": ob[0] if ob else "", "ob_high": ob[1] if ob else "",
        "ob_dist_pct": round((ob[0] / c - 1) * 100, 3) if ob else "",
        "ob_inside": int(ob[0] <= c <= ob[1]) if ob else "",
    }
    out.update(flat_stats("coin", stats))
    out.update(flat_stats("btc", btc["tf"]))
    try:
        out.update(resistance_info(symbol, d, d4))
    except Exception as exc:
        log.warning("RESISTANCE %s: %s", symbol, exc)
    try:
        out.update(squeeze_info(symbol, d, out["funding_rate"]))
    except Exception as exc:
        log.warning("SQUEEZE %s: %s", symbol, exc)
    out.update(context_info(symbol, d, d4))
    try:
        out.update(zone_info(symbol, d))
    except Exception as exc:
        log.warning("ZONES %s: %s", symbol, exc)
    return out, stats


def red_arrow(df, h_smooth=8.0, mult=3.0):
    src = df["close"].to_numpy(dtype=float)[-500:][::-1]
    n = len(src)
    idx = np.arange(n, dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * h_smooth * h_smooth))
    y = (k @ src) / k.sum(axis=1)
    sae = float(np.abs(src - y).sum()) / (n - 1) * mult
    return bool(src[0] > y[0] + sae and src[1] < y[0] + sae)


def short_scalp_signal(df):
    if len(df) < 252:
        return None
    last, prev = df.iloc[-1], df.iloc[-2]
    prev_close = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - prev_close).abs(), (df["low"] - prev_close).abs()], axis=1).max(axis=1)
    atr = float(tr.ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])
    rng = last["high"] - last["low"]
    if not (atr > 0 and rng > 0):
        return None
    body_atr = abs(last["close"] - last["open"]) / atr
    close_pos = (last["close"] - last["low"]) / rng
    prev_body_atr = abs(prev["close"] - prev["open"]) / atr
    if not (body_atr >= 1.0 and close_pos >= 0.8 and prev_body_atr <= 0.9):
        return None
    if not red_arrow(df):
        return None
    return {"atr": atr, "body_atr": body_atr, "close_pos": close_pos, "prev_body_atr": prev_body_atr}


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
    horizons = (("15m", 1), ("1h", 4), ("4h", 16), ("24h", 96))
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
            for name, n in horizons:
                if now_ms < entry + n * M15:
                    continue
                win = after[after["ts"] < entry + n * M15]
                if len(win) < n:
                    continue
                df.at[idx, "r" + name] = pct(win["close"].iloc[-1])
                if name == "1h":
                    df.at[idx, "high_1h"], df.at[idx, "low_1h"] = pct(win["high"].max()), pct(win["low"].min())
                if name in ("4h", "24h"):
                    df.at[idx, f"t_mfe_{name}_min"] = (int(np.argmin(win["low"].to_numpy())) + 1) * 15
                    df.at[idx, f"t_mae_{name}_min"] = (int(np.argmax(win["high"].to_numpy())) + 1) * 15
                    df.at[idx, "mfe_" + name] = max(0.0, -pct(win["low"].min()))
                    df.at[idx, "mae_" + name] = max(0.0, pct(win["high"].max()))
                if name == "4h":
                    df.at[idx, "path_4h"] = "|".join(f"{pct(b.high)}/{pct(b.low)}/{pct(b.close)}" for b in win.itertuples())
                ob = pd.to_numeric(row.get("ob_low"), errors="coerce")
                if name != "15m" and pd.notna(ob):
                    df.at[idx, "ob_touch_" + name] = int(win["high"].max() >= ob)
                if name == "24h":
                    df.at[idx, "status"] = "done"
        if df.at[idx, "status"] == "pending" and now_ms > entry + 72 * H1:
            df.at[idx, "status"] = "expired"
    return df


def send_to(chat_id, text):
    for attempt in range(3):
        try:
            r = session.post(f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                             json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"}, timeout=15)
            if r.ok and r.json().get("ok"):
                return True
            log.warning("TELEGRAM HTTP %s", r.status_code)
            if r.status_code == 429:
                time.sleep(float(r.json().get("parameters", {}).get("retry_after", 5)))
        except Exception as exc:
            log.warning("TELEGRAM FAILED: %s", type(exc).__name__)
        time.sleep(2 * (attempt + 1))
    return False


def risk_level(atr_pct, chg_24h):
    chg = None if chg_24h == "" or pd.isna(chg_24h) else float(chg_24h)
    if atr_pct >= 2.5 or (chg is not None and chg >= 20):
        return "HIGH"
    if atr_pct >= 1.65 or (chg is not None and chg >= 10):
        return "MED"
    return "?" if chg is None else "LOW"


RISK_TEXT = {
    "LOW": "🟢 <b>Risk: LOW</b>  (&gt;5% against in 4h: ~9%)",
    "MED": "🟡 <b>Risk: MEDIUM</b>  (&gt;5% against in 4h: ~24%)",
    "HIGH": "🔴 <b>Risk: HIGH</b>  (&gt;5% against in 4h: ~50%)",
    "?": "⚪ <b>Risk: ?</b>",
}


def signals_last_24h(df, symbol, candle_ts):
    ts = pd.to_numeric(df.loc[df["symbol"] == symbol, "candle_ts"], errors="coerce")
    return int(((ts < candle_ts) & (ts >= candle_ts - 24 * H1)).sum())


def send(text):
    chats = [(name, chat) for name, chat in (("bot", CHAT_ID), ("channel", CHANNEL_ID)) if chat]
    if not TOKEN or not chats:
        log.warning("TELEGRAM NOT CONFIGURED")
        return "failed"
    ok = []
    for name, chat in chats:
        ok.append(send_to(chat, text))
        if not ok[-1]:
            log.warning("NOT DELIVERED to %s", name)
    return "sent" if all(ok) else "partial" if any(ok) else "failed"


def fmt(price):
    return np.format_float_positional(float(f"{price:.6g}"), trim="-")


def main():
    now_ms = int(time.time() * 1000)
    if now_ms % H1 < 40_000:
        time.sleep((40_000 - now_ms % H1) / 1000)
        now_ms = int(time.time() * 1000)
    candle_ts = now_ms // H1 * H1 - H1

    df = update_results(load_log(), now_ms)
    save_log(df)

    if (pd.to_numeric(df["candle_ts"], errors="coerce") == candle_ts).any():
        log.info("SHORT_SCALP_DIR | this candle was already reported")
        return

    btc = btc_info()
    state = btc["state"]
    log.info("BTC state: %s | strict_filter=%s | max_atr=%.2f%% | min_vol=$%.2fM | min_rej=%d | max_chg4=%.1f%%",
             state, STRICT_FILTER, MAX_ATR_PCT, MIN_TURNOVER / 1e6, MIN_RES_REJECTIONS, MAX_CHG4_PCT)

    if not CHANNEL_ID:
        log.warning("TELEGRAM_CHANNEL_ID is not set: sending to the bot only")
    coins = universe()
    moves = []

    def check(item):
        sym, price, turnover = item
        try:
            d = candles(sym, "1H", 300)
            if d is None or len(d) < 30 or int(d["ts"].iloc[-1]) != candle_ts:
                return []
            if sym not in STOCKS:
                moves.append(float(d["close"].iloc[-1]) > float(d["open"].iloc[-1]))
            sig = short_scalp_signal(d)
            if not sig:
                return []
            last_close = float(d["close"].iloc[-1])
            atr_pct_val = sig["atr"] / last_close * 100 if last_close > 0 else 0.0
            return [{
                "symbol": sym,
                "signal_price": last_close,
                "atr_pct": round(atr_pct_val, 3),
                "turnover_24h": round(turnover),
                "price_at_send": price,
                "logic": "SHORT_SCALP_DIR",
                "_d": d, "_sig": sig,
            }]
        except Exception as exc:
            log.warning("CHECK %s: %s", sym, exc)
            return []

    with ThreadPoolExecutor(max_workers=5) as pool:
        found = [x for hits in pool.map(check, coins) for x in hits]

    found = sorted(found, key=lambda x: x["turnover_24h"], reverse=True)[:MAX_PER_SCAN or None]
    log.info("SHORT_SCALP_DIR | checked=%s (stocks=%s) | raw_hits=%s", len(coins), len(STOCKS), len(found))
    if not found:
        return

    last = {t.get("instId"): float(t.get("last") or 0) for t in get("/api/v5/market/tickers", {"instType": "SWAP"})}
    for x in found:
        x["price_at_send"] = last.get(x["symbol"]) or x["price_at_send"]

    signal_time = (candle_ts + H1) / 1000
    utc = time.strftime("%Y-%m-%d %H:%M", time.gmtime(signal_time))
    tehran = time.gmtime(signal_time + 3.5 * 3600)
    market_up = round(100 * sum(moves) / len(moves), 1) if moves else ""
    rows = []
    passed_count = 0
    filtered_reasons = {}

    for x in found:
        name = escape(x["symbol"].replace("-USDT-SWAP", ""))
        price = x["price_at_send"]
        d, sig = x.pop("_d"), x.pop("_sig")
        try:
            details, _ = signal_details(x["symbol"], d, sig, btc)
        except Exception as exc:
            log.warning("DETAILS %s: %s", x["symbol"], exc)
            details = {}

        passed, reason = allow_short_signal(x, details, price)
        chg = details.get("chg_24h", "")
        asset = "Stock" if x["symbol"] in STOCKS else "Crypto"
        risk = risk_level(x["atr_pct"], chg)
        third = signals_last_24h(df, x["symbol"], candle_ts) >= 2
        big = x["turnover_24h"] > BIG_VOLUME
        flags = ("🔁 <b>3rd+ signal in 24h</b>\n" if third else "") + ("💎 <b>High volume</b>\n" if big else "")
        plan = trade_plan(details, x["signal_price"], sig["atr"])
        spike = details.get("sq_hist_max_pct", "")
        if spike != "" and spike >= BIG_SPIKE_PCT:
            flags += f"⚡ <b>Past spike: +{spike:.0f}% in 4h</b>\n"
        entry = "now" if plan["entry_limit"] == "" else f"limit <code>{fmt(plan['entry_limit'])}</code> (or now)"
        details.update(risk=risk, third_signal=int(third), big_volume=int(big),
                       filter_pass=int(passed), filter_reason=reason, **plan)

        if not passed:
            key = reason.split("(")[0]
            filtered_reasons[key] = filtered_reasons.get(key, 0) + 1
            log.info("FILTERED %s | reason=%s | atr=%.2f%% | vol=$%.2fM",
                     x["symbol"], reason, x["atr_pct"], x["turnover_24h"] / 1e6)
            if LOG_FILTERED:
                rows.append(dict(x, **details, delivery="filtered", asset=asset, time_utc=utc, candle_ts=candle_ts,
                                 btc_state=state, status="pending", hour_tehran=tehran.tm_hour,
                                 weekday=time.strftime("%a", tehran), market_up_pct=market_up, n_signals=0))
            continue

        passed_count += 1
        delivery = send(
            f"🔻 <b>SHORT</b>  |  <b>#{name}</b>{'  ·  📊 Stock' if asset == 'Stock' else ''}\n"
            f"━━━━━━━━━━━━━━\n"
            f"{RISK_TEXT[risk]}\n"
            f"{flags}"
            f"💰 Signal:  <code>{fmt(x['signal_price'])}</code>\n"
            f"💵 Now:     <code>{fmt(price)}</code> ({(price / x['signal_price'] - 1) * 100:+.1f}%)\n"
            f"📊 ATR {x['atr_pct']:.1f}%  |  24h {'?' if chg == '' else f'{chg:+.1f}%'}  |  Vol ${x['turnover_24h'] / 1e6:.1f}M\n"
            f"🚧 Resist:  {zone_text(details, price)}\n"
            f"📍 Entry:   {entry}\n"
            f"🛑 Stop:    <code>{fmt(plan['stop_price'])}</code>\n"
            f"<i>Entry/Stop: structural zone + ATR buffer</i>\n"
            f"🕐 Time:    {time.strftime('%H:%M', tehran)} (Tehran)"
        )
        try:
            details.update(previous_signals(df, x["symbol"], candle_ts))
            details["send_delay_min"] = round((time.time() - signal_time) / 60, 1)
        except Exception as exc:
            log.warning("CONTEXT history %s: %s", x["symbol"], exc)
        rows.append(dict(x, **details, delivery=delivery, asset=asset, time_utc=utc, candle_ts=candle_ts,
                         btc_state=state, status="pending", hour_tehran=tehran.tm_hour,
                         weekday=time.strftime("%a", tehran), market_up_pct=market_up, n_signals=passed_count))
        time.sleep(1.1)

    for r in rows:
        if r.get("delivery") != "filtered":
            r["n_signals"] = passed_count

    log.info("SCAN SUMMARY | raw=%s | passed=%s | filtered=%s | reasons=%s",
             len(found), passed_count, sum(filtered_reasons.values()), filtered_reasons)

    if rows:
        new = pd.DataFrame(rows).reindex(columns=list(dict.fromkeys(list(df.columns) + COLUMNS))).astype(object)
        save_log(new if df.empty else pd.concat([df, new], ignore_index=True))


if __name__ == "__main__":
    main()
