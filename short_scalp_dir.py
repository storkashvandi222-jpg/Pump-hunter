"""Standalone 1H SHORT_SCALP_DIR scanner (independent from scanner.py).
Only Logic 2 is kept: red arrow + strong body + close in top 20% + calm previous body.
Sends direction + risk level (size of a possible move against the short), no entry/SL/TP.
Everything else is information or log only: none of it filters a signal.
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
CHANNEL_ID = os.getenv("TELEGRAM_CHANNEL_ID", "").strip()  # private channel (bot must be admin)
STOCKS_ENABLED = os.getenv("SCALP_STOCKS", "1") == "1"      # OKX stock perpetuals, labelled "Stock"
STOCKS = set()  # filled by universe()
LIST_TIME = {}  # symbol -> listing time (ms), filled by universe()
LOG_FILE = os.getenv("SCALP_LOG", "scalp_log.csv")
BIG_VOLUME = float(os.getenv("SCALP_BIG_VOLUME", "10000000"))  # 24h turnover (USDT) for the 💎 label
UNIVERSE = int(os.getenv("SCALP_UNIVERSE", "0"))          # 0 = all coins
MAX_PER_SCAN = int(os.getenv("SCALP_MAX_PER_SCAN", "0"))  # 0 = no limit
CONFIRM_SEND = os.getenv("SCALP_CONFIRM_SEND", "0") == "1"  # off: confirmations are only logged
BATCH_MAX = int(os.getenv("SCALP_BATCH_MAX", "5"))  # more signals than this in one scan: one summary only (0 = off)
RETENTION_DAYS = int(os.getenv("SCALP_RETENTION_DAYS", "90"))

EXCLUDED = set("""WTI BRENT OIL CRUDE USOIL UKOIL XTI XBR NATGAS NG GAS LNG AAPL TSLA NVDA MSFT AMZN META
GOOGL GOOG NFLX COIN MSTR AMD INTC ORCL IBM CRM AVGO QCOM MU ADBE CSCO PYPL SHOP UBER ABNB DIS NKE BA JPM
BAC WFC C GS MS V MA XOM CVX PFE MRNA JNJ LLY UNH COST WMT KO PEP MCD SBUX T VZ F GM CAT GE PLTR SNOW PANW
CRWD ARM SMCI DELL SPX SP500 NDX NASDAQ DJI DJIA US30 US500 US100 DAX FTSE NIKKEI HSI""".split())

COLUMNS = ["time_utc", "candle_ts", "symbol", "signal_price", "price_at_send", "btc_state",
           "atr_pct", "turnover_24h", "delivery", "r1h", "high_1h", "low_1h", "status", "logic",
           "hour_tehran", "weekday", "body_atr", "close_pos", "prev_body_atr", "upper_wick_atr", "band_dist_atr",
           "chg_24h", "dist_high24h", "ema50_dist_atr", "rs_btc_4h", "rs_btc_24h", "btc_chg_24h",
           "funding_rate", "oi_usd", "market_up_pct", "n_signals",
           "ob_low", "ob_high", "ob_dist_pct", "ob_inside", "ob_touch_1h", "ob_touch_4h", "ob_touch_24h",
           "r15m", "r4h", "r24h", "mfe_4h", "mae_4h", "mfe_24h", "mae_24h", "path_4h"]
COLUMNS += ["oi_chg_4h", "ls_ratio", "breakout_24h", "vol_ratio_20", "squeeze_score", "squeeze_checks"]
COLUMNS += ["res_price", "res_top", "res_dist_pct", "res_touches", "res_score", "res_strength", "res_source"]
COLUMNS += [
    "res_quality_score",
    "res_status",
    "res_rejections",
    "res_avg_reaction_atr",
    "res_last_reaction_atr",
    "res_avg_rejection_rvol",
    "res_freshness_bars",
    "res_independent_sources",
    "res_htf_confirm",
    "res_volume_confirm",
]
COLUMNS += ["asset", "risk", "third_signal", "big_volume"]
# extra analysis columns (log only)
COLUMNS += ["sup_price", "sup_dist_pct", "sup_touches", "sup_score", "sup_source",
            "chg_3d", "chg_7d", "dist_high7d", "dist_low7d", "ema200_1h_pct", "ema200_4h_pct",
            "oi_chg_1h", "taker_buy_sell", "listing_age_days", "prev_signals_7d", "hours_since_prev",
            "send_delay_min", "ichi_up", "ichi_bull_bars", "ichi_bear_bars", "green_arrow_bars",
            "t_mfe_4h_min", "t_mae_4h_min", "t_mfe_24h_min", "t_mae_24h_min"]
COLUMNS += ["zone_res_low", "zone_res_high", "zone_res_dist_pct", "zone_sup_low", "zone_sup_high",
            "zone_sup_dist_pct", "zone_bars", "arrow_w4"]
# trend channel and past squeeze-like spikes of the coin (log only)
COLUMNS += ["ch_slope_atr", "ch_width_pct", "reg48_slope_atr", "reg48_pos", "reg168_slope_atr", "reg168_pos",
            "sq_hist_count", "sq_hist_max_pct", "sq_hist_hours_since", "sq_hist_bars"]
SQUEEZE_RISE = 10.0  # percent within 4 candles = one past squeeze-like spike
COLUMNS += ["res_flag", "entry_limit", "stop_price"]
STOP_PCT = 5.0  # stop: this far above the higher of the signal price and the resistance (limit entry level)
WIDE_ZONE_PCT = 10.0   # a box taller than this is not a clear resistance level
BIG_SPIKE_PCT = 20.0   # warn when the coin already jumped this much within 4 candles
COLUMNS += ["res_valid", "res_broken_low", "res_broken_top"]
RES_REACTION_ATR = 1.0  # a rejection: price drops at least this far below the zone within 4 candles
RES_MAX_DIST = 0.10     # resistance is searched up to this far above (and, when broken, below) the price
COLUMNS += ["ceil_pos", "ceil_touches", "ceil_age_h", "ceil_width_atr", "ceil_dist_pct",
            "run4_atr", "green_before", "body3_atr", "close_pos3", "base_range_atr", "out_of_base"]
STRONG_BODY_ATR = 0.8  # average body of the 3 candles before the signal
COLUMNS += ["star"]
STAR_CLOSE_POS = 0.484  # ⭐ label: the 3 candles before the signal closed low in their range on average
COLUMNS += ["confirm", "confirm_price", "confirm_delivery", "confirm_sweep", "confirm_engulf", "confirm_break", "confirm_candle"]  # second message, at the first weakness after the signal
CONFIRM_RISE_PCT = 0.5  # sweep: price went this far above the signal price and closed back below it
CONFIRM_CANDLES = 4  # every signal is watched up to this many candles after it
COLUMNS += ["res_retests"]  # later contacts of the level (0 = fresh)
COLUMNS += ["m15_close_pos"]
M15_CLOSE_POS = 0.5  # the last 15m candle of the signal hour closed in the lower half of its range; with ⭐ = ⭐⭐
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
    """Momentum of one timeframe on closed candles."""
    if df is None or len(df) < 55:
        return {}
    c = df["close"]
    d = c.diff()
    up = d.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean().iloc[-1]
    down = (-d.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean().iloc[-1]
    base_vol = df["vol"].iloc[-21:-1].mean()
    return {"chg1": round((c.iloc[-1] / c.iloc[-2] - 1) * 100, 3),
            "chg4": round((c.iloc[-1] / c.iloc[-5] - 1) * 100, 3),
            "rsi": round(100 * up / (up + down), 1) if up + down > 0 else 50.0,
            "rvol": round(df["vol"].iloc[-1] / base_vol, 2) if base_vol > 0 else "",
            "ema50_up": int(c.iloc[-1] > c.ewm(span=50, adjust=False).mean().iloc[-1])}


def flat_stats(who, stats):
    return {f"{who}_{tf.lower()}_{f}": stats.get(tf, {}).get(f, "") for tf in TFS for f in TF_FIELDS}


def dots(stats):
    mark = {1: "🟢", 0: "🔴"}
    return "   ".join(f"{tf} {mark.get(stats.get(tf, {}).get('ema50_up'), '⚪')}" for tf in TFS)


def btc_info():
    """state: Strong if 4H and 1D are above EMA50, Short Squeeze if BTC rose 1.5% in 4h, else Weak."""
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
    """Nearest bearish order block that is still unbroken and reaches above the last close (1H).

    Order block: the last green candle before a drop which, within 5 candles, closes below the
    lowest low of the previous 10 candles and at least 1.5 ATR under the block's high.
    Broken: any later close above the block's high. Returns (low, high) or None.
    """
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
    """Unbroken swing highs: highest of `side` candles on each side and no later close above it."""
    if df is None or len(df) < 2 * side + 1:
        return []
    h, c = df["high"].to_numpy(dtype=float), df["close"].to_numpy(dtype=float)
    return [float(h[i]) for i in range(side, len(df) - side)
            if h[i] > h[i - side:i].max() and h[i] >= h[i + 1:i + side + 1].max() and not (c[i + 1:] > h[i]).any()]


def resistance_quality(d1, low, top, source_names, levels=()):
    """Reaction of price to a resistance zone on the 1H candles. Information only, not a win probability.

    Contacts are grouped into visits: a new visit starts only after price left the zone by 1 ATR.
    The visit that built the level (the first candle whose high is one of `levels`) is not a rejection,
    and a visit still within the last 4 candles is not judged yet.
    """
    empty = {"res_quality_score": "", "res_status": "UNCONFIRMED", "res_rejections": 0,
             "res_avg_reaction_atr": "", "res_last_reaction_atr": "", "res_avg_rejection_rvol": "",
             "res_freshness_bars": "", "res_retests": "", "res_independent_sources": 0, "res_htf_confirm": 0, "res_volume_confirm": 0}
    if d1 is None or len(d1) < 20:
        return empty
    h, l, c, v = (d1[k].to_numpy(dtype=float) for k in ("high", "low", "close", "vol"))
    prev = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - prev), np.abs(l - prev)))
    atr = pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().to_numpy()
    if not np.isfinite(atr[-1]) or atr[-1] <= 0:
        return empty

    visits = []  # [first contact, last contact]
    for i in range(3, len(d1)):
        tolerance = max(atr[i] * 0.25, low * 0.001)
        if not (h[i] >= low - tolerance and l[i] <= top + tolerance):
            continue
        between = l[visits[-1][1] + 1:i] if visits else None  # candles strictly between two contacts
        if visits and (not between.size or between.min() > low - RES_REACTION_ATR * atr[i]):
            visits[-1][1] = i
        else:
            visits.append([i, i])

    built = [i for i in range(len(d1)) if any(abs(h[i] - x) <= x * 1e-9 for x in levels)]
    if built:
        visits = [x for x in visits if not x[0] <= built[0] <= x[1]]

    retests = sum(1 for x in visits if x[1] < len(d1) - 4)  # later contacts; the current move is not counted

    events = []
    for first, last in visits:
        if last >= len(d1) - 4 or c[first:last + 1].max() > top:  # not judged yet, or price went through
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
    out = dict(empty, res_retests=retests, res_rejections=len(events), res_independent_sources=len(sources), res_htf_confirm=htf)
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
    """All swing highs, broken ones included."""
    if df is None or len(df) < 2 * side + 1:
        return []
    h = df["high"].to_numpy(dtype=float)
    return [float(h[i]) for i in range(side, len(df) - side)
            if h[i] > h[i - side:i].max() and h[i] >= h[i + 1:i + side + 1].max()]


def cluster(items, atr):
    """(low, high, weight, name) items closer than 0.5 ATR form one zone."""
    zones = []
    for item in sorted(items):
        if zones and item[0] - zones[-1][0][0] <= 0.5 * atr:
            zones[-1].append(item)
        else:
            zones.append([item])
    return zones


def judge_zone(d1, zone):
    """Validity and reaction of one zone. Valid: 2+ separate rejections, or a daily / weekly level."""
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
    """Most credible resistance above the signal close, up to RES_MAX_DIST. Information only.
    If no zone is valid, the best unconfirmed one is returned with valid = 0 (for the log)."""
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
    """A valid zone just below the price that the last two 1H closes broke (within 24 candles). Information only."""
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
        daily = daily[
            daily["ts"] + 24 * H1 <= int(d["ts"].iloc[-1])
        ].reset_index(drop=True)

    res = important_resistance(d, d4, daily)
    broken = broken_resistance(d, d4, daily)
    gone = {"res_broken_low": broken["low"], "res_broken_top": broken["top"]} if broken else {}

    if not res:
        return {
            "res_strength": "none",
            "res_status": "BROKEN" if broken else "NONE",
            "res_quality_score": "",
            "res_rejections": 0,
            "res_valid": 0,
            **gone,
        }

    price = float(d["close"].iloc[-1])

    return {
        **gone,
        "res_valid": res["valid"],
        "res_price": res["low"],
        "res_top": res["top"],
        "res_dist_pct": round(
            (res["low"] / price - 1) * 100, 3
        ),
        "res_touches": res["touches"],
        "res_score": res["score"],
        "res_strength": res["strength"],
        "res_source": res["source"],

        "res_quality_score": res["res_quality_score"],
        "res_status": res["res_status"],
        "res_rejections": res["res_rejections"],
        "res_avg_reaction_atr": res["res_avg_reaction_atr"],
        "res_last_reaction_atr": res["res_last_reaction_atr"],
        "res_avg_rejection_rvol": res["res_avg_rejection_rvol"],
        "res_freshness_bars": res["res_freshness_bars"],
        "res_independent_sources": res["res_independent_sources"],
        "res_htf_confirm": res["res_htf_confirm"],
        "res_volume_confirm": res["res_volume_confirm"],
        "res_retests": res["res_retests"],
    }

def long_history(symbol, pages=5):
    """Up to 1500 closed 1H candles (OKX keeps 1440 on this endpoint)."""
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
    """Market Structure boxes of BITPROFIT V4 (sensitivity 15, mitigation "Close").
    Returns (bear, bull) lists of (low, high) still on the chart after the last closed candle."""
    o, h, l, c = (df[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close"))
    sens = sensitivity / 100.0
    pc = np.full(len(df), np.nan)
    pc[4:] = (o[4:] - o[:-4]) / o[:-4] * 100
    boxes = []  # (is_bear, low, high) in creation order; TradingView keeps the newest 50
    bear_on = bull_on = False
    cross_at = None
    for t in range(5, len(df)):
        prev_cross = cross_at
        if pc[t] < -sens and pc[t - 1] >= -sens:
            bear_on, cross_at = True, t
        if pc[t] > sens and pc[t - 1] <= sens:
            bull_on, cross_at = True, t
        # same condition as the Pine code (its two flags are never reset)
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
    # the next (forming) bar checks against the last close
    boxes = [b for b in boxes if not (c[-1] > b[2] if b[0] else c[-1] < b[1])]
    return [b[1:] for b in boxes if b[0]], [b[1:] for b in boxes if not b[0]]


def nearest_zone(boxes, price, above):
    """Nearest box above (or below) the price, merged with the boxes that overlap it."""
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
    """Trend and channel BEFORE the signal candle, so the signal spike does not bend them. Log only.

    ch_*: the indicator channel (same kernel as the arrow): midline change over 12 candles in ATR, half width in %.
    regN_*: straight regression channel of N candles: slope in ATR per 24 candles (+ rising, - falling),
    and where the signal close is, in standard deviations from the line.
    """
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
    """Past squeeze-like spikes of the coin: a high at least `rise` % above a close of the previous 4 candles.
    The last 4 candles (the move that made this signal) are not counted. Price only, log only."""
    h, c = (hist[k].to_numpy(dtype=float)[:-4] for k in ("high", "close"))
    out = {"sq_hist_bars": len(c)}
    if len(c) < 24:
        return out
    up = np.array([(h[i] / c[max(0, i - 4):i].min() - 1) * 100 for i in range(1, len(c))])
    count, last = 0, None
    for i in np.flatnonzero(up >= rise):
        if last is None or i - last > 24:  # spikes within a day of each other are one event
            count += 1
        last = i
    out.update(sq_hist_count=count, sq_hist_max_pct=round(float(up.max()), 3))
    if last is not None:
        out["sq_hist_hours_since"] = int(len(up) - 1 - last) + 4
    return out


def atr_of(h, l, c):
    pc = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    return float(pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])


def ceiling_features(window):
    """The prior ceiling closest to the signal close (1H swing highs of the last 240 candles before the signal)."""
    h, l, c, o = (window[k].to_numpy(dtype=float) for k in ("high", "low", "close", "open"))
    price, open_ = c[-1], o[-1]
    h, l, c = h[:-1][-240:], l[:-1][-240:], c[:-1][-240:]  # everything before the signal candle
    if len(c) < 48:
        return {}
    atr = atr_of(h, l, c)
    if not atr > 0:
        return {}
    pivots = [(float(h[i]), i) for i in range(3, len(h) - 3)
              if h[i] > h[i - 3:i].max() and h[i] >= h[i + 1:i + 4].max()]
    zones = []
    for p in sorted(pivots):
        if zones and p[0] - zones[-1][0][0] <= 0.5 * atr:
            zones[-1].append(p)
        else:
            zones.append([p])
    near = [(max(0.0, z[0][0] - price, price - z[-1][0]), z) for z in zones]
    near = [x for x in near if x[0] <= price * 0.10]
    if not near:
        return {"ceil_pos": "none"}
    zone = min(near, key=lambda x: x[0])[1]
    low, top, built = zone[0][0], zone[-1][0], min(i for _, i in zone)
    if price > top + 0.25 * atr:
        pos = "broke" if open_ <= top else "above"
    elif price >= low - 0.25 * atr:
        pos = "reached"
    else:
        pos = "below"
    visits = []
    for i in range(built, len(h)):
        if h[i] < low - 0.25 * atr or l[i] > top + 0.25 * atr:
            continue
        between = l[visits[-1][1] + 1:i] if visits else None
        if visits and (not between.size or between.min() > low - atr):
            visits[-1][1] = i
        else:
            visits.append([i, i])
    return {"ceil_pos": pos, "ceil_touches": max(0, len(visits) - 1), "ceil_age_h": len(h) - max(i for _, i in zone),
            "ceil_width_atr": round((top - low) / atr, 3), "ceil_dist_pct": round((low / price - 1) * 100, 3)}


def candle_features(window):
    """Strength of the candles before the signal candle."""
    h, l, c, o = (window[k].to_numpy(dtype=float) for k in ("high", "low", "close", "open"))
    if len(c) < 60:
        return {}
    atr = atr_of(h[:-1], l[:-1], c[:-1])
    if not atr > 0:
        return {}
    green = 0
    for i in range(len(c) - 2, 0, -1):
        if c[i] <= o[i]:
            break
        green += 1
    pos = [(c[i] - l[i]) / (h[i] - l[i]) if h[i] > l[i] else 0.5 for i in (-4, -3, -2)]
    base_high, base_low = h[-29:-5].max(), l[-29:-5].min()  # 24 candles before the last 4
    return {"run4_atr": round((c[-2] - c[-6]) / atr, 3), "green_before": green,
            "body3_atr": round(float(np.mean(np.abs(c[-4:-1] - o[-4:-1]))) / atr, 3),
            "close_pos3": round(float(np.mean(pos)), 3),
            "base_range_atr": round((base_high - base_low) / atr, 3), "out_of_base": int(c[-1] > base_high)}


def zone_info(symbol, d):
    """Indicator zones and the width-4 arrow. Information only."""
    out = {"arrow_w4": int(red_arrow(d, mult=4.0))}  # the chart uses channel width 4, the signal uses 3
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


STATUS_FA = {"ACTIVE": "فعال (قبلاً قیمت را برگردانده)", "WEAKENING": "ضعیف‌شده",
             "UNCONFIRMED": "هنوز واکنشی از آن دیده نشده", "BROKEN": "شکسته شده"}


def ceiling_text(details, price):
    """The nearest prior ceiling that is not a valid resistance: its level and whether it was tested again."""
    if details.get("res_price", "") == "":
        return ""
    low, high = float(details["res_price"]), float(details["res_top"])
    level = f"<code>{fmt(low)}</code>" if fmt(low) == fmt(high) else f"از <code>{fmt(low)}</code> تا <code>{fmt(high)}</code>"
    if price < low:
        where = f"{(low / price - 1) * 100:.1f}% بالاتر"
    elif price <= high:
        where = "قیمت داخل آن است"
    else:
        where = "قیمت از آن رد شده"
    retests = details.get("res_retests", "")
    state = ""
    if retests != "":
        state = "\nسقف تازه (دوباره لمس نشده)" if retests == 0 else f"\nسقف تست‌شده ({retests} بار دوباره لمس شده)"
    return f"\n📌 سقف قبلی (تأییدنشده): {level}\nفاصله: {where}{state}"


def zone_text(details, price):
    """Resistance lines of the message (Persian). "از ... تا" keeps the order clear in right-to-left text."""
    if "res_status" not in details:
        return "🚧 مقاومت: نامشخص"
    if details.get("res_valid"):
        low, high = float(details["res_price"]), float(details["res_top"])
        if price < low:
            where = f"{(low / price - 1) * 100:.1f}% بالاتر"
        elif price <= high:
            where = "قیمت داخل آن است"
        else:
            where = "قیمت از آن رد شده"
        return (f"🚧 مقاومت: از <code>{fmt(low)}</code> تا <code>{fmt(high)}</code>\n"
                f"فاصله: {where}\n"
                f"وضعیت: {STATUS_FA.get(details['res_status'], '؟')}")
    if details.get("res_broken_low", "") != "":
        return (f"🚧 مقاومت شکسته‌شده: از <code>{fmt(float(details['res_broken_low']))}</code> "
                f"تا <code>{fmt(float(details['res_broken_top']))}</code>" + ceiling_text(details, price))
    return "🚧 مقاومت: سطح معتبری پیدا نشد" + ceiling_text(details, price)


def note_lines(details, third, big):
    """Warnings and positive notes of the message (Persian). Information only."""
    warn, good = [], []
    if "res_status" in details and not details.get("res_valid"):
        warn.append("مقاومت معتبری بالای قیمت نیست؛ احتمال خوردن حد ضرر حدود دو برابر")
    spike = details.get("sq_hist_max_pct", "")
    if spike != "" and spike >= BIG_SPIKE_PCT:
        warn.append(f"این ارز سابقهٔ جهش {spike:.0f}% در ۴ ساعت دارد")
    body = details.get("body3_atr", "")
    if body != "" and body >= STRONG_BODY_ATR:
        good.append("💪 کندل‌های قبل قوی بوده‌اند (آزمایشی)")
    if details.get("ceil_pos") == "reached" and details.get("ceil_touches") == 0:
        good.append("🎯 رسیده به سقف دست‌نخورده (آزمایشی)")
    if third:
        good.append("🔁 سیگنال سوم یا بیشتر در ۲۴ ساعت")
    if big:
        good.append("💎 حجم معاملات بالا")
    text = "".join(f"⚠️ {x}\n" for x in warn) + "".join(f"{x}\n" for x in good)
    return f"━━━━━━━━━━━━━━\n{text}" if text else ""


def trade_plan(details, price):
    """Resistance label, limit entry and stop for the message. Uses the indicator box. Never filters a signal."""
    flag, limit = "", ""
    low = details.get("zone_res_low", "")
    if details.get("zone_bars", "") != "":
        if low == "":
            flag = "none"
        elif low <= price * 1.01 and details.get("zone_res_high", low) > low * (1 + WIDE_ZONE_PCT / 100):
            flag = "wide"
        elif low <= price * 1.01:  # inside the box, or at most 1% under it
            flag = "on"
        if low != "" and price < low <= price * 1.03:
            limit = low
    stop = (price if limit == "" else limit) * (1 + STOP_PCT / 100)
    return {"res_flag": flag, "entry_limit": limit, "stop_price": float(f"{stop:.8g}")}


def swing_lows(df, side=3):
    """Unbroken swing lows: lowest of `side` candles on each side and no later close below it."""
    if df is None or len(df) < 2 * side + 1:
        return []
    l, c = df["low"].to_numpy(dtype=float), df["close"].to_numpy(dtype=float)
    return [float(l[i]) for i in range(side, len(df) - side)
            if l[i] < l[i - side:i].min() and l[i] <= l[i + 1:i + side + 1].min() and not (c[i + 1:] < l[i]).any()]


def support_info(d, d4, daily):
    """Nearest important support below the signal close (mirror of the resistance levels). Log only."""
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
    for item in sorted((x for x in items if x[0] < price), reverse=True):  # nearest first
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
    """Longer context from the candles already downloaded."""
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
    """Same line as BITPROFIT V4 (copied from the main scanner)."""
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
    """Ichi (3/1, 5/2) state and the last LIVE green arrow, as known at each candle close. Log only."""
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
    for back in range(24):  # bars ago; only candles known at that moment are used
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
    """Taker buy / sell volume of the signal hour. OKX rows: [ts, sellVol, buyVol]."""
    for row in stat_rows("/api/v5/rubik/stat/taker-volume-contract", symbol):
        if int(row[0]) == candle_ts and float(row[1]) > 0:
            return round(float(row[2]) / float(row[1]), 3)
    return ""


def context_info(symbol, d, d4):
    """Extra analysis columns. Each part fails on its own and never blocks a signal."""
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
    for name, part in (("support", closed_days), ("history", lambda: history_info(d, d4)),
                       ("indicators", lambda: indicator_info(d)), ("age", age),
                       ("channel", lambda: channel_info(d)),
                       ("ceiling", lambda: ceiling_features(d)), ("candles", lambda: candle_features(d)),
                       ("taker", lambda: {"taker_buy_sell": taker_ratio(symbol, candle_ts)})):
        try:
            out.update(part())
        except Exception as exc:
            log.warning("CONTEXT %s %s: %s", name, symbol, exc)
    return out


def previous_signals(df, symbol, candle_ts):
    """How often this coin signalled in the last 7 days (from the log)."""
    ts = pd.to_numeric(df.loc[df["symbol"] == symbol, "candle_ts"], errors="coerce")
    ts = ts[(ts < candle_ts) & (ts >= candle_ts - 7 * 24 * H1)]
    return {"prev_signals_7d": len(ts), "hours_since_prev": "" if ts.empty else round((candle_ts - ts.max()) / H1, 1)}


def band_distance(df, atr, h_smooth=8.0, mult=3.0):
    """How far (in ATR) the close is above the arrow line. Same band as red_arrow()."""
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
    """OKX trading statistics, hourly rows [ts, ...]. Two quick tries so a failure never delays signals much."""
    for attempt in range(2):
        try:
            r = session.get(OKX + path, params={"instId": symbol, "period": "1H"}, timeout=10)
            body = r.json()
            if body.get("code") == "0":
                return sorted(body.get("data", []), key=lambda x: int(x[0]), reverse=True)  # newest first
            log.warning("STATS %s %s: HTTP %s code %s %s", path, symbol, r.status_code, body.get("code"), body.get("msg"))
        except Exception as exc:
            log.warning("STATS %s %s: %s", path, symbol, exc)
        time.sleep(1.5)
    return []


def squeeze_info(symbol, d, funding):
    """Short squeeze risk, one point per sign (0-4). Information only, never a filter.
    A sign whose data is missing is not counted in squeeze_checks."""
    close_time = int(d["ts"].iloc[-1]) + H1
    oi_chg = oi_chg_1h = ls = ""
    try:
        oi = {int(x[0]): float(x[2]) for x in stat_rows("/api/v5/rubik/stat/contracts/open-interest-history", symbol)
              if int(x[0]) <= close_time}  # OI in coins, so price moves do not inflate it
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
    signs = [None if funding == "" else funding < -0.0005,
             None if oi_chg == "" else oi_chg >= 10,
             None if ls == "" else ls < 1,
             None if vol_ratio == "" else bool(breakout and vol_ratio >= 2)]
    return {"oi_chg_1h": oi_chg_1h, "oi_chg_4h": oi_chg, "ls_ratio": ls, "breakout_24h": breakout, "vol_ratio_20": vol_ratio,
            "squeeze_score": sum(1 for x in signs if x), "squeeze_checks": sum(1 for x in signs if x is not None)}


def squeeze_text(details):
    if not details.get("squeeze_checks"):
        return "🔥 <b>Squeeze risk: ?</b>"
    score, checks = details["squeeze_score"], details["squeeze_checks"]
    level = "HIGH" if score >= 3 else "MEDIUM" if score == 2 else "LOW"
    if score < 3 and score + (4 - checks) >= 3:
        level = "?"  # missing data could make it HIGH
    show = lambda key, form: "?" if details.get(key, "") == "" else form(details[key])
    return (f"🔥 <b>Squeeze risk: {level} ({score}/{checks})</b>\n"
            f"Funding {show('funding_rate', lambda v: f'{v * 100:+.3f}%')}  |  "
            f"OI 4h {show('oi_chg_4h', lambda v: f'{v:+.1f}%')}\n"
            f"L/S {show('ls_ratio', lambda v: f'{v:.2f}')}  |  "
            f"Breakout {'✅' if details['breakout_24h'] else '❌'}  |  "
            f"Vol {show('vol_ratio_20', lambda v: f'{v:.1f}x')}")


def last_15m_close_pos(m15, candle_ts):
    """Close position (0 low .. 1 high) of the last 15m candle of the signal hour, "" if it is not available."""
    if m15 is None:
        return ""
    row = m15[m15["ts"] == candle_ts + 45 * 60_000]
    if row.empty:
        return ""
    high, low, close = (float(row[k].iloc[0]) for k in ("high", "low", "close"))
    return round((close - low) / (high - low), 3) if high > low else 0.5


FLOW_COLUMNS = ["spot_vol_ratio_1h", "spot_vol_ratio_24h", "premium_pct", "liq_short_usd_1h", "liq_short_usd_4h",
                "liq_truncated", "book_ask_usd_2pct", "book_bid_usd_2pct", "book_ask_bid_ratio"]
COLUMNS += FLOW_COLUMNS


def get_once(path, params):
    """One attempt (two if rate limited): many coins have no spot market, which must not slow the scan."""
    for _ in range(2):
        try:
            r = session.get(OKX + path, params=params, timeout=10)
            if r.status_code == 429:
                time.sleep(1.5)
                continue
            body = r.json()
            return body.get("data", []) if body.get("code") == "0" else []
        except Exception as exc:
            log.warning("GET %s failed: %s", path, exc)
            return []
    return []


def spot_flow(symbol, candle_ts):
    """Spot quote volume divided by futures quote volume: low = the rise was mostly leverage."""
    sides = []
    for inst in (symbol.replace("-SWAP", ""), symbol):
        rows = get_once("/api/v5/market/candles", {"instId": inst, "bar": "1H", "limit": "30"})
        sides.append({int(r[0]): float(r[7]) for r in rows if len(r) >= 9 and candle_ts - 23 * H1 <= int(r[0]) <= candle_ts})
    spot, swap = sides
    out = {}
    if spot.get(candle_ts) is not None and swap.get(candle_ts):
        out["spot_vol_ratio_1h"] = round(spot[candle_ts] / swap[candle_ts], 4)
    common = spot.keys() & swap.keys()
    if len(common) >= 12 and sum(swap[t] for t in common) > 0:
        out["spot_vol_ratio_24h"] = round(sum(spot[t] for t in common) / sum(swap[t] for t in common), 4)
    return out


def premium(symbol):
    """Futures price against the spot index, percent."""
    tick = get_once("/api/v5/market/ticker", {"instId": symbol})
    index = get_once("/api/v5/market/index-tickers", {"instId": symbol.replace("-SWAP", "")})
    if not tick or not index or not float(index[0]["idxPx"]):
        return {}
    return {"premium_pct": round((float(tick[0]["last"]) / float(index[0]["idxPx"]) - 1) * 100, 4)}


def contract_value(symbol):
    info = get_once("/api/v5/public/instruments", {"instType": "SWAP", "instId": symbol})
    return float(info[0]["ctVal"]) if info and info[0].get("ctVal") else None


def short_liquidations(symbol, candle_ts, value):
    """USDT value of short positions liquidated in the signal hour and in the 4 hours up to its close."""
    data = get_once("/api/v5/public/liquidation-orders",
                    {"instType": "SWAP", "uly": symbol.replace("-SWAP", ""), "state": "filled", "limit": "100"})
    if not data or value is None:
        return {}
    rows = [x for block in data if block.get("instId", symbol) == symbol for x in block.get("details", [])]
    end, start = candle_ts + H1, candle_ts - 3 * H1
    total = {1: 0.0, 4: 0.0}
    for x in rows:
        ts = int(x["ts"])
        if x.get("posSide") != "short" or not start <= ts < end:
            continue
        usd = float(x["sz"]) * value * float(x["bkPx"])
        total[4] += usd
        if ts >= candle_ts:
            total[1] += usd
    cut = len(rows) >= 100 and min(int(x["ts"]) for x in rows) > start  # the answer did not reach back far enough
    return {"liq_short_usd_1h": round(total[1]), "liq_short_usd_4h": round(total[4]), "liq_truncated": int(cut)}


def order_book(symbol, value):
    """Resting sell and buy orders within 2% of the middle price, USDT."""
    data = get_once("/api/v5/market/books", {"instId": symbol, "sz": "400"})
    if not data or value is None or not data[0].get("asks") or not data[0].get("bids"):
        return {}
    asks, bids = ([(float(r[0]), float(r[1])) for r in data[0][k]] for k in ("asks", "bids"))
    mid = (asks[0][0] + bids[0][0]) / 2
    ask = sum(px * sz for px, sz in asks if px <= mid * 1.02) * value
    bid = sum(px * sz for px, sz in bids if px >= mid * 0.98) * value
    return {"book_ask_usd_2pct": round(ask), "book_bid_usd_2pct": round(bid),
            "book_ask_bid_ratio": round(ask / bid, 3) if bid else ""}


def flow_info(symbol, candle_ts):
    """Extra market data for the log only. Each part fails on its own."""
    out, value = {}, None
    try:
        value = contract_value(symbol)
    except Exception as exc:
        log.warning("FLOW value %s: %s", symbol, exc)
    for part, call in (("spot", lambda: spot_flow(symbol, candle_ts)), ("premium", lambda: premium(symbol)),
                       ("liquidations", lambda: short_liquidations(symbol, candle_ts, value)),
                       ("book", lambda: order_book(symbol, value))):
        try:
            out.update(call())
        except Exception as exc:
            log.warning("FLOW %s %s: %s", part, symbol, exc)
    return out


def signal_details(symbol, d, sig, btc):
    """Extra columns for one signal. Information only, never a filter."""
    c = float(d["close"].iloc[-1])
    last = d.iloc[-1]
    d4 = candles(symbol, "4H", 300)  # long history for resistance levels
    m15 = candles(symbol, "15m", 100)
    stats = {"15m": tf_stats(m15), "1H": tf_stats(d),
             "4H": tf_stats(None if d4 is None else d4.tail(100).reset_index(drop=True))}
    chg4 = (c / d["close"].iloc[-5] - 1) * 100
    chg24 = (c / d["close"].iloc[-25] - 1) * 100
    ob = bearish_order_block(d)
    out = {"body_atr": round(sig["body_atr"], 3), "close_pos": round(sig["close_pos"], 3),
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
           "ob_inside": int(ob[0] <= c <= ob[1]) if ob else ""}
    out["m15_close_pos"] = last_15m_close_pos(m15, int(d["ts"].iloc[-1]))
    out.update(flat_stats("coin", stats))
    out.update(flat_stats("btc", btc["tf"]))
    try:
        out.update(resistance_info(symbol, d, d4))
    except Exception as exc:
        log.warning("RESISTANCE %s: %s", symbol, exc)
    try:
        out.update(squeeze_info(symbol, d, out["funding_rate"]))
    except Exception as exc:  # the rest of the details must survive
        log.warning("SQUEEZE %s: %s", symbol, exc)
    out.update(context_info(symbol, d, d4))
    out.update(flow_info(symbol, int(d["ts"].iloc[-1])))
    try:
        out.update(zone_info(symbol, d))
    except Exception as exc:
        log.warning("ZONES %s: %s", symbol, exc)
    return out, stats


def red_arrow(df, h_smooth=8.0, mult=3.0):
    """ARROW_SHORT of detect_live_arrow() for the last closed candle."""
    src = df["close"].to_numpy(dtype=float)[-500:][::-1]  # newest first
    n = len(src)
    idx = np.arange(n, dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * h_smooth * h_smooth))
    y = (k @ src) / k.sum(axis=1)
    sae = float(np.abs(src - y).sum()) / (n - 1) * mult
    return bool(src[0] > y[0] + sae and src[1] < y[0] + sae)


def short_scalp_signal(df):
    """Logic 2 only: red arrow + body>=1ATR + close_pos>=0.8 + prev_body<=0.9ATR."""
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
    return df[COLUMNS + [c for c in df.columns if c not in COLUMNS]].astype(object)  # old columns are kept


def save_log(df):
    if not df.empty:
        cutoff = (time.time() - RETENTION_DAYS * 86400) * 1000
        df = df[pd.to_numeric(df["candle_ts"], errors="coerce") >= cutoff]
    os.makedirs(os.path.dirname(LOG_FILE) or ".", exist_ok=True)
    df.to_csv(LOG_FILE + ".tmp", index=False)
    os.replace(LOG_FILE + ".tmp", LOG_FILE)


def update_results(df, now_ms):
    """Fill 15m / 1h / 4h / 24h results from 15m candles. Percent of signal price; a short wins when r < 0.
    mfe = best move for the short (price fall), mae = worst move against it (price rise)."""
    cache = {}
    horizons = (("15m", 1), ("1h", 4), ("4h", 16), ("24h", 96))  # number of 15m candles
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
                    # minutes after entry (15m steps) of the best (lowest) and worst (highest) price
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
    """How big a move against the short can be (not its direction). Information only.
    Share of backtest signals (60 days) that went more than 5% against within 4h: LOW 9, MED 24, HIGH 50."""
    chg = None if chg_24h == "" or pd.isna(chg_24h) else float(chg_24h)
    if atr_pct >= 3 or (chg is not None and chg >= 25):
        return "HIGH"
    if atr_pct >= 2 or (chg is not None and chg >= 10):
        return "MED"
    return "?" if chg is None else "LOW"


RISK_TEXT = {"LOW": "🟢 <b>ریسک: کم</b>\nاحتمال رشد بیش از 5% در ۴ ساعت: حدود 9%",
             "MED": "🟡 <b>ریسک: متوسط</b>\nاحتمال رشد بیش از 5% در ۴ ساعت: حدود 24%",
             "HIGH": "🔴 <b>ریسک: زیاد</b>\nاحتمال رشد بیش از 5% در ۴ ساعت: حدود 50%",
             "?": "⚪ <b>ریسک: نامشخص</b>"}


RISK_SHORT = {"LOW": "🟢 ریسک کم", "MED": "🟡 ریسک متوسط", "HIGH": "🔴 ریسک زیاد", "?": "⚪ ریسک نامشخص"}
ENTRY_ABOVE_PCT = 2  # "better entry" line: a sell order this far above the signal price


def resistance_line(details):
    if "res_status" not in details:
        return "🚧 مقاومت: نامشخص"
    if details.get("res_valid"):
        return (f"🚧 مقاومت: از <code>{fmt(float(details['res_price']))}</code> "
                f"تا <code>{fmt(float(details['res_top']))}</code>")
    broken = details.get("res_broken_low", "") != ""
    return "🚧 مقاومت: شکسته شده" if broken else "🚧 مقاومت: معتبر ندارد"


def signals_last_24h(df, symbol, candle_ts):
    """How many signals this coin already had in the 24 hours before this one."""
    ts = pd.to_numeric(df.loc[df["symbol"] == symbol, "candle_ts"], errors="coerce")
    return int(((ts < candle_ts) & (ts >= candle_ts - 24 * H1)).sum())


def send(text):
    """Send to the bot chat and the private channel. Returns "sent", "partial" or "failed"."""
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


def confirm_signals(df, candle_ts):
    """Watch every signal for CONFIRM_CANDLES candles and send one second message at the first weakness,
    checked from the 2nd candle on, any of:
    break: a red candle closing below the previous candle's low;
    engulf: a red candle closing at or below the open of the green candle before it;
    sweep: price went CONFIRM_RISE_PCT above the signal price and closed back below it.
    Only signals that were sent are watched. Information only; signals are not changed."""
    if df.empty:
        return df
    age = (candle_ts - pd.to_numeric(df["candle_ts"], errors="coerce")) / H1  # candles closed after the signal
    due = df[(age >= 2) & (age <= CONFIRM_CANDLES) & (pd.to_numeric(df["confirm"], errors="coerce") != 1)
             & ~df["delivery"].isin(["held", "failed"])]  # only signals whose first message reached Telegram
    hits = []
    for idx, row in due.iterrows():
        try:
            start = int(float(row["candle_ts"]))
            n = int((candle_ts - start) // H1)
            d = candles(row["symbol"], "1H", CONFIRM_CANDLES + 2)
            after = None if d is None else d[(d["ts"] > start) & (d["ts"] <= candle_ts)].reset_index(drop=True)
            if after is None or len(after) != n:
                continue
            price = float(row["signal_price"])
            prev, cur = after.iloc[-2], after.iloc[-1]
            close, high = float(cur["close"]), float(after["high"].max())
            red = close < cur["open"]
            signs = {"confirm_break": red and close < prev["low"],
                     "confirm_engulf": red and prev["close"] > prev["open"] and close <= prev["open"],
                     "confirm_sweep": high > price * (1 + CONFIRM_RISE_PCT / 100) and close < price}
            ok = any(signs.values())
            df.at[idx, "confirm"] = int(ok)
            if ok:
                for key, value in signs.items():
                    df.at[idx, key] = int(value)
                df.at[idx, "confirm_price"], df.at[idx, "confirm_candle"] = close, n
                hits.append((idx, row["symbol"], price, close, high, n, signs))
        except Exception as exc:  # the scan must go on
            log.warning("CONFIRM %s: %s", row["symbol"], exc)
    log.info("SHORT_SCALP_DIR | watched=%s | confirmed=%s", len(due), len(hits))
    if not hits:
        return df
    if not CONFIRM_SEND:
        for idx, *_ in hits:
            df.at[idx, "confirm_delivery"] = "off"
        return df
    clock = time.strftime("%H:%M", time.gmtime((candle_ts + H1) / 1000 + 3.5 * 3600))
    if 0 < BATCH_MAX < len(hits):
        send(f"✅ <b>تأیید ریزش</b>: {len(hits)} سیگنال با هم\n"
             f"ارسال جداگانه انجام نشد (در لاگ ثبت شدند)\n🕐 {clock} تهران")
        for idx, *_ in hits:
            df.at[idx, "confirm_delivery"] = "held"
        return df
    for idx, symbol, price, close, high, n, signs in hits:
        name = escape(symbol.replace("-USDT-SWAP", ""))
        df.at[idx, "confirm_delivery"] = send(
            f"✅ <b>تأیید ریزش  |  #{name}</b>\n"
            f"📍 قیمت: <code>{fmt(close)}</code>\n"
            f"🛑 حد ضرر: <code>{fmt(close * (1 + STOP_PCT / 100))}</code>")
        time.sleep(1.1)
    return df


# ---------------------------------------------------------------- experimental LONG (bounce from a blue box)
# Separate from the short signal: own log, own message. 4H data is logged only, never a condition.
LONG_LOG = os.getenv("LONG_LOG", "long_log.csv")  # the workflow already commits this file
LONG_SEND = os.getenv("SCALP_LONG_SEND", "1") == "1"
LONG_DROP_ATR = 4.0     # the fall before the bounce: high -> low at least this many ATR (rejects flat ranges)
LONG_DROP_BARS = 48     # the high of that fall is searched in this many candles
LONG_LOW_BARS = 8       # the low of that fall is among the last candles
LONG_BODY_ATR = 1.0     # strong green candle: body in ATR ...
LONG_CLOSE_POS = 0.7    # ... closing in the top of its range
LONG_RECENT = 3         # the strong candle and the Ichi turn are within this many candles
LONG_MAX_BACK = 0.6     # late entry: price already took back more than this part of the fall
LONG_BOX_ATR = 0.25     # the low counts as touching a blue box within this distance
LONG_RED_ATR = 0.5      # no signal inside a red box or closer than this below it
LONG_STOP_ATR = 0.2     # stop this far below the blue box / the low
LONG_GAP_HOURS = 12     # one long per coin in this time


def long_candidate(d):
    """Cheap conditions on the 1H candles: a real fall, a strong green candle and the Ichi turn up."""
    if len(d) < 100:
        return None
    o, h, l, c = (d[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close"))
    pc = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    atr = float(pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])
    if not atr > 0:
        return None
    n = len(d)
    low_at = n - LONG_LOW_BARS + int(np.argmin(l[-LONG_LOW_BARS:]))
    start = max(0, low_at - LONG_DROP_BARS)
    high_at = start + int(np.argmax(h[start:low_at + 1]))
    low, high = float(l[low_at]), float(h[high_at])
    drop = (high - low) / atr
    back = (c[-1] - low) / (high - low) if high > low else 1.0
    if high_at >= low_at or drop < LONG_DROP_ATR or back > LONG_MAX_BACK:
        return None
    strong = [i for i in range(max(low_at, n - LONG_RECENT), n)
              if c[i] - o[i] >= LONG_BODY_ATR * atr and h[i] > l[i] and (c[i] - l[i]) / (h[i] - l[i]) >= LONG_CLOSE_POS]
    if not strong:
        return None
    diff = superichi_line(d, 3, 1.0) - superichi_line(d, 5, 2.0)
    turns = [i for i in range(n - LONG_RECENT, n) if diff[i - 1] <= 0 < diff[i]]
    if not (diff[-1] > 0 and turns):
        return None
    if strong[-1] != n - 1 and turns[-1] != n - 1:  # one of the two happened on this candle
        return None
    return {"atr": atr, "low": low, "drop_atr": drop, "back_part": float(back),
            "bars_from_low": n - 1 - low_at, "body_atr": float((c[strong[-1]] - o[strong[-1]]) / atr)}


def frame_4h(hist, candle_ts):
    """Closed 4H candles built from the 1H history."""
    step = 4 * H1
    g = hist.groupby(hist["ts"] // step * step)
    out = g.agg(open=("open", "first"), high=("high", "max"), low=("low", "min"), close=("close", "last"))
    return out[out.index + step <= candle_ts + H1].reset_index()


def long_check(symbol, d, cand, candle_ts):
    """Blue box under the low (required) and no red box at the price. Returns the log row details or None."""
    hist = long_history(symbol)
    if hist is None:
        return None
    hist = hist[hist["ts"] <= candle_ts].reset_index(drop=True)
    price, low, atr = float(d["close"].iloc[-1]), cand["low"], cand["atr"]
    bear, bull = structure_boxes(hist)
    pad = LONG_BOX_ATR * atr
    touched = [b for b in bull if b[0] - pad <= low <= b[1] + pad]
    if not touched:
        return None
    red = nearest_zone(bear, price, True)
    if red and red[0] - price < LONG_RED_ATR * atr:
        return None
    box_low, box_high = min(b[0] for b in touched), max(b[1] for b in touched)
    stop = min(box_low, low) - LONG_STOP_ATR * atr
    if not 0 < stop < price:
        return None
    pct = lambda v: round((v / price - 1) * 100, 3)
    out = {"stop_price": float(f"{stop:.6g}"), "stop_pct": pct(stop), "box_low": box_low, "box_high": box_high,
           "red_dist_pct": pct(red[0]) if red else "", "atr_pct": round(atr / price * 100, 3),
           "drop_atr": round(cand["drop_atr"], 2), "back_part": round(cand["back_part"], 2),
           "bars_from_low": cand["bars_from_low"], "body_atr": round(cand["body_atr"], 2)}
    try:  # 4H: information only
        h4 = frame_4h(hist, candle_ts)
        if len(h4) >= 30:
            diff = superichi_line(h4, 3, 1.0) - superichi_line(h4, 5, 2.0)
            bear4, bull4 = structure_boxes(h4)
            res4, sup4 = nearest_zone(bear4, price, True), nearest_zone(bull4, price, False)
            out.update(h4_up=int(diff[-1] > 0),
                       h4_res_dist_pct=max(0.0, pct(res4[0])) if res4 else "",
                       h4_sup_dist_pct=min(0.0, pct(sup4[1])) if sup4 else "",
                       h4_on_support=int(any(a - pad <= low <= b + pad for a, b in bull4)))
    except Exception as exc:
        log.warning("LONG 4H %s: %s", symbol, exc)
    return out


def load_long_log():
    if not os.path.exists(LONG_LOG):
        return pd.DataFrame(columns=["candle_ts", "symbol", "status"])
    return pd.read_csv(LONG_LOG).astype(object)


def save_long_log(df):
    if not df.empty:
        cutoff = (time.time() - RETENTION_DAYS * 86400) * 1000
        df = df[pd.to_numeric(df["candle_ts"], errors="coerce") >= cutoff]
    df.to_csv(LONG_LOG + ".tmp", index=False)
    os.replace(LONG_LOG + ".tmp", LONG_LOG)


def update_long_results(now_ms):
    """Percent of signal price; a long wins when r > 0. mfe = best rise, mae = deepest fall, stop_hit_* = stop touched."""
    df = load_long_log()
    if df.empty:
        return
    for idx, row in df[df["status"] == "pending"].iterrows():
        entry = int(float(row["candle_ts"])) + H1
        if now_ms < entry + 4 * M15:
            continue
        data = candles(row["symbol"], "15m", 300)
        time.sleep(0.1)
        after = data[data["ts"] >= entry] if data is not None else None
        if after is not None and len(after) and int(after["ts"].iloc[0]) == entry:
            base, stop = float(row["signal_price"]), float(row["stop_price"])
            pct = lambda v: round((float(v) / base - 1) * 100, 3)
            for name, n in (("1h", 4), ("4h", 16), ("24h", 96)):
                win = after[after["ts"] < entry + n * M15]
                if now_ms < entry + n * M15 or len(win) < n:
                    continue
                df.at[idx, "r" + name] = pct(win["close"].iloc[-1])
                df.at[idx, "mfe_" + name] = max(0.0, pct(win["high"].max()))
                df.at[idx, "mae_" + name] = max(0.0, -pct(win["low"].min()))
                df.at[idx, "stop_hit_" + name] = int(win["low"].min() <= stop)
                if name == "24h":
                    df.at[idx, "status"] = "done"
        if df.at[idx, "status"] == "pending" and now_ms > entry + 72 * H1:
            df.at[idx, "status"] = "expired"
    save_long_log(df)


def run_longs(candidates, candle_ts):
    """Check the boxes of the candidates, send the short message and log."""
    df = load_long_log()
    recent = df[pd.to_numeric(df["candle_ts"], errors="coerce") > candle_ts - LONG_GAP_HOURS * H1]
    done = set(recent["symbol"])
    found = []
    for x in candidates:
        if x["symbol"] in done:
            continue
        try:
            details = long_check(x["symbol"], x["d"], x["cand"], candle_ts)
        except Exception as exc:
            log.warning("LONG %s: %s", x["symbol"], exc)
            continue
        if details:
            found.append(dict(symbol=x["symbol"], signal_price=float(x["d"]["close"].iloc[-1]),
                              turnover_24h=x["turnover"], **details))
    log.info("LONG | candidates=%s | signals=%s", len(candidates), len(found))
    if not found:
        return
    found.sort(key=lambda r: r["turnover_24h"], reverse=True)
    held = 0 < BATCH_MAX < len(found)
    if held and LONG_SEND:
        send(f"🟢 <b>LONG</b>: {len(found)} سیگنال همزمان (فقط در لاگ)")
    signal_time = (candle_ts + H1) / 1000
    for row in found:
        name = escape(row["symbol"].replace("-USDT-SWAP", ""))
        if held:
            row["delivery"] = "held"
        elif LONG_SEND:
            row["delivery"] = send(f"🟢 <b>LONG  |  #{name}</b>\n🛑 حد ضرر: <code>{fmt(row['stop_price'])}</code>")
            time.sleep(1.1)
        else:
            row["delivery"] = "off"
        row.update(candle_ts=candle_ts, time_utc=time.strftime("%Y-%m-%d %H:%M", time.gmtime(signal_time)),
                   status="pending")
    new = pd.DataFrame(found).astype(object)
    save_long_log(new if df.empty else pd.concat([df, new], ignore_index=True))


def safe_longs(candidates, candle_ts):
    try:
        run_longs(candidates, candle_ts)
    except Exception as exc:  # the long part must never break the short scanner
        log.warning("LONG failed: %s", exc)


def main():
    now_ms = int(time.time() * 1000)
    if now_ms % H1 < 40_000:  # wait for OKX to close candle
        time.sleep((40_000 - now_ms % H1) / 1000)
        now_ms = int(time.time() * 1000)
    candle_ts = now_ms // H1 * H1 - H1

    df = update_results(load_log(), now_ms)
    df = confirm_signals(df, candle_ts)
    save_log(df)
    try:
        update_long_results(now_ms)
    except Exception as exc:
        log.warning("LONG results: %s", exc)

    if (pd.to_numeric(df["candle_ts"], errors="coerce") == candle_ts).any():
        log.info("SHORT_SCALP_DIR | this candle was already reported")
        return

    btc = btc_info()
    state = btc["state"]
    log.info("BTC state: %s", state)

    if not CHANNEL_ID:
        log.warning("TELEGRAM_CHANNEL_ID is not set: sending to the bot only")
    coins = universe()
    moves = []  # last closed candle of every checked coin: up or not (market breadth)

    longs = []

    def check(item):
        sym, price, turnover = item
        try:
            d = candles(sym, "1H", 300)
            if d is None or len(d) < 30 or int(d["ts"].iloc[-1]) != candle_ts:
                return []
            if sym not in STOCKS:  # market breadth stays crypto only
                moves.append(float(d["close"].iloc[-1]) > float(d["open"].iloc[-1]))
            try:
                cand = long_candidate(d)
                if cand:
                    longs.append({"symbol": sym, "d": d, "cand": cand, "turnover": round(turnover)})
            except Exception as exc:
                log.warning("LONG CHECK %s: %s", sym, exc)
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
    log.info("SHORT_SCALP_DIR | checked=%s (stocks=%s) | listed=%s", len(coins), len(STOCKS), len(found))
    if not found:
        safe_longs(longs, candle_ts)
        return

    last = {t.get("instId"): float(t.get("last") or 0) for t in get("/api/v5/market/tickers", {"instType": "SWAP"})}
    for x in found:
        x["price_at_send"] = last.get(x["symbol"]) or x["price_at_send"]

    signal_time = (candle_ts + H1) / 1000
    utc = time.strftime("%Y-%m-%d %H:%M", time.gmtime(signal_time))
    tehran = time.gmtime(signal_time + 3.5 * 3600)
    market_up = round(100 * sum(moves) / len(moves), 1) if moves else ""
    held = 0 < BATCH_MAX < len(found)  # the whole market moving together: log all, send one summary
    if held:
        send(f"⚠️ <b>رشد همزمان بازار</b>: {len(found)} سیگنال\n"
             f"ارسال جداگانه انجام نشد (همه در لاگ ثبت می‌شوند)\n"
             f"🕐 {time.strftime('%H:%M', tehran)} تهران")
    rows = []
    for x in found:
        name = escape(x["symbol"].replace("-USDT-SWAP", ""))
        d, sig = x.pop("_d"), x.pop("_sig")
        try:
            details, _ = signal_details(x["symbol"], d, sig, btc)
        except Exception as exc:  # information must never block a signal
            log.warning("DETAILS %s: %s", x["symbol"], exc)
            details = {}
        chg = details.get("chg_24h", "")
        asset = "Stock" if x["symbol"] in STOCKS else "Crypto"
        risk = risk_level(x["atr_pct"], chg)
        third = signals_last_24h(df, x["symbol"], candle_ts) >= 2
        big = x["turnover_24h"] > BIG_VOLUME
        plan = trade_plan(details, x["signal_price"])
        weak = details.get("close_pos3", "")
        star = "" if weak == "" else int(weak <= STAR_CLOSE_POS)
        details.update(star=star)
        pos15 = details.get("m15_close_pos", "")
        back = pos15 != "" and pos15 < M15_CLOSE_POS  # the last 15m gave some of the rise back
        stars = 0 if star != 1 else 2 if back else 1
        details.update(risk=risk, third_signal=int(third), big_volume=int(big), **plan)
        entry = x["signal_price"] * (1 + ENTRY_ABOVE_PCT / 100)
        delivery = "held" if held else send(
            f"🔻 <b>SHORT  |  #{name}</b>{'  ·  📊 Stock' if asset == 'Stock' else ''}{'  ' + '⭐' * stars if stars else ''}\n"
            f"{RISK_SHORT[risk]}\n"
            f"💰 قیمت: <code>{fmt(x['signal_price'])}</code>\n"
            f"🛑 حد ضرر: <code>{fmt(x['signal_price'] * (1 + STOP_PCT / 100))}</code>\n"
            f"🎯 ورود بهتر: <code>{fmt(entry)}</code> ({ENTRY_ABOVE_PCT}% بالاتر)\n"
            f"🛑 حد ضرر ورود بهتر: <code>{fmt(entry * (1 + STOP_PCT / 100))}</code>\n"
            f"{resistance_line(details)}\n"
            f"🕐 {time.strftime('%H:%M', tehran)}")
        try:
            details.update(previous_signals(df, x["symbol"], candle_ts))
            details["send_delay_min"] = round((time.time() - signal_time) / 60, 1)
        except Exception as exc:
            log.warning("CONTEXT history %s: %s", x["symbol"], exc)
        rows.append(dict(x, **details, delivery=delivery, asset=asset, time_utc=utc, candle_ts=candle_ts,
                         btc_state=state, status="pending", hour_tehran=tehran.tm_hour,
                         weekday=time.strftime("%a", tehran), market_up_pct=market_up, n_signals=len(found)))
        if not held:
            time.sleep(1.1)

    new = pd.DataFrame(rows).reindex(columns=list(dict.fromkeys(list(df.columns) + COLUMNS))).astype(object)
    save_log(new if df.empty else pd.concat([df, new], ignore_index=True))
    safe_longs(longs, candle_ts)


if __name__ == "__main__":
    main()
