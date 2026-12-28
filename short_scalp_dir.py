"""Standalone 1H SHORT_SCALP_DIR scanner (independent from scanner.py).
Only Logic 2 is kept: red arrow + strong body + close in top 20% + calm previous body.
Sends direction + nearest bearish order block (no entry/SL/TP).
Everything else (momentum, BTC, funding, squeeze risk, results up to 24h) is information only:
none of it filters a signal.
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
LONG_ENABLED = os.getenv("LONG_ENABLED", "1") == "1"        # long events (all are logged)
LONG_LOG = os.getenv("LONG_LOG", "long_log.csv")
LONG_RETENTION_DAYS = int(os.getenv("LONG_RETENTION_DAYS", "21"))  # many rows per day
LONG_WARN_HOURS = float(os.getenv("LONG_WARN_HOURS", "6"))  # warn on a short after a recent good long
LONG_SEND = os.getenv("LONG_SEND", "1") == "1"               # "good" longs to the BOT only (test), never the channel
LONG_EVENTS = []   # filled during the scan
LONG_MARKET = {}   # BTC / breadth of the current scan

UNIVERSE = int(os.getenv("SCALP_UNIVERSE", "0"))          # 0 = all coins
MAX_PER_SCAN = int(os.getenv("SCALP_MAX_PER_SCAN", "0"))  # 0 = no limit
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
COLUMNS += ["asset"]
# extra analysis columns (log only)
COLUMNS += ["sup_price", "sup_dist_pct", "sup_touches", "sup_score", "sup_source",
            "chg_3d", "chg_7d", "dist_high7d", "dist_low7d", "ema200_1h_pct", "ema200_4h_pct",
            "oi_chg_1h", "taker_buy_sell", "listing_age_days", "prev_signals_7d", "hours_since_prev",
            "send_delay_min", "ichi_up", "ichi_bull_bars", "ichi_bear_bars", "green_arrow_bars",
            "t_mfe_4h_min", "t_mae_4h_min", "t_mfe_24h_min", "t_mae_24h_min"]
COLUMNS += ["zone_res_low", "zone_res_high", "zone_res_dist_pct", "zone_sup_low", "zone_sup_high",
            "zone_sup_dist_pct", "zone_bars", "arrow_w4"]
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


def important_resistance(d1, d4, daily):
    """Nearest important resistance above the signal close. Information only.

    Sources within 0.5 ATR(1H) of each other form one zone. score = weight of the biggest source
    + extra touches + 1 if different sources agree. A lone 1H swing high (score 1) is ignored.
    """
    price = float(d1["close"].iloc[-1])
    prev = d1["close"].shift(1)
    tr = pd.concat([d1["high"] - d1["low"], (d1["high"] - prev).abs(), (d1["low"] - prev).abs()], axis=1).max(axis=1)
    atr = float(tr.ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])
    items = [(v, v, 1, "1H high") for v in swing_highs(d1)] + [(v, v, 2, "4H high") for v in swing_highs(d4)]
    if daily is not None and len(daily):
        items.append((float(daily["high"].iloc[-1]),) * 2 + (2, "Prev day high"))
        if len(daily) >= 7:
            items.append((float(daily["high"].iloc[-7:].max()),) * 2 + (3, "7d high"))
    for df, weight, name in ((d4, 2, "4H OB"), (daily, 3, "1D OB")):
        ob = bearish_order_block(df) if df is not None and len(df) > 12 else None
        if ob:
            items.append((ob[0], ob[1], weight, name))
    items = sorted(x for x in items if x[1] > price)  # (low, high, weight, name)
    zones = []
    for item in items:
        if zones and item[0] - zones[-1][0][0] <= 0.5 * atr:
            zones[-1].append(item)
        else:
            zones.append([item])
    for zone in zones:
        names = [x[3] for x in zone]
        touches = max(1, names.count("1H high"), names.count("4H high"))  # same peak is not counted twice
        score = max(x[2] for x in zone) + touches - 1 + (len(set(names)) > 1)
        if score >= 2:
            sources = [x[3] for x in sorted(zone, key=lambda x: -x[2])]
            return {"low": zone[0][0], "top": max(x[1] for x in zone), "touches": touches, "score": int(score),
                    "strength": "Strong" if score >= 4 else "Medium",
                    "source": " + ".join(list(dict.fromkeys(sources))[:2])}
    return None


def resistance_info(symbol, d, d4):
    daily = candles(symbol, "1Dutc", 100)
    if daily is not None:  # a day that contains the signal candle would report its own wick as resistance
        daily = daily[daily["ts"] + 24 * H1 <= int(d["ts"].iloc[-1])].reset_index(drop=True)
    res = important_resistance(d, d4, daily)
    if not res:
        return {"res_strength": "none"}
    return {"res_price": res["low"], "res_top": res["top"],
            "res_dist_pct": round((res["low"] / float(d["close"].iloc[-1]) - 1) * 100, 3),
            "res_touches": res["touches"], "res_score": res["score"],
            "res_strength": res["strength"], "res_source": res["source"]}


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


def zone_info(symbol, d):
    """Indicator zones and the width-4 arrow. Information only."""
    out = {"arrow_w4": int(red_arrow(d, mult=4.0))}  # the chart uses channel width 4, the signal uses 3
    hist = long_history(symbol)
    if hist is None:
        return out
    hist = hist[hist["ts"] <= int(d["ts"].iloc[-1])].reset_index(drop=True)
    price = float(d["close"].iloc[-1])
    bear, bull = structure_boxes(hist)
    out["zone_bars"] = len(hist)
    for key, zone in (("res", nearest_zone(bear, price, True)), ("sup", nearest_zone(bull, price, False))):
        if zone:
            edge = zone[0] if key == "res" else zone[1]
            out.update({f"zone_{key}_low": zone[0], f"zone_{key}_high": zone[1],
                        f"zone_{key}_dist_pct": round((edge / price - 1) * 100, 3)})
    return out


def zone_text(details, price):
    if details.get("zone_bars", "") == "":
        return "?"
    low, high = details.get("zone_res_low", ""), details.get("zone_res_high", "")
    if low == "":
        return "none"
    if price < low:
        where = f"{(low / price - 1) * 100:+.1f}%"
    elif price <= high:
        where = f"inside, top {(high / price - 1) * 100:+.1f}%"
    else:
        where = "broken"
    return f"<code>{fmt(low)}</code> – <code>{fmt(high)}</code> ({where})"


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


def signal_details(symbol, d, sig, btc):
    """Extra columns for one signal. Information only, never a filter."""
    c = float(d["close"].iloc[-1])
    last = d.iloc[-1]
    d4 = candles(symbol, "4H", 300)  # long history for resistance levels
    stats = {"15m": tf_stats(candles(symbol, "15m", 100)), "1H": tf_stats(d),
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


def long_warning(symbol, candle_ts, price):
    """One warning line if this coin was logged as a "good" long in the last LONG_WARN_HOURS.
    Information only: it never changes or blocks the short signal."""
    try:
        if not os.path.exists(LONG_LOG):
            return ""
        d = pd.read_csv(LONG_LOG, usecols=["candle_ts", "symbol", "signal_price", "good"])
        d = d[(d["symbol"] == symbol) & (d["good"] == 1)]
        d = d[(d["candle_ts"] < candle_ts) & (d["candle_ts"] >= candle_ts - LONG_WARN_HOURS * H1)]
        if d.empty:
            return ""
        row = d.sort_values("candle_ts").iloc[0]  # the first one: where the move started
        hours = round((candle_ts - row["candle_ts"]) / H1)
        move = (price / float(row["signal_price"]) - 1) * 100
        return f"⚠️ <b>Good LONG {hours}h ago</b> at <code>{fmt(float(row['signal_price']))}</code> ({move:+.1f}% since)\n"
    except Exception as exc:  # a warning must never block a signal
        log.warning("LONG WARNING %s: %s", symbol, exc)
        return ""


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


def main():
    now_ms = int(time.time() * 1000)
    if now_ms % H1 < 40_000:  # wait for OKX to close candle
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
    log.info("BTC state: %s", state)

    if not CHANNEL_ID:
        log.warning("TELEGRAM_CHANNEL_ID is not set: sending to the bot only")
    coins = universe()
    moves = []  # last closed candle of every checked coin: up or not (market breadth)

    def check(item):
        sym, price, turnover = item
        try:
            d = candles(sym, "1H", 300)
            if d is None or len(d) < 30 or int(d["ts"].iloc[-1]) != candle_ts:
                return []
            if sym not in STOCKS:  # market breadth stays crypto only
                moves.append(float(d["close"].iloc[-1]) > float(d["open"].iloc[-1]))
            long_check(sym, d, turnover)  # log only, cannot affect the short signal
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

    LONG_MARKET.update(candle_ts=candle_ts, btc_state=state, btc_chg_4h=btc["chg4"], btc_chg_24h=btc["chg24"])
    with ThreadPoolExecutor(max_workers=5) as pool:
        found = [x for hits in pool.map(check, coins) for x in hits]

    found = sorted(found, key=lambda x: x["turnover_24h"], reverse=True)[:MAX_PER_SCAN or None]
    log.info("SHORT_SCALP_DIR | checked=%s (stocks=%s) | listed=%s", len(coins), len(STOCKS), len(found))
    LONG_MARKET["market_up_pct"] = round(100 * sum(moves) / len(moves), 1) if moves else ""
    if not found:
        return

    last = {t.get("instId"): float(t.get("last") or 0) for t in get("/api/v5/market/tickers", {"instType": "SWAP"})}
    for x in found:
        x["price_at_send"] = last.get(x["symbol"]) or x["price_at_send"]

    signal_time = (candle_ts + H1) / 1000
    utc = time.strftime("%Y-%m-%d %H:%M", time.gmtime(signal_time))
    tehran = time.gmtime(signal_time + 3.5 * 3600)
    market_up = round(100 * sum(moves) / len(moves), 1) if moves else ""
    LONG_MARKET["market_up_pct"] = market_up
    rows = []
    for x in found:
        name = escape(x["symbol"].replace("-USDT-SWAP", ""))
        price = x["price_at_send"]
        d, sig = x.pop("_d"), x.pop("_sig")
        try:
            details, stats = signal_details(x["symbol"], d, sig, btc)
        except Exception as exc:  # information must never block a signal
            log.warning("DETAILS %s: %s", x["symbol"], exc)
            details, stats = {}, {}
        low, high = details.get("ob_low", ""), details.get("ob_high", "")
        if low == "":
            ob_text = "none" if details else "?"
        else:
            where = "inside" if low <= price <= high else f"{(low / price - 1) * 100:+.1f}%"
            ob_text = f"<code>{fmt(low)}</code> – <code>{fmt(high)}</code> ({where})"
        chg = details.get("chg_24h", "")
        asset = "Stock" if x["symbol"] in STOCKS else "Crypto"
        delivery = send(
            f"🔻 <b>SHORT</b>  |  <b>#{name}</b>{'  ·  📊 Stock' if asset == 'Stock' else ''}\n"
            f"━━━━━━━━━━━━━━\n"
            f"{long_warning(x['symbol'], candle_ts, price)}"
            f"💰 Signal:  <code>{fmt(x['signal_price'])}</code>\n"
            f"💵 Now:     <code>{fmt(price)}</code> ({(price / x['signal_price'] - 1) * 100:+.1f}%)\n"
            f"🧱 Bear OB: {ob_text}\n"
            f"🚧 Resist:  {zone_text(details, price)}\n"
            f"🕐 Time:    {time.strftime('%H:%M', tehran)} (Tehran)\n\n"
            f"₿ <b>BTC: {state}</b>\n{dots(btc['tf'])}\n\n"
            f"⚡ <b>Coin momentum</b>\n{dots(stats)}\n"
            f"📈 24h: {'?' if chg == '' else f'{chg:+.1f}%'}\n\n"
            f"{squeeze_text(details)}")
        try:
            details.update(previous_signals(df, x["symbol"], candle_ts))
            details["send_delay_min"] = round((time.time() - signal_time) / 60, 1)
        except Exception as exc:
            log.warning("CONTEXT history %s: %s", x["symbol"], exc)
        rows.append(dict(x, **details, delivery=delivery, asset=asset, time_utc=utc, candle_ts=candle_ts,
                         btc_state=state, status="pending", hour_tehran=tehran.tm_hour,
                         weekday=time.strftime("%a", tehran), market_up_pct=market_up, n_signals=len(found)))
        time.sleep(1.1)

    new = pd.DataFrame(rows).reindex(columns=list(dict.fromkeys(list(df.columns) + COLUMNS))).astype(object)
    save_log(new if df.empty else pd.concat([df, new], ignore_index=True))


# ---------------- LONG events (log only) ----------------
LONG_COLUMNS = ["time_utc", "candle_ts", "symbol", "asset", "signal_price", "good", "why_not",
                "ichi_bull", "arrow_w3", "arrow_w4", "green_arrow_bars", "higher_low", "range48_pos",
                "atr_pct", "body_atr", "close_pos", "rvol", "rsi", "chg_4h", "chg_24h", "chg_7d",
                "ema50_1h_pct", "ema200_1h_pct", "trend4h_up", "turnover_24h", "listing_age_days",
                "res_low", "res_high", "res_dist_pct", "sup_high", "sup_dist_pct", "zone_bars",
                "btc_state", "btc_chg_4h", "btc_chg_24h", "market_up_pct", "n_events",
                "status", "r1h", "r4h", "r24h", "mfe_4h", "mae_4h", "mfe_24h", "mae_24h",
                "t_mfe_24h_min", "t_mae_24h_min"]


def live_green_arrow(close, mult=3.0):
    """ARROW_LONG for the last candle of `close`, using only what was known then."""
    src = close[-500:][::-1]
    if len(src) < 250:
        return False
    idx = np.arange(len(src), dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * 8.0 * 8.0))
    y = (k @ src) / k.sum(axis=1)
    sae = float(np.abs(src - y).sum()) / (len(src) - 1) * mult
    return bool(src[0] < y[0] - sae and src[1] > y[0] - sae)


def long_check(sym, d, turnover):
    """Remember a coin whose last closed 1H candle has an Ichi Bull (3/5) or a live green arrow."""
    if not LONG_ENABLED or len(d) < 120:
        return
    try:
        fast, slow = superichi_line(d, 3, 1.0), superichi_line(d, 5, 2.0)
        bull = bool(fast[-2] <= slow[-2] and fast[-1] > slow[-1])
        close = d["close"].to_numpy(dtype=float)
        w3, w4 = live_green_arrow(close, 3.0), live_green_arrow(close, 4.0)
        if bull or w3 or w4:
            LONG_EVENTS.append({"symbol": sym, "d": d, "turnover": turnover,
                                "ichi_bull": int(bull), "arrow_w3": int(w3), "arrow_w4": int(w4)})
    except Exception as exc:
        log.warning("LONG CHECK %s: %s", sym, exc)


def long_features(ev):
    """Features of one long event and the experimental "good" flag (see why_not)."""
    d, sym = ev["d"], ev["symbol"]
    o, h, l, c = (d[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close"))
    price, candle_ts = float(c[-1]), int(d["ts"].iloc[-1])
    prev = d["close"].shift(1)
    tr = pd.concat([d["high"] - d["low"], (d["high"] - prev).abs(), (d["low"] - prev).abs()], axis=1).max(axis=1)
    atr = float(tr.ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])
    pct = lambda ref: round((price / float(ref) - 1) * 100, 3)
    low48, high48 = l[-48:].min(), h[-48:].max()
    stats = tf_stats(d)
    h4 = d.groupby(d["ts"] // (4 * H1))["close"].last()
    row = {k: ev[k] for k in ("symbol", "ichi_bull", "arrow_w3", "arrow_w4")}
    row.update(
        asset="Stock" if sym in STOCKS else "Crypto", signal_price=price, turnover_24h=round(ev["turnover"]),
        higher_low=int(l[-6:].min() > l[-24:-6].min()),
        range48_pos=round((price - low48) / (high48 - low48), 3) if high48 > low48 else "",
        atr_pct=round(atr / price * 100, 3),
        body_atr=round((c[-1] - o[-1]) / atr, 3) if atr > 0 else "",
        close_pos=round((c[-1] - l[-1]) / (h[-1] - l[-1]), 3) if h[-1] > l[-1] else "",
        rvol=stats.get("rvol", ""), rsi=stats.get("rsi", ""),
        chg_4h=pct(c[-5]), chg_24h=pct(c[-25]), chg_7d=pct(c[-169]) if len(c) > 168 else "",
        ema50_1h_pct=pct(d["close"].ewm(span=50, adjust=False).mean().iloc[-1]),
        ema200_1h_pct=pct(d["close"].ewm(span=200, adjust=False).mean().iloc[-1]) if len(d) >= 200 else "",
        trend4h_up=int(h4.iloc[-1] > h4.ewm(span=50, adjust=False).mean().iloc[-1]),
    )
    if LIST_TIME.get(sym):
        row["listing_age_days"] = round((candle_ts - int(LIST_TIME[sym])) / 86_400_000, 1)
    for back in range(24):
        if live_green_arrow(c[:len(c) - back], 3.0):
            row["green_arrow_bars"] = back
            break

    why = []
    if not ev["ichi_bull"]:
        why.append("no_ichi")
    if not row["higher_low"]:
        why.append("no_higher_low")
    if row["range48_pos"] == "" or row["range48_pos"] > 0.5:
        why.append("high_in_range")
    if row["atr_pct"] < 0.7:
        why.append("dead_candles")
    hist = d
    if not why:  # long history (old red boxes) only for coins that pass everything else
        longer = long_history(sym)
        if longer is not None:
            hist = longer[longer["ts"] <= candle_ts].reset_index(drop=True)
    bear, bull_boxes = structure_boxes(hist)
    res, sup = nearest_zone(bear, price, True), nearest_zone(bull_boxes, price, False)
    row["zone_bars"] = len(hist)
    if res:
        row.update(res_low=res[0], res_high=res[1], res_dist_pct=pct_to(res[0], price))
        if pct_to(res[0], price) < 2:
            why.append("no_room")
    if sup:
        row.update(sup_high=sup[1], sup_dist_pct=pct_to(sup[1], price))
    row.update(good=int(not why), why_not="|".join(why))
    return row


def pct_to(level, price):
    return round((level / price - 1) * 100, 3)


def load_long():
    if not os.path.exists(LONG_LOG):
        return pd.DataFrame(columns=LONG_COLUMNS)
    df = pd.read_csv(LONG_LOG)
    return df.reindex(columns=list(dict.fromkeys(LONG_COLUMNS + list(df.columns)))).astype(object)


def update_long_results(df, now_ms):
    """1h / 4h / 24h results in percent of the signal price; a long wins when r > 0.
    Candles are requested only when a new horizon is due."""
    cache = {}
    for idx, row in df[df["status"] == "pending"].iterrows():
        entry = int(float(row["candle_ts"])) + H1
        due = [(name, n) for name, n in (("1h", 4), ("4h", 16), ("24h", 96))
               if now_ms >= entry + n * M15 and pd.isna(row["r" + name])]
        if due:
            sym = row["symbol"]
            if sym not in cache:
                cache[sym] = candles(sym, "15m", 300)
                time.sleep(0.1)
            data = cache[sym]
            after = data[data["ts"] >= entry] if data is not None else None
            if after is not None and len(after) and int(after["ts"].iloc[0]) == entry:
                base = float(row["signal_price"])
                for name, n in due:
                    win = after[after["ts"] < entry + n * M15]
                    if len(win) < n:
                        continue
                    df.at[idx, "r" + name] = pct_to(float(win["close"].iloc[-1]), base)
                    if name != "1h":
                        df.at[idx, "mfe_" + name] = max(0.0, pct_to(float(win["high"].max()), base))
                        df.at[idx, "mae_" + name] = max(0.0, -pct_to(float(win["low"].min()), base))
                    if name == "24h":
                        df.at[idx, "t_mfe_24h_min"] = (int(np.argmax(win["high"].to_numpy())) + 1) * 15
                        df.at[idx, "t_mae_24h_min"] = (int(np.argmin(win["low"].to_numpy())) + 1) * 15
                        df.at[idx, "status"] = "done"
        if df.at[idx, "status"] == "pending" and now_ms > entry + 72 * H1:
            df.at[idx, "status"] = "expired"
    return df


def save_long(df):
    if not df.empty:
        cutoff = (time.time() - LONG_RETENTION_DAYS * 86400) * 1000
        df = df[pd.to_numeric(df["candle_ts"], errors="coerce") >= cutoff]
    os.makedirs(os.path.dirname(LONG_LOG) or ".", exist_ok=True)
    df.to_csv(LONG_LOG + ".tmp", index=False)
    os.replace(LONG_LOG + ".tmp", LONG_LOG)


def send_long(rows, candle_ts):
    """Test messages for the "good" longs of this candle. Bot only (TELEGRAM_CHAT_ID), never the channel."""
    good = [r for r in rows if r["good"] == 1]
    if not (LONG_SEND and good and TOKEN and CHAT_ID):
        return
    tehran = time.strftime("%H:%M", time.gmtime((candle_ts + H1) / 1000 + 3.5 * 3600))
    last = {t.get("instId"): float(t.get("last") or 0) for t in get("/api/v5/market/tickers", {"instType": "SWAP"}) or []}
    for r in sorted(good, key=lambda x: x["turnover_24h"], reverse=True):
        signal = float(r["signal_price"])
        price = last.get(r["symbol"]) or signal
        resist = (f"<code>{fmt(r['res_low'])}</code> ({r['res_dist_pct']:+.1f}%)" if r.get("res_low") else "none")
        chg = r.get("chg_24h", "")
        sent = send_to(CHAT_ID,
                       f"🟢 <b>LONG (test)</b>  |  <b>#{escape(r['symbol'].replace('-USDT-SWAP', ''))}</b>\n"
                       f"━━━━━━━━━━━━━━\n"
                       f"💰 Signal:  <code>{fmt(signal)}</code>\n"
                       f"💵 Now:     <code>{fmt(price)}</code> ({(price / signal - 1) * 100:+.1f}%)\n"
                       f"🚧 Resist:  {resist}\n"
                       f"📈 24h: {'?' if chg == '' else f'{chg:+.1f}%'}\n"
                       f"🕐 Time:    {tehran} (Tehran)")
        if not sent:
            log.warning("LONG SEND %s failed", r["symbol"])
        time.sleep(1.1)


def long_step():
    """Runs after the short signals are sent and saved. Only "good" longs go to Telegram (bot only)."""
    df = update_long_results(load_long(), int(time.time() * 1000))
    rows = []
    candle_ts = LONG_MARKET.get("candle_ts")
    if candle_ts and LONG_EVENTS and not (pd.to_numeric(df["candle_ts"], errors="coerce") == candle_ts).any():
        signal_time = (candle_ts + H1) / 1000
        utc = time.strftime("%Y-%m-%d %H:%M", time.gmtime(signal_time))
        market = {k: ("" if v is None else v) for k, v in LONG_MARKET.items() if k != "candle_ts"}
        for ev in LONG_EVENTS:
            try:
                rows.append(dict(long_features(ev), **market, time_utc=utc, candle_ts=candle_ts,
                                 n_events=len(LONG_EVENTS), status="pending"))
            except Exception as exc:
                log.warning("LONG %s: %s", ev["symbol"], exc)
        if rows:
            new = pd.DataFrame(rows).reindex(columns=list(df.columns)).astype(object)
            df = new if df.empty else pd.concat([df, new], ignore_index=True)
            log.info("LONG | events=%s | good=%s", len(rows), sum(r["good"] for r in rows))
    save_long(df)  # the log is written first, so a send problem never loses data
    send_long(rows, candle_ts)


if __name__ == "__main__":
    main()
    if LONG_ENABLED:
        try:
            long_step()
        except Exception as exc:  # the long log must never fail the run (the short log still gets committed)
            log.warning("LONG STEP: %s", exc)
