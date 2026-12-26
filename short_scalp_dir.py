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
LOG_FILE = os.getenv("SCALP_LOG", "scalp_log.csv")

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


def resistance_text(details, price):
    if details.get("res_strength", "") == "":
        return "?"
    if details["res_strength"] == "none":
        return "none"
    low, top, touches = details["res_price"], details["res_top"], details["res_touches"]
    where = f"{(low / price - 1) * 100:+.1f}%" if price < low else "inside" if price <= top else "broken"
    count = f" · {touches} touches" if touches > 1 else ""
    return (f"<code>{fmt(low)}</code> ({where})\n"
            f"      {details['res_source']}{count} · {details['res_strength']}")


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
    oi_chg = ls = ""
    try:
        oi = {int(x[0]): float(x[2]) for x in stat_rows("/api/v5/rubik/stat/contracts/open-interest-history", symbol)
              if int(x[0]) <= close_time}  # OI in coins, so price moves do not inflate it
        if oi:
            now = max(oi)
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
    return {"oi_chg_4h": oi_chg, "ls_ratio": ls, "breakout_24h": breakout, "vol_ratio_20": vol_ratio,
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
        return

    last = {t.get("instId"): float(t.get("last") or 0) for t in get("/api/v5/market/tickers", {"instType": "SWAP"})}
    for x in found:
        x["price_at_send"] = last.get(x["symbol"]) or x["price_at_send"]

    signal_time = (candle_ts + H1) / 1000
    utc = time.strftime("%Y-%m-%d %H:%M", time.gmtime(signal_time))
    tehran = time.gmtime(signal_time + 3.5 * 3600)
    market_up = round(100 * sum(moves) / len(moves), 1) if moves else ""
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
            f"💰 Signal:  <code>{fmt(x['signal_price'])}</code>\n"
            f"💵 Now:     <code>{fmt(price)}</code> ({(price / x['signal_price'] - 1) * 100:+.1f}%)\n"
            f"🧱 Bear OB: {ob_text}\n"
            f"🚧 Resist:  {resistance_text(details, price)}\n"
            f"🕐 Time:    {time.strftime('%H:%M', tehran)} (Tehran)\n\n"
            f"₿ <b>BTC: {state}</b>\n{dots(btc['tf'])}\n\n"
            f"⚡ <b>Coin momentum</b>\n{dots(stats)}\n"
            f"📈 24h: {'?' if chg == '' else f'{chg:+.1f}%'}\n\n"
            f"{squeeze_text(details)}")
        rows.append(dict(x, **details, delivery=delivery, asset=asset, time_utc=utc, candle_ts=candle_ts,
                         btc_state=state, status="pending", hour_tehran=tehran.tm_hour,
                         weekday=time.strftime("%a", tehran), market_up_pct=market_up, n_signals=len(found)))
        time.sleep(1.1)

    new = pd.DataFrame(rows).reindex(columns=list(dict.fromkeys(list(df.columns) + COLUMNS))).astype(object)
    save_log(new if df.empty else pd.concat([df, new], ignore_index=True))


if __name__ == "__main__":
    main()
