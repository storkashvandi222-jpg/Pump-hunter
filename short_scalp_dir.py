"""Standalone 1H DUAL_SCALP_DIR scanner (SHORT_SCALP_DIR + LONG_SCALP_DIR in one script).
Both logics run on the same closed 1H candle without filtering signals by momentum/BTC/funding.
Sends dual-destination Telegram alerts (private chat + channel) and logs both sides to one CSV.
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
LOG_FILE = os.getenv("SCALP_LOG", "dual_scalp_dir_log.csv")

UNIVERSE = int(os.getenv("SCALP_UNIVERSE", "0"))          # 0 = all coins
MAX_PER_SCAN = int(os.getenv("SCALP_MAX_PER_SCAN", "0"))  # 0 = no limit (applied per side or total below)
RETENTION_DAYS = int(os.getenv("SCALP_RETENTION_DAYS", "90"))

EXCLUDED = set("""WTI BRENT OIL CRUDE USOIL UKOIL XTI XBR NATGAS NG GAS LNG AAPL TSLA NVDA MSFT AMZN META
GOOGL GOOG NFLX COIN MSTR AMD INTC ORCL IBM CRM AVGO QCOM MU ADBE CSCO PYPL SHOP UBER ABNB DIS NKE BA JPM
BAC WFC C GS MS V MA XOM CVX PFE MRNA JNJ LLY UNH COST WMT KO PEP MCD SBUX T VZ F GM CAT GE PLTR SNOW PANW
CRWD ARM SMCI DELL SPX SP500 NDX NASDAQ DJI DJIA US30 US500 US100 DAX FTSE NIKKEI HSI""".split())

COLUMNS = [
    "time_utc", "candle_ts", "symbol", "side", "logic", "signal_price", "price_at_send",
    "btc_state", "atr_pct", "turnover_24h", "delivery", "r1h", "high_1h", "low_1h", "status",
    "hour_tehran", "weekday", "body_atr", "close_pos", "prev_body_atr", "wick_atr", "band_dist_atr",
    "chg_24h", "dist_extreme_24h", "ema50_dist_atr", "rs_btc_4h", "rs_btc_24h", "btc_chg_24h",
    "funding_rate", "oi_usd", "market_up_pct", "n_signals",
    "ob_type", "ob_low", "ob_high", "ob_dist_pct", "ob_inside", "ob_touch_1h", "ob_touch_4h", "ob_touch_24h",
    "r15m", "r4h", "r24h", "mfe_4h", "mae_4h", "mfe_24h", "mae_24h", "path_4h",
]
TFS = ("15m", "1H", "4H")
TF_FIELDS = ("chg1", "chg4", "rsi", "rvol", "ema50_up")
COLUMNS += [f"{who}_{tf.lower()}_{f}" for who in ("coin", "btc") for tf in TFS for f in TF_FIELDS]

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


def universe():
    live = {
        i["instId"] for i in get("/api/v5/public/instruments", {"instType": "SWAP"})
        if i.get("settleCcy") == "USDT" and i.get("state") == "live"
        and str(i.get("instCategory", "") or "") not in ("3", "4", "5", "6")
    }
    out = []
    for t in get("/api/v5/market/tickers", {"instType": "SWAP"}):
        sym = t.get("instId", "")
        if not sym or sym not in live or not sym.endswith("-USDT-SWAP") or sym.split("-")[0] in EXCLUDED:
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


def dots(stats):
    mark = {1: "🟢", 0: "🔴"}
    return "   ".join(f"{tf} {mark.get(stats.get(tf, {}).get('ema50_up'), '⚪')}" for tf in TFS)


def btc_info():
    data = {tf: candles("BTC-USDT-SWAP", tf, 100) for tf in TFS}
    daily = candles("BTC-USDT-SWAP", "1Dutc", 100)
    strong = all(
        d is not None and d["close"].iloc[-1] > d["close"].ewm(span=50, adjust=False).mean().iloc[-1]
        for d in (data["4H"], daily)
    )
    h1 = data["1H"]
    chg4 = chg24 = None
    if h1 is not None and len(h1) >= 25:
        chg4 = (h1["close"].iloc[-1] / h1["close"].iloc[-5] - 1) * 100
        chg24 = (h1["close"].iloc[-1] / h1["close"].iloc[-25] - 1) * 100
    state = "?" if h1 is None else "Short Squeeze" if chg4 is not None and chg4 >= 1.5 else "Strong" if strong else "Weak"
    return {"state": state, "chg4": chg4, "chg24": chg24, "tf": {tf: tf_stats(d) for tf, d in data.items()}}


def _smoother_band(df, h_smooth=8.0, mult=3.0):
    src = df["close"].to_numpy(dtype=float)[-500:][::-1]
    n = len(src)
    idx = np.arange(n, dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * h_smooth * h_smooth))
    y = (k @ src) / k.sum(axis=1)
    sae = float(np.abs(src - y).sum()) / (n - 1) * mult
    return src, y, sae


def red_arrow(df, h_smooth=8.0, mult=3.0):
    src, y, sae = _smoother_band(df, h_smooth, mult)
    return bool(src[0] > y[0] + sae and src[1] < y[0] + sae)


def green_arrow(df, h_smooth=8.0, mult=3.0):
    src, y, sae = _smoother_band(df, h_smooth, mult)
    return bool(src[0] < y[0] - sae and src[1] > y[0] - sae)


def band_distance(df, atr, side, h_smooth=8.0, mult=3.0):
    src, y, sae = _smoother_band(df, h_smooth, mult)
    if side == "SHORT":
        return float((src[0] - (y[0] + sae)) / atr)
    return float(((y[0] - sae) - src[0]) / atr)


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


def bullish_order_block(df):
    o, h, l, c = (df[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close"))
    prev = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - prev).abs(), (df["low"] - prev).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / 14, adjust=False).mean().to_numpy()
    price, best = c[-1], None
    for i in range(10, len(df) - 1):
        if not (c[i] < o[i] and c[i + 1] > o[i + 1] and l[i] <= price):
            continue
        swing = h[i - 10:i + 1].max()
        for j in range(i + 1, min(i + 6, len(df))):
            if c[j] > swing and c[j] - l[i] >= 1.5 * atr[i]:
                if not (c[j + 1:] < l[i]).any() and (best is None or h[i] > best[1]):
                    best = (float(l[i]), float(h[i]))
                break
    return best


def detect_signals(df):
    """Return list of matched signals for this candle: SHORT_SCALP_DIR and/or LONG_SCALP_DIR."""
    if len(df) < 252:
        return []
    last, prev = df.iloc[-1], df.iloc[-2]
    prev_close = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - prev_close).abs(), (df["low"] - prev_close).abs()], axis=1).max(axis=1)
    atr = float(tr.ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])
    rng = last["high"] - last["low"]
    if not (atr > 0 and rng > 0):
        return []

    body_atr = abs(last["close"] - last["open"]) / atr
    close_pos = (last["close"] - last["low"]) / rng
    prev_body_atr = abs(prev["close"] - prev["open"]) / atr
    if not (body_atr >= 1.0 and prev_body_atr <= 0.9):
        return []

    hits = []
    if close_pos >= 0.8 and red_arrow(df):
        hits.append({
            "side": "SHORT",
            "logic": "SHORT_SCALP_DIR",
            "atr": atr,
            "body_atr": body_atr,
            "close_pos": close_pos,
            "prev_body_atr": prev_body_atr,
        })
    if close_pos >= 0.75 and green_arrow(df):
        hits.append({
            "side": "LONG",
            "logic": "LONG_SCALP_DIR",
            "atr": atr,
            "body_atr": body_atr,
            "close_pos": close_pos,
            "prev_body_atr": prev_body_atr,
        })
    return hits


def snapshot(path, symbol, field, **extra):
    data = get(path, dict(instId=symbol, **extra))
    try:
        return float(data[0][field])
    except Exception:
        return ""


def signal_details(symbol, d, sig, btc):
    side = sig["side"]
    c = float(d["close"].iloc[-1])
    last = d.iloc[-1]
    stats = {
        "15m": tf_stats(candles(symbol, "15m", 100)),
        "1H": tf_stats(d),
        "4H": tf_stats(candles(symbol, "4H", 100)),
    }
    chg4 = (c / d["close"].iloc[-5] - 1) * 100
    chg24 = (c / d["close"].iloc[-25] - 1) * 100

    if side == "SHORT":
        ob = bearish_order_block(d)
        ob_type = "Bear OB"
        wick_atr = (last["high"] - max(last["open"], last["close"])) / sig["atr"]
        dist_ext = (c / d["high"].iloc[-24:].max() - 1) * 100
        ob_dist = round((ob[0] / c - 1) * 100, 3) if ob else ""
    else:
        ob = bullish_order_block(d)
        ob_type = "Bull OB"
        wick_atr = (min(last["open"], last["close"]) - last["low"]) / sig["atr"]
        dist_ext = (c / d["low"].iloc[-24:].min() - 1) * 100
        ob_dist = round((ob[1] / c - 1) * 100, 3) if ob else ""

    out = {
        "body_atr": round(sig["body_atr"], 3),
        "close_pos": round(sig["close_pos"], 3),
        "prev_body_atr": round(sig["prev_body_atr"], 3),
        "wick_atr": round(wick_atr, 3),
        "band_dist_atr": round(band_distance(d, sig["atr"], side), 3),
        "chg_24h": round(chg24, 3),
        "dist_extreme_24h": round(dist_ext, 3),
        "ema50_dist_atr": round((c - d["close"].ewm(span=50, adjust=False).mean().iloc[-1]) / sig["atr"], 3),
        "rs_btc_4h": "" if btc["chg4"] is None else round(chg4 - btc["chg4"], 3),
        "rs_btc_24h": "" if btc["chg24"] is None else round(chg24 - btc["chg24"], 3),
        "btc_chg_24h": "" if btc["chg24"] is None else round(btc["chg24"], 3),
        "funding_rate": snapshot("/api/v5/public/funding-rate", symbol, "fundingRate"),
        "oi_usd": snapshot("/api/v5/public/open-interest", symbol, "oiUsd", instType="SWAP"),
        "ob_type": ob_type,
        "ob_low": ob[0] if ob else "",
        "ob_high": ob[1] if ob else "",
        "ob_dist_pct": ob_dist,
        "ob_inside": int(ob[0] <= c <= ob[1]) if ob else "",
    }
    out.update(flat_stats("coin", stats))
    out.update(flat_stats("btc", btc["tf"]))
    return out, stats


def load_log():
    if not os.path.exists(LOG_FILE):
        return pd.DataFrame(columns=COLUMNS)
    df = pd.read_csv(LOG_FILE)
    if "side" not in df.columns:
        df["side"] = np.where(df.get("logic", "").astype(str).str.contains("LONG"), "LONG", "SHORT")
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
        side = str(row.get("side") or "SHORT").upper()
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
                    if side == "LONG":
                        df.at[idx, "mfe_" + name] = max(0.0, pct(win["high"].max()))
                        df.at[idx, "mae_" + name] = max(0.0, -pct(win["low"].min()))
                    else:
                        df.at[idx, "mfe_" + name] = max(0.0, -pct(win["low"].min()))
                        df.at[idx, "mae_" + name] = max(0.0, pct(win["high"].max()))
                if name == "4h":
                    df.at[idx, "path_4h"] = "|".join(f"{pct(b.high)}/{pct(b.low)}/{pct(b.close)}" for b in win.itertuples())
                if name != "15m":
                    if side == "LONG":
                        ob_h = pd.to_numeric(row.get("ob_high"), errors="coerce")
                        if pd.notna(ob_h):
                            df.at[idx, "ob_touch_" + name] = int(win["low"].min() <= ob_h)
                    else:
                        ob_l = pd.to_numeric(row.get("ob_low"), errors="coerce")
                        if pd.notna(ob_l):
                            df.at[idx, "ob_touch_" + name] = int(win["high"].max() >= ob_l)
                if name == "24h":
                    df.at[idx, "status"] = "done"
        if df.at[idx, "status"] == "pending" and now_ms > entry + 72 * H1:
            df.at[idx, "status"] = "expired"
    return df


def send(text):
    if not TOKEN:
        log.warning("TELEGRAM BOT TOKEN MISSING")
        return {"private": False, "channel": False}
    results = {}
    for name, chat_id in (("private", CHAT_ID), ("channel", CHANNEL_ID)):
        if not chat_id:
            log.warning("TELEGRAM %s CHAT ID MISSING", name)
            results[name] = False
            continue
        ok = False
        for attempt in range(3):
            try:
                r = session.post(
                    f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                    json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
                    timeout=15,
                )
                body = r.json()
                if r.ok and body.get("ok"):
                    ok = True
                    break
                if r.status_code == 429:
                    time.sleep(float(body.get("parameters", {}).get("retry_after", 5)))
            except Exception as exc:
                log.warning("TELEGRAM %s FAILED: %s", name, type(exc).__name__)
            if attempt < 2:
                time.sleep(2 * (attempt + 1))
        results[name] = ok
    return results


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

    reported_pairs = set()
    if not df.empty:
        sub = df[pd.to_numeric(df["candle_ts"], errors="coerce") == candle_ts]
        reported_pairs = set(zip(sub["symbol"].astype(str), sub["side"].astype(str)))

    btc = btc_info()
    state = btc["state"]
    log.info("BTC state: %s", state)

    coins = universe()
    moves = []

    def check(item):
        sym, price, turnover = item
        try:
            d = candles(sym, "1H", 300)
            if d is None or len(d) < 30 or int(d["ts"].iloc[-1]) != candle_ts:
                return []
            moves.append(float(d["close"].iloc[-1]) > float(d["open"].iloc[-1]))
            hits = detect_signals(d)
            if not hits:
                return []
            last_close = float(d["close"].iloc[-1])
            out = []
            for sig in hits:
                if (sym, sig["side"]) in reported_pairs:
                    continue
                atr_pct_val = sig["atr"] / last_close * 100 if last_close > 0 else 0.0
                out.append({
                    "symbol": sym,
                    "side": sig["side"],
                    "logic": sig["logic"],
                    "signal_price": last_close,
                    "atr_pct": round(atr_pct_val, 3),
                    "turnover_24h": round(turnover),
                    "price_at_send": price,
                    "_d": d,
                    "_sig": sig,
                })
            return out
        except Exception as exc:
            log.warning("CHECK %s: %s", sym, exc)
            return []

    with ThreadPoolExecutor(max_workers=5) as pool:
        found = [x for hits in pool.map(check, coins) for x in hits]

    found = sorted(found, key=lambda x: x["turnover_24h"], reverse=True)[:MAX_PER_SCAN or None]
    log.info("DUAL_SCALP_DIR | checked=%s | listed=%s", len(coins), len(found))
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
        side = x["side"]
        d, sig = x.pop("_d"), x.pop("_sig")
        try:
            details, stats = signal_details(x["symbol"], d, sig, btc)
        except Exception as exc:
            log.warning("DETAILS %s: %s", x["symbol"], exc)
            details, stats = {}, {}

        low, high = details.get("ob_low", ""), details.get("ob_high", "")
        ob_label = details.get("ob_type") or ("Bear OB" if side == "SHORT" else "Bull OB")
        if low == "":
            ob_text = "none" if details else "?"
        else:
            ref = low if side == "SHORT" else high
            where = "inside" if low <= price <= high else f"{(ref / price - 1) * 100:+.1f}%"
            ob_text = f"<code>{fmt(low)}</code> – <code>{fmt(high)}</code> ({where})"

        chg = details.get("chg_24h", "")
        badge = "🔻 <b>SHORT</b>" if side == "SHORT" else "🟢 <b>LONG</b>"
        delivery_result = send(
            f"{badge}  |  <b>#{name}</b>\n"
            f"━━━━━━━━━━━━━━\n"
            f"💰 Signal:  <code>{fmt(x['signal_price'])}</code>\n"
            f"💵 Now:     <code>{fmt(price)}</code> ({(price / x['signal_price'] - 1) * 100:+.1f}%)\n"
            f"🧱 {ob_label}: {ob_text}\n"
            f"🕐 Time:    {time.strftime('%H:%M', tehran)} (Tehran)\n\n"
            f"₿ <b>BTC: {state}</b>\n{dots(btc['tf'])}\n\n"
            f"⚡ <b>Coin momentum</b>\n{dots(stats)}\n"
            f"📈 24h: {'?' if chg == '' else f'{chg:+.1f}%'}"
        )
        delivery_text = (
            f"private:{'sent' if delivery_result['private'] else 'failed'},"
            f"channel:{'sent' if delivery_result['channel'] else 'failed'}"
        )
        rows.append(dict(
            x, **details,
            delivery=delivery_text,
            time_utc=utc,
            candle_ts=candle_ts,
            btc_state=state,
            status="pending",
            hour_tehran=tehran.tm_hour,
            weekday=time.strftime("%a", tehran),
            market_up_pct=market_up,
            n_signals=len(found),
        ))
        time.sleep(1.1)

    new = pd.DataFrame(rows).reindex(columns=list(dict.fromkeys(list(df.columns) + COLUMNS))).astype(object)
    save_log(new if df.empty else pd.concat([df, new], ignore_index=True))


if __name__ == "__main__":
    main()
