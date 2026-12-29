"""Structure study of the SHORT signal: channel, ceiling touches, fresh ceiling, candles before the signal.

Uses short_scalp_dir.py itself for the signal. Reads public OKX data only, sends nothing, never touches the live log.
Every feature uses only candles up to the signal candle. Output: study_signals.csv.gz, study_summary.txt
"""
import os
os.environ["SCALP_STOCKS"] = "0"
os.environ.setdefault("OMP_NUM_THREADS", "1")

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from multiprocessing import Pool

import numpy as np
import pandas as pd

import short_scalp_dir as m

DAYS = int(os.getenv("BT_DAYS", "60"))
TOP_N = int(os.getenv("BT_TOP_N", "0"))  # 0 = all coins
H1, M15 = m.H1, m.M15
WINDOW = 299      # closed 1H candles the live scanner sees (limit 300, one still forming)
HISTORY = 1440   # candles kept before the signal for 4H / daily levels
FEE = 0.1         # percent, round trip (used in the summary only)

log = logging.getLogger("bt")
_lock, _next = threading.Lock(), [0.0]


def throttled_get(path, params):
    """Stay under the OKX public limit of the history endpoint (20 requests / 2 s)."""
    with _lock:
        wait = _next[0] - time.time()
        if wait > 0:
            time.sleep(wait)
        _next[0] = time.time() + 0.12
    return m.get(path, params)


def to_frame(rows):
    rows = [r for r in rows if len(r) >= 9 and r[8] == "1"]
    if not rows:
        return None
    df = pd.DataFrame([[int(r[0]), *map(float, r[1:6]), float(r[7])] for r in rows],
                      columns=["ts", "open", "high", "low", "close", "vol", "quote"])
    return df.sort_values("ts").drop_duplicates("ts").reset_index(drop=True)


def history(symbol, need):
    """Newest `need` closed 1H candles."""
    rows, after = [], None
    while len(rows) < need:
        params = {"instId": symbol, "bar": "1H", "limit": "300"}
        if after:
            params["after"] = after
        page = throttled_get("/api/v5/market/history-candles", params)
        if not page:
            break
        rows += page
        after = page[-1][0]
    return to_frame(rows)


def outcomes(d, i, side):
    """Results in percent of the signal price (r values are the raw price change; side=-1 for a short)."""
    price, out = float(d["close"].iat[i]), {}
    for name, n in (("1h", 1), ("4h", 4), ("24h", 24)):
        if i + n >= len(d):
            continue
        win = d.iloc[i + 1:i + n + 1]
        out["r" + name] = round((win["close"].iat[-1] / price - 1) * 100, 3)
        if name != "1h":
            up = (win["high"].max() / price - 1) * 100
            down = (1 - win["low"].min() / price) * 100
            out["mfe_" + name] = round(max(0.0, up if side > 0 else down), 3)  # best move for the trade
            out["mae_" + name] = round(max(0.0, down if side > 0 else up), 3)  # worst move against it
    return out


DATA, START = {}, 0


STOP = 5.0  # percent, the stop used in the message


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


def resample(hist, hours):
    g = hist.groupby(hist["ts"] // (hours * H1))
    d = g.agg(open=("open", "first"), high=("high", "max"), low=("low", "min"), close=("close", "last"),
              vol=("vol", "sum"), n=("ts", "size"))
    d["ts"] = d.index * hours * H1
    return d[d["n"] == hours].reset_index(drop=True)  # complete candles only


def engine_features(window, hist):
    """What the live resistance engine of the scanner would have shown."""
    d4 = resample(hist, 4).tail(300).reset_index(drop=True)
    daily = resample(hist, 24).tail(100).reset_index(drop=True)
    price = float(window["close"].iat[-1])
    res = m.important_resistance(window, d4, daily)
    broken = m.broken_resistance(window, d4, daily)
    out = {"eng_broken": int(broken is not None), "eng_valid": 0}
    if res:
        out.update(eng_valid=res["valid"], eng_rejections=res["res_rejections"], eng_status=res["res_status"],
                   eng_dist_pct=round((res["low"] / price - 1) * 100, 3))
    return out


def run_coin(sym):
    """All signals of one coin. Every calculation sees only candles up to that hour."""
    d = DATA[sym]
    rows = []
    turnover = d["quote"].rolling(24, min_periods=1).sum().to_numpy()
    ts = d["ts"].to_numpy()
    base = d[["ts", "open", "high", "low", "close", "vol"]]
    for i in range(int(np.searchsorted(ts, START)), len(d)):
        window = base.iloc[max(0, i - WINDOW + 1):i + 1].reset_index(drop=True)
        if len(window) < 30:
            continue
        try:
            sig = m.short_scalp_signal(window)
            if not sig:
                continue
            hist = base.iloc[max(0, i - HISTORY + 1):i + 1].reset_index(drop=True)
            row = {"symbol": sym, "candle_ts": int(ts[i]), "signal_price": float(window["close"].iat[-1]),
                   "turnover_24h": round(float(turnover[i]))}
            row.update(m.channel_info(window))
            row.update(ceiling_features(window))
            row.update(candle_features(window))
            row.update(engine_features(window, hist))
            row.update(outcomes(d, i, -1))
            rows.append(row)
        except Exception as exc:
            log.warning("%s %s: %s", sym, ts[i], exc)
    return rows


def line(x, name):
    if len(x) == 0:
        return f"{name:34s} n=0"
    p4 = np.where(x["mae_4h"] >= STOP, -STOP, -x["r4h"]) - FEE
    a = x.dropna(subset=["r24h"])
    p24 = np.where(a["mae_24h"] >= STOP, -STOP, -a["r24h"]) - FEE
    half = x["candle_ts"] < x.attrs["mid"]
    first = p4[half.to_numpy()].mean() if half.any() else float("nan")
    second = p4[~half.to_numpy()].mean() if (~half).any() else float("nan")
    return (f"{name:34s} n={len(x):5d} win4={(x['r4h'] < 0).mean() * 100:5.1f}% p4={p4.mean():+.2f} "
            f"p24={p24.mean() if len(a) else float('nan'):+.2f} stop4h={(x['mae_4h'] >= STOP).mean() * 100:4.1f}% "
            f"| p4 half1={first:+.2f} half2={second:+.2f}")


def summary(df):
    lines = [f"STRUCTURE STUDY {DAYS} days | SHORT | stop {STOP}% | fee {FEE}%"]
    if df.empty or "r4h" not in df:
        return lines[0] + "\nnothing found"
    df = df.dropna(subset=["r4h"]).copy()
    df.attrs["mid"] = df["candle_ts"].median()
    lines.append(line(df, "ALL"))

    def block(title, groups):
        lines.append(f"\n== {title}")
        for name, mask in groups:
            sub = df[mask.fillna(False)]
            sub.attrs.update(df.attrs)
            lines.append(line(sub, name))

    get = lambda k: df[k] if k in df else pd.Series(np.nan, index=df.index)
    for key, title in (("ch_slope_atr", "indicator channel slope"), ("reg48_slope_atr", "2-day channel slope"),
                       ("reg168_slope_atr", "7-day channel slope")):
        x = get(key)
        block(title, [("falling (< -0.5 ATR)", x < -0.5), ("flat", x.abs() <= 0.5), ("rising (> 0.5 ATR)", x > 0.5)])
    pos = get("ceil_pos")
    block("signal close vs nearest prior ceiling",
          [(k, pos == k) for k in ("below", "reached", "broke", "above", "none")])
    n = get("ceil_touches")
    for k in ("below", "reached", "broke"):
        block(f"touches of the ceiling before ({k})",
              [("0 (only the high that made it)", (pos == k) & (n == 0)), ("1", (pos == k) & (n == 1)),
               ("2", (pos == k) & (n == 2)), ("3 or more", (pos == k) & (n >= 3))])
    age = get("ceil_age_h")
    block("age of the ceiling", [("fresh <= 24h", age <= 24), ("1-4 days", (age > 24) & (age <= 96)),
                                 ("older than 4 days", age > 96)])
    run = get("run4_atr")
    block("move of the 4 candles before", [("falling (< -1 ATR)", run < -1), ("quiet", run.abs() <= 1),
                                           ("rising 1-3 ATR", (run > 1) & (run <= 3)), ("very fast > 3 ATR", run > 3)])
    g = get("green_before")
    block("green candles in a row before", [("0", g == 0), ("1-2", g.between(1, 2)), ("3-4", g.between(3, 4)),
                                            ("5 or more", g >= 5)])
    b = get("body3_atr")
    block("body size of the 3 candles before", [("small < 0.4 ATR", b < 0.4), ("0.4-0.8", (b >= 0.4) & (b < 0.8)),
                                                ("large >= 0.8 ATR", b >= 0.8)])
    r, out = get("base_range_atr"), get("out_of_base")
    block("breakout of a quiet base", [("out of quiet base (range<=4 ATR)", (out == 1) & (r <= 4)),
                                       ("out of wider base", (out == 1) & (r > 4)), ("inside the base range", out == 0)])
    v, rej, dist = get("eng_valid"), get("eng_rejections"), get("eng_dist_pct")
    block("scanner resistance engine", [("valid level above", v == 1), ("no valid level", v == 0),
                                        ("valid, <= 1% away", (v == 1) & (dist <= 1)),
                                        ("valid, 1-3%", (v == 1) & (dist > 1) & (dist <= 3)),
                                        ("valid, > 3%", (v == 1) & (dist > 3)),
                                        ("valid, 0-1 rejections", (v == 1) & (rej <= 1)),
                                        ("valid, 2-3 rejections", (v == 1) & rej.between(2, 3)),
                                        ("valid, 4+ rejections", (v == 1) & (rej >= 4)),
                                        ("a level was just broken", get("eng_broken") == 1)])
    return "\n".join(lines)


def main():
    global START
    now = int(time.time() * 1000)
    START = now // H1 * H1 - DAYS * 24 * H1
    m.STOCKS_ENABLED = False
    coins = m.universe()
    coins = coins[:TOP_N or None]
    log.info("coins=%s days=%s", len(coins), DAYS)
    need = DAYS * 24 + HISTORY

    def load(item):
        return item[0], history(item[0], need)

    with ThreadPoolExecutor(max_workers=8) as pool:
        for n, (sym, d) in enumerate(pool.map(load, coins), 1):
            if d is not None:
                DATA[sym] = d
            if n % 25 == 0:
                log.info("downloaded %s/%s", n, len(coins))

    rows = []
    with Pool(os.cpu_count()) as pool:  # fork: workers inherit DATA
        for n, part in enumerate(pool.imap_unordered(run_coin, list(DATA)), 1):
            rows += part
            if n % 10 == 0:
                log.info("tested %s/%s | signals=%s", n, len(DATA), len(rows))

    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.sort_values(["candle_ts", "symbol"]).reset_index(drop=True)
        df.insert(0, "time_utc", pd.to_datetime(df["candle_ts"] + H1, unit="ms").dt.strftime("%Y-%m-%d %H:%M"))
    df.to_csv("study_signals.csv.gz", index=False)
    text = summary(df)
    with open("study_summary.txt", "w") as fh:
        fh.write(text + "\n")
    print(text)
    if df.empty:
        raise SystemExit("no data: check the log above")


if __name__ == "__main__":
    main()
