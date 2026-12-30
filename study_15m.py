"""Shape of the four 15-minute candles inside the 1H signal candle, against the result of the short.

Self-contained: reads the signal list of the last study from study_signals.csv.gz (the local file, or the copy
kept in the repository history) and public OKX 15m candles. Uses no other file of the project. Sends nothing.
Every feature uses only the signal hour. Output: study15_signals.csv.gz, study15_summary.txt
"""
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import requests

OKX = "https://www.okx.com"
H1, M15 = 3_600_000, 900_000
STOP = 5.0  # percent
FEE = 0.1   # percent, round trip
SIGNALS = "study_signals.csv.gz"
SIGNALS_URL = ("https://raw.githubusercontent.com/storkashvandi222-jpg/Pump-hunter/"
               "34bbdbc72998dcb24b950d53eb20ac9595e940df/study_signals.csv.gz")
log = logging.getLogger("bt15")
_lock, _next = threading.Lock(), [0.0]


def get(path, params):
    for attempt in range(4):
        try:
            r = requests.get(OKX + path, params=params, timeout=15)
            if r.status_code != 429:
                r.raise_for_status()
                body = r.json()
                if body.get("code") == "0":
                    return body.get("data", [])
        except Exception as exc:
            log.warning("GET %s failed: %s", path, exc)
        time.sleep(1.5 * (attempt + 1))
    return []


def throttled_get(path, params):
    """Stay under the OKX public limit of the history endpoint (20 requests / 2 s)."""
    with _lock:
        wait = _next[0] - time.time()
        if wait > 0:
            time.sleep(wait)
        _next[0] = time.time() + 0.12
    return get(path, params)


def to_frame(rows):
    rows = [r for r in rows if len(r) >= 9 and r[8] == "1"]
    if not rows:
        return None
    df = pd.DataFrame([[int(r[0]), *map(float, r[1:6])] for r in rows],
                      columns=["ts", "open", "high", "low", "close", "vol"])
    return df.sort_values("ts").drop_duplicates("ts").reset_index(drop=True)


def line(x, name):
    if len(x) == 0:
        return f"{name:34s} n=0"
    p4 = np.where(x["mae_4h"] >= STOP, -STOP, -x["r4h"]) - FEE
    a = x.dropna(subset=["r24h"])
    p24 = np.where(a["mae_24h"] >= STOP, -STOP, -a["r24h"]) - FEE
    half = (x["candle_ts"] < x.attrs["mid"]).to_numpy()
    first = p4[half].mean() if half.any() else float("nan")
    second = p4[~half].mean() if (~half).any() else float("nan")
    return (f"{name:34s} n={len(x):5d} win4={(x['r4h'] < 0).mean() * 100:5.1f}% p4={p4.mean():+.2f} "
            f"p24={p24.mean() if len(a) else float('nan'):+.2f} stop4h={(x['mae_4h'] >= STOP).mean() * 100:4.1f}% "
            f"| p4 half1={first:+.2f} half2={second:+.2f}")


def shape(q):
    """q: the 4 closed 15m candles of the signal hour, oldest first."""
    o, h, l, c, v = (q[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close", "vol"))
    top, bottom = h.max(), l.min()
    hour = c[-1] - o[0]
    if not (top > bottom and hour > 0):
        return {}
    rng = h[-1] - l[-1]
    gain = c - o
    return {"last_share": round(float(gain[-1] / hour), 3),            # part of the hour's rise made in the last 15m
            "biggest_q": int(np.argmax(gain)) + 1,                    # quarter with the biggest rise
            "green_q": int((gain > 0).sum()),
            "last_wick": round(float((h[-1] - max(o[-1], c[-1])) / rng), 3) if rng > 0 else 0.0,
            "last_close_pos": round(float((c[-1] - l[-1]) / rng), 3) if rng > 0 else 0.5,
            "top_q": int(np.argmax(h)) + 1,                           # quarter that made the hour's high
            "vol_last_share": round(float(v[-1] / v.sum()), 3) if v.sum() > 0 else 0.25}


def one(row):
    start = int(row["candle_ts"])
    page = throttled_get("/api/v5/market/history-candles",
                           {"instId": row["symbol"], "bar": "15m", "after": str(start + H1), "limit": "4"})
    d = to_frame(page)
    if d is None or len(d) != 4 or int(d["ts"].iat[0]) != start or int(d["ts"].iat[-1]) != start + 3 * M15:
        return {}
    return shape(d)


def summary(df):
    lines = [f"15-MINUTE SHAPE OF THE SIGNAL HOUR | SHORT | stop {STOP}% | fee {FEE}%"]
    df = df.dropna(subset=["r4h", "last_share"]).copy() if "last_share" in df else df.iloc[0:0]
    if df.empty:
        return lines[0] + "\nnothing found"
    mid = df["candle_ts"].median()

    def add(x, name):
        x = x.copy()
        x.attrs["mid"] = mid
        lines.append(line(x, name))

    star = df["close_pos3"] <= 0.484
    for label, base in (("ALL SIGNALS", df), ("ONLY STAR SIGNALS", df[star])):
        lines.append(f"\n######## {label}")
        add(base, "all")

        def block(title, groups):
            lines.append(f"\n== {title}")
            for name, mask in groups:
                add(base[mask.reindex(base.index)], name)

        a, b, g = base["last_share"], base["biggest_q"], base["green_q"]
        block("share of the rise made in the last 15m", [("last 15m fell (< 0)", a < 0), ("0 - 25%", a.between(0, .25)),
                                                         ("25 - 50%", (a > .25) & (a <= .5)), ("over 50%", a > .5)])
        block("quarter with the biggest rise", [(f"quarter {i}", b == i) for i in (1, 2, 3, 4)])
        block("green 15m candles", [("1 or less", g <= 1), ("2", g == 2), ("3", g == 3), ("4", g == 4)])
        w, p = base["last_wick"], base["last_close_pos"]
        block("upper wick of the last 15m", [("small < 10%", w < .1), ("10 - 35%", (w >= .1) & (w < .35)),
                                             ("large >= 35%", w >= .35)])
        block("close of the last 15m in its range", [("low half", p < .5), ("0.5 - 0.8", (p >= .5) & (p < .8)),
                                                     ("top >= 0.8", p >= .8)])
        t, vol = base["top_q"], base["vol_last_share"]
        block("when the high of the hour was made", [("before the last 15m", t < 4), ("in the last 15m", t == 4)])
        block("volume share of the last 15m", [("under 20%", vol < .2), ("20 - 40%", (vol >= .2) & (vol < .4)),
                                               ("40% or more", vol >= .4)])
    return "\n".join(lines)


def main():
    df = pd.read_csv(SIGNALS if os.path.exists(SIGNALS) else SIGNALS_URL, compression="gzip")
    rows = df.to_dict("records")
    log.warning("signals=%s", len(rows))
    with ThreadPoolExecutor(max_workers=5) as pool:
        shapes = list(pool.map(one, rows))
    df = pd.concat([df, pd.DataFrame(shapes, index=df.index)], axis=1)
    df.to_csv("study15_signals.csv.gz", index=False)
    text = summary(df)
    with open("study15_summary.txt", "w") as fh:
        fh.write(text + "\n")
    print(text)
    if "last_share" not in df:
        raise SystemExit("no data: check the log above")


if __name__ == "__main__":
    main()
