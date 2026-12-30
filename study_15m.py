"""Shape of the four 15-minute candles inside the 1H signal candle, against the result of the short.

Reads study_signals.csv.gz (made by study_scalp.py) and public OKX 15m candles. Sends nothing.
Every feature uses only the signal hour. Output: study15_signals.csv.gz, study15_summary.txt
"""
import logging
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd

import study_scalp as s

M15, H1 = s.M15, s.H1
log = logging.getLogger("bt15")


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
    page = s.throttled_get("/api/v5/market/history-candles",
                           {"instId": row["symbol"], "bar": "15m", "after": str(start + H1), "limit": "4"})
    d = s.to_frame(page)
    if d is None or len(d) != 4 or int(d["ts"].iat[0]) != start or int(d["ts"].iat[-1]) != start + 3 * M15:
        return {}
    return shape(d)


def summary(df):
    lines = [f"15-MINUTE SHAPE OF THE SIGNAL HOUR | SHORT | stop {s.STOP}% | fee {s.FEE}%"]
    df = df.dropna(subset=["r4h", "last_share"]).copy() if "last_share" in df else df.iloc[0:0]
    if df.empty:
        return lines[0] + "\nnothing found"
    mid = df["candle_ts"].median()

    def add(x, name):
        x = x.copy()
        x.attrs["mid"] = mid
        lines.append(s.line(x, name))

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
    df = pd.read_csv("study_signals.csv.gz")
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
