"""Study only: ICT-style levels (swing liquidity, sweeps, fair value gaps, structure) at past short signals.
Own implementation of the standard ideas with the chart settings, not the JOAT script itself.
Every level uses only candles that were closed at that moment. The scanner is not touched."""
import os
import time
import numpy as np
import pandas as pd
import requests

H = 3_600_000
PIVOT, SWEEP_ATR, FVG_ATR, MAX_FVG, LOOKBACK = 5, 0.15, 0.25, 6, 200
FEE, STOP = 0.1, 5.0
session = requests.Session()


def get(params):
    for attempt in range(5):
        try:
            r = session.get("https://www.okx.com/api/v5/market/history-candles", params=params, timeout=20)
            if r.status_code == 200 and r.json().get("code") == "0":
                return r.json()["data"]
            if r.status_code == 200 and r.json().get("code") == "51001":
                return []  # the coin is gone
        except requests.RequestException:
            pass
        time.sleep(1 + attempt)
    return []


def download(symbol, first, last):
    """Closed 1H candles from `first` to `last`, oldest first."""
    rows, after = {}, last + H
    while after > first:
        data = get({"instId": symbol, "bar": "1H", "after": str(after), "limit": "100"})
        if not data:
            break
        for r in data:
            if r[8] == "1":
                rows[int(r[0])] = [float(v) for v in r[1:5]]
        after = min(int(r[0]) for r in data)
        time.sleep(0.11)
    ts = sorted(t for t in rows if first <= t <= last)
    return np.array(ts, dtype=np.int64), np.array([rows[t] for t in ts], dtype=float).reshape(-1, 4)


def atr(c):
    tr = np.maximum(c[1:, 1] - c[1:, 2], np.maximum(abs(c[1:, 1] - c[:-1, 3]), abs(c[1:, 2] - c[:-1, 3])))
    return float(tr[-14:].mean())


def levels(c):
    """Levels known at the close of the last candle of c (columns open, high, low, close)."""
    o, h, l, cl = c.T
    n, a = len(c), atr(c)
    highs, lows, trend, last_high, last_low = [], [], 0, None, None
    for t in range(PIVOT * 2, n):  # structure: a pivot is known PIVOT candles after it
        i = t - PIVOT
        if h[i] == h[i - PIVOT:t + 1].max():
            highs.append(i)
            last_high = h[i]
        if l[i] == l[i - PIVOT:t + 1].min():
            lows.append(i)
            last_low = l[i]
        if last_high is not None and cl[t] > last_high:
            trend = 1
        if last_low is not None and cl[t] < last_low:
            trend = -1
    # untouched liquidity: swing levels that no later candle has traded through
    above = [h[i] for i in highs if h[i + 1:].max(initial=0) <= h[i]]
    below = [l[i] for i in lows if l[i + 1:].min(initial=np.inf) >= l[i]]
    bull, bear = [], []
    for i in range(2, n):
        if l[i] - h[i - 2] >= FVG_ATR * a and (cl[i + 1:] >= h[i - 2]).all():
            bull.append((h[i - 2], l[i]))
        if l[i - 2] - h[i] >= FVG_ATR * a and (cl[i + 1:] <= l[i - 2]).all():
            bear.append((h[i], l[i - 2]))
    return a, trend, highs, above, below, bull[-MAX_FVG:], bear[-MAX_FVG:]


def swept(candle, old_highs, a):
    """The wick went over an earlier swing high and the candle closed back under it."""
    return any(candle[1] >= x + SWEEP_ATR * a and candle[3] < x for x in old_highs)


def outcome(entry, future, hours):
    if len(future) < hours:
        return np.nan
    part = future[:hours]
    if part[:, 1].max() >= entry * (1 + STOP / 100):
        return -STOP - FEE
    return (1 - part[-1, 3] / entry) * 100 - FEE


def study(symbol, signal_ts, ts, c):
    i = int(np.searchsorted(ts, signal_ts))
    if i >= len(ts) or ts[i] != signal_ts or i < 60:
        return None
    past, future = c[max(0, i - LOOKBACK + 1):i + 1], c[i + 1:]
    a, trend, highs, above, below, bull, bear = levels(past)
    price = past[-1, 3]
    known = [past[j, 1] for j in highs]
    pct = lambda x: (x / price - 1) * 100
    support = [top for bottom, top in bull if bottom < price]
    resist = [bottom for bottom, top in bear if top > price]
    row = {"symbol": symbol, "candle_ts": int(signal_ts), "structure": trend,
           "sweep_signal": int(swept(past[-1], known, a)),
           "ssl_dist": -pct(max([x for x in below if x < price], default=np.nan)),
           "bsl_dist": pct(min([x for x in above if x > price], default=np.nan)),
           "fvg_sup_dist": max(0.0, -pct(max(support))) if support else np.nan,
           "fvg_res_dist": max(0.0, pct(min(resist))) if resist else np.nan,
           "net4": outcome(price, future, 4), "net24": outcome(price, future, 24)}
    # waiting entry: the first of the next two candles that sweeps an earlier swing high (signal candle included)
    old = known + [past[-1, 1]]
    for k in (0, 1):
        if len(future) > k and swept(future[k], old, a):
            entry, rest = future[k, 3], future[k + 1:]
            row.update(sweep_after=1, late4=outcome(entry, rest, 3 - k), late24=outcome(entry, rest, 23 - k))
            break
    else:
        row.update(sweep_after=0, late4=np.nan, late24=np.nan)
    return row


def signals():
    frames = [pd.read_csv(f, usecols=["symbol", "candle_ts"])
              for f in ("history_signals.csv.gz", "short_scalp_dir_log.csv") if os.path.exists(f)]
    d = pd.concat(frames).dropna().drop_duplicates()
    d["candle_ts"] = d["candle_ts"].astype("int64")
    return d.sort_values(["symbol", "candle_ts"])


def stats(x, mid, col4="net4", col24="net24"):
    a, b = x[col4].dropna(), x[col24].dropna()
    if len(a) < 30:
        return f"تعداد کم ({len(a)})"
    old, new = x[x["candle_ts"] <= mid][col4].mean(), x[x["candle_ts"] > mid][col4].mean()
    return (f"{len(a)} | برد {(a > 0).mean() * 100:.0f}% | ۴س {a.mean():+.2f} ({old:+.2f}/{new:+.2f})"
            f" | ۲۴س {b.mean():+.2f}")


def report(d):
    mid = d["candle_ts"].median()
    groups = [
        ("همه سیگنال‌ها", d),
        ("ساختار نزولی قبل از سیگنال", d[d.structure == -1]),
        ("ساختار صعودی قبل از سیگنال", d[d.structure == 1]),
        ("کندل سیگنال سقف را جارو کرده", d[d.sweep_signal == 1]),
        ("FVG حمایتی تا ۱٪ زیر قیمت", d[d.fvg_sup_dist <= 1]),
        ("FVG حمایتی دورتر از ۳٪ یا نبود", d[~(d.fvg_sup_dist <= 3)]),
        ("FVG مقاومتی تا ۲٪ بالای قیمت", d[d.fvg_res_dist <= 2]),
        ("کف دست‌نخورده (SSL) تا ۲٪ زیر قیمت", d[d.ssl_dist <= 2]),
        ("سقف دست‌نخورده (BSL) تا ۲٪ بالای قیمت", d[d.bsl_dist <= 2]),
        ("سقف دست‌نخورده‌ای بالای سر نیست", d[d.bsl_dist.isna()]),
    ]
    lines = [f"📊 <b>بررسی ICT</b> ({len(d)} سیگنال)",
             "شورت، حد ضرر ۵٪، بعد از کارمزد. داخل پرانتز: نیمه قدیمی/نیمه جدید", ""]
    lines += [f"<b>{name}</b>\n{stats(x, mid)}" for name, x in groups]
    late = d[d.sweep_after == 1]
    lines += ["", "<b>ورود بعد از جارو در ۲ کندل بعد</b>", stats(late, mid, "late4", "late24"),
              f"درصد سیگنال‌هایی که جارو داشتند: {d.sweep_after.mean() * 100:.0f}%",
              "ورود بعد از جارو فقط تا پایان ساعت چهارم بعد از سیگنال سنجیده شده است."]
    return "\n".join(lines)


def send(text):
    token, chat = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat:
        print("Telegram is not configured")
        return
    try:
        r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                          data={"chat_id": chat, "text": text, "parse_mode": "HTML"}, timeout=30)
        print("telegram", r.status_code)
    except requests.RequestException as exc:  # never print the url, it holds the token
        print("telegram failed", type(exc).__name__)


def main():
    todo, rows = signals(), []
    groups = list(todo.groupby("symbol"))
    for n, (symbol, part) in enumerate(groups, 1):
        ts, c = download(symbol, int(part.candle_ts.min()) - LOOKBACK * H, int(part.candle_ts.max()) + 24 * H)
        if len(ts):
            rows += [r for r in (study(symbol, t, ts, c) for t in part.candle_ts) if r]
        if n % 25 == 0:
            print(f"{n}/{len(groups)} coins, {len(rows)} signals", flush=True)
    if len(rows) < 100:
        raise SystemExit(f"only {len(rows)} signals could be studied")
    d = pd.DataFrame(rows)
    d.to_csv("study_ict_signals.csv.gz", index=False, compression="gzip")
    text = report(d)
    print(text)
    with open("study_ict_report.txt", "w", encoding="utf-8") as f:
        f.write(text)
    send(text)


if __name__ == "__main__":
    main()
