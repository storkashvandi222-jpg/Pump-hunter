"""Weekly analysis of the short signals. Reads the history file and the live log, writes a Persian report.
It never changes the scanner. Every rule is chosen on older signals and checked on newer ones."""
import os
import warnings
import numpy as np
import pandas as pd
import requests
from sklearn.ensemble import RandomForestRegressor

warnings.filterwarnings("ignore", category=pd.errors.PerformanceWarning)

HISTORY, LOG, REPORT = "history_signals.csv.gz", "short_scalp_dir_log.csv", "analyzer_report.txt"
FEE, H = 0.1, 3_600_000
FEATURES = ["turnover_24h", "atr_pct", "chg_24h", "chg_7d", "body_atr", "close_pos", "prev_body_atr",
            "ema200_1h_pct", "listing_age_days", "arrow_w4", "market_up_pct", "btc_chg_24h", "rsi", "hour", "n_batch",
            "close_pos3", "green_before", "body3_atr", "run4_atr", "base_range_atr", "ch_slope_atr", "ch_width_pct",
            "reg48_slope_atr", "reg48_pos", "reg168_slope_atr", "reg168_pos", "ceil_dist_pct", "ceil_touches",
            "spot_vol_ratio_1h", "spot_vol_ratio_24h", "premium_pct", "liq_short_usd_1h", "liq_short_usd_4h",
            "book_ask_bid_ratio"]
ENTRIES = [("همان لحظه", "now"), ("۱٪ بهتر", 1), ("۲٪ بهتر", 2), ("۳٪ بهتر", 3), ("بعد از تأیید کندل ۱ ساعته", "confirm")]
TARGETS, STOPS = [None, 2, 3, 5], [3, 5, 7]
MIN_TRADES = 40
NEW_DATA = [("spot_vol_ratio_1h", "حجم اسپات به فیوچرز"), ("liq_short_usd_4h", "لیکویید شورت‌ها"),
            ("premium_pct", "اختلاف فیوچرز و اسپات"), ("book_ask_bid_ratio", "دیوار فروش به خرید")]
MIN_NEW = 200


def load():
    old = pd.read_csv(HISTORY).assign(live=0)
    new = pd.read_csv(LOG, low_memory=False).assign(live=1)
    new["rsi"] = new.get("coin_1h_rsi")
    d = pd.concat([old, new], ignore_index=True, sort=False)
    d["candle_ts"] = pd.to_numeric(d["candle_ts"], errors="coerce")
    d = d.dropna(subset=["candle_ts", "symbol"]).drop_duplicates(["symbol", "candle_ts"], keep="last")
    d["hour"] = (d["candle_ts"] // H) % 24
    d["n_batch"] = d.groupby("candle_ts")["symbol"].transform("size")
    for c in FEATURES + ["r4h"]:
        d[c] = pd.to_numeric(d[c], errors="coerce") if c in d else np.nan
    d = d[d["r4h"].notna() & (d["path_4h"].astype(str).str.count(r"\|") == 15)]
    return d.sort_values("candle_ts").reset_index(drop=True)


def parse(path):
    """16 candles of 15m after the signal: high, low, close in percent of the signal price."""
    return np.array([[float(v) for v in bar.split("/")] for bar in path.split("|")])


def trade(bars, side, entry, target, stop):
    """Result in percent of one trade (side -1 short, +1 long), or None if the entry never happens.
    The stop is checked before the target; everything ends 4 hours after the signal."""
    up = bars[:, 0] if side < 0 else -bars[:, 1]      # movement against the trade, signal = 0
    down = bars[:, 1] if side < 0 else -bars[:, 0]    # movement in favour of the trade
    close = bars[:, 2] if side < 0 else -bars[:, 2]
    filled_now = False
    if entry == "now":
        start, level = 0, 0.0
    elif entry == "confirm":  # first hourly close beyond the signal price in the trade's direction
        k = next((i for i in range(3, 15, 4) if close[i] < 0), None)
        if k is None:
            return None
        start, level = k + 1, close[k]
    else:  # limit order at a better price
        k = next((i for i in range(16) if up[i] >= entry), None)
        if k is None:
            return None
        start, level, filled_now = k, float(entry), True
    price = 1 - side * level / 100                    # level is measured against the trade
    move = lambda x: ((1 - side * x / 100) / price - 1) * 100 * side  # profit at path value x
    for i in range(start, 16):
        if move(up[i]) <= -stop:
            return -stop - FEE
        if target and not (filled_now and i == start) and move(down[i]) >= target:
            return target - FEE
    return move(close[-1]) - FEE


def score(d, fraction=0.4):
    """Predicted quality of an immediate short for the newer part, always trained on older signals only."""
    y = np.array([trade(b, -1, "now", None, 5) for b in d["bars"]])
    X, ts = d[FEATURES], d["candle_ts"].to_numpy()
    edges = np.quantile(ts, np.linspace(fraction, 1, 5))
    group = np.full(len(d), "", dtype=object)
    for i in range(4):
        test = (ts > edges[i]) & (ts <= edges[i + 1])
        train = ts <= edges[i] - 24 * H
        if not test.any() or train.sum() < 200:
            continue
        model = RandomForestRegressor(n_estimators=400, min_samples_leaf=40, max_features=0.3,
                                      oob_score=True, random_state=0, n_jobs=-1).fit(X[train], y[train])
        low, high = np.quantile(model.oob_prediction_, [0.3, 0.7])  # thresholds from the past only
        pred = model.predict(X[test])
        group[test] = np.where(pred >= high, "agree", np.where(pred <= low, "against", "middle"))
    return group


def results(d, side, rule):
    return pd.Series([trade(b, side, *rule) for b in d["bars"]], index=d.index, dtype=float).dropna()


def best_rule(d, side):
    """Best entry, target and stop on the given (older) signals."""
    found = None
    for label, entry in ENTRIES:
        for target in TARGETS:
            for stop in STOPS:
                r = results(d, side, (entry, target, stop))
                if len(r) >= MIN_TRADES and (found is None or r.mean() > found[0]):
                    found = (r.mean(), label, (entry, target, stop))
    return found


def line(r):
    return "داده کافی نیست" if len(r) == 0 else f"{r.mean():+.2f}% (برد {(r > 0).mean() * 100:.0f}%، {len(r)} معامله)"


def check_rule(title, d, side, cut):
    older, newer, live = d[d["candle_ts"] <= cut - 24 * H], d[d["candle_ts"] > cut], d[(d["candle_ts"] > cut) & (d["live"] == 1)]
    found = best_rule(older, side)
    if not found:
        return f"<b>{title}</b>\nداده کافی نیست"
    _, label, rule = found
    new, now = results(newer, side, rule), results(live, side, rule)
    ok = len(new) >= MIN_TRADES and len(now) >= MIN_TRADES and new.mean() > 0 and now.mean() > 0
    target = "ندارد (خروج ۴ ساعته)" if rule[1] is None else f"{rule[1]}%"
    text = (f"<b>{title}</b>\nورود: {label}\nحد سود: {target} | حد ضرر: {rule[2]}%\n"
            f"داده قدیمی: {found[0]:+.2f}%\nداده جدید: {line(new)}\nلاگ زنده: {line(now)}\n")
    return text + ("✅ روی داده جدید هم جواب داد" if ok else "❌ روی داده جدید تأیید نشد؛ استفاده نکن")


def new_data(d, net):
    """Data logged only recently: compare its high and low half, in the older and newer signals separately."""
    lines = []
    for column, name in NEW_DATA:
        x = pd.to_numeric(d[column], errors="coerce") if column in d else pd.Series(np.nan, index=d.index)
        x = x[x.notna() & (d["live"] == 1)]
        if len(x) < MIN_NEW:
            lines.append(f"{name}: هنوز کافی نیست ({len(x)} از {MIN_NEW})")
            continue
        gaps, half = [], len(x) // 2
        for part in (x.iloc[:half], x.iloc[half:]):
            high = part > x.iloc[:half].median()
            gaps.append(net[part.index][high].mean() - net[part.index][~high].mean())
        same = np.sign(gaps[0]) == np.sign(gaps[1]) and min(abs(g) for g in gaps) >= 0.3
        side = "بیشتر بودنش بهتر" if gaps[1] > 0 else "کمتر بودنش بهتر"
        lines.append(f"{name}: " + (f"✅ {side} ({gaps[0]:+.2f} و {gaps[1]:+.2f})" if same else "❌ اثر ثابتی ندارد"))
    return "<b>داده‌های تازه</b>\n" + "\n".join(lines)


def report(d):
    d = d.assign(bars=[parse(p) for p in d["path_4h"]])
    d["group"] = score(d)
    scored = d[d["group"] != ""]
    cut = scored["candle_ts"].quantile(0.4)
    net = pd.Series([trade(b, -1, "now", None, 5) for b in scored["bars"]], index=scored.index)
    parts = [f"📊 <b>گزارش آنالیز</b>\nکل سیگنال‌ها: {len(d)} (لاگ زنده: {int(d['live'].sum())})\n"
             "همه اعداد بعد از کارمزد است"]
    rows, good = [], True
    for key, name in (("agree", "🟢 موافق شورت"), ("middle", "⚪ نامشخص"), ("against", "🔴 مخالف شورت")):
        r, lv = net[scored["group"] == key], net[(scored["group"] == key) & (scored["live"] == 1)]
        rows.append(f"{name}: {line(r)}\n   فقط لاگ زنده: {line(lv)}")
    mean = lambda key, live: net[(scored["group"] == key) & (scored["live"] >= live)].mean()
    for live in (0, 1):
        good = good and mean("agree", live) > 0 and mean("agree", live) > mean("against", live)
    verdict = "✅ دسته‌بندی روی داده ندیده هم کار کرد" if good else "❌ دسته‌بندی هنوز قابل اعتماد نیست"
    parts.append("<b>دسته‌بندی سیگنال‌ها</b> (شورت فوری، ۴ ساعته)\n" + "\n".join(rows) + "\n" + verdict)
    parts.append(check_rule("شورت روی همه سیگنال‌ها", scored, -1, cut))
    parts.append(check_rule("شورت روی دسته موافق", scored[scored["group"] == "agree"], -1, cut))
    parts.append(check_rule("لانگ روی دسته مخالف", scored[scored["group"] == "against"], 1, cut))
    every = pd.Series([trade(b, -1, "now", None, 5) for b in d["bars"]], index=d.index)
    parts.append(new_data(d, every))
    return "\n━━━━━━━━━━\n".join(parts)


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


if __name__ == "__main__":
    text = report(load())
    print(text)
    with open(REPORT, "w", encoding="utf-8") as f:
        f.write(text)
    send(text)
