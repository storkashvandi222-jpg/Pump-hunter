import glob
import numpy as np
import pandas as pd

csv_files = glob.glob("silent_analytics*.csv")
if not csv_files:
    print("❌ فایل silent_analytics پیدا نشد!")
    exit(1)

csv_file = sorted(csv_files)[-1]
print(f"✅ فایل: {csv_file}")

df = pd.read_csv(csv_file)
print(f"📊 Total rows: {len(df)}")
print(f"📊 Columns: {len(df.columns)}")

# دسته‌بندی نتیجه‌ها
win_outcomes = ["TP1", "TP2", "TP1_REACHED"]
tp1_hit_outcomes = ["TP1", "TP2", "TP1_REACHED", "TP1_THEN_SL"]
loss_outcomes = ["SL"]
partial_outcomes = ["TP1_THEN_SL"]

valid_completed = win_outcomes + loss_outcomes + partial_outcomes
done = df[df["outcome"].isin(valid_completed)].copy()
print(f"\n✅ Completed signals: {len(done)}")

if len(done) < 5:
    print("❌ سیگنال کامل‌شده کافی نیست")
    print("\n📋 توزیع outcome:")
    print(df["outcome"].value_counts(dropna=False))
    exit(0)

# برچسب برد کامل و رسیدن به TP1
done["win"] = done["outcome"].isin(win_outcomes).astype(int)
done["tp1_hit"] = done["outcome"].isin(tp1_hit_outcomes).astype(int)

win_rate = done["win"].mean() * 100
tp1_rate = done["tp1_hit"].mean() * 100

print(f"🎯 Full Wins (TP1/TP2/TP1_REACHED): {done['win'].sum()} / {len(done)} ({win_rate:.1f}%)")
print(f"⚡ TP1 Hit (any initial profit incl. TP1_THEN_SL): {done['tp1_hit'].sum()} / {len(done)} ({tp1_rate:.1f}%)")

if "realized_R" in done.columns:
    r_all = pd.to_numeric(done["realized_R"], errors="coerce")
    r_win = pd.to_numeric(done.loc[done["win"] == 1, "realized_R"], errors="coerce")
    r_nonwin = pd.to_numeric(done.loc[done["win"] == 0, "realized_R"], errors="coerce")
    r_tp1 = pd.to_numeric(done.loc[done["tp1_hit"] == 1, "realized_R"], errors="coerce")
    print(
        f"📈 Avg realized_R -> All: {r_all.mean():+.3f}R | "
        f"Win: {r_win.mean():+.3f}R | Non-Win: {r_nonwin.mean():+.3f}R | TP1-Hit: {r_tp1.mean():+.3f}R"
    )

# ستون‌های عددی پیش‌بین
feature_cols = [
    c for c in done.columns
    if c.startswith((
        "rvol", "rsi", "atr", "body_atr", "bb_", "cmf", "obv",
        "oi_", "funding", "vp_", "entry_", "s1_", "support_",
        "bull_", "quality_", "dist_"
    ))
    and pd.api.types.is_numeric_dtype(done[c])
]

print(f"\n🔢 Numeric feature columns: {len(feature_cols)}")


def top_correlations(frame: pd.DataFrame, target_col: str, top_n: int = 20):
    rows = []
    target = pd.to_numeric(frame[target_col], errors="coerce")
    for col in feature_cols:
        s = pd.to_numeric(frame[col], errors="coerce")
        mask = s.notna() & target.notna()
        n = int(mask.sum())
        if n < 10:
            continue
        if s[mask].std() == 0 or target[mask].std() == 0:
            continue
        corr = s[mask].corr(target[mask])
        if pd.notna(corr):
            rows.append((col, round(float(corr), 3), n))
    rows.sort(key=lambda x: abs(x[1]), reverse=True)
    return rows[:top_n]


# 1) همبستگی با برد کامل (win)
win_corr = top_correlations(done, "win", top_n=25)
print("\n" + "=" * 72)
print("🏆 TOP 25 FEATURES CORRELATED WITH WIN")
print("=" * 72)
print(f"{'feature':45s} {'corr':>7s} {'n':>5s} {'dir':>4s}")
print("-" * 72)
for col, r, n in win_corr:
    direction = "+" if r > 0 else "-"
    print(f"{col:45s} {r:+6.3f}  {n:5d}  {direction:>4s}")

# 2) همبستگی با رسیدن به TP1 (tp1_hit)
tp1_corr = top_correlations(done, "tp1_hit", top_n=15)
print("\n" + "=" * 72)
print("⚡ TOP 15 FEATURES CORRELATED WITH TP1 HIT")
print("=" * 72)
print(f"{'feature':45s} {'corr':>7s} {'n':>5s} {'dir':>4s}")
print("-" * 72)
for col, r, n in tp1_corr:
    direction = "+" if r > 0 else "-"
    print(f"{col:45s} {r:+6.3f}  {n:5d}  {direction:>4s}")

# 3) مقایسه میانگین و میانه بین Win و Non-Win
print("\n" + "=" * 72)
print("📊 WIN vs NON-WIN COMPARISON (mean & median)")
print("=" * 72)
wins = done[done["win"] == 1]
non_wins = done[done["win"] == 0]
print(f"Counts -> Wins: {len(wins)} | Non-Wins (incl. SL / TP1_THEN_SL): {len(non_wins)}")

key_features = [
    "rvol", "rsi", "body_atr", "atr_pct",
    "vp_poc_dist_pct", "entry_btc_score",
    "entry_vol_ratio_prev", "entry_close_pos",
    "oi_chg_1h_pct", "oi_chg_4h_pct", "bb_pct_b",
    "s1_htf4h_dist_ema200_pct", "s1_htf1d_dist_ema50_pct",
    "s1_cvd_slope10_pct", "s1_div_bull_count"
]

print(f"\n{'feature':28s} {'win_mean':>10s} {'nonw_mean':>10s} {'win_med':>10s} {'nonw_med':>10s}")
print("-" * 72)
for col in key_features:
    if col not in done.columns:
        continue
    w_s = pd.to_numeric(wins[col], errors="coerce")
    nw_s = pd.to_numeric(non_wins[col], errors="coerce")
    print(
        f"{col:28s} "
        f"{w_s.mean():10.3f} {nw_s.mean():10.3f} "
        f"{w_s.median():10.3f} {nw_s.median():10.3f}"
    )

# 4) مقایسه میانگین و میانه بین TP1 Hit و No TP1 Hit
print("\n" + "=" * 72)
print("⚡ TP1 HIT vs NO-TP1 COMPARISON (mean & median)")
print("=" * 72)
tp1_yes = done[done["tp1_hit"] == 1]
tp1_no = done[done["tp1_hit"] == 0]
print(f"Counts -> TP1 Hit: {len(tp1_yes)} | No TP1 Hit: {len(tp1_no)}")

print(f"\n{'feature':28s} {'tp1_mean':>10s} {'no_mean':>10s} {'tp1_med':>10s} {'no_med':>10s}")
print("-" * 72)
for col in key_features:
    if col not in done.columns:
        continue
    y_s = pd.to_numeric(tp1_yes[col], errors="coerce")
    n_s = pd.to_numeric(tp1_no[col], errors="coerce")
    print(
        f"{col:28s} "
        f"{y_s.mean():10.3f} {n_s.mean():10.3f} "
        f"{y_s.median():10.3f} {n_s.median():10.3f}"
    )

# 5) توزیع outcome در کل فایل و در سیگنال‌های تکمیل‌شده
print("\n" + "=" * 72)
print("📋 OUTCOME DISTRIBUTION (ALL ROWS)")
print("=" * 72)
print(df["outcome"].value_counts(dropna=False))

print("\n" + "=" * 72)
print("📋 OUTCOME DISTRIBUTION (COMPLETED SIGNALS)")
print("=" * 72)
print(done["outcome"].value_counts(dropna=False))
