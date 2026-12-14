import pandas as pd
import numpy as np
import os

# پیدا کردن فایل CSV
csv_files = [f for f in os.listdir('.') if f.startswith('silent_analytics') and f.endswith('.csv')]
if not csv_files:
    print("❌ فایل silent_analytics.csv پیدا نشد!")
    exit(1)

print(f"✅ فایل پیدا شد: {csv_files[0]}")
df = pd.read_csv(csv_files[0])

print(f"\n📊 Total rows: {len(df)}")
print(f"📊 Columns: {len(df.columns)}")

done = df[df["status"] == "done"].copy()
print(f"\n✅ Completed signals: {len(done)}")

if len(done) < 5:
    print("❌ سیگنال کامل‌شده کافی نیست")
    exit(0)

done["win"] = done["outcome"].isin(["TP1", "TP2", "TP1_REACHED"]).astype(int)
print(f"🎯 Wins: {done['win'].sum()} / {len(done)} ({done['win'].mean()*100:.1f}%)")

feature_cols = [
    c for c in done.columns
    if c.startswith((
        "rvol", "rsi", "atr", "body_atr", "bb_", "cmf", "obv",
        "oi_", "funding", "vp_", "entry_", "s1_", "support_",
        "bull_", "quality_", "dist_"
    ))
    and done[c].dtype in ["float64", "int64"]
]

print(f"\n🔢 Numeric feature columns: {len(feature_cols)}")

results = []
for c in feature_cols:
    s = pd.to_numeric(done[c], errors="coerce")
    if s.notna().sum() < 10:
        continue
    if s.std() == 0:
        continue
    corr = s.corr(done["win"])
    if pd.notna(corr):
        results.append((c, round(corr, 3), int(s.notna().sum())))

results.sort(key=lambda x: abs(x[1]), reverse=True)

print("\n" + "="*70)
print("🏆 TOP 25 FEATURES CORRELATED WITH WIN")
print("="*70)
print(f"{'feature':45s} {'corr':>7s} {'n':>5s}")
print("-"*70)
for c, r, n in results[:25]:
    bar = "█" * int(abs(r) * 20)
    sign = "+" if r > 0 else "-"
    print(f"{c:45s} {r:+6.3f}  {n:5d}  {sign}{bar}")

print("\n" + "="*70)
print("📊 WIN vs LOSS COMPARISON (mean values)")
print("="*70)
wins = done[done["win"] == 1]
losses = done[done["win"] == 0]

key_features = [
    "rvol", "rsi", "body_atr", "atr_pct",
    "vp_poc_dist_pct", "entry_btc_score",
    "entry_vol_ratio_prev", "entry_close_pos",
    "s1_cvd_slope10_pct", "s1_div_bull_count",
    "money_flow_status"
]

print(f"\n{'feature':30s} {'win_mean':>12s} {'loss_mean':>12s} {'diff':>10s}")
print("-"*67)
for c in key_features:
    if c not in done.columns:
        continue
    w = pd.to_numeric(wins[c], errors="coerce").mean()
    l = pd.to_numeric(losses[c], errors="coerce").mean()
    diff = w - l
    print(f"{c:30s} {w:12.3f} {l:12.3f} {diff:+10.3f}")

print("\n✅ DONE")
