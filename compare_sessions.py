"""مقایسه عملکرد سیگنال‌ها بر اساس جلسه معاملاتی و ساعت UTC."""
import os, sys
import pandas as pd
import numpy as np

LOG = os.getenv("TEST_LONG_LOG", "test_long_signals.csv")

def main():
    if not os.path.exists(LOG):
        print(f"لاگ پیدا نشد: {LOG}"); return
    df = pd.read_csv(LOG)
    if df.empty:
        print("لاگ خالی است."); return

    df = df[df["out_24h"].notna() & (df["out_24h"] != "")]
    if df.empty:
        print("هنوز سیگنالی به ۲۴ ساعت نرسیده."); return

    def realized_R(row):
        o = str(row["out_24h"])
        if o == "TP2": return 3.0
        if o == "TP1": return 1.5
        if o == "SL":  return -1.0
        if o == "none":
            r = pd.to_numeric(row["r_24h"], errors="coerce")
            price = pd.to_numeric(row["price"], errors="coerce")
            stop = pd.to_numeric(row["stop"], errors="coerce")
            if pd.isna(r) or pd.isna(price) or pd.isna(stop) or price <= stop: return np.nan
            risk_pct = (price - stop) / price
            return (r / 100.0) / risk_pct
        return np.nan

    df["R"] = df.apply(realized_R, axis=1)

    print("\n📊 مقایسه جلسات معاملاتی\n" + "="*70)
    grp = df.groupby("session_utc").agg(
        n=("R", "count"),
        win_rate=("R", lambda x: (x > 0).mean()*100),
        avg_R=("R", "mean"),
        total_R=("R", "sum"),
        tp1_rate=("out_24h", lambda x: (x == "TP1").mean()*100),
        tp2_rate=("out_24h", lambda x: (x == "TP2").mean()*100),
        sl_rate=("out_24h", lambda x: (x == "SL").mean()*100),
    ).round(2).sort_values("avg_R", ascending=False)
    print(grp.to_string())

    print("\n🕐 مقایسه ساعتی (UTC)\n" + "="*70)
    df["hour_utc"] = pd.to_numeric(df["hour_utc"], errors="coerce")
    hourly = df.dropna(subset=["hour_utc"]).groupby(df["hour_utc"].astype(int)).agg(
        n=("R", "count"),
        win_rate=("R", lambda x: (x > 0).mean()*100),
        avg_R=("R", "mean"),
    ).round(2).sort_values("avg_R", ascending=False)
    print(hourly.to_string())

    print("\n" + "="*70)
    print(f"کل سیگنال‌های ارزیابی‌شده: {len(df)}")
    best = grp.index[0] if len(grp) else "N/A"
    print(f"بهترین جلسه: {best}")
    overall = df["R"].mean()
    print(f"میانگین R کل: {overall:.2f}")

if __name__ == "__main__":
    main()
