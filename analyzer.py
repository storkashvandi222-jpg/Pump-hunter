"""SHORT_SCALP_DIR — Log Analyzer for short_scalp_dir_log.csv
=============================================================
Analyzes the scanner's CSV log to answer 4 questions:

  1. Which signals actually align with the SHORT direction (winning patterns)
  2. Which filter rules reduce losing signals
  3. What are the optimal entry / exit / stop levels
  4. What SHORT and LONG setups does the data support

Outputs:
  - Full report printed to stdout (captured by workflow → analyzer_report.txt → committed to GitHub)
  - Short summary sent to Telegram (if --telegram and env vars are set)

Usage:
    python analyzer.py
    python analyzer.py short_scalp_dir_log.csv
    python analyzer.py short_scalp_dir_log.csv --crypto-only
    python analyzer.py short_scalp_dir_log.csv --telegram
"""
import os
import sys
import io
import time
import json
import contextlib
import requests
import numpy as np
import pandas as pd

# ---------- args & config ----------
ARGS = sys.argv[1:]
TELEGRAM = "--telegram" in ARGS
CRYPTO_ONLY = "--crypto-only" in ARGS
ARGS = [a for a in ARGS if not a.startswith("--")]
LOG_FILE = ARGS[0] if ARGS else os.getenv("SCALP_LOG", "short_scalp_dir_log.csv")

TG_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TG_CHAT = os.getenv("TELEGRAM_CHAT_ID", "").strip()

pd.set_option("display.width", 260)
pd.set_option("display.max_columns", 90)

NUMERIC_COLS = [
    # outcomes
    "r15m", "r1h", "r4h", "r24h", "high_1h", "low_1h",
    "mfe_4h", "mae_4h", "mfe_24h", "mae_24h",
    "t_mfe_4h_min", "t_mae_4h_min", "t_mfe_24h_min", "t_mae_24h_min",
    # signal features
    "body_atr", "close_pos", "prev_body_atr", "upper_wick_atr", "band_dist_atr",
    "atr_pct", "chg_24h", "dist_high24h", "ema50_dist_atr",
    "rs_btc_4h", "rs_btc_24h", "btc_chg_24h",
    "funding_rate", "oi_usd", "market_up_pct", "n_signals",
    # order block
    "ob_low", "ob_high", "ob_dist_pct", "ob_inside",
    "ob_touch_1h", "ob_touch_4h", "ob_touch_24h",
    # squeeze
    "oi_chg_4h", "oi_chg_1h", "ls_ratio", "breakout_24h",
    "vol_ratio_20", "squeeze_score", "squeeze_checks",
    # resistance
    "res_price", "res_top", "res_dist_pct", "res_touches", "res_score",
    "res_quality_score", "res_rejections", "res_avg_reaction_atr",
    "res_last_reaction_atr", "res_avg_rejection_rvol", "res_freshness_bars",
    "res_independent_sources", "res_htf_confirm", "res_volume_confirm",
    "res_valid", "res_broken_low", "res_broken_top", "res_retests",
    # support
    "sup_price", "sup_dist_pct", "sup_touches", "sup_score",
    # history
    "chg_3d", "chg_7d", "dist_high7d", "dist_low7d",
    "ema200_1h_pct", "ema200_4h_pct",
    "listing_age_days", "prev_signals_7d", "hours_since_prev",
    "send_delay_min",
    # indicators
    "ichi_up", "ichi_bull_bars", "ichi_bear_bars", "green_arrow_bars",
    # zones
    "zone_res_low", "zone_res_high", "zone_res_dist_pct",
    "zone_sup_low", "zone_sup_high", "zone_sup_dist_pct",
    "zone_bars", "arrow_w4",
    # channel
    "ch_slope_atr", "ch_width_pct",
    "reg48_slope_atr", "reg48_pos",
    "reg168_slope_atr", "reg168_pos",
    # squeeze history
    "sq_hist_count", "sq_hist_max_pct", "sq_hist_hours_since", "sq_hist_bars",
    # trade plan
    "entry_limit", "stop_price",
    # ceiling
    "ceil_touches", "ceil_age_h", "ceil_width_atr", "ceil_dist_pct",
    # candle features
    "run4_atr", "green_before", "body3_atr", "close_pos3",
    "base_range_atr", "out_of_base",
    # star / confirm
    "star", "confirm", "confirm_price",
    "confirm_sweep", "confirm_engulf", "confirm_break", "confirm_candle",
    "m15_close_pos",
    # TF stats (coin + btc, 15m/1h/4h)
    "coin_15m_chg1", "coin_15m_chg4", "coin_15m_rsi", "coin_15m_rvol", "coin_15m_ema50_up",
    "coin_1h_chg1", "coin_1h_chg4", "coin_1h_rsi", "coin_1h_rvol", "coin_1h_ema50_up",
    "coin_4h_chg1", "coin_4h_chg4", "coin_4h_rsi", "coin_4h_rvol", "coin_4h_ema50_up",
    "btc_15m_chg1", "btc_15m_chg4", "btc_15m_rsi", "btc_15m_rvol", "btc_15m_ema50_up",
    "btc_1h_chg1", "btc_1h_chg4", "btc_1h_rsi", "btc_1h_rvol", "btc_1h_ema50_up",
    "btc_4h_chg1", "btc_4h_chg4", "btc_4h_rsi", "btc_4h_rvol", "btc_4h_ema50_up",
    # flow
    "spot_vol_ratio_1h", "spot_vol_ratio_24h", "premium_pct",
    "liq_short_usd_1h", "liq_short_usd_4h", "liq_truncated",
    "book_ask_usd_2pct", "book_bid_usd_2pct", "book_ask_bid_ratio",
    "taker_buy_sell",
    # flags
    "third_signal", "big_volume",
]


# ---------- load ----------
def load(path):
    df = pd.read_csv(path, low_memory=False)
    if "status" in df.columns:
        df = df[df["status"] == "done"].copy()
    if "candle_ts" in df.columns:
        df["candle_ts"] = pd.to_numeric(df["candle_ts"], errors="coerce")
    if CRYPTO_ONLY and "asset" in df.columns:
        df = df[df["asset"] == "Crypto"].copy()

    for c in NUMERIC_COLS:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")

    df = df.dropna(subset=["r1h"]).copy()
    if len(df) == 0:
        return df

    df["short_win_1h"] = (df["r1h"] < 0).astype(int)
    df["short_big_loss"] = (df["r1h"] >= 3).astype(int)
    df["short_strong_win"] = (df["r1h"] <= -2).astype(int)
    if "r4h" in df.columns:
        df["short_win_4h"] = ((df["r4h"] < 0) & df["r4h"].notna()).astype(int)
    else:
        df["short_win_4h"] = np.nan
    return df


# ---------- section 1: summary ----------
def summary(df):
    print("=" * 100)
    print(f"📊 SUMMARY — {len(df)} completed signals  (file: {LOG_FILE})")
    print("=" * 100)
    print(f"  SHORT win 1h (r1h < 0):       {df['short_win_1h'].mean()*100:5.1f}%")
    v4 = df["r4h"].dropna() if "r4h" in df.columns else pd.Series(dtype=float)
    if len(v4):
        print(f"  SHORT win 4h (r4h < 0):       {(v4 < 0).mean()*100:5.1f}%  (n={len(v4)})")
    print(f"  SHORT strong win (r1h<=-2):   {df['short_strong_win'].mean()*100:5.1f}%")
    print(f"  SHORT big loss  (r1h>=+3):    {df['short_big_loss'].mean()*100:5.1f}%")
    print(f"  avg r1h: {df['r1h'].mean():+.2f}%   median: {df['r1h'].median():+.2f}%")
    if len(v4):
        print(f"  avg r4h: {v4.mean():+.2f}%   median: {v4.median():+.2f}%")

    for col in ["asset", "risk", "btc_state", "delivery"]:
        if col in df.columns:
            print(f"\n  by {col}:")
            for val, n in df[col].value_counts().items():
                sub = df[df[col] == val]
                print(f"    {str(val):16s} n={n:4d}  wr1h={(sub['r1h'] < 0).mean()*100:5.1f}%  "
                      f"avg={sub['r1h'].mean():+6.2f}%")


# ---------- section 2: confirm ----------
def confirm_analysis(df):
    if "confirm" not in df.columns:
        return
    conf = pd.to_numeric(df["confirm"], errors="coerce")
    if conf.notna().sum() < 5:
        print("\n  ⚠️  Too few signals with confirm data — skipping")
        return

    print("\n" + "=" * 100)
    print("✅ CONFIRM MESSAGE — the scanner's second-stage weakness signal")
    print("=" * 100)
    print("  When confirm == 1, the scanner saw weakness within 4 candles after the signal.")
    print("  confirm_price is the price at that candle (a delayed, better entry for SHORT).\n")

    yes = df[conf == 1]
    no = df[conf == 0]

    for label, sub in [("CONFIRMED  (confirm==1)", yes), ("NOT CONFIRMED  (confirm==0)", no)]:
        if len(sub) == 0:
            continue
        print(f"  {label}:  n={len(sub)}")
        print(f"    wr1h={(sub['r1h'] < 0).mean()*100:5.1f}%   avg r1h={sub['r1h'].mean():+6.2f}%   "
              f"big_loss={(sub['r1h'] >= 3).mean()*100:4.1f}%")
        if "r4h" in sub.columns and sub["r4h"].notna().any():
            v4 = sub["r4h"].dropna()
            print(f"    wr4h={(v4 < 0).mean()*100:5.1f}%   avg r4h={v4.mean():+6.2f}%  (n={len(v4)})")

    if len(yes) >= 3 and "confirm_price" in yes.columns:
        imp = (yes["signal_price"].astype(float) - yes["confirm_price"].astype(float)) \
              / yes["signal_price"].astype(float) * 100
        print(f"\n  📉 Entry improvement when confirmed (signal_price → confirm_price):")
        print(f"    avg:    {imp.mean():+.2f}%")
        print(f"    median: {imp.median():+.2f}%")
        print(f"    p25:    {imp.quantile(0.25):+.2f}%   p75: {imp.quantile(0.75):+.2f}%")
        print(f"    (positive = confirm_price LOWER = better entry for SHORT)")

        if "confirm_candle" in yes.columns:
            vc = pd.to_numeric(yes["confirm_candle"], errors="coerce").value_counts().to_dict()
            print(f"\n  🕐 Confirm candle distribution (bars after signal):")
            for k in sorted(vc.keys()):
                sub = yes[pd.to_numeric(yes["confirm_candle"], errors="coerce") == k]
                print(f"    candle {int(k)}: n={int(vc[k]):3d}  wr1h={(sub['r1h'] < 0).mean()*100:5.1f}%  "
                      f"avg r1h={sub['r1h'].mean():+6.2f}%")

        print(f"\n  🎯 Weakness types:")
        for col in ["confirm_break", "confirm_engulf", "confirm_sweep"]:
            if col in yes.columns:
                c = pd.to_numeric(yes[col], errors="coerce")
                n1 = int((c == 1).sum())
                if n1 >= 3:
                    print(f"    {col:18s} n={n1:3d}  wr1h={(yes[c == 1]['r1h'] < 0).mean()*100:5.1f}%  "
                          f"avg r1h={yes[c == 1]['r1h'].mean():+6.2f}%")
                else:
                    print(f"    {col:18s} n={n1}  (too few)")


# ---------- section 3: feature correlation ----------
def feature_correlation(df):
    print("\n" + "=" * 100)
    print(f"📈 FEATURE CORRELATION with short_win_1h  (n={len(df)})")
    print("=" * 100)
    feats = [
        "body_atr", "close_pos", "prev_body_atr", "upper_wick_atr", "band_dist_atr",
        "atr_pct", "chg_24h", "ema50_dist_atr",
        "squeeze_score", "vol_ratio_20", "breakout_24h", "ls_ratio", "oi_chg_4h",
        "ob_inside", "res_valid", "res_touches", "res_rejections",
        "res_freshness_bars", "res_quality_score", "res_htf_confirm", "res_retests",
        "market_up_pct", "coin_1h_rsi", "coin_4h_rsi",
        "coin_1h_ema50_up", "coin_4h_ema50_up",
        "btc_1h_ema50_up", "btc_4h_ema50_up",
        "green_before", "body3_atr", "close_pos3", "run4_atr",
        "out_of_base", "m15_close_pos", "star", "confirm",
        "ceil_touches", "ceil_dist_pct",
        "spot_vol_ratio_1h", "premium_pct",
        "book_ask_bid_ratio", "taker_buy_sell",
    ]
    rows = []
    for f in feats:
        if f not in df.columns:
            continue
        sub = df[[f, "short_win_1h"]].dropna()
        if len(sub) < 20 or sub[f].nunique() < 2:
            continue
        corr = sub[f].corr(sub["short_win_1h"])
        try:
            bins = pd.qcut(sub[f], q=4, duplicates="drop")
            grp = sub.groupby(bins, observed=True)["short_win_1h"].mean()
            spread = float(grp.iloc[-1] - grp.iloc[0]) if len(grp) >= 2 else np.nan
        except Exception:
            spread = np.nan
        rows.append({"feature": f, "corr": round(corr, 3),
                     "spread_q4-q1": round(spread, 3) if pd.notna(spread) else np.nan,
                     "n": len(sub)})
    if not rows:
        print("  Not enough data.")
        return
    res = pd.DataFrame(rows).sort_values("corr", key=lambda s: s.abs(), ascending=False)
    print(res.to_string(index=False))


# ---------- section 4: filter search ----------
def filter_search(df):
    base = df["short_win_1h"].mean() * 100
    print("\n" + "=" * 100)
    print(f"🎯 FILTER SEARCH — baseline wr1h = {base:.1f}%  (n={len(df)})")
    print("=" * 100)

    def add(name, cond):
        try:
            mask = cond & df["r1h"].notna()
            sub = df[mask]
            if len(sub) < 3:
                return
            wr = (sub["r1h"] < 0).mean() * 100
            v4 = sub["r4h"].dropna() if "r4h" in sub.columns else pd.Series(dtype=float)
            wr4 = (v4 < 0).mean() * 100 if len(v4) else float("nan")
            big = (sub["r1h"] >= 3).mean() * 100
            avg = sub["r1h"].mean()
            mark = "✅" if wr > base + 5 else "❌" if wr < base - 5 else "  "
            print(f"  {mark} {name:50s} n={len(sub):4d}  wr1h={wr:5.1f}%  wr4h={wr4:5.1f}%  "
                  f"avg={avg:+6.2f}%  big_loss={big:4.1f}%")
        except Exception:
            pass

    if "res_valid" in df.columns:
        add("res_valid == 1 (valid zone above)", df["res_valid"] == 1)
        add("res_valid == 0 (no valid zone)", df["res_valid"] == 0)
    if "res_status" in df.columns:
        for s in ["ACTIVE", "WEAKENING", "UNCONFIRMED", "BROKEN", "NONE"]:
            add(f"res_status == {s}", df["res_status"] == s)
    if "res_rejections" in df.columns:
        add("res_rejections >= 2", df["res_rejections"] >= 2)
    if "res_freshness_bars" in df.columns:
        add("res_freshness >= 20", df["res_freshness_bars"] >= 20)
        add("res_freshness < 10", df["res_freshness_bars"] < 10)
    if "res_quality_score" in df.columns:
        add("res_quality >= 40", df["res_quality_score"] >= 40)
    if "res_htf_confirm" in df.columns:
        add("res_htf_confirm == 1", df["res_htf_confirm"] == 1)
    if "res_retests" in df.columns:
        add("res_retests == 0 (fresh level)", df["res_retests"] == 0)
        add("res_retests >= 1 (tested before)", df["res_retests"] >= 1)

    if "squeeze_score" in df.columns:
        for s in [0, 1, 2, 3, 4]:
            add(f"squeeze_score == {s}", df["squeeze_score"] == s)
        add("squeeze_score >= 2", df["squeeze_score"] >= 2)
        add("squeeze_score >= 3 (HIGH RISK)", df["squeeze_score"] >= 3)

    if "breakout_24h" in df.columns:
        add("breakout_24h == 0", df["breakout_24h"] == 0)
        add("breakout_24h == 1", df["breakout_24h"] == 1)

    if "vol_ratio_20" in df.columns:
        add("vol_ratio < 1", df["vol_ratio_20"] < 1)
        add("vol_ratio 1-2", (df["vol_ratio_20"] >= 1) & (df["vol_ratio_20"] < 2))
        add("vol_ratio 2-5", (df["vol_ratio_20"] >= 2) & (df["vol_ratio_20"] < 5))
        add("vol_ratio 5-10", (df["vol_ratio_20"] >= 5) & (df["vol_ratio_20"] < 10))
        add("vol_ratio >= 10 (climax)", df["vol_ratio_20"] >= 10)

    if "ob_inside" in df.columns:
        add("ob_inside == 1 (in Bear OB)", df["ob_inside"] == 1)
        add("ob_inside == 0", df["ob_inside"] == 0)

    if "body_atr" in df.columns:
        add("body_atr 1-2", (df["body_atr"] >= 1) & (df["body_atr"] < 2))
        add("body_atr 2-3", (df["body_atr"] >= 2) & (df["body_atr"] < 3))
        add("body_atr >= 3", df["body_atr"] >= 3)
    if "close_pos" in df.columns:
        add("close_pos >= 0.9", df["close_pos"] >= 0.9)
    if "upper_wick_atr" in df.columns:
        add("upper_wick >= 0.3", df["upper_wick_atr"] >= 0.3)
        add("upper_wick >= 0.5", df["upper_wick_atr"] >= 0.5)
    if "band_dist_atr" in df.columns:
        add("band_dist >= 2", df["band_dist_atr"] >= 2)
        add("band_dist >= 3", df["band_dist_atr"] >= 3)
        add("band_dist >= 4", df["band_dist_atr"] >= 4)

    if "btc_state" in df.columns:
        for s in ["Weak", "Strong", "Short Squeeze"]:
            add(f"btc_state == {s}", df["btc_state"] == s)
    if "market_up_pct" in df.columns:
        add("market_up < 40", df["market_up_pct"] < 40)
        add("market_up 40-60", (df["market_up_pct"] >= 40) & (df["market_up_pct"] < 60))
        add("market_up 60-80", (df["market_up_pct"] >= 60) & (df["market_up_pct"] < 80))
        add("market_up >= 80", df["market_up_pct"] >= 80)

    if "risk" in df.columns:
        for r in ["LOW", "MED", "HIGH"]:
            add(f"risk == {r}", df["risk"] == r)

    for who in ["coin", "btc"]:
        for tf in ["15m", "1h", "4h"]:
            col = f"{who}_{tf}_ema50_up"
            if col in df.columns:
                add(f"{col} == 0", df[col] == 0)
                add(f"{col} == 1", df[col] == 1)

    if "coin_1h_rsi" in df.columns:
        add("coin_1h_rsi > 70", df["coin_1h_rsi"] > 70)
        add("coin_1h_rsi > 75", df["coin_1h_rsi"] > 75)
    if "coin_4h_rsi" in df.columns:
        add("coin_4h_rsi > 70", df["coin_4h_rsi"] > 70)

    if "chg_24h" in df.columns:
        add("chg_24h >= 15", df["chg_24h"] >= 15)
        add("chg_24h >= 25", df["chg_24h"] >= 25)
        add("chg_24h < 10", df["chg_24h"] < 10)

    if "confirm" in df.columns:
        c = pd.to_numeric(df["confirm"], errors="coerce")
        add("confirm == 1 (weakness seen)", c == 1)
        add("confirm == 0 (no weakness)", c == 0)
    if "star" in df.columns:
        add("star == 1 (weak pre-candles)", pd.to_numeric(df["star"], errors="coerce") == 1)

    if "ceil_pos" in df.columns:
        for p in ["reached", "broke", "above", "below", "none"]:
            add(f"ceil_pos == {p}", df["ceil_pos"] == p)
    if "ceil_touches" in df.columns:
        add("ceil_touches == 0 (fresh ceiling)", df["ceil_touches"] == 0)
        add("ceil_touches >= 2", df["ceil_touches"] >= 2)

    if "green_before" in df.columns:
        add("green_before >= 2", df["green_before"] >= 2)
        add("green_before == 0", df["green_before"] == 0)
    if "body3_atr" in df.columns:
        add("body3 >= 0.8 (strong run-up)", df["body3_atr"] >= 0.8)
        add("body3 < 0.5 (weak run-up)", df["body3_atr"] < 0.5)
    if "out_of_base" in df.columns:
        add("out_of_base == 1 (above 24h range)", df["out_of_base"] == 1)
    if "m15_close_pos" in df.columns:
        add("m15_close_pos < 0.5 (backed off)", df["m15_close_pos"] < 0.5)
        add("m15_close_pos >= 0.5 (still strong)", df["m15_close_pos"] >= 0.5)

    if "ichi_up" in df.columns:
        add("ichi_up == 1", df["ichi_up"] == 1)
        add("ichi_up == 0", df["ichi_up"] == 0)
    if "ichi_bear_bars" in df.columns:
        add("ichi_bear_bars <= 5", df["ichi_bear_bars"] <= 5)

    if "asset" in df.columns:
        add("asset == Crypto", df["asset"] == "Crypto")
        add("asset == Stock", df["asset"] == "Stock")
    if "third_signal" in df.columns:
        add("third_signal == 1 (3rd+ in 24h)", df["third_signal"] == 1)
    if "big_volume" in df.columns:
        add("big_volume == 1", df["big_volume"] == 1)

    if "spot_vol_ratio_1h" in df.columns:
        add("spot_vol_ratio_1h < 0.3", df["spot_vol_ratio_1h"] < 0.3)
        add("spot_vol_ratio_1h >= 0.5", df["spot_vol_ratio_1h"] >= 0.5)
    if "premium_pct" in df.columns:
        add("premium > 0.1% (futures premium)", df["premium_pct"] > 0.1)
        add("premium < 0% (futures discount)", df["premium_pct"] < 0)
    if "book_ask_bid_ratio" in df.columns:
        add("book ask/bid >= 1.5 (sell wall)", df["book_ask_bid_ratio"] >= 1.5)
        add("book ask/bid < 1 (buy wall)", df["book_ask_bid_ratio"] < 1)


# ---------- section 5: composite filters ----------
def composite_filters(df):
    print("\n" + "=" * 100)
    print("🎯 COMPOSITE FILTERS — the best combinations")
    print("=" * 100)

    def add(label, cond):
        try:
            sub = df[cond & df["r1h"].notna()]
            if len(sub) < 3:
                print(f"  {label:64s} n={len(sub):3d}  (too few)")
                return
            wr = (sub["r1h"] < 0).mean() * 100
            bl = (sub["r1h"] >= 3).mean() * 100
            avg = sub["r1h"].mean()
            print(f"  {label:64s} n={len(sub):3d}  wr1h={wr:5.1f}%  avg={avg:+6.2f}%  big_loss={bl:4.1f}%")
        except Exception:
            pass

    has = lambda *cols: all(c in df.columns for c in cols)

    if has("res_valid", "squeeze_score", "ob_inside"):
        add("✅ HIGH: res_valid + sq<=1 + in_ob",
            (df["res_valid"] == 1) & (df["squeeze_score"] <= 1) & (df["ob_inside"] == 1))
        if "btc_state" in df.columns:
            add("✅ res_valid + sq<=1 + in_ob + btc_weak",
                (df["res_valid"] == 1) & (df["squeeze_score"] <= 1) &
                (df["ob_inside"] == 1) & (df["btc_state"] == "Weak"))
    if has("res_valid", "squeeze_score"):
        add("✅ res_valid + sq<=1", (df["res_valid"] == 1) & (df["squeeze_score"] <= 1))
    if has("res_valid", "ob_inside"):
        add("✅ res_valid + in_ob", (df["res_valid"] == 1) & (df["ob_inside"] == 1))
    if has("vol_ratio_20", "ob_inside"):
        add("✅ vol_climax (>=8x) + in_ob",
            (df["vol_ratio_20"] >= 8) & (df["ob_inside"] == 1))
    if has("res_valid", "coin_4h_ema50_up"):
        add("✅ res_valid + 4h_downtrend",
            (df["res_valid"] == 1) & (df["coin_4h_ema50_up"] == 0))
    if has("confirm", "res_valid"):
        c = pd.to_numeric(df["confirm"], errors="coerce")
        add("✅ confirm==1 + res_valid", (c == 1) & (df["res_valid"] == 1))
    if has("res_valid", "breakout_24h", "market_up_pct"):
        add("❌ res_unconf + breakout + broad_pump",
            (df["res_valid"] == 0) & (df["breakout_24h"] == 1) & (df["market_up_pct"] > 50))
    if has("btc_state", "squeeze_score"):
        add("❌ btc_squeeze + sq>=2",
            (df["btc_state"] == "Short Squeeze") & (df["squeeze_score"] >= 2))
    if has("res_valid", "squeeze_score", "market_up_pct"):
        add("❌ res_unconf + sq>=2 + mkt>60",
            (df["res_valid"] == 0) & (df["squeeze_score"] >= 2) & (df["market_up_pct"] > 60))


# ---------- section 6: optimal levels ----------
def optimal_levels(df):
    print("\n" + "=" * 100)
    print("📐 OPTIMAL ENTRY / EXIT / STOP — from winners' MAE & MFE")
    print("=" * 100)

    w = df[df["short_win_1h"] == 1].copy()
    if len(w) < 10:
        print(f"  ⚠️  Too few 1h winners (n={len(w)}). Need >= 10.")
        return

    has4 = ("mfe_4h" in w.columns and w["mfe_4h"].notna().sum() >= 10)
    if has4:
        w4 = w[w["mfe_4h"].notna() & w["mae_4h"].notna()]
        print(f"  Based on {len(w4)} winners with 4h MAE/MFE data\n")
        print("  MAE_4h (worst adverse rise, defines SL):")
        for q in [50, 75, 90, 95]:
            print(f"    p{q:>2}: {w4['mae_4h'].quantile(q/100):6.2f}%")
        print("\n  MFE_4h (best favourable fall, defines TP):")
        for q in [50, 75, 90]:
            print(f"    p{q:>2}: {w4['mfe_4h'].quantile(q/100):6.2f}%")
        print("\n  Fixed SL → % of winners stopped out:")
        for sl in [2, 3, 4, 5, 7, 10]:
            stopped = (w4["mae_4h"] >= sl).mean() * 100
            print(f"    SL = +{sl:>2}%   →  {stopped:5.1f}% of winners stopped out")
        p85 = w4["mae_4h"].quantile(0.85)
        p50_mfe = w4["mfe_4h"].quantile(0.50)
        p75_mfe = w4["mfe_4h"].quantile(0.75)
        print(f"\n  📌 Suggested (data-driven):")
        print(f"    SL ≈ +{p85:.2f}% (keeps ~85% of winners alive)")
        print(f"    TP1 ≈ -{p50_mfe:.2f}% (captures median winner)")
        print(f"    TP2 ≈ -{p75_mfe:.2f}% (captures 75% of winners' max)")

    if "atr_pct" in df.columns:
        atr_med = df["atr_pct"].median()
        print(f"\n  ATR(1h) median: {atr_med:.2f}%   p75: {df['atr_pct'].quantile(0.75):.2f}%")
        print(f"  ATR-based SL suggestions:")
        for mult in [1.0, 1.5, 2.0, 2.5]:
            print(f"    SL = +{mult}×ATR  ≈  +{atr_med*mult:.2f}%")

    if "confirm" in df.columns and "confirm_price" in df.columns:
        c = pd.to_numeric(df["confirm"], errors="coerce")
        confw = df[(c == 1) & (df["short_win_1h"] == 1) & df["confirm_price"].notna()]
        if len(confw) >= 5:
            imp = (confw["signal_price"].astype(float) - confw["confirm_price"].astype(float)) \
                  / confw["signal_price"].astype(float) * 100
            print(f"\n  📉 Entry improvement on confirmed WINNERS (n={len(confw)}):")
            print(f"    median: {imp.median():+.2f}%   avg: {imp.mean():+.2f}%")
            print(f"    → Entering at confirm_price gives ~{imp.median():.2f}% better fill on average")


# ---------- section 7: setup generator ----------
def build_short_setup(row):
    entry = float(row["signal_price"])
    atr_pct = float(row["atr_pct"]) if pd.notna(row.get("atr_pct")) else 2.0
    atr = entry * atr_pct / 100.0
    return {
        "entry": entry, "atr": atr, "atr_pct": atr_pct,
        "sl_1a":  entry + 1.0 * atr,
        "sl_1.5a": entry + 1.5 * atr,
        "sl_2a":  entry + 2.0 * atr,
        "sl_2.5a": entry + 2.5 * atr,
        "tp_1a": entry - 1.0 * atr,
        "tp_2a": entry - 2.0 * atr,
        "tp_3a": entry - 3.0 * atr,
        "tp_4a": entry - 4.0 * atr,
    }


def generate_setups(df, filter_mask=None, title="LATEST SHORT SETUPS", limit=12):
    print("\n" + "=" * 100)
    print(f"📋 {title}")
    print("=" * 100)
    sub = df if filter_mask is None else df[filter_mask]
    if len(sub) == 0:
        print("  No signals match this filter.")
        return
    sub = sub.sort_values("candle_ts", ascending=False).head(limit)

    for _, r in sub.iterrows():
        s = build_short_setup(r)
        win = "✅ WIN" if r["r1h"] < 0 else "❌ LOSS"
        sym = str(r["symbol"]).replace("-USDT-SWAP", "")
        r4 = f"{r['r4h']:+.2f}%" if "r4h" in r and pd.notna(r["r4h"]) else "n/a"
        conf = ""
        if "confirm" in r and pd.to_numeric(pd.Series([r["confirm"]]), errors="coerce").iloc[0] == 1:
            cp = r.get("confirm_price", "")
            if pd.notna(cp) and float(cp) > 0:
                imp = (s["entry"] - float(cp)) / s["entry"] * 100
                conf = f"  |  ✅ CONFIRMED at {float(cp):.6g} ({imp:+.2f}% better)"

        print(f"\n  #{sym}  @ {r['time_utc']}  |  {win}  |  r1h={r['r1h']:+.2f}%  r4h={r4}{conf}")
        print(f"    Entry (signal):  {s['entry']:.6g}")
        print(f"    SL  1.0×ATR:     {s['sl_1a']:.6g}  (+{(s['sl_1a']/s['entry']-1)*100:5.2f}%)")
        print(f"    SL  1.5×ATR:     {s['sl_1.5a']:.6g}  (+{(s['sl_1.5a']/s['entry']-1)*100:5.2f}%)")
        print(f"    SL  2.0×ATR:     {s['sl_2a']:.6g}  (+{(s['sl_2a']/s['entry']-1)*100:5.2f}%)")
        print(f"    TP1 1.0×ATR:     {s['tp_1a']:.6g}  ({(s['tp_1a']/s['entry']-1)*100:5.2f}%)")
        print(f"    TP2 2.0×ATR:     {s['tp_2a']:.6g}  ({(s['tp_2a']/s['entry']-1)*100:5.2f}%)")
        print(f"    TP3 3.0×ATR:     {s['tp_3a']:.6g}  ({(s['tp_3a']/s['entry']-1)*100:5.2f}%)")
        flags = []
        for f, v in [("res_valid", "res_valid"), ("sq", "squeeze_score"),
                     ("vol", "vol_ratio_20"), ("ob_in", "ob_inside"),
                     ("risk", "risk"), ("btc", "btc_state")]:
            if v in r and pd.notna(r[v]) and r[v] != "":
                flags.append(f"{f}={r[v]}")
        print(f"    flags: {' | '.join(flags)}")


# ---------- section 8: LONG from failed shorts ----------
def long_from_failed_shorts(df):
    print("\n" + "=" * 100)
    print("🔺 LONG CANDIDATES — analysis from signals where SHORT failed and price rose")
    print("=" * 100)

    failed = df[df["r1h"] >= 3].copy()
    if len(failed) < 5:
        print(f"  ⚠️  Too few failed shorts (r1h >= +3%): n={len(failed)}. Need more data.")
        return

    print(f"  n={len(failed)} signals failed as SHORT (r1h >= +3%)")
    print(f"  avg r1h: {failed['r1h'].mean():+.2f}%")
    if "r4h" in failed.columns and failed["r4h"].notna().any():
        v4 = failed["r4h"].dropna()
        print(f"  avg r4h: {v4.mean():+.2f}%  (n={len(v4)})")

    print("\n  Feature comparison: failed shorts vs all signals")
    print(f"  {'feature':28s} {'failed_median':>14s} {'all_median':>12s} {'diff':>10s}")
    for f in ["breakout_24h", "vol_ratio_20", "squeeze_score", "ob_inside",
              "res_valid", "coin_1h_ema50_up", "coin_4h_ema50_up",
              "coin_1h_rsi", "coin_4h_rsi", "market_up_pct",
              "chg_24h", "body_atr", "band_dist_atr", "out_of_base"]:
        if f not in df.columns:
            continue
        try:
            a = failed[f].dropna().median()
            b = df[f].dropna().median()
            print(f"  {f:28s} {a:14.2f} {b:12.2f} {a-b:+10.2f}")
        except Exception:
            pass

    if "btc_state" in failed.columns:
        print(f"\n  btc_state distribution among failed shorts: "
              f"{failed['btc_state'].value_counts().head(3).to_dict()}")

    if all(c in df.columns for c in ["breakout_24h", "vol_ratio_20", "squeeze_score",
                                      "ob_inside", "coin_4h_ema50_up"]):
        print("\n  Candidate LONG filters (test LONG win rate = r1h > 0):")
        candidates = [
            ("breakout + vol>=2x",
             (df["breakout_24h"] == 1) & (df["vol_ratio_20"] >= 2)),
            ("breakout + squeeze>=2",
             (df["breakout_24h"] == 1) & (df["squeeze_score"] >= 2)),
            ("breakout + 4h_uptrend",
             (df["breakout_24h"] == 1) & (df["coin_4h_ema50_up"] == 1)),
            ("breakout + squeeze>=2 + 4h_uptrend",
             (df["breakout_24h"] == 1) & (df["squeeze_score"] >= 2) &
             (df["coin_4h_ema50_up"] == 1)),
            ("breakout + vol>=2x + squeeze>=2 + 4h_uptrend",
             (df["breakout_24h"] == 1) & (df["vol_ratio_20"] >= 2) &
             (df["squeeze_score"] >= 2) & (df["coin_4h_ema50_up"] == 1)),
            ("breakout + res_valid==0 + vol>=2x",
             (df["breakout_24h"] == 1) & (df["res_valid"] == 0) & (df["vol_ratio_20"] >= 2)),
        ]
        for label, cond in candidates:
            sub = df[cond & df["r1h"].notna()]
            if len(sub) < 3:
                continue
            long_wr = (sub["r1h"] > 0).mean() * 100
            avg = sub["r1h"].mean()
            print(f"    {label:56s} n={len(sub):3d}  LONG wr1h={long_wr:5.1f}%  avg r1h={avg:+6.2f}%")

        strong = df[(df["breakout_24h"] == 1) & (df["vol_ratio_20"] >= 2) &
                    (df["squeeze_score"] >= 2) & (df["coin_4h_ema50_up"] == 1) &
                    df["r1h"].notna()]
        if len(strong) >= 3:
            print(f"\n  🔺 Recommended LONG filter: breakout=1 + vol>=2x + squeeze>=2 + 4h_uptrend")
            print(f"     LONG win rate (r1h > 0): {(strong['r1h'] > 0).mean()*100:.1f}%")
            print(f"     avg r1h: {strong['r1h'].mean():+.2f}%   n={len(strong)}")
            w = strong[strong["r1h"] > 0]
            if len(w) >= 5 and "mae_24h" in w.columns and "mfe_24h" in w.columns:
                print(f"\n     For a LONG using SHORT-log's inverted metrics:")
                print(f"       LONG favourable = SHORT's MAE_24h (price rise)")
                print(f"       LONG adverse    = SHORT's MFE_24h (price fall)")
                print(f"       Median LONG gain  (log MAE_24h): {w['mae_24h'].median():.2f}%")
                print(f"       Median LONG draw  (log MFE_24h): {w['mfe_24h'].median():.2f}%")
                atr_med = df["atr_pct"].median() if "atr_pct" in df.columns else 2.0
                print(f"\n     Suggested LONG levels (mirror of SHORT):")
                print(f"       SL = -1.5 × ATR(1h)  ≈ -{atr_med*1.5:.2f}%")
                print(f"       TP1 = +2.0 × ATR     ≈ +{atr_med*2:.2f}%")
                print(f"       TP2 = +3.0 × ATR     ≈ +{atr_med*3:.2f}%")
                print(f"       TP3 = +4.0 × ATR     ≈ +{atr_med*4:.2f}%")


# ---------- section 9: export weights ----------
def export_weights(df):
    print("\n" + "=" * 100)
    print("💾 SUGGESTED CONFIDENCE WEIGHTS  (for the newer scanner's confidence_score)")
    print("=" * 100)

    base = df["short_win_1h"].mean()
    weights = {}

    def add(name, cond):
        try:
            sub = df[cond & df["r1h"].notna()]
            if len(sub) < 8:
                return
            wr = (sub["r1h"] < 0).mean()
            lift = (wr - base) * 100
            weights[name] = round(lift * 0.5, 1)
        except Exception:
            pass

    if "ob_inside" in df.columns:
        add("in_ob", df["ob_inside"] == 1)
    if "res_valid" in df.columns:
        add("res_valid", df["res_valid"] == 1)
    if "res_touches" in df.columns:
        add("res_touches>=2", df["res_touches"] >= 2)
    if "res_rejections" in df.columns:
        add("res_rej>=2", df["res_rejections"] >= 2)
    if "res_freshness_bars" in df.columns:
        add("res_fresh>=20", df["res_freshness_bars"] >= 20)
    if "res_htf_confirm" in df.columns:
        add("res_htf_confirm", df["res_htf_confirm"] == 1)
    if "squeeze_score" in df.columns:
        add("sq==0", df["squeeze_score"] == 0)
        add("sq>=2_penalty", df["squeeze_score"] >= 2)
        add("sq>=3_penalty", df["squeeze_score"] >= 3)
    if "vol_ratio_20" in df.columns:
        add("vol_climax>=8", df["vol_ratio_20"] >= 8)
        add("vol_low<2_penalty", df["vol_ratio_20"] < 2)
    if "body_atr" in df.columns:
        add("body>4_penalty", df["body_atr"] > 4)
    if "band_dist_atr" in df.columns:
        add("band>=3", df["band_dist_atr"] >= 3)
    if "upper_wick_atr" in df.columns:
        add("uw>=0.3", df["upper_wick_atr"] >= 0.3)
    if "btc_state" in df.columns:
        add("btc_weak", df["btc_state"] == "Weak")
        add("btc_strong_penalty", df["btc_state"] == "Strong")
        add("btc_squeeze_penalty", df["btc_state"] == "Short Squeeze")
    if "coin_4h_ema50_up" in df.columns:
        add("4h_downtrend", df["coin_4h_ema50_up"] == 0)
        add("4h_uptrend_penalty", df["coin_4h_ema50_up"] == 1)
    if "coin_1h_rsi" in df.columns:
        add("1h_rsi>75", df["coin_1h_rsi"] > 75)
    if "market_up_pct" in df.columns:
        add("mkt<50", df["market_up_pct"] < 50)
        add("mkt>70_penalty", df["market_up_pct"] > 70)
    if "breakout_24h" in df.columns:
        add("breakout_penalty", df["breakout_24h"] == 1)
    if "confirm" in df.columns:
        c = pd.to_numeric(df["confirm"], errors="coerce")
        add("confirm==1", c == 1)
    if "star" in df.columns:
        add("star==1", pd.to_numeric(df["star"], errors="coerce") == 1)
    if "risk" in df.columns:
        add("risk_LOW", df["risk"] == "LOW")
        add("risk_HIGH_penalty", df["risk"] == "HIGH")

    print(json.dumps(weights, indent=2, ensure_ascii=False))
    print(f"\n  baseline wr1h = {base*100:.1f}%")
    print(f"  Add weights for satisfied conditions. HIGH ≥ 70, MEDIUM ≥ 50, else LOW.")


# ---------- telegram summary ----------
def send_telegram_summary(text):
    """ارسال خلاصه به تلگرام؛ اگر توکن یا چت‌آیدی نبود، بی‌صدا رد می‌شود."""
    if not TG_TOKEN or not TG_CHAT:
        print("⚠️ TELEGRAM_BOT_TOKEN یا TELEGRAM_CHAT_ID تنظیم نشده — ارسال تلگرام رد شد")
        return
    text = text.strip()
    if not text:
        return
    if len(text) > 3800:
        text = text[:3800] + "\n... (کوتاه شد)"

    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    for attempt in range(3):
        try:
            r = requests.post(url, json={"chat_id": TG_CHAT, "text": text}, timeout=30)
            if r.ok and r.json().get("ok"):
                print("✅ خلاصه به تلگرام ارسال شد")
                return
            print(f"⚠️ خطای تلگرام HTTP {r.status_code}: {r.text[:200]}", file=sys.stderr)
            if r.status_code == 429:
                time.sleep(float(r.json().get("parameters", {}).get("retry_after", 5)))
        except Exception as exc:
            print(f"⚠️ خطای ارسال تلگرام: {exc}", file=sys.stderr)
        time.sleep(2 * (attempt + 1))


# ---------- main ----------
def main():
    if not os.path.exists(LOG_FILE):
        print(f"❌ فایل پیدا نشد: {LOG_FILE}")
        print("فایل‌های CSV موجود:")
        for f in sorted(os.listdir(".")):
            if f.endswith(".csv"):
                print(f"  - {f}")
        sys.exit(1)

    df = load(LOG_FILE)
    if len(df) == 0:
        print("❌ سیگنال تکمیل‌شده‌ای (status==done با r1h) در لاگ نیست.")
        sys.exit(1)
    if len(df) < 20:
        print(f"⚠️ فقط {len(df)} سیگنال تکمیل‌شده وجود دارد — تحلیل تقریبی است (حداقل ۲۰ و ایده‌آل ۱۰۰+).\n")

    # جمع‌آوری کل خروجی تحلیل در بافر
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        summary(df)
        confirm_analysis(df)
        feature_correlation(df)
        filter_search(df)
        composite_filters(df)
        optimal_levels(df)
        generate_setups(df, title="LATEST SHORT SETUPS (unfiltered)")

        if all(c in df.columns for c in ["res_valid", "squeeze_score", "ob_inside"]):
            high = (df["res_valid"] == 1) & (df["squeeze_score"] <= 1) & (df["ob_inside"] == 1)
            if high.sum() >= 3:
                generate_setups(
                    df,
                    filter_mask=high,
                    title="HIGH-QUALITY SHORT SETUPS (res_valid + sq<=1 + in_OB)",
                )

        long_from_failed_shorts(df)
        export_weights(df)

    report_text = buf.getvalue()

    # چاپ کامل در stdout → tee → analyzer_report.txt → کامیت در گیت‌هاب
    print(report_text)

    # خلاصه به تلگرام
    if TELEGRAM:
        lines = []
        lines.append("📊 خلاصه تحلیل هفتگی SHORT_SCALP_DIR\n")
        lines.append(f"📁 فایل: {os.path.basename(LOG_FILE)}\n")
        lines.append(f"🔢 سیگنال‌های تکمیل‌شده: {len(df)}\n")

        wr1 = (df["r1h"] < 0).mean() * 100
        lines.append(f"✅ نرخ برد ۱ ساعته: {wr1:.1f}%\n")

        if "r4h" in df.columns and df["r4h"].notna().any():
            wr4 = (df["r4h"].dropna() < 0).mean() * 100
            lines.append(f"✅ نرخ برد ۴ ساعته: {wr4:.1f}%\n")

        lines.append(f"📉 میانگین r1h: {df['r1h'].mean():+.2f}%\n")
        if "r4h" in df.columns and df["r4h"].notna().any():
            lines.append(f"📉 میانگین r4h: {df['r4h'].dropna().mean():+.2f}%\n")

        if all(c in df.columns for c in ["res_valid", "squeeze_score", "ob_inside"]):
            high = df[(df["res_valid"] == 1) & (df["squeeze_score"] <= 1) & (df["ob_inside"] == 1)]
            if len(high) > 0:
                lines.append(
                    f"🎯 ستاپ‌های باکیفیت: {len(high)} "
                    f"(نرخ برد ۱ساعته: {(high['r1h'] < 0).mean()*100:.1f}%)\n"
                )

        lines.append("\n📄 تحلیل کامل در GitHub ذخیره شد: analyzer_report.txt")
        send_telegram_summary("".join(lines))


if __name__ == "__main__":
    main()
