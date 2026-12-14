#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
1+2+BP+H | TWO-SIGNAL OKX USDT-SWAP research backtest
- 1H candles, 90 calendar days by default, top 150 swaps by current 24h quote volume.
- Tests ONLY LIGHTNING and BOS_BUY, using the existing reconstructed signal logic.
- Logs each signal independently and tracks forward outcomes for up to 24 hours.
- Research only: no orders are placed.
Dependencies: pip install requests pandas numpy
"""

from __future__ import annotations
import itertools
import json
import math
import os
import time
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import requests

BASE_URL = "https://www.okx.com"
BAR = "1H"
DAYS = int(os.getenv("DAYS", "90"))
TOP_N = int(os.getenv("TOP_N", "150"))
REQUEST_SLEEP = float(os.getenv("REQUEST_SLEEP", "0.12"))
OUTDIR = os.getenv("OUTDIR", "backtest_output")
# To avoid using today's top-150 universe as if it were historically top-150,
# set this explicitly in the report as a survivorship/universe limitation.
START_UTC = pd.Timestamp.now(tz="UTC").floor("h") - pd.Timedelta(days=DAYS)
END_UTC = pd.Timestamp.now(tz="UTC").floor("h")
SIGNAL_NAMES = ["LIGHTNING", "BOS_BUY"]
HORIZONS = [1, 4, 8, 12, 24]
SESSION_NAMES = ("ASIA", "LONDON", "NEW_YORK", "OTHER")
SESSION_TZ = "UTC"

session = requests.Session()
session.headers.update({"User-Agent": "1plus2-bp-h-research/1.0"})


def api_get(path: str, params: Optional[dict] = None, retries: int = 5) -> dict:
    url = BASE_URL + path
    last_error = None
    for attempt in range(retries):
        try:
            r = session.get(url, params=params, timeout=25)
            r.raise_for_status()
            data = r.json()
            if data.get("code") != "0":
                raise RuntimeError(f"OKX API error {data.get('code')}: {data.get('msg')}")
            return data
        except Exception as exc:
            last_error = exc
            time.sleep(min(2 ** attempt, 12))
    raise RuntimeError(f"Request failed: {url} params={params}: {last_error}")


def get_universe(top_n: int) -> pd.DataFrame:
    instruments = api_get("/api/v5/public/instruments", {"instType": "SWAP"})["data"]
    tickers = api_get("/api/v5/market/tickers", {"instType": "SWAP"})["data"]
    tmap = {x["instId"]: x for x in tickers}
    rows = []
    for inst in instruments:
        inst_id = inst.get("instId", "")
        if not inst_id.endswith("-USDT-SWAP") or inst.get("state") != "live":
            continue
        t = tmap.get(inst_id)
        if not t:
            continue
        try:
            # OKX ctVal is contracts' underlying value; volCcy24h is quote/base
            # currency volume depending on instrument. Use turnover24h when available.
            quote_turnover = float(t.get("volCcyQuote24h") or 0)
            if quote_turnover <= 0:
                quote_turnover = float(t.get("volCcy24h") or 0) * float(t.get("last") or 0)
            if quote_turnover <= 0:
                quote_turnover = float(t.get("vol24h") or 0) * float(inst.get("ctVal") or 1) * float(t.get("last") or 0)
            rows.append({
                "instId": inst_id,
                "baseCcy": inst.get("baseCcy"),
                "quoteCcy": inst.get("quoteCcy"),
                "last": float(t.get("last") or 0),
                "volume_24h_quote_proxy": quote_turnover,
            })
        except (TypeError, ValueError):
            continue
    df = pd.DataFrame(rows)
    if df.empty:
        raise RuntimeError("No live USDT-SWAP instruments returned by OKX.")
    return df.sort_values("volume_24h_quote_proxy", ascending=False).head(top_n).reset_index(drop=True)


def fetch_history(inst_id: str, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame:
    # OKX history-candles endpoint: paginate backward using `after`.
    all_rows = []
    after = None
    earliest_ms = int(start.timestamp() * 1000)
    latest_ms = int(end.timestamp() * 1000)
    for _ in range(40):
        params = {"instId": inst_id, "bar": BAR, "limit": "300"}
        if after is not None:
            params["after"] = str(after)
        data = api_get("/api/v5/market/history-candles", params)["data"]
        if not data:
            break
        all_rows.extend(data)
        oldest = min(int(x[0]) for x in data)
        if oldest <= earliest_ms:
            break
        next_after = oldest
        if next_after == after:
            break
        after = next_after
        time.sleep(REQUEST_SLEEP)
    if not all_rows:
        return pd.DataFrame()
    # [ts,o,h,l,c,vol,volCcy,volCcyQuote,confirm]
    df = pd.DataFrame(all_rows, columns=[
        "ts", "open", "high", "low", "close", "volume",
        "volCcy", "volCcyQuote", "confirm"
    ])
    df["ts"] = pd.to_datetime(pd.to_numeric(df["ts"]), unit="ms", utc=True)
    for col in ["open", "high", "low", "close", "volume", "volCcy", "volCcyQuote"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.drop_duplicates("ts").sort_values("ts").set_index("ts")
    df = df[(df.index >= start) & (df.index <= end)]
    # Only completed candles. OKX confirm=1 means completed.
    df = df[df["confirm"].astype(str) == "1"]
    return df[["open", "high", "low", "close", "volume", "volCcyQuote"]].dropna()


def ema(s: pd.Series, n: int) -> pd.Series:
    return s.ewm(span=n, adjust=False, min_periods=n).mean()


def rma(s: pd.Series, n: int) -> pd.Series:
    # Wilder's RMA (Pine ta.rma)
    return s.ewm(alpha=1 / n, adjust=False, min_periods=n).mean()


def true_range(df: pd.DataFrame) -> pd.Series:
    prev = df["close"].shift(1)
    return pd.concat([
        df["high"] - df["low"],
        (df["high"] - prev).abs(),
        (df["low"] - prev).abs()
    ], axis=1).max(axis=1)


def atr_calc(df: pd.DataFrame, n: int = 14) -> pd.Series:
    return rma(true_range(df), n)


def rsi_calc(close: pd.Series, n: int = 14) -> pd.Series:
    delta = close.diff()
    gain = rma(delta.clip(lower=0), n)
    loss = rma((-delta).clip(lower=0), n)
    rs = gain / loss.replace(0, np.nan)
    out = 100 - (100 / (1 + rs))
    out = out.where(loss.notna(), np.nan)
    out = out.mask((loss == 0) & (gain > 0), 100)
    out = out.mask((gain == 0) & (loss > 0), 0)
    return out


def dmi_adx(df: pd.DataFrame, n: int = 14) -> Tuple[pd.Series, pd.Series, pd.Series]:
    up = df["high"].diff()
    down = -df["low"].diff()
    plus_dm = pd.Series(np.where((up > down) & (up > 0), up, 0.0), index=df.index)
    minus_dm = pd.Series(np.where((down > up) & (down > 0), down, 0.0), index=df.index)
    tr_rma = rma(true_range(df), n)
    plus_di = 100 * rma(plus_dm, n) / tr_rma.replace(0, np.nan)
    minus_di = 100 * rma(minus_dm, n) / tr_rma.replace(0, np.nan)
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np.nan)
    adx = rma(dx, n)
    return plus_di, minus_di, adx


def confirmed_pivots(df: pd.DataFrame, left: int = 5, right: int = 5):
    # Pine ta.pivothigh/low confirms a pivot only after `right` bars.
    h, l = df["high"], df["low"]
    ph = pd.Series(np.nan, index=df.index)
    pl = pd.Series(np.nan, index=df.index)
    for i in range(left + right, len(df)):
        p = i - right
        wh = h.iloc[p-left:p+right+1]
        wl = l.iloc[p-left:p+right+1]
        if len(wh) == left + right + 1 and h.iloc[p] == wh.max() and (wh == h.iloc[p]).sum() == 1:
            ph.iloc[i] = h.iloc[p]
        if len(wl) == left + right + 1 and l.iloc[p] == wl.min() and (wl == l.iloc[p]).sum() == 1:
            pl.iloc[i] = l.iloc[p]
    return ph, pl


def add_higher_timeframe(df: pd.DataFrame) -> pd.DataFrame:
    # Resample only completed 4H/D/W bars and align their last completed value
    # to the next hourly bar to avoid lookahead.
    out = df.copy()
    for rule, tag in [("4h", "4h"), ("1D", "1d"), ("1W", "1w")]:
        agg = df.resample(rule, label="right", closed="right").agg({
            "open": "first", "high": "max", "low": "min",
            "close": "last", "volume": "sum"
        }).dropna()
        agg[f"ema50_{tag}"] = ema(agg["close"], 50)
        agg[f"bull_{tag}"] = agg["close"] > agg[f"ema50_{tag}"]
        # At timestamp t, use the last HTF bar that closed at or before t.
        out = pd.merge_asof(
            out.sort_index().reset_index().rename(columns={"index": "ts"}),
            agg[[f"bull_{tag}"]].sort_index().reset_index().rename(columns={"index": "ts"}),
            on="ts", direction="backward"
        ).set_index("ts")
    return out


def cooldown_mask(raw: pd.Series, bars: int, inclusive: bool = True) -> pd.Series:
    result = pd.Series(False, index=raw.index)
    last = None
    for i, (ts, val) in enumerate(raw.items()):
        if bool(val):
            if last is None or (i - last >= bars if inclusive else i - last > bars):
                result.iloc[i] = True
                last = i
    return result


def session_name(ts: pd.Timestamp) -> str:
    hour = ts.hour
    if 0 <= hour < 7:
        return "ASIA"
    if 7 <= hour < 13:
        return "LONDON"
    if 13 <= hour < 21:
        return "NEW_YORK"
    return "OTHER"


def build_features(df0: pd.DataFrame) -> pd.DataFrame:
    df = df0.copy()
    df["ema20"] = ema(df["close"], 20)
    df["ema50"] = ema(df["close"], 50)
    df["ema200"] = ema(df["close"], 200)
    df["rsi"] = rsi_calc(df["close"], 14)
    df["di_plus"], df["di_minus"], df["adx"] = dmi_adx(df, 14)
    df["atr"] = atr_calc(df, 14)
    df["vol_ma"] = df["volume"].rolling(20, min_periods=20).mean()
    df["vol_ratio"] = df["volume"] / df["vol_ma"].replace(0, np.nan)
    df["blue_line"] = df["low"].rolling(30, min_periods=30).min()
    df["dist_support_pct"] = (df["close"] - df["blue_line"]) / df["blue_line"] * 100
    df["dist_ema200_pct"] = (df["close"] - df["ema200"]) / df["ema200"] * 100
    df["htf_bull"] = df["close"] > df["ema200"]
    df["bull_candle"] = df["close"] > df["open"]
    candle_range = (df["high"] - df["low"]).clip(lower=1e-12)
    df["close_pos"] = (df["close"] - df["low"]) / candle_range

    ph, pl = confirmed_pivots(df, 5, 5)
    df["pivot_high_confirmed"] = ph
    df["pivot_low_confirmed"] = pl
    df["last_high"] = ph.ffill()
    df["last_low"] = pl.ffill()
    df["bos"] = (
        df["last_high"].notna()
        & (df["close"] > df["last_high"])
        & (df["close"].shift(1) <= df["last_high"])
    )
    df["higher_low"] = (
        df["last_low"].notna()
        & df["last_low"].shift(1).notna()
        & (df["last_low"] > df["last_low"].shift(1))
    )

    prev_swing_low = df["low"].rolling(20, min_periods=20).min().shift(1)
    df["sweep"] = (
        (df["low"] < prev_swing_low)
        & (df["close"] > prev_swing_low)
        & df["bull_candle"]
    )
    # Pine updates lastSweepBar only on confirmed candles.
    df["last_sweep_ts"] = pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns, UTC]")
    df["sweep_low"] = np.nan
    last_ts, last_low = pd.NaT, np.nan
    for ts, row in df.iterrows():
        if bool(row["sweep"]):
            last_ts, last_low = ts, row["low"]
        df.at[ts, "last_sweep_ts"] = last_ts
        df.at[ts, "sweep_low"] = last_low
    df["sweep_age"] = (df.index.to_series() - df["last_sweep_ts"]).dt.total_seconds() / 3600
    df["recent_sweep"] = df["sweep_age"].notna() & (df["sweep_age"] <= 10)

    # Pine's compression conditions.
    df["atr_avg20"] = df["atr"].rolling(20, min_periods=20).mean()
    df["atr_compression"] = df["atr"] < df["atr_avg20"] * 0.95
    basis = df["close"].rolling(20, min_periods=20).mean()
    dev = df["close"].rolling(20, min_periods=20).std(ddof=0) * 2
    df["bb_width"] = (dev * 2) / basis.replace(0, np.nan)
    df["bb_width_avg20"] = df["bb_width"].rolling(20, min_periods=20).mean()
    df["bb_compression"] = df["bb_width"] < df["bb_width_avg20"] * 0.85
    df["compression"] = df["atr_compression"] | df["bb_compression"]

    df["structure_score"] = (df["recent_sweep"] | df["higher_low"] | df["bos"]).astype(int)
    df["volume_score"] = (
        (df["vol_ratio"] >= 1.2) & df["bull_candle"] & (df["close_pos"] >= 0.60)
    ).astype(int)
    df["compression_score"] = df["compression"].astype(int)
    df["early_score"] = df["structure_score"] + df["volume_score"] + df["compression_score"]

    # Previous completed day/week/month highs; resample then shift one completed period.
    for rule, col in [("1D", "prev_day_high"), ("1W", "prev_week_high"), ("1MS", "prev_month_high")]:
        agg = df["high"].resample(rule, label="right", closed="right").max().shift(1)
        mapped = pd.merge_asof(
            pd.DataFrame({"ts": df.index}).sort_values("ts"),
            agg.rename("v").dropna().reset_index().rename(columns={"index": "ts"}),
            on="ts", direction="backward"
        )["v"].to_numpy()
        df[col] = mapped

    # BO uses previous weekly/monthly high and Pine volume > 1.5.
    cross_week = (df["close"] > df["prev_week_high"]) & (df["close"].shift(1) <= df["prev_week_high"])
    cross_month = (df["close"] > df["prev_month_high"]) & (df["close"].shift(1) <= df["prev_month_high"])
    bo_raw = (cross_week | cross_month) & (df["vol_ratio"] > 1.5) & df["bull_candle"]
    df["BO"] = cooldown_mask(bo_raw.fillna(False), 10, inclusive=True)

    # BOS BUY has a strict >10-bar cooldown (as in source).
    bosbuy_raw = (
        (df["recent_sweep"] | df["higher_low"])
        & df["bos"] & df["bull_candle"]
    )
    df["BOS_BUY"] = cooldown_mask(bosbuy_raw.fillna(False), 10, inclusive=False)

    early_raw = (
        (df["early_score"] >= 2)
        & df["rsi"].between(40, 78)
        & df["htf_bull"] & (df["close"] > df["ema50"])
    )
    df["E"] = cooldown_mask(early_raw.fillna(False), 8, inclusive=True)

    # PUMP: BOS + RSI + volume + price above chart-TF EMA200.
    pump_raw = (
        df["bos"] & df["rsi"].between(45, 75)
        & (df["vol_ratio"] >= 1.3) & df["htf_bull"]
    )
    df["PUMP"] = cooldown_mask(pump_raw.fillna(False), 10, inclusive=True)

    # Lightning: Pine's OB retest requires persistent OB values. Reconstruct
    # most recent OB from a BOS + strong bull candle + volume condition.
    ob_top = pd.Series(np.nan, index=df.index)
    ob_bottom = pd.Series(np.nan, index=df.index)
    active_top, active_bottom = np.nan, np.nan
    for i in range(len(df)):
        row = df.iloc[i]
        if bool(row["bos"]) and row["bull_candle"] and row["close"] - row["open"] >= row["atr"] * 0.5 and row["volume"] >= row["vol_ma"] * 1.2:
            found = None
            for off in range(1, 11):
                j = i - off
                if j >= 0 and df["close"].iloc[j] < df["open"].iloc[j]:
                    found = j
                    break
            if found is not None:
                active_top = df["open"].iloc[found]
                active_bottom = df["low"].iloc[found]
        ob_top.iloc[i], ob_bottom.iloc[i] = active_top, active_bottom
    df["ob_top"], df["ob_bottom"] = ob_top, ob_bottom
    ob_retest = (
        df["ob_top"].notna() & (df["low"] <= df["ob_top"])
        & (df["close"] >= df["ob_bottom"])
    )
    lightning_setup = (
        (df["recent_sweep"] | df["higher_low"] | ob_retest)
        & df["rsi"].between(45, 75)
        & (df["vol_ratio"] >= 1.0)
        & df["bull_candle"] & (df["close_pos"] >= 0.60)
        & df["htf_bull"]
    )
    df["LIGHTNING"] = cooldown_mask(lightning_setup.fillna(False), 8, inclusive=True)

    # Hunter: compression in prior bars, support distance, expansion, volume,
    # BOS/range break, pre-rise <=10%, optional EMA200 trend is disabled by default.
    bars_since_sq = pd.Series(np.nan, index=df.index)
    last_sq = None
    for i, (ts, val) in enumerate(df["compression"].shift(1).fillna(False).items()):
        if bool(val):
            last_sq = i
        if last_sq is not None:
            bars_since_sq.iloc[i] = i - last_sq
    df["bars_since_squeeze"] = bars_since_sq
    squeeze_recent = bars_since_sq.notna() & (bars_since_sq < 10)
    near_support = df["dist_support_pct"] <= 5.0
    body_atr = (df["close"] - df["open"]) / df["atr"].shift(1).replace(0, np.nan)
    explosive = (body_atr >= 1.5) & (df["close_pos"] >= 0.70)
    vol_spike = df["vol_ratio"] >= 2.5
    range_break = df["close"] > df["high"].rolling(10, min_periods=10).max().shift(1)
    struct_break = df["bos"] | range_break
    low_ref = df["low"].rolling(24, min_periods=24).min().shift(1)
    rise_before = (df["close"].shift(1) - low_ref) / low_ref * 100
    not_pumped = rise_before <= 10.0
    hunter_raw = (
        squeeze_recent & near_support & explosive & vol_spike
        & struct_break & not_pumped
    )
    df["HUNTER"] = cooldown_mask(hunter_raw.fillna(False), 12, inclusive=True)
    df["hunter_body_atr"] = body_atr
    df["rise_before_pct"] = rise_before

    # Lightweight Ichimoku used in source is SMA crossover, not traditional Ichimoku.
    tenkan = df["close"].rolling(9, min_periods=9).mean()
    kijun = df["close"].rolling(26, min_periods=26).mean()
    df["ichi_bull"] = (tenkan > kijun) & (tenkan.shift(1) <= kijun.shift(1))
    df["ichi_bear"] = (tenkan < kijun) & (tenkan.shift(1) >= kijun.shift(1))

    # Higher timeframe states: only completed HTF candles are used.
    df = add_higher_timeframe(df)
    return df


def build_signal_rows(inst_id: str, df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    sig_rows, candle_rows = [], []
    warmup = 220
    if len(df) <= warmup:
        return pd.DataFrame(), pd.DataFrame()
    for i in range(warmup, len(df)):
        row = df.iloc[i]
        active = [name for name in SIGNAL_NAMES if bool(row.get(name, False))]
        if not active:
            continue
        ts = df.index[i]
        combo = "+".join(active)
        context = {
            "instId": inst_id, "signal_time_utc": ts.isoformat(),
            "signal_bar_index": i, "signal_combo": combo,
            "signal_count": len(active),
            "open": row["open"], "high": row["high"], "low": row["low"], "close": row["close"],
            "volume": row["volume"], "vol_ratio": row["vol_ratio"],
            "rsi": row["rsi"], "adx": row["adx"], "di_plus": row["di_plus"], "di_minus": row["di_minus"],
            "atr": row["atr"], "atr_pct": row["atr"] / row["close"] * 100 if row["close"] else np.nan,
            "ema20": row["ema20"], "ema50": row["ema50"], "ema200": row["ema200"],
            "dist_ema200_pct": row["dist_ema200_pct"], "blue_line": row["blue_line"],
            "dist_support_pct": row["dist_support_pct"],
            "recent_sweep": bool(row["recent_sweep"]), "sweep_age_hours": row["sweep_age"],
            "sweep_low": row["sweep_low"], "bos": bool(row["bos"]),
            "higher_low": bool(row["higher_low"]), "early_score": row["early_score"],
            "structure_score": row["structure_score"], "volume_score": row["volume_score"],
            "compression_score": row["compression_score"], "compression": bool(row["compression"]),
            "hunter_body_atr": row["hunter_body_atr"], "rise_before_pct": row["rise_before_pct"],
            "bars_since_squeeze": row["bars_since_squeeze"],
            "htf_bull_chart_ema200": bool(row["htf_bull"]),
            "htf_4h_bull": row.get("bull_4h", np.nan),
            "htf_1d_bull": row.get("bull_1d", np.nan),
            "htf_1w_bull": row.get("bull_1w", np.nan),
            "ichi_bull_cross": bool(row["ichi_bull"]), "ichi_bear_cross": bool(row["ichi_bear"]),
            "session_utc": session_name(ts),
        }
        # Explicit independent row per signal; never collapse same-candle signals.
        for name in active:
            item = dict(context)
            item["signal_type"] = name
            item["signal_id"] = f"{inst_id}|{ts.isoformat()}|{name}"
            sig_rows.append(item)
        candle_rows.append(context)
    return pd.DataFrame(sig_rows), pd.DataFrame(candle_rows)


def add_outcomes(signals: pd.DataFrame, data_by_symbol: Dict[str, pd.DataFrame]) -> pd.DataFrame:
    if signals.empty:
        return signals
    out = []
    for _, sig in signals.iterrows():
        df = data_by_symbol[sig["instId"]]
        ts = pd.Timestamp(sig["signal_time_utc"])
        pos = df.index.get_indexer([ts])[0]
        rec = sig.to_dict()
        entry = float(sig["close"])
        rec["entry_signal_close"] = entry
        # Also report next-hour open as a separate execution reference.
        next_open = np.nan
        if pos + 1 < len(df):
            next_open = float(df["open"].iloc[pos + 1])
        rec["entry_next_open"] = next_open
        for h in HORIZONS:
            start = pos + 1
            stop = min(pos + h, len(df) - 1)
            available = max(0, stop - start + 1)
            complete = (pos + h < len(df))
            if available <= 0:
                highs = lows = closes = pd.Series(dtype=float)
            else:
                future = df.iloc[start:stop + 1]
                highs, lows, closes = future["high"], future["low"], future["close"]
            rec[f"complete_{h}h"] = bool(complete)
            rec[f"bars_available_{h}h"] = int(available)
            if available:
                rec[f"return_close_{h}h_pct"] = (float(closes.iloc[-1]) / entry - 1) * 100
                rec[f"mfe_{h}h_pct"] = (float(highs.max()) / entry - 1) * 100
                rec[f"mae_{h}h_pct"] = (float(lows.min()) / entry - 1) * 100
                rec[f"max_high_{h}h"] = float(highs.max())
                rec[f"min_low_{h}h"] = float(lows.min())
            else:
                rec[f"return_close_{h}h_pct"] = np.nan
                rec[f"mfe_{h}h_pct"] = np.nan
                rec[f"mae_{h}h_pct"] = np.nan
                rec[f"max_high_{h}h"] = np.nan
                rec[f"min_low_{h}h"] = np.nan
        # Fixed ATR-based reference outcomes for comparability; not a full execution simulation.
        atr_value = float(sig["atr"]) if pd.notna(sig["atr"]) else np.nan
        if pd.notna(atr_value) and entry > 0:
            sl = entry - 1.5 * atr_value
            tp1 = entry + 1.5 * atr_value
            tp2 = entry + 3.0 * atr_value
            rec.update({"ref_sl_1p5atr": sl, "ref_tp1_1p5atr": tp1, "ref_tp2_3atr": tp2})
            future24 = df.iloc[pos + 1:min(pos + 25, len(df))]
            hit_sl = hit_tp1 = hit_tp2 = False
            first_sl_tp1 = "NONE"
            for _, bar in future24.iterrows():
                sl_hit = bar["low"] <= sl
                tp1_hit = bar["high"] >= tp1
                tp2_hit = bar["high"] >= tp2
                if first_sl_tp1 == "NONE" and (sl_hit or tp1_hit):
                    first_sl_tp1 = "BOTH_SAME_BAR" if sl_hit and tp1_hit else ("SL" if sl_hit else "TP1")
                hit_sl |= sl_hit
                hit_tp1 |= tp1_hit
                hit_tp2 |= tp2_hit
            rec["hit_sl_24h"] = hit_sl
            rec["hit_tp1_24h"] = hit_tp1
            rec["hit_tp2_24h"] = hit_tp2
            rec["first_sl_vs_tp1_24h"] = first_sl_tp1
        else:
            rec.update({"ref_sl_1p5atr": np.nan, "ref_tp1_1p5atr": np.nan,
                        "ref_tp2_3atr": np.nan, "hit_sl_24h": np.nan,
                        "hit_tp1_24h": np.nan, "hit_tp2_24h": np.nan,
                        "first_sl_vs_tp1_24h": "NO_ATR"})
        out.append(rec)
    return pd.DataFrame(out)


def make_reports(outcomes: pd.DataFrame, candles: pd.DataFrame, universe: pd.DataFrame):
    os.makedirs(OUTDIR, exist_ok=True)
    if outcomes.empty:
        return
    complete = outcomes[outcomes["complete_24h"] == True].copy()
    # Per-signal report: all outcomes independently, 24h fully observed only.
    base = complete.groupby("signal_type").agg(
        signals=("signal_id", "count"),
        mean_ret_24h=("return_close_24h_pct", "mean"),
        median_ret_24h=("return_close_24h_pct", "median"),
        win_rate_24h=("return_close_24h_pct", lambda x: (x > 0).mean() * 100),
        mean_mfe_24h=("mfe_24h_pct", "mean"),
        mean_mae_24h=("mae_24h_pct", "mean"),
        tp1_hit_rate=("hit_tp1_24h", lambda x: pd.to_numeric(x, errors="coerce").mean() * 100),
        sl_hit_rate=("hit_sl_24h", lambda x: pd.to_numeric(x, errors="coerce").mean() * 100),
    ).reset_index()
    base.to_csv(os.path.join(OUTDIR, "signal_type_report.csv"), index=False)
    base.to_csv(os.path.join(OUTDIR, "two_signal_comparison.csv"), index=False)

    # Same-candle combinations.
    combo = candles.groupby(["signal_combo", "signal_count"]).size().reset_index(name="candle_count")
    combo_out = complete.groupby(["signal_combo", "signal_count"]).agg(
        signal_rows=("signal_id", "count"),
        mean_ret_24h=("return_close_24h_pct", "mean"),
        median_ret_24h=("return_close_24h_pct", "median"),
        win_rate_24h=("return_close_24h_pct", lambda x: (x > 0).mean() * 100),
        mean_mfe_24h=("mfe_24h_pct", "mean"),
        mean_mae_24h=("mae_24h_pct", "mean"),
    ).reset_index()
    combo = combo.merge(combo_out, on=["signal_combo", "signal_count"], how="left")
    combo.to_csv(os.path.join(OUTDIR, "combinations_report.csv"), index=False)

    # Sequential confirmations per symbol: prior signal type in preceding 1/3/5 candles.
    seq_rows = []
    for sym, g in candles.groupby("instId"):
        g = g.sort_values("signal_time_utc")
        for _, row in g.iterrows():
            t = pd.Timestamp(row["signal_time_utc"])
            for window in [1, 3, 5]:
                prev = g[(pd.to_datetime(g["signal_time_utc"], utc=True) < t) &
                         (pd.to_datetime(g["signal_time_utc"], utc=True) >= t - pd.Timedelta(hours=window))]
                if len(prev):
                    seq_rows.append({
                        "instId": sym, "signal_time_utc": row["signal_time_utc"],
                        "signal_combo": row["signal_combo"], "window_hours": window,
                        "prior_combos": "|".join(prev["signal_combo"].astype(str).tolist()),
                        "prior_signal_count": int(prev["signal_count"].sum())
                    })
    pd.DataFrame(seq_rows).to_csv(os.path.join(OUTDIR, "sequential_confluence.csv"), index=False)

    # Winners vs losers, split at positive/negative 24h return.
    complete["result_24h"] = np.where(complete["return_close_24h_pct"] > 0, "WIN",
                               np.where(complete["return_close_24h_pct"] < 0, "LOSS", "FLAT"))
    numeric_cols = ["vol_ratio", "rsi", "adx", "atr_pct", "dist_ema200_pct",
                    "dist_support_pct", "early_score", "sweep_age_hours",
                    "hunter_body_atr", "rise_before_pct"]
    wl = complete.groupby(["signal_type", "result_24h"])[numeric_cols].agg(["count", "mean", "median"])
    wl.to_csv(os.path.join(OUTDIR, "winners_vs_losers.csv"))

    # Session report.
    sess = complete.groupby(["signal_type", "session_utc"]).agg(
        count=("signal_id", "count"),
        mean_ret_24h=("return_close_24h_pct", "mean"),
        win_rate_24h=("return_close_24h_pct", lambda x: (x > 0).mean() * 100),
    ).reset_index()
    sess.to_csv(os.path.join(OUTDIR, "session_report.csv"), index=False)

    # Diagnostics: signal totals, coverage, data range.
    diagnostics = {
        "run_utc": datetime.now(timezone.utc).isoformat(),
        "requested_days": DAYS, "requested_top_n": TOP_N,
        "start_utc": START_UTC.isoformat(), "end_utc": END_UTC.isoformat(),
        "symbols_downloaded": int(universe["instId"].nunique()),
        "signal_rows": int(len(outcomes)),
        "fully_observed_24h_rows": int(len(complete)),
        "incomplete_24h_rows": int(len(outcomes) - len(complete)),
        "signal_counts": outcomes["signal_type"].value_counts().to_dict(),
        "limitations": [
            "Universe is selected by current 24h volume, not point-in-time historical volume; survivorship/universe bias exists.",
            "OKX history availability and listing age vary by instrument.",
            "Signal logic is reconstructed from Pine in Python; verify parity on selected chart examples.",
            "Pine BO condition is not barstate.isconfirmed; this research version records only completed hourly candles to avoid intrabar repaint.",
            "HTF data uses completed bars only; Pine request.security behavior can differ at HTF boundaries.",
            "Outcome return is close-to-close from signal candle close; next-hour open is separately recorded.",
            "SL/TP same-candle ambiguity is marked BOTH_SAME_BAR; no intrabar path is assumed.",
            "Fees, funding, spread, slippage and liquidation are not included."
        ]
    }
    with open(os.path.join(OUTDIR, "diagnostics.json"), "w", encoding="utf-8") as f:
        json.dump(diagnostics, f, ensure_ascii=False, indent=2, default=str)


def main():
    os.makedirs(OUTDIR, exist_ok=True)
    print(f"Fetching top {TOP_N} OKX USDT-SWAP instruments by current 24h volume...")
    universe = get_universe(TOP_N)
    universe.to_csv(os.path.join(OUTDIR, "universe.csv"), index=False)
    data_by_symbol = {}
    all_signals, all_candles = [], []
    for n, inst in enumerate(universe["instId"], 1):
        print(f"[{n}/{len(universe)}] {inst}")
        try:
            raw = fetch_history(inst, START_UTC, END_UTC)
            if len(raw) < 250:
                print(f"  Skip: only {len(raw)} candles")
                continue
            features = build_features(raw)
            data_by_symbol[inst] = features
            sig, candle = build_signal_rows(inst, features)
            if not sig.empty:
                all_signals.append(sig)
            if not candle.empty:
                all_candles.append(candle)
            time.sleep(REQUEST_SLEEP)
        except Exception as exc:
            print(f"  ERROR {inst}: {exc}")
            with open(os.path.join(OUTDIR, "errors.log"), "a", encoding="utf-8") as f:
                f.write(f"{inst}: {repr(exc)}\n")

    signals = pd.concat(all_signals, ignore_index=True) if all_signals else pd.DataFrame()
    candles = pd.concat(all_candles, ignore_index=True) if all_candles else pd.DataFrame()
    if signals.empty:
        print("No signals found. Check data retrieval or parameters.")
        universe.to_csv(os.path.join(OUTDIR, "universe.csv"), index=False)
        return
    print(f"Signals found: {len(signals)}. Calculating forward outcomes...")
    outcomes = add_outcomes(signals, data_by_symbol)
    signals.to_csv(os.path.join(OUTDIR, "signals.csv"), index=False)
    candles.to_csv(os.path.join(OUTDIR, "signal_candles_confluence.csv"), index=False)
    outcomes.to_csv(os.path.join(OUTDIR, "outcomes.csv"), index=False)
    make_reports(outcomes, candles, universe)
    print(f"Done. Results saved in: {OUTDIR}/")
    print("Files: universe.csv, signals.csv, signal_candles_confluence.csv, outcomes.csv,")
    print("       signal_type_report.csv, combinations_report.csv, sequential_confluence.csv,")
    print("       winners_vs_losers.csv, session_report.csv, two_signal_comparison.csv, diagnostics.json")


if __name__ == "__main__":
    main()
