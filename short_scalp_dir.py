import os
import numpy as np
import pandas as pd

SCALP_COMBO_B_ENABLED = os.getenv("SCALP_COMBO_B_ENABLED", "1").strip() == "1"
SCALP_COMBO_B_BODY_ATR = float(os.getenv("SCALP_COMBO_B_BODY_ATR", "1.0"))
SCALP_COMBO_B_CLOSE_POS = float(os.getenv("SCALP_COMBO_B_CLOSE_POS", "0.8"))
SCALP_COMBO_B_PREV_BODY_ATR = float(os.getenv("SCALP_COMBO_B_PREV_BODY_ATR", "0.9"))


def detect_live_arrow(df_1h, h_smooth=8.0, mult=3.0):
    """Returns 'ARROW_LONG' / 'ARROW_SHORT' / None for the last closed candle."""
    if df_1h is None or len(df_1h) < 250:
        return None
    src = df_1h["close"].to_numpy(dtype=float)[-500:][::-1]
    n = len(src)
    idx = np.arange(n, dtype=float)
    k = np.exp(-((idx[:, None] - idx[None, :]) ** 2) / (2.0 * h_smooth * h_smooth))
    y = (k @ src) / k.sum(axis=1)
    sae = float(np.abs(src - y).sum()) / (n - 1) * mult
    if src[0] < y[0] - sae and src[1] > y[0] - sae:
        return "ARROW_LONG"
    if src[0] > y[0] + sae and src[1] < y[0] + sae:
        return "ARROW_SHORT"
    return None


def detect_short_scalp_combo_b(df_1h):
    if not SCALP_COMBO_B_ENABLED or df_1h is None or len(df_1h) < 252:
        return None
    if detect_live_arrow(df_1h) != "ARROW_SHORT":
        return None
    d = df_1h.reset_index(drop=True)
    last, prev = d.iloc[-1], d.iloc[-2]
    atr = safe_float(last.get("atr"), np.nan)
    if not (np.isfinite(atr) and atr > 0):
        return None
    o, h, l, c = map(safe_float, (last["open"], last["high"], last["low"], last["close"]))
    rng = h - l
    if rng <= 0:
        return None
    body_atr = abs(c - o) / atr
    close_pos = (c - l) / rng
    prev_body_atr = abs(safe_float(prev["close"]) - safe_float(prev["open"])) / atr
    if (
        body_atr >= SCALP_COMBO_B_BODY_ATR
        and close_pos >= SCALP_COMBO_B_CLOSE_POS
        and prev_body_atr <= SCALP_COMBO_B_PREV_BODY_ATR
    ):
        return {"body_atr": body_atr, "close_pos": close_pos, "prev_body_atr": prev_body_atr}
    return None
