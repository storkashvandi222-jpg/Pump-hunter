# OKX 1H Pine Signal Backtest

## What it does
- Fetches up to 90 days of completed 1H candles for the current top 150 live OKX USDT perpetual swaps by 24h volume proxy.
- Reconstructs the six signals from `1+2+BP+H`: E, LIGHTNING, HUNTER, BO, BOS_BUY, PUMP.
- Records every signal independently and preserves same-candle combinations.
- Tracks 1h, 4h, 8h, 12h and 24h close return, MFE and MAE.
- Produces CSV reports for signal types, combinations, sequential confluence, winners/losers and UTC sessions.

## Run
Python 3.10+ recommended.

```bash
python -m pip install -r requirements.txt
python okx_1h_pine_backtest.py
```

Optional environment variables:
- `DAYS=90`
- `TOP_N=150`
- `REQUEST_SLEEP=0.12`
- `OUTDIR=backtest_output`

Windows PowerShell example:
```powershell
$env:DAYS="90"
$env:TOP_N="150"
python .\okx_1h_pine_backtest.py
```

## Output
The script creates `backtest_output/` containing:
- `universe.csv`
- `signals.csv`
- `signal_candles_confluence.csv`
- `outcomes.csv`
- `signal_type_report.csv`
- `combinations_report.csv`
- `sequential_confluence.csv`
- `winners_vs_losers.csv`
- `session_report.csv`
- `diagnostics.json`
- `errors.log` (only if symbol requests fail)

## Important research limitations
1. The universe is the current top 150, not the historical top 150 on each date. This creates survivorship/universe bias.
2. The script uses completed 1H bars. The Pine BO condition does not require `barstate.isconfirmed`; this implementation deliberately waits for candle close to avoid intrabar/repainting ambiguity.
3. Higher-timeframe filters use completed 4H/1D/1W bars only. Exact TradingView `request.security` boundary behavior can differ.
4. This is a Python reconstruction, not yet a bar-by-bar parity-certified clone. Compare several symbols and dates against TradingView before treating results as definitive.
5. Outcome returns are measured from signal candle close. Next-hour open is logged separately but not used as the main return basis.
6. SL/TP checks use 1.5 ATR stop, 1.5 ATR TP1 and 3 ATR TP2 as reference diagnostics, not an optimized strategy. If SL and TP1 are both touched in the same 1H candle, it is marked `BOTH_SAME_BAR`.
7. Fees, funding, spread, slippage and liquidation are not included.
8. OKX data availability and listing age vary by instrument. Signals at the end of the sample without 24 hours of future candles are marked incomplete and excluded from complete-24h summary reports.

Research tool only; it does not place orders or connect to an account.
