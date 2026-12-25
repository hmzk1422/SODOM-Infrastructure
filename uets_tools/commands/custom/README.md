# OFMR research vs playback check

`ofmr_backtest_vs_playback.py` runs the two OFMR evaluation paths on the same
BTCUSDT matched data and compares them:

1. **Research backtest** — `uets_cold.strategy.ofmr.ml_state_optimized`.
   It scores the saved state-space rows with the walk-forward fold models and
   writes `build/walk_forward_trade_log_v3.csv`.
2. **Playback** — the hot runtime path used by playback:
   `dev_test playback --folds` on `uets_db/matched/<SYMBOL>/merged_*.parquet`,
   called through `_ofmr_walk_forward_metrics`.

The command does not change either implementation. It writes the trade logs,
per-fold metrics, entry-timestamp overlap and data diagnostics under the
output directory (default `uets_db/playback/ofmr_backtest_vs_playback/`).

Run from the repository root:

```bash
# full comparison: rerun the research backtest, then playback
python uets_tools/commands/custom/ofmr_backtest_vs_playback.py

# reuse the backtest trade log from the last run (skips the state-space build)
python uets_tools/commands/custom/ofmr_backtest_vs_playback.py --backtest reuse

# only rerun playback against the existing backtest trade log
python uets_tools/commands/custom/ofmr_backtest_vs_playback.py --backtest reuse

# compare at another probability threshold
python uets_tools/commands/custom/ofmr_backtest_vs_playback.py \
  --backtest reuse --threshold 0.40
```

Outputs:

| File | Content |
|------|---------|
| `backtest_run.log` | full stdout of `ml_state_optimized` |
| `backtest_trades.csv` | research trades at the chosen threshold |
| `playback_trades.csv` | playback entries read from the playback timeline |
| `comparison.json` | aggregate, per-fold, decisions and diagnostics |
| `report.txt` | short human-readable summary |

`--skip-playback` stops after the backtest. `--output` selects another
directory.

On Windows the shared playback wrapper can exceed the command-line limit when
it passes one `--file` per merged hour. The default `--playback-launcher auto`
detects that case and calls the same Rust `dev_test playback --folds` engine
with `--matched-root` instead. `--playback-launcher runner` forces the shared
wrapper; `--playback-launcher direct` always uses `--matched-root`.

`--playback-nonstrict` stops passing the catalog `test_rows` and `train_rows`
to the Rust engine. Use it only when the catalog and the matched files are
known to differ; a strict mismatch is a data/catalog error, not a result.
