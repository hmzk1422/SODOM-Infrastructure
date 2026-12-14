@echo off
set OFMR_USE_MATCHED_DB=1
set MATCHED_TAG=2025-06-30
python -u -m uets_cold.strategy.ofmr.ml_state_optimized > bt_out.txt 2> bt_err.txt