# Native GP Feature Pipeline

```
SODOM version : v1.0.0
Author        : Himaska Lin
```

`uets_tools/pipelines/gp` is the Rust-backed genetic-programming feature
adapter used by the OFMR MoE strategy. It converts causal primitive and
engineered market observations into normalized GP terminals, searches for
bounded expression features, evaluates formula trees consistently on every row,
and passes the selected feature columns to the downstream OOD and horizon
stages.

> NOTE: This project has been phased out in favor of focusing on OFMR.

GPCore is an adaptation of [gplearn](https://github.com/trevorstephens/gplearn) originally created by [trevorstephens](https://github.com/trevorstephens), tailored specifically to our Mixture-of-Experts (MoE) strategy.

The design is guided by two primary considerations:

- MoE-oriented feature discovery: Our strategy discretizes market regimes using progressively finer combinations of uncorrelated features. While gplearn employs mechanisms such as parsimony pressure and hoist mutation to control expression complexity and prevent tree bloat, GPCore makes complexity control configurable, allowing us to adjust the trade-off between expression simplicity and feature-search breadth.

- Expanded operator library: GPCore extends beyond elementary mathematical operations to include statistical and temporal operators such as max, min, mean, and standard deviation. These additional primitives enable the discovery of more diverse time-series relationships, with configurable parameters such as rolling-window lengths where applicable.


## Current implementation status

The native Rust search engine is implemented. `gpcore` normalizes terminals,
generates bounded causal expression candidates, applies validity and
redundancy screens, transforms formulas on every available row, and exposes the
selected library through the existing Python adapter.
# Native GP Feature Pipeline: Condensed Notes

> This project is phased out in favor of OFMR, so treat it as reference material.

## Files

- `api.py`: thin pandas/NumPy wrapper around the Rust `gpcore` extension (PyO3).
- `gp_stage.py`: builds GP terminals and fits the per-latent horizon regressors.
- `strategy.py`: GP-only smoke test; loads L2 data and prints the selected formulas.
- `gpcore/`: the Rust crate (search config, expression format, scoring, PyO3 exports).

## How it fits together

**raw/L2 rows → features + raw primitives → rolling z-score/clip terminals → bounded formula search → `gp_0000, gp_0001, …` columns → OOD encoder → latent regimes → per-regime horizon regressors → triple-barrier stage**

Though this project was dedicated for MoE strategy, we plan to make this a lot more generalized. So these are the three calls you could use to return the GP-created features.

```python
gp_features = run_gp_new(df, cfg)
regimes, detector = run_ood(df, gp_features, cfg)
gp_stage = run_horizon(df, gp_features, regimes, cfg)
```

The formula library is saved to `models_dir/gp/library.json`.

## Terminals

Selected numeric columns are cast to `float64`, keep their row index, and are normalized causally using `normalization_window`, `normalization_min_periods`, and `clip_z`. Inputs can be restricted with `gp.input_columns`.

## Search and config

- Search runs only on a chronological prefix (`train_fraction` or `fit_rows`), but the chosen formulas are then evaluated on **all** rows.
- Search is target-free (novelty-based) in the normal MoE call.
- Settings live under `gp` in `settings.yaml`. Key ones:
  - Terminals: `input_columns`, `normalization_window`, `normalization_min_periods`, `clip_z`
  - Data split: `train_fraction`, `fit_rows`
  - Expression space: `windows`, `unary`, `binary`, `temporal`, `partial`, `levels`, `max_height`, `max_nesting`
  - Selection: `metric`, `threshold`, `smooth`
- The library holds `terminals`, `features`, `normalization`, and `stats`.
- Formula serialization is owned by Rust and must stay deterministic (replay, saved-library loading, live export).

## Leakage and screening

- Discovery uses a leading time prefix only, so formulas are not fit on future data.
- `enforce_correlation_screen()` applies Pearson and Spearman screens in Rust; a feature must pass both. `verify_rows` can limit the sample.

## Usage

```bash
# GP-only smoke test
python -m uets_tools.pipelines.gp.strategy

# Full pipeline
python -m uets_cold.strategy.moe.strategy [settings.yaml]
```

Direct Python flow:

```python
terminals = prepare_terminals(frame)
feature_set = search_features(terminals)
feature_set = enforce_correlation_screen(feature_set, terminals)
features = feature_set.transform(terminals)
```

Rust building: 
```bash
cd uets_tools/pipelines/gp/gpcore
maturin develop --release
```

Or build a wheel: `maturin build --release --manifest-path uets_tools/pipelines/gp/gpcore/pyproject.toml`

The compiled extension must be installed in the active Python environment. After rebuilding, re-run the smoke test and the GP tests.