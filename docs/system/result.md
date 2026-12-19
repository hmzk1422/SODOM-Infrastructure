# Engineering results

This page is a journal, not a datasheet. It records what we actually observed while building UETS — dated entries, screen captures pulled straight from `docs/img`, and the numbers the current runtime exposes. Nothing here is a promise of future performance, and nothing here should be used to size live capital.

## How to read the evidence

Every observation carries a tag so you know how far to trust it:

- **Journal observation** — written into a dated repository journal or report. It's a real note from that day, but it isn't raw data and it isn't reproducible by itself.
- **Runtime measurement** — produced by UETS telemetry code running now. It's measurable, but telemetry isn't profit.
- **Reproducible benchmark** — commit, host, workload, duration, raw samples and a repeatable command, all included. None of the historical entries on this page clear that bar yet.

If it doesn't have a tag and a date, treat it as context, not evidence.

## The log, in order

### 16 August 2026 — purged walk-forward result

Journal observation. A screen capture from this day sits below; the associated note describes a purged walk-forward run over roughly August 2025 to July 2026 (dates unverified). No raw trade log or parameter file was checked in alongside it, so this is a directional snapshot, not a number to build on.

![Purged walk-forward result, 16 Aug 2026](../img/Screenshot%202026-08-16%20125542.png)

### 17 August 2026 — Monte Carlo, 20,000 iterations

Journal observation. Screen capture from the same period, labeled as a 20k-iteration Monte Carlo. As with the entry above, there's no accompanying methodology note in the repo, so treat it as anecdotal.

![Monte Carlo, 20k iterations, 17 Aug 2026](../img/Screenshot%202026-08-17%20084148.png)

### 18 August 2026 — screen captures

Journal observation. Two screen captures from 18 Aug 2026 are in `docs/img`. Nothing in the journals describes their contents, so they're filed here as dated artifacts only.

![18 Aug 2026, morning](../img/Screenshot%202026-08-18%20115459.png)
![18 Aug 2026, afternoon](../img/Screenshot%202026-08-18%20154623.png)

### 23 August 2026 — Python to Rust parity

Journal observation. We ran the strategy in Python and Rust over the same walk-forward data and compared the outputs. Directional structure held — the Rust version preserves the research model's sign — but the implementations aren't identical. Mean absolute deviation came in at roughly 0.19 R ± 0.08 R across executions. That's a real gap that still needed investigation; parity was declared fixed later, in October, without a fresh reproducibility check attached.

### 28–30 August 2026 — screen captures

Journal observation. Screen captures from 28 and 30 August 2026, filed without attached notes.

![28 Aug 2026](../img/Screenshot%202026-08-28%20122628.png)
![30 Aug 2026](../img/Screenshot%202026-08-30%20132247.png)

### 28 August – 1 September 2026 — portfolio expectancy

Journal observation. The trade journal records 1,493 trades across BTC, ETH and SOL:

| Asset | Trades | Total R | Average R | Max drawdown |
|---|---:|---:|---:|---:|
| BTC | 512 | +159.00 | +0.31 | 39.00 R |
| ETH | 380 | +280.00 | +0.74 | 8.87 R |
| SOL | 601 | +133.39 | +0.22 | 34.00 R |
| Total | 1,493 | +572.39 | +0.38 | — |

ETH carried most of the edge with the shallowest drawdown; BTC and SOL were noisier. The journal's own read was that portfolio risk — high variance, low Sortino — was the binding constraint, and that TWAP sizing was an untested idea, not a fix. No fee-adjusted out-of-sample benchmark accompanied these figures.

### 6 September 2026 — two production failures

Journal observation. The development journal notes two infrastructure failure modes caught during live-paper testing:

1. **Clock disagreement.** The laptop wall clock drifted, and cross-process event timestamps couldn't be trusted. The fix in motion: exchange timestamps for venue events, monotonic clocks for durations (RTT, processing time), and a synchronized global reference for event correlation. It's a design, not a measured reliability number.
2. **Network loss and stale state.** During a prolonged outage the strategy kept running on invalid external state. When connectivity came back, accumulated actions fired together — hundreds of ETH paper trades in one burst. With real capital that's catastrophic exposure. The needed fix: explicit connectivity/staleness states and a hard fail-safe that blocks trading until market data and execution state are re-established.

Neither failure has a post-fix measurement attached to it.

### 9–13 September 2026 — regime detection

Journal observation. The trade journal reports average trade expectancy of roughly +0.091 R and average maximum drawdown of roughly 20 R. Research walk-forward and Monte Carlo returned positive expectancy, but the edge appeared to decay quickly out of sample. Regime and mixture-of-experts work at this stage was explicitly exploratory and unproven — positive research expectancy doesn't establish live profitability.

### 25 September – 14 October 2026 — OOD / MoE evaluation

Journal observation, with detail in the OOD findings. We tested whether geometric or temporal similarity between market states predicted profitable regimes. It didn't. High similarity could just reflect economically irrelevant variables, and a naive brute-force regime search turned up no meaningful edge expectancy. The OOD report's specialist test ran 8,240 regime/horizon observations: specialists beat the global baseline in 41.9% of cases, with sample-weighted skill of about -0.0019 — slightly worse than a single global model. These are forecast-error (MAE) results, not execution PnL, so they don't prove anything about fills, slippage or cost. The honest takeaway: keep the global model as the control and treat specialist routing as experimental.

### 10–18 October 2026 — data quality, parity, efficiency

Journal observation. After moving to higher-quality data and adding more bid/ask depth, the journal reports average expectancy moving from roughly 0.10–0.20 R to 0.30–0.40 R per trade, and orderflow features showing the strongest mutual information with short-term price. It's the clearest improvement string in the journals, but it's still a historical research result — no host, sampling window or build profile is attached, so don't treat 0.30–0.40 R as a live number.

The same window records:

- **Asset parity:** a BTC-trained model trading BTC posted a 33.33% win rate; the same model across nine other assets averaged about 16%. That's one live-OOS observation and evidence the model is sensitive to data temporality — not controlled cross-asset proof.
- **Resource use:** OFMR instances running at roughly 1.2–1.6% CPU and 15 MB each, versus over 100 MB in the earlier version. The earlier figure came from a version suffering DB-overwrite staleness and slowdown. No benchmark conditions were recorded for either side, so this is an observation, not a capacity plan.
- **Known limitation:** the strategy is long-only, so it underperforms in down-trending markets.

### 13 December 2026 — walk-forward backtest report v3

Runtime measurement (generated by `ml_state_optimized.py`, 2026-12-13). The report ran BTCUSDT across 720 matched files — about 2.59 million state-space rows before dedup, 8,606 bar-level rows after — with 13 chronological walk-forward folds, a frozen LightGBM model (200 trees, depth 3, learning rate 0.01), 15 features, and no retraining. It ignores fees, slippage, latency and partial fills, so treat every R figure as gross.

The threshold sweep reads:

| P(WIN) threshold | Trades | Win rate | R/R | Expectancy | Total R |
|---|---:|---:|---:|---:|---:|
| ≥ 0.20 | 1,595 | 14.0% | 9.62 | 0.49 R | +783.22 R |
| ≥ 0.30 | 1,530 | 14.6% | 9.62 | 0.55 R | +848.22 R |
| ≥ 0.40 | 1,049 | 19.7% | 9.59 | 1.09 R | +1,142.22 R |
| ≥ 0.50 | 152 | 42.1% | 9.60 | 3.46 R | +526.39 R |
| ≥ 0.55 | 17 | 82.4% | 10.00 | 8.06 R | +137.00 R |

At ≥ 0.50 the expectancy is about 3.46 R per trade with a worst-5%-streak CVaR of -0.80 R; at ≥ 0.55 it's +137.00 R over just 17 trades — small sample, wide confidence. Classification is lopsided: LOSS precision 88.75% vs WIN precision 41.09%. The model is far better at recognizing losing setups than winning ones. All of this is in-sample folded research on a frozen model; it is not out-of-sample proof and not a trading record.

## Where the runtime stands now

Current telemetry exposed by UETS:

- Worker RSS and CPU (RSS can include shared pages; summed CPU can exceed 100% on a multicore host)
- Strategy processing observations
- Latency mean and log-spaced histograms (implementation: `uets_hot/aggregator/latency.rs`)
- Decision-to-order and order-to-fill measurements
- Arithmetic multi-worker projections — the 100-worker figure is an extrapolation from observed workers, not a running-100-worker measurement

What's missing: durable accounting, position reconciliation, a persisted portfolio PnL stream, and any exercise on a target Unix host under representative load. None of the telemetry above is evidence of profitability.

## Reproducible benchmark template

If a future result is meant to be reproduced, record this:

| Field | What to record |
|---|---|
| Code | Commit hash and Rust build profile |
| Host | VM/instance type, CPU, RAM, OS, container limits |
| Workload | Strategy, symbol, mode, worker count, feed interval |
| Data | Capture/replay interval and complete source interval |
| Warm-up | Warm-up duration and state seeding |
| Measurement | Duration, sample count, RSS/CPU per worker |
| Latency | Mean / p50 / p95 / p99 and raw observation count |
| Failures | Gaps, reconnects, drops, reseeds, completion status |
| Artifacts | Command, logs, config hashes, raw output |

Without all of the above, a number is an observation — useful, but not reproducible.

## Source index

- [Trade journal](../legacy/trade_journal.md)
- [Development journal](../legacy/dev_journal.md)
- [Ingestion notes](../legacy/ingestion.md)
- [UETS developer log](../legacy/uets.md)
- [Strategy engineering journal](../strategy/engineering_journal.md)
- [OOD findings](../strategy/ood.md)
- [OFMR strategy](../strategy/ofmr.md)
- [Walk-forward backtest report v3](../../build/backtest_report_v3.md)
- [UETS runtime notes](../../uets_hot/README.md)
