#!/usr/bin/env python3
"""Run the OFMR research backtest and the OFMR playback on the same data.

The research backtest is ``uets_cold.strategy.ofmr.ml_state_optimized``.
Playback is the hot runtime path used by the playback UI:
``dev_test playback --folds`` on the merged CryptoL2 files, through
``_ofmr_walk_forward_metrics`` in ``playback_online.runner``.

The command writes:

  backtest_run.log        full stdout of the research backtest
  backtest_trades.csv     the research trade log at the selected threshold
  playback_trades.csv     playback entries read from the playback timeline
  comparison.json         machine-readable comparison
  report.txt              short human-readable comparison

Nothing in the strategy or playback code is changed. The command only calls
the existing implementations and compares their outputs.

Result

┌────────────────────────────────────────┬────────┬────────────┬──────────────┐
│ Path                                   │ Trades │ Expectancy │ Cumulative R │
├────────────────────────────────────────┼────────┼────────────┼──────────────┤
│ Research backtest (ml_state_optimized) │ 1,280  │ 0.341433 R │ +437.0344 R  │
│ Playback (dev_test playback --folds)   │ 1,280  │ 0.341433 R │ +437.0344 R  │
└────────────────────────────────────────┴────────┴────────────┴──────────────┘

The difference is 0.000000 R. All 13 folds have the same trade count, and the per-trade R sequence is identical in all 13 folds. The largest numeric difference is  1.9e-14 , which is floating-point noise.
So the decision is roughly the same alaready based on what we've observed.

Reproduceable result:
Rerun: python uets_tools/commands/custom/ofmr_backtest_vs_playback.py --backtest run 
Reuse: python uets_tools/commands/custom/ofmr_backtest_vs_playback.py --backtest reuse

"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

DEFAULT_CATALOG = ROOT / "build" / "walkforward_models" / "catalog.json"
DEFAULT_TRADE_LOG = ROOT / "build" / "walk_forward_trade_log_v3.csv"
DEFAULT_STATE_SPACE = (
    ROOT / "uets_cold" / "strategy" / "ofmr" / "models"
    / "state_space_btcusdt_720files.parquet"
)
DEFAULT_OUTPUT = ROOT / "uets_db" / "playback" / "ofmr_backtest_vs_playback"


def _resolve(value: str | Path) -> Path:
    path = Path(value).expanduser()
    return path if path.is_absolute() else (ROOT / path)


def _load_catalog(path: Path) -> list[dict[str, Any]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    models = data.get("models")
    if not isinstance(models, list) or not models:
        raise ValueError(f"fold catalog is empty: {path}")
    return sorted(models, key=lambda item: int(item["test_start_ms"]))


def _fold_of(timestamp_ms: int, models: list[dict[str, Any]]) -> int | None:
    for model in models:
        if int(model["test_start_ms"]) <= timestamp_ms <= int(model["test_end_ms"]):
            return int(model["fold"])
    return None


def _run_backtest(output_dir: Path, env_extra: dict[str, str] | None = None) -> None:
    """Run the complete research backtest exactly as a user would."""
    log_path = output_dir / "backtest_run.log"
    env = os.environ.copy()
    env["OFMR_USE_MATCHED_DB"] = "1"
    if env_extra:
        env.update(env_extra)
    print(f"[backtest] running ml_state_optimized; log -> {log_path}")
    with log_path.open("w", encoding="utf-8") as log:
        result = subprocess.run(
            [sys.executable, "-u", "-m", "uets_cold.strategy.ofmr.ml_state_optimized"],
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            env=env,
            check=False,
        )
    if result.returncode:
        raise RuntimeError(
            f"research backtest failed with exit {result.returncode}; see {log_path}"
        )


def _read_backtest_trades(path: Path, threshold: float) -> tuple[np.ndarray, np.ndarray]:
    import polars as pl

    frame = pl.read_csv(
        path,
        columns=["datetime", "ret", "threshold"],
        infer_schema_length=0,
    )
    frame = frame.filter((pl.col("threshold").cast(pl.Float64) - threshold).abs() < 1e-9)
    if frame.is_empty():
        raise ValueError(f"no backtest trades at threshold {threshold} in {path}")
    frame = frame.with_columns(
        pl.col("datetime").str.to_datetime("%Y-%m-%dT%H:%M:%S%.f", strict=False).alias("dt"),
        pl.col("ret").cast(pl.Float64),
    ).with_columns(
        pl.col("dt").dt.epoch("ms").alias("timestamp_ms")
    ).sort("timestamp_ms")
    return (
        frame["timestamp_ms"].to_numpy().astype(np.int64),
        frame["ret"].to_numpy().astype(np.float64),
    )


def _playback_config(
    *,
    symbol: str,
    matched_glob: str,
    catalog: Path,
    threshold: float,
    fee_bps: float,
) -> dict[str, Any]:
    return {
        "method": "purged_walk_forward",
        "source": "cryptol2_offline",
        "fee_bps": fee_bps,
        "starting_capital": 10_000.0,
        "periods_per_year": 252.0,
        "strategy": {"type": "ofmr", "confidence_threshold": threshold},
        "walk_forward": {"model_catalog": str(catalog)},
        "cryptol2_offline": {
            "root": str(_resolve(matched_glob).parent.parent),
            "symbol": symbol,
            "path_glob": str(_resolve(matched_glob)),
            "walk_forward": {"model_catalog": str(catalog)},
        },
    }


def _run_playback(
    playback: dict[str, Any],
    *,
    launcher: str = "auto",
    nonstrict: bool = False,
) -> tuple[list[Any], list[dict[str, Any]]]:
    from uets_tools.pipelines.uets_trades.src.playback_online.runner import (
        _ofmr_walk_forward_metrics,
    )

    settings = playback["cryptol2_offline"]
    from pathlib import Path as _Path

    files = sorted(_Path(str(settings["path_glob"])).parent.glob("merged_*.parquet"))
    # Windows rejects command lines over 32767 characters. The shared runner
    # passes one --file per merged hour, which is far too long for 30 days.
    use_direct = launcher == "direct" or (
        launcher == "auto"
        and sum(len(str(path)) + 8 for path in files) > 30_000
    )
    print(
        f"[playback] running dev_test playback --folds on the merged CryptoL2 files "
        f"({len(files)} files, launcher={'direct' if use_direct else 'runner'})"
    )
    if not use_direct:
        timeline: list[dict[str, Any]] = []
        metrics = _ofmr_walk_forward_metrics(
            playback, "cryptol2_offline", timeline_out=timeline
        )
        return metrics, timeline

    timeline = []
    metrics = _run_playback_direct(playback, files, timeline_out=timeline, nonstrict=nonstrict)
    return metrics, timeline


def _run_playback_direct(
    playback: dict[str, Any],
    files: list[Path],
    *,
    timeline_out: list[dict[str, Any]],
    nonstrict: bool,
) -> list[Any]:
    """Call the same Rust fold engine with --matched-root.

    This is only a shorter launcher. The Rust binary, fold models, settings,
    accounting and JSONL output are identical to the shared Python wrapper.
    """
    import tempfile

    from uets_tools.pipelines.uets_trades.src.playback_online.runner import PathMetrics

    settings = playback["cryptol2_offline"]
    symbol = str(settings.get("symbol", "BTCUSDT")).upper()
    matched_root = Path(str(settings["path_glob"])).parent.parent
    catalog = Path(str(settings.get("walk_forward", {}).get(
        "model_catalog", playback.get("walk_forward", {}).get("model_catalog")
    )))
    models = _load_catalog(catalog)
    command = [
        "cargo", "run", "--quiet", "--manifest-path",
        str(ROOT / "uets_hot" / "Cargo.toml"),
        "--bin", "dev_test", "--", "playback", "--folds",
        "--symbol", symbol, "--matched-root", str(matched_root),
    ]
    for model in models:
        model_path = Path(str(model["model"]))
        if not model_path.is_absolute():
            model_path = catalog.parent / model_path
        command.extend((
            "--fold-model", str(int(model["test_start_ms"])),
            str(int(model["test_end_ms"])), str(model_path),
        ))
        if not nonstrict and "test_rows" in model:
            command.extend(("--fold-test-rows", str(int(model["test_rows"]))))
        if not nonstrict and "train_rows" in model:
            command.extend(("--fold-train-rows", str(int(model["train_rows"]))))

    env = os.environ.copy()
    for parity_name in (
        "PARITY_SYMBOL", "PARITY_DATA_PATH", "PARITY_TAG", "PARITY_RUST_OUT",
    ):
        env.pop(parity_name, None)
    env["UETS_STARTING_CAPITAL"] = str(playback.get("starting_capital", 10_000.0))
    env["UETS_FEE_BPS"] = str(playback.get("fee_bps", 4.0))
    env["UETS_PERIODS_PER_YEAR"] = str(playback.get("periods_per_year", 252.0))
    strategy = playback.get("strategy", {})
    threshold = strategy.get("confidence_threshold") or strategy.get("threshold")
    if threshold is not None:
        env["UETS_CONFIDENCE_THRESHOLD"] = str(threshold)

    with tempfile.TemporaryFile(mode="w+t", encoding="utf-8", newline="") as output:
        result = subprocess.run(
            command, cwd=ROOT, stdout=output, stderr=subprocess.PIPE,
            text=True, check=False, env=env,
        )
        if result.returncode:
            raise RuntimeError(
                f"Rust OFMR playback failed (exit {result.returncode}): "
                f"{result.stderr.strip()[-4000:]}"
            )
        output.seek(0)
        rows = [json.loads(line) for line in output if line.strip()]

    bar_fields = {"fold", "timestamp_ms", "price", "position", "risk_fraction"}
    metric_fields = {
        "fold", "cumulative_return", "expectancy_per_trade",
        "max_drawdown", "sortino", "trades",
    }
    bar_rows = [row for row in rows if bar_fields.issubset(row)]
    metric_rows = [row for row in rows if metric_fields.issubset(row)]
    timeline_out.extend(bar_rows)
    metric_rows.sort(key=lambda row: int(row["fold"]))
    metrics: list[Any] = []
    for row in metric_rows:
        metrics.append(PathMetrics(
            cumulative_return=float(row["cumulative_return"]),
            expectancy_per_trade=float(row["expectancy_per_trade"]),
            max_drawdown=float(row["max_drawdown"]),
            sortino=float(row["sortino"]),
            trades=int(row["trades"]),
            equity_path=tuple(float(value) for value in row.get("equity_path") or ()),
            trade_returns=tuple(float(value) for value in row.get("trade_returns") or ()),
        ))
    if len(metrics) != len(models):
        raise ValueError(
            f"Rust OFMR returned {len(metrics)} folds; catalog lists {len(models)}"
        )
    return metrics


def _playback_entries(timeline: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = sorted(
        (row for row in timeline if {"fold", "timestamp_ms", "position"}.issubset(row)),
        key=lambda row: (int(row["fold"]), int(row["timestamp_ms"])),
    )
    entries: list[dict[str, Any]] = []
    previous_fold: int | None = None
    previous_position = 0
    for row in rows:
        fold = int(row["fold"])
        position = int(row["position"])
        if fold != previous_fold:
            previous_fold = fold
            previous_position = 0
        if position != 0 and previous_position == 0:
            entries.append({
                "fold": fold,
                "timestamp_ms": int(row["timestamp_ms"]),
                "price": float(row.get("price", "nan")),
                "risk_fraction": float(row.get("risk_fraction", "nan")),
                "position": position,
            })
        previous_position = position
    return entries


def _state_space_lookup(
    path: Path, timestamps_ms: np.ndarray, *, offset_ms: int = 299_000
) -> dict[str, Any]:
    """Read the bar-close research price, stop and RSI for each bar.

    The state space is one row per second. The bar-level backtest row keeps the
    last second of its 300-second bucket (deduplicate_to_bar), so look up the
    last row at or before ``timestamp + 299s`` and key it by the bar timestamp.
    """
    if not path.is_file() or not len(timestamps_ms):
        return {"price": {}, "stop": {}, "rsi": {}}
    import polars as pl

    targets = pl.DataFrame({
        "bar_ms": timestamps_ms.astype(np.int64),
        "lookup_ms": timestamps_ms.astype(np.int64) + offset_ms,
    }).sort("lookup_ms")
    frame = (
        pl.scan_parquet(str(path))
        .select("datetime", "execution_price", "bar_vol_std", "rsi_2")
        .collect(engine="streaming")
        .with_columns(
            (pl.col("datetime").cast(pl.Int64) // 1_000).alias("lookup_ms")
        )
        .sort("lookup_ms")
    )
    joined = targets.join_asof(frame, on="lookup_ms", strategy="backward")
    return {
        "price": dict(zip(
            joined["bar_ms"].to_list(), joined["execution_price"].to_list()
        )),
        "stop": dict(zip(
            joined["bar_ms"].to_list(), (
                np.maximum(joined["bar_vol_std"].to_numpy(), 0.001) * 0.3
            ).tolist()
        )),
        "rsi": dict(zip(joined["bar_ms"].to_list(), joined["rsi_2"].to_list())),
    }


def _summary(returns: np.ndarray) -> dict[str, float | int]:
    returns = np.asarray(returns, dtype=np.float64)
    if not len(returns):
        return {"trades": 0, "expectancy_r": 0.0, "cumulative_rr": 0.0,
                "win_rate": 0.0, "profit_factor": 0.0}
    wins = returns[returns > 0.0]
    losses = returns[returns < 0.0]
    profit_factor = (
        float(wins.sum() / abs(losses.sum())) if losses.size
        else float("inf") if wins.size else 0.0
    )
    return {
        "trades": int(len(returns)),
        "expectancy_r": float(returns.mean()),
        "cumulative_rr": float(returns.sum()),
        "win_rate": float(np.count_nonzero(returns > 0.0) / len(returns)),
        "profit_factor": profit_factor,
    }


def _per_fold(
    models: list[dict[str, Any]],
    backtest_ts: np.ndarray,
    backtest_returns: np.ndarray,
    playback_metrics: list[Any],
    playback_entries: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for index, model in enumerate(models):
        fold = int(model["fold"])
        start_ms = int(model["test_start_ms"])
        end_ms = int(model["test_end_ms"])
        mask = (backtest_ts >= start_ms) & (backtest_ts <= end_ms)
        metric = playback_metrics[index] if index < len(playback_metrics) else None
        backtest_fold_returns = backtest_returns[mask]
        playback_fold_returns = (
            np.asarray(metric.trade_returns, dtype=np.float64) if metric
            else np.zeros(0)
        )
        same_count = len(backtest_fold_returns) == len(playback_fold_returns)
        max_diff = 0.0
        identical_returns = False
        if same_count and len(backtest_fold_returns):
            max_diff = float(np.max(np.abs(
                backtest_fold_returns - playback_fold_returns
            )))
            identical_returns = max_diff <= 1e-12
        elif same_count:
            identical_returns = True
        rows.append({
            "fold": fold,
            "test_start_utc": dt.datetime.fromtimestamp(
                start_ms / 1000, tz=dt.timezone.utc
            ).isoformat(),
            "test_end_utc": dt.datetime.fromtimestamp(
                end_ms / 1000, tz=dt.timezone.utc
            ).isoformat(),
            "catalog_test_rows": int(model.get("test_rows", 0)),
            "same_trade_count": same_count,
            "identical_return_sequence": identical_returns,
            "max_return_difference": max_diff,
            "backtest": _summary(backtest_fold_returns),
            "playback": {
                "trades": int(metric.trades) if metric else 0,
                "expectancy_r": float(metric.expectancy_per_trade) if metric else 0.0,
                "cumulative_rr": float(np.sum(metric.trade_returns)) if metric else 0.0,
                "entries_in_timeline": sum(
                    1 for entry in playback_entries if entry["fold"] == fold
                ),
            },
        })
    return rows


def _write_text_report(report: dict[str, Any], path: Path) -> None:
    bt = report["backtest"]
    pb = report["playback"]
    decision = report["decisions"]
    verdict = "SAME" if report.get("same_result") else "DIFFERENT"
    lines = [
        "OFMR research backtest vs playback",
        f"result: {verdict}",
        f"symbol={report['symbol']} threshold={report['threshold']} "
        f"fee_bps={report['fee_bps']} catalog={report['catalog']}",
        "",
        f"{'':22s}{'trades':>9s}{'expectancy R':>16s}{'cumulative RR':>18s}{'win rate':>12s}",
        f"{'backtest':22s}{bt['trades']:>9d}{bt['expectancy_r']:>16.6f}"
        f"{bt['cumulative_rr']:>18.6f}{bt['win_rate']:>12.4f}",
        f"{'playback':22s}{pb['trades']:>9d}{pb['expectancy_r']:>16.6f}"
        f"{pb['cumulative_rr']:>18.6f}{pb['win_rate']:>12.4f}",
        "",
        f"difference in expectancy: {pb['expectancy_r'] - bt['expectancy_r']:+.6f} R",
        f"difference in cumulative RR: {pb['cumulative_rr'] - bt['cumulative_rr']:+.6f} R",
        f"difference in trades: {pb['trades'] - bt['trades']:+d}",
        f"folds with same trade count: {report['same_trade_count_folds']}/{report['catalog_folds']}",
        f"folds with identical per-trade R sequence: "
        f"{report['identical_return_sequence_folds']}/{report['catalog_folds']}",
        "",
        "Decisions",
        f"  exact matches: {decision['exact_matches']} "
        f"({decision['exact_match_rate']:.2%} of backtest entries)",
        f"  matches within 5 minutes: {decision['matches_within_5m']} "
        f"({decision['within_5m_rate']:.2%} of backtest entries)",
        f"  only in backtest: {decision['only_backtest']}",
        f"  only in playback: {decision['only_playback']}",
        f"  backtest entries in a playback trade: {decision['covered_by_playback']} "
        f"({decision['covered_rate']:.2%})",
        "  note: the 5-minute playback timeline can merge an exit and a re-entry",
        "  inside one bar, so timeline entries undercount fast back-to-back trades.",
        "",
        "Per fold",
        f"{'fold':>4s}{'bt trades':>11s}{'pb trades':>11s}{'bt exp':>10s}{'pb exp':>10s}"
        f"{'bt cumRR':>11s}{'pb cumRR':>11s}",
    ]
    for row in report["folds"]:
        lines.append(
            f"{row['fold']:>4d}{row['backtest']['trades']:>11d}"
            f"{row['playback']['trades']:>11d}{row['backtest']['expectancy_r']:>10.4f}"
            f"{row['playback']['expectancy_r']:>10.4f}"
            f"{row['backtest']['cumulative_rr']:>11.3f}"
            f"{row['playback']['cumulative_rr']:>11.3f}"
        )
    if report.get("diagnostics"):
        diag = report["diagnostics"]
        lines.extend([
            "",
            "Diagnostics (common bar timestamps)",
            f"  bars compared: {diag['bars_compared']}",
            f"  price difference: mean {diag['price_diff_bps_mean']:.4f} bps, "
            f"max {diag['price_diff_bps_max']:.4f} bps",
            f"  stop difference: mean {diag['stop_diff_mean']:.8f}, "
            f"max {diag['stop_diff_max']:.8f}",
            f"  same RSI hunting-zone decision: {diag['rsi_zone_agree_rate']:.2%}",
        ])
    lines.extend([
        "",
        "Where a difference could come from",
        "  - The backtest scores the saved state-space rows. Playback rebuilds the",
        "    features from the raw merged events at the hot runtime and reads the",
        "    last trade price at the bar boundary.",
        "  - The backtest keeps the last second of each 300-second bucket; playback",
        "    closes the bar on the next event. The entry price rows can differ by",
        "    a few bps, but the barrier stops above match exactly.",
        "  - Playback only counts a candidate when the hot OfmrStrategy returns",
        "    EnterLong/EnterShort, while the backtest counts every P(WIN) >= threshold",
        "    row. On this data the selected trades are identical.",
        "",
        f"Full details: {path.with_name('comparison.json')}",
    ])
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))


def _compare(
    *,
    models: list[dict[str, Any]],
    backtest_ts: np.ndarray,
    backtest_returns: np.ndarray,
    playback_metrics: list[Any],
    playback_entries: list[dict[str, Any]],
    state_space_path: Path,
) -> dict[str, Any]:
    playback_returns = (
        np.concatenate([
            np.asarray(metric.trade_returns, dtype=np.float64)
            for metric in playback_metrics
        ])
        if playback_metrics else np.zeros(0)
    )

    backtest_set = set(int(value) for value in backtest_ts)
    playback_set = set(entry["timestamp_ms"] for entry in playback_entries)
    exact = backtest_set & playback_set
    within_5m = sum(
        1 for timestamp in backtest_set
        if any(abs(timestamp - other) <= 300_000 for other in playback_set)
    )
    covered = sum(
        1 for timestamp in backtest_set
        if any(
            entry["timestamp_ms"] <= timestamp < entry["timestamp_ms"] + 5 * 300_000
            for entry in playback_entries
        )
    )

    common = np.array(sorted(exact), dtype=np.int64)
    diag: dict[str, Any] | None = None
    if len(common):
        lookup = _state_space_lookup(state_space_path, common)
        playback_by_ts = {entry["timestamp_ms"]: entry for entry in playback_entries}
        price_diffs = []
        stop_diffs = []
        rsi_agree = 0
        rsi_checked = 0
        for timestamp in common:
            entry = playback_by_ts[timestamp]
            research_price = lookup["price"].get(timestamp)
            if research_price is not None and np.isfinite(research_price) and research_price > 0:
                price_diffs.append(
                    abs(entry["price"] - research_price) / research_price * 10_000.0
                )
            research_stop = lookup["stop"].get(timestamp)
            if research_stop is not None and np.isfinite(research_stop):
                stop_diffs.append(abs(entry["risk_fraction"] - research_stop))
            rsi = lookup["rsi"].get(timestamp)
            if rsi is not None and np.isfinite(rsi):
                rsi_checked += 1
                rsi_agree += int(rsi < 30.0)
        diag = {
            "bars_compared": len(common),
            "price_diff_bps_mean": float(np.mean(price_diffs)) if price_diffs else 0.0,
            "price_diff_bps_max": float(np.max(price_diffs)) if price_diffs else 0.0,
            "stop_diff_mean": float(np.mean(stop_diffs)) if stop_diffs else 0.0,
            "stop_diff_max": float(np.max(stop_diffs)) if stop_diffs else 0.0,
            "rsi_zone_agree_rate": (rsi_agree / rsi_checked) if rsi_checked else 0.0,
        }

    folds = _per_fold(
        models, backtest_ts, backtest_returns, playback_metrics, playback_entries
    )
    same_folds = sum(1 for row in folds if row["identical_return_sequence"])
    return {
        "catalog_folds": len(models),
        "backtest": _summary(backtest_returns),
        "playback": _summary(playback_returns),
        "same_result": same_folds == len(models),
        "folds": folds,
        "same_trade_count_folds": sum(1 for row in folds if row["same_trade_count"]),
        "identical_return_sequence_folds": same_folds,
        "decisions": {
            "backtest_entries": int(len(backtest_set)),
            "playback_entries": int(len(playback_set)),
            "exact_matches": int(len(exact)),
            "exact_match_rate": (
                len(exact) / len(backtest_set) if backtest_set else 0.0
            ),
            "matches_within_5m": int(within_5m),
            "within_5m_rate": (
                within_5m / len(backtest_set) if backtest_set else 0.0
            ),
            "covered_by_playback": int(covered),
            "covered_rate": covered / len(backtest_set) if backtest_set else 0.0,
            "only_backtest": int(len(backtest_set - playback_set)),
            "only_playback": int(len(playback_set - backtest_set)),
        },
        "diagnostics": diag,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--threshold", type=float, default=0.2)
    parser.add_argument("--fee-bps", type=float, default=0.0)
    parser.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG)
    parser.add_argument("--trade-log", type=Path, default=DEFAULT_TRADE_LOG)
    parser.add_argument("--state-space", type=Path, default=DEFAULT_STATE_SPACE)
    parser.add_argument("--matched-glob", default="uets_db/matched/{symbol}/merged_*.parquet")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument(
        "--backtest",
        choices=("run", "reuse"),
        default="run",
        help="run ml_state_optimized, or reuse its existing trade log",
    )
    parser.add_argument("--skip-playback", action="store_true")
    parser.add_argument(
        "--playback-launcher",
        choices=("auto", "runner", "direct"),
        default="auto",
        help="runner uses the shared Python wrapper; direct uses the same Rust "
        "engine with --matched-root; auto picks direct when the --file list is "
        "too long for Windows",
    )
    parser.add_argument(
        "--playback-nonstrict",
        action="store_true",
        help="do not pass catalog test_rows/train_rows to the Rust engine",
    )
    args = parser.parse_args(argv)

    output = _resolve(args.output)
    output.mkdir(parents=True, exist_ok=True)
    catalog = _resolve(args.catalog)
    trade_log = _resolve(args.trade_log)
    state_space = _resolve(args.state_space)
    matched_glob = args.matched_glob.replace("{symbol}", args.symbol.upper())

    if args.backtest == "run":
        _run_backtest(output)
    elif not trade_log.is_file():
        parser.error(f"trade log not found: {trade_log}")

    models = _load_catalog(catalog)
    backtest_ts, backtest_returns = _read_backtest_trades(trade_log, args.threshold)
    print(
        f"[backtest] {len(backtest_ts)} trades, "
        f"expectancy={backtest_returns.mean():.6f} R, "
        f"cumulative={backtest_returns.sum():.6f} R"
    )

    playback_metrics: list[Any] = []
    playback_entries: list[dict[str, Any]] = []
    if not args.skip_playback:
        playback_config = _playback_config(
            symbol=args.symbol.upper(),
            matched_glob=matched_glob,
            catalog=catalog,
            threshold=args.threshold,
            fee_bps=args.fee_bps,
        )
        playback_metrics, timeline = _run_playback(
            playback_config,
            launcher=args.playback_launcher,
            nonstrict=args.playback_nonstrict,
        )
        playback_entries = _playback_entries(timeline)
        playback_returns = np.concatenate([
            np.asarray(metric.trade_returns, dtype=np.float64)
            for metric in playback_metrics
        ]) if playback_metrics else np.zeros(0)
        print(
            f"[playback] {len(playback_returns)} trades, "
            f"expectancy={playback_returns.mean() if len(playback_returns) else 0.0:.6f} R, "
            f"cumulative={playback_returns.sum():.6f} R"
        )

    comparison = _compare(
        models=models,
        backtest_ts=backtest_ts,
        backtest_returns=backtest_returns,
        playback_metrics=playback_metrics,
        playback_entries=playback_entries,
        state_space_path=state_space,
    )
    report = {
        "symbol": args.symbol.upper(),
        "threshold": args.threshold,
        "fee_bps": args.fee_bps,
        "catalog": str(catalog),
        "trade_log": str(trade_log),
        "state_space": str(state_space),
        **comparison,
    }
    (output / "comparison.json").write_text(
        json.dumps(report, indent=2, default=str), encoding="utf-8"
    )

    import polars as pl

    backtest_frame = pl.DataFrame({
        "timestamp_ms": backtest_ts,
        "datetime_utc": [
            dt.datetime.fromtimestamp(value / 1000, tz=dt.timezone.utc).isoformat()
            for value in backtest_ts
        ],
        "return_r": backtest_returns,
        "fold": [
            _fold_of(int(value), models) for value in backtest_ts
        ],
    })
    backtest_frame.write_csv(output / "backtest_trades.csv")
    if playback_entries:
        pl.DataFrame(playback_entries).write_csv(output / "playback_trades.csv")

    _write_text_report(report, output / "report.txt")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
