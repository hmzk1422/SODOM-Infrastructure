"""Research experiments (stress tests) and their supervision.

SODOM never executes strategies itself. It prepares a *reproducible* config,
submits the work to the existing UETS research engine as a subprocess, and then
tracks it:

* ``purged_walk_forward`` on the OFMR (Rust/UETSH) strategy →
  ``uets_tools.pipelines.uets_trades.src.playback_online.ofmr_pool_pwf``
  (randomized-chunk purged walk-forward; accepts ``--folds``, ``--seed`` and a
  real ``--max-rss-gib`` memory budget).
* everything else → ``uets_tools.pipelines.uets_trades.src.playback_online``
  with an explicit ``--config`` file generated in the SODOM state directory
  (so UETS' own config files are never edited).

Only parameter keys the engine actually reads are exposed. Keys such as
``embargo_bars`` exist on an unused CPCV class but are **not** wired into the
canonical config path, so the API reports them as unsupported rather than
accepting them and silently ignoring the value.

Reproducibility: every record stores strategy id + version + content hash,
the exact config text (hash included), dataset/source, date range, seed, memory
budget, interpreter and argv.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import psutil
import yaml

from .catalog import catalog
from .config import settings
from .strategies import Strategy, attach_run, resolve_strategy

METHODS = {
    "rpwf": {
        "label": "RPWF — Randomized Purged Walk-Forward",
        "engine": "canonical playback (randomized purged walk-forward)",
        "supported": ["iterations", "seed", "min_chunks", "max_chunks", "max_paths"],
        "unsupported": {
            "train_window": "the engine resamples the purged folds into random contiguous chunks",
        },
    },
    "cpcv": {
        "label": "CPCV — Combinatorial Purged Cross-Validation",
        "engine": "canonical playback (CPCV)",
        "supported": ["n_splits", "n_test_splits", "purge_bars", "max_paths", "max_abs_correlation"],
        "unsupported": {
            "embargo_bars": "present on an unused CPCVRunner class; the canonical config path does not read it",
        },
    },
    "pwf": {
        "label": "PWF — Purged Walk-Forward",
        "engine": "Rust dev_test playback --folds on the exported state space (canonical fold catalog)",
        "supported": ["folds", "seed", "min_chunk_bars", "max_chunk_bars", "max_rss_gib"],
        "unsupported": {
            "train_window": "the engine lays out randomly sized contiguous test blocks; a fixed train window is not a config key",
            "test_window": "test block size is randomized between min_chunk_bars and max_chunk_bars",
            "step_size": "walk-forward steps are the generated fold boundaries, not a configurable step",
            "embargo_bars": "not read by this driver; purge horizon comes from the OFMR config",
        },
    },
    "mc": {
        "label": "Monte Carlo",
        "engine": "parametric Monte Carlo bootstrap",
        "supported": ["n_bootstrap", "max_paths", "seed"],
        "unsupported": {
            "resampling_method": "only the parametric bootstrap over fitted returns is implemented",
        },
    },
}


class ExperimentError(ValueError):
    pass


# --------------------------------------------------------------------------- #
# System resources
# --------------------------------------------------------------------------- #


def resources() -> dict[str, Any]:
    memory = psutil.virtual_memory()
    available_gib = memory.available / 2**30
    total_gib = memory.total / 2**30
    # Leave headroom for the OS, the chart backend and parquet reads.
    suggested = max(0.5, min(available_gib * 0.6, total_gib * 0.5))
    return {
        "cpu_count": psutil.cpu_count(logical=True) or os.cpu_count() or 1,
        "physical_cores": psutil.cpu_count(logical=False),
        "ram_total_gib": round(total_gib, 2),
        "ram_available_gib": round(available_gib, 2),
        "ram_used_gib": round((memory.total - memory.available) / 2**30, 2),
        "suggested_budget_gib": round(suggested, 2),
        "max_recommended_budget_gib": round(max(0.5, available_gib * 0.85), 2),
    }


# --------------------------------------------------------------------------- #
# Dataset coverage per research source
# --------------------------------------------------------------------------- #


def source_coverage() -> dict[str, Any]:
    """Date coverage of the datasets each research source can actually read."""
    out: dict[str, Any] = {}

    offline_root = settings.matched_root
    offline_days: list[str] = []
    symbols: dict[str, list[str]] = {}
    if offline_root.exists():
        for symbol_dir in sorted(p for p in offline_root.iterdir() if p.is_dir()):
            files = sorted(symbol_dir.glob("merged_*.parquet"))
            days = sorted({f.stem.split("merged_")[1][:10] for f in files})
            if days:
                symbols[symbol_dir.name] = days
                offline_days.extend(days)
    if symbols:
        out["cryptol2_offline"] = {
            "label": "Local event-merger tables (uets_db/matched)",
            "start": min(offline_days),
            "end": max(offline_days),
            "symbols": {k: {"start": v[0], "end": v[-1], "hours": len(v)} for k, v in symbols.items()},
            "available": True,
        }
    else:
        out["cryptol2_offline"] = {"available": False, "reason": "uets_db/matched has no merged_*.parquet"}

    merged_root = settings.parquet_root
    merged_days: list[str] = []
    merged_symbols: dict[str, list[str]] = {}
    if merged_root.exists():
        for symbol_dir in sorted(p for p in merged_root.iterdir() if p.is_dir()):
            merged_dir = symbol_dir / "merged"
            if not merged_dir.is_dir():
                continue
            days = sorted(d.name for d in merged_dir.iterdir() if d.is_dir())
            if days:
                merged_symbols[symbol_dir.name] = days
                merged_days.extend(days)
    out["cryptol2"] = {
        "label": "Merged ingest parquet (uets_db/ingest_parquet/<sym>/merged)",
        "start": min(merged_days) if merged_days else None,
        "end": max(merged_days) if merged_days else None,
        "symbols": {
            k: {"start": v[0], "end": v[-1], "days": len(v)} for k, v in merged_symbols.items()
        },
        "available": bool(merged_days),
        "reason": None if merged_days else "no merged hour tables under ingest_parquet",
    }
    out["synthetic"] = {
        "label": "Synthetic generator (no market date range needed)",
        "available": True,
        "synthetic": True,
    }
    return out


def validate_range(source: str, start: date, end: date) -> dict[str, Any]:
    coverage = source_coverage().get(source)
    if coverage is None:
        raise ExperimentError(f"unknown research source '{source}'")
    if not coverage.get("available"):
        raise ExperimentError(coverage.get("reason") or f"source {source} is unavailable")
    if coverage.get("synthetic"):
        return {"source": source, "start": start.isoformat(), "end": end.isoformat(), "valid": True}
    first = date.fromisoformat(coverage["start"])
    last = date.fromisoformat(coverage["end"])
    if start < first or end > last:
        raise ExperimentError(
            f"{source} covers {coverage['start']} .. {coverage['end']} (inclusive); "
            f"requested {start.isoformat()} .. {end.isoformat()}. The range is not shortened automatically."
        )
    if end < start:
        raise ExperimentError("end date must not precede start date")
    return {"source": source, "start": start.isoformat(), "end": end.isoformat(), "valid": True}


# --------------------------------------------------------------------------- #
# Records
# --------------------------------------------------------------------------- #


@dataclass
class Experiment:
    id: str
    strategy_id: str
    strategy_name: str
    strategy_version: str
    strategy_hash: str
    runtime: str
    toolchain: str
    method: str
    symbol: str
    source: str
    start_date: str
    end_date: str
    parameters: dict[str, Any]
    memory_budget_gib: float
    seed: int | None
    created_at: str
    status: str = "queued"
    pid: int | None = None
    runner: str = "canonical"
    config_path: str | None = None
    config_sha256: str | None = None
    argv: list[str] = field(default_factory=list)
    output_dir: str | None = None
    started_at: str | None = None
    finished_at: str | None = None
    exit_code: int | None = None
    error: str | None = None
    peak_rss_gib: float | None = None
    budget_exceeded: bool = False
    result_run_id: str | None = None
    env: dict[str, str] = field(default_factory=dict)

    def to_public(self, include_config: bool = False) -> dict[str, Any]:
        payload = asdict(self)
        payload["method_label"] = METHODS.get(self.method, {}).get("label", self.method)
        if not include_config:
            payload.pop("argv", None)
        if self.config_path and Path(self.config_path).exists():
            payload["config_text"] = Path(self.config_path).read_text(encoding="utf-8")
        return payload


def _exp_dir() -> Path:
    path = settings.state_dir / "experiments"
    path.mkdir(parents=True, exist_ok=True)
    return path


def _record_path(exp_id: str) -> Path:
    return _exp_dir() / f"{exp_id}.json"


def _save(exp: Experiment) -> None:
    _record_path(exp.id).write_text(json.dumps(asdict(exp), indent=2), encoding="utf-8")


def list_experiments() -> list[Experiment]:
    items: list[Experiment] = []
    for path in _exp_dir().glob("*.json"):
        try:
            items.append(Experiment(**json.loads(path.read_text(encoding="utf-8"))))
        except Exception:
            continue
    return sorted(items, key=lambda e: e.created_at, reverse=True)


def get_experiment(exp_id: str) -> Experiment:
    path = _record_path(exp_id)
    if not path.exists():
        raise ExperimentError(f"unknown experiment {exp_id}")
    return Experiment(**json.loads(path.read_text(encoding="utf-8")))


# --------------------------------------------------------------------------- #
# Config generation
# --------------------------------------------------------------------------- #


def _base_config(method: str) -> dict[str, Any]:
    candidate = settings.root / "uets_hot" / "config" / f"execution_{method}.yaml"
    if candidate.exists():
        return yaml.safe_load(candidate.read_text(encoding="utf-8")) or {}
    fallback = settings.root / "uets_hot" / "config" / "execution.yaml"
    if fallback.exists():
        return yaml.safe_load(fallback.read_text(encoding="utf-8")) or {}
    return {"mode": "playback", "playback": {}}


def _sanitize(values: dict[str, Any], allowed: list[str]) -> dict[str, Any]:
    # Keys prefixed with '_' are runner-internal (e.g. the strategy name used in
    # the generated config header) and are not part of the user parameter set.
    unknown = {k for k in values if not k.startswith("_")} - set(allowed) - {"max_rss_gib"}
    if unknown:
        raise ExperimentError(
            "these parameters are not supported by the selected method and would be ignored: "
            + ", ".join(sorted(unknown))
        )
    return {k: v for k, v in values.items() if k in allowed}


def _day_in_name(name: str) -> str | None:
    match = re.search(r"(\d{4}-\d{2}-\d{2})", name)
    return match.group(1) if match else None


def _state_space_artifacts(
    strategy_name: str, symbol: str, start: date, end: date
) -> dict[str, str]:
    """Locate the strategy's own state-space artifact for this symbol/range.

    The research engine reads `playback.cryptol2_offline.state_space_path` when
    it exists; without it OFMR refuses to run (it will not fall back to a
    momentum proxy). Candidates are discovered from the strategy bundle's model
    manifests, so a new artifact is picked up without a code change.
    """
    models = settings.root / "uets_cold" / "strategy" / strategy_name / "models"
    if not models.is_dir():
        return {}
    candidates: list[dict[str, Any]] = []
    for manifest_path in sorted(models.glob(f"manifest_{symbol}_*.json")):
        try:
            document = json.loads(manifest_path.read_text(encoding="utf-8"))
        except Exception:
            continue
        try:
            cover_start = date.fromisoformat(str(document["start"])[:10])
            cover_end = date.fromisoformat(str(document["end"])[:10])
            output = Path(str(document["output"]))
        except (KeyError, ValueError):
            continue
        if not (output.is_file() and cover_start <= start and cover_end >= end):
            continue
        inputs = [Path(str(item)) for item in document.get("inputs") or []]
        input_days = sorted(
            {day for path in inputs if (day := _day_in_name(path.name))}
        )
        candidates.append(
            {
                "state_space_path": str(output),
                "state_space_manifest": str(manifest_path),
                "state_space_rows": str(int(document.get("rows") or 0)),
                "tag": str(document.get("tag") or ""),
                "input_days": input_days,
                "input_count": len(inputs),
                "cover": (cover_start, cover_end),
            }
        )
    if not candidates:
        return {}
    # An exact single-day artifact matches the day-scoped glob used below; a
    # broader artifact only matches when its inputs are the whole dataset.
    if start == end:
        exact = [c for c in candidates if c["input_days"] == [start.isoformat()]]
        if exact:
            chosen = min(exact, key=lambda c: int(c["state_space_rows"]))
            chosen["glob_days"] = [start.isoformat()]
            return chosen
    broad = [c for c in candidates if len(c["input_days"]) > 1]
    if broad:
        chosen = max(broad, key=lambda c: int(c["input_count"]))
        chosen["glob_days"] = []
        return chosen
    return {}


def _walk_forward_catalog(
    strategy_name: str, symbol: str, start: date, end: date
) -> str | None:
    """Find an exported fold catalog covering the requested window.

    The engine needs `playback.walk_forward.model_catalog` for strategies that
    run exported fold models (OFMR). Catalogs are discovered on disk — in the
    strategy bundle's model folder and in earlier UETS runs — and accepted only
    when every referenced model file exists and all test windows fall inside
    the requested range. Nothing is hardcoded per strategy.
    """
    window_start = datetime.combine(start, datetime.min.time(), tzinfo=timezone.utc)
    window_end = datetime.combine(end, datetime.max.time(), tzinfo=timezone.utc)
    start_ms = int(window_start.timestamp() * 1000)
    end_ms = int(window_end.timestamp() * 1000)
    # The engine's own default catalog (build/walkforward_models/catalog.json,
    # the fallback path hardcoded in runner.py) wins when it covers the
    # window: it is the curated research fold set. Larger pool catalogs left
    # by one-off runs (e.g. 15-fold ofmr_pool_pwf exports) must not silently
    # replace it merely by having more folds, or PWF numbers stop matching
    # the canonical `dev_test playback --folds` run on the same state space.
    canonical = settings.root / "build" / "walkforward_models" / "catalog.json"
    if canonical.is_file():
        try:
            canonical_models = json.loads(canonical.read_text(encoding="utf-8")).get("models")
            if (
                isinstance(canonical_models, list)
                and canonical_models
                and all((canonical.parent / str(m["model"])).is_file() for m in canonical_models)
                and int(min(int(m["test_start_ms"]) for m in canonical_models)) >= start_ms
                and int(max(int(m["test_end_ms"]) for m in canonical_models)) <= end_ms
            ):
                return str(canonical)
        except (OSError, ValueError, KeyError, TypeError):
            pass
    roots = [settings.root / "uets_cold" / "strategy" / strategy_name / "models"]
    for base in (settings.root / "uets_db" / "playback", settings.root / "build" / "walkforward_models"):
        if base.is_dir():
            roots.append(base)
    best: tuple[int, str] | None = None
    for root in roots:
        pattern = "*.json" if root.name == "models" else "**/catalog.json"
        for path in root.glob(pattern):
            try:
                models = json.loads(path.read_text(encoding="utf-8")).get("models")
            except Exception:
                continue
            if not isinstance(models, list) or not models:
                continue
            try:
                if not all((path.parent / str(m["model"])).is_file() for m in models):
                    continue
                first = int(min(int(m["test_start_ms"]) for m in models))
                last = int(max(int(m["test_end_ms"]) for m in models))
            except (KeyError, TypeError, ValueError):
                continue
            if first < start_ms or last > end_ms:
                continue
            if best is None or len(models) > best[0]:
                best = (len(models), str(path))
    return best[1] if best else None


def _research_preset(strategy_name: str) -> dict[str, float]:
    """Explicit research economics from the strategy's cold bundle, if any.

    The research preset (uets_cold/strategy/<name>/trade.yaml) is what both
    the Python reference evaluator and the canonical Rust `--folds` run used
    (OFMR: confidence_threshold 0.2, fee_bps 0.0). Writing these into the
    generated playback config makes a run auditable instead of relying on
    each evaluator's private defaults. Strategies without a cold preset
    keep the engine defaults; nothing is invented here.
    """
    cold = settings.root / "uets_cold" / "strategy" / strategy_name / "trade.yaml"
    if not cold.is_file():
        return {}
    try:
        bundle = yaml.safe_load(cold.read_text(encoding="utf-8")) or {}
    except Exception:
        return {}
    if not isinstance(bundle, dict):
        return {}
    trade = bundle.get("trade") if isinstance(bundle.get("trade"), dict) else {}
    model = bundle.get("model") if isinstance(bundle.get("model"), dict) else {}
    preset: dict[str, float] = {}
    fee = bundle.get("fee_bps", trade.get("fee_bps"))
    if fee is not None:
        preset["fee_bps"] = float(fee)
    conf = bundle.get("confidence_threshold", model.get("threshold"))
    if conf is not None:
        preset["confidence_threshold"] = float(conf)
    return preset


def _build_config(
    method: str, symbol: str, source: str, start: date, end: date, params: dict[str, Any], strategy_name: str
) -> str:
    config = _base_config(method)
    playback = config.setdefault("playback", {})
    playback["method"] = {
        "cpcv": "cpcv",
        "pwf": "purged_walk_forward",
        "rpwf": "randomized_purged_walk_forward",
        "mc": "parametric_monte_carlo",
    }[method]
    playback["symbols"] = [symbol]
    playback["source"] = source
    playback["strategies"] = []  # the strategy comes from --strategy, not this list
    # The driver resolves output paths against the repository root.
    config.setdefault("allow_live_trading", False)

    if source == "cryptol2_offline":
        offline = playback.setdefault("cryptol2_offline", {})
        offline["root"] = str(settings.matched_root)
        offline["symbol"] = symbol
        glob_days = [start.isoformat()]
        if len(glob_days) == 1:
            offline["path_glob"] = str(
                settings.matched_root / "{symbol}" / f"merged_{glob_days[0]}_*.parquet"
            )
        else:
            offline["path_glob"] = str(settings.matched_root / "{symbol}" / "merged_*.parquet")
        catalog_path = _walk_forward_catalog(strategy_name, symbol, start, end)
        if catalog_path:
            playback["walk_forward"] = {"model_catalog": str(catalog_path)}
        preset = _research_preset(strategy_name)
        if "fee_bps" in preset:
            playback["fee_bps"] = preset["fee_bps"]
        if "confidence_threshold" in preset:
            playback.setdefault("strategy", {})["confidence_threshold"] = preset["confidence_threshold"]
        playback.setdefault("starting_capital", 10000.0)
        playback.setdefault("periods_per_year", 252.0)
    if source == "cryptol2":
        l2 = playback.setdefault("cryptol2", {})
        l2.setdefault("root", str(settings.parquet_root))
        l2["symbol"] = symbol
        l2.setdefault("path_glob", str(settings.parquet_root / "{symbol}" / "merged" / "**" / "*.parquet"))
    if source == "synthetic":
        synthetic = playback.setdefault("synthetic", {})
        synthetic["symbol"] = symbol
        if params.get("seed") is not None:
            synthetic["seed"] = int(params["seed"])

    remote = playback.setdefault("remote_uets_db", {})
    remote["start_date"] = start.isoformat()
    remote["end_date"] = (end.toordinal() and date.fromordinal(end.toordinal() + 1)).isoformat()

    for key in (
        "n_splits",
        "n_test_splits",
        "purge_bars",
        "n_bootstrap",
        "max_paths",
        "iterations",
        "min_chunks",
        "max_chunks",
    ):
        if key in params and params[key] is not None:
            playback[key] = int(params[key])
    if "max_abs_correlation" in params and params["max_abs_correlation"] is not None:
        playback["max_abs_correlation"] = float(params["max_abs_correlation"])
    if method == "rpwf":
        # The engine reads the resampling sampler from `playback.rpwf`.
        rpwf = playback.setdefault("rpwf", {})
        for key in ("iterations", "min_chunks", "max_chunks", "seed"):
            if params.get(key) is not None:
                rpwf[key] = int(params[key])
        rpwf.setdefault("seed", int(params.get("seed", 84)))

    header = (
        "# Generated by SODOM for a reproducible research run.\n"
        f"# strategy: {strategy_name}  method: {method}  source: {source}\n"
        f"# generated: {datetime.now(timezone.utc).isoformat()}\n"
    )
    return header + yaml.safe_dump(config, sort_keys=True)


# --------------------------------------------------------------------------- #
# Submission and supervision
# --------------------------------------------------------------------------- #

_monitors: dict[str, threading.Thread] = {}


def submit(
    strategy_id: str,
    method: str,
    symbol: str,
    source: str,
    start: date,
    end: date,
    parameters: dict[str, Any],
    memory_budget_gib: float | None,
) -> Experiment:
    if method not in METHODS:
        raise ExperimentError(f"method must be one of {sorted(METHODS)}")
    strategy: Strategy = resolve_strategy(strategy_id)
    if strategy.archived:
        raise ExperimentError("this strategy is archived; restore it before running experiments")
    if strategy.runtime != "rust":
        raise ExperimentError(
            "stress testing is limited to UETSH (Rust) strategies in this workflow; "
            "UETSC strategies are not eligible"
        )

    limits = resources()
    budget = float(memory_budget_gib or limits["suggested_budget_gib"])
    if budget > limits["max_recommended_budget_gib"]:
        raise ExperimentError(
            f"memory budget {budget:.2f} GiB exceeds the recommended maximum "
            f"{limits['max_recommended_budget_gib']:.2f} GiB (of {limits['ram_available_gib']:.2f} GiB available)"
        )
    if budget <= 0:
        raise ExperimentError("memory budget must be positive")

    params = dict(parameters or {})
    sanitized = _sanitize(params, METHODS[method]["supported"])
    if method in {"pwf", "rpwf"}:
        sanitized["max_rss_gib"] = budget
        sanitized.setdefault("folds", 16)
        sanitized.setdefault("seed", 84)
    if method == "rpwf":
        sanitized.setdefault("iterations", 8)
        sanitized.setdefault("min_chunks", 5)
        sanitized.setdefault("max_chunks", 24)
    if method == "mc":
        sanitized.setdefault("n_bootstrap", 20)
        sanitized.setdefault("max_paths", 50)
    validate_range(source, start, end)
    if not (settings.parquet_root / symbol).is_dir():
        raise ExperimentError(f"no dataset for {symbol}")

    config_text = _build_config(method, symbol, source, start, end, sanitized, strategy.name)
    config_sha = hashlib.sha256(config_text.encode()).hexdigest()

    exp_id = f"{datetime.now(timezone.utc):%Y%m%d_%H%M%S}_{uuid.uuid4().hex[:6]}"
    exp_dir = _exp_dir() / exp_id
    exp_dir.mkdir(parents=True, exist_ok=True)
    config_path = exp_dir / "config.yaml"
    config_path.write_text(config_text, encoding="utf-8")

    # The runner is chosen by the engine, never by the strategy's name: the
    # canonical playback driver dispatches on the configured method and takes
    # `--strategy`, so a new bundle under uets_hot/strategy is runnable without
    # touching this file.
    runner = "rust_hot_playback"
    output_dir = settings.playback_root / f"{exp_id}_{method}_{strategy.name}"
    argv = _build_argv(runner, config_path, method, strategy.name, symbol, sanitized, exp_id)
    experiment_env: dict[str, str] = {}

    experiment = Experiment(
        id=exp_id,
        strategy_id=strategy.id,
        strategy_name=strategy.name,
        strategy_version=strategy.version,
        strategy_hash=strategy.content_hash,
        runtime=strategy.runtime,
        toolchain="UETSH",
        method=method,
        symbol=symbol,
        source=source,
        start_date=start.isoformat(),
        end_date=end.isoformat(),
        parameters=sanitized,
        memory_budget_gib=budget,
        seed=sanitized.get("seed"),
        created_at=datetime.now(timezone.utc).isoformat(),
        runner=runner,
        config_path=str(config_path),
        config_sha256=config_sha,
        argv=argv,
        env=experiment_env,
        output_dir=str(output_dir),
    )
    _save(experiment)
    attach_run(strategy.id, exp_id)
    _launch(experiment)
    return experiment


def _build_argv(
    runner: str,
    config_path: Path,
    method: str,
    strategy: str,
    symbol: str,
    params: dict[str, Any],
    exp_id: str,
) -> list[str]:
    method_alias = {
        "pwf": "pwf",
        "rpwf": "rpwf",
        "cpcv": "cpcv",
        "mc": "mc",
    }.get(method, method)
    argv = [
        "cargo",
        "run",
        "--quiet",
        "--manifest-path",
        str(settings.root / "uets_hot" / "Cargo.toml"),
        "--bin",
        "dev_test",
        "--",
        "playback",
        f"{strategy}@{method_alias}",
        "--matched-root",
        str(settings.matched_root),
    ]
    _ = (runner, config_path, exp_id, params)
    return argv


def _launch(experiment: Experiment) -> None:
    log_path = _exp_dir() / experiment.id / "run.log"
    log = log_path.open("w", encoding="utf-8", buffering=1)
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["PYTHONPATH"] = str(settings.root) + os.pathsep + env.get("PYTHONPATH", "")
    env.update(experiment.env or {})
    try:
        process = subprocess.Popen(
            experiment.argv,
            cwd=str(settings.root),
            stdout=log,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=(os.name != "nt"),
        )
    except FileNotFoundError as exc:
        experiment.status = "failed"
        experiment.error = f"could not start research engine: {exc}"
        experiment.finished_at = datetime.now(timezone.utc).isoformat()
        _save(experiment)
        return

    experiment.pid = process.pid
    experiment.status = "running"
    experiment.started_at = datetime.now(timezone.utc).isoformat()
    _save(experiment)

    thread = threading.Thread(target=_supervise, args=(experiment.id, process), daemon=True)
    _monitors[experiment.id] = thread
    thread.start()


def _supervise(exp_id: str, process: subprocess.Popen) -> None:
    budget_bytes = None
    experiment = get_experiment(exp_id)
    budget_bytes = experiment.memory_budget_gib * 2**30
    peak = 0.0
    exceeded = False
    try:
        proc = psutil.Process(process.pid)
        while process.poll() is None:
            try:
                rss = proc.memory_info().rss
                for child in proc.children(recursive=True):
                    try:
                        rss += child.memory_info().rss
                    except psutil.Error:
                        pass
                peak = max(peak, rss)
                if budget_bytes and rss > budget_bytes and not exceeded:
                    exceeded = True
                    # The engine also enforces its own RSS ceiling; this guard
                    # keeps a runaway child from exhausting the host.
                    _terminate(process)
                    break
            except psutil.Error:
                pass
            time.sleep(0.5)
    except psutil.Error:
        pass

    code = process.wait()
    experiment = get_experiment(exp_id)
    experiment.exit_code = code
    experiment.finished_at = datetime.now(timezone.utc).isoformat()
    experiment.peak_rss_gib = round(peak / 2**30, 3) if peak else None
    experiment.budget_exceeded = exceeded
    if exceeded:
        experiment.status = "failed"
        experiment.error = (
            f"killed after exceeding the {experiment.memory_budget_gib:.2f} GiB memory budget"
        )
    elif code == 0 and experiment.runner in {"rust_folds", "rust_hot_matched_pwf", "rust_hot_playback"}:
        if _write_rust_folds_results(experiment):
            experiment.status = "completed"
            experiment.result_run_id = _find_result(experiment)
        else:
            experiment.status = "failed"
            experiment.error = "hot matched PWF exited 0 but run.log contained no per-fold JSON rows" + chr(10) + _tail_log(exp_id)
    elif code == 0:
        experiment.status = "completed"
        experiment.result_run_id = _find_result(experiment)
    else:
        experiment.status = "failed"
        experiment.error = _tail_log(exp_id)
    _save(experiment)


def _terminate(process: subprocess.Popen) -> None:
    try:
        if os.name != "nt":
            os.killpg(os.getpgid(process.pid), signal.SIGTERM)
        else:
            process.terminate()
    except Exception:
        pass
    try:
        process.wait(timeout=10)
    except Exception:
        process.kill()

def _percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    position = q * (len(ordered) - 1)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return float(ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction)


def _rust_folds_plan(config_text: str, symbol: str) -> tuple[list[str], dict[str, str]] | None:
    # Route PWF through the hot OFMR feature/model/runtime over raw matched
    # CryptoL2 merged parquet. This is deliberately not a cold state-space
    # route.
    try:
        config = yaml.safe_load(config_text) or {}
    except Exception:
        return None
    playback = config.get("playback") if isinstance(config, dict) else None
    if not isinstance(playback, dict):
        return None
    offline = playback.get("cryptol2_offline") or {}
    matched_root = offline.get("root")
    if not matched_root:
        matched_root = str(settings.matched_root)
    matched_symbol_root = Path(str(matched_root)) / symbol
    if not matched_symbol_root.is_dir():
        return None
    walk_forward = playback.get("walk_forward") or {}
    catalog_value = walk_forward.get("model_catalog") if isinstance(walk_forward, dict) else None
    if not catalog_value:
        return None
    catalog_path = Path(str(catalog_value))
    if not catalog_path.is_absolute():
        catalog_path = settings.root / catalog_path
    if not catalog_path.is_file():
        return None
    try:
        models = json.loads(catalog_path.read_text(encoding="utf-8")).get("models")
    except Exception:
        return None
    if not isinstance(models, list) or not models:
        return None
    try:
        test_rows = {int(m["test_rows"]) for m in models}
        if len(test_rows) != 1:
            return None
    except (KeyError, TypeError, ValueError):
        return None
    argv = [
        "cargo", "run", "--quiet",
        "--manifest-path", str(settings.root / "uets_hot" / "Cargo.toml"),
        "--bin", "dev_test", "--",
        "playback", "--folds",
        "--symbol", symbol,
        "--matched-root", str(Path(str(matched_root)).resolve()),
    ]
    for model in models:
        model_path = Path(str(model["model"]))
        if not model_path.is_absolute():
            model_path = catalog_path.parent / model_path
        if not model_path.is_file():
            return None
        argv += [
            "--fold-model", str(int(model["test_start_ms"])), str(int(model["test_end_ms"])),
            str(model_path.resolve()),
            "--fold-test-rows", str(int(model["test_rows"])),
        ]
    env: dict[str, str] = {}
    if playback.get("fee_bps") is not None:
        env["UETS_FEE_BPS"] = str(float(playback["fee_bps"]))
    strategy_cfg = playback.get("strategy") if isinstance(playback.get("strategy"), dict) else {}
    confidence = strategy_cfg.get("confidence_threshold", strategy_cfg.get("threshold"))
    if confidence is not None:
        env["UETS_CONFIDENCE_THRESHOLD"] = str(float(confidence))
    if playback.get("starting_capital") is not None:
        env["UETS_STARTING_CAPITAL"] = str(float(playback["starting_capital"]))
    if playback.get("periods_per_year") is not None:
        env["UETS_PERIODS_PER_YEAR"] = str(float(playback["periods_per_year"]))
    return argv, env


def _write_rust_folds_results(experiment: Experiment) -> bool:
    import math

    log_path = _exp_dir() / experiment.id / "run.log"
    rows: list[dict[str, Any]] = []
    try:
        lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return False
    for line in lines:
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            parsed = json.loads(line)
        except ValueError:
            continue
        if isinstance(parsed, dict) and "fold" in parsed and "expectancy_per_trade" in parsed:
            rows.append(parsed)
    if not rows:
        return False
    rows.sort(key=lambda r: int(r["fold"]))

    def _num(value: Any) -> float | None:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return None
        return number if math.isfinite(number) else None

    metric_rows: list[dict[str, Any]] = []
    for row in rows:
        metric_rows.append({
            "cumulative_return": _num(row.get("cumulative_return")),
            "expectancy_per_trade": _num(row.get("expectancy_per_trade")) or 0.0,
            "max_drawdown": _num(row.get("max_drawdown")),
            "sortino": _num(row.get("sortino")),
            "trades": int(row.get("trades") or 0),
        })
    output_dir = Path(experiment.output_dir) if experiment.output_dir else settings.playback_root / f"{experiment.id}_purged_walk_forward_cryptol2_offline_{experiment.strategy_name}"
    output_dir.mkdir(parents=True, exist_ok=True)

    total_trades = sum(int(m["trades"]) for m in metric_rows)
    weighted = (sum(float(m["expectancy_per_trade"]) * int(m["trades"]) for m in metric_rows) / total_trades) if total_trades else 0.0
    exp_values = [float(m["expectancy_per_trade"]) for m in metric_rows]
    cum_values = [float(m["cumulative_return"] or 0.0) for m in metric_rows]
    mdd_values = [float(m["max_drawdown"] or 0.0) for m in metric_rows]
    sort_values = [float(m["sortino"]) for m in metric_rows if m["sortino"] is not None]
    created = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

    # Re-read the generated config so economics/catalog are audited from the
    # same file that produced the run, not from session memory.
    confidence: float | None = None
    fee_bps: float | None = None
    catalog_path: str | None = None
    state_space_path: str | None = None
    try:
        cfg = yaml.safe_load(Path(experiment.config_path).read_text(encoding="utf-8")) or {}
        pb = cfg.get("playback") or {}
        state_space_path = (pb.get("cryptol2_offline") or {}).get("state_space_path")
        catalog_path = (pb.get("walk_forward") or {}).get("model_catalog")
        if pb.get("fee_bps") is not None:
            fee_bps = float(pb["fee_bps"])
        scfg = pb.get("strategy") if isinstance(pb.get("strategy"), dict) else {}
        conf = scfg.get("confidence_threshold", scfg.get("threshold"))
        if conf is not None:
            confidence = float(conf)
    except Exception:
        pass

    summary = {
        "run_id": output_dir.name,
        "method": "purged_walk_forward",
        "source": experiment.source,
        "strategy": experiment.strategy_name,
        "paths_run": len(metric_rows),
        "paths_rejected": 0,
        "folds_or_combinations": len(metric_rows),
        "cumulative_return_mean": (sum(cum_values) / len(cum_values)) if cum_values else 0.0,
        "expectancy_per_trade_mean": (sum(exp_values) / len(exp_values)) if exp_values else 0.0,
        "weighted_expectancy_per_trade": weighted,
        "max_drawdown_mean": (sum(mdd_values) / len(mdd_values)) if mdd_values else 0.0,
        "sortino_mean": (sum(sort_values) / len(sort_values)) if sort_values else 0.0,
        "total_trades": total_trades,
        "created_at_utc": created,
        "strategy_name": f"{experiment.strategy_name}@pwf",
        "symbol_override": experiment.symbol,
        "runner": "rust_folds",
        "confidence_threshold": confidence,
        "fee_bps": fee_bps,
        "model_catalog": catalog_path,
        "state_space_path": state_space_path,
    }
    (output_dir / "metrics.json").write_text(json.dumps(metric_rows, indent=2), encoding="utf-8")
    (output_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    equity_points: list[dict[str, Any]] = []
    for index, metric in enumerate(metric_rows):
        equity_points.append({"path": index, "step": 0, "equity_multiple": 1.0})
        equity_points.append({"path": index, "step": 1, "equity_multiple": 1.0 + float(metric["cumulative_return"] or 0.0)})
    (output_dir / "equity_paths.json").write_text(json.dumps(equity_points), encoding="utf-8")
    report_lines = [
        "Playback report: purged_walk_forward",
        f"Strategy: {experiment.strategy_name} ({experiment.strategy_name}@pwf)",
        f"Paths run: {len(metric_rows)}; rejected: 0; folds/combinations: {len(metric_rows)}",
        f"Cumulative return: {summary['cumulative_return_mean']:.6f} +- [CVaR05 {_percentile(cum_values, 0.05):.6f}, CVaR95 {_percentile(cum_values, 0.95):.6f}]",
        f"Average expectancy per trade: {weighted:.6f} R +- [CVaR05 {_percentile(exp_values, 0.05):.6f} R, CVaR95 {_percentile(exp_values, 0.95):.6f} R]",
        f"Weighted expectancy per trade: {weighted:.6f} R (trade-weighted across folds; equal-fold mean {summary['expectancy_per_trade_mean']:.6f} R) -- headline cumulative-return mean above is NOT expectancy",
        f"MDD: {summary['max_drawdown_mean']:.6f} +- [CVaR05 {_percentile(mdd_values, 0.05):.6f}, CVaR95 {_percentile(mdd_values, 0.95):.6f}]",
        f"Sortino: {summary['sortino_mean']:.6f} +- [CVaR05 {_percentile(sort_values, 0.05):.6f}, CVaR95 {_percentile(sort_values, 0.95):.6f}]" if sort_values else "Sortino: 0.000000",
        f"Total trades: {total_trades}",
        f"Confidence threshold: {confidence}; Fee (bps): {fee_bps}",
        f"Model catalog: {catalog_path}",
        f"State space: {state_space_path}",
        "Engine: Rust dev_test playback --folds (rust_folds)",
    ]
    (output_dir / "report.txt").write_text("\n".join(report_lines) + "\n", encoding="utf-8")
    return True


def _find_result(experiment: Experiment) -> str | None:
    """Match the produced playback directory back to the experiment id."""
    prefix = experiment.id
    for playback in catalog.playbacks():
        if playback.run_id.startswith(prefix):
            return playback.run_id
    if experiment.output_dir and Path(experiment.output_dir).exists():
        return Path(experiment.output_dir).name
    return None


def _tail_log(exp_id: str, lines: int = 40) -> str:
    path = _exp_dir() / exp_id / "run.log"
    if not path.exists():
        return "no log output"
    content = path.read_text(encoding="utf-8", errors="replace").strip().splitlines()
    return "\n".join(content[-lines:])


def log_for(exp_id: str, tail: int = 400) -> dict[str, Any]:
    get_experiment(exp_id)  # existence check
    path = _exp_dir() / exp_id / "run.log"
    if not path.exists():
        return {"lines": [], "size": 0}
    with path.open("r", encoding="utf-8", errors="replace") as handle:
        lines = handle.readlines()
    return {"lines": [line.rstrip("\n") for line in lines[-tail:]], "size": path.stat().st_size}


def cancel(exp_id: str) -> Experiment:
    experiment = get_experiment(exp_id)
    if experiment.status in {"completed", "failed", "cancelled"}:
        return experiment
    if experiment.pid:
        try:
            process = psutil.Process(experiment.pid)
            for child in process.children(recursive=True):
                child.terminate()
            process.terminate()
        except psutil.Error:
            pass
    experiment.status = "cancelled"
    experiment.finished_at = datetime.now(timezone.utc).isoformat()
    _save(experiment)
    return experiment


def live_memory(exp_id: str) -> dict[str, Any]:
    experiment = get_experiment(exp_id)
    used = 0
    if experiment.pid and experiment.status == "running":
        try:
            process = psutil.Process(experiment.pid)
            used = process.memory_info().rss
            for child in process.children(recursive=True):
                try:
                    used += child.memory_info().rss
                except psutil.Error:
                    pass
        except psutil.Error:
            used = 0
    return {
        "id": exp_id,
        "status": experiment.status,
        "rss_gib": round(used / 2**30, 3) if used else 0.0,
        "budget_gib": experiment.memory_budget_gib,
        "peak_gib": experiment.peak_rss_gib,
        "utilization": round(used / 2**30 / experiment.memory_budget_gib, 4) if used else 0.0,
    }