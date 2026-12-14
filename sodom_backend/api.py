"""HTTP API for the SODOM frontend.

Loopback-only JSON. The frontend never touches RocksDB, parquet or UETS
processes directly; every read is normalised here.
"""

from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path
from typing import Any, Literal

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from . import brackets
from . import databases as databases_mod
from . import experiments as experiments_mod
from . import history, live, lob, monitoring, series, strategies
from . import uets as uets_mod
from .catalog import catalog
from .config import settings
from .series import DataError, iso, parse_window

app = FastAPI(title="SODOM backend", version="0.1.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://127.0.0.1:5173", "tauri://localhost", "http://tauri.localhost"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def _fail(exc: Exception, status: int = 400) -> HTTPException:
    return HTTPException(status_code=status, detail=str(exc))


# --------------------------------------------------------------------------- #
# Health & catalog
# --------------------------------------------------------------------------- #


@app.get("/api/health")
def health() -> dict[str, Any]:
    return {
        "ok": True,
        "root": str(settings.root),
        "db_root": str(settings.db_root),
        "live_reader": live.availability(),
    }


@app.get("/api/catalog/datasets")
def datasets() -> dict[str, Any]:
    items = catalog.datasets()
    return {
        "datasets": [d.to_public() for d in items],
        "legend": {
            "capabilities": {
                "candles": "OHLCV can be built from actual trade records",
                "footprint": "aggressor-classified volume at price is available",
                "lob": "an order-book reconstruction exists (not derived from trades)",
                "depth-profile": "depth buckets at fixed percentages from mid",
            }
        },
    }


@app.get("/api/catalog/datasets/{dataset_id:path}")
def dataset_detail(dataset_id: str) -> dict[str, Any]:
    dataset = catalog.dataset(dataset_id)
    if dataset is None:
        raise _fail(f"unknown dataset {dataset_id}", 404)
    return dataset.to_public()


@app.get("/api/catalog/databases")
def catalog_databases() -> dict[str, Any]:
    """Every database discovered under uets_db, described from its own files.

    Nothing here is keyed by a hard-coded name: drop a parquet tree or a
    daily-store tree under uets_db and it appears on the next scan.
    """
    items = databases_mod.registry.all()
    return {
        "root": str(settings.db_root),
        "databases": [d.to_public() for d in items],
        "counts": {
            kind: sum(1 for d in items if d.kind == kind)
            for kind in ("parquet", "store", "run")
        },
        "playback_history": {
            "root": str(history.history_root()),
            "days": history.existing_days(),
            "manifest": history.manifest(),
        },
    }


@app.get("/api/catalog/sources")
def chart_sources() -> dict[str, Any]:
    """Sources the main chart can load, built from the database scan."""
    market = []
    for database in databases_mod.parquet_databases():
        if "candles" not in database.capabilities:
            continue
        market.append(
            {
                "id": database.id,
                "type": "market",
                "label": f"{database.symbol or database.rel} · {database.label}",
                "symbol": database.symbol,
                "coverage": database.coverage,
                "capabilities": database.capabilities,
                "source": database.rel,
                "databases": [database.id],
            }
        )

    playbacks = [
        {
            "id": p.run_id,
            "type": "playback",
            "label": f"{p.strategy} · {p.method}",
            "symbol": "BTCUSDT",
            "created_at_utc": p.to_public()["created_at_utc"],
            "method": p.method,
            "strategy": p.strategy,
            "total_trades": p.summary.get("total_trades"),
            "cumulative_return_mean": p.summary.get("cumulative_return_mean"),
            "expectancy_per_trade_mean": p.summary.get("expectancy_per_trade_mean"),
            "max_drawdown_mean": p.summary.get("max_drawdown_mean"),
            "sortino_mean": p.summary.get("sortino_mean"),
            "has_report": bool(p.report),
        }
        for p in catalog.playbacks()
    ]

    # Any daily-store tree is a selectable session, not just live_db: live,
    # playback runtime stores and playback_history all share one reader.
    sessions = []
    for store in databases_mod.store_databases():
        for day in store.days:
            sessions.append(
                {
                    "id": f"{store.rel}:{day}",
                    "type": "session",
                    "label": f"{store.path.name} · {day}",
                    "symbol": store.symbol,
                    "store": store.rel,
                    "store_id": store.id,
                    "day": day,
                    "instances": [],
                    "chart_available": True,
                    "capabilities": store.capabilities,
                }
            )
    return {
        # The default is whichever dataset covers the most history, not a name:
        # dropping a new parquet tree in can legitimately make it the default.
        "default": max(
            market,
            key=lambda m: (m.get("coverage") or {}).get("days_available") or 0,
            default=None,
        )["id"]
        if market
        else None,
        "market": market,
        "playbacks": playbacks,
        "sessions": sessions,
        "stores": [s.to_public() for s in databases_mod.store_databases()],
        "databases": [d.to_public() for d in databases_mod.registry.all()],
    }


# --------------------------------------------------------------------------- #
# Chart data
# --------------------------------------------------------------------------- #


@app.get("/api/chart/candles")
def chart_candles(
    symbol: str = "BTCUSDT",
    start: str | None = None,
    end: str | None = None,
    interval: int = Query(60, ge=1, le=86_400),
    dataset_id: str | None = None,
) -> dict[str, Any]:
    window = parse_window(start, end, default_days=1)
    try:
        if dataset_id:
            database = databases_mod.database(dataset_id)
            if database is None:
                raise _fail(f"unknown database {dataset_id}", 404)
            return series.candles_from_database(database, window, interval)
        return series.candles(symbol.upper(), window, interval)
    except DataError as exc:
        raise _fail(exc, 422)


@app.get("/api/chart/footprint")
def chart_footprint(
    symbol: str = "BTCUSDT",
    start: str | None = None,
    end: str | None = None,
    interval: int = Query(60, ge=1, le=86_400),
    tick: float = Query(1.0, gt=0),
) -> dict[str, Any]:
    window = parse_window(start, end, default_days=1)
    try:
        return series.footprint(symbol.upper(), window, interval, tick)
    except DataError as exc:
        raise _fail(exc, 422)


@app.get("/api/chart/depth")
def chart_depth(
    symbol: str = "BTCUSDT",
    start: str | None = None,
    end: str | None = None,
    buckets: int = Query(120, ge=10, le=600),
) -> dict[str, Any]:
    window = parse_window(start, end, default_days=1)
    try:
        return series.depth_profile(symbol.upper(), window, buckets)
    except DataError as exc:
        raise _fail(exc, 422)


@app.get("/api/chart/book")
def chart_book(
    symbol: str = "BTCUSDT",
    ts: int = Query(..., description="UTC milliseconds"),
    profile_window_ms: int | None = Query(None, ge=1000, le=3_600_000),
    tick: float | None = None,
) -> dict[str, Any]:
    return lob.book_at(symbol.upper(), ts, profile_window_ms, tick)


@app.get("/api/chart/book/range")
def chart_book_range(symbol: str = "BTCUSDT", start: str | None = None, end: str | None = None) -> dict[str, Any]:
    window = parse_window(start, end, default_days=1)
    try:
        return lob.book_range(symbol.upper(), window.start_ms, window.end_ms)
    except DataError as exc:
        raise _fail(exc, 422)


@app.get("/api/chart/trades")
def chart_trades(
    symbol: str = "BTCUSDT",
    start: str | None = None,
    end: str | None = None,
    limit: int = Query(200, ge=1, le=5000),
) -> dict[str, Any]:
    window = parse_window(start, end, default_days=1)
    try:
        table, source = series._trades(symbol.upper(), window)
    except DataError as exc:
        raise _fail(exc, 422)
    rows = table.to_pylist()[:limit]
    return {
        "symbol": symbol.upper(),
        "source": source,
        "columns": ["ts", "price", "qty", "buyer_is_maker", "agg_trade_id", "first_trade_id", "last_trade_id"],
        "rows": rows,
        "truncated": table.num_rows > limit,
        "total_in_window": table.num_rows,
    }


@app.get("/api/chart/record")
def chart_record(dataset_id: str, ts: int, limit: int = Query(5, ge=1, le=50)) -> dict[str, Any]:
    """Raw record(s) at a timestamp — backs the Data Inspector.

    Returns the row at or immediately before ``ts`` plus the next few rows so the
    inspector can show the actual source record, not a derived summary.
    """
    dataset = catalog.dataset(dataset_id)
    if dataset is None:
        raise _fail(f"unknown dataset {dataset_id}", 404)
    window = series.Window(ts - 1, ts + 5 * 60_000)
    files = series._files_for_window(dataset, window)
    if not files:
        raise _fail("no file covers that timestamp", 404)
    rows: list[dict[str, Any]] = []
    for path in files:
        table = pq.read_table(path)
        column = table.column(dataset.time_column)
        mask = pc.and_(pc.greater_equal(column, pa.scalar(window.start_ms, type=column.type)),
                       pc.less(column, pa.scalar(window.end_ms, type=column.type)))
        for row in table.filter(mask).slice(0, limit).to_pylist():
            rows.append(row)
        if rows:
            break
    return {
        "dataset": dataset.id,
        "source_file": str(Path(files[0]).relative_to(settings.root)) if Path(files[0]).is_relative_to(settings.root) else str(files[0]),
        "time_column": dataset.time_column,
        "rows": rows,
        "note": "values are exactly what the parquet file stores; strings are not coerced",
    }


# --------------------------------------------------------------------------- #
# Playbacks & live sessions
# --------------------------------------------------------------------------- #


@app.get("/api/playbacks")
def playbacks() -> dict[str, Any]:
    return {"playbacks": [p.to_public() for p in catalog.playbacks()]}


@app.get("/api/playbacks/{run_id}")
def playback_detail(run_id: str) -> dict[str, Any]:
    playback = catalog.playback(run_id)
    if playback is None:
        raise _fail(f"unknown playback {run_id}", 404)
    equity: list[dict[str, Any]] = []
    # The runner writes JSON for current runs and CSV for older ones; both are
    # real measured paths, so read whichever exists instead of only the legacy
    # file name.
    json_path = playback.path / "equity_paths.json"
    csv_path = playback.path / "equity_paths.csv"
    try:
        if json_path.exists():
            for i, row in enumerate(json.loads(json_path.read_text(encoding="utf-8"))):
                if i >= 6000:
                    break
                equity.append(
                    {
                        "path": int(row.get("path", 0)),
                        "step": int(row.get("step", 0)),
                        "equity": float(row.get("equity_multiple", "nan")),
                    }
                )
        elif csv_path.exists():
            with csv_path.open(newline="", encoding="utf-8") as handle:
                for i, row in enumerate(csv.DictReader(handle)):
                    if i >= 6000:
                        break
                    equity.append(
                        {
                            "path": int(row.get("path", 0) or 0),
                            "step": int(row.get("step", 0) or 0),
                            "equity": float(row.get("equity_multiple", "nan")),
                        }
                    )
    except (OSError, ValueError, json.JSONDecodeError):
        equity = []

    timeline: list[dict[str, Any]] = []
    timeline_path = playback.path / "timeline.jsonl"
    if timeline_path.exists():
        try:
            with timeline_path.open(encoding="utf-8") as handle:
                for i, line in enumerate(handle):
                    if i >= 200_000 or not line.strip():
                        break
                    row = json.loads(line)
                    timeline.append(
                        {
                            "fold": row.get("fold"),
                            "t": row.get("timestamp_ms"),
                            "price": row.get("price"),
                            "position": row.get("position"),
                            "risk": row.get("risk_fraction"),
                        }
                    )
        except (OSError, ValueError, json.JSONDecodeError):
            timeline = []

    payload = playback.to_public(include_metrics=True)
    payload["report"] = playback.report
    payload["equity"] = equity
    payload["timeline"] = timeline
    payload["symbol"] = "BTCUSDT"
    payload["chart_available"] = bool(timeline)
    payload["chart_unavailable_reason"] = (
        None
        if timeline
        else (
            "This playback directory contains aggregate results (equity paths, "
            "metrics, report) but no per-bar market timeline, so it cannot be "
            "replayed candle-by-candle. New OFMR playback runs write "
            "timeline.jsonl; older runs predate it."
        )
    )
    return payload


def _session_counts(day: str) -> dict[str, Any]:
    """Decoded record counts for one UTC day; errors are reported, not hidden."""
    try:
        decoded = live.counts(day)
    except live.LiveDbError as exc:
        return {
            "trade_count": 0,
            "portfolio_count": 0,
            "telemetry_count": 0,
            "error": str(exc),
        }
    counts = decoded.get("counts") or {}
    errors = decoded.get("errors") or []
    return {
        "trade_count": counts.get("trades", 0),
        "portfolio_count": counts.get("portfolios", 0),
        "telemetry_count": counts.get("telemetry", 0),
        "error": "; ".join(str(e.get("error")) for e in errors) or None,
    }


def _playback_runs() -> list[dict[str, Any]]:
    """Per-day PnL of `mode: playback` runs, decoded from `uets_db/playback_db`.

    Playback writes the same daily stores as a live session, only under its own
    root, so the dashboards can show what a replayed day actually earned
    instead of only the research `uets_db/playback` aggregates.
    """
    root = settings.playback_db_root
    runs: list[dict[str, Any]] = []
    for day in live.list_days(root):
        try:
            decoded = live.counts(day, root=root)
        except live.LiveDbError as exc:
            runs.append({"day": day, "error": str(exc)})
            continue
        counts = decoded.get("counts") or {}
        latest: dict[str, dict[str, Any]] = {}
        try:
            sampled = live.read_day(
                day, root=root, max_trades=0, max_portfolios=200, max_telemetry=0
            )
        except live.LiveDbError:
            sampled = {}
        for record in sampled.get("portfolios") or []:
            instance = record.get("instance")
            if not instance:
                continue
            timestamp = (record.get("timestamp") or {}).get("ms") or 0
            current = latest.get(instance)
            if current is None or timestamp >= current["timestamp_ms"]:
                latest[instance] = {
                    "instance": instance,
                    "timestamp_ms": timestamp,
                    "equity": record.get("equity"),
                    "realized_pnl": record.get("realized_pnl"),
                    "unrealized_pnl": record.get("unrealized_pnl"),
                    "cumulative_return": record.get("cumulative_return"),
                    "drawdown": record.get("drawdown"),
                    "max_drawdown": record.get("max_drawdown"),
                    "trade_count": record.get("trade_count"),
                }
        summaries = [
            {
                "session_id": summary.get("session_id"),
                "final_equity": summary.get("final_equity"),
                "cumulative_return": summary.get("cumulative_return"),
                "max_drawdown": summary.get("max_drawdown"),
                "sortino": summary.get("sortino"),
                "trade_count": summary.get("trade_count"),
                "portfolio_snapshots": summary.get("portfolio_snapshots"),
                "finalized_at": summary.get("finalized_at"),
            }
            for summary in decoded.get("summaries") or []
        ]
        runs.append(
            {
                "day": day,
                "label": f"Playback {day}",
                "sessions": summaries,
                "instances": sorted(latest.values(), key=lambda row: row["instance"]),
                "trade_count": counts.get("trades", 0),
                "portfolio_snapshots": counts.get("portfolios", 0),
                "error": "; ".join(str(e.get("error")) for e in decoded.get("errors") or []) or None,
            }
        )
    return runs


@app.get("/api/playback-db")
def playback_db_runs() -> dict[str, Any]:
    """Playback-mode PnL by UTC day (`uets_db/playback_db`)."""
    return {
        "root": str(settings.playback_db_root),
        "runs": _playback_runs(),
        "reader": live.availability(),
    }


@app.get("/api/sessions")
def sessions() -> dict[str, Any]:
    payload = []
    for session in catalog.live_sessions():
        item = session.to_public()
        item.update(_session_counts(session.session_id))
        payload.append(item)
    return {
        "sessions": payload,
        "playback_runs": _playback_runs(),
        "reader": live.availability(),
    }


@app.get("/api/sessions/{session_id}")
def session_detail(
    session_id: str,
    max_trades: int = Query(5000, ge=0, le=50000),
    max_portfolios: int = Query(2000, ge=0, le=20000),
    refresh: bool = False,
) -> dict[str, Any]:
    session = catalog.live_session(session_id)
    if session is None:
        raise _fail(f"unknown live session {session_id}", 404)
    day = settings.live_db_root / session_id
    instances = []
    for category in ("trades", "portfolio", "telemetry"):
        for store in sorted((day / category).glob("*")) if (day / category).is_dir() else []:
            if store.is_dir():
                instances.append(
                    {
                        "category": category,
                        "instance": store.name,
                        "bytes": sum(f.stat().st_size for f in store.rglob("*") if f.is_file()),
                        "files": len([f for f in store.rglob("*") if f.is_file()]),
                    }
                )
    payload = session.to_public()
    payload["stores"] = instances
    payload["control_files"] = _control_files(session.instances)
    try:
        decoded = live.read_day(
            session_id,
            max_trades=max_trades,
            max_portfolios=max_portfolios,
            max_telemetry=200,
            refresh=refresh,
        )
    except live.LiveDbError as exc:
        payload["decode_error"] = str(exc)
        payload["reader"] = live.availability()
        return payload

    trades = decoded.get("trades") or []
    portfolios = decoded.get("portfolios") or []
    timestamps = [t["event_time"]["ms"] for t in trades if t.get("event_time")]
    timestamps += [p["timestamp"]["ms"] for p in portfolios if p.get("timestamp")]
    payload.update(
        {
            "counts": decoded.get("counts"),
            "trades": trades,
            "equity": [
                {
                    "t": p["timestamp"]["ms"],
                    "iso": p["timestamp"]["iso"],
                    "equity": p.get("equity"),
                    "cash": p.get("cash"),
                    "cumulative_return": p.get("cumulative_return"),
                    "drawdown": p.get("max_drawdown"),
                    "instance": p.get("instance"),
                }
                for p in portfolios
            ],
            "telemetry": decoded.get("telemetry") or [],
            "summaries": decoded.get("summaries") or [],
            "decode_errors": decoded.get("errors") or [],
            "market_source": "aggTrades:BTCUSDT",
            "symbol": next((i.split("@")[1].upper() for i in session.instances if "@" in i), "BTCUSDT"),
            "start_ms": min(timestamps) if timestamps else None,
            "end_ms": max(timestamps) if timestamps else None,
            "reader": live.availability(),
        }
    )
    return payload


@app.get("/api/sessions/{session_id}/trades")
def session_trades(session_id: str, max: int = Query(20000, ge=1, le=50000)) -> dict[str, Any]:
    if catalog.live_session(session_id) is None:
        raise _fail(f"unknown live session {session_id}", 404)
    try:
        decoded = live.read_day(
            session_id,
            max_trades=max,
            max_portfolios=0,
            max_telemetry=0,
        )
    except live.LiveDbError as exc:
        raise _fail(exc, 503)
    return {
        "session_id": session_id,
        "counts": decoded.get("counts"),
        "trades": decoded.get("trades") or [],
        "errors": decoded.get("errors") or [],
    }


def _control_files(instances: list[str]) -> list[dict[str, Any]]:
    root = settings.live_control_root
    if not root.exists():
        return []
    out = []
    wanted = {i.split("@")[0] for i in instances}
    for path in sorted(root.glob("*.yaml")):
        if any(name in path.name for name in wanted) or not wanted:
            try:
                out.append({"file": path.name, "content": path.read_text(encoding="utf-8")[:4000]})
            except OSError:
                continue
    return out[:10]


# --------------------------------------------------------------------------- #
# Daily session stores (live_db, playback_db, playback_history, backups)
# --------------------------------------------------------------------------- #


def _resolve_store(store: str) -> databases_mod.Database:
    database = databases_mod.database(store)
    if database is None:
        database = databases_mod.database(f"store:{store}")
    if database is None or database.kind != "store":
        raise _fail(f"unknown session store {store}", 404)
    return database


def _rr(trade: dict[str, Any]) -> float | None:
    entry, tp, sl = trade.get("entry_price"), trade.get("tp_price"), trade.get("sl_price")
    if entry is None or tp is None or sl is None:
        return None
    risk = abs(entry - sl)
    reward = abs(tp - entry)
    return round(reward / risk, 4) if risk > 0 else None


@app.get("/api/stores")
def stores() -> dict[str, Any]:
    items = []
    for database in databases_mod.store_databases():
        items.append(
            {
                **database.to_public(),
                "days": database.days,
                "history": database.path.name == history.HISTORY_DIRNAME,
            }
        )
    return {
        "root": str(settings.db_root),
        "stores": items,
        "playback_history": {
            "root": str(history.history_root()),
            "days": history.existing_days(),
        },
        "reader": live.availability(),
    }


@app.get("/api/stores/session")
def store_session(
    store: str,
    day: str,
    max_trades: int = Query(5000, ge=0, le=50000),
    max_portfolios: int = Query(2000, ge=0, le=20000),
    refresh: bool = False,
) -> dict[str, Any]:
    """One session day of any store, decoded with the live-session reader.

    The chart overlays `trades` (entry / stop / take-profit / RR) on candles
    from a market database that covers the same instant.
    """
    database = _resolve_store(store)
    if day not in database.days:
        raise _fail(f"{database.rel} has no day {day}", 404)
    try:
        decoded = live.read_day(
            day,
            root=database.path,
            max_trades=max_trades,
            max_portfolios=max_portfolios,
            max_telemetry=200,
            refresh=refresh,
        )
    except live.LiveDbError as exc:
        raise _fail(exc, 503)
    trades = decoded.get("trades") or []
    portfolios = decoded.get("portfolios") or []
    timestamps = [t["event_time"]["ms"] for t in trades if t.get("event_time")]
    timestamps += [p["timestamp"]["ms"] for p in portfolios if p.get("timestamp")]
    instances = sorted({t.get("instance") for t in trades if t.get("instance")})
    for trade in trades:
        trade["rr"] = _rr(trade)
    bracket_context = brackets.attach(
        trades,
        next(
            (i.split("@")[1].upper() for i in instances if "@" in i),
            database.symbol or "BTCUSDT",
        ),
        start_ms=min(timestamps) if timestamps else None,
        end_ms=max(timestamps) if timestamps else None,
    )
    symbol = next(
        (i.split("@")[1].upper() for i in instances if "@" in i),
        database.symbol or "BTCUSDT",
    )
    return {
        "store": database.rel,
        "store_id": database.id,
        "day": day,
        "symbol": symbol,
        "instances": instances,
        "counts": decoded.get("counts"),
        "trades": trades,
        "brackets": bracket_context,
        "equity": [
            {
                "t": p["timestamp"]["ms"],
                "iso": p["timestamp"]["iso"],
                "equity": p.get("equity"),
                "cumulative_return": p.get("cumulative_return"),
                "drawdown": p.get("max_drawdown"),
                "instance": p.get("instance"),
            }
            for p in portfolios
        ],
        "telemetry": decoded.get("telemetry") or [],
        "summaries": decoded.get("summaries") or [],
        "decode_errors": decoded.get("errors") or [],
        "start_ms": min(timestamps) if timestamps else None,
        "end_ms": max(timestamps) if timestamps else None,
        "market_source": f"aggTrades:{symbol}",
        "reader": live.availability(),
    }


@app.get("/api/playback-history")
def playback_history() -> dict[str, Any]:
    return {
        "root": str(history.history_root()),
        "days": history.existing_days(),
        "manifest": history.manifest(),
        "stores": [d.to_public() for d in databases_mod.store_databases()],
    }


class HistoryBuild(BaseModel):
    source: str
    day: str


@app.post("/api/playback-history/build")
def build_playback_history(payload: HistoryBuild) -> dict[str, Any]:
    try:
        record = history.build(payload.source, payload.day)
    except history.HistoryError as exc:
        raise _fail(exc, 422)
    return {"record": record, "days": history.existing_days()}


# --------------------------------------------------------------------------- #
# UETS commands
# --------------------------------------------------------------------------- #


@app.get("/api/uets")
def uets_status() -> dict[str, Any]:
    return {
        "engine": uets_mod.availability(),
        "commands": uets_mod.list_commands(),
        "strategies": [s.to_public() for s in strategies.discovered_strategies()],
    }


class UetsRun(BaseModel):
    strategy: str
    selector: str
    replay_path: str | None = None
    asset: str = "btcusdt"


@app.post("/api/uets/commands")
def uets_run(payload: UetsRun) -> dict[str, Any]:
    try:
        return uets_mod.launch(
            payload.strategy,
            payload.selector,
            replay_path=payload.replay_path,
            asset=payload.asset,
        )
    except uets_mod.UetsError as exc:
        raise _fail(exc, 422)


@app.get("/api/uets/commands/{command_id}")
def uets_command(command_id: str) -> dict[str, Any]:
    try:
        record = uets_mod.get(command_id)
    except uets_mod.UetsError as exc:
        raise _fail(exc, 404)
    record["log"] = uets_mod.log_for(command_id, tail=200)
    return record


@app.get("/api/uets/commands/{command_id}/log")
def uets_command_log(command_id: str, tail: int = Query(400, ge=1, le=4000)) -> dict[str, Any]:
    try:
        return uets_mod.log_for(command_id, tail)
    except uets_mod.UetsError as exc:
        raise _fail(exc, 404)


@app.post("/api/uets/commands/{command_id}/stop")
def uets_stop(command_id: str) -> dict[str, Any]:
    try:
        return uets_mod.stop(command_id)
    except uets_mod.UetsError as exc:
        raise _fail(exc, 404)


# --------------------------------------------------------------------------- #
# Strategies
# --------------------------------------------------------------------------- #


class CreateStrategy(BaseModel):
    name: str = Field(min_length=3, max_length=48)
    description: str = ""
    runtime: Literal["python", "rust"]
    template: Literal["single_asset", "multi_asset"] = "single_asset"
    instruments: list[str] = ["BTCUSDT"]


@app.get("/api/strategies")
def list_strategies(include_archived: bool = False) -> dict[str, Any]:
    items = strategies.all_strategies(include_archived)
    return {
        "strategies": [
            {**s.to_public(), "runs": strategies.runs_for(s.id)} for s in items
        ],
        "runtimes": [
            {"id": "python", "toolchain": "UETSC", "description": "Research strategies executed by UETSC"},
            {"id": "rust", "toolchain": "UETSH", "description": "Hot-path strategies executed by UETSH"},
        ],
        "templates": [
            {"id": "single_asset", "label": "Single asset", "enabled": True},
            {
                "id": "multi_asset",
                "label": "Multi asset",
                "enabled": False,
                "reason": "planned; the UETS research engine runs single-asset paths only",
            },
        ],
    }


@app.post("/api/strategies")
def create_strategy(payload: CreateStrategy) -> dict[str, Any]:
    try:
        strategy = strategies.create_strategy(
            payload.name, payload.description, payload.runtime, payload.template, payload.instruments
        )
    except strategies.StrategyError as exc:
        raise _fail(exc, 422)
    return strategy.to_public()


@app.get("/api/strategies/{strategy_id}")
def strategy_detail(strategy_id: str) -> dict[str, Any]:
    try:
        strategy = strategies.resolve_strategy(strategy_id)
    except strategies.StrategyError as exc:
        raise _fail(exc, 404)
    payload = strategy.to_public()
    payload["files"] = (
        strategies.discovered_files(strategy)
        if strategy.origin == "uets"
        else strategies.bundle_files(strategy)
    )
    payload["runs"] = strategies.runs_for(strategy.id)
    payload["installed"] = _installed(strategy)
    return payload


def _installed(strategy: strategies.Strategy) -> dict[str, Any]:
    target = settings.root / strategy.install_target
    note = (
        "This strategy folder is part of the UETS source tree. SODOM reads it, "
        "runs it through the existing engines, and never modifies it."
        if strategy.origin == "uets"
        else (
            "SODOM generates the bundle in its own state directory. Installing it into "
            "UETS changes UETS source, which SODOM is not permitted to do."
        )
    )
    return {"path": strategy.install_target, "present": target.exists(), "note": note}


@app.post("/api/strategies/{strategy_id}/archive")
def archive_strategy(strategy_id: str) -> dict[str, Any]:
    if strategy_id.startswith(strategies.DISCOVERED_PREFIX):
        raise _fail("strategies that live in a UETS source tree are read-only in SODOM", 409)
    try:
        return strategies.archive_strategy(strategy_id).to_public()
    except strategies.StrategyError as exc:
        raise _fail(exc, 404)


@app.post("/api/strategies/{strategy_id}/restore")
def restore_strategy(strategy_id: str) -> dict[str, Any]:
    if strategy_id.startswith(strategies.DISCOVERED_PREFIX):
        raise _fail("strategies that live in a UETS source tree are read-only in SODOM", 409)
    try:
        return strategies.restore_strategy(strategy_id).to_public()
    except strategies.StrategyError as exc:
        raise _fail(exc, 404)


# --------------------------------------------------------------------------- #
# Research
# --------------------------------------------------------------------------- #


class ExperimentRequest(BaseModel):
    strategy_id: str
    method: Literal["cpcv", "pwf", "mc", "rpwf"]
    symbol: str = "BTCUSDT"
    source: Literal["cryptol2_offline", "cryptol2", "synthetic"] = "cryptol2_offline"
    start_date: date
    end_date: date
    parameters: dict[str, Any] = Field(default_factory=dict)
    memory_budget_gib: float | None = None


@app.get("/api/research/options")
def research_options() -> dict[str, Any]:
    every = strategies.all_strategies()
    eligible = [s.to_public() for s in every if s.runtime == "rust"]
    all_strategies = [s.to_public() for s in every]
    # The list is the scan result; a new folder + trade.yaml under
    # uets_hot/strategy appears here with no code change. `engine_type` is read
    # from that bundle's YAML, which is what the research engine dispatches on.
    engine_types = {s.name: s.engine_type for s in every}
    return {
        "methods": [
            {"id": key, **value} for key, value in experiments_mod.METHODS.items()
        ],
        "eligible_strategies": eligible,
        "engine_types": engine_types,
        "ineligible_strategies": [
            {**s, "reason": "UETSC (Python) strategies are not part of this stress-test workflow"}
            for s in all_strategies
            if s["runtime"] != "rust"
        ],
        "resources": experiments_mod.resources(),
        "coverage": experiments_mod.source_coverage(),
        "symbols": sorted(
            p.name for p in settings.parquet_root.iterdir() if p.is_dir()
        ) if settings.parquet_root.exists() else [],
    }


@app.get("/api/research/experiments")
def list_experiments() -> dict[str, Any]:
    return {"experiments": [e.to_public() for e in experiments_mod.list_experiments()]}


@app.post("/api/research/experiments")
def create_experiment(payload: ExperimentRequest) -> dict[str, Any]:
    try:
        experiment = experiments_mod.submit(
            strategy_id=payload.strategy_id,
            method=payload.method,
            symbol=payload.symbol.upper(),
            source=payload.source,
            start=payload.start_date,
            end=payload.end_date,
            parameters=payload.parameters,
            memory_budget_gib=payload.memory_budget_gib,
        )
    except experiments_mod.ExperimentError as exc:
        raise _fail(exc, 422)
    except strategies.StrategyError as exc:
        raise _fail(exc, 404)
    return experiment.to_public()


@app.get("/api/research/experiments/{exp_id}")
def experiment_detail(exp_id: str) -> dict[str, Any]:
    try:
        experiment = experiments_mod.get_experiment(exp_id)
    except experiments_mod.ExperimentError as exc:
        raise _fail(exc, 404)
    payload = experiment.to_public()
    payload["memory"] = experiments_mod.live_memory(exp_id)
    payload["log"] = experiments_mod.log_for(exp_id, tail=200)
    return payload


@app.get("/api/research/experiments/{exp_id}/log")
def experiment_log(exp_id: str, tail: int = Query(400, ge=1, le=4000)) -> dict[str, Any]:
    try:
        return experiments_mod.log_for(exp_id, tail)
    except experiments_mod.ExperimentError as exc:
        raise _fail(exc, 404)


@app.get("/api/research/experiments/{exp_id}/memory")
def experiment_memory(exp_id: str) -> dict[str, Any]:
    try:
        return experiments_mod.live_memory(exp_id)
    except experiments_mod.ExperimentError as exc:
        raise _fail(exc, 404)


@app.post("/api/research/experiments/{exp_id}/cancel")
def cancel_experiment(exp_id: str) -> dict[str, Any]:
    try:
        return experiments_mod.cancel(exp_id).to_public()
    except experiments_mod.ExperimentError as exc:
        raise _fail(exc, 404)


# --------------------------------------------------------------------------- #
# Center
# --------------------------------------------------------------------------- #


@app.get("/api/center/status")
def center_status() -> dict[str, Any]:
    return monitoring.status()


@app.post("/api/center/refresh")
def center_refresh() -> dict[str, Any]:
    catalog.refresh()
    return monitoring.status()