"""Discovery of every database that exists under ``uets_db``.

Nothing here is keyed by a hard-coded list of names. The scan walks the tree
once and classifies what it finds:

* ``parquet`` — any directory whose parquet files form a readable table series
  (either ``<day>.parquet`` day files, ``merged_<day>.parquet`` style files, or
  ``<day>/*.parquet`` day directories). Columns are detected from the file
  footer, so a dataset that is dropped in tomorrow is selectable without a code
  change.
* ``store`` — any daily-store tree laid out exactly like ``live_db``:
  ``<day>/{trades,portfolio,telemetry}/``. This includes ``playback_db`` and
  ``playback_history``.
* ``run`` — a research playback result directory (``summary.json`` +
  ``report.txt`` + ``equity_paths.*``).

The chart consumes ``parquet`` databases; the trade overlay consumes ``store``
databases; the multi-path chart consumes ``run`` directories.
"""

from __future__ import annotations

import os
import re
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

import pyarrow.parquet as pq

from .config import settings

DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
STAMP_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")
STORE_CATEGORIES = ("trades", "portfolio", "telemetry")
SKIP_DIR_NAMES = {"__pycache__", "target", ".git", "live_control", "live_capture", ".state"}
#: Directory names that hold research results rather than raw market tables.
RUN_ROOTS = {"playback"}

TIME_CANDIDATES = (
    "timestamp",
    "transact_time",
    "event_time",
    "time",
    "ts",
    "received_time",
    "open_time",
)
PRICE_CANDIDATES = ("price", "trade_price", "close", "mark_price", "mid_price", "c")
QTY_CANDIDATES = ("quantity", "qty", "trade_qty", "size", "volume", "v")
SIDE_CANDIDATES = ("is_buyer_maker", "buyer_is_maker", "aggressor_is_buyer", "side")

CACHE_TTL = 20.0


def _numeric(type_text: str) -> bool:
    text = type_text.lower()
    return any(token in text for token in ("int", "float", "double", "decimal", "timestamp"))


def _float_like(type_text: str) -> bool:
    text = type_text.lower()
    return any(token in text for token in ("float", "double", "decimal", "int"))


@dataclass
class Database:
    id: str
    kind: str  # parquet | store | run
    label: str
    path: Path
    rel: str
    symbol: str | None = None
    layout: str | None = None
    time_column: str | None = None
    price_column: str | None = None
    qty_column: str | None = None
    side_column: str | None = None
    event_column: str | None = None
    event_value: str | None = None
    file_count: int = 0
    size_bytes: int = 0
    days: list[str] = field(default_factory=list)
    day_files: dict[str, list[str]] = field(default_factory=dict)
    schema: list[dict[str, str]] = field(default_factory=list)
    capabilities: list[str] = field(default_factory=list)
    detail: dict[str, Any] = field(default_factory=dict)

    @property
    def coverage(self) -> dict[str, Any] | None:
        if not self.days:
            return None
        return {"start": self.days[0], "end": self.days[-1], "days_available": len(self.days)}

    def to_public(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "kind": self.kind,
            "label": self.label,
            "rel": self.rel,
            "symbol": self.symbol,
            "layout": self.layout,
            "time_column": self.time_column,
            "price_column": self.price_column,
            "qty_column": self.qty_column,
            "side_column": self.side_column,
            "event_column": self.event_column,
            "event_value": self.event_value,
            "file_count": self.file_count,
            "size_bytes": self.size_bytes,
            "coverage": self.coverage,
            "days": self.days[:500],
            "schema": self.schema,
            "capabilities": self.capabilities,
            "detail": self.detail,
        }


class Registry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._built_at = 0.0
        self._items: list[Database] = []

    def all(self, force: bool = False) -> list[Database]:
        with self._lock:
            if force or time.time() - self._built_at > CACHE_TTL or not self._items:
                self._items = discover()
                self._built_at = time.time()
            return self._items

    def get(self, database_id: str) -> Database | None:
        return next((d for d in self.all() if d.id == database_id), None)


registry = Registry()


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #


def _rel(path: Path) -> str:
    try:
        return path.relative_to(settings.db_root).as_posix()
    except ValueError:
        return path.as_posix()


def _dir_size(path: Path, limit: int = 5000) -> int:
    total = 0
    seen = 0
    for dirpath, _dirnames, filenames in os.walk(path):
        for name in filenames:
            seen += 1
            if seen > limit:
                return total
            try:
                total += os.path.getsize(os.path.join(dirpath, name))
            except OSError:
                pass
    return total


def _parquet_dirs(path: Path) -> list[Path]:
    return [p for p in path.iterdir() if p.is_dir()]


def _stores_in(path: Path) -> bool:
    """True when ``path`` contains ``<day>/{trades,portfolio,telemetry}`` dirs."""
    try:
        days = [p for p in path.iterdir() if p.is_dir() and DAY_RE.match(p.name)]
    except OSError:
        return False
    if not days:
        return False
    for day in days:
        if any((day / category).is_dir() for category in STORE_CATEGORIES):
            return True
    return False


def _guess_symbol(parts: Iterable[str]) -> str | None:
    for part in parts:
        upper = part.upper()
        if re.fullmatch(r"[A-Z0-9]{5,15}", upper) and any(
            token in upper for token in ("USDT", "USD", "BTC", "ETH", "BNB", "SOL")
        ):
            return upper
    return None


def _parse_days(names: Iterable[str]) -> list[str]:
    days: set[str] = set()
    for name in names:
        match = STAMP_RE.search(name)
        if match:
            days.add(match.group(1))
    return sorted(days)


def _detect(schema) -> dict[str, str | None]:
    """Detect the time/price/qty/side/event columns from a parquet schema.

    Name matching is suffix-aware so merged event tables (``agg__price``,
    ``book_state__best_bid_price``) and future prefixed layouts resolve without
    a per-dataset column map.
    """
    fields = [f for f in schema if not f.name.startswith("__index")]
    by_lower = {f.name.lower(): f for f in fields}
    numeric = [f for f in fields if _numeric(str(f.type))]
    float_like = [f for f in fields if _float_like(str(f.type))]

    def exact(candidates: tuple[str, ...], pool: list) -> str | None:
        for name in candidates:
            for field in pool:
                if field.name.lower() == name:
                    return field.name
        return None

    def suffix(tokens: tuple[str, ...], pool: list, shortest: bool = True) -> str | None:
        matches = [
            f
            for f in pool
            if any(f.name.lower() == token or f.name.lower().endswith(token) for token in tokens)
        ]
        if not matches:
            return None
        matches.sort(key=lambda f: len(f.name))
        return matches[0].name if shortest else matches[0].name

    time_column = exact(TIME_CANDIDATES, numeric) or exact(TIME_CANDIDATES, fields)
    price_column = exact(PRICE_CANDIDATES, float_like) or suffix(("price",), float_like)
    # Volume: prefer `quantity` (merged tables keep `agg__qty` as a null stub
    # next to the populated `agg__quantity`), then qty, then size.
    qty_column = (
        exact(QTY_CANDIDATES, float_like)
        or suffix(("quantity",), float_like)
        or suffix(("qty",), float_like)
        or suffix(("size",), float_like)
    )
    side_column = exact(SIDE_CANDIDATES, fields) or suffix(("is_buyer_maker", "side"), fields)
    event_field = by_lower.get("event_type")
    event_column = event_field.name if event_field is not None else None
    event_value = "TRADE" if event_column and price_column and price_column.lower().startswith("agg") else None
    return {
        "time_column": time_column,
        "price_column": price_column,
        "qty_column": qty_column,
        "side_column": side_column,
        "event_column": event_column,
        "event_value": event_value,
    }


# --------------------------------------------------------------------------- #
# parquet scan
# --------------------------------------------------------------------------- #


def _parquet_database(root: Path, path: Path) -> Database | None:
    files = sorted(path.glob("*.parquet"))
    if not files:
        return None
    detected = _detect(pq.ParquetFile(files[len(files) // 2]).schema_arrow) if files else {}
    fields = [
        {"name": f.name, "type": str(f.type)}
        for f in pq.ParquetFile(files[len(files) // 2]).schema_arrow
        if not f.name.startswith("__index")
    ]
    time_column = detected.get("time_column")
    price_column = detected.get("price_column")
    qty_column = detected.get("qty_column")
    side_column = detected.get("side_column")
    event_column = detected.get("event_column")
    event_value = detected.get("event_value")
    day_files: dict[str, list[str]] = {}
    for file in files:
        match = STAMP_RE.search(file.name)
        if match:
            day_files.setdefault(match.group(1), []).append(str(file))
        elif DAY_RE.match(file.stem):
            day_files.setdefault(file.stem, []).append(str(file))
    capabilities: list[str] = ["rows"]
    if time_column and price_column and qty_column:
        capabilities += ["candles", "footprint"]
    elif time_column and price_column:
        capabilities += ["candles"]
    names = {f["name"].lower() for f in fields}
    if any(name.startswith("bid_price") for name in names):
        capabilities.append("lob")
    symbol = _guess_symbol(path.relative_to(root).parts) or _guess_symbol([path.parent.name])
    return Database(
        id=f"parquet:{_rel(path)}",
        kind="parquet",
        label=f"{path.name} · parquet",
        path=path,
        rel=_rel(path),
        symbol=symbol,
        layout="day-file",
        time_column=time_column,
        price_column=price_column,
        qty_column=qty_column,
        side_column=side_column,
        event_column=event_column,
        event_value=event_value,
        file_count=len(files),
        size_bytes=_dir_size(path),
        days=sorted(day_files),
        day_files=day_files,
        schema=fields,
        capabilities=sorted(set(capabilities)),
        detail={"sample_file": _rel(files[len(files) // 2])},
    )


def _scan_parquet(root: Path, path: Path, out: list[Database], depth: int = 0) -> None:
    if depth > 4:
        return
    try:
        entries = list(path.iterdir())
    except OSError:
        return
    files = [p for p in entries if p.is_file() and p.suffix == ".parquet"]
    dirs = [
        p
        for p in entries
        if p.is_dir() and p.name not in SKIP_DIR_NAMES and not p.name.startswith(".")
    ]
    day_dirs = [p for p in dirs if DAY_RE.match(p.name)]
    if files:
        database = _parquet_database(root, path)
        if database is not None:
            out.append(database)
        return
    if day_dirs and all(any(d.glob("*.parquet")) for d in day_dirs):
        # `<day>/*.parquet` layout: describe the parent from a representative day.
        sample = day_dirs[len(day_dirs) // 2]
        sample_files = sorted(sample.glob("*.parquet"))
        sample_schema = pq.ParquetFile(sample_files[len(sample_files) // 2]).schema_arrow
        detected = _detect(sample_schema)
        time_column = detected.get("time_column")
        price_column = detected.get("price_column")
        qty_column = detected.get("qty_column")
        side_column = detected.get("side_column")
        event_column = detected.get("event_column")
        event_value = detected.get("event_value")
        fields = [
            {"name": f.name, "type": str(f.type)}
            for f in sample_schema
            if not f.name.startswith("__index")
        ]
        day_files = {
            day.name: [str(f) for f in sorted(day.glob("*.parquet"))]
            for day in day_dirs
            if any(day.glob("*.parquet"))
        }
        capabilities: list[str] = ["rows"]
        if time_column and price_column and qty_column:
            capabilities += ["candles", "footprint"]
        elif time_column and price_column:
            capabilities += ["candles"]
        if any(name.lower().startswith("bid_price") for name in (f["name"] for f in fields)):
            capabilities.append("lob")
        out.append(
            Database(
                id=f"parquet:{_rel(path)}",
                kind="parquet",
                label=f"{path.name} · parquet (hourly)",
                path=path,
                rel=_rel(path),
                symbol=_guess_symbol(path.relative_to(root).parts),
                layout="day-dir",
                time_column=time_column,
                price_column=price_column,
                qty_column=qty_column,
                side_column=side_column,
                event_column=event_column,
                event_value=event_value,
                file_count=sum(len(v) for v in day_files.values()),
                size_bytes=_dir_size(path),
                days=sorted(day_files),
                day_files=day_files,
                schema=fields,
                capabilities=sorted(set(capabilities)),
                detail={"sample_file": _rel(sample_files[len(sample_files) // 2])},
            )
        )
        return
    for child in dirs:
        _scan_parquet(root, child, out, depth + 1)


# --------------------------------------------------------------------------- #
# session stores and research runs
# --------------------------------------------------------------------------- #


def _store_database(root: Path, path: Path) -> Database | None:
    days: list[str] = []
    instances: set[str] = set()
    counts = {"trades": 0, "portfolio": 0, "telemetry": 0}
    for day in sorted(p for p in path.iterdir() if p.is_dir() and DAY_RE.match(p.name)):
        present = False
        for category in STORE_CATEGORIES:
            category_dir = day / category
            if not category_dir.is_dir():
                continue
            present = True
            counts[category] += 1
            for store in category_dir.iterdir():
                if store.is_dir() and (store / "CURRENT").is_file():
                    instances.add(f"{category}/{store.name}")
        if present:
            days.append(day.name)
    if not days:
        return None
    manifest: dict[str, Any] = {}
    manifest_path = path / "manifest.json"
    if manifest_path.exists():
        try:
            import json

            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except Exception:
            manifest = {}
    return Database(
        id=f"store:{_rel(path)}",
        kind="store",
        label=f"{path.name} · session store",
        path=path,
        rel=_rel(path),
        symbol=_guess_symbol(sorted(instances)),
        layout="day-store",
        days=days,
        file_count=len(instances),
        size_bytes=_dir_size(path),
        capabilities=["trades", "portfolio", "telemetry", "chart-overlay"],
        detail={
            "stores": sorted(instances)[:400],
            "day_counts": counts,
            "manifest": manifest,
        },
    )


def _run_database(root: Path, path: Path) -> Database | None:
    summary_path = path / "summary.json"
    if not summary_path.is_file():
        return None
    import csv
    import json

    try:
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
    except Exception:
        summary = {}
    paths = 0
    metrics_path = path / "metrics.csv"
    if metrics_path.exists():
        try:
            with metrics_path.open(newline="", encoding="utf-8") as handle:
                paths = sum(1 for _ in csv.DictReader(handle))
        except Exception:
            paths = 0
    return Database(
        id=f"run:{path.name}",
        kind="run",
        label=f"{summary.get('strategy', '?')} · {summary.get('method', '?')}",
        path=path,
        rel=_rel(path),
        layout="result-dir",
        capabilities=["equity-paths", "report"],
        file_count=len([f for f in path.iterdir() if f.is_file()]),
        size_bytes=_dir_size(path),
        detail={
            "run_id": summary.get("run_id", path.name),
            "strategy": summary.get("strategy"),
            "method": summary.get("method"),
            "source": summary.get("source"),
            "created_at_utc": summary.get("created_at_utc"),
            "total_trades": summary.get("total_trades"),
            "paths": paths,
            "cumulative_return_mean": summary.get("cumulative_return_mean"),
            "max_drawdown_mean": summary.get("max_drawdown_mean"),
            "has_report": (path / "report.txt").exists(),
        },
    )


# --------------------------------------------------------------------------- #
# entry point
# --------------------------------------------------------------------------- #


def discover() -> list[Database]:
    root = settings.db_root
    out: list[Database] = []
    if not root.is_dir():
        return out
    for child in sorted(root.iterdir()):
        if not child.is_dir() or child.name.startswith(".") or child.name in SKIP_DIR_NAMES:
            continue
        if child.name in RUN_ROOTS:
            for run_dir in sorted((p for p in child.iterdir() if p.is_dir()), reverse=True):
                database = _run_database(root, run_dir)
                if database is not None:
                    out.append(database)
            continue
        store = _store_database(root, child)
        if store is not None:
            out.append(store)
            # A store root can also carry non-day material (playback_history
            # keeps its market tape under `market/`); scan it too.
            for nested in sorted(child.iterdir()):
                if (
                    nested.is_dir()
                    and not DAY_RE.match(nested.name)
                    and nested.name not in SKIP_DIR_NAMES
                ):
                    _scan_parquet(root, nested, out)
            continue
        _scan_parquet(root, child, out)
    return out


def parquet_databases() -> list[Database]:
    return [d for d in registry.all() if d.kind == "parquet"]


def store_databases() -> list[Database]:
    return [d for d in registry.all() if d.kind == "store"]


def run_databases() -> list[Database]:
    return [d for d in registry.all() if d.kind == "run"]


def database(database_id: str) -> Database | None:
    return registry.get(database_id)


def refresh() -> None:
    registry.all(force=True)
