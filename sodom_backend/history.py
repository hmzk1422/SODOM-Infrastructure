"""Playback history in the live-session format.

`uets_db/playback_history/` is a daily RocksDB store tree laid out exactly like
`uets_db/live_db/`:

    playback_history/<YYYY-MM-DD>/trades/<strategy@asset>/
    playback_history/<YYYY-MM-DD>/portfolio/<strategy@asset>/
    playback_history/<YYYY-MM-DD>/telemetry/

Only the *source* of the records changes: a session captured from a websocket is
re-stored from history instead of being written live. The binary schema is
untouched, so `sodom_db_reader` (and therefore the chart, the trade table and the
existing live-session endpoints) reads it with no special case.

Nothing is synthesised. If a source day has no store for a category, the
category is absent from the copy and the build result says so.
"""

from __future__ import annotations

import json
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import databases
from .config import settings

HISTORY_DIRNAME = "playback_history"
CATEGORIES = ("trades", "portfolio", "telemetry")
DAY_STORE_SUFFIX = {
    "trades": "trades",
    "portfolio": "portfolio",
}


class HistoryError(ValueError):
    pass


def history_root() -> Path:
    return settings.db_root / HISTORY_DIRNAME


def _instance_name(raw: str) -> str:
    """`live_1796_..._ofmr_btcusdt` -> `ofmr@btcusdt`; already-normalised names pass through."""
    if "@" in raw:
        return raw
    parts = raw.split("_")
    if len(parts) >= 2:
        strategy, asset = parts[-2], parts[-1]
        if strategy and asset:
            return f"{strategy}@{asset}"
    return raw


def manifest() -> dict[str, Any]:
    path = history_root() / "manifest.json"
    if not path.exists():
        return {"root": str(history_root()), "days": {}, "note": "no playback history built yet"}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {"root": str(history_root()), "days": {}, "error": f"unreadable {path}"}


def existing_days() -> list[str]:
    root = history_root()
    if not root.is_dir():
        return []
    return sorted(p.name for p in root.iterdir() if p.is_dir() and databases.DAY_RE.match(p.name))


_TS_RE = re.compile(r'"timestamp":(\d+)')
_BID_RE = re.compile(r'"book_state__best_bid_price":(-?[0-9.eE+]+)')
_ASK_RE = re.compile(r'"book_state__best_ask_price":(-?[0-9.eE+]+)')


def build_market(symbol: str, *, capture_dir: Path | None = None) -> dict[str, Any]:
    """Compress a recorded LOB capture into one mid-price parquet per UTC day.

    The recorded capture (`uets_db/live_capture/<SYM>_*.jsonl`) is the historical
    tape a playback run replays. It is book-only, so the chart series is the
    mid-price implied by `best_bid_price` / `best_ask_price`, downsampled to one
    sample per second. The output lives under the playback history root and is
    discovered by the generic parquet scan like any other database.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    source = capture_dir or (settings.db_root / "live_capture")
    files = sorted(source.glob(f"{symbol.upper()}_*.jsonl"))
    files = [f for f in files if f.stat().st_size > 0]
    if not files:
        raise HistoryError(f"no recorded capture for {symbol} under {source}")
    samples: dict[str, dict[int, float]] = {}
    rows = 0
    kept = 0
    for path in files:
        with path.open("r", encoding="utf-8", errors="replace") as handle:
            for line in handle:
                rows += 1
                bid = _BID_RE.search(line)
                if bid is None:
                    continue
                ask = _ASK_RE.search(line)
                stamp = _TS_RE.search(line)
                if ask is None or stamp is None:
                    continue
                try:
                    price = (float(bid.group(1)) + float(ask.group(1))) / 2.0
                    ns = int(stamp.group(1))
                except ValueError:
                    continue
                if not price > 0:
                    continue
                ms = ns // 1_000_000
                day = datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
                samples.setdefault(day, {})[ms // 1000] = price
                kept += 1
    target = history_root() / "market" / symbol.upper()
    target.mkdir(parents=True, exist_ok=True)
    written: dict[str, int] = {}
    for day, series in sorted(samples.items()):
        seconds = sorted(series)
        table = pa.table(
            {
                "timestamp": pa.array([s * 1000 for s in seconds], type=pa.int64()),
                "price": pa.array([series[s] for s in seconds], type=pa.float64()),
                "quantity": pa.array([0.0] * len(seconds), type=pa.float64()),
            }
        )
        pq.write_table(table, target / f"{day}.parquet")
        written[day] = len(seconds)
    databases.refresh()
    return {
        "symbol": symbol.upper(),
        "capture_files": [f.name for f in files],
        "lines_read": rows,
        "book_samples": kept,
        "days": written,
        "root": str(target),
        "series": "mid = (best_bid_price + best_ask_price) / 2, one sample per second",
    }


def build(source_id: str, day: str) -> dict[str, Any]:
    """Re-store one source session day as playback history.

    ``source_id`` is any discovered ``store:`` database (live_db, playback_db,
    the legacy backups, ...). The day must exist inside it.
    """
    source = databases.database(source_id)
    if source is None:
        raise HistoryError(f"unknown database {source_id!r}")
    if source.kind != "store":
        raise HistoryError(f"{source_id} is a {source.kind} database, not a session store")
    if not databases.DAY_RE.match(day):
        raise HistoryError(f"{day} is not a YYYY-MM-DD day")
    source_day = source.path / day
    if not source_day.is_dir():
        raise HistoryError(f"{source.rel} has no day {day}")

    dest_day = history_root() / day
    copied: dict[str, list[str]] = {}
    missing: list[str] = []
    for category in CATEGORIES:
        source_category = source_day / category
        if not source_category.is_dir():
            missing.append(category)
            continue
        names: list[str] = []
        if category == "telemetry":
            # Telemetry is a single store per day, not per instance.
            if (source_category / "CURRENT").is_file():
                shutil.copytree(source_category, dest_day / category, dirs_exist_ok=True)
                names.append("telemetry")
        else:
            for store in sorted(source_category.iterdir()):
                if not store.is_dir() or not (store / "CURRENT").is_file():
                    continue
                name = _instance_name(store.name)
                shutil.copytree(store, dest_day / category / name, dirs_exist_ok=True)
                names.append(name)
        copied[category] = names

    record = {
        "day": day,
        "source": source.rel,
        "source_kind": source.kind,
        "built_at_utc": datetime.now(timezone.utc).isoformat(),
        "copied": copied,
        "missing_categories": missing,
        "dest": str(dest_day.relative_to(settings.db_root)) if dest_day.is_relative_to(settings.db_root) else str(dest_day),
        "format": "live_db daily store (bincode records, read by sodom_db_reader)",
    }
    root = history_root()
    root.mkdir(parents=True, exist_ok=True)
    current = manifest()
    current.pop("note", None)  # the placeholder note from an empty root
    current.setdefault("days", {})[day] = record
    current["root"] = str(root)
    current["updated_at_utc"] = record["built_at_utc"]
    (root / "manifest.json").write_text(json.dumps(current, indent=2), encoding="utf-8")
    databases.refresh()
    return record
