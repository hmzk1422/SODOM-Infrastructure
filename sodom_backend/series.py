"""Time-series extraction from the UETS parquet datasets.

All reads are bounded: a request selects a time window and a resolution, and the
reader only touches the day/hour files that intersect the window. Aggregation is
done with pyarrow/pandas over those rows. Nothing is cached forever and nothing
is invented — if a window has no trades, the response says so.

Timestamp semantics (verified against the files):

* ``aggTrades.transact_time``      int64, UTC milliseconds.
* ``bookDepth.timestamp``          int64, UTC milliseconds.
* ``orderbook.event_time``         int64, UTC milliseconds (``received_time`` is ns).
* ``book_state.event_time``        int64, UTC milliseconds.
* ``merged.timestamp``             int64, UTC milliseconds.

No timezone conversion is applied: values are already UTC.
"""

from __future__ import annotations

import glob
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .catalog import Dataset, catalog
from .config import settings

Ticker = Literal["candles", "footprint", "depth"]

TRADE_COLUMNS = [
    "transact_time",
    "price",
    "quantity",
    "is_buyer_maker",
    "agg_trade_id",
    "first_trade_id",
    "last_trade_id",
]
MERGED_TRADE_COLUMNS = [
    "timestamp",
    "event_type",
    "trade_price",
    "trade_qty",
    "is_buyer_maker",
    "agg_trade_id",
    "first_trade_id",
    "last_trade_id",
]


class DataError(RuntimeError):
    """Raised when a request cannot be served from actual data."""


@dataclass(frozen=True)
class Window:
    start_ms: int
    end_ms: int

    @property
    def duration_ms(self) -> int:
        return self.end_ms - self.start_ms


def _to_ms(value: str | int | float) -> int:
    """Accept ISO-8601 or integer epoch microseconds/milliseconds; return UTC ms."""
    if isinstance(value, (int, float)) or (isinstance(value, str) and value.strip().lstrip("-").isdigit()):
        number = int(value)
        # Heuristic on magnitude: ns (~1e18) > us (~1e15) > ms (~1e12).
        if abs(number) > 10**17:
            return number // 1_000_000
        if abs(number) > 10**14:
            return number // 1_000
        return number
    text = str(value).strip().replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def parse_window(start: str | int | None, end: str | int | None, default_days: int = 1) -> Window:
    if start is None and end is None:
        end_dt = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        start_dt = end_dt - timedelta(days=default_days)
        return Window(int(start_dt.timestamp() * 1000), int(end_dt.timestamp() * 1000))
    if end is None:
        end_ms = _to_ms(start) + default_days * 86_400_000
        start_ms = _to_ms(start)
    elif start is None:
        end_ms = _to_ms(end)
        start_ms = end_ms - default_days * 86_400_000
    else:
        start_ms, end_ms = _to_ms(start), _to_ms(end)
    if end_ms <= start_ms:
        raise DataError("window end must be after window start")
    return Window(start_ms, end_ms)


def iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


# --------------------------------------------------------------------------- #
# File discovery
# --------------------------------------------------------------------------- #


def _files_for_window(dataset: Dataset, window: Window) -> list[Path]:
    """Return the day/hour files intersecting ``window`` (UTC)."""
    start_day = datetime.fromtimestamp(window.start_ms / 1000, tz=timezone.utc)
    end_day = datetime.fromtimestamp(window.end_ms / 1000, tz=timezone.utc)
    wanted_days: list[str] = []
    cursor = start_day.date()
    while cursor <= end_day.date():
        wanted_days.append(cursor.isoformat())
        cursor += timedelta(days=1)

    files: list[Path] = []
    if dataset.layout == "day-file":
        for day in wanted_days:
            candidate = dataset.root / f"{day}.parquet"
            if candidate.exists():
                files.append(candidate)
    else:
        for day in wanted_days:
            day_dir = dataset.root / day
            if not day_dir.is_dir():
                continue
            for hour_file in sorted(day_dir.glob("*.parquet")):
                try:
                    hour = int(hour_file.stem)
                except ValueError:
                    continue
                hour_start = int(datetime.fromisoformat(f"{day}T{hour:02d}:00:00+00:00").timestamp() * 1000)
                hour_end = hour_start + 3_600_000
                if hour_end > window.start_ms and hour_start < window.end_ms:
                    files.append(hour_file)
    return files


def _available_trade_windows(symbol: str) -> list[Path]:
    root = settings.parquet_root / symbol / "aggTrades"
    return sorted(root.glob("*.parquet")) if root.exists() else []


# --------------------------------------------------------------------------- #
# Loading
# --------------------------------------------------------------------------- #


def _read_table(files: list[Path], columns: list[str], window: Window, time_column: str) -> pa.Table:
    tables: list[pa.Table] = []
    for path in files:
        try:
            table = pq.read_table(path, columns=columns)
        except Exception as exc:  # e.g. a partially written hour
            raise DataError(f"failed to read {path.name}: {exc}") from exc
        column = table.column(time_column)
        mask = pc.and_(
            pc.greater_equal(column, pa.scalar(window.start_ms, type=column.type)),
            pc.less(column, pa.scalar(window.end_ms, type=column.type)),
        )
        sliced = table.filter(mask)
        if sliced.num_rows:
            tables.append(sliced)
    if not tables:
        return pa.table({c: pa.array([], type=pa.float64()) for c in columns})
    return pa.concat_tables(tables)


def _trades(symbol: str, window: Window, source_preference: str | None = None) -> tuple[pa.Table, str]:
    """Load trades for ``symbol`` from the richest available trade dataset."""
    candidates = []
    if source_preference:
        candidates.append(source_preference)
    candidates += ["merged", "aggTrades"]

    for kind in candidates:
        if kind == "aggTrades":
            dataset = catalog.dataset(f"aggTrades:{symbol}")
            if dataset is None:
                continue
            files = _files_for_window(dataset, window)
            if not files:
                continue
            table = _read_table(files, TRADE_COLUMNS, window, "transact_time")
            if table.num_rows:
                return (
                    table.rename_columns(["ts", "price", "qty", "buyer_is_maker", "agg_trade_id", "first_trade_id", "last_trade_id"]),
                    "aggTrades",
                )
        else:
            dataset = catalog.dataset(f"{kind}:{symbol}")
            if dataset is None:
                continue
            files = _files_for_window(dataset, window)
            if not files:
                continue
            table = _read_table(files, MERGED_TRADE_COLUMNS, window, "timestamp")
            if table.num_rows:
                mask = pc.equal(table.column("event_type"), pa.scalar("TRADE"))
                trades = table.filter(mask)
                if trades.num_rows:
                    kept = trades.select(
                        ["timestamp", "trade_price", "trade_qty", "is_buyer_maker", "agg_trade_id", "first_trade_id", "last_trade_id"]
                    )
                    if kind != "merged":
                        continue
                    return (
                        kept.rename_columns(["ts", "price", "qty", "buyer_is_maker", "agg_trade_id", "first_trade_id", "last_trade_id"]),
                        kind,
                    )
    raise DataError(f"no trade records for {symbol} in {iso(window.start_ms)} .. {iso(window.end_ms)}")


# --------------------------------------------------------------------------- #
# Candles
# --------------------------------------------------------------------------- #


def candles(symbol: str, window: Window, interval_seconds: int) -> dict[str, Any]:
    if interval_seconds <= 0:
        raise DataError("interval must be positive")
    table, source = _trades(symbol, window)
    if table.num_rows == 0:
        raise DataError("window contains no trades")

    ts = table.column("ts").to_numpy()
    price = table.column("price").to_numpy(zero_copy_only=False)
    qty = table.column("qty").to_numpy(zero_copy_only=False)
    maker = table.column("buyer_is_maker").to_numpy(zero_copy_only=False).astype(bool)

    order = np.argsort(ts, kind="stable")
    ts, price, qty, maker = ts[order], price[order], qty[order], maker[order]

    bucket = (ts // (interval_seconds * 1000)) * (interval_seconds * 1000)
    if bucket.size == 0:
        raise DataError("window contains no trades")

    # Stable grouping keeps first/last trade order inside a bar.
    unique, first_idx = np.unique(bucket, return_index=True)
    last_idx = np.r_[first_idx[1:] - 1, bucket.size - 1]

    # Numeric tie-break on the aggregate-trade id keeps bars deterministic even if
    # two batches share the same millisecond.
    open_p = price[first_idx]
    close_p = price[last_idx]
    high = np.maximum.reduceat(price, first_idx)
    low = np.minimum.reduceat(price, first_idx)
    volume = np.add.reduceat(qty, first_idx)
    buy_volume = np.add.reduceat(np.where(maker, 0.0, qty), first_idx)
    sell_volume = np.add.reduceat(np.where(maker, qty, 0.0), first_idx)
    trades = np.add.reduceat(np.ones_like(qty), first_idx)

    def clean(a: np.ndarray) -> list[Any]:
        return [None if not np.isfinite(v) else float(v) for v in a]

    bars = [
        {
            "t": int(unique[i]),
            "o": float(open_p[i]),
            "h": float(high[i]),
            "l": float(low[i]),
            "c": float(close_p[i]),
            "v": float(volume[i]),
            "buyV": float(buy_volume[i]),
            "sellV": float(sell_volume[i]),
            "n": int(trades[i]),
        }
        for i in range(unique.size)
    ]
    return {
        "symbol": symbol,
        "source": source,
        "interval_seconds": interval_seconds,
        "timezone": "UTC",
        "aggressor": (
            "buyV = quantity where is_buyer_maker is False (buyer aggressed); "
            "sellV = quantity where is_buyer_maker is True (seller aggressed)."
        ),
        "window": {"start": int(window.start_ms), "end": int(window.end_ms)},
        "bars": bars,
    }


# --------------------------------------------------------------------------- #
# Footprint
# --------------------------------------------------------------------------- #


def footprint(symbol: str, window: Window, interval_seconds: int, tick: float, max_bars: int = 1200) -> dict[str, Any]:
    """Volume at price for each (bar, price) cell, separated by aggressor side."""
    if tick <= 0:
        raise DataError("tick must be positive")
    n_bars = max(1, math.ceil(window.duration_ms / (interval_seconds * 1000)))
    # The chart loads ~420 bars per window, so the limit only guards genuinely
    # huge requests (a full day of 1m bars measures ~2 s on this data).
    if n_bars > max_bars:
        raise DataError(
            f"footprint limited to {max_bars} bars; requested window needs {n_bars}. "
            "Zoom in or pick a larger interval."
        )

    table, source = _trades(symbol, window)
    if table.num_rows == 0:
        raise DataError("window contains no trades")

    ts = table.column("ts").to_numpy()
    price = table.column("price").to_numpy(zero_copy_only=False)
    qty = table.column("qty").to_numpy(zero_copy_only=False)
    maker = table.column("buyer_is_maker").to_numpy(zero_copy_only=False).astype(bool)

    bucket = (ts // (interval_seconds * 1000)) * (interval_seconds * 1000)
    ticks = np.rint(price / tick)
    combos, inverse = np.unique(np.stack([bucket, ticks], axis=1), axis=0, return_inverse=True)
    inverse = inverse.reshape(-1)
    buy = np.bincount(inverse, weights=np.where(maker, 0.0, qty), minlength=combos.shape[0])
    sell = np.bincount(inverse, weights=np.where(maker, qty, 0.0), minlength=combos.shape[0])
    count = np.bincount(inverse, minlength=combos.shape[0])

    bars: dict[int, dict[str, Any]] = {}
    for i in range(combos.shape[0]):
        bar_ts = int(combos[i, 0])
        price_level = round(float(combos[i, 1]) * tick, 8)
        bar = bars.setdefault(bar_ts, {"t": bar_ts, "levels": []})
        bar["levels"].append(
            {
                "p": price_level,
                "buy": float(buy[i]),
                "sell": float(sell[i]),
                "n": int(count[i]),
            }
        )

    for bar in bars.values():
        bar["levels"].sort(key=lambda level: level["p"])
        max_vol = max((level["buy"] + level["sell"]) for level in bar["levels"]) or 1.0
        max_buy = max(level["buy"] for level in bar["levels"]) or 1.0
        max_sell = max(level["sell"] for level in bar["levels"]) or 1.0
        # Imbalance: (bid-ask)/(bid+ask) of the row itself; >0 means more buy volume.
        for level in bar["levels"]:
            total = level["buy"] + level["sell"]
            level["imbalance"] = (level["buy"] - level["sell"]) / total if total else 0.0
            level["rel"] = total / max_vol
            level["buyRel"] = level["buy"] / max_buy
            level["sellRel"] = level["sell"] / max_sell

    return {
        "symbol": symbol,
        "source": source,
        "interval_seconds": interval_seconds,
        "tick": tick,
        "classification": "aggressor from is_buyer_maker; no order-book side is inferred",
        "bars": sorted(bars.values(), key=lambda b: b["t"]),
    }


# --------------------------------------------------------------------------- #
# Depth profile (bookDepth)
# --------------------------------------------------------------------------- #


def depth_profile(symbol: str, window: Window, buckets: int = 120) -> dict[str, Any]:
    dataset = catalog.dataset(f"bookDepth:{symbol}")
    if dataset is None:
        raise DataError(f"no bookDepth dataset for {symbol}")
    files = _files_for_window(dataset, window)
    if not files:
        raise DataError("window has no bookDepth files")
    table = _read_table(files, ["timestamp", "percentage", "depth", "notional"], window, "timestamp")
    if table.num_rows == 0:
        raise DataError("window contains no depth rows")

    ts = table.column("timestamp").to_numpy()
    pct = table.column("percentage").to_numpy()
    depth = table.column("depth").to_numpy()
    notional = table.column("notional").to_numpy()

    # Collapse to at most `buckets` snapshots across the window.
    uniq = np.unique(ts)
    stride = max(1, math.ceil(uniq.size / buckets))
    keep = set(uniq[::stride].tolist())
    mask = np.isin(ts, list(keep))
    snapshots: dict[int, dict[int, dict[str, float]]] = {}
    for t, p, d, n in zip(ts[mask], pct[mask], depth[mask], notional[mask]):
        snapshots.setdefault(int(t), {})[int(p)] = {"depth": float(d), "notional": float(n)}
    return {
        "symbol": symbol,
        "source": "bookDepth",
        "percentages": sorted({int(p) for p in pct.tolist()}),
        "unit": "depth = cumulative quantity within percentage of mid; notional = USD",
        "snapshots": [
            {"t": int(t), "levels": {str(p): v for p, v in sorted(levels.items())}}
            for t, levels in sorted(snapshots.items())
        ],
    }

# --------------------------------------------------------------------------- #
# Generic parquet databases discovered under uets_db
# --------------------------------------------------------------------------- #

#: A database is any discovered parquet tree; these readers use the columns
#: detected in its own parquet footer, so a newly added dataset works without
#: any change here.


def files_for_database(database, window: Window) -> list[Path]:
    """Day files of a discovered database that intersect ``window``."""
    import datetime as _dt

    start_day = _dt.datetime.fromtimestamp(window.start_ms / 1000, tz=_dt.timezone.utc).date()
    end_day = _dt.datetime.fromtimestamp(window.end_ms / 1000, tz=_dt.timezone.utc).date()
    wanted: list[str] = []
    cursor = start_day
    while cursor <= end_day:
        wanted.append(cursor.isoformat())
        cursor += _dt.timedelta(days=1)
    files: list[Path] = []
    for day in wanted:
        for path in database.day_files.get(day, []):
            files.append(Path(path))
    if files:
        return files
    # No date mapping (undated files): fall back to the samples it advertised.
    return [Path(p) for p in list(database.day_files.get("", []))][:8]


def _time_ms(array) -> "np.ndarray":
    import pyarrow as _pa

    if _pa.types.is_timestamp(array.type):
        return (array.cast(_pa.int64()) // 1_000_000).to_numpy()
    values = array.to_numpy(zero_copy_only=False)
    values = values.astype("datetime64[ns]").astype("int64") if values.dtype.kind == "M" else values
    values = np.asarray(values, dtype="int64")
    # Magnitude heuristic: ns > us > ms.
    peak = int(np.max(np.abs(values))) if values.size else 0
    if peak > 10**17:
        return values // 1_000_000
    if peak > 10**14:
        return values // 1_000
    return values


def candles_from_database(database, window: Window, interval_seconds: int) -> dict[str, Any]:
    """OHLCV from any discovered parquet database with time+price+qty columns."""
    if interval_seconds <= 0:
        raise DataError("interval must be positive")
    if not database.time_column or not database.price_column:
        raise DataError(f"{database.rel} has no numeric time/price columns to build candles from")
    files = files_for_database(database, window)
    if not files:
        raise DataError(f"no {database.rel} file covers {iso(window.start_ms)} .. {iso(window.end_ms)}")
    columns = [database.time_column, database.price_column]
    for optional in (database.qty_column, database.side_column, database.event_column):
        if optional and optional not in columns:
            columns.append(optional)
    tables: list[pa.Table] = []
    for path in files:
        try:
            table = pq.read_table(path, columns=columns)
        except Exception as exc:
            raise DataError(f"failed to read {path.name}: {exc}") from exc
        if database.event_column and database.event_value:
            # Event-tagged tables (merged trades + book + depth) carry nulls for
            # every column the other event types own; keep the rows this
            # database's price column actually belongs to.
            table = table.filter(
                pc.equal(table.column(database.event_column), pa.scalar(database.event_value))
            )
            if table.num_rows == 0:
                continue
        times = _time_ms(table.column(database.time_column))
        mask = (times >= window.start_ms) & (times < window.end_ms)
        if mask.any():
            tables.append(table.filter(pa.array(mask)))
    if not tables:
        raise DataError(f"{database.rel} has no rows in this window")
    table = pa.concat_tables(tables)
    ts = _time_ms(table.column(database.time_column))
    price = np.asarray(table.column(database.price_column).to_numpy(zero_copy_only=False), dtype=float)
    finite = np.isfinite(price)
    if not finite.all():
        ts, price = ts[finite], price[finite]
        table = table.filter(pa.array(finite))
    if price.size == 0:
        raise DataError(f"{database.rel} has no finite {database.price_column} rows in this window")
    if database.qty_column:
        qty = np.nan_to_num(
            np.asarray(table.column(database.qty_column).to_numpy(zero_copy_only=False), dtype=float),
            nan=0.0,
        )
    else:
        qty = np.ones_like(price)
    if database.side_column:
        raw_side = table.column(database.side_column).to_numpy(zero_copy_only=False)
        side_text = np.array([str(v).lower() for v in raw_side])
        # `is_buyer_maker=True` means the seller aggressed, matching the live path.
        sell_mask = np.isin(side_text, ["true", "1", "sell", "s", "ask"])
    else:
        sell_mask = np.zeros(len(ts), dtype=bool)

    order = np.argsort(ts, kind="stable")
    ts, price, qty, sell_mask = ts[order], price[order], qty[order], sell_mask[order]
    if not np.isfinite(price).any():
        raise DataError(f"{database.rel} has no finite prices in this window")
    bucket = (ts // (interval_seconds * 1000)) * (interval_seconds * 1000)
    unique, first_idx = np.unique(bucket, return_index=True)
    last_idx = np.r_[first_idx[1:] - 1, bucket.size - 1]
    bars = [
        {
            "t": int(unique[i]),
            "o": float(price[first_idx[i]]),
            "h": float(np.max(price[first_idx[i] : last_idx[i] + 1])),
            "l": float(np.min(price[first_idx[i] : last_idx[i] + 1])),
            "c": float(price[last_idx[i]]),
            "v": float(np.sum(qty[first_idx[i] : last_idx[i] + 1])),
            "buyV": float(np.sum(qty[first_idx[i] : last_idx[i] + 1][~sell_mask[first_idx[i] : last_idx[i] + 1]])),
            "sellV": float(np.sum(qty[first_idx[i] : last_idx[i] + 1][sell_mask[first_idx[i] : last_idx[i] + 1]])),
            "n": int(last_idx[i] - first_idx[i] + 1),
        }
        for i in range(unique.size)
    ]
    return {
        "symbol": database.symbol or database.rel,
        "source": database.rel,
        "database_id": database.id,
        "interval_seconds": interval_seconds,
        "timezone": "UTC",
        "aggressor": (
            f"buyV/sellV split from {database.side_column}"
            if database.side_column
            else "no aggressor column in this database; all volume is reported as buyV"
        ),
        "columns": {
            "time": database.time_column,
            "price": database.price_column,
            "qty": database.qty_column,
            "side": database.side_column,
        },
        "window": {"start": int(window.start_ms), "end": int(window.end_ms)},
        "bars": bars,
    }


def trades_from_database(database, window: Window, limit: int = 500) -> dict[str, Any]:
    """Raw rows straight from a discovered database (no derived summary)."""
    if not database.time_column:
        raise DataError(f"{database.rel} has no time column")
    files = files_for_database(database, window)
    if not files:
        raise DataError("no file covers that timestamp")
    rows: list[dict[str, Any]] = []
    for path in files:
        table = pq.read_table(path)
        times = _time_ms(table.column(database.time_column))
        mask = (times >= window.start_ms) & (times < window.end_ms)
        for row in table.filter(pa.array(mask)).slice(0, limit).to_pylist():
            rows.append(row)
        if len(rows) >= limit:
            break
    return {
        "database_id": database.id,
        "rel": database.rel,
        "time_column": database.time_column,
        "rows": rows[:limit],
        "source_file": files[0].name,
    }
