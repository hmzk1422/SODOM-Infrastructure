"""Read UETS daily live_db RocksDB stores into pandas DataFrames.

Layout read (same as uets_tools/pipelines/uets_db/src/partition.rs):
  live_db/<YYYY-MM-DD>/trades/<strategy@asset>/
  live_db/<YYYY-MM-DD>/portfolio/<strategy@asset>/
  live_db/<YYYY-MM-DD>/telemetry/

Stores are opened read-only, so a live session can be inspected while it is
being written. Values are bincode 1.3 (fixed-int) encodings of the schema in
uets_tools/pipelines/uets_db/src/schema.rs.

Example:
  python uets_tools/pipelines/db_reader/live_db_reader.py --day 2026-12-21 --instance ofmr@btcusdt --out out/live_db
"""

from __future__ import annotations

import argparse
import json
import struct
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

import pandas as pd
from rocksdict import AccessType, Rdict

DECISIONS = ("Long", "Short", "Exit", "Hold")
ORDER_STATUSES = (
    "Submitted",
    "Accepted",
    "PartiallyFilled",
    "Filled",
    "Rejected",
    "Cancelled",
    "Uncertain",
)

DEFAULT_ROOT = Path(__file__).resolve().parents[3] / "uets_db" / "live_db"

TRADE_COLUMNS = [
    "session_id", "instance", "strategy_id", "asset_id", "symbol",
    "event_time", "feature_inputs", "decision", "decision_metadata", "intent",
    "order_events", "entry_price", "exit_price", "tp_price", "sl_price",
    "vertical_time", "fill_qty", "fees", "realized_pnl", "model_version",
    "config_id", "day",
]
PORTFOLIO_COLUMNS = [
    "session_id", "instance", "strategy_id", "asset_id", "timestamp",
    "allocated_capital", "cash", "equity", "realized_pnl", "unrealized_pnl",
    "cumulative_return", "sortino", "drawdown", "max_drawdown",
    "gross_exposure", "net_exposure", "margin_used", "available_margin",
    "effective_leverage", "fees_paid", "trade_count", "win_count",
    "loss_count", "win_rate", "day",
]
TELEMETRY_COLUMNS = [
    "session_id", "timestamp_ms", "timestamp", "connection_count",
    "total_ram_mb", "total_cpu_percent", "latency_mean_ms", "latency_sum_ms",
    "latency_observations", "connections", "day",
]


class DecodeError(ValueError):
    """Raised when a bincode value does not match the expected schema."""


class _Bincode:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.pos = 0

    def _read(self, size: int) -> bytes:
        end = self.pos + size
        if end > len(self.data):
            raise DecodeError(f"unexpected end of record at byte {self.pos}")
        chunk = self.data[self.pos:end]
        self.pos = end
        return chunk

    def u8(self) -> int:
        return self._read(1)[0]

    def u16(self) -> int:
        return struct.unpack("<H", self._read(2))[0]

    def u32(self) -> int:
        return struct.unpack("<I", self._read(4))[0]

    def u64(self) -> int:
        return struct.unpack("<Q", self._read(8))[0]

    def f64(self) -> float:
        return struct.unpack("<d", self._read(8))[0]

    def string(self) -> str:
        length = self.u64()
        try:
            return self._read(length).decode("utf-8")
        except UnicodeDecodeError as error:
            raise DecodeError(f"invalid UTF-8 string: {error}") from error

    def schema(self) -> None:
        self.u16()  # major
        self.u16()  # minor

    def timestamp(self) -> datetime:
        return datetime.fromisoformat(self.string().replace("Z", "+00:00"))

    def optional(self, read: Callable[[], Any]) -> Any:
        tag = self.u8()
        if tag == 0:
            return None
        if tag == 1:
            return read()
        raise DecodeError(f"invalid Option tag {tag} at byte {self.pos - 1}")

    def finish(self) -> None:
        if self.pos != len(self.data):
            raise DecodeError(f"{len(self.data) - self.pos} trailing bytes in record")


def _json_value(text: str) -> Any:
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return text


def _enum(index: int, names: tuple[str, ...]) -> str:
    try:
        return names[index]
    except IndexError as error:
        raise DecodeError(f"invalid enum value {index}") from error


def _decode_trade(raw: bytes, day: str) -> dict[str, Any]:
    reader = _Bincode(raw)
    reader.schema()
    session_id = reader.string()
    strategy_id = reader.string()
    asset_id = reader.string()
    symbol = reader.string()
    event_time = reader.timestamp()
    feature_inputs = reader.string()
    decision = _enum(reader.u32(), DECISIONS)
    decision_metadata = reader.string()
    intent = _enum(reader.u32(), DECISIONS)
    events = []
    for _ in range(reader.u64()):
        events.append({
            "order_id": reader.string(),
            "status": _enum(reader.u32(), ORDER_STATUSES),
            "filled_qty": reader.f64(),
            "fill_price": reader.optional(reader.f64),
            "fee": reader.f64(),
            "timestamp": reader.timestamp(),
        })
    record = {
        "session_id": session_id,
        "instance": f"{strategy_id}@{asset_id}",
        "strategy_id": strategy_id,
        "asset_id": asset_id,
        "symbol": symbol,
        "event_time": event_time,
        "feature_inputs": _json_value(feature_inputs),
        "decision": decision,
        "decision_metadata": _json_value(decision_metadata),
        "intent": intent,
        "order_events": events,
        "entry_price": reader.optional(reader.f64),
        "exit_price": reader.optional(reader.f64),
        "tp_price": reader.optional(reader.f64),
        "sl_price": reader.optional(reader.f64),
        "vertical_time": reader.optional(reader.timestamp),
        "fill_qty": reader.f64(),
        "fees": reader.f64(),
        "realized_pnl": reader.f64(),
        "model_version": reader.string(),
        "config_id": reader.string(),
        "day": day,
    }
    reader.finish()
    return record


def _decode_portfolio(raw: bytes, day: str) -> dict[str, Any]:
    reader = _Bincode(raw)
    reader.schema()
    session_id = reader.string()
    strategy_id = reader.string()
    asset_id = reader.string()
    portfolio_asset_id = reader.string()
    timestamp = reader.timestamp()
    values = [reader.f64() for _ in range(15)]
    trade_count = reader.u64()
    win_count = reader.u64()
    loss_count = reader.u64()
    win_rate = reader.f64()
    record = {
        "session_id": session_id,
        "instance": f"{strategy_id}@{asset_id}",
        "strategy_id": strategy_id,
        "asset_id": portfolio_asset_id,
        "timestamp": timestamp,
        "allocated_capital": values[0],
        "cash": values[1],
        "equity": values[2],
        "realized_pnl": values[3],
        "unrealized_pnl": values[4],
        "cumulative_return": values[5],
        "sortino": values[6],
        "drawdown": values[7],
        "max_drawdown": values[8],
        "gross_exposure": values[9],
        "net_exposure": values[10],
        "margin_used": values[11],
        "available_margin": values[12],
        "effective_leverage": values[13],
        "fees_paid": values[14],
        "trade_count": trade_count,
        "win_count": win_count,
        "loss_count": loss_count,
        "win_rate": win_rate,
        "day": day,
    }
    reader.finish()
    return record


def _decode_telemetry(raw: bytes, day: str) -> dict[str, Any]:
    reader = _Bincode(raw)
    reader.schema()
    session_id = reader.string()
    timestamp_ms = reader.u64()
    connection_count = reader.u64()
    total_ram_mb = reader.f64()
    total_cpu_percent = reader.f64()
    latency_mean_ms = reader.optional(reader.f64)
    latency_sum_ms = reader.f64()
    latency_observations = reader.u64()
    connections = []
    for _ in range(reader.u64()):
        connections.append({
            "strategy_id": reader.string(),
            "asset_id": reader.string(),
            "ram_mb": reader.optional(reader.f64),
            "cpu_percent": reader.optional(reader.f64),
            "latency_mean_ms": reader.optional(reader.f64),
            "latency_sum_ms": reader.f64(),
            "latency_observations": reader.u64(),
            "latency_p95_ms": reader.optional(reader.f64),
            "latency_p99_ms": reader.optional(reader.f64),
            "public_ping_rtt_ms": reader.optional(reader.f64),
            "public_ping_rtt_mean_ms": reader.optional(reader.f64),
            "public_ping_rtt_p95_ms": reader.optional(reader.f64),
            "public_ping_rtt_samples": reader.u64(),
            "order_ack_rtt_ms": reader.optional(reader.f64),
            "order_ack_rtt_mean_ms": reader.optional(reader.f64),
            "order_ack_rtt_p95_ms": reader.optional(reader.f64),
            "order_ack_rtt_samples": reader.u64(),
        })
    record = {
        "session_id": session_id,
        "timestamp_ms": timestamp_ms,
        "timestamp": pd.to_datetime(timestamp_ms, unit="ms", utc=True),
        "connection_count": connection_count,
        "total_ram_mb": total_ram_mb,
        "total_cpu_percent": total_cpu_percent,
        "latency_mean_ms": latency_mean_ms,
        "latency_sum_ms": latency_sum_ms,
        "latency_observations": latency_observations,
        "connections": connections,
        "day": day,
    }
    reader.finish()
    return record


def _list_days(root: Path, day: str | None) -> list[str]:
    if day is not None:
        if not (root / day).is_dir():
            raise FileNotFoundError(f"no live_db day {day} under {root}")
        return [day]
    if not root.is_dir():
        raise FileNotFoundError(f"live_db root not found: {root}")
    return sorted(
        path.name for path in root.iterdir()
        if path.is_dir() and len(path.name) == 10 and path.name[4] == "-" and path.name[7] == "-"
        and ((path / "trades").is_dir() or (path / "portfolio").is_dir() or (path / "telemetry").is_dir())
    )


def _store_dirs(parent: Path, instance: str | None) -> list[Path]:
    if not parent.is_dir():
        return []
    stores = sorted(
        path for path in parent.iterdir()
        if path.is_dir() and (path / "CURRENT").is_file()
        and (instance is None or path.name == instance)
    )
    return stores


def _read_store(path: Path, namespace: bytes, decode: Callable[[bytes], dict[str, Any]], rows: list[dict[str, Any]]) -> None:
    db = Rdict(str(path), access_type=AccessType.read_only())
    try:
        for key, value in db.items():
            if not isinstance(key, bytes) or not key.startswith(namespace):
                continue
            rows.append(decode(value))
    finally:
        db.close()


def read_live_db(
    root: str | Path | None = None,
    day: str | None = None,
    instance: str | None = None,
) -> dict[str, pd.DataFrame]:
    """Decode live_db trades, portfolio, and telemetry into pandas DataFrames."""
    root_path = Path(root) if root is not None else DEFAULT_ROOT
    days = _list_days(root_path, day)
    trades: list[dict[str, Any]] = []
    portfolios: list[dict[str, Any]] = []
    telemetry: list[dict[str, Any]] = []
    for current_day in days:
        day_root = root_path / current_day
        for path in _store_dirs(day_root / "trades", instance):
            _read_store(
                path, b"trades/trades|",
                lambda raw, d=current_day: _decode_trade(raw, d), trades,
            )
        for path in _store_dirs(day_root / "portfolio", instance):
            _read_store(
                path, b"portfolio/portfolio|",
                lambda raw, d=current_day: _decode_portfolio(raw, d), portfolios,
            )
        telemetry_path = day_root / "telemetry"
        if (telemetry_path / "CURRENT").is_file():
            _read_store(
                telemetry_path, b"telemetry/",
                lambda raw, d=current_day: _decode_telemetry(raw, d), telemetry,
            )

    trades_df = pd.DataFrame(trades, columns=TRADE_COLUMNS)
    portfolio_df = pd.DataFrame(portfolios, columns=PORTFOLIO_COLUMNS)
    telemetry_df = pd.DataFrame(telemetry, columns=TELEMETRY_COLUMNS)
    for frame, column in ((trades_df, "event_time"), (portfolio_df, "timestamp"), (telemetry_df, "timestamp")):
        if not frame.empty:
            frame[column] = pd.to_datetime(frame[column], utc=True)
    if not trades_df.empty:
        trades_df = trades_df.sort_values(["event_time", "instance"], kind="stable").reset_index(drop=True)
    if not portfolio_df.empty:
        portfolio_df = portfolio_df.sort_values(["timestamp", "instance"], kind="stable").reset_index(drop=True)
    if not telemetry_df.empty:
        telemetry_df = telemetry_df.sort_values(["timestamp", "session_id"], kind="stable").reset_index(drop=True)
    return {"trades": trades_df, "portfolio": portfolio_df, "telemetry": telemetry_df}


def save_live_db(
    frames: dict[str, pd.DataFrame],
    out_dir: str | Path,
    fmt: str = "parquet",
) -> list[Path]:
    """Write decoded frames to files under out_dir."""
    target = Path(out_dir)
    target.mkdir(parents=True, exist_ok=True)
    written = []
    suffix = {"parquet": ".parquet", "csv": ".csv", "jsonl": ".jsonl"}[fmt]
    for name, frame in frames.items():
        path = target / f"{name}{suffix}"
        if fmt == "parquet":
            frame.to_parquet(path, index=False)
        elif fmt == "csv":
            frame.to_csv(path, index=False)
        else:
            frame.to_json(path, orient="records", lines=True, date_format="iso")
        written.append(path)
    return written


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=str(DEFAULT_ROOT), help="live_db root (default: repo/uets_db/live_db)")
    parser.add_argument("--day", default=None, help="single UTC day, YYYY-MM-DD")
    parser.add_argument("--instance", default=None, help="strategy@asset filter, e.g. ofmr@btcusdt")
    parser.add_argument("--out", default=None, help="output directory; writes trades/portfolio/telemetry files")
    parser.add_argument("--format", choices=("parquet", "csv", "jsonl"), default="parquet")
    args = parser.parse_args()

    frames = read_live_db(args.root, args.day, args.instance)
    for name, frame in frames.items():
        print(f"{name}: {len(frame)} rows")
    if args.out:
        for path in save_live_db(frames, args.out, args.format):
            print(f"wrote {path}")
    else:
        for name, frame in frames.items():
            if not frame.empty:
                print(f"\n{name} columns: {', '.join(frame.columns)}")
                print(frame.head(3).to_string(index=False))


if __name__ == "__main__":
    main()
