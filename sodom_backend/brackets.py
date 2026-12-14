"""Trade brackets (entry / stop / target / RR) for session-store trades.

UETS persists `entry_price`, `exit_price`, `tp_price` and `sl_price` in every
`TradeRecord`. When a session recorded real barrier levels they are returned
untouched (`source: "recorded"`). Older sessions wrote `tp_price: None`
`sl_price: None` (the live executor does this today), so the bracket is
reconstructed from the strategy's *own* declared barrier model and the market
tape, and is labelled `source: "derived"` with the parameters used.

The derivation is the one in `uets_hot/strategy/ofmr/strategy.rs`:

    volatility  = population std of the last `barrier_vol_bar_window`
                  high-timeframe close returns, floored at 0.001
    stop_frac   = volatility * trade.barrier_multiplier
    target_frac = stop_frac * trade.rr_ratio

Nothing is invented silently: the response carries the parameters, the observed
volatility and which source the bracket came from.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import numpy as np
import yaml

from . import databases, series
from .config import settings

DEFAULT_PARAMS = {
    "barrier_multiplier": 0.3,
    "rr_ratio": 10.0,
    "barrier_vol_bar_window": 20,
    "htf_timeframe_secs": 300,
    "max_hold_seconds": 3000,
    "min_barrier_pct": 0.00015,
    "max_barrier_pct": 0.05,
}
VOL_FLOOR = 0.001


def params_for(strategy: str) -> dict[str, Any]:
    directory = settings.root / "uets_hot" / "strategy"
    candidates = [directory / strategy / "trade.yaml", directory / strategy / "settings.yaml"]
    document: dict[str, Any] = {}
    for path in candidates:
        if not path.is_file():
            continue
        try:
            loaded = yaml.safe_load(path.read_text(encoding="utf-8-sig", errors="replace"))
        except Exception:
            continue
        if isinstance(loaded, dict):
            document = loaded
            break
    trade = document.get("trade") if isinstance(document.get("trade"), dict) else {}
    feature = document.get("feature") if isinstance(document.get("feature"), dict) else {}
    params = dict(DEFAULT_PARAMS)
    for key in ("barrier_multiplier", "rr_ratio", "min_barrier_pct", "max_barrier_pct", "max_hold_seconds"):
        if key in trade:
            params[key] = trade[key]
    for key in ("barrier_vol_bar_window", "htf_timeframe_secs"):
        if key in feature:
            params[key] = feature[key]
    params["source_file"] = str(
        next((p for p in candidates if p.is_file()), "")
    ).replace(str(settings.root), "").lstrip("\\/")
    return params


def _day_of(ms: int) -> str:
    from datetime import datetime, timezone

    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")


def _market_database(symbol: str, day: str | None = None) -> databases.Database | None:
    candidates = [
        d
        for d in databases.parquet_databases()
        if "candles" in d.capabilities and (d.symbol or "").upper() == symbol.upper()
    ]
    if day:
        # Coverage first: a table that does not contain this day cannot price it.
        covered = [d for d in candidates if day in d.day_files]
        candidates = covered or []
    if not candidates:
        return None
    # Prefer the richest table (has a side column) and the most days.
    candidates.sort(key=lambda d: (d.side_column is not None, len(d.days)), reverse=True)
    return candidates[0]


def _volatility(bars: list[dict[str, float]], window: int, at_ms: int) -> float | None:
    closes = np.array(
        [float(bar["c"]) for bar in bars if int(bar["t"]) <= at_ms and float(bar["c"]) > 0],
        dtype=float,
    )
    if closes.size < 3:
        return None
    returns = np.diff(closes) / closes[:-1]
    tail = returns[-window:] if returns.size > window else returns
    if tail.size < 2:
        return None
    return float(np.std(tail, ddof=0))


def attach(
    trades: list[dict[str, Any]],
    symbol: str,
    *,
    start_ms: int | None = None,
    end_ms: int | None = None,
) -> dict[str, Any]:
    """Add a `bracket` to each trade and return the derivation context."""
    entries = [t for t in trades if t.get("entry_price")]
    if not entries:
        return {"attached": 0, "reason": "no trade has an entry price"}
    strategy = str(entries[0].get("strategy_id") or "unknown")
    params = params_for(strategy)
    htf = int(params.get("htf_timeframe_secs") or 300)
    window_bars = int(params.get("barrier_vol_bar_window") or 20)
    first = int(start_ms or min(t["event_time"]["ms"] for t in entries))
    last = int(end_ms or max(t["event_time"]["ms"] for t in entries))
    database = _market_database(symbol, _day_of(first))
    bars: list[dict[str, float]] = []
    if database is not None:
        span = (last - first) + htf * 1000 * (window_bars + 2)
        window = series.Window(first - htf * 1000 * (window_bars + 2), last + span)
        try:
            bars = series.candles_from_database(database, window, htf)["bars"]
        except series.DataError:
            bars = []

    recorded = 0
    derived = 0
    for trade in trades:
        entry = trade.get("entry_price")
        decision = str(trade.get("decision") or "").lower()
        if not entry or decision not in {"long", "short"}:
            # Exit rows describe a close, not an entry; they carry no bracket.
            continue
        rr_recorded = None
        if trade.get("tp_price") is not None and trade.get("sl_price") is not None:
            risk = abs(float(entry) - float(trade["sl_price"]))
            reward = abs(float(trade["tp_price"]) - float(entry))
            rr_recorded = round(reward / risk, 4) if risk > 0 else None
        if rr_recorded is not None:
            trade["bracket"] = {
                "source": "recorded",
                "entry": entry,
                "stop": trade.get("sl_price"),
                "target": trade.get("tp_price"),
                "rr": rr_recorded,
                "strategy": strategy,
            }
            recorded += 1
            continue

        vol = _volatility(bars, window_bars, int(trade["event_time"]["ms"])) if bars else None
        if vol is None:
            trade["bracket"] = {
                "source": "unavailable",
                "reason": "no recorded barriers and no market bars to derive volatility",
                "entry": entry,
                "strategy": strategy,
            }
            continue
        volatility = max(vol, VOL_FLOOR)
        stop_fraction = volatility * float(params["barrier_multiplier"])
        target_fraction = stop_fraction * float(params["rr_ratio"])
        is_long = str(trade.get("decision")).lower() == "long"
        stop = float(entry) * (1 - stop_fraction) if is_long else float(entry) * (1 + stop_fraction)
        target = float(entry) * (1 + target_fraction) if is_long else float(entry) * (1 - target_fraction)
        qty = abs(float(trade.get("fill_qty") or 0.0))
        risk_amount = stop_fraction * float(entry) * qty if qty else None
        realized = trade.get("realized_pnl")
        trade["bracket"] = {
            "source": "derived",
            "entry": float(entry),
            "stop": round(stop, 4),
            "target": round(target, 4),
            "rr": round(float(params["rr_ratio"]), 4),
            "stop_fraction": round(stop_fraction, 8),
            "target_fraction": round(target_fraction, 8),
            "volatility": round(volatility, 8),
            "r_multiple": round(float(realized) / risk_amount, 4)
            if risk_amount and realized is not None
            else None,
            "strategy": strategy,
            "parameters": params,
        }
        derived += 1
    return {
        "attached": recorded + derived,
        "recorded": recorded,
        "derived": derived,
        "strategy": strategy,
        "parameters": params,
        "market_database": database.id if database else None,
        "market_bars": len(bars),
        "method": (
            "recorded tp_price/sl_price where present; otherwise the strategy's declared barrier "
            "model applied to high-timeframe close-return volatility at each entry"
        ),
    }
