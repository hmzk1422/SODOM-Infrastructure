# System Architecture 2: Strategies, Execution Modes, and Playback

## Table of Contents

- [1. Execution modes](#1-execution-modes)
- [2. Playback is two different code paths](#2-playback-is-two-different-code-paths)
- [3. Runtime playback replay: capture to worker](#3-runtime-playback-replay-capture-to-worker)
  - [3.1. Process lifecycle and feed dispatch](#31-process-lifecycle-and-feed-dispatch)
  - [3.2. Parsing, warmup, framing, and pacing](#32-parsing-warmup-framing-and-pacing)
  - [3.3. Worker processing and simulated execution](#33-worker-processing-and-simulated-execution)
- [4. Research playback and its data movement](#4-research-playback-and-its-data-movement)
  - [4.1. Configured Python evaluator](#41-configured-python-evaluator)
  - [4.2. Rust OFMR folds over merged Parquet](#42-rust-ofmr-folds-over-merged-parquet)
  - [4.3. What is chunked and what is written to disk](#43-what-is-chunked-and-what-is-written-to-disk)
- [5. Cold-hot path parity](#5-cold-hot-path-parity)
  - [5.1. Harness and data contract](#51-harness-and-data-contract)
  - [5.2. Comparison metrics](#52-comparison-metrics)
  - [5.3. Diagnose the first divergence](#53-diagnose-the-first-divergence)
- [6. Engineering choices and trade-offs](#6-engineering-choices-and-trade-offs)
- [7. Limits and failure modes](#7-limits-and-failure-modes)
- [8. Source map](#8-source-map)

## 1. Execution modes
> As an example, we will use OFMR to simplify the explanation.

| Mode | Data stream | Order routing | Telemetry / output |
|---|---|---|---|
| `live-test` | Live WebSocket | In-house SODOM paper trade | In-house SODOM runtime telemetry |
| `testnet` | Live WebSocket | Exchange test network | Runtime and testnet outcomes |
| `live-trade` | Live WebSocket | Broker / exchange | Broker execution and runtime records |
| Playback execution replay | Recorded canonical capture | In-house simulated execution | Runtime-style playback records |
| Playback research evaluation | Historical bars, Parquet, matched data, or configured source | Offline simulation | Fold, path, trade, and playback metrics |

The first three modes use the hot runtime and differ mainly in the order
connector chosen by execution configuration. Runtime playback keeps the worker,
feature and decision path, but replaces the live feed with a recorded canonical
capture. Research evaluation is a separate family: a dispatcher selects an
evaluator and its fold/path loop. A strategy name or the word “playback” does
not by itself identify which data contract or loop is active.

`uets_hot/worker/executor.rs::OrderExecutor::from_env()` shows the mode-to-connector split literally:

```rust
match config.mode {
    // Playback and live-test both simulate locally: no venue
    // connector, so no order can leave the process.
    ExecutionMode::Playback | ExecutionMode::LiveTest => None,
    ExecutionMode::Testnet => {
        // ...
        Some(BinanceFuturesTrade::new(Some(api_key), Some(secret_key)))
    }
    ExecutionMode::LiveTrade => {
        if !config.allow_live_trading { /* return Err(...) */ }
        Some(BinanceFuturesTrade::production(Some(api_key), Some(secret_key)))
    }
}
```

## 2. Playback is two different code paths

```text
Execution replay:
  capture JSONL -> replay feed -> UDS strategy worker -> policy -> simulated fill

Research evaluation:
  configured source / merged Parquet / matched data
    -> research loader and preprocessing -> fold/path evaluator -> reports
```

The canonical capture is produced upstream by the live market-data path, where
`event_merger` maintains/merges events and emits canonical rows. Runtime replay
reads those already-canonical rows; it does not feed raw historical packets
back through `event_merger`. The Rust OFMR fold runner reads merged Parquet
directly, but does not use the runtime worker socket loop. The configured
`run strategy@pwf`-style research path launches Python `uets_hot.playback`.
These distinctions matter when discussing state, ordering, chunking, and parity.

Concrete entry-point trace:

```text
1. Execution replay (mode: playback)
   executor.rs::LiveDashboard::enable()
     -> spawns worker: <bin> strategy <strategy@asset>
     -> spawns feed:   <bin> replay <asset> <strategy@asset>
     -> replay.rs::run() -> UDS frame -> worker/socket.rs::serve()
     -> worker/executor.rs::OrderExecutor::act_quantity() [connector: None]

2. Configured research path (strategy@pwf | rpwf | mc | cpcv)
   executor.rs::run_research_batch()
     -> executor.rs::execute_playback()
     -> spawns: python -m uets_hot.playback --config ... --method ... --strategy ...
     -> playback_online/lazy_loader.py + purged_walk_forward.py

3. Rust OFMR fold path (dev_test playback --folds)
   uets::playback::ofmr::run()
     -> load_research_fold_rows() -> crypto_l2.rs::load_merged_parquet()
     -> prepare_playback() -> collect_research_bars() -> research_fold_metrics()
```

## 3. Runtime playback replay: capture to worker

### 3.1. Process lifecycle and feed dispatch

In `uets_hot/executor/executor.rs`, `LiveDashboard::enable()` starts the
strategy process, waits for its enabled status, resolves the capture when
playback is configured, then starts a feed child using the `replay` command
instead of `feed`. The replay settings are loaded from
`playback.replay` in the active execution YAML. The configured explicit path
wins; otherwise the resolver picks the newest `<SYMBOL>_*.jsonl` under the
capture directory. Defaults include `uets_db/live_capture` and speed zero.

The strategy worker binds the per-strategy Unix socket. The replay feed calls
the same strategy fanout setup used by the live feed and sends rows to those
worker sockets. When the feed exits successfully at EOF, the dashboard stops
the worker and records “playback complete”; it does not restart a completed
finite replay as if it had crashed.

`uets_hot/executor/executor.rs::LiveDashboard::enable()`:

```rust
if self.playback {
    let settings = uets::replay::PlaybackReplaySettings::load()?;
    settings.resolve(&instance.asset, None)?;
}
let mut command = std::process::Command::new(&self.executable);
command
    .current_dir(&self.root)
    .env("UETS_GUI_SOCKET", &self.gui_socket);
if self.playback {
    command.arg("replay");
} else {
    command.arg("feed");
}
command.arg(&instance.asset).arg(identity);
```

### 3.2. Parsing, warmup, framing, and pacing

`uets_hot/executor/replay.rs::RecordedRow::parse()` parses each JSONL line. It
converts `timestamp` from nanoseconds to milliseconds, requires valid best bid
and ask prices and rejects crossed/invalid books. Trade rows additionally
carry aggregate price, quantity, and buyer-maker information when those values
are valid. Invalid lines are skipped and counted. The replay loop preserves
recording line order; unlike merged-Parquet research loading, it does not sort
or deduplicate the JSONL stream.

The feed buffers warmup rows first. A positive `warmup_rows` uses a fixed row
count; zero uses elapsed event time sufficient for the strategy lookback. The
worker’s history seed gate consumes these frames to initialize rolling feature
state without trading. The feed then sends normal frames. `speed: 0` is
unpaced; positive speed paces to event timestamps divided by the multiplier.

Each frame contains the live feed field names (`event_time_ms`, bid/ask and
quantities, and optional trade fields). The wire encoding is a four-byte
little-endian payload length followed by UTF-8 `name:value` lines. In
`worker/socket.rs`, the server reads this prefix and exact payload, then
`decode_feature_row()` parses numeric values into a `FeatureRow`. Heartbeats
come from socket accept/read timeouts, not from market data.

`uets_hot/executor/replay.rs::RecordedRow::parse()`, `framed()`, and `run()`:

```rust
let event_time_ms = number(&value, "timestamp")? as i64 / 1_000_000;
let bid_price = number(&value, "book_state__best_bid_price")?;
let ask_price = number(&value, "book_state__best_ask_price")?;
if bid_price <= 0.0 || ask_price <= 0.0 || ask_price < bid_price {
    return None;
}
```

```rust
fn framed(payload: Vec<u8>) -> Vec<u8> {
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&payload);
    frame
}
```

```rust
let reader = BufReader::with_capacity(1 << 20, file);
// ...
let warm_enough = if config.warmup_rows > 0 {
    warmup.len() >= config.warmup_rows
} else {
    row.event_time_ms.saturating_sub(first)
        >= i64::try_from(lookback_secs).unwrap_or(i64::MAX) * 1_000
};
```

`uets_hot/worker/socket.rs::serve()` and `decode_feature_row()`:

```rust
let mut length = [0; 4];
if !read_exact_or_eof(&mut stream, &mut length, &mut worker)? {
    break;
}
let frame_len = u32::from_le_bytes(length) as usize;
let mut payload = vec![0; frame_len];
if !read_exact_or_eof(&mut stream, &mut payload, &mut worker)? {
    break;
}
worker.handle_event(WorkerEvent::Frame(&payload))?;
```

Hand trace of one `TRADE` JSONL line across the wire:

```text
1. JSONL line (capture file)
   {"timestamp":1751241600123000000,"event_type":"TRADE",
    "book_state__best_bid_price":65000.0,"book_state__best_bid_qty":1.5,
    "book_state__best_ask_price":65001.0,"book_state__best_ask_qty":2.0,
    "agg__price":65000.5,"agg__quantity":0.25,"agg__is_buyer_maker":1}
      |
      | RecordedRow::parse()  (timestamp / 1_000_000)
      v
2. RecordedRow
   event_time_ms = 1751241600123
   bid_price = 65000.0, ask_price = 65001.0  (ask >= bid -> valid)
   price = Some(65000.5), amount = Some(0.25), is_buyer_maker = Some(1.0)
      |
      | payload() -> framed()
      v
3. Wire frame (UDS bytes)
   [4-byte LE payload len] +
   "event_time_ms:1751241600123\nreceived_time_ms:1751241600123\n
    persistence_write_ms:0\npersistence_errors:0\npersistence_queue:0\n
    bid_price:65000\nbid_qty:1.5\nask_price:65001\nask_qty:2\n
    price:65000.5\namount:0.25\nis_buyer_maker:1\n"
      |
      | socket.rs::serve() -> decode_feature_row()
      v
4. FeatureRow (worker memory)
   event_time_ms -> 1751241600123.0, bid_price -> 65000.0, price -> 65000.5, ...
```

### 3.3. Worker processing and simulated execution

A strategy worker owns its feature computer, position, policy state, and
execution/account state across frames. For each non-warmup row, the common
shape is:

```text
FeatureRow -> compute_features(row) -> computed features
  -> strategy(&MarketState) -> Decision
  -> execution policy / barriers / risk checks
  -> OrderExecutor -> fills -> position/account update and persistence
```

For example, `example_strategy/worker.rs` computes configured features, builds
`MarketState`, gets the strategy signal, applies lockout/trade-rate/holding and
barrier rules, then calls `OrderExecutor::act()`. OFMR has its own model,
feature state, sizing and trade accounting, but follows the same frame-driven
worker lifecycle. In playback, `OrderExecutor::from_env()` selects mode
`playback`, leaves the venue connector absent, and `act()` creates a local fill
at the provided price and updates local quantity/position. The worker path is
shared with live-test; actual venue latency, queue placement and partial fills
are not simulated by this local fill branch.

`uets_hot/worker/executor.rs::OrderExecutor::act_quantity()` (local simulation branch when `self.connector` is `None`):

```rust
let fill = Fill::new(
    request.client_order_id.clone().unwrap_or_default(),
    symbol,
    request.side,
    request.qty,
    price,
    0.0,
);
self.last_order_to_fill_ms = Some(0.0);
if matches!(decision, Decision::EnterLong | Decision::EnterShort) {
    self.quantity += request.qty;
    *position = if decision == Decision::EnterLong {
        Position::Long
    } else {
        Position::Short
    };
} else {
    self.quantity = (self.quantity - request.qty).max(0.0);
    if self.quantity <= f64::EPSILON {
        self.quantity = 0.0;
        *position = Position::Flat;
    }
}
Ok(vec![fill])
```

State trace for one local entry fill:

```text
before:  position = Flat, self.quantity = 0.0
input:   decision = EnterLong, price = 65000.5, request.qty = 0.01
output:  Fill { side: Buy, qty: 0.01, price: 65000.5, fee: 0.0 }
after:   position = Long, self.quantity = 0.01, last_order_to_fill_ms = Some(0.0)
```

## 4. Research playback and its data movement

### 4.1. Configured Python evaluator

The CLI’s `run_research_batch()` classifies method selectors (`pwf`, `rpwf`,
`mc`, `cpcv`), validates the strategy, and builds argv containing config,
method, strategy and optional symbol. `execute_playback()` launches
`python -m uets_hot.playback` and returns its process output/status. This
research path is not the Rust UDS worker replay.

The Python playback config selects source, dates, strategy, method and
method-specific controls. For the online PWF implementation in
`uets_tools/pipelines/uets_trades/src/playback_online`, the source loader
fetches hourly compressed Parquet to a temporary `.parquet.zst`, streams
1 MiB blocks into it, decompresses in 1 MiB blocks to a temporary Parquet
file, then iterates Parquet record batches and converts rows into bars. The
compressed temporary is deleted after decompression; the temporary Parquet is
removed when its bar generator is exhausted/closed. This is source staging and
cleanup, not a persistent feature-output sink.

The loader yields bars into an in-memory input buffer, loading a new batch
lazily as the consumer exhausts the current one. The online PWF runner keeps
portfolio/strategy state across bars and uses a separate `chunk_size` for
chunk telemetry. Batch and chunk boundaries are independent. With batch 5,000
and chunk 2,000: chunks consume 2,000 + 2,000 + 1,000 bars from batch one;
chunk three then loads batch two and consumes 1,000 more. State does not reset
at that load. This exact behavior is documented in
`PurgedWalkForwardRunner.run()` and implemented around `next(stream)` and the
`bars_in_chunk >= self.chunk_size` check.

`uets_hot/executor/executor.rs::run_research_batch()` and `execute_playback()`:

```rust
let mut args = vec![
    "--config".to_string(),
    config_path.display().to_string(),
    "--method".to_string(),
    method.to_string(),
    "--strategy".to_string(),
    strategy,
];
if let Some(symbol) = symbol {
    args.extend(["--symbol".to_string(), symbol]);
}
let (status, stdout) = execute_playback(&args);
```

```rust
std::process::Command::new(python)
    .arg("-m")
    .arg("uets_hot.playback")
    .args(args)
    .current_dir(workspace_root)
    .output()
```

`uets_tools/pipelines/uets_trades/src/playback_online/lazy_loader.py::CryptoHFTBarStream._download_hour()`:

```python
compressed_fd, compressed_path = tempfile.mkstemp(prefix="uets-chd-", suffix=".parquet.zst")
os.close(compressed_fd)
parquet_fd, parquet_path = tempfile.mkstemp(prefix="uets-chd-", suffix=".parquet")
os.close(parquet_fd)
try:
    with open(compressed_path, "wb") as compressed:
        for block in resp.iter_content(chunk_size=1024 * 1024):
            if block:
                compressed.write(block)
    with open(compressed_path, "rb") as source, open(parquet_path, "wb") as output:
        with zstd.ZstdDecompressor().stream_reader(source) as reader:
            while True:
                block = reader.read(1024 * 1024)
                if not block:
                    break
                output.write(block)
finally:
    resp.close()
    try:
        os.unlink(compressed_path)
    except OSError:
        pass
```

```python
for batch in parquet_file.iter_batches(
    batch_size=max(1024, self.batch_size),
    columns=["event_time", "side", "price", "quantity"],
):
    columns = [batch.column(index).to_pylist() for index in range(4)]
    for values in zip(*columns):
        # ... filter start_ms <= event_time < end_ms and numeric_quantity > 0.0
        yield event_time, str(side), float(price), numeric_quantity

def cleanup_bars():
    try:
        yield from raw_bars
    finally:
        parquet_file.close()
        try:
            os.unlink(parquet_path)
        except OSError:
            pass
```

`lazy_loader.py::CryptoHFTBarStream.load_more()` and `__next__()`:

```python
take = min(self.batch_size, len(self._pending))
batch = self._pending[:take]
del self._pending[:take]

self._buffer.extend(batch)
self._total_bars_loaded += take
self._peak_buffer_bars = max(self._peak_buffer_bars, len(self._buffer))
self._batches_loaded += 1
```

```python
def __next__(self) -> MarketBar:
    if self._idx >= len(self._buffer):
        # Release the consumed batch before requesting another.
        self._buffer.clear()
        self._idx = 0
        loaded = self.load_more()
        if loaded == 0:
            self._eof = True
            raise StopIteration
    bar = self._buffer[self._idx]
    self._idx += 1
    return bar
```

`purged_walk_forward.py::PurgedWalkForwardRunner.run()`:

```python
if stream.total_loaded() == 0:
    stream.load_more()  # prime the pump with the first batch

# ...
while True:
    try:
        cur_bar = next(stream)
    except StopIteration:
        break
    bars_in_chunk += 1
    chunk_bars += 1
    price_history.append(cur_bar.price)
    if len(price_history) > 50:
        price_history.pop(0)
    # ... decision, execution, mark-to-market equity_path.append(current_eq)
    if bars_in_chunk >= self.chunk_size:
        telem = ChunkTelemetry(...)
        chunk_telemetries.append(telem)
        current_chunk_idx += 1
        chunk_bars = 0
        chunk_trades = 0
        bars_in_chunk = 0
```

Hand trace — temp-file staging lifecycle for one hourly file:

```text
GET /v1/download?file=.../HH/SYMBOL_orderbook.parquet
   |
   | write 1 MiB HTTP blocks
   v
uets-chd-xxx.parquet.zst   (temp file #1 on disk)
   |
   | zstd stream_reader -> read 1 MiB blocks
   v
uets-chd-yyy.parquet       (temp file #2 on disk)
   |
   +-- finally: os.unlink(compressed_path)   [temp file #1 deleted]
   |
   | parquet_file.iter_batches(batch_size=max(1024, self.batch_size))
   v
yields MarketBar lazily into stream._pending
   |
   +-- generator exhausted / close(): parquet_file.close()
                                      os.unlink(parquet_path)  [temp file #2 deleted]
```

Hand trace — `batch_size = 5000`, `chunk_size = 2000` (10,000-bar stream):

```text
prime:  stream.load_more()
        _buffer = [bars 0..5000], _idx = 0, _batches_loaded = 1
        capital = 10000.0, position = FLAT, price_history = []

chunk 1 (bars 0..2000):
        next(stream) x 2000 -> _idx = 2000  (3000 left in _buffer)
        bars_in_chunk = 2000 >= 2000 -> emit ChunkTelemetry(idx=0), reset chunk counters ONLY
        state kept: capital, position, entry_price, price_history (last 50), equity_path (len 2001)

chunk 2 (bars 2000..4000):
        next(stream) x 2000 -> _idx = 4000  (1000 left in _buffer)
        bars_in_chunk = 2000 >= 2000 -> emit ChunkTelemetry(idx=1), reset chunk counters ONLY

chunk 3, first half (bars 4000..5000):
        next(stream) x 1000 -> _idx = 5000  (0 left in _buffer)
        bars_in_chunk = 1000 (< 2000, chunk NOT closed)

INTERRUPT -> LAZY LOAD (at next(stream) #5001):
        _idx (5000) >= len(_buffer) (5000)
          -> _buffer.clear()       [batch 1 released]
          -> _idx = 0
          -> load_more()           [batch 2 loaded: bars 5000..10000]
        state NOT reset: capital, position, entry_price, price_history unchanged

chunk 3, second half (bars 5000..6000):
        next(stream) x 1000 -> _idx = 1000  (4000 left in _buffer)
        bars_in_chunk = 2000 >= 2000 -> emit ChunkTelemetry(idx=2)

chunk 4 (bars 6000..8000):
        next(stream) x 2000 -> _idx = 3000  (2000 left in _buffer)
        bars_in_chunk = 2000 >= 2000 -> emit ChunkTelemetry(idx=3)

chunk 5 (bars 8000..10000):
        next(stream) x 2000 -> _idx = 5000  (0 left in _buffer)
        bars_in_chunk = 2000 >= 2000 -> emit ChunkTelemetry(idx=4)

retained at end:
        _buffer: bounded to <= 5,000 bars (1 batch)
        equity_path: 10,001 floats (grows with total bars)
        trade_returns: 1 float per closed trade (grows with trades)
```

### 4.2. Rust OFMR folds over merged Parquet

`dev_test playback --folds` dispatches to Rust `uets::playback::ofmr::run()`.
It resolves fold intervals/models, loads data covering each fold plus warmup
and research horizon, then evaluates features and fold accounting. In
`crypto_l2.rs::load_merged_parquet()`, `ParquetRecordBatchReaderBuilder` yields
Arrow `RecordBatch` values. The code decodes each batch, but extends a single
`all_rows: Vec<MergedRow>` with every batch and returns that vector. The fold
loader likewise accumulates selected file rows, and `prepare_playback()` sorts
and deduplicates the accumulated rows. `collect_research_bars()` walks those
rows, carries book/trade values forward, updates OFMR features, and closes
five-minute bars. Fold metrics and row output are then generated.

`uets_hot/executor/playback/crypto_l2.rs::load_merged_parquet()` (proof boundary — reader batches escape into `all_rows`):

```rust
let reader = builder.build().map_err(|source| PlaybackError::Parquet {
    path: path.to_path_buf(),
    source,
})?;
let mut all_rows = Vec::new();
for result in reader {
    let batch = result.map_err(|source| PlaybackError::Parquet {
        path: path.to_path_buf(),
        source: source.into(),
    })?;
    let rows = decode_batch(&batch).map_err(|row| PlaybackError::Row {
        path: path.to_path_buf(),
        row,
    })?;
    all_rows.extend(rows);
}

Ok(all_rows)
```

`uets_hot/executor/playback/ofmr.rs::load_research_fold_rows()` (merges all selected files before sorting/filtering):

```rust
let mut merged = Vec::new();
for path in selected_paths {
    merged.extend(load_merged_parquet(path, symbol)?);
}
Ok(prepare_playback(merged, symbol)
    .rows
    .into_iter()
    .filter(|row| {
        row.timestamp_ms >= load_start_ms && row.timestamp_ms <= load_end_ms
    })
    .collect())
```

`uets_hot/executor/playback/crypto_l2.rs::prepare_playback()`:

```rust
let mut rows = rows;
let before_dedup = rows.len();
rows.sort_unstable_by(MergedRow::cmp_for_playback);
rows.dedup_by(|a, b| a.cmp_for_playback(b) == Ordering::Equal);
let duplicates_removed = before_dedup - rows.len();
```

`uets_hot/executor/playback/ofmr.rs::collect_research_bars()` (carry-forward + 5-minute grid + interval transition):

```rust
for row in rows {
    if row.event_type == Some(EventType::Lob) {
        if row.best_bid_price.is_some() { last_bid_price = row.best_bid_price; }
        if row.best_bid_qty.is_some()   { last_bid_amount = row.best_bid_qty; }
        if row.best_ask_price.is_some() { last_ask_price = row.best_ask_price; }
        if row.best_ask_qty.is_some()   { last_ask_amount = row.best_ask_qty; }
    }
    let second = row.timestamp_ms.div_euclid(300_000) * 300;
    if current_second.is_some_and(|previous| previous != second) {
        let bar_second = current_second
            .ok_or("previous bar timestamp missing while closing a bar")?;
        if let Some(computed) = bar_features.take()
            && features_ready(&computed)
        {
            let price = last_trade_price.unwrap_or(bar_mid);
            if price.is_finite() && price > 0.0 {
                let timestamp_ms = bar_second * 1_000;
                // ... stop_fraction, hunting (RSI filter), in_fold check
                let signal_side = if in_fold && hunting {
                    let decision = model.strategy.strategy(&MarketState {
                        features: computed.clone(),
                        position: Position::Flat,
                        sequence: second as u64,
                    });
                    match decision {
                        Decision::EnterLong => Some(1.0_f64),
                        Decision::EnterShort => Some(-1.0_f64),
                        _ => None,
                    }
                } else {
                    None
                };
                records.push(ResearchBarRecord {
                    timestamp_ms, price, stop_fraction, hunting, in_fold, signal_side,
                });
            }
        }
    }
    current_second = Some(second);
    if let Some(price) = row.trade_price {
        last_trade_price = Some(price);
    }
    let mut raw = FeatureRow::new();
    // ... populate event_time_ms, is_lob_event, last_bid_*, last_ask_*, price, amount, is_buyer_maker
    let computed = features.compute_features(&raw)?;
    let Some((bid, ask)) = last_bid_price.zip(last_ask_price) else { continue; };
    bar_mid = (bid + ask) / 2.0;
    bar_features = Some(computed);
}
Ok(records)
```

Hand trace — heap memory residency across one fold load (no intermediate Parquet writer/spill):

```text
File 00.parquet
  batch 0 decoded -> RecordBatch (dropped at end of loop)
                  -> all_rows: [batch 0]
  batch 1 decoded -> RecordBatch (dropped at end of loop)
                  -> all_rows: [batch 0, batch 1]
  ...
  returns all_rows ---> merged: [00.parquet rows]

File 01.parquet
  all_rows returned --> merged: [00.parquet rows, 01.parquet rows]   <-- grows across ALL selected_paths
  (no Parquet writer called here; no window dropped to disk)

prepare_playback(merged, symbol)
  rows.sort_unstable_by(cmp_for_playback)   [in-place O(N log N), needs full vector]
  rows.dedup_by(equal)                      [in-place compaction]
  .into_iter().filter(load_start..=load_end).collect()
    --> rows: Vec<MergedRow>  (full fold + warmup + horizon resident)

collect_research_bars(&rows, settings, model)   [borrows slice; does NOT clone rows]
  walks &rows -> builds records: Vec<ResearchBarRecord>
  PEAK HEAP:  rows (Vec<MergedRow>)  +  records (Vec<ResearchBarRecord>)  coexist
```

Contrast with a hypothetical chunk-and-sink pipeline (**not currently implemented**):

```text
Current code (verified above):
  Parquet -> RecordBatch -> all_rows -> merged -> sort/dedup -> &rows + records -> metrics/output

Hypothetical chunk-and-sink (does NOT exist in current Rust source):
  Parquet window -> compute features -> ParquetWriter.write(window) -> drop(window)
                 -> later ParquetReader scan -> metrics/output
```

This gives a precise answer about chunking and disk I/O in this Rust path:
Parquet is read in record batches, but the implementation currently collects
decoded rows in memory before sort/dedup and bar evaluation. I found no Rust
loop that writes each processed feature chunk to an intermediate Parquet file
and drops it before proceeding. The Rust fold output may be emitted as JSONL
rows, but that is output serialization, not a Parquet chunk sink used to bound
feature construction memory. Do not attribute the Python online PWF 5,000/2,000
batch/chunk behavior to this Rust OFMR path.

If the intended design is “compute bounded feature windows, sink each window
to Parquet, release it, then consume/collect outputs,” the current Rust source
does not prove that design. The relevant concrete code to change would be
`load_research_fold_rows()` / `load_merged_parquet()` and
`collect_research_bars()` in `uets_hot/executor/playback/ofmr.rs` and
`crypto_l2.rs`: replace full-vector accumulation with an iterator/window
pipeline, add an explicit Parquet writer for intermediate windows, and make
fold evaluation consume those windows. Until those changes exist, the accurate
quant-dev description is batch decoding followed by eager in-memory
accumulation.

`prepare_playback()` sorts by `MergedRow::cmp_for_playback()` and removes
identical rows. Its source-rank tie break is deterministic (LOB, TRADE, DEPTH)
but cannot recover causal order among events sharing a timestamp. The
research bar builder carries latest bid/ask and trade values, forms the
five-minute time grid, computes features incrementally, and applies fold time
filters and model decisions at bar close. The evaluator’s holdings/accounting
are its own state, separate from a runtime worker’s RocksDB recovery position.

`uets_hot/executor/playback/crypto_l2.rs::MergedRow::cmp_for_playback()` and `rank()`:

```rust
fn rank(event_type: Option<EventType>) -> u8 {
    match event_type {
        Some(EventType::Lob) => 0,
        Some(EventType::Trade) => 1,
        Some(EventType::Depth) => 2,
        None => 3,
    }
}
```

```rust
pub fn cmp_for_playback(&self, other: &Self) -> Ordering {
    self.timestamp_ms
        .cmp(&other.timestamp_ms)
        .then_with(|| rank(self.event_type).cmp(&rank(other.event_type)))
        .then_with(|| self.event_type_raw.cmp(&other.event_type_raw))
        .then_with(|| cmp_opt_f64(self.best_bid_price, other.best_bid_price))
        // ... remaining book fields, levels 2..=20, trade fields, depth bands
}
```

Hand trace — sort, dedup, carry-forward, and 5-minute bar rollover:

```text
Raw decoded rows (input order from Parquet):
  A: ts=1000,   type=TRADE, trade_price=65000.5, bid=None,    ask=None
  B: ts=1000,   type=LOB,   trade_price=None,    bid=65000.0, ask=65001.0
  C: ts=1000,   type=LOB,   trade_price=None,    bid=65000.0, ask=65001.0  (duplicate of B)
  D: ts=1000,   type=DEPTH, trade_price=None,    bid=None,    ask=None
  E: ts=300000, type=LOB,   trade_price=None,    bid=65005.0, ask=65006.0

Step 1: sort_unstable_by(cmp_for_playback)  ->  [B, C, A, D, E]
        tie at ts=1000 broken by rank: LOB(0) < TRADE(1) < DEPTH(2)

Step 2: dedup_by(cmp_for_playback == Equal) ->  [B, A, D, E]
        C dropped (identical to B); duplicates_removed = 1

Step 3: collect_research_bars(&[B, A, D, E]):
  row B (ts=1000):    second = (1000/300000)*300 = 0
                      LOB -> last_bid=65000.0, last_ask=65001.0, bar_mid=65000.5
                      bar_features = Some(computed_B)
  row A (ts=1000):    second = 0 (same bucket -> no bar close)
                      TRADE -> last_trade_price=65000.5; carries last_bid/last_ask into raw
                      bar_features = Some(computed_A)   [overwrites latest for bucket 0]
  row D (ts=1000):    second = 0 (same bucket -> no bar close)
                      DEPTH -> carries last_bid/last_ask into raw
                      bar_features = Some(computed_D)
  row E (ts=300000):  second = (300000/300000)*300 = 300  (!= previous 0 -> CLOSE BAR 0!)
                      bar_features.take() -> computed_D
                      if features_ready(&computed_D):
                        price = last_trade_price.unwrap_or(bar_mid) = 65000.5
                        evaluate model if in_fold && hunting
                        records.push(ResearchBarRecord { timestamp_ms: 0, price: 65000.5, ... })
                      then update current_second = 300, last_bid=65005.0, last_ask=65006.0
```

### 4.3. What is chunked and what is written to disk

| Path | Bounded unit | Disk writes | Memory behavior |
|---|---|---|---|
| Runtime JSONL replay | 1 MiB file reader buffer; one parsed row/frame at a time, plus warmup rows | Reads capture; runtime telemetry/state writes are separate | Does not collect whole capture in a bar vector; warmup is buffered |
| Python online PWF | HTTP/decompression 1 MiB blocks; Parquet record batches; bar input batches; evaluator chunks | Temporary compressed and decompressed Parquet staging files; reports/results | Input batches bounded/lazy, but equity path and trade returns remain in memory |
| Rust OFMR Parquet folds | Arrow `RecordBatch` decode units | Reads Parquet; emits result rows/reports; no intermediate feature Parquet sink found | Decoded rows and prepared/sorted rows are accumulated in vectors |
| Generic `uets_trades` playback | Ordered `MarketEvent` iteration | Backend/report dependent | Evaluation creates independent strategy state per fold/path |

The table separates three meanings often collapsed into “chunking”: transport
blocks, reader batches, and evaluator chunks. A reader yielding batches does not
prove end-to-end bounded memory if the caller appends every batch into a vector.

Visualizing where the boundary actually breaks per path:

```text
Runtime JSONL replay:
  [1 MiB BufReader] -> [1 RecordedRow] -> [1 UDS frame] -> worker   (bounded; warmup vec is separate)

Python online PWF:
  [1 MiB HTTP block] -> [1 MiB zstd block] -> [iter_batches] -> [_buffer <= batch_size]
      -> _buffer.clear() before next batch                    (input bounded)
      -> equity_path / trade_returns                          (grow with history/trades)

Rust OFMR Parquet folds:
  [RecordBatch] --extend--> [all_rows] --extend--> [merged] --sort/dedup--> [rows] + [records]
       ^                                                                        ^
   bounded here                                                          full history resident
```

## 5. Cold-hot path parity

### 5.1. Harness and data contract

Cold-hot parity asks whether Python/cold and Rust/hot implementations produce
the same aligned features and actions for the same defined inputs. It is an
implementation check, not a profitability test and not a claim that simulated
fills equal exchange fills.

`unit-tests/production_check/run_strategy_parity.py` defines per-strategy
profiles: Python command, Rust command, source path, symbol/tag, timestamp
column, feature columns, decision/position columns, CSV destinations and
thresholds. It invokes the `live_parity_test` Rust harness, which runs both
commands and compares their CSV outputs. The OFMR profile runs the Python
strategy parity script and Rust `dev_test playback --folds --model ...` against
matched data. The example-strategy profile runs its Python parity script and
Rust parity test fixture. These profiles have distinct input contracts; using
the same filename row numbers is not enough unless timestamps and observations
align.

The harness aligns rows on the timestamp column, checks feature values,
compares discrete trade columns, and reports failures with outputs retained for
inspection. Default feature cosine threshold is `0.9999`; default maximum MAE
is `1e-5`. For decision/position columns the expected contract is exact
agreement. Confirm the selected profile and harness options before interpreting
a pass: profile settings can override the CLI defaults.

`unit-tests/production_check/run_strategy_parity.py::PROFILES` and defaults:

```python
PROFILES = {
    "ofmr": {
        "python_args": [
            "uets_cold/strategy/ofmr/test_strategy_parity.py",
            "--model",
            "uets_hot/models/ofmr/trader.txt",
        ],
        "rust_args": [
            "run", "--quiet", "--manifest-path", "uets_hot/Cargo.toml",
            "--bin", "dev_test", "--",
            "playback", "--folds", "--model", "uets_hot/models/ofmr/trader.txt",
        ],
        "timestamp_col": "timestamp_ms",
        "feature_cols": ",".join(f"Column_{index}" for index in range(15)),
        "trade_cols": "decision,position",
        "python_out": "build/production_check/ofmr/python.csv",
        "rust_out": "build/production_check/ofmr/rust.csv",
        "rust_env": ["OFMR_CONFIDENCE_THRESHOLD=0.2"],
        "default_data": "uets_db/matched",
        "default_symbol": "BTCUSDT",
        "default_tag": "2025-06-30",
    },
    "example_strategy": {
        "python_args": ["uets_cold/strategy/example_strategy/parity.py"],
        "rust_args": [
            "test", "--quiet", "--manifest-path", "uets_hot/Cargo.toml",
            "--test", "example_strategy_parity", "--", "--nocapture",
        ],
        "timestamp_col": "timestamp_ms",
        "feature_cols": "dz",
        "trade_cols": "decision,position",
        "python_out": "build/production_check/example_strategy/python.csv",
        "rust_out": "build/production_check/example_strategy/rust.csv",
        "rust_env": [],
        "default_data": "unit-tests/production_check/fixtures/example_strategy.csv",
        "default_symbol": "EXAMPLE",
        "default_tag": "smoke",
    },
}
# CLI defaults:
parser.add_argument("--threshold", type=float, default=0.9999)
parser.add_argument("--max-mae", type=float, default=1e-5)
```

`unit-tests/production_check/live_parity_test/src/main.rs::compare_outputs()` (two-cursor timestamp alignment loop):

```rust
if python_timestamp < rust_timestamp {
    skipped_python += 1;
    python_row = read_csv_row(&mut python, &mut python_line, "Python")?;
    continue;
}
if rust_timestamp < python_timestamp {
    if rows == 0 {
        skipped_rust_prefix += 1;
    } else {
        skipped_rust += 1;
    }
    rust_row = read_csv_row(&mut rust, &mut rust_line, "Rust")?;
    continue;
}
// Equal timestamps -> accumulate feature_metrics[] and trade_metrics[], rows += 1
```

Hand trace — two-cursor alignment over `python.csv` vs. `rust.csv`:

```text
python.csv timestamps:  [      1000, 2000, 3000]
rust.csv timestamps:    [900,  1000,       3000]

step 1: py=1000, rs=900   -> rs < py and rows == 0 -> skipped_rust_prefix = 1  (advance rs)
step 2: py=1000, rs=1000  -> MATCH                 -> compare features + trades, rows = 1
step 3: py=2000, rs=3000  -> py < rs               -> skipped_python = 1       (advance py)
step 4: py=3000, rs=3000  -> MATCH                 -> compare features + trades, rows = 2

all_pass starts as: skipped_python == 0 && skipped_rust == 0  ->  false (1 != 0)
-> RESULT: FAIL (even if rows 1000 and 3000 matched perfectly)
```

### 5.2. Comparison metrics

For aligned feature vectors `x` and `y`, cosine similarity is
`(x · y) / (||x|| ||y||)`. It checks direction/shape while ignoring scale, so
it must not stand alone. Mean absolute error is
`Σ|x_i-y_i| / n`; it measures magnitude but can average away a local spike.
Decision and position comparisons are discrete and should match exactly at
each aligned timestamp. Compare all three: cosine, MAE, and discrete action
agreement.

`unit-tests/production_check/live_parity_test/src/main.rs::Metric` and pass gates:

```rust
fn add(&mut self, a: f64, b: f64) {
    self.dot += a * b;
    self.norm_a_squared += a * a;
    self.norm_b_squared += b * b;
    self.absolute_error += (a - b).abs();
    if a != b {
        self.mismatches += 1;
    }
}
```

```rust
// Features: both direction AND magnitude must pass
let pass = cosine >= config.threshold && mae <= config.max_mae;

// Trade columns (decision, position): exact equality required
let pass = metric.mismatches == 0;
```

Worked numerical hand trace showing why no single metric is enough:

```text
Case A — Scale bug (cosine misses it, MAE catches it):
  x (Python) = [1.0, 2.0, 3.0]
  y (Rust)   = [2.0, 4.0, 6.0]   (2x scale error)
  dot        = 1*2 + 2*4 + 3*6 = 28
  ||x||*||y||= sqrt(14) * sqrt(56) = 28
  cosine     = 28 / 28 = 1.00000000        (>= 0.9999 -> PASS)
  MAE        = (1 + 2 + 3) / 3 = 2.00000000 (<= 1e-5  -> FAIL)

Case B — Boundary rounding (cosine AND MAE pass, exact action catches it):
  OFMR_CONFIDENCE_THRESHOLD = 0.2
  x (Python) = [0.200002, 0.050000, -0.100000]  -> decision = [1, 0, 0]
  y (Rust)   = [0.199998, 0.050000, -0.100000]  -> decision = [0, 0, 0]
  cosine     = 1.00000000                       (>= 0.9999 -> PASS)
  MAE        = (0.000004 + 0 + 0) / 3 = 0.00000133 (<= 1e-5 -> PASS)
  decision   : exact_mismatches = 1             (== 0       -> FAIL)
```

### 5.3. Diagnose the first divergence

Trace in causal order:

```text
same timestamps and source observations?
  -> same raw/canonical values?
    -> same feature values and warmup readiness?
      -> same model inputs, model and thresholds?
        -> same decision?
          -> same policy transition and position?
            -> same fill price, size, fee and accounting update?
```

The earliest mismatch localizes the class of defect. Timestamp/input mismatch
points to data selection or ordering. Feature mismatch points to warmup,
rolling-window, missing-value or formula semantics. Matching features with a
different decision points to model/config/threshold semantics. Matching
position transitions with different equity points downstream to sizing, fill,
fee or accounting behavior. One early action mismatch can make every later
cumulative metric differ, so inspect row-level evidence instead of only final
Sharpe/PnL.

Row-level hand trace — spotting the first divergence in aligned CSV output:

```text
timestamp_ms | Column_0 (py vs rs)  | decision (py vs rs) | position (py vs rs) | equity (py vs rs)   | First mismatch -> layer
-------------|----------------------|---------------------|---------------------|---------------------|------------------------
t0           | 0.12000  vs 0.12000  | 0 vs 0              | 0 vs 0              | 10000.0 vs 10000.0  | OK
t1           | 0.24100  vs 0.24100  | 1 vs 0              | 0 vs 0              | 10000.0 vs 10000.0  | decision -> model/threshold
t2           | 0.25000  vs 0.25000  | 0 vs 0              | 1 vs 0              | 10012.5 vs 10000.0  | downstream cascade from t1
t3           | 0.18000  vs 0.18000  | 0 vs 0              | 1 vs 0              | 10025.0 vs 10000.0  | ignore until t1 is fixed

Other earliest-mismatch signatures:
  missing timestamp row   -> input selection / sort / dedup  (check skipped_python / skipped_rust)
  Column_k diverges first -> warmup / rolling window / NaN / formula semantics
  decision/pos match, equity differs -> sizing / fill price / fee / accounting
```

Parity evidence is scoped to tested fixtures/folds, model/config and code
revision. It does not prove equivalence for all regimes, data gaps or live
execution conditions. Preserve command lines, source hashes, timestamps,
model/config versions, warmup, and row outputs with each parity result.

## 6. Engineering choices and trade-offs

1. Process isolation gives each strategy independent state and failure
   boundaries; it adds process and socket overhead.
2. Runtime playback reuses worker logic and isolates market-source substitution;
   it still needs a canonical capture and does not simulate exchange microstructure.
3. Python online PWF decouples fetch batch size from telemetry chunk size;
   bounded input loading does not bound every output array.
4. Rust Parquet `RecordBatch` decoding is incremental at the file-reader layer,
   but full-vector accumulation means that layer alone is not a memory bound.
5. Parity retains row-level CSV evidence, which costs disk but makes the first
   divergence diagnosable.

## 7. Limits and failure modes

- Runtime replay keeps capture line order and skips invalid rows; it does not
  repair ordering or guarantee every JSONL line reaches a worker.
- Research runner selection depends on command, selector and config. The
  configured Python evaluator and Rust `dev_test playback --folds` are not the
  same dispatch path.
- Python online PWF supports its implemented bar strategies and explicitly
  rejects OFMR in that runner; OFMR requires its feature/model playback path.
- Rust OFMR Parquet loading currently accumulates decoded rows before
  evaluation; it is not a demonstrated disk-backed chunk pipeline.
- Deterministic timestamp tie ordering is not exchange-causal ordering.
- Simulated execution omits venue latency, queue priority, market impact and
  reconciled production accounting.
- Parity success only covers the tested data/model/config contract.

## 8. Source map

- Runtime mode supervisor and research dispatch: `uets_hot/executor/executor.rs`
- Runtime capture replay: `uets_hot/executor/replay.rs`
- Worker socket framing/decoding: `uets_hot/worker/socket.rs`
- Order routing and local playback fills: `uets_hot/worker/executor.rs`
- Strategy workers: `uets_hot/strategy/example_strategy/worker.rs`, `uets_hot/strategy/ofmr/worker.rs`
- Rust Parquet decoder/order: `uets_hot/executor/playback/crypto_l2.rs`
- Rust OFMR folds/bars/output: `uets_hot/executor/playback/ofmr.rs`
- Configured Python playback dispatcher: `uets_hot/playback.py`
- Online lazy loader and chunked PWF: `uets_tools/pipelines/uets_trades/src/playback_online/lazy_loader.py`, `purged_walk_forward.py`
- Cold-hot parity driver: `unit-tests/production_check/run_strategy_parity.py`
- Parity process and CSV comparator: `unit-tests/production_check/live_parity_test/`
