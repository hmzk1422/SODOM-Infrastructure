# System Architecture 1: Core Understanding of each Codebase's Responsibilities
This page explains the repository's main architectural boundary: Python
research/backtesting and the Rust live runtime are separate execution domains.
It also describes where memory controls and point-in-time feature alignment
exist, and where those guarantees are specific to one pipeline rather than
universal.

## The two execution domains
There are 6 primary folders each with segregated responsibilities (SODOM_backend and SODOM_frontend is optional).
| Area | Primary role | Description |
|---|---|---|
| [`uets_cold/`](../../uets_cold/) | Python research and backtesting | Research strategies, data preparation, feature engineering, labels, model training, diagnostics, and historical evaluation. **The research environment is intentionally flexible**. Strategy-specific experimentation is kept under uets_cold/strategy/{strategy_name}, with shared conventions documented separately. |
| [`uets_hot/`](../../uets_hot/) | Rust execution runtime | Completely detached from the entire system save for a few dependencies such as shared configs, uets_tools, etc. It is designed to minimize as much execution overhead while maintaining universality as possible. |
| [`uets_tools/`](../../uets_tools/) | Supporting libraries and reusable pipelines | Ingestion (CryptoL2, CryptoL1), LOB reconstruction, event merging, playback/execution, database, and operational components (uets_trades, uets_manager, uets_gui, uets_db). Like uets_cold, you may freely create your own environment but reference the rules for this. |
| [`uets_db/`](../../uets_db/) | Data and runtime artifacts | Local raw/normalized market data, matched data, captures, playback outputs, and runtime stores. The contents depend on which pipelines have been run. |
| [`sodom_backend/`](../../sodom_backend/) and [`sodom_frontend/`](../../sodom_frontend/) | Research and operations UI | A separate desktop/data-terminal application. It can present UETS data and launch supported research jobs. Its not the Rust exchange execution loop. |

“Cold” handles research and “hot” handles live execution. They are separate implementations connected through shared artifacts and explicitly implemented parity paths. Rust libraries in uets_tools may be reused by the hot runtime.

```mermaid
flowchart LR
  subgraph COLD["uets_cold — mostly Python research and backtesting"]
    CData["Historical data scans and preparation"]
    CFeatures["Strategy-specific features"]
    CLabels["Labels, training and evaluation"]
    CData --> CFeatures --> CLabels
  end

  subgraph HOT["uets_hot — mostly Rust live runtime"]
    HFeed["WebSocket feeds and REST book seed"]
    HMerge["Typed events, book state and canonical rows"]
    HWorker["Compiled feature computation and strategy decision"]
    HExecution["Execution policy and selected order backend"]
    HStore["Runtime state, telemetry and monitoring"]
    HFeed --> HMerge --> HWorker --> HExecution --> HStore
  end

  Artifacts["File/artifact boundary<br/>Parquet, replay captures, model and config files"]
  CLabels -->|"exports research artifacts"| Artifacts
  Artifacts -->|"loads explicit inputs"| HWorker
  HStore -->|"captures and runtime exports"| Artifacts
  Artifacts -->|"historical analysis inputs"| CData
```

## More About UETS Tools

| Component | Responsibility | Further reading |
|---|---|---|
| `lob_builder` | Replays L2 snapshots and updates into full-depth books, validates sequence continuity, and can write checkpoints. The B-tree and hash-map variants make different performance/order-maintenance tradeoffs; neither makes the entire historical replay O(1). | [`lob_builder/README.md`](../../uets_tools/pipelines/lob_builder/README.md), [`lob_builder/DOCS.md`](../../uets_tools/pipelines/lob_builder/DOCS.md) |
| `event_merger` | Merges independently arriving trade and book events into a deterministic canonical event stream, maintains as-of book state, and exposes matched timeframe reconstruction. | [`event_merger/README.md`](../../uets_tools/pipelines/event_merger/README.md) |
| CryptoL2 ingestion | Acquires and organizes historical provider data for downstream reconstruction and research. | [`CryptoL2/main.py`](../../uets_tools/pipelines/ingestion/CryptoL2/main.py), [historical ingestion notes](../legacy/ingestion.md) |
| `uets_trades` | Provides playback/evaluation and execution/accounting components; see its documented mode boundaries rather than assuming it is identical to every hot-worker simulation path. | [`uets_trades/README.md`](../../uets_tools/pipelines/uets_trades/README.md) |


# UETS_HOT
> Knowledge Used: UDS, Bounded IPC Queues, Fixed-capacity rolling rings, Lock-Free atomic Telemetry, Rust Concurrency, Socket Ownership, Session persistency with RocksDB

```bash
Flow of UETS_HOT:

# Market Data Stream (INPUT)
REST Book Seed + Websocket Feed --> event_merge/orderbook update (live.rs) --> UDS

# Strategy Process (strategy@ticker)
feature.rs --> strategy.rs --> worker/policy.rs (Entry elgibility check, position handling, etc) 

# Decision Output (Routing strategy decision back)
uets_hot/executor.rs --> uets_trades --> Exchange Order | RocksDB + telemetry (Lock-free, concurrent)
```
The main objective of `UETS_HOT` is to optimize memory usage and latency. However, some performance was deliberately traded for flexibility and universality. For example, the market data → strategy → decision pipeline could have been much simpler, but I separated `feature.rs` from `strategy.rs` to segregate the tasks and ensure there was no lookahead bias (Shifting the features before measure in strategy).

The initial OFMR implementation used approximately 14.55MB of RAM with measured RTT (SODOM only) around 0.08ms. These figures have changed as runtime has evolved to support more strategies and a more unified, universal system, explained more in engineering journal.


## Market-Data Stream 
> NOTE: To keep the explanation simpler, we will take OFMR strategy as an example.
```bash
Capture process
  REST seed + Binance aggregate-trade/depth WebSockets
  → ReorderBuffer
  → Merger
  → canonical key/value frame
  → bounded UDS fan-out queue
```
Market data stream starts from live.rs (Asset establishment). We use a struct `Capture` with a mutex to prevent race conditions and market data corruption and it owns the following:
- `Merger`: REST-Seeded in memory of Orderbook (We still use B-Tree). If we don't have merger, every strategy in UETS_HOT would need to run a long time before it could start trading.
- `ReorderBuffer`: Deterministic event ordering to ensure all the market data arrives in chronological sequence (out-of-order handling due to network delays/asynchronous delivery).
- `JsonlRecorder`: The canonical capture writing for the data (RocksDB).
- `SyncSender<Vec<u8>>`: Bounded UDS fan-out
- Atomic failure/queue-depth flags.

Events arrives through two websocket streams and are normalized into `MarketEvent::Trade, MarketEvent::Diff, MarketEvent::Snapshot`
And ReorderBuffer orders them like this:
```
timestamp_ms
-> LOB before Trade
-> Exchange-local sequence
-> Arrival sequence
```
Where our ReorderBuffer constraint specifically has this:
- 250ms-class lateness window
- Fixed capacity
- Visible late-event and overflow counters

We then merge the data using `Merger::merge_event()`. It detects update-ID gaps and emits a CanonicalRow. A stale or reseeded book refuses a fan-out until it is valid. Hence, from `Capture` this is what we get.

```
event_time_ms:...
bid_price:...
bid_qty:...
ask_price:...
ask_qty:...
price:...
amount:...
is_buyer_maker:...
```

We specifically wrapped this using 4-byte little-endian length prefix in `socket.rs`. The capture side fan-out uses this: `std::sync::mpsc::sync_channel::<Vec<u8>>(4096)`. It attempts a non-blocking try_send in which a full/disconnected queues stops capturing rather than silently dropping a row. Using this, we protect data window integrity.

Hence, what we now have is aunified websocket stream that all strategies use.

## Strategy Process (strategy@ticker)
> REMINDER: Research outputs are not automatically executable by the live runtime. Strategies must have a corresponding hot-side implementation, with compatible feature definitions, model inputs, and configuration.

Another important thing to note is that when we establish a running strategy with `strategy@ticker`, it is wrapped inside of `ManagedInstance` that lives in `executor.rs`.
```rust
ManagedInstance {
    strategy,
    asset,
    worker, // StrategyRunner lives here
    feed,
    enabled,
    restart_attempts,
}
```
When it is enabled, the supervisor starts a child process.
```
strategy@asset
    → strategy worker binary
    → UETS_SESSION_ID
    → UETS_LIVE_DB
    → UETS_GUI_SOCKET
```
And hence this is how we are able to concurrently run live_db and telemetry while executing trading decisions. 

Strategy workers are defined inside of `uets_hot/strategy`. Uets_hot will read `uets_hot/strategy/...` for strategies with yaml files as identification of a `strategy worker`. Each strategy worker independently does the following:
- Binds `socket/strategies/<strategy>_<symbol>.sock`
- Claims and validates the socket path, then read the 4-byte frame received from asset side.
- Read the payload length then call `decode_feature_row()` to parse the data
- Returns a new enum, `FeatureRow`.

Next, we have `feature.rs` and `StrategyRunner` owns one slot per (strategy, symbol). `StrategyRunner` shows as the following:
```rust
// This is very important. This is how UETS knows how to manage your LiveStrategy. 
struct Slot {
    computer: Box<dyn ComputeFeatures>, // OfmrFeatures
    builder: Box<dyn StateBuilder>, // OfmrStrategy
    state: MarketState,
    history_seed_gate: HistorySeedGate,
}
```
And every row follows this kind of structure:
```rust
computer.compute_features(row)
→ computed FeatureRow
→ builder.strategy(&MarketState)
→ Decision
→ MarketState.apply(decision)
→ Position
```
In the case of OFMR, it means `OfmrFeatures` is selceted to go through this process and it would aggregate the expected output that we have in python research `ml_state_optimized`.
```bash
Column_0
...
Column_14
bar_vol_std

Simply, CVD, Institutional-Retail Volume, Tick Autocorrelation, Bid/ask spread, depth imbalance, recursive RSI, etc
```

Once OfmrFeatures returns the result, `StrategyRunner` executes `OfmrStrategy`. When you create your own strategy, the instruction can be anything but in our case of OFMR, it parses the LightGBMModel and in each trigger (1,0,-1), it'll be passed over to `policy.rs`.

## Decision Output (Routing strategy decision back)

```rust
computer.compute_features(row)
→ computed FeatureRow
→ builder.strategy(&MarketState)
→ Decision // Where we're at right now. We move to MarketState.apply
→ MarketState.apply(decision)
→ Position
```
We run `builder.strategy(&MarketState)` to get the enum for Decision which is simply:
```rust
enum Decision {
        Hold,
        EnterLong,
        EnterShort,
        Exit,
}
```
`worker.rs` then comapres model_decision against live account state to prevent violations. In this case, it depends greatly on model decision (Stop barrier hit, target barrier hit, etc) which triggers `Decision::Exit`.

`Worker.rs` and `policy.rs` checks for entry eligiblity based on the following.
- Model inputs are complete.
- Position is compatible: no opposite-side position.
- Concurrent position count is below the configured maximum.
- Hourly trade count is below the configured maximum.
- Equity and leverage provide available notional.
- Computed quantity meets minimum order size.
The trade-cap/concurrency guard ultimately calls `can_open_position()`. If rejected, no order reaches `OrderExecutor`.

`OrderExecutor` then converts the decision into an order inside of `worker/executor.rs` by mapping `EnterLong` to buy market order, `EnterShort` to sell market order, `Exit` to opposite-side market order and `Hold` to no order.
The executor additionally validates based on exchange requirements.
- Entry direction against the current position.
- Filled quantity.
- Fill side.
- Fill price.
- Fill fee.
- Requested quantity versus returned quantity.

A successful fill returns `Vec<Fill>`. IUt's routed into `StrategyAccount` inside of `uets_trades` which then does the following.
```
applies fill to Portfolio
→ updates open trade state
→ applies stop/target barriers
→ updates position
→ increments trade count
→ records entry timestamp
→ updates equity and PnL
```

# Concurrent Lock-Free Writing (Telemetry, RocksDB still use Internal Mutex)
The telemetry hot path is lock-free. RocksDB persistence and trade data still use mutexes and regular thread synchronization.

```text
strategy row
→ atomic latency counters
→ snapshot every second
→ bounded channel
→ dedicated writer thread
→ RocksDB
```

## Lock-Free Telemetry

The worker updates atomics directly:

```rust
count.fetch_add(1, Ordering::Relaxed);
sum_ns.fetch_add(ns, Ordering::Relaxed);
bucket.fetch_add(1, Ordering::Relaxed);
```

No mutex is held while processing a strategy row.

- No RocksDB call.
- No disk write.
- No percentile sorting.
- No channel waiting.
- No allocation.

The off-hot-path supervisor reads these atomics and builds a telemetry snapshot.

## Concurrent Writer Handoff

The supervisor uses a bounded synchronous channel:

```rust
sync_channel::<TelemetryRecord>(256)
```

It uses `try_send()`, so it never waits for RocksDB:
- Queue available → snapshot is handed off.
- Queue full → snapshot is dropped.
- Writer disconnected → snapshot is dropped.

The queue may synchronize internally, but it is outside the strategy execution loop. Then, a dedicated telemetry thread owns the RocksDB handle and performs: `UTC daily rollover, RocksDB writes, Final flushing, Rollover retry.`

Executed trade and portfolio data are not routed through the telemetry writer queue. The worker writes them through `LiveDb → UetsDb → RocksDB`, guarded by mutexes around `RollingDb` handles. As such, it works as the following:
- Multiple strategy workers write concurrently into separate RocksDB instances.
- One worker cannot disturb another worker’s trade database.
- Each worker may wait briefly for its own mutex or disk I/O.
- Telemetry disk I/O never runs in the strategy hot loop.

The concurrency boundary is:

```text
atomic counters: lock-free, hot path
  ↓ once per second
bounded channel: non-blocking handoff
  ↓
writer thread: mutex/disk work
  ↓
RocksDB
```

Trade persistence remains on the worker path, but telemetry (the disk and mutex work most likely to vary in latency) is isolated behind the dedicated writer.

# Practical Reasoning for Design Choices
1. **Why use strategy@asset and UDS?**  
   Alternative: strategy instances managed as Rust objects in one process.

   UDS and per-instance processes provide operational isolation:
   - One strategy/asset has its own feature state, position state, socket,
     order executor and RocksDB stores.
   - A worker failure is easier to detect and restart independently.
   - Capture, strategy computation and supervision remain separated.
   - Socket ownership and process supervision prevent accidental duplicate
     workers from consuming or overwriting the same instance.

   A shared Rust object model could be lower-overhead, but it would couple
   strategy state and crash behavior more tightly.

   Existing feed infrastructure can still remain shared. One capture process
   fans out canonical frames to each strategy socket, reducing duplicate
   exchange connections and initialization.

   UDS is a system-isolation and observability choice, not a latency guarantee.

2. **Why use mutexes and fixed buffers?**  
   Alternative: lock-free queues for every hot-path structure.

   Fixed buffers provide predictable memory and bounded failure behavior:
   - Rolling feature windows have fixed capacity.
   - Fan-out queues are bounded.
   - Telemetry channels have a fixed capacity.
   - Overflows fail, drop telemetry, or are explicitly counted.

   Mutexes are appropriate where they protect a small amount of persistent or
   supervisory state and are not on the critical market-to-decision path.

   Lock-free atomics are used for telemetry counters and non-blocking snapshots.
   RocksDB handles, rolling database state and history queues use mutexes or
   synchronized channels where correctness and persistence require stronger
   coordination.

   Fixed-size structures limit memory and prevent unbounded backlogs.
   They do not remove lock or channel synchronization costs.

# System Limitations and Edge Cases
Currently there are still lots of implementation that needs to be fixed, particularly the following:
- **Noisy neighbor disturbance + RSS increasing**: In some cases while running heavy background tasks (Running UETS_COLD OFMR backtest which on average takes up 5GB ram, or running Docker to check for CI/CD compilation) causes the strategy to backlog and increase to 1-5ms. Common pattern also includes prolonged running time 24/7 causes noticeable shift in memory which may signal memory leak or heavy caching (In AWS t8g.micro, within a three day period RAM usage surged from 43% to ~50-60% range (captured using VPS deploy scripts)).
   - **Current mitigation:** is to reduce the memory footprint of research workloads wherever possible. For example, selected UETS_COLD pipelines use disk-backed processing through Polars' sink_parquet, reducing the amount of intermediate data that must remain resident in memory. This does not eliminate memory pressure: some feature engineering and computation stages still require substantial in-memory working sets.
   - Possible solution:
        - Cgroups: Resource limits and accounting for CPU and memory usage.
        - CPU affinity (taskset / sched_setaffinity): Restricting workloads to selected CPU cores.
        - CPU isolation (isolcpus): Reducing scheduler interference on designated cores.
        - Hypervisor-based isolation: Separating research and execution workloads into different virtual machines.
        - Process-level resource controls: Applying memory limits and scheduling policies to individual workloads.
        - These are potential improvements rather than claims about the current implementation. The priority is to make live execution less sensitive to unrelated background workloads while retaining practical resource utilization.
- **UETS_DB Daily-Partition Rollover at UTC 00:00**  
  UETS preopens the next UTC RocksDB partition and swaps handles at midnight.
  This isolates daily data for backup/export while keeping the strategy hot path
  detached from database opening and closing.

  ```text
  23:59:00 UTC
      |
      | RollingDb::tick(now)
      v
  PREOPEN TOMORROW
      |
      | create tomorrow/<kind>/<instance>
      | open tomorrow RocksDB handle
      v
  tomorrow partition ready
      |
      | live writes remain on today's handle
      v
  00:00:00 UTC
      |
      | RollingDb::tick(now)
      v
  ROLLOVER
      |
      +--> carry portfolio state forward
      +--> flush today's handle
      +--> replace current handle with tomorrow
      +--> drop today's final handle
      |
      v
  today closed / tomorrow current
  ```

  Edge-case controls:
  - A rollover failure keeps today's handle current and retries after five
    seconds; writes continue in the existing partition.
  - A portfolio rollover carries state forward before swapping; otherwise the
    swap is not completed.
  - A backward clock step keeps the current partition and never rolls backward.
  - `db seal-days` seals only completed days with closed RocksDB handles.
  - Archive scripts refuse active/locked databases and preserve recent sealed
    partitions needed for worker recovery.

  Remaining risks:
  - A power failure may lose the latest unflushed writes.
  - A write arriving before the observed midnight swap may belong to the old UTC
    partition.
  - Recovery is only as complete as the latest persisted portfolio/recovery
    snapshot.

## Read next

- [Execution modes, strategy parity, and playback](./design_2.md)
- [Unix sockets, capture, and performance design](./design_3.md)
- [UETS implementation notes (legacy reference)](../legacy/uets.md)
