# Table of Contents

## 1. System Architecture and Codebase Responsibilities
- [1.1. The Two Execution Domains: Cold vs Hot](#two-execution-domains)
- [1.2. Repository Structure and Responsibilities](#two-execution-domains)
- [1.3. Supporting Tools and Shared Components](#more-about-uets-tools)

## 2. UETS_HOT: Runtime Architecture
- [2.1. End-to-End Execution Flow](#uets-hot-runtime-architecture)
- [2.2. Market Data Ingestion and Capture](#market-data-ingestion-and-capture)
- [2.3. Event Ordering and Reordering](#event-ordering-and-reordering)
- [2.4. Orderbook Reconstruction and Canonical Events](#orderbook-reconstruction-and-canonical-events)
- [2.5. Unix Domain Socket (UDS) Fan-out](#uds-fan-out)

## 3. Strategy Execution Pipeline
- [3.1. Strategy Lifecycle and Process Management](#strategy-lifecycle-and-process-management)
- [3.2. Strategy Worker Architecture](#strategy-worker-architecture)
- [3.3. Feature Computation and State Management](#feature-computation-and-state-management)
- [3.4. Strategy Evaluation and Decision Generation](#strategy-evaluation-and-decision-generation)
- [3.5. Execution Policy and Risk Constraints](#execution-policy-and-risk-constraints)
- [3.6. Order Execution and Portfolio Updates](#order-execution-and-portfolio-updates)

## 4. Concurrency and Persistence Architecture
- [4.1. Telemetry Collection and Atomic Counters](#telemetry-collection-and-atomic-counters)
- [4.2. Lock-Free MPMC Telemetry Queue](#lock-free-mpmc-telemetry-queue)
- [4.3. Asynchronous Telemetry Persistence](#asynchronous-telemetry-persistence)
- [4.4. Trade and Portfolio Persistence](#trade-and-portfolio-persistence)
- [4.5. Database Isolation and Synchronization Boundaries](#database-isolation-and-synchronization-boundaries)

## 5. Engineering Decisions and Trade-offs
- [5.1. Why Separate Strategies into Processes?](#why-separate-strategies-into-processes)
- [5.2. Why Use UDS for Inter-Process Communication?](#why-separate-strategies-into-processes)
- [5.3. Why Use Fixed-Capacity Buffers?](#why-use-fixed-capacity-buffers)
- [5.4. Mutex-Based Synchronization vs Lock-Free Structures](#why-use-fixed-capacity-buffers)
- [5.5. Memory Efficiency vs Execution Flexibility](#memory-efficiency-vs-execution-flexibility)
- [5.6. Feature/Strategy Separation and Point-in-Time Alignment](#memory-efficiency-vs-execution-flexibility)

## 6. System Limitations and Future Improvements
- [6.1. Background Workload Interference and Latency Degradation](#background-workload-interference-and-latency-degradation)
- [6.2. Memory Growth and Long-Running Runtime Stability](#background-workload-interference-and-latency-degradation)
- [6.3. Resource Isolation and CPU Scheduling](#resource-isolation-and-cpu-scheduling)
- [6.4. RocksDB Daily Partition Rollover](#rocksdb-daily-partition-rollover)
- [6.5. Persistence and Recovery Edge Cases](#persistence-and-recovery-edge-cases)

## 7. Further Reading
- [7.1. Execution Modes, Strategy Parity, and Playback](./design_2.md)
- [7.2. Unix Sockets, Capture, and Performance Design](./design_3.md)
- [7.3. Legacy Implementation Notes](../legacy/uets.md)

# System Architecture 1: Core Understanding of each Codebase's Responsibilities
This page explains the repository's main architectural boundary: Python
research/backtesting and the Rust live runtime are separate execution domains.
It also describes where memory controls and point-in-time feature alignment
exist, and where those guarantees are specific to one pipeline rather than
universal.

<a id="two-execution-domains"></a>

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

<a id="more-about-uets-tools"></a>

## More About UETS Tools

| Component | Responsibility | Further reading |
|---|---|---|
| `lob_builder` | Replays L2 snapshots and updates into full-depth books, validates sequence continuity, and can write checkpoints. The B-tree and hash-map variants make different performance/order-maintenance tradeoffs; neither makes the entire historical replay O(1). | [`lob_builder/README.md`](../../uets_tools/pipelines/lob_builder/README.md), [`lob_builder/DOCS.md`](../../uets_tools/pipelines/lob_builder/DOCS.md) |
| `event_merger` | Merges independently arriving trade and book events into a deterministic canonical event stream, maintains as-of book state, and exposes matched timeframe reconstruction. | [`event_merger/README.md`](../../uets_tools/pipelines/event_merger/README.md) |
| CryptoL2 ingestion | Acquires and organizes historical provider data for downstream reconstruction and research. | [`CryptoL2/main.py`](../../uets_tools/pipelines/ingestion/CryptoL2/main.py), [historical ingestion notes](../legacy/ingestion.md) |
| `uets_trades` | Provides playback/evaluation and execution/accounting components; see its documented mode boundaries rather than assuming it is identical to every hot-worker simulation path. | [`uets_trades/README.md`](../../uets_tools/pipelines/uets_trades/README.md) |


<a id="uets-hot-runtime-architecture"></a>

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
<a id="memory-efficiency-vs-execution-flexibility"></a>

The main objective of `UETS_HOT` is to optimize memory usage and latency. However, some performance was deliberately traded for flexibility and universality. For example, the market data → strategy → decision pipeline could have been much simpler, but I separated `feature.rs` from `strategy.rs` to segregate the tasks and ensure there was no lookahead bias (Shifting the features before measure in strategy).

The initial OFMR implementation used approximately 14.55MB of RAM with measured RTT (SODOM only) around 0.08ms. These figures have changed as runtime has evolved to support more strategies and a more unified, universal system, explained more in engineering journal.


<a id="market-data-ingestion-and-capture"></a>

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
<a id="event-ordering-and-reordering"></a>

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

<a id="orderbook-reconstruction-and-canonical-events"></a>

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

<a id="uds-fan-out"></a>

We specifically wrapped this using 4-byte little-endian length prefix in `socket.rs`. The capture side fan-out uses this: `std::sync::mpsc::sync_channel::<Vec<u8>>(4096)`. It attempts a non-blocking try_send in which a full/disconnected queues stops capturing rather than silently dropping a row. Using this, we protect data window integrity.

Hence, what we now have is aunified websocket stream that all strategies use.

<a id="strategy-lifecycle-and-process-management"></a>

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

<a id="strategy-worker-architecture"></a>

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
<a id="feature-computation-and-state-management"></a>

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

<a id="strategy-evaluation-and-decision-generation"></a>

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

`<a id="execution-policy-and-risk-constraints"></a>

Worker.rs` and `policy.rs` checks for entry eligiblity based on the following.
- Model inputs are complete.
- Position is compatible: no opposite-side position.
- Concurrent position count is below the configured maximum.
- Hourly trade count is below the configured maximum.
- Equity and leverage provide available notional.
- Computed quantity meets minimum order size.
The trade-cap/concurrency guard ultimately calls `can_open_position()`. If rejected, no order reaches `OrderExecutor`.

`<a id="order-execution-and-portfolio-updates"></a>

OrderExecutor` then converts the decision into an order inside of `worker/executor.rs` by mapping `EnterLong` to buy market order, `EnterShort` to sell market order, `Exit` to opposite-side market order and `Hold` to no order.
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

<a id="concurrency-and-persistence-architecture"></a>

# Concurrent Telemetry and Persistence

Throughout UETS, only the following are run concurrently.
- Hot Path Strategy (As explained earlier): UDS communication only, no mutex or buffers used
- uets_db: Managed using mutex.
- Telemetry: Managed using MPMC.

The telemetry collection path is designed to minimize synchronization overhead in strategy execution. Atomic counters and latency histograms collect observability data without mutexes or database operations, while a dedicated writer thread handles telemetry persistence. The RocksDB persistence layer and trade-data path still use mutexes and normal synchronization methods. 

```text
strategy row processing
  → atomic telemetry counters and latency histograms
  → off-hot-path supervisor snapshots (once per second)
  → bounded MPMC ring buffer
  → dedicated telemetry writer thread
  → RocksDB
```

We separated collection from saving so that the strategy execution does not need to wait for telemetry snapshots to be persisted. Database writes, partition rollover, and flushing are handled independently by the telemetry writer.

## Lock-Free Telemetry Collection

The strategy worker updates atomic counters and latency measurements directly during execution:

```rust
count.fetch_add(1, Ordering::Relaxed);
sum_ns.fetch_add(ns, Ordering::Relaxed);
bucket.fetch_add(1, Ordering::Relaxed);
```

These operations collect observability data without acquiring a mutex. `Ordering::Relaxed` is sufficient for these counters because they are used for monitoring rather than synchronizing execution state.

The hot path performs no telemetry-related:
- RocksDB calls or disk writes.
- Mutex acquisition.
- Percentile sorting or histogram aggregation.
- Queue waiting.
- Dynamic allocation for telemetry snapshots.

The off-hot-path supervisor periodically reads the atomic counters and constructs a telemetry snapshot. Percentile calculations and other aggregation work are also deferred outside strategy execution.

## Bounded MPMC Telemetry Queue

The supervisor hands telemetry snapshots to a dedicated writer through a bounded, mutex-free MPMC ring buffer, implemented in `uets_hot/executor/core/telemetry/queue.rs`.

The queue is based on Vyukov's bounded MPMC algorithm and uses:
- Per-slot atomic sequence numbers to track slot availability.
- Atomic head and tail positions for producer and consumer coordination.
- Compare-and-swap (CAS) operations to reserve queue positions.
- Acquire/Release memory ordering to coordinate payload publication and consumption.
- `UnsafeCell<MaybeUninit<T>>` for storing values without per-operation allocation.
- Cache-line alignment to reduce false sharing between producer and consumer positions.

We fixed the capacity at **256 records** to avoid unbounded queue growth.

The supervisor uses `try_push()` to submit each snapshot:
- **Queue available:** the record is inserted.
- **Queue full:** the newest snapshot is dropped.
- **No blocking:** the supervisor does not wait for the writer to finish a database operation.

The queue's CAS loops may retry under contention, but its operations do not acquire a mutex or wait for the writer thread to complete persistence.

## Asynchronous Telemetry Persistence

A dedicated thread, named `uets-telemetry`, owns the telemetry RocksDB handle and consumes records from the MPMC queue.

Its responsibilities include:

1. Draining available telemetry records using `try_pop()`.
2. Writing records through `RollingDb`.
3. Checking and handling UTC daily database partition rollover.
4. Pre-opening the next daily partition.
5. Flushing RocksDB during shutdown.
6. Retrying partition rollover after failures while keeping the current database handle available.

When the queue is empty, the writer uses a short idle polling interval rather than requiring the supervisor to wait for it.

RocksDB's internal synchronization, disk I/O, and partition management therefore remain on the dedicated writer thread rather than the strategy execution path.

## Trade and Portfolio Persistence

Executed trades and portfolio updates follow a separate persistence path:

```text
LiveDb → UetsDb → RocksDB
```

Unlike telemetry snapshots, these records are not routed through the MPMC telemetry queue. Each strategy worker writes to its own RocksDB instance through `RollingDb` handles protected by mutexes.

This provides several boundaries:
- Multiple strategy workers can persist data through separate database instances.
- One worker's database operations do not require another worker to use the same database handle.
- A worker may still wait for its own mutex or disk I/O during trade and portfolio persistence.
- Trade persistence is not made asynchronous merely by the telemetry queue.

Telemetry persistence is henceforth isolated from strategy execution, but trade and portfolio persistence retain their own synchronization and potential blocking costs.

## Database Isolation and Synchronization Boundaries

The overall architecture separates collection, handoff, and persistence:

```text
STRATEGY EXECUTION
  Atomic counters and latency histograms
              │
              ▼
OFF-HOT-PATH SUPERVISOR
  Periodic telemetry snapshot
              │
              ▼
BOUNDED MPMC RING BUFFER
  Mutex-free producer/consumer handoff
              │
              ▼
DEDICATED TELEMETRY WRITER
  RocksDB writes, UTC rollover, flushing
              │
              ▼
           ROCKSDB
```

Trade and portfolio persistence remain separate and use mutex-protected `RollingDb` handles on their respective worker paths.

The design uses atomic operations where low-overhead telemetry collection matters, a bounded MPMC queue for asynchronous handoff, and conventional synchronization where database and persistence state requires it.

So our objective is not to eliminate mutexes throughout UETS. It is to keep variable-latency telemetry persistence away from strategy execution while retaining straightforward synchronization for database operations that still require it.

## Engineering Decisions and Trade-offs

Originally, we wanted to experiment with an MPMC queue directly in the strategy hot path to reduce synchronization overhead and see whether it could potentially improve processing latency. However, instead of integrating it directly into strategy execution, I first implemented it inside the telemetry pipeline to observe its behaviour under concurrent workloads.

The MPMC queue might not be the best synchronization mechanism for the broader execution architecture. The MPMC approach works well when managing a small number of strategies, but when running many strategies concurrently, coordinating multiple producers and consumers introduces additional complexity, particularly in maintaining predictable memory usage and deterministic processing order.

Our priority is still to minimize memory consumption per strategy, particularly to ensure that P99 resource usage stays within our allocated RAM. If aggregate memory demand exceeds available RAM, the operating system may trigger an OOM condition, potentially terminating strategy processes and disrupting execution. Our `deploy/` scripts ensure that SODOM restarts after unexpected OOM-related terminations, but this is still something we must avoid as much as possible.

For that reason, we continue to use mutex-protected queues in the strategy hot path and mutex-protected RocksDB handles. We only use MPMC for telemetry, where even if the queue fails or drops telemetry records, it does not directly compromise strategy execution. We treat the MPMC implementation as an experiment in alternative systems design rather than a synchronization mechanism that must be adopted throughout UETS.

<a id="engineering-decisions-and-trade-offs"></a>

# Practical Reasoning for Design Choices
<a id="why-separate-strategies-into-processes"></a>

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

<a id="why-use-fixed-capacity-buffers"></a>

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
   synchronized channels where correctness and persistence is more important.

   Fixed-size structures limit memory and prevent unbounded backlogs.
   They do not remove lock or channel synchronization costs.

<a id="system-limitations-and-future-improvements"></a>

# System Limitations and Edge Cases
Currently there are still lots of implementation that needs to be fixed, particularly the following:
<a id="background-workload-interference-and-latency-degradation"></a>

- **Noisy neighbor disturbance + RSS increasing**: In some cases while running heavy background tasks (Running UETS_COLD OFMR backtest which on average takes up 5GB ram, or running Docker to check for CI/CD compilation) causes the strategy to backlog and increase to 1-5ms. Common pattern also includes prolonged running time 24/7 causes noticeable shift in memory which may signal memory leak or heavy caching (In AWS t8g.micro, within a three day period RAM usage surged from 43% to ~50-60% range (captured using VPS deploy scripts)).
   - **Current mitigation:** is to reduce the memory footprint of research workloads wherever possible. For example, selected UETS_COLD pipelines use disk-backed processing through Polars' sink_parquet, reducing the amount of intermediate data that must remain resident in memory. This does not eliminate memory pressure: some feature engineering and computation stages still require substantial in-memory working sets.
<a id="resource-isolation-and-cpu-scheduling"></a>

   - Possible solution:
        - Cgroups: Resource limits and accounting for CPU and memory usage.
        - CPU affinity (taskset / sched_setaffinity): Restricting workloads to selected CPU cores.
        - CPU isolation (isolcpus): Reducing scheduler interference on designated cores.
        - Hypervisor-based isolation: Separating research and execution workloads into different virtual machines.
        - Process-level resource controls: Applying memory limits and scheduling policies to individual workloads.
        - These are potential improvements rather than claims about the current implementation. The priority is to make live execution less sensitive to unrelated background workloads while retaining practical resource utilization.
<a id="rocksdb-daily-partition-rollover"></a>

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

<a id="persistence-and-recovery-edge-cases"></a>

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

<a id="further-reading"></a>

## Read next

- [Execution modes, strategy parity, and playback](./design_2.md)
- [Unix sockets, capture, and performance design](./design_3.md)
- [UETS implementation notes (legacy reference)](../legacy/uets.md)
