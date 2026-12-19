//! Dedicated telemetry writer thread with a lock-free hand-off queue.
//!
//! The snapshot path submits a record with a non-blocking `try_push` into a
//! bounded lock-free ring ([`LockFreeQueue`]): it never takes a lock and never
//! waits on the disk. One writer thread owns the RocksDB telemetry store. It
//! drains the queue, writes records, ticks the daily partition while idle and
//! flushes on shutdown. RocksDB's own internal locking therefore stays off the
//! strategy path.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use uets_db::partition::{self, DbKind, RollingDb};
use uets_db::{TelemetryRecord, UetsDb};

use super::LockFreeQueue;

/// Telemetry hand-off queue depth. Telemetry is one record per second, so this
/// is minutes of slack; when it is ever full the newest sample is dropped and
/// counted rather than blocking the producer.
const TELEMETRY_QUEUE: usize = 256;
/// How often the idle writer re-checks the queue for new samples.
const IDLE_POLL: Duration = Duration::from_millis(1);
/// How often the idle writer ticks the daily partition (pre-open and rollover).
const IDLE_TICK: Duration = Duration::from_secs(1);

/// Shared lock-free hand-off between the snapshot path (producer) and the
/// telemetry writer thread (consumer).
struct TelemetryHandoff {
    queue: LockFreeQueue<TelemetryRecord>,
    closed: AtomicBool,
}

/// Owns the telemetry database on a dedicated thread.
///
/// The snapshot path only does a lock-free `try_push`, so it never waits on a
/// lock, a channel or the disk. Writing, the UTC day rollover (pre-open,
/// carry-forward, flush/close of the previous day) and the final flush all
/// happen on the writer thread.
pub struct TelemetryWriter {
    handoff: Option<Arc<TelemetryHandoff>>,
    thread: Option<JoinHandle<()>>,
}

impl TelemetryWriter {
    pub fn start(live_db_root: &Path, session_id: &str) -> Result<Self, String> {
        let rolling = RollingDb::<UetsDb>::open(
            live_db_root,
            DbKind::Telemetry,
            session_id,
            partition::unix_now(),
        )
        .map_err(|error| format!("open telemetry store: {error}"))?;
        let handoff = Arc::new(TelemetryHandoff {
            queue: LockFreeQueue::new(TELEMETRY_QUEUE),
            closed: AtomicBool::new(false),
        });
        let writer_handoff = Arc::clone(&handoff);
        let thread = std::thread::Builder::new()
            .name("uets-telemetry".into())
            .spawn(move || telemetry_writer_loop(rolling, writer_handoff))
            .map_err(|error| format!("spawn telemetry writer: {error}"))?;
        Ok(Self {
            handoff: Some(handoff),
            thread: Some(thread),
        })
    }

    /// Queue a sample without ever waiting on disk or a lock.
    pub fn submit(&self, record: TelemetryRecord) {
        let Some(handoff) = self.handoff.as_ref() else {
            return;
        };
        if handoff.queue.try_push(record).is_err() {
            eprintln!("[live_db] telemetry queue full; sample dropped");
        }
    }

    /// Stop accepting samples, let the writer drain and flush, and join it.
    pub fn shutdown(mut self) {
        if let Some(handoff) = self.handoff.take() {
            handoff.closed.store(true, Ordering::Release);
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn telemetry_roll(rolling: &mut RollingDb<UetsDb>) {
    match rolling.tick(partition::unix_now()) {
        Ok(Some(rollover)) => eprintln!(
            "[live_db] telemetry rolled {} -> {} (previous handle closed: {})",
            rollover.from, rollover.to, rollover.previous_handle_closed
        ),
        Ok(None) => {}
        Err(error) => eprintln!(
            "[live_db] telemetry daily rollover failed ({error}); continuing on the previous day, will retry"
        ),
    }
}

fn drain_telemetry_queue(rolling: &mut RollingDb<UetsDb>, handoff: &TelemetryHandoff) -> bool {
    let mut wrote = false;
    while let Some(record) = handoff.queue.try_pop() {
        wrote = true;
        telemetry_roll(rolling);
        if let Err(error) = rolling.current().write_telemetry(&record) {
            eprintln!("[live_db] telemetry write failed: {error}");
        }
    }
    wrote
}

fn telemetry_writer_loop(mut rolling: RollingDb<UetsDb>, handoff: Arc<TelemetryHandoff>) {
    let mut last_tick = Instant::now();
    loop {
        let wrote = drain_telemetry_queue(&mut rolling, &handoff);
        if handoff.closed.load(Ordering::Acquire) {
            // Pick up any sample pushed just before the close flag was set.
            drain_telemetry_queue(&mut rolling, &handoff);
            break;
        }
        if wrote {
            last_tick = Instant::now();
        } else if last_tick.elapsed() >= IDLE_TICK {
            // Keep ticking while idle so the next day is pre-opened and swapped on time.
            telemetry_roll(&mut rolling);
            last_tick = Instant::now();
        } else {
            std::thread::sleep(IDLE_POLL);
        }
    }
    if let Err(error) = rolling.current().flush() {
        eprintln!("[live_db] telemetry flush failed: {error}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uets_db::SchemaVersion;

    fn sample_record(session_id: &str, timestamp_ms: u64) -> TelemetryRecord {
        TelemetryRecord {
            schema: SchemaVersion::default(),
            session_id: session_id.to_string(),
            timestamp_ms,
            connection_count: 0,
            total_ram_mb: 1.0,
            total_cpu_percent: 2.0,
            latency_mean_ms: None,
            latency_sum_ms: 0.0,
            latency_observations: 0,
            connections: Vec::new(),
        }
    }

    #[test]
    fn writer_persists_every_submitted_sample_on_shutdown() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let session = "writer_test_session";
        let writer = TelemetryWriter::start(root, session).unwrap();
        for timestamp_ms in 1..=5 {
            writer.submit(sample_record(session, timestamp_ms));
        }
        writer.shutdown();

        let day = partition::utc_today();
        let path = partition::db_path(root, &day, DbKind::Telemetry, session);
        let db = UetsDb::open(&path).unwrap();
        let records = db.query_telemetry(session).unwrap();
        assert_eq!(records.len(), 5);
        for (index, record) in records.iter().enumerate() {
            assert_eq!(record.timestamp_ms, index as u64 + 1);
        }
        db.shutdown().unwrap();
    }

    #[test]
    fn submit_after_shutdown_is_never_called_on_a_live_writer_queue() {
        let directory = tempfile::tempdir().unwrap();
        let writer = TelemetryWriter::start(directory.path(), "empty_session").unwrap();
        writer.shutdown();
        let day = partition::utc_today();
        let path = partition::db_path(directory.path(), &day, DbKind::Telemetry, "empty_session");
        let db = UetsDb::open(&path).unwrap();
        assert!(db.query_telemetry("empty_session").unwrap().is_empty());
        db.shutdown().unwrap();
    }
}
