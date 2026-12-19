//! A bounded lock-free multi-producer/multi-consumer queue.
//!
//! Used for the telemetry hand-off from the hot path to the telemetry writer
//! thread: the producer only performs atomic operations and never waits on a
//! lock, a thread wake-up or the disk. It is the bounded MPMC ring buffer
//! described by Dmitry Vyukov, implemented with `std::sync::atomic` only (no
//! external dependency). Each slot carries its own sequence counter, so
//! producers and consumers claim positions with a CAS loop and never take a
//! mutex.
//!
//! `try_push` fails with the value when the ring is full and `try_pop` returns
//! `None` when it is empty; neither call blocks.

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Pads the producer and consumer positions onto separate cache lines.
#[repr(align(64))]
struct CachePadded<T>(T);

struct Slot<T> {
    sequence: AtomicUsize,
    value: UnsafeCell<MaybeUninit<T>>,
}

/// Bounded lock-free FIFO queue. Capacity must be a power of two.
pub struct LockFreeQueue<T> {
    buffer: Box<[Slot<T>]>,
    mask: usize,
    head: CachePadded<AtomicUsize>,
    tail: CachePadded<AtomicUsize>,
}

// The queue moves `T` values between threads; it does not share references to
// them. Sending `T` across threads is therefore enough for both auto traits.
unsafe impl<T: Send> Send for LockFreeQueue<T> {}
unsafe impl<T: Send> Sync for LockFreeQueue<T> {}

impl<T> LockFreeQueue<T> {
    /// Create a queue that holds `capacity` values. `capacity` must be a
    /// non-zero power of two.
    pub fn new(capacity: usize) -> Self {
        assert!(
            capacity > 0 && capacity.is_power_of_two(),
            "lock-free queue capacity must be a non-zero power of two"
        );
        let buffer = (0..capacity)
            .map(|index| Slot {
                sequence: AtomicUsize::new(index),
                value: UnsafeCell::new(MaybeUninit::uninit()),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            buffer,
            mask: capacity - 1,
            head: CachePadded(AtomicUsize::new(0)),
            tail: CachePadded(AtomicUsize::new(0)),
        }
    }

    pub fn capacity(&self) -> usize {
        self.buffer.len()
    }

    /// Push one value without blocking. On a full queue the value is returned
    /// in `Err` so the caller can count or drop it.
    pub fn try_push(&self, value: T) -> Result<(), T> {
        let mut pos = self.tail.0.load(Ordering::Relaxed);
        loop {
            let slot = &self.buffer[pos & self.mask];
            let sequence = slot.sequence.load(Ordering::Acquire);
            let diff = sequence.wrapping_sub(pos) as isize;
            if diff == 0 {
                match self.tail.0.compare_exchange_weak(
                    pos,
                    pos.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // The slot is ours until the release-store below
                        // publishes it, so no other thread touches `value`.
                        unsafe {
                            (*slot.value.get()).write(value);
                        }
                        slot.sequence.store(pos.wrapping_add(1), Ordering::Release);
                        return Ok(());
                    }
                    Err(current) => pos = current,
                }
            } else if diff < 0 {
                // The slot still holds the value from one full lap ago.
                return Err(value);
            } else {
                pos = self.tail.0.load(Ordering::Relaxed);
            }
        }
    }

    /// Pop the oldest value without blocking.
    pub fn try_pop(&self) -> Option<T> {
        let mut pos = self.head.0.load(Ordering::Relaxed);
        loop {
            let slot = &self.buffer[pos & self.mask];
            let sequence = slot.sequence.load(Ordering::Acquire);
            let diff = sequence.wrapping_sub(pos.wrapping_add(1)) as isize;
            if diff == 0 {
                match self.head.0.compare_exchange_weak(
                    pos,
                    pos.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // The acquire-load above and the claim make this slot
                        // exclusively readable until the release-store below.
                        let value = unsafe { (*slot.value.get()).assume_init_read() };
                        slot.sequence
                            .store(pos.wrapping_add(self.mask).wrapping_add(1), Ordering::Release);
                        return Some(value);
                    }
                    Err(current) => pos = current,
                }
            } else if diff < 0 {
                return None;
            } else {
                pos = self.head.0.load(Ordering::Relaxed);
            }
        }
    }
}

impl<T> Drop for LockFreeQueue<T> {
    fn drop(&mut self) {
        while self.try_pop().is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn fifo_order_and_wraparound() {
        let queue = LockFreeQueue::new(4);
        assert_eq!(queue.capacity(), 4);
        assert!(queue.try_pop().is_none());
        for round in 0..10u64 {
            for i in 0..4u64 {
                assert!(queue.try_push(round * 10 + i).is_ok());
            }
            assert_eq!(queue.try_push(999), Err(999), "full queue returns the value");
            for i in 0..4u64 {
                assert_eq!(queue.try_pop(), Some(round * 10 + i));
            }
        }
        assert!(queue.try_pop().is_none());
    }

    #[test]
    fn pop_frees_a_full_queue_slot() {
        let queue = LockFreeQueue::new(2);
        queue.try_push(1).unwrap();
        queue.try_push(2).unwrap();
        assert_eq!(queue.try_push(3), Err(3));
        assert_eq!(queue.try_pop(), Some(1));
        queue.try_push(3).unwrap();
        assert_eq!(queue.try_pop(), Some(2));
        assert_eq!(queue.try_pop(), Some(3));
    }

    #[test]
    fn drop_drains_remaining_values() {
        struct Counted(Arc<AtomicUsize>);
        impl Drop for Counted {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let dropped = Arc::new(AtomicUsize::new(0));
        let queue = LockFreeQueue::new(4);
        for _ in 0..3 {
            assert!(queue.try_push(Counted(Arc::clone(&dropped))).is_ok());
        }
        drop(queue);
        assert_eq!(dropped.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn concurrent_producers_and_consumer_keep_every_value_once() {
        let queue = Arc::new(LockFreeQueue::new(64));
        let per_producer = 2_000usize;
        let producers = 4usize;
        let mut handles = Vec::new();
        for producer in 0..producers {
            let queue = Arc::clone(&queue);
            handles.push(std::thread::spawn(move || {
                for i in 0..per_producer {
                    let value = producer * per_producer + i;
                    let mut pending = Some(value);
                    while let Some(v) = pending {
                        pending = queue.try_push(v).err();
                        if pending.is_some() {
                            std::thread::yield_now();
                        }
                    }
                }
            }));
        }
        let expected = producers * per_producer;
        let mut seen = vec![0usize; expected];
        let mut received = 0usize;
        while received < expected {
            if let Some(value) = queue.try_pop() {
                seen[value] += 1;
                received += 1;
            } else {
                std::thread::yield_now();
            }
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert!(seen.iter().all(|&count| count == 1), "each value arrives once");
        assert!(queue.try_pop().is_none());
    }
}
