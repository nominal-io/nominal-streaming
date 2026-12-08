//! The global byte budget: the backpressure signal of the v2 transport.

use parking_lot::Condvar;
use parking_lot::Mutex;

/// A counting budget in bytes, shared by every stream of a pool.
///
/// It covers encoded chunks from the moment the pool routes them to a stream until they are
/// acknowledged, rejected or dropped: queued for a stream, in flight, or waiting for replay.
/// Points still in the series buffers, and the chunks of the flush being routed, are not
/// counted.
///
/// [`acquire`](Self::acquire) blocks and is called from the batch threads, never from an async
/// task. [`release`](Self::release) never blocks beyond a short critical section, so the stream
/// owner tasks call it directly. The count and the wait share one lock, so a release can't slip
/// between a waiter's check and its wait.
#[derive(Debug)]
pub(crate) struct ByteBudget {
    capacity: usize,
    used: Mutex<usize>,
    freed: Condvar,
}

impl ByteBudget {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            used: Mutex::new(0),
            freed: Condvar::new(),
        }
    }

    /// Takes `bytes` from the budget, blocking the calling thread while they don't fit.
    ///
    /// A request larger than the whole budget is admitted once the budget is empty, so a single
    /// oversized chunk can't block forever.
    pub fn acquire(&self, bytes: usize) {
        let mut used = self.used.lock();
        while *used != 0 && *used + bytes > self.capacity {
            self.freed.wait(&mut used);
        }
        *used += bytes;
    }

    /// Returns `bytes` to the budget and wakes blocked producers.
    pub fn release(&self, bytes: usize) {
        let mut used = self.used.lock();
        debug_assert!(*used >= bytes, "released more bytes than were acquired");
        *used = used.saturating_sub(bytes);
        drop(used);
        self.freed.notify_all();
    }

    /// Bytes currently held.
    pub fn in_use(&self) -> usize {
        *self.used.lock()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use super::*;

    #[test]
    fn acquire_within_capacity_does_not_block() {
        let budget = ByteBudget::new(100);
        budget.acquire(60);
        budget.acquire(40);
        assert_eq!(budget.in_use(), 100);
        budget.release(100);
        assert_eq!(budget.in_use(), 0);
    }

    #[test]
    fn oversized_request_is_admitted_when_empty() {
        let budget = ByteBudget::new(10);
        budget.acquire(1_000);
        assert_eq!(budget.in_use(), 1_000);
    }

    #[test]
    fn acquire_blocks_until_release() {
        let budget = Arc::new(ByteBudget::new(100));
        budget.acquire(80);

        let acquired = Arc::new(AtomicBool::new(false));
        let waiter = thread::spawn({
            let budget = Arc::clone(&budget);
            let acquired = Arc::clone(&acquired);
            move || {
                budget.acquire(50);
                acquired.store(true, Ordering::Release);
            }
        });

        thread::sleep(Duration::from_millis(50));
        assert!(!acquired.load(Ordering::Acquire));

        budget.release(80);
        waiter.join().unwrap();
        assert!(acquired.load(Ordering::Acquire));
        assert_eq!(budget.in_use(), 50);
    }
}
