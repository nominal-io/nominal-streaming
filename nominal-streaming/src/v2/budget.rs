//! Global byte budget with RAII permits and blocking backpressure.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use parking_lot::Condvar;
use parking_lot::Mutex;

/// A thread-safe pool of bytes bounding in-memory buffering for a stream.
#[derive(Debug)]
pub(crate) struct ByteBudget {
    used: Mutex<usize>,
    condvar: Condvar,
    capacity: usize,
    waiters: AtomicUsize,
    /// Set when [`ByteBudget::try_acquire`] turns a producer away, and cleared whenever bytes
    /// are released, so a non-blocking producer exerts the same stall pressure as a blocked one.
    turned_away: AtomicBool,
}

impl ByteBudget {
    /// Creates a budget of `capacity` bytes. Panics if `capacity == 0`.
    pub(crate) fn new(capacity: usize) -> Arc<Self> {
        assert!(capacity > 0, "ByteBudget capacity must be non-zero");
        Arc::new(Self {
            used: Mutex::new(0),
            condvar: Condvar::new(),
            capacity,
            waiters: AtomicUsize::new(0),
            turned_away: AtomicBool::new(false),
        })
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(crate) fn used_bytes(&self) -> usize {
        *self.used.lock()
    }

    /// Returns whether a producer is currently blocked waiting for budget, or a non-blocking
    /// producer was turned away and no bytes have been released since.
    pub(crate) fn has_pressure(&self) -> bool {
        self.waiters.load(Ordering::Acquire) > 0 || self.turned_away.load(Ordering::Acquire)
    }

    /// Releases `bytes`, clearing non-blocking pressure and waking blocked producers.
    fn release(&self, bytes: usize) {
        let mut used = self.used.lock();
        *used = used.saturating_sub(bytes);
        self.turned_away.store(false, Ordering::Release);
        drop(used);
        self.condvar.notify_all();
    }

    /// Whether reserving `used + bytes` must wait. A request larger than the total capacity is
    /// admitted once the budget is empty, so it can never deadlock.
    fn must_wait(&self, used: usize, bytes: usize) -> bool {
        if bytes <= self.capacity {
            used + bytes > self.capacity
        } else {
            used > 0
        }
    }

    /// Returns whether `bytes` could be reserved right now without blocking, using the same
    /// admission rule as [`Self::try_acquire`].
    pub(crate) fn has_capacity(&self, bytes: usize) -> bool {
        bytes == 0 || !self.must_wait(*self.used.lock(), bytes)
    }

    /// Reserves `bytes` if that is possible right now, without blocking.
    ///
    /// Admission follows [`Self::acquire_blocking_with_wake`]: a request larger than the total
    /// capacity is admitted only into an empty budget. Returns `None` when the caller would
    /// have to wait.
    pub(crate) fn try_acquire(self: &Arc<Self>, bytes: usize) -> Option<BudgetPermit> {
        if bytes > 0 {
            let mut used = self.used.lock();
            if self.must_wait(*used, bytes) {
                self.turned_away.store(true, Ordering::Release);
                return None;
            }
            *used += bytes;
        }
        Some(BudgetPermit {
            budget: Arc::clone(self),
            bytes,
        })
    }

    /// Blocks until `bytes` can be reserved and returns a permit releasing them on drop.
    ///
    /// A request larger than the total capacity waits until the budget is empty, then
    /// proceeds, so it can never deadlock.
    #[cfg(test)]
    pub(crate) fn acquire_blocking(self: &Arc<Self>, bytes: usize) -> BudgetPermit {
        self.acquire_blocking_with_wake(bytes, || {})
    }

    /// Like [`Self::acquire_blocking`], invoking `on_wait` whenever the caller is about to park
    /// on the budget so the owning stream task can wake up and relieve stall pressure.
    pub(crate) fn acquire_blocking_with_wake(
        self: &Arc<Self>,
        bytes: usize,
        on_wait: impl Fn(),
    ) -> BudgetPermit {
        if bytes == 0 {
            return BudgetPermit {
                budget: Arc::clone(self),
                bytes: 0,
            };
        }
        let needs_wait = |used: usize| self.must_wait(used, bytes);
        let mut used = self.used.lock();
        if needs_wait(*used) {
            struct WaiterGuard<'a>(&'a AtomicUsize);
            impl Drop for WaiterGuard<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::AcqRel);
                }
            }
            self.waiters.fetch_add(1, Ordering::AcqRel);
            let _guard = WaiterGuard(&self.waiters);
            while needs_wait(*used) {
                on_wait();
                self.condvar.wait(&mut used);
            }
        }
        *used += bytes;
        drop(used);
        BudgetPermit {
            budget: Arc::clone(self),
            bytes,
        }
    }
}

/// RAII reservation of bytes from a [`ByteBudget`].
#[derive(Debug)]
pub(crate) struct BudgetPermit {
    budget: Arc<ByteBudget>,
    bytes: usize,
}

impl BudgetPermit {
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Absorbs `other` into this permit. Both must come from the same budget.
    pub(crate) fn merge(&mut self, mut other: BudgetPermit) {
        assert!(
            Arc::ptr_eq(&self.budget, &other.budget),
            "cannot merge permits from different budgets"
        );
        self.bytes += other.bytes;
        other.bytes = 0;
    }

    /// Splits off up to `bytes` into a new permit.
    pub(crate) fn split_off(&mut self, bytes: usize) -> BudgetPermit {
        let taken = bytes.min(self.bytes);
        self.bytes -= taken;
        BudgetPermit {
            budget: Arc::clone(&self.budget),
            bytes: taken,
        }
    }

    /// Resizes this permit without blocking; growth may temporarily exceed capacity.
    pub(crate) fn adjust(&mut self, new_bytes: usize) {
        let old = self.bytes;
        if new_bytes > old {
            *self.budget.used.lock() += new_bytes - old;
        } else if new_bytes < old {
            self.budget.release(old - new_bytes);
        }
        self.bytes = new_bytes;
    }
}

impl Drop for BudgetPermit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.budget.release(self.bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use super::*;

    #[test]
    fn acquire_and_release() {
        let budget = ByteBudget::new(100);
        assert_eq!(budget.capacity(), 100);
        let permit = budget.acquire_blocking(40);
        assert_eq!(permit.bytes(), 40);
        assert_eq!(budget.used_bytes(), 40);
        drop(permit);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn zero_byte_acquire_does_not_block() {
        let budget = ByteBudget::new(10);
        let _full = budget.acquire_blocking(10);
        let zero = budget.acquire_blocking(0);
        assert_eq!(zero.bytes(), 0);
        assert_eq!(budget.used_bytes(), 10);
    }

    #[test]
    fn blocked_acquire_woken_by_drop() {
        let budget = ByteBudget::new(10);
        let first = budget.acquire_blocking(8);
        let (tx, rx) = mpsc::channel();
        let b = Arc::clone(&budget);
        let handle = thread::spawn(move || {
            let permit = b.acquire_blocking(5);
            tx.send(permit.bytes()).unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());
        drop(first);
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 5);
        handle.join().unwrap();
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn oversized_acquire_waits_for_empty() {
        let budget = ByteBudget::new(10);
        let first = budget.acquire_blocking(3);
        let (tx, rx) = mpsc::channel();
        let b = Arc::clone(&budget);
        let handle = thread::spawn(move || {
            let permit = b.acquire_blocking(50);
            tx.send(permit.bytes()).unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());
        drop(first);
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 50);
        handle.join().unwrap();
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn oversized_acquire_on_empty_succeeds() {
        let budget = ByteBudget::new(10);
        let permit = budget.acquire_blocking(100);
        assert_eq!(budget.used_bytes(), 100);
        drop(permit);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn try_acquire_never_blocks_and_matches_blocking_admission() {
        let budget = ByteBudget::new(10);
        assert!(budget.has_capacity(10));
        let first = budget.try_acquire(8).expect("fits in an empty budget");
        assert_eq!(budget.used_bytes(), 8);

        // Full for this size: returns immediately and reserves nothing.
        assert!(!budget.has_capacity(5));
        assert!(budget.try_acquire(5).is_none());
        assert_eq!(budget.used_bytes(), 8);

        // Zero bytes and fitting requests are always admitted.
        assert!(budget.has_capacity(0));
        assert_eq!(budget.try_acquire(0).unwrap().bytes(), 0);
        assert!(budget.has_capacity(2));

        // Oversized requests wait for an empty budget, then go through whole.
        assert!(!budget.has_capacity(50));
        assert!(budget.try_acquire(50).is_none());
        drop(first);
        assert!(budget.has_capacity(50));
        let oversized = budget
            .try_acquire(50)
            .expect("oversized fits an empty budget");
        assert_eq!(budget.used_bytes(), 50);
        assert!(budget.try_acquire(1).is_none());
        drop(oversized);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn turned_away_producer_exerts_pressure_until_bytes_are_released() {
        let budget = ByteBudget::new(10);
        let held = budget.try_acquire(10).unwrap();
        assert!(!budget.has_pressure());
        assert!(budget.try_acquire(1).is_none());
        assert!(
            budget.has_pressure(),
            "a turned-away producer must count as pressure"
        );
        drop(held);
        assert!(
            !budget.has_pressure(),
            "releasing bytes clears the pressure"
        );
    }

    #[test]
    fn merge_combines_permits() {
        let budget = ByteBudget::new(100);
        let mut a = budget.acquire_blocking(10);
        let b = budget.acquire_blocking(20);
        a.merge(b);
        assert_eq!(a.bytes(), 30);
        assert_eq!(budget.used_bytes(), 30);
        drop(a);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn split_off_divides_permit() {
        let budget = ByteBudget::new(100);
        let mut a = budget.acquire_blocking(30);
        let b = a.split_off(10);
        assert_eq!((a.bytes(), b.bytes()), (20, 10));
        assert_eq!(budget.used_bytes(), 30);
        let c = a.split_off(1000);
        assert_eq!((a.bytes(), c.bytes()), (0, 20));
        drop(b);
        assert_eq!(budget.used_bytes(), 20);
        drop(c);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn adjust_up_and_down() {
        let budget = ByteBudget::new(100);
        let mut p = budget.acquire_blocking(10);
        p.adjust(25);
        assert_eq!(p.bytes(), 25);
        assert_eq!(budget.used_bytes(), 25);
        p.adjust(5);
        assert_eq!(p.bytes(), 5);
        assert_eq!(budget.used_bytes(), 5);
        drop(p);
        assert_eq!(budget.used_bytes(), 0);
    }
}
