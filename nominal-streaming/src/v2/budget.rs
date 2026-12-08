//! Global byte budget with RAII permits and blocking backpressure.

use std::sync::Arc;

use parking_lot::Condvar;
use parking_lot::Mutex;

/// A thread-safe pool of bytes shared by all producers of a stream.
#[derive(Debug)]
pub(crate) struct ByteBudget {
    used: Mutex<usize>,
    condvar: Condvar,
    capacity: usize,
}

impl ByteBudget {
    /// Creates a budget of `capacity` bytes. Panics if `capacity == 0`.
    pub(crate) fn new(capacity: usize) -> Arc<Self> {
        assert!(capacity > 0, "ByteBudget capacity must be non-zero");
        Arc::new(Self {
            used: Mutex::new(0),
            condvar: Condvar::new(),
            capacity,
        })
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(crate) fn used_bytes(&self) -> usize {
        *self.used.lock()
    }

    /// Blocks until `bytes` can be reserved and returns a permit releasing them on drop.
    ///
    /// A request larger than the total capacity waits until the budget is empty, then
    /// proceeds, so it can never deadlock.
    pub(crate) fn acquire_blocking(self: &Arc<Self>, bytes: usize) -> BudgetPermit {
        if bytes == 0 {
            return BudgetPermit {
                budget: Arc::clone(self),
                bytes: 0,
            };
        }
        let mut used = self.used.lock();
        if bytes <= self.capacity {
            while *used + bytes > self.capacity {
                self.condvar.wait(&mut used);
            }
        } else {
            while *used > 0 {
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
        if new_bytes == old {
            return;
        }
        {
            let mut used = self.budget.used.lock();
            if new_bytes > old {
                *used += new_bytes - old;
            } else {
                *used = used.saturating_sub(old - new_bytes);
            }
        }
        self.bytes = new_bytes;
        if new_bytes < old {
            self.budget.condvar.notify_all();
        }
    }
}

impl Drop for BudgetPermit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            let mut used = self.budget.used.lock();
            *used = used.saturating_sub(self.bytes);
            drop(used);
            self.budget.condvar.notify_all();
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
