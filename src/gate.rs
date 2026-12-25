//! Bounded admission: work that does not fit is refused at once, so load
//! never turns into unbounded memory or threads.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A budget of units (requests, threads or bytes) shared by all cores.
#[derive(Debug)]
pub struct Gate {
    used: AtomicUsize,
    max: usize,
}

impl Gate {
    /// A gate with `max` units.
    pub fn new(max: usize) -> Arc<Self> {
        Arc::new(Self { used: AtomicUsize::new(0), max })
    }

    /// Takes `n` units, or `None` if they are not free now.
    pub fn take(self: &Arc<Self>, n: usize) -> Option<Held> {
        self.add(n).then(|| Held { gate: Arc::clone(self), n })
    }

    fn add(&self, n: usize) -> bool {
        let mut used = self.used.load(Ordering::Acquire);
        while let Some(total) = used.checked_add(n).filter(|t| *t <= self.max) {
            match self.used.compare_exchange_weak(used, total, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return true,
                Err(now) => used = now,
            }
        }
        false
    }

    /// Units taken now.
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
}

/// Units taken from a [`Gate`], given back on drop.
#[derive(Debug)]
pub struct Held {
    gate: Arc<Gate>,
    n: usize,
}

impl Held {
    /// Takes `n` more units. False if they are not free.
    pub fn grow(&mut self, n: usize) -> bool {
        let ok = self.gate.add(n);
        if ok {
            self.n += n;
        }
        ok
    }

    /// True if `n` more units could be free at some time, because this alone
    /// is not over the limit.
    pub fn may_grow(&self, n: usize) -> bool {
        self.n.checked_add(n).is_some_and(|t| t <= self.gate.max)
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.gate.used.fetch_sub(self.n, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_past_the_limit_and_frees_on_drop() {
        let g = Gate::new(3);
        let mut a = g.take(2).unwrap();
        assert!(g.take(2).is_none());
        assert!(a.grow(1));
        assert!(!a.grow(1) && !a.may_grow(1));
        assert_eq!(g.used(), 3);
        drop(a);
        assert_eq!(g.used(), 0);
    }
}
