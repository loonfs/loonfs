//! Permits for one kind of work, the counts of the work that has them or
//! waits for them, and the two pools of permits that content object writes
//! take.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};

/// Receives the running and waiting counts of one set of permits after
/// every change.
pub trait PermitObserver: Send + Sync {
    fn report(&self, running: usize, waiting: usize);
}

/// The permits for one kind of work, and the count of the work that has
/// them or waits for them.
///
/// Waits are first come, first served.
pub struct Permits {
    permits: Arc<Semaphore>,
    counts: Mutex<PermitCounts>,
    observer: Option<Arc<dyn PermitObserver>>,
}

/// The work that has a permit from a [`Permits`] and the work that waits
/// for one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PermitCounts {
    pub running: usize,
    pub waiting: usize,
}

/// The permits of content object writes, in two pools: one for the engine's
/// own writes and one for uploads.
///
/// The engine's own writes are a fold's, validation's, a merge's, and a
/// direct download's. An upload's write stages a caller's bytes. Uploads
/// have a pool of their own because a streamed upload keeps its permit while
/// it waits for the caller's body, and with one shared pool, uploads waiting
/// for slow callers could leave the engine's writes waiting for them. This
/// value owns both [`Permits`], so one pool can't be passed as both.
#[derive(Debug)]
pub struct WritePermits {
    content_writes: Permits,
    upload_writes: Permits,
}

impl WritePermits {
    /// Creates the pools from the permits of the engine's own content writes
    /// and the permits of uploads.
    pub fn new(content_writes: Permits, upload_writes: Permits) -> Self {
        Self {
            content_writes,
            upload_writes,
        }
    }

    /// Returns the permits of the engine's own content writes, one for each
    /// content object that a fold, validation, a merge, or a direct download
    /// writes.
    pub fn content_writes(&self) -> &Permits {
        &self.content_writes
    }

    /// Returns the permits of uploads, one for each upload that stages a
    /// caller's bytes.
    pub fn upload_writes(&self) -> &Permits {
        &self.upload_writes
    }
}

impl std::fmt::Debug for Permits {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Permits")
            .field("counts", &self.counts())
            .finish_non_exhaustive()
    }
}

impl Permits {
    /// Creates `limit` permits whose counts are reported to `observer`.
    pub fn new(limit: NonZeroUsize, observer: Option<Arc<dyn PermitObserver>>) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(limit.get().min(Semaphore::MAX_PERMITS))),
            counts: Mutex::default(),
            observer,
        }
    }

    /// Waits for a permit. Dropping the future gives up its place.
    pub async fn acquire(&self) -> BudgetPermit<'_> {
        self.update(|counts| counts.waiting += 1);
        let mut permit = BudgetPermit {
            permits: self,
            permit: None,
        };
        let acquired = self
            .permits
            .acquire()
            .await
            .expect("the permits should remain open");
        permit.permit = Some(acquired);
        self.update(|counts| {
            counts.waiting -= 1;
            counts.running += 1;
        });
        permit
    }

    /// Takes a permit if one is free now, and otherwise returns `None`
    /// without waiting.
    pub fn try_acquire(&self) -> Option<BudgetPermit<'_>> {
        let acquired = self.permits.try_acquire().ok()?;
        self.update(|counts| counts.running += 1);
        Some(BudgetPermit {
            permits: self,
            permit: Some(acquired),
        })
    }

    /// Waits for a permit, as [`Self::acquire`] does, and returns it in a
    /// form that keeps these permits alive, so it can outlive the borrow
    /// and be shared.
    pub async fn acquire_owned(self: &Arc<Self>) -> OwnedBudgetPermit {
        self.update(|counts| counts.waiting += 1);
        let mut permit = OwnedBudgetPermit {
            permits: Arc::clone(self),
            permit: None,
        };
        let acquired = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .expect("the permits should remain open");
        permit.permit = Some(acquired);
        self.update(|counts| {
            counts.waiting -= 1;
            counts.running += 1;
        });
        permit
    }

    /// Takes a permit's work out of the counts, as running when it has the
    /// permit and as waiting otherwise, and reports the counts.
    fn release(&self, running: bool) {
        // A drop can run while a panic unwinds, and a second panic then
        // aborts the process, so this recovers a poisoned lock instead of
        // panicking. The critical section only updates two counts.
        let counts = {
            let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
            if running {
                counts.running -= 1;
            } else {
                counts.waiting -= 1;
            }
            *counts
        };
        self.report(counts);
    }

    /// Snapshots the work that has a permit and the work that waits for
    /// one.
    pub fn counts(&self) -> PermitCounts {
        *self
            .counts
            .lock()
            .expect("the permit counts lock should not be poisoned")
    }

    /// Changes the counts, then reports them after the lock is released,
    /// because the observer is caller code. A report that races a
    /// concurrent change repeats until the observer has the current counts.
    fn update(&self, change: impl FnOnce(&mut PermitCounts)) {
        let counts = {
            let mut counts = self
                .counts
                .lock()
                .expect("the permit counts lock should not be poisoned");
            change(&mut counts);
            *counts
        };
        self.report(counts);
    }

    fn report(&self, mut counts: PermitCounts) {
        let Some(observer) = &self.observer else {
            return;
        };
        loop {
            observer.report(counts.running, counts.waiting);
            // `BudgetPermit::drop` reports too, so this read recovers a
            // poisoned lock the way that drop does.
            let now = *self.counts.lock().unwrap_or_else(PoisonError::into_inner);
            if now == counts {
                return;
            }
            counts = now;
        }
    }
}

/// A permit from a [`Permits`], or a place in the queue for one.
/// Dropping it returns the permit or gives up the place.
pub struct BudgetPermit<'a> {
    permits: &'a Permits,
    permit: Option<SemaphorePermit<'a>>,
}

impl Drop for BudgetPermit<'_> {
    fn drop(&mut self) {
        let permit = self.permit.take();
        self.permits.release(permit.is_some());
        // The count falls before the permit returns, so the running count
        // never passes the limit.
        drop(permit);
    }
}

/// A permit from a [`Permits`] that keeps the permits alive, from
/// [`Permits::acquire_owned`], or a place in the queue for one. Dropping it
/// returns the permit, or leaves the queue.
pub struct OwnedBudgetPermit {
    permits: Arc<Permits>,
    permit: Option<OwnedSemaphorePermit>,
}

impl Drop for OwnedBudgetPermit {
    fn drop(&mut self) {
        let permit = self.permit.take();
        self.permits.release(permit.is_some());
        // The count falls before the permit returns, as for a
        // `BudgetPermit`.
        drop(permit);
    }
}
