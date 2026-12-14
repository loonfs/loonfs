//! An async gate for selected object-store operations.

use super::{
    Intercept, InterceptStore, Interceptor, KeyPredicate, OperationContext, OperationSelector,
};
use async_trait::async_trait;
use std::fmt;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::Notify;

type Predicate = dyn for<'a> Fn(&OperationContext<'a>) -> bool + Send + Sync;

/// The gate's arming, its releases and whether an operation parked, which
/// change together under one lock.
#[derive(Debug, Default)]
struct GateState {
    /// Whether every selected operation parks.
    armed: bool,
    /// How many more selected operations park when the gate isn't armed.
    block_next: usize,
    /// The number of the last arming. Each arming takes the next number.
    arming: usize,
    /// The number of the last arming that the test released. An operation
    /// waits until the arming it parked under is released, so a release
    /// before it parks lets it through, and a later arming doesn't park
    /// again an operation that a release woke and that hasn't run yet.
    released: usize,
    /// Whether an operation parked under the last arming.
    blocked: bool,
}

#[derive(Debug, Default)]
struct Gate {
    state: Mutex<GateState>,
    blocked_notify: Notify,
    release_notify: Notify,
}

impl Gate {
    fn lock(&self) -> MutexGuard<'_, GateState> {
        self.state
            .lock()
            .expect("the blocking store's gate lock should not be poisoned")
    }

    async fn park(&self) {
        let arming = {
            let mut state = self.lock();
            if !state.armed {
                let Some(left) = state.block_next.checked_sub(1) else {
                    return;
                };
                state.block_next = left;
            }
            state.blocked = true;
            state.arming
        };
        self.blocked_notify.notify_waiters();
        self.wait_for(&self.release_notify, |state| state.released >= arming)
            .await;
    }

    /// Waits until `done` returns true for the gate's state, rechecking at
    /// each notification of `notify`.
    async fn wait_for(&self, notify: &Notify, done: impl Fn(&GateState) -> bool) {
        loop {
            let mut notified = pin!(notify.notified());
            notified.as_mut().enable();
            if done(&self.lock()) {
                return;
            }
            notified.await;
        }
    }
}

/// Intercepts selected operations with an async gate.
pub struct BlockingInterceptor {
    predicate: Arc<Predicate>,
    gate: Arc<Gate>,
}

impl fmt::Debug for BlockingInterceptor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlockingInterceptor")
            .field("gate", &self.gate)
            .finish_non_exhaustive()
    }
}

/// Parks selected operations until a test releases them.
pub type BlockingStore<S> = InterceptStore<S, BlockingInterceptor>;

impl<S> InterceptStore<S, BlockingInterceptor> {
    /// Selects operations by key predicate and operation selector.
    pub fn new(inner: S, keys: KeyPredicate, operation: OperationSelector) -> Self {
        Self::matching(inner, move |context| {
            keys.matches(context.key()) && operation.matches(context.kind())
        })
    }

    /// Selects operations with an arbitrary operation predicate.
    pub fn matching(
        inner: S,
        predicate: impl for<'a> Fn(&OperationContext<'a>) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self::with_interceptor(
            inner,
            BlockingInterceptor {
                predicate: Arc::new(predicate),
                gate: Arc::new(Gate::default()),
            },
        )
    }

    /// Arms a level-triggered gate. Every matching operation parks until release.
    pub fn arm(&self) {
        let mut state = self.prepare();
        state.armed = true;
    }

    /// Arms a one-shot gate for the next matching operation.
    pub fn block_next(&self) {
        let mut state = self.prepare();
        state.block_next = 1;
    }

    /// Waits until a selected operation has parked.
    pub async fn wait_until_blocked(&self) {
        let gate = &self.interceptor().gate;
        gate.wait_for(&gate.blocked_notify, |state| state.blocked)
            .await;
    }

    /// Releases all parked operations and disarms a level-triggered gate.
    pub fn release(&self) {
        let gate = &self.interceptor().gate;
        {
            let mut state = gate.lock();
            state.armed = false;
            state.released = state.arming;
        }
        gate.release_notify.notify_waiters();
    }

    /// Starts a new arming, and returns the gate's state locked for the
    /// caller to arm.
    fn prepare(&self) -> MutexGuard<'_, GateState> {
        let mut state = self.interceptor().gate.lock();
        state.arming += 1;
        state.blocked = false;
        state
    }
}

#[async_trait]
impl Interceptor for BlockingInterceptor {
    type Guard = ();

    async fn before(&self, context: &OperationContext<'_>) -> (Intercept, ()) {
        if (self.predicate)(context) {
            self.gate.park().await;
        }
        (Intercept::Continue, ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_objectstore::{ObjectStore, PutMode};
    use std::time::Duration;
    use tempfile::tempdir;

    #[tokio::test(start_paused = true)]
    async fn a_parked_operation_waits_for_the_release_however_long_it_takes() {
        let temp_dir = tempdir().expect("tempdir");
        let store = Arc::new(BlockingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            KeyPredicate::exact("parked"),
            OperationSelector::Put,
        ));

        store.block_next();
        let put = tokio::spawn({
            let store = Arc::clone(&store);
            async move {
                store
                    .put(
                        "parked",
                        Bytes::from_static(b"body"),
                        PutMode::CreateIfAbsent,
                    )
                    .await
            }
        });
        store.wait_until_blocked().await;

        tokio::time::advance(Duration::from_secs(3_600)).await;
        assert!(
            !put.is_finished(),
            "the gate must still hold the operation after a long test-side pause"
        );

        store.release();
        put.await
            .expect("join the parked put")
            .expect("the released put succeeds");
    }

    async fn parked_put(store: &BlockingStore<LocalFsStore>, key: &str) {
        store
            .put(key, Bytes::from_static(b"body"), PutMode::CreateIfAbsent)
            .await
            .expect("the put succeeds");
    }

    /// Checks that an operation that a release woke, and that runs only after
    /// the test armed the gate again and another operation parked, neither
    /// parks again nor hides the parked operation from
    /// [`BlockingStore::wait_until_blocked`].
    #[tokio::test(start_paused = true)]
    async fn an_old_waiter_that_runs_after_a_new_operation_parks_hides_nothing() {
        let temp_dir = tempdir().expect("tempdir");
        let store = BlockingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            KeyPredicate::prefix("parked"),
            OperationSelector::Put,
        );
        store.block_next();
        let mut old = pin!(parked_put(&store, "parked-old"));
        assert!(
            futures::poll!(old.as_mut()).is_pending(),
            "the old put parks"
        );
        store.release();
        store.block_next();
        let mut new = pin!(parked_put(&store, "parked-new"));
        assert!(
            futures::poll!(new.as_mut()).is_pending(),
            "the new put parks"
        );

        old.await;
        crate::clock::bounded(Duration::from_secs(3_600), store.wait_until_blocked())
            .await
            .expect("the new put is still parked");
        assert!(futures::poll!(new.as_mut()).is_pending());
        store.release();
        new.await;
    }

    /// Checks that a release before the selected operation parks lets the
    /// operation through, and that the next arming parks the next one.
    #[tokio::test(start_paused = true)]
    async fn a_release_before_the_park_lets_the_operation_through() {
        let temp_dir = tempdir().expect("tempdir");
        let store = BlockingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            KeyPredicate::prefix("parked"),
            OperationSelector::Put,
        );
        store.block_next();
        store.release();
        parked_put(&store, "parked-first").await;
        store.block_next();
        let mut second = pin!(parked_put(&store, "parked-second"));
        let parked = crate::clock::bounded(Duration::from_secs(3_600), async {
            tokio::select! {
                biased;
                () = store.wait_until_blocked() => true,
                () = second.as_mut() => false,
            }
        })
        .await
        .expect("the put parks or finishes");
        assert!(parked, "the next arming parks");
        store.release();
        second.await;
    }
}
