//! Per-session actor queue for serializing concurrent access.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::sync::Mutex;
use tokio::time::Instant;

/// Per-session serialization queue.
pub struct SessionActorQueue {
    slots: Mutex<HashMap<String, Arc<SessionSlot>>>,
    max_queue_depth: usize,
    lock_timeout: Duration,
    idle_ttl: Duration,
    /// Per-session transcript generation. Every gateway write to a session's
    /// transcript, and its deletion, advances it, so a connection holding
    /// history can tell that the transcript changed under it even when the
    /// message count did not. Not subject to idle eviction: dropping an entry
    /// would let a stale holder match again.
    generations: std::sync::Mutex<HashMap<String, u64>>,
    next_generation: AtomicU64,
    #[cfg(test)]
    registration_hook: std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

/// The admission class of one acquire (spec #2984 S4). The single permit
/// per slot is untouched; the class decides only WHO the permit goes to
/// when waiters are queued: [`SessionClass::Interactive`] waiters are
/// admitted ahead of [`SessionClass::Batch`] waiters, with the interactive
/// jump run bounded so a batch waiter is admitted after at most
/// [`MAX_INTERACTIVE_RUN`] consecutive interactive admissions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionClass {
    /// WS/dashboard sessions (the gateway `gw_` keys): admitted ahead of
    /// batch work.
    Interactive,
    /// Everything else (the daemon/cron/API turns): the plain FIFO class.
    Batch,
}

/// The longest run of consecutive interactive admissions a releasing slot
/// serves before one waiting batch waiter is admitted (the starvation
/// bound; the spec's "bounded jumps").
pub const MAX_INTERACTIVE_RUN: u32 = 8;

/// One queued waiter: its admission class, its admitted flag, and the waker
/// of the future waiting on it. All state transitions happen under the
/// owning slot's core lock (lock order everywhere: `core` → `state`).
struct WaitNode {
    class: SessionClass,
    state: std::sync::Mutex<WaitState>,
}

struct WaitState {
    admitted: bool,
    waker: Option<Waker>,
}

impl WaitNode {
    fn new(class: SessionClass) -> Self {
        Self {
            class,
            state: std::sync::Mutex::new(WaitState {
                admitted: false,
                waker: None,
            }),
        }
    }
}

struct SessionSlot {
    /// The slot's single permit and its priority waiter list. The
    /// single-permit invariant (spec #2984 S4: one permit per slot, shared
    /// by every class) lives here: `permit_free == true` implies `waiters`
    /// is empty, because a release always hands the permit straight to the
    /// policy's chosen waiter under this lock.
    core: std::sync::Mutex<SlotCore>,
    last_active: std::sync::Mutex<Instant>,
    pending: AtomicUsize,
}

struct SlotCore {
    permit_free: bool,
    waiters: VecDeque<Arc<WaitNode>>,
    /// Consecutive interactive admissions served since the last batch
    /// admission. Counted on every interactive admission (not only while a
    /// batch waits): a batch that arrives during a long interactive streak
    /// is served at the next release instead of behind eight fresh ones.
    interactive_run: u32,
}

impl SlotCore {
    fn new() -> Self {
        Self {
            permit_free: true,
            waiters: VecDeque::new(),
            interactive_run: 0,
        }
    }
}

/// RAII guard that releases the session permit on drop.
pub struct SessionGuard {
    slot: Arc<SessionSlot>,
    _registration: PendingRegistration,
    /// The session this guard admits. Lets admission-aware helpers (e.g.
    /// `SessionStore::insert_admitted`) verify the caller holds the permit
    /// for the session it is about to mutate.
    session_id: String,
}

impl SessionGuard {
    /// The session id whose admission permit this guard owns.
    pub fn session_id(&self) -> &str {
        &self.session_id
    }
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        // Return the permit, then serve the policy's next waiter (if any)
        // under the same lock — the permit never rests on the slot while a
        // waiter is queued.
        let mut core = self
            .slot
            .core
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        core.permit_free = true;
        admit_next_under_lock(&mut core, &self.slot);
    }
}

struct PendingRegistration {
    slot: Arc<SessionSlot>,
}

impl Drop for PendingRegistration {
    fn drop(&mut self) {
        self.slot.pending.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The future one queued acquire parks on: it resolves when the slot's
/// dispatch marks its node admitted. Dropping it before that — a cancelled
/// waiter — removes the node; dropping it AFTER admission (the window
/// between the waker firing and the next poll, e.g. an `abort()` or a
/// `select!` arm winning) hands the permit back to the slot and re-dispatch
/// it, so an aborted waiter can never take the permit with it.
struct WaitAdmission {
    slot: Arc<SessionSlot>,
    node: Option<Arc<WaitNode>>,
    registration: Option<PendingRegistration>,
    session_id: String,
}

impl Future for WaitAdmission {
    type Output = SessionGuard;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<SessionGuard> {
        let this = self.get_mut();
        let node = this
            .node
            .as_ref()
            .expect("WaitAdmission polled after completion");
        let mut state = node
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.admitted {
            state.admitted = false;
            drop(state);
            let _node = this.node.take().expect("node present");
            let registration = this
                .registration
                .take()
                .expect("registration present until resolve");
            return Poll::Ready(SessionGuard {
                slot: Arc::clone(&this.slot),
                _registration: registration,
                session_id: this.session_id.clone(),
            });
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for WaitAdmission {
    fn drop(&mut self) {
        let Some(node) = self.node.take() else {
            return; // resolved normally: the guard owns the permit
        };
        // This cancelled acquire's registration goes now (pending--): the
        // re-dispatched waiter carries its own.
        drop(self.registration.take());
        let mut core = self
            .slot
            .core
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let queued = core
            .waiters
            .iter()
            .position(|w| Arc::ptr_eq(w, &node))
            .is_some();
        if queued {
            let pos = core
                .waiters
                .iter()
                .position(|w| Arc::ptr_eq(w, &node))
                .expect("position re-read after check");
            core.waiters.remove(pos);
            return;
        }
        // Not queued: either admitted-but-unpolled (the permit is in this
        // node's hands) or fully resolved (unreachable here — the node was
        // taken at resolve). Return the permit and serve the next waiter.
        let was_admitted = node
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .admitted;
        if was_admitted {
            core.permit_free = true;
            admit_next_under_lock(&mut core, &self.slot);
        }
    }
}

/// The admission policy over the slot's queued waiters: the oldest
/// [`SessionClass::Interactive`] waiter, unless the interactive jump run
/// has reached [`MAX_INTERACTIVE_RUN`] while a batch waiter waits — then
/// the oldest batch waiter. FIFO within each class. Serves the chosen
/// waiter (removed from the queue, marked admitted, woken) or leaves the
/// permit resting on the slot when no waiter is queued.
fn admit_next_under_lock(core: &mut SlotCore, slot: &SessionSlot) {
    if core.waiters.is_empty() {
        return;
    }
    let batch_exists = core.waiters.iter().any(|w| w.class == SessionClass::Batch);
    let position = if batch_exists && core.interactive_run >= MAX_INTERACTIVE_RUN {
        core.waiters
            .iter()
            .position(|w| w.class == SessionClass::Batch)
            .unwrap_or(0)
    } else {
        core.waiters
            .iter()
            .position(|w| w.class == SessionClass::Interactive)
            .or_else(|| {
                core.waiters
                    .iter()
                    .position(|w| w.class == SessionClass::Batch)
            })
            .unwrap_or(0)
    };
    let node = core
        .waiters
        .remove(position)
        .expect("the position was read under this same lock");
    match node.class {
        SessionClass::Interactive => {
            core.interactive_run = core.interactive_run.saturating_add(1);
        }
        SessionClass::Batch => core.interactive_run = 0,
    }
    core.permit_free = false;
    if let Ok(mut last) = slot.last_active.lock() {
        *last = Instant::now();
    }
    let waker = {
        let mut state = node
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.admitted = true;
        state.waker.take()
    };
    if let Some(waker) = waker {
        waker.wake();
    }
}

/// Errors from the session queue.
#[derive(Debug)]
pub enum SessionQueueError {
    /// Too many requests queued for this session.
    QueueFull { session_id: String, depth: usize },
    /// Timed out waiting for the session lock.
    Timeout { session_id: String },
}

impl std::fmt::Display for SessionQueueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::QueueFull { session_id, depth } => {
                write!(
                    f,
                    "Session {session_id} queue full ({depth} pending requests)"
                )
            }
            Self::Timeout { session_id } => {
                write!(f, "Timed out waiting for session {session_id}")
            }
        }
    }
}

impl std::error::Error for SessionQueueError {}

/// The per-acquire queue policy: the pending-depth bound and the permit-wait
/// timeout one acquire is subject to. The slot map is shared across every
/// acquire; the policy rides each acquire (spec #2984 S1 — one queue,
/// per-acquire params: the interactive and default surface classes differ in
/// patience, not in slots, and the single-permit-per-slot invariant is
/// untouched).
#[derive(Debug, Clone, Copy)]
pub struct SessionQueueParams {
    /// Pending-request bound this acquire is admitted under (the pre-wait
    /// check against the slot's pending count).
    pub max_queue_depth: usize,
    /// How long this acquire may wait for the slot's permit.
    pub lock_timeout: Duration,
}

impl SessionActorQueue {
    /// Create a new queue with the given limits.
    pub fn new(max_queue_depth: usize, lock_timeout_secs: u64, idle_ttl_secs: u64) -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
            max_queue_depth,
            lock_timeout: Duration::from_secs(lock_timeout_secs),
            idle_ttl: Duration::from_secs(idle_ttl_secs),
            generations: std::sync::Mutex::new(HashMap::new()),
            next_generation: AtomicU64::new(0),
            #[cfg(test)]
            registration_hook: std::sync::Mutex::new(None),
        }
    }
    /// This queue's own limits as per-acquire params: what [`Self::acquire`]
    /// applies when the caller passes no policy of its own.
    pub fn params(&self) -> SessionQueueParams {
        SessionQueueParams {
            max_queue_depth: self.max_queue_depth,
            lock_timeout: self.lock_timeout,
        }
    }

    /// The session's current transcript generation; `0` until first written
    /// through [`Self::advance_generation`].
    pub fn generation(&self, session_id: &str) -> u64 {
        self.generations
            .lock()
            .map(|map| map.get(session_id).copied().unwrap_or(0))
            .unwrap_or(0)
    }

    /// Record a write to, or deletion of, a session's transcript and return
    /// the new generation. Values are unique across the queue, so a
    /// generation never recurs for a key once superseded.
    pub fn advance_generation(&self, session_id: &str) -> u64 {
        let next = self.next_generation.fetch_add(1, Ordering::Relaxed) + 1;
        if let Ok(mut map) = self.generations.lock() {
            map.insert(session_id.to_string(), next);
        }
        next
    }

    /// Acquire exclusive access to a session. Blocks until the session is free
    /// or the queue's own timeout expires. Returns a guard that releases on
    /// drop.
    pub async fn acquire(&self, session_id: &str) -> Result<SessionGuard, SessionQueueError> {
        self.acquire_with(session_id, self.params()).await
    }

    /// Acquire exclusive access to a session under `params`' policy. Blocks
    /// until the session is free or `params.lock_timeout` expires; the
    /// pre-wait pending check applies `params.max_queue_depth`. The slot map
    /// and the one permit per slot are shared with every other acquire.
    ///
    /// Dropping this future before it resolves — including cancellation by a
    /// caller's `select!` arm — releases the pending registration
    /// (`PendingRegistration`'s `Drop`), so a cancelled waiter never leaves a
    /// counted slot behind. The WS permit wait's client-gone branch relies on
    /// that property.
    pub async fn acquire_with(
        &self,
        session_id: &str,
        params: SessionQueueParams,
    ) -> Result<SessionGuard, SessionQueueError> {
        self.acquire_classed_with(session_id, SessionClass::Batch, params)
            .await
    }

    /// Acquire with an admission class: [`SessionClass::Interactive`] waiters
    /// are admitted ahead of queued [`SessionClass::Batch`] waiters, under the
    /// bounded-jump run of [`MAX_INTERACTIVE_RUN`]. Same-slot behavior as
    /// [`Self::acquire_with`] in every other respect.
    pub async fn acquire_classed(
        &self,
        session_id: &str,
        class: SessionClass,
    ) -> Result<SessionGuard, SessionQueueError> {
        self.acquire_classed_with(session_id, class, self.params())
            .await
    }

    /// [`Self::acquire_classed`] with an explicit per-acquire policy.
    ///
    /// The slot's single permit is handed out by one dispatch path
    /// (`admit_next_under_lock`): on arrival the waiter joins the slot's
    /// priority queue and the policy serves the head; on release the guard
    /// returns the permit and the policy serves the next waiter. The
    /// single-permit invariant is unchanged — one permit per slot, shared
    /// by every class; the class decides only the serving ORDER.
    ///
    /// Dropping this future before it resolves — including cancellation by a
    /// caller's `select!` arm — removes the waiter and releases the pending
    /// registration (`PendingRegistration`'s `Drop`), so a cancelled waiter
    /// never leaves a counted slot behind. Dropping it AFTER admission (the
    /// window between the waker firing and the next poll) hands the permit
    /// back to the slot and re-serves the queue. The WS permit wait's
    /// client-gone branch relies on both properties.
    pub async fn acquire_classed_with(
        &self,
        session_id: &str,
        class: SessionClass,
        params: SessionQueueParams,
    ) -> Result<SessionGuard, SessionQueueError> {
        let (slot, registration) = {
            let mut slots = self.slots.lock().await;
            let slot = slots
                .entry(session_id.to_string())
                .or_insert_with(|| {
                    Arc::new(SessionSlot {
                        core: std::sync::Mutex::new(SlotCore::new()),
                        last_active: std::sync::Mutex::new(Instant::now()),
                        pending: AtomicUsize::new(0),
                    })
                })
                .clone();

            #[cfg(test)]
            let registration_hook = match self.registration_hook.lock() {
                Ok(hook) => hook,
                Err(poisoned) => poisoned.into_inner(),
            };
            #[cfg(test)]
            if let Some(hook) = registration_hook.as_ref() {
                hook();
            }

            // Register while holding the map lock so idle eviction cannot
            // remove this slot before it sees the pending request.
            let current = slot.pending.fetch_add(1, Ordering::Relaxed);
            let registration = PendingRegistration {
                slot: Arc::clone(&slot),
            };
            if current >= params.max_queue_depth {
                // The registration drops here, releasing the pending count.
                return Err(SessionQueueError::QueueFull {
                    session_id: session_id.to_string(),
                    depth: current,
                });
            }
            (slot, registration)
        };

        // Join the slot's priority queue; if the permit is resting on the
        // slot (its queue was empty), the policy serves this waiter (or an
        // older one, should the invariant ever be violated) right here.
        let node = Arc::new(WaitNode::new(class));
        {
            let mut core = slot
                .core
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            core.waiters.push_back(Arc::clone(&node));
            if core.permit_free {
                debug_assert!(
                    core.waiters.len() == 1,
                    "permit_free implies an empty waiter queue"
                );
                admit_next_under_lock(&mut core, &slot);
            }
        }

        let wait = WaitAdmission {
            slot: Arc::clone(&slot),
            node: Some(node),
            registration: Some(registration),
            session_id: session_id.to_string(),
        };
        match tokio::time::timeout(params.lock_timeout, wait).await {
            Ok(guard) => Ok(guard),
            Err(_) => Err(SessionQueueError::Timeout {
                session_id: session_id.to_string(),
            }),
        }
    }

    #[cfg(test)]
    fn set_registration_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.registration_hook.lock().unwrap() = Some(hook);
    }

    /// Get the number of pending requests for a session.
    pub async fn queue_depth(&self, session_id: &str) -> usize {
        let slots = self.slots.lock().await;
        slots
            .get(session_id)
            .map(|s| s.pending.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Remove idle session slots that haven't been accessed within the TTL.
    pub async fn evict_idle(&self) -> usize {
        let mut slots = self.slots.lock().await;
        let now = Instant::now();
        let before = slots.len();
        let ttl = self.idle_ttl;

        let mut to_remove = Vec::new();
        for (key, slot) in slots.iter() {
            let last = *slot.last_active.lock().unwrap_or_else(|p| p.into_inner());
            if now.duration_since(last) > ttl && slot.pending.load(Ordering::Relaxed) == 0 {
                to_remove.push(key.clone());
            }
        }
        for key in &to_remove {
            slots.remove(key);
        }

        before - slots.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn serializes_same_session() {
        let queue = SessionActorQueue::new(8, 5, 600);

        // Acquire and release, then re-acquire should work
        let guard1 = queue.acquire("s1").await.unwrap();
        drop(guard1);
        let _guard2 = queue.acquire("s1").await.unwrap();
    }

    #[tokio::test]
    async fn parallel_different_sessions() {
        let queue = SessionActorQueue::new(8, 5, 600);
        let _guard1 = queue.acquire("s1").await.unwrap();
        let _guard2 = queue.acquire("s2").await.unwrap();
        // Both acquired simultaneously — different sessions don't block each other
    }

    #[tokio::test]
    async fn queue_depth_limit() {
        let queue = Arc::new(SessionActorQueue::new(2, 30, 600));

        // Hold the session lock (pending=1)
        let guard = queue.acquire("s1").await.unwrap();

        // Queue one more (pending=2, will block waiting for permit)
        let queue_clone = queue.clone();
        let handle = zeroclaw_spawn::spawn!(async move { queue_clone.acquire("s1").await });

        // Give the spawned task time to register
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Third request should be rejected (pending=2 >= max=2)
        let result = queue.acquire("s1").await;
        assert!(matches!(result, Err(SessionQueueError::QueueFull { .. })));

        drop(guard);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn timeout_returns_error() {
        let queue = SessionActorQueue::new(8, 1, 600);
        let _guard = queue.acquire("s1").await.unwrap();

        let start = Instant::now();
        let result = queue.acquire("s1").await;
        assert!(matches!(result, Err(SessionQueueError::Timeout { .. })));
        assert!(start.elapsed() >= Duration::from_millis(900));
    }

    #[test]
    fn transcript_generation_advances_uniquely_per_session() {
        let queue = SessionActorQueue::new(8, 30, 600);
        assert_eq!(queue.generation("gw_a"), 0);
        let first = queue.advance_generation("gw_a");
        assert_eq!(queue.generation("gw_a"), first);
        let second = queue.advance_generation("gw_a");
        assert!(second > first, "a superseded generation never recurs");
        assert_eq!(queue.generation("gw_b"), 0, "generations are per session");
    }

    #[tokio::test]
    async fn idle_eviction() {
        let queue = SessionActorQueue::new(8, 5, 0); // 0s TTL
        {
            let _guard = queue.acquire("s1").await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        let evicted = queue.evict_idle().await;
        assert_eq!(evicted, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn registration_and_eviction_are_atomic() {
        let queue = Arc::new(SessionActorQueue::new(8, 5, 0));
        let selected = Arc::new(std::sync::Barrier::new(2));
        let resume = Arc::new(std::sync::Barrier::new(2));
        let hook_selected = selected.clone();
        let hook_resume = resume.clone();
        queue.set_registration_hook(Arc::new(move || {
            hook_selected.wait();
            hook_resume.wait();
        }));

        let acquire_queue = queue.clone();
        let acquire = zeroclaw_spawn::spawn!(async move { acquire_queue.acquire("s1").await });
        tokio::task::spawn_blocking(move || selected.wait())
            .await
            .unwrap();

        let evict_queue = queue.clone();
        let mut eviction = zeroclaw_spawn::spawn!(async move { evict_queue.evict_idle().await });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut eviction)
                .await
                .is_err(),
            "eviction must wait for request registration to release the slot map"
        );
        tokio::task::spawn_blocking(move || resume.wait())
            .await
            .unwrap();

        let guard = acquire.await.unwrap().unwrap();
        assert_eq!(eviction.await.unwrap(), 0);
        assert_eq!(queue.queue_depth("s1").await, 1);

        drop(guard);
        assert_eq!(queue.evict_idle().await, 1);
    }

    #[tokio::test]
    async fn cancelled_waiter_releases_registration() {
        let queue = Arc::new(SessionActorQueue::new(8, 30, 0));
        let guard = queue.acquire("s1").await.unwrap();

        let waiter_queue = queue.clone();
        let waiter = zeroclaw_spawn::spawn!(async move { waiter_queue.acquire("s1").await });
        while queue.queue_depth("s1").await < 2 {
            tokio::task::yield_now().await;
        }

        waiter.abort();
        let _ = waiter.await;
        assert_eq!(queue.queue_depth("s1").await, 1);

        drop(guard);
        assert_eq!(queue.evict_idle().await, 1);
    }

    #[tokio::test]
    async fn queue_depth_reports_correctly() {
        let queue = SessionActorQueue::new(8, 30, 600);
        assert_eq!(queue.queue_depth("s1").await, 0);

        let guard = queue.acquire("s1").await.unwrap();
        assert_eq!(queue.queue_depth("s1").await, 1);

        drop(guard);
        assert_eq!(queue.queue_depth("s1").await, 0);
    }

    // ── S1 (spec #2984): per-acquire params ─────────────────────────────

    #[tokio::test]
    async fn per_acquire_timeout_overrides_the_queue_default() {
        let queue = Arc::new(SessionActorQueue::new(8, 30, 600));
        let _guard = queue.acquire("s1").await.unwrap();

        let waiter_queue = queue.clone();
        // Measured from before the spawn: the 1s clock starts when the
        // waiter's acquire registers, which precedes any spin this test does.
        let spawned_at = Instant::now();
        let waiter = zeroclaw_spawn::spawn!(async move {
            waiter_queue
                .acquire_with(
                    "s1",
                    SessionQueueParams {
                        max_queue_depth: 8,
                        lock_timeout: Duration::from_secs(1),
                    },
                )
                .await
        });
        while queue.queue_depth("s1").await < 2 {
            tokio::task::yield_now().await;
        }

        let result = waiter.await.expect("the waiter completes");
        assert!(matches!(result, Err(SessionQueueError::Timeout { .. })));
        assert!(
            spawned_at.elapsed() >= Duration::from_millis(900),
            "the per-acquire timeout governs the wait"
        );
        assert!(
            spawned_at.elapsed() < Duration::from_secs(10),
            "the queue's 30s default must not govern a per-acquire 1s timeout"
        );
    }

    #[tokio::test]
    async fn per_acquire_depth_overrides_the_queue_default() {
        let queue = Arc::new(SessionActorQueue::new(8, 30, 600));
        let _guard = queue.acquire("s1").await.unwrap();

        let waiter_queue = queue.clone();
        let waiter = zeroclaw_spawn::spawn!(async move {
            waiter_queue
                .acquire_with(
                    "s1",
                    SessionQueueParams {
                        max_queue_depth: 2,
                        lock_timeout: Duration::from_secs(30),
                    },
                )
                .await
        });
        while queue.queue_depth("s1").await < 2 {
            tokio::task::yield_now().await;
        }

        let rejected = queue
            .acquire_with(
                "s1",
                SessionQueueParams {
                    max_queue_depth: 2,
                    lock_timeout: Duration::from_secs(30),
                },
            )
            .await;
        assert!(
            matches!(rejected, Err(SessionQueueError::QueueFull { depth: 2, .. })),
            "the per-acquire depth governs the pre-wait check; the queue's own 8 would admit this"
        );

        drop(_guard);
        let _admitted = waiter
            .await
            .expect("the waiter completes")
            .expect("admitted");
    }

    #[tokio::test]
    async fn two_param_classes_share_one_slot() {
        let queue = Arc::new(SessionActorQueue::new(8, 30, 600));
        let _guard = queue.acquire("s1").await.unwrap();

        let base_queue = queue.clone();
        let base = zeroclaw_spawn::spawn!(async move { base_queue.acquire("s1").await });
        let interactive_queue = queue.clone();
        let interactive = zeroclaw_spawn::spawn!(async move {
            interactive_queue
                .acquire_with(
                    "s1",
                    SessionQueueParams {
                        max_queue_depth: 8,
                        lock_timeout: Duration::from_secs(1),
                    },
                )
                .await
        });
        while queue.queue_depth("s1").await < 3 {
            tokio::task::yield_now().await;
        }

        let started = Instant::now();
        let result = interactive.await.expect("the interactive waiter completes");
        assert!(matches!(result, Err(SessionQueueError::Timeout { .. })));
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the interactive class times out on its own clock, not the slot's 30s default"
        );

        // The base class is still waiting under the queue's 30s clock; the
        // shared slot serves both until the holder releases.
        drop(_guard);
        let _admitted = base
            .await
            .expect("the base waiter completes")
            .expect("admitted");
    }

    // ── S4 (spec #2984): admission-class priority ───────────────────────

    /// A waiter admitted through the classed path records its index; the
    /// marker channel order IS the admission order (each waiter sends once,
    /// in the order it was admitted, then releases so the next admission
    /// fires). The channel is tokio's unbounded mpsc: the async recv keeps
    /// the current-thread test runtime live while the test waits — a
    /// blocking std recv would starve the very task that sends.
    async fn spawn_waiter(
        queue: &Arc<SessionActorQueue>,
        idx: usize,
        key: &str,
        class: SessionClass,
        tx: tokio::sync::mpsc::UnboundedSender<usize>,
    ) -> tokio::task::JoinHandle<()> {
        let q = queue.clone();
        let key = key.to_string();
        zeroclaw_spawn::spawn!(async move {
            let guard = q.acquire_classed(&key, class).await.expect("admitted");
            let _ = tx.send(idx);
            drop(guard);
        })
    }

    async fn wait_depth(queue: &SessionActorQueue, key: &str, depth: usize) {
        while queue.queue_depth(key).await < depth {
            tokio::task::yield_now().await;
        }
    }

    /// The next admission marker, bounded: the async recv yields so the
    /// admitted waiter can run.
    async fn next_admission(rx: &mut tokio::sync::mpsc::UnboundedReceiver<usize>) -> usize {
        tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("a waiter is admitted within 2s")
            .expect("the marker channel stays open")
    }

    #[tokio::test]
    async fn interactive_jumps_a_waiting_batch() {
        let queue = Arc::new(SessionActorQueue::new(8, 30, 600));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        // The holder is a plain acquire (Batch classed).
        let guard = queue.acquire("s1").await.unwrap();
        let batch = spawn_waiter(&queue, 0, "s1", SessionClass::Batch, tx.clone()).await;
        wait_depth(&queue, "s1", 2).await;
        let interactive =
            spawn_waiter(&queue, 1, "s1", SessionClass::Interactive, tx.clone()).await;
        wait_depth(&queue, "s1", 3).await;

        drop(guard);
        let first = next_admission(&mut rx).await;
        assert_eq!(
            first, 1,
            "the interactive waiter must be admitted ahead of the waiting batch"
        );
        let second = next_admission(&mut rx).await;
        assert_eq!(second, 0, "the jumped batch waiter is not starved");
        drop((batch, interactive));
    }

    #[tokio::test]
    async fn batch_waiter_is_admitted_after_eight_consecutive_interactive() {
        let queue = Arc::new(SessionActorQueue::new(16, 30, 600));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        let guard = queue.acquire("s1").await.unwrap();
        let batch = spawn_waiter(&queue, 100, "s1", SessionClass::Batch, tx.clone()).await;
        wait_depth(&queue, "s1", 2).await;
        let mut interactives = Vec::new();
        for i in 0..9usize {
            interactives
                .push(spawn_waiter(&queue, i, "s1", SessionClass::Interactive, tx.clone()).await);
            wait_depth(&queue, "s1", 3 + i).await;
        }

        drop(guard);
        let mut order = Vec::new();
        for _ in 0..10 {
            order.push(next_admission(&mut rx).await);
        }
        assert_eq!(
            order,
            vec![0, 1, 2, 3, 4, 5, 6, 7, 100, 8],
            "at most {MAX_INTERACTIVE_RUN} consecutive interactive admissions, then the batch waiter"
        );
        drop(batch);
    }

    #[tokio::test]
    async fn plain_acquire_is_batch_classed() {
        let queue = Arc::new(SessionActorQueue::new(8, 30, 600));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        let guard = queue.acquire("s1").await.unwrap();
        // The compat waiter (acquire) is queued FIRST; if acquire() were
        // interactive-classed, FIFO-within-class would admit it.
        let compat_tx = tx.clone();
        let compat_queue = queue.clone();
        let compat = zeroclaw_spawn::spawn!(async move {
            let guard = compat_queue.acquire("s1").await.expect("admitted");
            let _ = compat_tx.send(0);
            drop(guard);
        });
        wait_depth(&queue, "s1", 2).await;
        let interactive =
            spawn_waiter(&queue, 1, "s1", SessionClass::Interactive, tx.clone()).await;
        wait_depth(&queue, "s1", 3).await;

        drop(guard);
        let first = next_admission(&mut rx).await;
        assert_eq!(
            first, 1,
            "acquire() is Batch classed: the later interactive waiter jumps it"
        );
        drop((compat, interactive));
    }

    #[tokio::test]
    async fn batch_waiters_admit_fifo_among_themselves() {
        let queue = Arc::new(SessionActorQueue::new(8, 30, 600));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        let guard = queue.acquire("s1").await.unwrap();
        let first = spawn_waiter(&queue, 0, "s1", SessionClass::Batch, tx.clone()).await;
        wait_depth(&queue, "s1", 2).await;
        let second = spawn_waiter(&queue, 1, "s1", SessionClass::Batch, tx.clone()).await;
        wait_depth(&queue, "s1", 3).await;

        drop(guard);
        assert_eq!(
            next_admission(&mut rx).await,
            0,
            "arrival order is preserved within the batch class"
        );
        assert_eq!(next_admission(&mut rx).await, 1);
        drop((first, second));
    }

    /// A cancelled interactive waiter leaves no hole in the priority order:
    /// the next admission follows the policy over the REMAINING waiters.
    #[tokio::test]
    async fn cancelled_interactive_waiter_leaves_the_priority_order_intact() {
        let queue = Arc::new(SessionActorQueue::new(8, 30, 600));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        let guard = queue.acquire("s1").await.unwrap();
        let cancelled = spawn_waiter(&queue, 0, "s1", SessionClass::Interactive, tx.clone()).await;
        wait_depth(&queue, "s1", 2).await;
        cancelled.abort();
        let _ = cancelled.await;
        assert_eq!(
            queue.queue_depth("s1").await,
            1,
            "the cancelled waiter deregisters"
        );

        let batch = spawn_waiter(&queue, 1, "s1", SessionClass::Batch, tx.clone()).await;
        wait_depth(&queue, "s1", 2).await;
        drop(guard);
        assert_eq!(
            next_admission(&mut rx).await,
            1,
            "the cancelled waiter neither holds the permit nor the queue's order"
        );
        drop(batch);
    }

    /// A waiter cancelled after being ADMITTED but before its next poll must
    /// not take the permit with it: the permit is handed back to the slot,
    /// and the pending registration is released.
    #[tokio::test]
    async fn waiter_cancelled_between_admission_and_poll_hands_the_permit_forward() {
        let queue = Arc::new(SessionActorQueue::new(8, 30, 600));
        let holder = queue.acquire("s1").await.unwrap();

        let compat_queue = queue.clone();
        let admitted =
            zeroclaw_spawn::spawn!(
                async move { compat_queue.acquire("s1").await.expect("admitted") }
            );
        while queue.queue_depth("s1").await < 2 {
            tokio::task::yield_now().await;
        }

        // On the current-thread test runtime the woken waiter has not polled
        // yet: aborting here lands in the admitted-but-unpolled window.
        drop(holder);
        admitted.abort();
        let _ = admitted.await;
        assert_eq!(
            queue.queue_depth("s1").await,
            0,
            "the aborted waiter released its pending registration"
        );

        // The permit must be free again — a fresh acquire succeeds without
        // waiting out the clock.
        let reacquired = tokio::time::timeout(Duration::from_secs(2), queue.acquire("s1"))
            .await
            .expect("the permit was not leaked by the aborted waiter");
        drop(reacquired);
    }
}
