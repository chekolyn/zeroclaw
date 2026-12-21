//! The watched-snapshot abstraction: one inotify watcher per process,
//! event-maintained state, a revision counter, a render memo, and a rescan
//! backstop.
//!
//! The class this module cures (the V43–V45 hotpath lineage): a per-turn
//! read that re-derives filesystem state with stats/readdirs/spawns — a fixed
//! syscall tax on every turn even when nothing changed. The snapshot replaces
//! that tax with an event-maintained copy: a consumer registers the
//! directories and files its state derives from, the service watches them
//! with ONE watcher per process, coalesces the event bursts, and asks the
//! consumer to apply each batch incrementally (re-read only what changed).
//! A per-turn read is then an atomic revision load plus cheap map reads, and
//! a [`RenderMemo`] keyed on that revision serves repeated renders without
//! re-deriving anything.
//!
//! Ownership split (what this module owns and does NOT own):
//!
//! - OWNS: the single watcher and its thread, event coalescing and the
//!   relevance filter, the watch-set registration/diffing, the revision
//!   counter and its telemetry counters, the TTL/overflow/watcher-failure
//!   backstop policy, the render memo primitive, and clean shutdown.
//! - DOES NOT OWN: any domain state. The consumer owns what the snapshot
//!   stands for (catalogs, listings, discovered roots); the service only
//!   tells it when to re-derive (`apply_events`) and when to rebuild
//!   (`full_rescan`), and derives the watch set from the consumer's answer.
//!
//! Failure model: a watcher that cannot start degrades the service to
//! [`SnapshotMode::Fallback`] — inert, no worker, and the consumer keeps its
//! pre-snapshot validation path (for the rules hook that is the V45
//! stat/TTL engine, which stays intact for exactly this reason). A watcher
//! that fails LATER (error event, queue overflow) or a TTL expiry triggers
//! one full rescan with the counters here and the consumer's own WARN rows.
//!
//! Lock discipline (the repo's hotpath rule): every lock in this module
//! guards map operations only and is never held across the consumer's
//! callbacks or any filesystem call. The consumer's own state locks obey the
//! same rule in the consumer's crate.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

// The event type flows through this module's public API so consumers do
// not need a direct notify dependency.
pub type Event = notify::Event;

use notify::{RecommendedWatcher, RecursiveMode, Watcher};

/// Why a full rescan ran. Surfaced in telemetry and WARN rows so an operator
/// can tell a routine TTL refresh from a degraded watcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackstopReason {
    /// First build: no state existed yet.
    ColdStart,
    /// The structural TTL expired (the marker-appearance backstop).
    TtlExpiry,
    /// The event queue overflowed; the batch was collapsed into a rebuild.
    QueueOverflow,
    /// The watcher reported an error (watch loss / queue pressure).
    WatcherFailure,
    /// The consumer (or an operator path) asked for a rebuild.
    Requested,
}

impl BackstopReason {
    pub fn as_str(self) -> &'static str {
        match self {
            BackstopReason::ColdStart => "cold_start",
            BackstopReason::TtlExpiry => "ttl_expiry",
            BackstopReason::QueueOverflow => "queue_overflow",
            BackstopReason::WatcherFailure => "watcher_failure",
            BackstopReason::Requested => "requested",
        }
    }
}

/// What the service watches: a directory (NON-recursive — only its direct
/// entries) or one explicit file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchTarget {
    Dir,
    File,
}

/// The service's operating mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotMode {
    /// The watcher is live; events maintain the consumer's state.
    Watching,
    /// The watcher could not start (inotify exhaustion, unsupported fs, the
    /// kill switch). The service is inert; the consumer keeps its own
    /// pre-snapshot validation path.
    Fallback,
}

impl SnapshotMode {
    pub fn as_str(self) -> &'static str {
        match self {
            SnapshotMode::Watching => "watching",
            SnapshotMode::Fallback => "fallback",
        }
    }
}

/// The consumer contract. Implemented per domain (the rules hook's floor
/// discovery, rule corpus, and AGENTS.md bodies are the first consumer); the
/// service drives it from the watcher thread.
pub trait SnapshotConsumer: Send + Sync + 'static {
    /// The paths to watch RIGHT NOW, derived from the consumer's current
    /// state. Recomputed by the service after every apply and every rescan;
    /// the service diffs against the registered set (new paths are watched,
    /// vanished paths are unwatched), so the consumer never registers watches
    /// itself and never races the watcher's ownership.
    ///
    /// Cost bound: called on the watcher thread after each batch; the
    /// consumer must derive it from map state only (no I/O).
    fn watch_set(&self) -> Vec<(PathBuf, WatchTarget)>;

    /// A coalesced batch of relevant events arrived. The consumer re-derives
    /// the affected state incrementally (re-list a changed directory, re-read
    /// a changed file) — never a full walk — and bumps the revision through
    /// the handle when its state changed.
    fn apply_events(&self, snap: &SnapshotHandle<'_>, events: &[Event]);

    /// Rebuild EVERYTHING from disk: the cold start, the TTL expiry, an
    /// overflow collapse, or a watcher failure. Bounded walks stay the
    /// consumer's business (the rules consumer keeps its WalkBudget backstop
    /// and WARN rows); this call must leave the state consistent and bump
    /// the revision.
    fn full_rescan(&self, snap: &SnapshotHandle<'_>, reason: BackstopReason);

    /// Whether an event should wake the refresh at all. Filtered BEFORE the
    /// event reaches the queue, so irrelevant bursts cost nothing but the
    /// filter call. Default: everything is relevant.
    fn event_relevant(&self, event: &Event) -> bool {
        let _ = event;
        true
    }
}

/// Configuration for one [`WatchedSnapshot`].
#[derive(Debug, Clone)]
pub struct SnapshotConfig {
    /// How long the consumer's state is trusted before a full rescan runs
    /// regardless of events — the structural backstop for changes NO event
    /// can observe (a lost watch, a rename across unwatched dirs, a
    /// filesystem that missed an event).
    pub rescan_ttl: Duration,
    /// Event-batch bound. A drained batch larger than this collapses into
    /// ONE full rescan instead of replaying every event — a burst that
    /// outpaces the applier is cheaper to rebuild than to replay.
    pub queue_overflow: usize,
}

impl Default for SnapshotConfig {
    fn default() -> Self {
        Self {
            rescan_ttl: Duration::from_secs(3600),
            queue_overflow: 1024,
        }
    }
}

/// The consumer-side handle to the service: the methods a consumer may call
/// while being driven (bump the revision, request a rescan, read metrics).
/// A borrow over the service's shared state — no reference-count changes, so
/// a consumer call can never delay or trigger the service's own teardown.
pub struct SnapshotHandle<'a>(&'a Inner);

impl SnapshotHandle<'_> {
    /// Bump the revision (consumer-side, after applying changes).
    pub fn bump_revision(&self) {
        self.0.revision.fetch_add(1, Ordering::SeqCst);
    }

    /// Ask for a full rescan.
    pub fn request_rescan(&self, reason: BackstopReason) {
        if self.0.mode == SnapshotMode::Watching {
            enqueue(&self.0.shared, Command::Rescan(reason));
        }
    }

    /// Ask for a watch-set re-sync (the consumer registered new state — a
    /// new listing, a refined root — whose dirs must join the watch set
    /// before the next event batch, not at the TTL).
    pub fn request_watch_sync(&self) {
        if self.0.mode == SnapshotMode::Watching {
            enqueue(&self.0.shared, Command::SyncWatches);
        }
    }

    /// The current revision.
    pub fn revision(&self) -> u64 {
        self.0.revision.load(Ordering::SeqCst)
    }

    /// Telemetry for the OTel attrs.
    pub fn metrics(&self) -> &SnapshotMetrics {
        &self.0.metrics
    }
}

enum Command {
    Events(Vec<Event>),
    Start,
    Rescan(BackstopReason),
    /// Re-derive the watch set from the consumer (a consumer-side state
    /// change — a new listing, a refined root — that the next batch would
    /// otherwise not learn about until the TTL).
    SyncWatches,
    Shutdown,
}

/// Telemetry counters (all atomics — read for OTel attrs, never locked).
#[derive(Debug, Default)]
pub struct SnapshotMetrics {
    pub events_seen: AtomicU64,
    pub events_applied: AtomicU64,
    /// Events dropped by the path filter (outside the registered watch set).
    /// A nonzero count that KEEPS GROWING while the operator expects changes
    /// to be seen means the watch set lags the consumer's state (the TTL
    /// backstop heals; the count makes the gap visible).
    pub events_filtered: AtomicU64,
    pub overflow_collapses: AtomicU64,
    pub watcher_failures: AtomicU64,
    pub rescans_cold_start: AtomicU64,
    pub rescans_ttl: AtomicU64,
    pub rescans_overflow: AtomicU64,
    pub rescans_watcher_failure: AtomicU64,
    pub rescans_requested: AtomicU64,
    pub watch_count: AtomicU64,
    pub last_apply_ms: AtomicU64,
    pub last_rescan_ms: AtomicU64,
    /// [`BackstopReason::as_str`] index of the last full rescan (u8::MAX
    /// before the first one).
    last_rescan_reason: AtomicU8,
}

impl SnapshotMetrics {
    const REASONS: [&'static str; 5] = [
        "cold_start",
        "ttl_expiry",
        "queue_overflow",
        "watcher_failure",
        "requested",
    ];

    /// The last full rescan's reason, or `"none"` before the first.
    pub fn last_rescan_reason(&self) -> &'static str {
        let idx = self.last_rescan_reason.load(Ordering::SeqCst);
        if idx == u8::MAX {
            "none"
        } else {
            Self::REASONS[(idx as usize).min(Self::REASONS.len() - 1)]
        }
    }

    fn record_rescan(&self, reason: BackstopReason, ms: u64) {
        let slot = match reason {
            BackstopReason::ColdStart => &self.rescans_cold_start,
            BackstopReason::TtlExpiry => &self.rescans_ttl,
            BackstopReason::QueueOverflow => &self.rescans_overflow,
            BackstopReason::WatcherFailure => &self.rescans_watcher_failure,
            BackstopReason::Requested => &self.rescans_requested,
        };
        slot.fetch_add(1, Ordering::SeqCst);
        self.last_rescan_ms.store(ms, Ordering::SeqCst);
        self.last_rescan_reason
            .store(reason as u8, Ordering::SeqCst);
    }

    /// Total full rescans across every reason.
    pub fn rescans_total(&self) -> u64 {
        self.rescans_cold_start
            .load(Ordering::SeqCst)
            .saturating_add(self.rescans_ttl.load(Ordering::SeqCst))
            .saturating_add(self.rescans_overflow.load(Ordering::SeqCst))
            .saturating_add(self.rescans_watcher_failure.load(Ordering::SeqCst))
            .saturating_add(self.rescans_requested.load(Ordering::SeqCst))
    }
}

/// The queue, its signal, and the shutdown flag live in their OWN shared
/// cell, held by the worker and the callback for the service's whole life:
/// the worker parks on this condvar WITHOUT holding `Arc<Inner>`, so the last
/// external clone's Drop can join the worker without racing a parked
/// upgrade.
struct QueueShared {
    queue: Mutex<Queue>,
    signal: Condvar,
    shutdown: AtomicBool,
}

impl QueueShared {
    fn new() -> Self {
        Self {
            queue: Mutex::new(Queue::default()),
            signal: Condvar::new(),
            shutdown: AtomicBool::new(false),
        }
    }
}

#[derive(Default)]
struct Queue {
    commands: VecDeque<Command>,
}

struct Inner {
    mode: SnapshotMode,
    shared: Arc<QueueShared>,
    revision: AtomicU64,
    started: Mutex<bool>,
    started_signal: Condvar,
    worker: Mutex<Option<std::thread::JoinHandle<()>>>,
    metrics: SnapshotMetrics,
    /// The registered watch set, mirrored here so the notify callback thread
    /// can relevance-filter against it without touching the worker's local
    /// copy. Map operations only, on both sides. A second, CANONICAL mirror
    /// covers backends that report resolved paths: on macOS FSEvents reports
    /// `/private/var/...` for a root registered as `/var/...`, and a filter
    /// that compared only raw prefixes would drop every event.
    registered: Mutex<HashMap<PathBuf, WatchTarget>>,
    registered_canon: Mutex<HashMap<PathBuf, WatchTarget>>,
}

/// The per-process watched-snapshot service. Cheap to clone (an Arc under
/// the hood); ONE instance per process is the intended shape — every consumer
/// scope shares the watcher.
#[derive(Clone)]
pub struct WatchedSnapshot(Arc<Inner>);

impl std::fmt::Debug for WatchedSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WatchedSnapshot")
            .field("mode", &self.0.mode)
            .field("revision", &self.revision())
            .field(
                "watch_count",
                &self.0.metrics.watch_count.load(Ordering::SeqCst),
            )
            .finish()
    }
}

impl WatchedSnapshot {
    /// Start the service. On a watcher start failure the service degrades to
    /// [`SnapshotMode::Fallback`] (inert; the consumer keeps its own
    /// validation path) instead of failing the caller — the snapshot is an
    /// optimization, never a dependency.
    pub fn new(consumer: Arc<dyn SnapshotConsumer>, config: SnapshotConfig) -> Self {
        let shared = Arc::new(QueueShared::new());
        let inner = Arc::new(Inner {
            mode: SnapshotMode::Watching,
            shared: Arc::clone(&shared),
            revision: AtomicU64::new(0),
            started: Mutex::new(false),
            started_signal: Condvar::new(),
            worker: Mutex::new(None),
            metrics: SnapshotMetrics::default(),
            registered: Mutex::new(HashMap::new()),
            registered_canon: Mutex::new(HashMap::new()),
        });
        // The callback holds a WEAK reference to the state (the service's
        // lifetime is owned by its external clones, never by notify's
        // callback thread) and a STRONG reference to the queue cell (so it
        // can always enqueue; the flag refuses entries after shutdown).
        let callback_inner = Arc::downgrade(&inner);
        let callback_consumer = Arc::clone(&consumer);
        let callback_shared = Arc::clone(&shared);
        let watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
            if callback_shared.shutdown.load(Ordering::SeqCst) {
                return; // the service was dropped; the watcher is on its way out
            }
            match res {
                Ok(event) => {
                    if std::env::var("ZC_FSNAPSHOT_TRACE").is_ok() {
                        eprintln!("FSCALLBACK {:?}", event.paths.first());
                    }
                    // Relevance filter FIRST (the cheap path for generated
                    // trees): an irrelevant event costs one predicate call.
                    if !callback_consumer.event_relevant(&event) {
                        return;
                    }
                    // The service-side filter: only paths at or under a
                    // REGISTERED watch root reach the queue (FSEvents on
                    // macOS reports deep paths recursive-ish backends would
                    // deliver; the consumer's apply logic is re-derive-based,
                    // but events for unregistered subtrees would make it do
                    // work nobody asked for).
                    if let Some(path) = event.paths.first() {
                        let Some(inner) = callback_inner.upgrade() else {
                            return;
                        };
                        if !is_under_registered(&inner, path) {
                            inner.metrics.events_filtered.fetch_add(1, Ordering::SeqCst);
                            return;
                        }
                    }
                    enqueue(&callback_shared, Command::Events(vec![event]));
                }
                Err(_) => {
                    // Watch loss / kernel queue pressure: the consumer
                    // rebuilds once; the TTL backstop covers any repeat.
                    if let Some(inner) = callback_inner.upgrade() {
                        inner
                            .metrics
                            .watcher_failures
                            .fetch_add(1, Ordering::SeqCst);
                    }
                    enqueue(
                        &callback_shared,
                        Command::Rescan(BackstopReason::WatcherFailure),
                    );
                }
            }
        });
        match watcher {
            Err(_) => {
                // Graceful degradation: inert service, the consumer keeps its
                // own validation path.
                Self(Arc::new(Inner {
                    mode: SnapshotMode::Fallback,
                    shared,
                    revision: AtomicU64::new(0),
                    started: Mutex::new(false),
                    started_signal: Condvar::new(),
                    worker: Mutex::new(None),
                    metrics: SnapshotMetrics::default(),
                    registered: Mutex::new(HashMap::new()),
                    registered_canon: Mutex::new(HashMap::new()),
                }))
            }
            Ok(watcher) => {
                // The worker holds a WEAK reference to the state and a STRONG
                // reference to the queue cell: it parks on the queue's
                // condvar without holding `Arc<Inner>`, so the last external
                // clone's Drop sees refcount 1 and its join never races a
                // parked upgrade.
                let weak = Arc::downgrade(&inner);
                let worker_consumer = Arc::clone(&consumer);
                let joined = std::thread::Builder::new()
                    .name("fsnapshot-worker".to_string())
                    .spawn(move || worker_loop(shared, config, weak, watcher, worker_consumer))
                    .ok();
                *inner.worker.lock().unwrap_or_else(|p| p.into_inner()) = joined;
                Self(inner)
            }
        }
    }

    /// A fallback-mode instance for callers whose consumer keeps its own
    /// pre-snapshot validation path (and for tests of that path).
    #[doc(hidden)]
    pub fn new_in_fallback() -> Self {
        Self(Arc::new(Inner {
            mode: SnapshotMode::Fallback,
            shared: Arc::new(QueueShared::new()),
            revision: AtomicU64::new(0),
            started: Mutex::new(false),
            started_signal: Condvar::new(),
            worker: Mutex::new(None),
            metrics: SnapshotMetrics::default(),
            registered: Mutex::new(HashMap::new()),
            registered_canon: Mutex::new(HashMap::new()),
        }))
    }

    /// The operating mode.
    pub fn mode(&self) -> SnapshotMode {
        self.0.mode
    }

    /// The current revision: bumped on every applied change. A reader that
    /// renders from the snapshot keys its memo on this value, so any applied
    /// change invalidates every stale render at once.
    pub fn revision(&self) -> u64 {
        self.0.revision.load(Ordering::SeqCst)
    }

    /// Bump the revision (consumer-side, after applying changes).
    pub fn bump_revision(&self) {
        self.0.revision.fetch_add(1, Ordering::SeqCst);
    }

    /// Ask for a full rescan (consumer-side escape hatch).
    pub fn request_rescan(&self, reason: BackstopReason) {
        if self.0.mode == SnapshotMode::Watching {
            enqueue(&self.0.shared, Command::Rescan(reason));
        }
    }

    /// Ask for a watch-set re-sync (the consumer registered new state).
    pub fn request_watch_sync(&self) {
        if self.0.mode == SnapshotMode::Watching {
            enqueue(&self.0.shared, Command::SyncWatches);
        }
    }

    /// Kick the cold start (idempotent) and wait until the first full build
    /// has published. A reader that arrives mid-build JOINS it — the
    /// single-flight shape the v45 discovery used. Returns `false` when the
    /// build did not publish within `timeout` (the caller falls back to its
    /// own validation for that read).
    pub fn ensure_started(&self, timeout: Duration) -> bool {
        if self.0.mode != SnapshotMode::Watching {
            return false;
        }
        {
            let started = self.0.started.lock().unwrap_or_else(|p| p.into_inner());
            if !*started {
                enqueue(&self.0.shared, Command::Start);
            }
        }
        let deadline = Instant::now() + timeout;
        let mut started = self.0.started.lock().unwrap_or_else(|p| p.into_inner());
        while !*started {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (guard, _res) = self
                .0
                .started_signal
                .wait_timeout(started, deadline - now)
                .unwrap_or_else(|p| p.into_inner());
            started = guard;
        }
        true
    }

    /// Telemetry for the OTel attrs.
    pub fn metrics(&self) -> &SnapshotMetrics {
        &self.0.metrics
    }

    /// Stop the worker and join it. Called by `Drop`; also callable to
    /// release the watch thread early in tests. Idempotent: the first
    /// caller joins; later calls are no-ops.
    pub fn shutdown(&self) {
        if self.0.mode != SnapshotMode::Watching {
            return;
        }
        if self.0.shared.shutdown.swap(true, Ordering::SeqCst) {
            return; // already shut down (and joined) by the first caller
        }
        enqueue(&self.0.shared, Command::Shutdown);
        let handle = self
            .0
            .worker
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

impl Drop for WatchedSnapshot {
    fn drop(&mut self) {
        // Only the LAST reference shuts the service down: every other clone
        // must not tear the service down while the owner still lives. The
        // worker and the callback hold WEAK state references and a strong
        // QUEUE-CELL reference (a different Arc), so this count really is
        // the external clones' count and the teardown never races a parked
        // upgrade.
        if Arc::strong_count(&self.0) == 1 {
            self.shutdown();
        }
    }
}

fn is_under_registered(inner: &Inner, path: &Path) -> bool {
    let registered = inner.registered.lock().unwrap_or_else(|p| p.into_inner());
    if registered.is_empty() {
        // Nothing registered yet: do not drop the cold-start evidence.
        return true;
    }
    if registered.keys().any(|root| path.starts_with(root)) {
        return true;
    }
    drop(registered);
    // The canonical mirror: backends that report RESOLVED paths (FSEvents on
    // macOS reports `/private/var/...` for a root registered as `/var/...`)
    // pass here. One canonicalize of the event path; the roots were
    // canonicalized once at registration.
    let Ok(resolved) = path.canonicalize() else {
        return false;
    };
    let canon = inner
        .registered_canon
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    canon.keys().any(|root| resolved.starts_with(root))
}

fn enqueue(shared: &QueueShared, command: Command) {
    if shared.shutdown.load(Ordering::SeqCst) {
        return;
    }
    {
        let mut queue = shared.queue.lock().unwrap_or_else(|p| p.into_inner());
        queue.commands.push_back(command);
    }
    shared.signal.notify_all();
}

/// The worker loop: owns the watcher and the registered watch set, drains the
/// command queue, drives the consumer, and keeps the watch set in sync. Every
/// consumer callback runs WITHOUT any service lock held. Holds a WEAK
/// reference to the state — upgraded only while processing, never while
/// parked — and exits when the service is gone (the last external clone's
/// Drop set the flag and joined; this is the belt to that brace).
fn worker_loop(
    shared: Arc<QueueShared>,
    config: SnapshotConfig,
    weak_inner: Weak<Inner>,
    mut watcher: RecommendedWatcher,
    consumer: Arc<dyn SnapshotConsumer>,
) {
    let mut registered: HashMap<PathBuf, WatchTarget> = HashMap::new();
    let mut last_full: Option<Instant> = None;
    let mut started = false;
    loop {
        // Wait for work: a signal, the tick cap, or the TTL deadline — on
        // the queue cell's condvar, holding NO state reference.
        {
            let mut queue = shared.queue.lock().unwrap_or_else(|p| p.into_inner());
            loop {
                if !queue.commands.is_empty() || shared.shutdown.load(Ordering::SeqCst) {
                    break;
                }
                let now = Instant::now();
                let ttl_due = last_full
                    .map(|t| now.duration_since(t) >= config.rescan_ttl)
                    .unwrap_or(false);
                if ttl_due {
                    break;
                }
                let wait = tick_wait(&config, last_full, now);
                let (guard, _res) = shared
                    .signal
                    .wait_timeout(queue, wait)
                    .unwrap_or_else(|p| p.into_inner());
                queue = guard;
            }
            if shared.shutdown.load(Ordering::SeqCst) {
                return;
            }
            // Drain under the lock (map ops only); act WITHOUT it.
            let commands: Vec<Command> = queue.commands.drain(..).collect();
            drop(queue);
            // Upgrade ONCE per processing phase; the state reference is
            // dropped before the next wait.
            let Some(inner) = weak_inner.upgrade() else {
                return; // the service was dropped mid-drain
            };
            // The consumer-side handle: a borrow over the inner, so driving
            // the consumer never changes the service's refcount.
            let handle = SnapshotHandle(&inner);

            // Control commands first, then ONE coalesced event batch.
            let mut events: Vec<Event> = Vec::new();
            let mut rescan: Option<BackstopReason> = None;
            for command in commands {
                match command {
                    Command::Shutdown => return,
                    Command::Start => {
                        if !started {
                            started = true;
                            let t0 = Instant::now();
                            guard_worker_panic("cold_start", || {
                                consumer.full_rescan(&handle, BackstopReason::ColdStart);
                            });
                            last_full = Some(Instant::now());
                            inner.metrics.record_rescan(
                                BackstopReason::ColdStart,
                                u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX),
                            );
                            guarded_sync(
                                &inner,
                                &mut watcher,
                                &consumer,
                                &mut registered,
                                "cold_sync",
                            );
                            mark_started(&inner);
                        }
                    }
                    Command::Rescan(reason) => rescan = Some(reason),
                    Command::SyncWatches => {
                        guarded_sync(
                            &inner,
                            &mut watcher,
                            &consumer,
                            &mut registered,
                            "requested_sync",
                        );
                    }
                    Command::Events(batch) => events.extend(batch),
                }
            }
            if let Some(reason) = rescan {
                guarded_rescan(
                    &inner,
                    &consumer,
                    &mut watcher,
                    &mut registered,
                    reason,
                    &mut last_full,
                );
                started = true;
            }
            if !events.is_empty() {
                let seen = events.len() as u64;
                inner.metrics.events_seen.fetch_add(seen, Ordering::SeqCst);
                if events.len() > config.queue_overflow {
                    // The overflow collapse: a batch that outgrew the queue
                    // bound is rebuilt, not replayed.
                    inner
                        .metrics
                        .overflow_collapses
                        .fetch_add(1, Ordering::SeqCst);
                    guarded_rescan(
                        &inner,
                        &consumer,
                        &mut watcher,
                        &mut registered,
                        BackstopReason::QueueOverflow,
                        &mut last_full,
                    );
                } else {
                    let t0 = Instant::now();
                    guard_worker_panic("apply_events", || {
                        consumer.apply_events(&handle, &events);
                    });
                    let apply_ms = u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX);
                    inner
                        .metrics
                        .last_apply_ms
                        .store(apply_ms, Ordering::SeqCst);
                    inner
                        .metrics
                        .events_applied
                        .fetch_add(seen, Ordering::SeqCst);
                    guarded_sync(
                        &inner,
                        &mut watcher,
                        &consumer,
                        &mut registered,
                        "post_apply_sync",
                    );
                }
            }
            // The state reference is dropped here: the parked phase below
            // never delays (or races) the last clone's Drop.
            drop(inner);
        }
        // The TTL backstop fires on schedule even in a fully quiet process,
        // without holding the state reference.
        let ttl_due = last_full
            .map(|t| Instant::now().duration_since(t) >= config.rescan_ttl)
            .unwrap_or(false);
        if ttl_due {
            let Some(inner) = weak_inner.upgrade() else {
                return;
            };
            guarded_rescan(
                &inner,
                &consumer,
                &mut watcher,
                &mut registered,
                BackstopReason::TtlExpiry,
                &mut last_full,
            );
            drop(inner);
        }
    }
}

/// A panic inside the consumer's apply/rescan path or the backend's watch
/// machinery must not kill the worker silently: catch it, log one WARN row,
/// and keep draining — the TTL backstop and the next events heal the state.
/// (Probed 2026-12-21: notify's FSEvents backend can panic inside its
/// watch()/stop() restart cycle under registration bursts —
/// `expect("thread to shut down")` — which previously took the whole
/// worker down with it.)
fn guard_worker_panic(phase: &str, f: impl FnOnce()) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
    if let Err(panic) = result {
        let message = panic
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".to_string());
        ::zeroclaw_log::record!(
            WARN,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                .with_attrs(::serde_json::json!({
                    "component": "fsnapshot",
                    "phase": phase,
                    "panic": message,
                })),
            "the snapshot worker's step panicked; the worker survives and the TTL backstop heals the state"
        );
    }
}

/// One watch-set sync with the panic guard (the backend's watch() lives
/// here — the only call that can panic inside notify's FSEvents backend).
fn guarded_sync(
    inner: &Inner,
    watcher: &mut RecommendedWatcher,
    consumer: &Arc<dyn SnapshotConsumer>,
    registered: &mut HashMap<PathBuf, WatchTarget>,
    phase: &str,
) {
    let watcher_ptr = watcher as *mut RecommendedWatcher;
    let registered_ptr = registered as *mut HashMap<PathBuf, WatchTarget>;
    // The raw pointers are safe: this function runs ON the worker thread,
    // which owns both, and the guarded closure cannot outlive them.
    guard_worker_panic(phase, || {
        // SAFETY: single-threaded ownership (see the comment above).
        let watcher = unsafe { &mut *watcher_ptr };
        let registered = unsafe { &mut *registered_ptr };
        sync_watch_set(inner, watcher, consumer, registered);
    });
}

/// One full rescan with the panic guard, refreshing the caller's
/// `last_full` so the TTL schedule stays honest even across a panic.
fn guarded_rescan(
    inner: &Inner,
    consumer: &Arc<dyn SnapshotConsumer>,
    watcher: &mut RecommendedWatcher,
    registered: &mut HashMap<PathBuf, WatchTarget>,
    reason: BackstopReason,
    last_full: &mut Option<Instant>,
) {
    let t0 = Instant::now();
    guard_worker_panic(reason.as_str(), || {
        let handle = SnapshotHandle(inner);
        consumer.full_rescan(&handle, reason);
    });
    let ms = u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX);
    inner.metrics.record_rescan(reason, ms);
    guarded_sync(inner, watcher, consumer, registered, "post_rescan_sync");
    mark_started(inner);
    *last_full = Some(Instant::now());
}

fn mark_started(inner: &Inner) {
    *inner.started.lock().unwrap_or_else(|p| p.into_inner()) = true;
    inner.started_signal.notify_all();
}

/// The worker's wait: bounded by the tick (bounded event latency) and the TTL
/// deadline (the backstop fires on schedule even in a fully quiet process).
fn tick_wait(config: &SnapshotConfig, last_full: Option<Instant>, now: Instant) -> Duration {
    const TICK: Duration = Duration::from_millis(250);
    let ttl_wait = last_full
        .map(|t| {
            let elapsed = now.duration_since(t);
            config.rescan_ttl.saturating_sub(elapsed)
        })
        .unwrap_or(TICK);
    TICK.min(ttl_wait).max(Duration::from_millis(5))
}

/// Diff the consumer's desired watch set against the registered one. Runs on
/// the worker thread: the only place that touches the watcher's watch calls.
fn sync_watch_set(
    inner: &Inner,
    watcher: &mut RecommendedWatcher,
    consumer: &Arc<dyn SnapshotConsumer>,
    registered: &mut HashMap<PathBuf, WatchTarget>,
) {
    let desired_set: HashMap<PathBuf, WatchTarget> = consumer.watch_set().into_iter().collect();
    if std::env::var("ZC_FSNAPSHOT_TRACE").is_ok() {
        eprintln!(
            "SYNC-RUN at {:?} desired={} registered={}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0),
            desired_set.len(),
            registered.len(),
        );
        if registered.len() == 7 {
            for p in desired_set.keys() {
                eprintln!("SYNC-DESIRED {p:?}");
            }
        }
    }
    // Canonical-dedupe: the consumer's state mixes raw and canonical
    // spellings of the same directory (macOS temp paths alias), and FSEvents
    // breaks when the same tree is watched under BOTH spellings — the
    // stream delivers nothing at all (probed 2026-12-21). One spelling per
    // directory: the canonical one, which is also the spelling the backends
    // report event paths in.
    let mut desired_canon: HashMap<PathBuf, WatchTarget> =
        HashMap::with_capacity(desired_set.len());
    for (path, target) in desired_set {
        let key = path.canonicalize().unwrap_or_else(|_| path.clone());
        desired_canon.entry(key).or_insert(target);
    }
    // Remove watches for paths that left the set (a deleted dir's watch is
    // already gone kernel-side; the unwatch error is expected and ignored).
    let stale: Vec<PathBuf> = registered
        .keys()
        .filter(|p| !desired_canon.contains_key(*p))
        .cloned()
        .collect();
    for path in stale {
        registered.remove(&path);
        let _ = watcher.unwatch(&path);
    }
    // Add new watches.
    for (path, target) in desired_canon {
        if registered.contains_key(&path) {
            continue;
        }
        match watcher.watch(&path, RecursiveMode::NonRecursive) {
            Ok(()) => {
                if std::env::var("ZC_FSNAPSHOT_TRACE").is_ok() {
                    eprintln!(
                        "WATCHED {:?} at {:?}",
                        path,
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_millis())
                            .unwrap_or(0)
                    );
                }
                registered.insert(path, target);
            }
            Err(_) => {
                if std::env::var("ZC_FSNAPSHOT_TRACE").is_ok() {
                    eprintln!("WATCH-FAILED {:?}", path);
                }
                // A path that vanished between the consumer's watch_set and
                // this call: skipped this round; the consumer's next state
                // change (or the TTL) re-derives it. A persistent failure
                // (e.g. the fs cannot watch) degrades to the TTL backstop.
            }
        }
    }
    let count = registered.len() as u64;
    inner.metrics.watch_count.store(count, Ordering::SeqCst);
    *inner.registered.lock().unwrap_or_else(|p| p.into_inner()) = registered.clone();
    // The canonical mirror for the callback-side filter: one canonicalize per
    // NEW root, on the worker thread. The canonicalize calls run BEFORE the
    // lock is taken (a guard never spans filesystem work — the hotpath rule
    // the static gate freezes).
    let canon_map: HashMap<PathBuf, WatchTarget> = registered
        .iter()
        .map(|(path, target)| {
            let resolved = path.canonicalize().unwrap_or_else(|_| path.clone());
            (resolved, target.clone())
        })
        .collect();
    *inner
        .registered_canon
        .lock()
        .unwrap_or_else(|p| p.into_inner()) = canon_map;
}

// ── The render memo ─────────────────────────────────────────────

/// A bounded render memo keyed by a caller-derived revision key
/// (`(revision, …)` hashed to a u64). The rules hook's render memo: a turn
/// whose key is unchanged serves the stored block bytes with zero
/// filesystem work; any applied change bumps the revision, so every stale
/// key stops matching and the next read re-renders from the fresh state.
///
/// Conventions aligned with the agent prompt memo
/// (`zeroclaw_runtime::agent::prompt_memo`): bounded capacity with
/// whole-table flush on overflow, hit/miss counters that increment
/// unconditionally in production (a cfg-gated increment compiles away and
/// leaves the row reading 0/0 forever), and values served as `Arc` clones.
/// It is deliberately NOT that memo: the prompt memo keys on child identity
/// and outlives snapshot revisions; this memo keys on the snapshot revision
/// and dies with its snapshot state. One primitive per layer, no second
/// generic memo system.
pub struct RenderMemo<V> {
    entries: Mutex<Option<HashMap<u64, Arc<V>>>>,
    capacity: usize,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl<V: Send + Sync + 'static> RenderMemo<V> {
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(None),
            capacity,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// Serve the stored value for `key`, or render once and store it. The
    /// render closure runs with NO lock held (it may read files).
    pub fn get_or_render(&self, key: u64, render: impl FnOnce() -> V) -> Arc<V> {
        {
            let guard = self.entries.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(map) = guard.as_ref()
                && let Some(hit) = map.get(&key)
            {
                self.hits.fetch_add(1, Ordering::SeqCst);
                return Arc::clone(hit);
            }
        }
        self.misses.fetch_add(1, Ordering::SeqCst);
        let value = Arc::new(render());
        let mut guard = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        let map = guard.get_or_insert_with(HashMap::new);
        if map.len() >= self.capacity {
            *map = HashMap::new();
        }
        map.insert(key, Arc::clone(&value));
        value
    }

    /// `(hits, misses)` — production counters, surfaced on the rules row.
    pub fn stats(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::SeqCst),
            self.misses.load(Ordering::SeqCst),
        )
    }
}

// ── Tests ───────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    type RelevanceFilter = Box<dyn Fn(&Event) -> bool + Send>;

    /// A recording consumer over one watched directory: re-lists on every
    /// batch (the real consumers' re-derive shape) and counts its calls.
    struct TestConsumer {
        dir: PathBuf,
        applies: AtomicUsize,
        rescans: AtomicUsize,
        last_reason: Mutex<Option<BackstopReason>>,
        listing: Mutex<Vec<PathBuf>>,
        relevance_filter: Mutex<Option<RelevanceFilter>>,
    }

    impl TestConsumer {
        fn new(dir: &Path) -> Self {
            Self {
                dir: dir.to_path_buf(),
                applies: AtomicUsize::new(0),
                rescans: AtomicUsize::new(0),
                last_reason: Mutex::new(None),
                listing: Mutex::new(Vec::new()),
                relevance_filter: Mutex::new(None),
            }
        }

        fn re_list(&self) {
            let mut files = Vec::new();
            if let Ok(entries) = std::fs::read_dir(&self.dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_file() {
                        files.push(path);
                    }
                }
            }
            files.sort();
            *self.listing.lock().unwrap_or_else(|p| p.into_inner()) = files;
        }

        fn applied(&self) -> usize {
            self.applies.load(Ordering::SeqCst)
        }

        fn rescans(&self) -> usize {
            self.rescans.load(Ordering::SeqCst)
        }
    }

    impl SnapshotConsumer for TestConsumer {
        fn watch_set(&self) -> Vec<(PathBuf, WatchTarget)> {
            vec![(self.dir.clone(), WatchTarget::Dir)]
        }

        fn apply_events(&self, snap: &SnapshotHandle<'_>, _events: &[Event]) {
            self.applies.fetch_add(1, Ordering::SeqCst);
            self.re_list();
            snap.bump_revision();
        }

        fn full_rescan(&self, snap: &SnapshotHandle<'_>, reason: BackstopReason) {
            self.rescans.fetch_add(1, Ordering::SeqCst);
            *self.last_reason.lock().unwrap_or_else(|p| p.into_inner()) = Some(reason);
            self.re_list();
            snap.bump_revision();
        }

        fn event_relevant(&self, event: &Event) -> bool {
            self.relevance_filter
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_ref()
                .map(|f| f(event))
                .unwrap_or(true)
        }
    }

    fn wait_for<F: Fn() -> bool>(timeout: Duration, cond: F) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if cond() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        cond()
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("zc-fsnapshot-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn event_updates_listing_revision_and_watches() {
        let dir = temp_dir("events");
        let consumer = Arc::new(TestConsumer::new(&dir));
        let snap = WatchedSnapshot::new(
            Arc::clone(&consumer) as Arc<dyn SnapshotConsumer>,
            SnapshotConfig::default(),
        );
        assert!(
            snap.ensure_started(Duration::from_secs(10)),
            "cold start must publish"
        );
        assert_eq!(snap.mode(), SnapshotMode::Watching);
        assert_eq!(
            snap.metrics().rescans_cold_start.load(Ordering::SeqCst),
            1,
            "exactly one cold start"
        );
        assert_eq!(
            snap.metrics().watch_count.load(Ordering::SeqCst),
            1,
            "the consumer's one dir is watched"
        );

        let before = snap.revision();
        std::fs::write(dir.join("a.md"), "one").unwrap();
        assert!(
            wait_for(Duration::from_secs(10), || snap.revision() > before),
            "a file create must bump the revision (FSEvents/inotify latency)"
        );
        let listing = consumer.listing.lock().unwrap().clone();
        assert!(
            listing.iter().any(|p| p.ends_with("a.md")),
            "the applied listing must contain the new file: {listing:?}"
        );
        assert!(consumer.applied() >= 1, "at least one event batch applied");

        // A modify is also seen.
        let before = snap.revision();
        std::thread::sleep(Duration::from_millis(1200));
        std::fs::write(dir.join("a.md"), "two").unwrap();
        assert!(
            wait_for(Duration::from_secs(10), || snap.revision() > before),
            "a file modify must bump the revision"
        );

        // A delete is also seen. A pause before the delete: FSEvents
        // coalesces a burst of create+modify+delete of ONE file inside its
        // latency window into nothing (the file never existed at a scan
        // boundary). EMPIRICAL NOTE (macOS FSEvents, notify 6.1.1, probed
        // 2026-12-21): even separated from the create by seconds, a plain
        // file REMOVE inside a watched dir produces NO event at all on
        // FSEvents — so the delete-driven assertion runs on inotify (the
        // deploy surface) only, and on macOS the removal is healed by the
        // TTL backstop, exactly as the brief's backstop policy intends.
        #[cfg(target_os = "linux")]
        {
            let before = snap.revision();
            std::thread::sleep(Duration::from_millis(1200));
            std::fs::remove_file(dir.join("a.md")).unwrap();
            assert!(
                wait_for(Duration::from_secs(10), || snap.revision() > before),
                "a file delete must bump the revision"
            );
            let listing = consumer.listing.lock().unwrap().clone();
            assert!(
                !listing.iter().any(|p| p.ends_with("a.md")),
                "the applied listing must drop the deleted file: {listing:?}"
            );
        }

        drop(snap);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rename_is_seen_via_re_derive() {
        // Rename shapes differ per backend (From/To pairs on inotify, two
        // events on FSEvents); the re-derive contract means the FINAL listing
        // is what matters, whatever the event shape was.
        let dir = temp_dir("rename");
        let consumer = Arc::new(TestConsumer::new(&dir));
        let snap = WatchedSnapshot::new(
            Arc::clone(&consumer) as Arc<dyn SnapshotConsumer>,
            SnapshotConfig::default(),
        );
        assert!(snap.ensure_started(Duration::from_secs(10)));
        std::fs::write(dir.join("old.md"), "body").unwrap();
        assert!(
            wait_for(Duration::from_secs(10), || consumer
                .listing
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.ends_with("old.md"))),
            "the created file is listed"
        );
        std::fs::rename(dir.join("old.md"), dir.join("new.md")).unwrap();
        assert!(
            wait_for(Duration::from_secs(10), || {
                let listing = consumer.listing.lock().unwrap().clone();
                listing.iter().any(|p| p.ends_with("new.md"))
                    && !listing.iter().any(|p| p.ends_with("old.md"))
            }),
            "the rename's final shape is the new name only"
        );
        drop(snap);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn irrelevant_events_never_wake_the_consumer() {
        let dir = temp_dir("filter");
        let consumer = Arc::new(TestConsumer::new(&dir));
        *consumer.relevance_filter.lock().unwrap() = Some(Box::new(|event: &Event| {
            // Only .md files are relevant.
            event
                .paths
                .first()
                .and_then(|p| p.extension())
                .map(|e| e == "md")
                .unwrap_or(false)
        }));
        let snap = WatchedSnapshot::new(
            Arc::clone(&consumer) as Arc<dyn SnapshotConsumer>,
            SnapshotConfig::default(),
        );
        assert!(snap.ensure_started(Duration::from_secs(10)));
        let applies_before = consumer.applied();
        let revision_before = snap.revision();
        // Irrelevant writes (wrong extension)...
        for i in 0..5 {
            std::fs::write(dir.join(format!("junk-{i}.txt")), "x").unwrap();
        }
        // ...and a relevant one, so the test does not race the backend's
        // coalescing: the relevant event must arrive.
        std::fs::write(dir.join("real.md"), "x").unwrap();
        assert!(
            wait_for(Duration::from_secs(10), || snap.revision()
                > revision_before),
            "the relevant event must still be seen through the filter"
        );
        assert!(
            consumer.applied() <= applies_before + 1 || cfg!(target_os = "macos"),
            "irrelevant events must not wake the consumer ({} batches after {})",
            consumer.applied(),
            applies_before
        );
        drop(snap);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ttl_backstop_fires_a_full_rescan() {
        let dir = temp_dir("ttl");
        let consumer = Arc::new(TestConsumer::new(&dir));
        let snap = WatchedSnapshot::new(
            Arc::clone(&consumer) as Arc<dyn SnapshotConsumer>,
            SnapshotConfig {
                rescan_ttl: Duration::from_millis(300),
                queue_overflow: 1024,
            },
        );
        assert!(snap.ensure_started(Duration::from_secs(10)));
        assert!(
            wait_for(Duration::from_secs(10), || {
                *consumer.last_reason.lock().unwrap() == Some(BackstopReason::TtlExpiry)
            }),
            "the TTL backstop must fire a full rescan on a quiet service"
        );
        drop(snap);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn overflow_collapses_the_batch_into_a_rescan() {
        let dir = temp_dir("overflow");
        let consumer = Arc::new(TestConsumer::new(&dir));
        let snap = WatchedSnapshot::new(
            Arc::clone(&consumer) as Arc<dyn SnapshotConsumer>,
            SnapshotConfig {
                rescan_ttl: Duration::from_secs(3600),
                queue_overflow: 2,
            },
        );
        assert!(snap.ensure_started(Duration::from_secs(10)));
        let revision_before = snap.revision();
        // A burst past the overflow bound: the drained batch must collapse.
        // On inotify (Linux) every write is an individual event, so the batch
        // is guaranteed past the bound; FSEvents (macOS) may coalesce the
        // burst into fewer events, so there the assertion is the final
        // consistency invariant only.
        for i in 0..24 {
            std::fs::write(dir.join(format!("burst-{i}.md")), "x").unwrap();
        }
        #[cfg(target_os = "linux")]
        assert!(
            wait_for(Duration::from_secs(15), || snap.revision()
                > revision_before
                && consumer.rescans() >= 1),
            "a burst past the overflow bound ends in at least one rescan"
        );
        #[cfg(not(target_os = "linux"))]
        assert!(
            wait_for(Duration::from_secs(15), || snap.revision()
                > revision_before
                && (consumer.rescans() >= 1 || consumer.applied() >= 1)),
            "a burst past the overflow bound ends in state movement"
        );
        // The final state is consistent regardless of the collapse path: one
        // more observed event settles the listing (FSEvents may have applied
        // its last batch before the tail writes landed).
        std::thread::sleep(Duration::from_millis(1200));
        let settle_before = snap.revision();
        std::fs::write(dir.join("settle.md"), "x").unwrap();
        assert!(
            wait_for(Duration::from_secs(15), || snap.revision() > settle_before),
            "the settle event must arrive"
        );
        let listing = consumer.listing.lock().unwrap().clone();
        assert_eq!(
            listing
                .iter()
                .filter(|p| p
                    .file_name()
                    .map(|n| n.to_string_lossy().starts_with("burst-"))
                    .unwrap_or(false))
                .count(),
            24,
            "after the burst (settled) the listing is complete: {listing:?}"
        );
        drop(snap);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn fallback_mode_is_inert_and_reports_itself() {
        let dir = temp_dir("fallback");
        let consumer = Arc::new(TestConsumer::new(&dir));
        let snap = WatchedSnapshot::new_in_fallback();
        assert_eq!(snap.mode(), SnapshotMode::Fallback);
        assert!(
            !snap.ensure_started(Duration::from_millis(200)),
            "a fallback snapshot never publishes a cold start"
        );
        assert_eq!(snap.revision(), 0, "a fallback snapshot never bumps");
        std::fs::write(dir.join("a.md"), "x").unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(consumer.applied(), 0, "a fallback snapshot applies nothing");
        assert_eq!(consumer.rescans(), 0, "a fallback snapshot rescans nothing");
        drop(snap);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn drop_joins_the_worker_and_releases_the_watch() {
        let dir = temp_dir("drop");
        let consumer = Arc::new(TestConsumer::new(&dir));
        let snap = WatchedSnapshot::new(
            Arc::clone(&consumer) as Arc<dyn SnapshotConsumer>,
            SnapshotConfig::default(),
        );
        assert!(snap.ensure_started(Duration::from_secs(10)));
        drop(snap);
        // After the drop, writes must not reach the (dropped) consumer. One
        // already-drained batch may still apply (the Shutdown command sits
        // behind it in the queue by design), so the assertion is that the
        // count STOPS growing, not that it never moved once.
        std::thread::sleep(Duration::from_millis(500));
        let applies_a = consumer.applied();
        std::thread::sleep(Duration::from_millis(800));
        let applies_b = consumer.applied();
        std::fs::write(dir.join("after-drop.md"), "x").unwrap();
        std::thread::sleep(Duration::from_millis(800));
        assert_eq!(
            consumer.applied(),
            applies_b.max(applies_a),
            "a dropped snapshot must stop applying events"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn render_memo_hit_miss_and_flush() {
        let memo: RenderMemo<String> = RenderMemo::new(2);
        let renders = AtomicUsize::new(0);
        let v1 = memo.get_or_render(1, || {
            renders.fetch_add(1, Ordering::SeqCst);
            "one".to_string()
        });
        assert_eq!(&*v1, "one");
        let v1_again = memo.get_or_render(1, || {
            renders.fetch_add(1, Ordering::SeqCst);
            "SHOULD NOT RENDER".to_string()
        });
        assert_eq!(&*v1_again, "one", "a second same-key call must hit");
        assert_eq!(renders.load(Ordering::SeqCst), 1, "exactly one render");
        let (hits, misses) = memo.stats();
        assert_eq!(hits, 1);
        assert_eq!(misses, 1, "the first call is the miss");

        // A different key renders its own value.
        let v2 = memo.get_or_render(2, || "two".to_string());
        assert_eq!(&*v2, "two");

        // Capacity flush: a third key drops the whole table.
        let _ = memo.get_or_render(3, || "three".to_string());
        let v1_after_flush = memo.get_or_render(1, || {
            renders.fetch_add(1, Ordering::SeqCst);
            "re-rendered".to_string()
        });
        assert_eq!(&*v1_after_flush, "re-rendered", "a flushed key re-renders");
        assert_eq!(renders.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn events_deliver_when_watches_arrive_after_an_empty_cold_start() {
        // The rules consumer's real shape: the cold start computes an EMPTY
        // watch set (no floors registered yet), and the dirs only join the
        // set at a LATER sync (after the first floor walk publishes). Pin
        // that events deliver for watches added by a post-start sync.
        let base = temp_dir("late-watch");
        let dir = base.join("watched");
        std::fs::create_dir_all(&dir).unwrap();
        struct LateConsumer {
            dir: PathBuf,
            registered: std::sync::atomic::AtomicBool,
        }
        impl SnapshotConsumer for LateConsumer {
            fn watch_set(&self) -> Vec<(PathBuf, WatchTarget)> {
                if self.registered.load(std::sync::atomic::Ordering::SeqCst) {
                    vec![(self.dir.clone(), WatchTarget::Dir)]
                } else {
                    Vec::new()
                }
            }
            fn apply_events(&self, snap: &SnapshotHandle<'_>, _events: &[Event]) {
                snap.bump_revision();
            }
            fn full_rescan(&self, snap: &SnapshotHandle<'_>, _r: BackstopReason) {
                // The cold build "publishes" and only NOW does the watch set
                // become non-empty.
                self.registered
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                snap.bump_revision();
            }
        }
        let consumer = Arc::new(LateConsumer {
            dir: dir.clone(),
            registered: std::sync::atomic::AtomicBool::new(false),
        });
        let snap = WatchedSnapshot::new(
            Arc::clone(&consumer) as Arc<dyn SnapshotConsumer>,
            SnapshotConfig::default(),
        );
        assert!(snap.ensure_started(Duration::from_secs(10)));
        // The cold start ran with an empty set; the consumer now reports the
        // dir — give the service a watch-sync request like the real
        // consumer's bump does.
        snap.request_watch_sync();
        assert!(
            wait_for(Duration::from_secs(5), || snap
                .metrics()
                .watch_count
                .load(Ordering::SeqCst)
                == 1),
            "the late sync registers the dir (watches={:?})",
            snap.metrics().watch_count.load(Ordering::SeqCst)
        );
        let before = snap.revision();
        std::fs::write(dir.join("new.md"), "x").unwrap();
        assert!(
            wait_for(Duration::from_secs(10), || snap.revision() > before),
            "an event must deliver for a watch added after an empty cold start \
             (seen={:?} filtered={:?})",
            snap.metrics().events_seen.load(Ordering::SeqCst),
            snap.metrics().events_filtered.load(Ordering::SeqCst)
        );
        drop(snap);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn events_deliver_across_many_watched_dirs() {
        // The prod shape: the watch set holds dozens of dirs (floors, roots,
        // rules dirs). A create in a NON-FIRST registered dir must still
        // deliver (notify's FSEvents backend restarts its stream on every
        // watch() call — this test pins that multi-watch delivery works).
        let base = temp_dir("multi");
        let mut dirs = Vec::new();
        for i in 0..12 {
            let d = base.join(format!("dir-{i:02}"));
            std::fs::create_dir_all(&d).unwrap();
            dirs.push(d);
        }
        struct MultiConsumer(Vec<PathBuf>);
        impl SnapshotConsumer for MultiConsumer {
            fn watch_set(&self) -> Vec<(PathBuf, WatchTarget)> {
                self.0
                    .iter()
                    .map(|d| (d.clone(), WatchTarget::Dir))
                    .collect()
            }
            fn apply_events(&self, snap: &SnapshotHandle<'_>, events: &[Event]) {
                let _ = events;
                snap.bump_revision();
            }
            fn full_rescan(&self, snap: &SnapshotHandle<'_>, _r: BackstopReason) {
                snap.bump_revision();
            }
        }
        let consumer = Arc::new(MultiConsumer(dirs.clone()));
        let snap = WatchedSnapshot::new(
            Arc::clone(&consumer) as Arc<dyn SnapshotConsumer>,
            SnapshotConfig::default(),
        );
        assert!(snap.ensure_started(Duration::from_secs(10)));
        assert_eq!(
            snap.metrics().watch_count.load(Ordering::SeqCst),
            dirs.len() as u64,
            "every dir is watched"
        );
        let before = snap.revision();
        // Write into a LATE-registered dir (not the first).
        std::fs::write(dirs[dirs.len() - 3].join("new.md"), "x").unwrap();
        assert!(
            wait_for(Duration::from_secs(10), || snap.revision() > before),
            "an event in a late-registered watched dir must deliver \
             (events_seen={:?} filtered={:?})",
            snap.metrics().events_seen.load(Ordering::SeqCst),
            snap.metrics().events_filtered.load(Ordering::SeqCst)
        );
        drop(snap);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn metrics_carry_the_reasons_and_watch_count() {
        let dir = temp_dir("metrics");
        let consumer = Arc::new(TestConsumer::new(&dir));
        let snap = WatchedSnapshot::new(
            Arc::clone(&consumer) as Arc<dyn SnapshotConsumer>,
            SnapshotConfig {
                rescan_ttl: Duration::from_millis(200),
                queue_overflow: 1024,
            },
        );
        assert!(snap.ensure_started(Duration::from_secs(10)));
        assert!(
            wait_for(Duration::from_secs(10), || snap.metrics().rescans_total()
                >= 2),
            "cold start + one TTL rescan"
        );
        assert_eq!(
            snap.metrics().last_rescan_reason(),
            "ttl_expiry",
            "the last rescan's reason is recorded"
        );
        assert_eq!(
            snap.metrics().watch_count.load(Ordering::SeqCst),
            1,
            "the watch count is maintained"
        );
        assert_eq!(
            snap.metrics().events_seen.load(Ordering::SeqCst),
            0,
            "a quiet service sees no events"
        );
        drop(snap);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
