//! The rules hook's watched-snapshot consumer: the event-maintained state
//! every per-turn rules-hook read serves from.
//!
//! The V45 engine (the fallback in [`rules`], kept intact for the degraded
//! mode) re-derived its freshness per turn: ~2-3k stat syscalls over the
//! recorded markers (twice per build — once for the rules discovery, once for
//! the AGENTS.md discovery), a readdir of every rules dir, one
//! `git rev-parse` spawn per in-play path, and the per-file body-cache
//! stamps. This module replaces that per-turn tax with an event-maintained
//! copy of the same state:
//!
//! - the per-floor discovery (repo roots, AGENTS.md sets) built by the SAME
//!   bounded walk the V45 engine runs (`walk_floor_bounded`), published once,
//!   maintained by watch events, re-walked on structural events and by the
//!   TTL backstop;
//! - the rules-dir listings (global, workspace, per-root) listed once and
//!   re-listed only when an event lands under them, with only changed files
//!   re-read and re-parsed (stamp diff: nanosecond mtime + size, the V45
//!   body-cache contract);
//! - the AGENTS.md bodies read once and re-read only on an event touching
//!   their directory;
//! - a render memo keyed on the snapshot revision (+ the turn-shape key), so
//!   a turn whose inputs are unchanged serves the previous block bytes with
//!   ZERO filesystem work (the hit path the lane is measured on).
//!
//! Semantics kept from V45 (the fixture equivalence contract): the same
//! bounded walk and its truncation budget, the same root set (walk-discovered
//! plus the workspace-is-a-repo git fallback, folded into the walk publish),
//! the same on-demand ancestral nested-marker discovery from in-play paths,
//! the same repo-wins/deepest-wins dedup inputs, and the same rendered block.
//! Accepted differences (documented in the design note and the lineage row):
//! content/listing freshness lands within the event latency (~250 ms) instead
//! of the same turn; a git toplevel ABOVE the workspace floor is no longer
//! resolved per turn by a spawn — the in-memory longest-prefix root map and
//! the stat-only ancestor walk resolve in-play paths instead.
//!
//! Lock discipline: every lock here guards map operations only — no lock is
//! held across any filesystem call (the repo's hotpath rule; the static lock
//! gate scans this tree).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use zeroclaw_infra::fsnapshot::{
    BackstopReason, Event, RenderMemo, SnapshotConfig, SnapshotConsumer, SnapshotMode, WatchTarget,
    WatchedSnapshot,
};

use super::rules::{
    DiscoveryEmit, DiscoveryRead, SHALLOW_ROOT_SCAN_DEPTH, body_cache_stamp, canon, is_pruned_dir,
    log_once, mtime_secs, parse_frontmatter, split_frontmatter, walk_budget_in_effect,
    walk_floor_bounded,
};

/// The stamped parse of one rules file: what `load_rule` served from its
/// body cache, moved into the catalog. `mtime_secs` feeds the recency
/// ordering; the stamp feeds the event-path change detection.
#[derive(Debug, Clone)]
pub(crate) struct RuleEntry {
    pub frontmatter: super::rules::RuleFrontmatter,
    pub body: String,
    pub mtime_nanos: u128,
    pub size: u64,
    pub mtime_secs: u64,
}

/// The read of one AGENTS.md body (same stamping contract).
#[derive(Debug, Clone)]
pub(crate) struct AgentsEntry {
    pub body: String,
    pub mtime_nanos: u128,
    pub size: u64,
}

/// One rules directory's maintained listing: existence, the file list
/// (recursive, the `scan_rules_dir` shape), and the per-file stamps the
/// event path diffs against. The PARSED entries live in the shared catalog
/// keyed by path.
#[derive(Debug, Clone, Default)]
pub(crate) struct DirListing {
    pub exists: bool,
    pub files: Vec<PathBuf>,
    /// `(mtime nanos, size)` per file at last listing.
    pub stamps: HashMap<PathBuf, (u128, u64)>,
    /// The directory's own mtime (unix secs) at last listing — the V45
    /// engine re-stats this per turn to order repo roots; the events
    /// maintain it here instead.
    pub dir_mtime_secs: u64,
}

/// One floor's event-maintained discovery — the snapshot's counterpart of
/// the V45 `DiscoveryEntry`, minus the marker list (no stat validation needs
/// it) and with the roots' rules-dir mtimes recorded for the ordering.
#[derive(Debug, Clone, Default)]
pub(crate) struct FloorDiscovery {
    /// The discovered repo roots (canonical), as the walk produced them.
    pub roots: Vec<PathBuf>,
    /// Every discovered `AGENTS.md` path (absolute), from the walk.
    pub agents_md: Vec<PathBuf>,
    /// The walk that produced this floor hit its budget (the served
    /// manifest is partial).
    pub truncated: bool,
    /// Entries the producing walk read before it stopped.
    pub visited_entries: u64,
}

// ── The state ───────────────────────────────────────────────────

/// The rules hook's snapshot state: one per process, shared by every
/// `HookRunner` construction site. All per-turn reads are map operations
/// over this state plus one atomic revision load.
pub(crate) struct RulesSnapshotState {
    service: OnceLockService,
    /// Parsed rules corpus, keyed by file path.
    rules_entries: RwLock<HashMap<PathBuf, Arc<RuleEntry>>>,
    /// AGENTS.md bodies, keyed by file path.
    agents_entries: RwLock<HashMap<PathBuf, Arc<AgentsEntry>>>,
    /// Maintained rules-dir listings, keyed by the rules dir.
    listings: RwLock<HashMap<PathBuf, Arc<DirListing>>>,
    /// Maintained per-floor discovery, keyed by the canonical floor.
    floors: RwLock<HashMap<PathBuf, Arc<FloorDiscovery>>>,
    /// Out-of-floor roots (in-play paths into another checkout): the
    /// recursive AGENTS.md scan the V45 engine ran PER TURN for these,
    /// cached per root and maintained by events.
    external_agents: RwLock<HashMap<PathBuf, Vec<(PathBuf, bool)>>>,
    /// The single-flight slots of in-flight floor walks (the V45 shape).
    walk_slots: Mutex<HashMap<PathBuf, Arc<WalkSlot>>>,
    /// The render memo (revision-keyed; the value is the rules block build).
    memo: RenderMemo<super::rules::BlockBuild>,
    /// Telemetry for the OTel attrs (atomics — never locked).
    refinement_registrations: AtomicU64,
}

/// The service handle, late-bound: the state is created before the watcher
/// (the consumer is the state), so the handle lands in a cell afterwards.
struct OnceLockService(std::sync::OnceLock<Arc<WatchedSnapshot>>);

impl OnceLockService {
    fn get(&self) -> Option<&Arc<WatchedSnapshot>> {
        self.0.get()
    }
}

/// The completion slot of one in-flight floor walk (the V45 `WalkSlot`):
/// waiters park on the condvar until the walk publishes.
#[derive(Debug)]
struct WalkSlot {
    done: Mutex<bool>,
    cv: std::sync::Condvar,
}

impl WalkSlot {
    fn new() -> Self {
        Self {
            done: Mutex::new(false),
            cv: std::sync::Condvar::new(),
        }
    }

    fn complete(&self) {
        *self.done.lock().unwrap_or_else(|p| p.into_inner()) = true;
        self.cv.notify_all();
    }
}

// ── Process-global state ────────────────────────────────────────

static SNAPSHOT_STATE: Mutex<Option<Arc<RulesSnapshotState>>> = Mutex::new(None);

fn snapshot_state_slot() -> &'static Mutex<Option<Arc<RulesSnapshotState>>> {
    &SNAPSHOT_STATE
}

/// Get (or lazily build) the process-global snapshot state. The service is
/// built with the state as its consumer; on a watcher start failure the
/// service degrades to fallback mode and every read serves the V45 engine.
pub(crate) fn snapshot_state() -> Arc<RulesSnapshotState> {
    let mut guard = snapshot_state_slot()
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if let Some(state) = guard.as_ref() {
        return Arc::clone(state);
    }
    let state = Arc::new(RulesSnapshotState::new());
    let service = if rules_snapshot_disabled() {
        WatchedSnapshot::new_in_fallback()
    } else {
        WatchedSnapshot::new(
            Arc::clone(&state) as Arc<dyn SnapshotConsumer>,
            SnapshotConfig {
                // The structural backstop: how long the event-maintained
                // state is trusted before one full rebuild. The V45 TTL
                // knob's default (3600s) — the events make the common
                // changes immediate; the TTL only bounds the unobservable.
                rescan_ttl: Duration::from_secs(3600),
                queue_overflow: 1024,
            },
        )
    };
    let service = Arc::new(service);
    state.service.0.set(Arc::clone(&service)).ok();
    *guard = Some(Arc::clone(&state));
    state
}

/// The kill switch: `ZEROCLAW_RULES_SNAPSHOT=0` disables the snapshot at
/// process level (the config knob is the per-deployment switch; this env is
/// the cheap operator override the brief asked for).
fn rules_snapshot_disabled() -> bool {
    std::env::var("ZEROCLAW_RULES_SNAPSHOT")
        .map(|v| v == "0" || v.eq_ignore_ascii_case("false"))
        .unwrap_or(false)
}

/// Test-only: drop the process-global state so a test builds its own fresh
/// snapshot (fresh service, fresh catalogs, fresh memo, fresh generation).
#[cfg(test)]
pub(crate) fn snapshot_state_reset() {
    let mut guard = snapshot_state_slot()
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if let Some(state) = guard.take() {
        state.shutdown_service();
    }
}

/// Test-only serialization for the tests that REPLACE the process-global
/// snapshot state (reset / force-fallback): without it, one test's reset
/// races another test's in-flight reads. Non-snapshot tests never touch
/// the global state's lifecycle and are unaffected.
#[cfg(test)]
pub(crate) static SNAPSHOT_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Test-only: force the process-global state into FALLBACK mode (a watcher
/// that could not start) so a test can pin the degraded path — the hook
/// serves the V45 engine and never consults the render memo.
#[cfg(test)]
pub(crate) fn snapshot_state_force_fallback_for_test() {
    let mut guard = snapshot_state_slot()
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let state = Arc::new(RulesSnapshotState::new());
    let service = WatchedSnapshot::new_in_fallback();
    let service = Arc::new(service);
    state.service.0.set(Arc::clone(&service)).ok();
    *guard = Some(state);
}

/// Test-only: the I/O probe's totals `(stats, reads, readdirs, spawns)` for
/// the hit-path syscall assertion.
#[cfg(test)]
pub(crate) fn io_probe_snapshot_totals() -> (u64, u64, u64, u64) {
    io_probe::snapshot()
}

impl RulesSnapshotState {
    fn new() -> Self {
        Self {
            service: OnceLockService(std::sync::OnceLock::new()),
            rules_entries: RwLock::new(HashMap::new()),
            agents_entries: RwLock::new(HashMap::new()),
            listings: RwLock::new(HashMap::new()),
            floors: RwLock::new(HashMap::new()),
            external_agents: RwLock::new(HashMap::new()),
            walk_slots: Mutex::new(HashMap::new()),
            memo: RenderMemo::new(128),
            refinement_registrations: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    fn shutdown_service(&self) {
        if let Some(service) = self.service.get() {
            service.shutdown();
        }
    }

    /// The service's mode — the engagement check every read makes first.
    pub(crate) fn mode(&self) -> SnapshotMode {
        self.service
            .get()
            .map(|s| s.mode())
            .unwrap_or(SnapshotMode::Fallback)
    }

    /// The snapshot revision (0 in fallback mode — the fallback path never
    /// consults the memo).
    pub(crate) fn revision(&self) -> u64 {
        self.service.get().map(|s| s.revision()).unwrap_or(0)
    }

    pub(crate) fn memo_stats(&self) -> (u64, u64) {
        self.memo.stats()
    }

    /// The service metrics for the OTel attrs (watch count, backstop state).
    pub(crate) fn service_metrics(&self) -> Option<&zeroclaw_infra::fsnapshot::SnapshotMetrics> {
        self.service.get().map(|s| s.metrics())
    }
}

// ── The read path ───────────────────────────────────────────────

impl RulesSnapshotState {
    /// One floor discovery read in snapshot mode: serve the maintained floor
    /// state — zero stats, zero readdirs, zero spawns on the steady path.
    /// A cold floor runs the SAME bounded walk the V45 engine runs, on a
    /// dedicated thread, and this caller joins it (single-flight).
    ///
    /// Returns `None` when the snapshot cannot serve (fallback mode, or the
    /// cold join timed out) — the caller falls back to the V45 engine for
    /// that read.
    pub(crate) fn read_floor(
        &self,
        floor: &Path,
        ttl: Duration,
        emit: Option<&DiscoveryEmit>,
    ) -> Option<DiscoveryRead> {
        if self.mode() != SnapshotMode::Watching {
            return None;
        }
        let key = canon(floor);
        let t0 = Instant::now();

        // The floor's state, or a cold build.
        let existing = self
            .floors
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&key)
            .cloned();
        let (state, walked) = match existing {
            Some(state) => (state, false),
            None => {
                // Cold: join the single-flight walk (the V45 WalkCold shape).
                let slot = {
                    let mut slots = self.walk_slots.lock().unwrap_or_else(|p| p.into_inner());
                    if let Some(slot) = slots.get(&key).cloned() {
                        slot
                    } else {
                        let slot = Arc::new(WalkSlot::new());
                        slots.insert(key.clone(), Arc::clone(&slot));
                        // Spawn the walk on a dedicated thread — never on the
                        // caller's thread (which may be a tokio worker).
                        Self::spawn_floor_walk_detached(
                            floor.to_path_buf(),
                            key.clone(),
                            slot.clone(),
                        );
                        slot
                    }
                };
                // Join with the SAME grace the V45 cold join uses: the walk
                // is bounded by its own budget (5s); give it room.
                let deadline = Instant::now() + Duration::from_secs(30);
                let joined = walk_slot_wait_deadline(&slot, deadline);
                if !joined {
                    // The walk did not publish in time: serve nothing, let
                    // the caller fall back (its own read path decides).
                    return None;
                }
                let state = self
                    .floors
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .get(&key)
                    .cloned()
                    .unwrap_or_default();
                (state, true)
            }
        };

        let wait_ms = t0.elapsed().as_millis();
        let read = DiscoveryRead {
            roots: state.roots.clone(),
            agents_md: state.agents_md.clone(),
            walked,
            cache_hit: !walked,
            stale_served: false,
            joined: walked,
            walk_ms: if walked { wait_ms } else { 0 },
            wait_ms,
            truncated: state.truncated,
            visited_entries: state.visited_entries,
        };
        // Snapshot mode never expires a floor on the read path: the TTL
        // backstop lives in the service (its own rebuild), and events
        // maintain the state. The `ttl` parameter stays for signature
        // parity with the fallback engine.
        let _ = ttl;
        if let Some(e) = emit {
            e.emit_read(&read, floor, false);
        }
        Some(read)
    }

    /// The rules listing for one scope dir (map op after the first). The
    /// KEY is the CANONICAL dir: backends report canonical event paths
    /// (macOS FSEvents reports `/private/var/...`), so the classification
    /// and the state must share one spelling.
    pub(crate) fn listing(&self, dir: &Path) -> Option<Arc<DirListing>> {
        if self.mode() != SnapshotMode::Watching {
            return None;
        }
        let key = canon(dir);
        self.listings
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&key)
            .cloned()
    }

    /// Ensure a scope dir's listing exists (lazy first init on the read
    /// path — one bounded scan of a rules tree, the turn-1 cost; every
    /// later read is a map op). Returns the listing, or None when the dir
    /// does not exist (cached negative).
    pub(crate) fn ensure_listing(&self, dir: &Path) -> Option<Arc<DirListing>> {
        if self.mode() != SnapshotMode::Watching {
            return None;
        }
        if let Some(existing) = self.listing(dir) {
            return Some(existing);
        }
        let listing = list_rules_dir_with_stamps(dir);
        let exists = listing.is_some();
        let listing = listing.unwrap_or_default();
        // Parse every listed file once (the turn-1 corpus cost).
        for path in &listing.files {
            self.parse_rule_entry(path);
        }
        let arc = Arc::new(listing);
        self.listings
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(canon(dir), Arc::clone(&arc));
        if exists {
            self.bump();
        }
        Some(arc)
    }

    /// The parsed rule for one path (map op).
    pub(crate) fn rule(&self, path: &Path) -> Option<Arc<RuleEntry>> {
        self.rules_entries
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(path)
            .cloned()
    }

    /// The AGENTS.md body for one path (map op; a first-time path is read
    /// once — the on-demand ancestral discovery's first sight of a file).
    pub(crate) fn agents_body(&self, path: &Path) -> Option<Arc<AgentsEntry>> {
        // The catalog lookup drops its guard BEFORE anything else: the
        // `if let` on a lock guard keeps the guard alive across the whole
        // block (the static lock gate's shape), and the miss path below
        // does filesystem I/O — a guard must never span it.
        let cached = {
            let agents = self
                .agents_entries
                .read()
                .unwrap_or_else(|p| p.into_inner());
            agents.get(path).map(Arc::clone)
        };
        if let Some(entry) = cached {
            return Some(entry);
        }
        // First sight: read + parse once, register (the caller's discovery
        // decides whether the file participates this turn).
        let raw = io_probe::read_ok(|| std::fs::read_to_string(path)).ok()?;
        let (nanos, size) = body_cache_stamp(path).unwrap_or((0, 0));
        let entry = Arc::new(AgentsEntry {
            body: raw,
            mtime_nanos: nanos,
            size,
        });
        self.agents_entries
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(path.to_path_buf(), Arc::clone(&entry));
        self.bump();
        Some(entry)
    }

    /// The recorded rules-dir mtime for a repo root (map op; 0 when the
    /// scope was never listed — the caller's ordering treats it as oldest,
    /// matching the V45 stat fallback's `.unwrap_or(0)`).
    pub(crate) fn root_rules_mtime(&self, root: &Path) -> u64 {
        self.listing(&root.join(".agents").join("rules"))
            .map(|l| l.dir_mtime_secs)
            .unwrap_or(0)
    }

    pub(crate) fn bump(&self) {
        if let Some(service) = self.service.get() {
            service.bump_revision();
            // A state change may have registered new watch targets (a new
            // listing, a refined root): the watch set must learn about them
            // before the next event batch, not at the TTL.
            service.request_watch_sync();
        }
    }

    /// The render memo, revision-keyed. Only the snapshot mode consults it
    /// (the fallback engine's stat validation must see fresh state per turn).
    pub(crate) fn memo_get_or_render(
        &self,
        key: u64,
        render: impl FnOnce() -> super::rules::BlockBuild,
    ) -> Arc<super::rules::BlockBuild> {
        self.memo.get_or_render(key, render)
    }

    /// The in-memory longest-prefix root map lookup: the deepest known root
    /// that is an ancestor of `path` (the git spawn's per-turn replacement).
    /// Map ops only.
    pub(crate) fn longest_prefix_root(&self, path: &Path) -> Option<PathBuf> {
        let mut best: Option<(usize, PathBuf)> = None;
        {
            let floors = self.floors.read().unwrap_or_else(|p| p.into_inner());
            for state in floors.values() {
                for root in &state.roots {
                    if path.starts_with(root) {
                        let len = root.components().count();
                        if best.as_ref().map(|(l, _)| len > *l).unwrap_or(true) {
                            best = Some((len, root.clone()));
                        }
                    }
                }
            }
        }
        {
            let external = self
                .external_agents
                .read()
                .unwrap_or_else(|p| p.into_inner());
            for root in external.keys() {
                if path.starts_with(root) {
                    let len = root.components().count();
                    if best.as_ref().map(|(l, _)| len > *l).unwrap_or(true) {
                        best = Some((len, root.clone()));
                    }
                }
            }
        }
        best.map(|(_, r)| r)
    }

    /// The maintained recursive AGENTS.md scan for an out-of-floor root.
    pub(crate) fn external_agents_for(&self, root: &Path) -> Vec<(PathBuf, bool)> {
        let key = canon(root);
        if let Some(list) = self
            .external_agents
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&key)
        {
            return list.clone();
        }
        // First sight: the recursive scan the V45 engine ran per turn,
        // paid once; events maintain it afterwards.
        let list = scan_agents_md_recursive(root);
        self.external_agents
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(key, list.clone());
        self.bump();
        list
    }

    /// Re-scan an out-of-floor root (event-driven: a direct or nested
    /// change under it).
    fn rescan_external_agents(&self, root: &Path) {
        let key = canon(root);
        let fresh = scan_agents_md_recursive(root);
        let mut external = self
            .external_agents
            .write()
            .unwrap_or_else(|p| p.into_inner());
        let changed = external.get(&key).map(|old| old != &fresh).unwrap_or(true);
        if changed {
            external.insert(key, fresh);
            drop(external);
            self.bump();
        }
    }

    /// Register a repo root the in-play refinement discovered outside the
    /// walk (the "path outside the known set" case): list + parse its rules
    /// corpus, record it on its floor, register its AGENTS.md if present.
    pub(crate) fn register_refined_root(&self, floor: &Path, root: &Path) {
        let key = canon(floor);
        let root_canon = canon(root);
        let rules_dir = root_canon.join(".agents").join("rules");
        if rules_dir.is_dir() {
            self.ensure_listing(&rules_dir);
        }
        // The recursive AGENTS.md scan (the V45 per-turn cost, paid once).
        let list = scan_agents_md_recursive(&root_canon);
        for (path, _) in &list {
            let _ = self.agents_body(path);
        }
        self.external_agents
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(root_canon.clone(), list);
        let root_agents = root_canon.join("AGENTS.md");
        if root_agents.is_file() {
            let _ = self.agents_body(&root_agents);
        }
        {
            let mut floors = self.floors.write().unwrap_or_else(|p| p.into_inner());
            let entry = floors.entry(key).or_default();
            // Arc<FloorDiscovery> needs replacing on mutation: clone, edit,
            // reinsert.
            let mut updated = (**entry).clone();
            if !updated.roots.contains(&root_canon) {
                updated.roots.push(root_canon.clone());
                updated.roots.sort();
                updated.roots.dedup();
            }
            if root_agents.is_file() && !updated.agents_md.contains(&root_agents) {
                updated.agents_md.push(root_agents);
                updated.agents_md.sort();
                updated.agents_md.dedup();
            }
            *entry = Arc::new(updated);
        }
        self.refinement_registrations.fetch_add(1, Ordering::SeqCst);
        self.bump();
    }
}

fn walk_slot_wait_deadline(slot: &Arc<WalkSlot>, deadline: Instant) -> bool {
    let mut done = slot.done.lock().unwrap_or_else(|p| p.into_inner());
    while !*done {
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        let (guard, _res) = slot
            .cv
            .wait_timeout(done, deadline - now)
            .unwrap_or_else(|p| p.into_inner());
        done = guard;
    }
    true
}

// ── Listing + parsing helpers ───────────────────────────────────

/// List a rules directory tree with per-file stamps: the `scan_rules_dir`
/// shape (recursive, AGENTS.md/CLAUDE.md/copilot-instructions stems skipped,
/// symlinked dirs never followed) plus the stamp each file was listed with,
/// and the directory's own mtime.
fn list_rules_dir_with_stamps(dir: &Path) -> Option<DirListing> {
    if !io_probe::stat_ok(|| dir.is_dir()) {
        return None;
    }
    let mut files: Vec<PathBuf> = Vec::new();
    let mut stamps: HashMap<PathBuf, (u128, u64)> = HashMap::new();
    let mut seen: HashSet<PathBuf> = HashSet::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        // Symlink-safety (N6): a symlinked dir is never followed and the
        // lexical seen-set cannot alias because symlinked dirs are never
        // pushed (the V45 walk's law).
        if io_probe::stat_ok(|| {
            std::fs::symlink_metadata(&current)
                .map(|m| m.file_type().is_symlink())
                .unwrap_or(true)
        }) {
            continue;
        }
        if !seen.insert(current.clone()) {
            continue;
        }
        let Ok(entries) = io_probe::read_dir_ok(|| std::fs::read_dir(&current)) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_dir() {
                if path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .map(is_pruned_dir)
                    .unwrap_or(false)
                {
                    continue;
                }
                stack.push(path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("md") {
                let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
                if stem.eq_ignore_ascii_case("AGENTS")
                    || stem.eq_ignore_ascii_case("CLAUDE")
                    || stem.eq_ignore_ascii_case("copilot-instructions")
                {
                    continue;
                }
                if let Some(stamp) = body_cache_stamp(&path) {
                    stamps.insert(path.clone(), stamp);
                }
                files.push(path);
            }
        }
    }
    files.sort();
    files.dedup();
    let dir_mtime_secs = mtime_secs(dir).unwrap_or(0);
    Some(DirListing {
        exists: true,
        files,
        stamps,
        dir_mtime_secs,
    })
}

/// The recursive AGENTS.md scan (the V45 `scan_agents_md` shape): prune
/// names never descend, symlinked dirs are never followed, `(path,
/// is_root)` pairs with `is_root` = a direct child of `root`.
fn scan_agents_md_recursive(root: &Path) -> Vec<(PathBuf, bool)> {
    let mut out: Vec<(PathBuf, bool)> = Vec::new();
    if !io_probe::stat_ok(|| root.is_dir()) {
        return out;
    }
    let mut seen: HashSet<PathBuf> = HashSet::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(current) = stack.pop() {
        if io_probe::stat_ok(|| {
            std::fs::symlink_metadata(&current)
                .map(|m| m.file_type().is_symlink())
                .unwrap_or(true)
        }) {
            continue;
        }
        if !seen.insert(current.clone()) {
            continue;
        }
        let Ok(entries) = io_probe::read_dir_ok(|| std::fs::read_dir(&current)) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_dir() {
                if is_pruned_dir(name) || ft.is_symlink() {
                    continue;
                }
                stack.push(path);
            } else if name == "AGENTS.md" {
                let is_root = path.parent() == Some(root);
                out.push((path, is_root));
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Parse one rules file into a catalog entry (the `load_rule` parse path).
/// Returns None for unreadable / frontmatter-less / malformed files (the
/// V45 fail-open ladder — logged once per condition).
fn parse_rule_file(path: &Path) -> Option<RuleEntry> {
    let stamp = body_cache_stamp(path)?;
    let raw = match io_probe::read_ok(|| std::fs::read_to_string(path)) {
        Ok(raw) => raw,
        Err(_) => {
            log_once(
                &format!("rules-unreadable:{}", path.display()),
                "rules hook: unreadable rules file skipped",
            );
            return None;
        }
    };
    let (fm_yaml, body) = match split_frontmatter(&raw) {
        Some((fm, body)) => (fm.to_string(), body.to_string()),
        None => {
            log_once(
                &format!("rules-no-frontmatter:{}", path.display()),
                "rules hook: rules file without frontmatter skipped",
            );
            return None;
        }
    };
    let frontmatter = match parse_frontmatter(&fm_yaml) {
        Ok(fm) => fm,
        Err(e) => {
            log_once(
                &format!("rules-bad-frontmatter:{}", path.display()),
                &format!("rules hook: malformed frontmatter skipped: {e}"),
            );
            return None;
        }
    };
    Some(RuleEntry {
        frontmatter,
        body,
        mtime_nanos: stamp.0,
        size: stamp.1,
        mtime_secs: (stamp.0 / 1_000_000_000) as u64,
    })
}

impl RulesSnapshotState {
    /// Parse + insert one rules entry (idempotent). Called from the cold
    /// build, the event applier, and the lazy listing init.
    fn parse_rule_entry(&self, path: &Path) -> bool {
        if let Some(entry) = parse_rule_file(path) {
            self.rules_entries
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .insert(path.to_path_buf(), Arc::new(entry));
            return true;
        }
        false
    }
}

// ── The consumer (event + rescan side) ──────────────────────────

impl RulesSnapshotState {
    /// The paths the service should watch RIGHT NOW (map ops only): the
    /// floors, every discovered repo root, every known rules dir plus its
    /// subdirs, and the parent dir of every known AGENTS.md.
    fn compute_watch_set(&self) -> Vec<(PathBuf, WatchTarget)> {
        let mut out: Vec<(PathBuf, WatchTarget)> = Vec::new();
        let mut push = |path: PathBuf, target: WatchTarget| {
            if !path.as_os_str().is_empty() {
                out.push((path, target));
            }
        };
        {
            let floors = self.floors.read().unwrap_or_else(|p| p.into_inner());
            for (floor, state) in floors.iter() {
                push(floor.clone(), WatchTarget::Dir);
                for root in &state.roots {
                    push(root.clone(), WatchTarget::Dir);
                }
            }
        }
        {
            let listings = self.listings.read().unwrap_or_else(|p| p.into_inner());
            for (dir, listing) in listings.iter() {
                if !listing.exists {
                    continue;
                }
                push(dir.clone(), WatchTarget::Dir);
                // Subdirs of the rules tree (scan_rules_dir recurses): every
                // directory BETWEEN a listed file and the listing dir hosts
                // part of the tree. The ascent STOPS at the listing dir —
                // walking past it would register the file's ancestor chain
                // up to the filesystem root (a watch on `/` swamps the
                // stream and breaks delivery for every real target).
                let mut seen: HashSet<PathBuf> = HashSet::new();
                for file in &listing.files {
                    let mut anc = file.parent();
                    while let Some(a) = anc {
                        if a == dir.as_path() {
                            break;
                        }
                        if !a.starts_with(dir.as_path()) {
                            break;
                        }
                        if seen.insert(a.to_path_buf()) {
                            push(a.to_path_buf(), WatchTarget::Dir);
                        }
                        anc = a.parent();
                    }
                }
            }
        }
        {
            let external = self
                .external_agents
                .read()
                .unwrap_or_else(|p| p.into_inner());
            for root in external.keys() {
                push(root.clone(), WatchTarget::Dir);
                for (path, _) in external.get(root).into_iter().flatten() {
                    if let Some(parent) = path.parent() {
                        push(parent.to_path_buf(), WatchTarget::Dir);
                    }
                }
            }
        }
        {
            let agents = self
                .agents_entries
                .read()
                .unwrap_or_else(|p| p.into_inner());
            if std::env::var("ZC_FSNAPSHOT_TRACE").is_ok() {
                eprintln!(
                    "WATCHSET agents-catalog={} entries; notes-present={}",
                    agents.len(),
                    agents.keys().any(|k| k.to_string_lossy().contains("notes")),
                );
            }
            for path in agents.keys() {
                if let Some(parent) = path.parent() {
                    push(parent.to_path_buf(), WatchTarget::Dir);
                }
            }
        }
        out
    }

    /// Apply one coalesced event batch: re-list affected rules dirs, refresh
    /// affected AGENTS.md entries, and schedule one bounded re-walk per
    /// structurally-touched floor. All I/O runs with NO state lock held.
    fn apply_batch(&self, events: &[Event]) {
        // Classify the batch under no lock.
        let mut rules_dirs: HashSet<PathBuf> = HashSet::new();
        let mut agents_dirs: HashSet<PathBuf> = HashSet::new();
        let mut structural: HashSet<PathBuf> = HashSet::new(); // floors to re-walk
        let mut external_roots: HashSet<PathBuf> = HashSet::new();
        {
            let listings = self.listings.read().unwrap_or_else(|p| p.into_inner());
            let floors = self.floors.read().unwrap_or_else(|p| p.into_inner());
            let external = self
                .external_agents
                .read()
                .unwrap_or_else(|p| p.into_inner());
            for event in events {
                for raw_path in &event.paths {
                    // One canonical spelling for every classification (the
                    // backends report resolved paths; the state keys are
                    // canonical).
                    let path = canon(raw_path);
                    // (a) events under a known rules dir → re-list it.
                    for dir in listings.keys() {
                        if path.starts_with(dir) {
                            rules_dirs.insert(dir.clone());
                        }
                    }
                    // (b) events in a dir that may hold a known AGENTS.md.
                    if let Some(parent) = path.parent() {
                        agents_dirs.insert(parent.to_path_buf());
                    }
                    agents_dirs.insert(path.clone());
                    // (c-ext) events under an out-of-floor root: re-scan
                    // that root's AGENTS.md tree (the V45 per-turn scan,
                    // event-driven now).
                    for root in external.keys() {
                        if path == *root || path.starts_with(root) {
                            external_roots.insert(root.clone());
                        }
                    }
                    // (c) structural: the floor itself, a floor's direct
                    // child, or a direct child of a known root.
                    for (floor, state) in floors.iter() {
                        if path == *floor {
                            structural.insert(floor.clone());
                            continue;
                        }
                        if path.parent().map(|p| p == floor.as_path()).unwrap_or(false) {
                            structural.insert(floor.clone());
                            continue;
                        }
                        if state
                            .roots
                            .iter()
                            .any(|r| path.parent().map(|p| p == r.as_path()).unwrap_or(false))
                        {
                            structural.insert(floor.clone());
                        }
                    }
                }
            }
        }

        let mut changed = false;

        // (a) re-list the affected rules dirs: readdir + stamp diff; only
        // changed/new files re-read and re-parsed.
        for dir in &rules_dirs {
            if self.relist_rules_dir(dir) {
                changed = true;
            }
        }

        // (b) refresh AGENTS.md entries at the affected dirs.
        for dir in &agents_dirs {
            if self.refresh_agents_at(dir) {
                changed = true;
            }
        }

        // (c-ext) re-scan the affected out-of-floor roots.
        for root in &external_roots {
            self.rescan_external_agents(root);
            changed = true;
        }

        // (c) structural: one single-flight bounded re-walk per floor.
        for floor in &structural {
            self.spawn_floor_walk(floor.clone());
            changed = true;
        }

        if changed {
            self.bump();
        }
    }

    /// Re-list ONE rules dir tree and diff it against the maintained
    /// listing: new files parsed, removed files dropped, changed files
    /// re-parsed (stamp compare — unchanged files are never re-read).
    /// Returns whether anything changed.
    fn relist_rules_dir(&self, dir: &Path) -> bool {
        let key = canon(dir);
        let dir = key.as_path();
        let Some(fresh) = list_rules_dir_with_stamps(dir) else {
            // The dir vanished: flip the listing's existence and drop its
            // entries' participation (the entries stay in the catalog; the
            // listing's exists=false hides them).
            let mut changed = false;
            {
                let mut listings = self.listings.write().unwrap_or_else(|p| p.into_inner());
                if let Some(existing) = listings.get(dir)
                    && existing.exists
                {
                    let mut updated = (**existing).clone();
                    updated.exists = false;
                    updated.files.clear();
                    updated.stamps.clear();
                    *listings.get_mut(dir).unwrap() = Arc::new(updated);
                    changed = true;
                }
            }
            return changed;
        };
        let mut changed = false;
        {
            let listings = self.listings.read().unwrap_or_else(|p| p.into_inner());
            if let Some(existing) = listings.get(dir) {
                if existing.files != fresh.files {
                    changed = true;
                }
                // Stamp diff: re-parse only what moved.
                for (path, stamp) in &fresh.stamps {
                    match existing.stamps.get(path) {
                        Some(old) if old == stamp => {}
                        _ => {
                            changed = true;
                        }
                    }
                }
            } else {
                changed = true;
            }
        }
        if !changed {
            return false;
        }
        // Parse the new/changed files (I/O with no lock held).
        for path in &fresh.files {
            let fresh_stamp = fresh.stamps.get(path).copied();
            let needs_parse = {
                let entries = self.rules_entries.read().unwrap_or_else(|p| p.into_inner());
                match (entries.get(path), fresh_stamp) {
                    (Some(entry), Some(stamp)) => {
                        entry.mtime_nanos != stamp.0 || entry.size != stamp.1
                    }
                    (None, Some(_)) => true,
                    // A listed file with no stamp (unstatable): skip.
                    (_, None) => false,
                }
            };
            if needs_parse {
                self.parse_rule_entry(path);
            }
        }
        let arc = Arc::new(fresh);
        self.listings
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(dir.to_path_buf(), arc);
        true
    }

    /// Refresh the AGENTS.md entry at `dir/AGENTS.md` (if any floor claims
    /// that path): re-stat, re-read on change, add/remove as it appears or
    /// disappears. Returns whether anything changed.
    fn refresh_agents_at(&self, dir: &Path) -> bool {
        let path = dir.join("AGENTS.md");
        // Only paths some floor (or listing scope) already knows about —
        // the walk owns structural discovery; this refresh maintains bodies
        // for KNOWN paths and dirs the watch set covers.
        // Known = some floor or root claims this dir's subtree: the floor's
        // own AGENTS.md, any root's AGENTS.md, and the on-demand ancestral
        // AGENTS.md files under them (their bodies live in the catalog).
        let canon_dir = canon(dir);
        let known = {
            let floors = self.floors.read().unwrap_or_else(|p| p.into_inner());
            floors.iter().any(|(floor, state)| {
                canon_dir.starts_with(floor)
                    || state.agents_md.contains(&path)
                    || state.roots.iter().any(|r| canon_dir.starts_with(r))
            })
        } || {
            let external = self
                .external_agents
                .read()
                .unwrap_or_else(|p| p.into_inner());
            external.keys().any(|root| canon_dir.starts_with(root))
                || external
                    .values()
                    .any(|list| list.iter().any(|(p, _)| p == &path))
        };
        if !known {
            return false;
        }
        let stamp = io_probe::stat_ok(|| body_cache_stamp(&path));
        let mut changed = false;
        match stamp {
            Some((nanos, size)) => {
                let needs_read = {
                    let entries = self
                        .agents_entries
                        .read()
                        .unwrap_or_else(|p| p.into_inner());
                    match entries.get(&path) {
                        Some(entry) => entry.mtime_nanos != nanos || entry.size != size,
                        None => true,
                    }
                };
                if needs_read && let Ok(raw) = io_probe::read_ok(|| std::fs::read_to_string(&path))
                {
                    let entry = Arc::new(AgentsEntry {
                        body: raw,
                        mtime_nanos: nanos,
                        size,
                    });
                    self.agents_entries
                        .write()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(path.clone(), entry);
                    changed = true;
                }
                // Ensure the floor's agents_md list carries it (a file the
                // walk never saw but whose dir we watch: e.g. created after
                // the walk at a watched dir).
                let canon_dir = canon(dir);
                let mut floors = self.floors.write().unwrap_or_else(|p| p.into_inner());
                let mut touched = false;
                for (floor_key, state) in floors.iter_mut() {
                    if canon_dir == *floor_key || canon_dir.starts_with(floor_key) {
                        let mut updated = (**state).clone();
                        if !updated.agents_md.contains(&path) {
                            updated.agents_md.push(path.clone());
                            updated.agents_md.sort();
                            updated.agents_md.dedup();
                            *state = Arc::new(updated);
                            touched = true;
                        }
                    }
                }
                if touched {
                    changed = true;
                }
            }
            None => {
                // The file is gone: drop it from the floor list and the
                // catalog.
                let mut floors = self.floors.write().unwrap_or_else(|p| p.into_inner());
                let mut touched = false;
                for state in floors.values_mut() {
                    if state.agents_md.contains(&path) {
                        let mut updated = (**state).clone();
                        updated.agents_md.retain(|p| p != &path);
                        *state = Arc::new(updated);
                        touched = true;
                    }
                }
                if touched {
                    self.agents_entries
                        .write()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&path);
                    changed = true;
                }
            }
        }
        changed
    }

    /// Schedule one bounded re-walk for a floor (single-flight): the walk
    /// runs on its dedicated thread (never the snapshot worker, never a
    /// tokio worker) and publishes like the cold build.
    fn spawn_floor_walk(&self, floor: PathBuf) {
        let key = canon(&floor);
        let slot = {
            let mut slots = self.walk_slots.lock().unwrap_or_else(|p| p.into_inner());
            if slots.contains_key(&key) {
                return; // a walk is already in flight for this floor
            }
            let slot = Arc::new(WalkSlot::new());
            slots.insert(key.clone(), Arc::clone(&slot));
            slot
        };
        Self::spawn_floor_walk_detached(floor, key, slot);
    }

    /// The detached floor walk: dedicated thread, bounded, publishes into
    /// the snapshot state (the cold build and every re-walk share this).
    fn spawn_floor_walk_detached(floor: PathBuf, key: PathBuf, slot: Arc<WalkSlot>) {
        // The state Arc is recovered from the global slot (the state is
        // process-global and outlives the walk thread; a dropped state means
        // the test torn it down — the walk publishes nothing and completes).
        let spawned = io_probe::spawn_ok(|| {
            let slot = Arc::clone(&slot);
            let key = key.clone();
            std::thread::Builder::new()
                .name("rules-discovery-walk".to_string())
                .spawn(move || {
                    let state = snapshot_state();
                    state.walk_and_publish_floor(&floor, &key, &slot);
                })
                .is_ok()
        });
        if !spawned {
            // No walker could be started: complete the slot so a waiting
            // caller fails open instead of waiting forever, and drop the
            // registration so later callers re-kick.
            slot.complete();
            let state = snapshot_state();
            state
                .walk_slots
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&key);
        }
    }

    /// THE walk: the same bounded, prune + gitignore-aware walk the V45
    /// engine runs, published into the snapshot state. NO state lock is held
    /// while it runs. After the walk, the discovered rules corpora are listed
    /// and parsed and the discovered AGENTS.md bodies are read — all with no
    /// lock held — and everything publishes under short map-only locks.
    fn walk_and_publish_floor(&self, floor: &Path, key: &Path, slot: &Arc<WalkSlot>) {
        let budget = walk_budget_in_effect(floor);
        let outcome = walk_floor_bounded(floor, SHALLOW_ROOT_SCAN_DEPTH, budget);
        if outcome.truncated {
            ::zeroclaw_log::record!(
                WARN,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                    .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                    .with_attrs(::serde_json::json!({
                        "floor": floor.display().to_string(),
                        "visited_entries": outcome.visited_entries,
                        "visited_dirs": outcome.visited_dirs,
                        "budget_entries": budget.max_entries,
                        "budget_secs": budget.max_duration.as_secs(),
                    })),
                "rules snapshot walk truncated at its budget; the served manifest is partial"
            );
        }

        // The workspace-is-a-repo fallback (the V45 per-turn git spawn,
        // folded into the walk publish): when git resolves a toplevel the
        // walk did not record, it joins the floor's root set (and its
        // corpus is listed below with the rest).
        let mut roots = outcome.roots.clone();
        if let Some(git_root) = Self::resolve_repo_root_via_git(floor)
            && !roots.contains(&git_root)
        {
            roots.push(git_root);
            roots.sort();
            roots.dedup();
        }

        // Corpus + bodies for everything the walk recorded (no locks held).
        // The FLOOR's own rules dir is listed here too (not only the roots'):
        // the workspace scope reads it every turn, and listing it during the
        // publish means the cold start's watch sync registers it BEFORE any
        // turn can write into it — the lazy `ensure_listing` path would race
        // the first write against the watch registration.
        let mut new_listings: Vec<(PathBuf, Arc<DirListing>)> = Vec::new();
        let mut new_rules: Vec<(PathBuf, Arc<RuleEntry>)> = Vec::new();
        let mut new_agents: Vec<(PathBuf, Arc<AgentsEntry>)> = Vec::new();
        let agents_md: Vec<PathBuf> = outcome.agents_md.clone();
        let mut listed_dirs: Vec<PathBuf> = roots
            .iter()
            .map(|root| root.join(".agents").join("rules"))
            .collect();
        listed_dirs.push(floor.join(".agents").join("rules"));
        for rules_dir in &listed_dirs {
            if let Some(listing) = list_rules_dir_with_stamps(rules_dir) {
                for path in &listing.files {
                    if let Some(entry) = parse_rule_file(path) {
                        new_rules.push((path.clone(), Arc::new(entry)));
                    }
                }
                new_listings.push((rules_dir.clone(), Arc::new(listing)));
            }
        }
        for path in &agents_md {
            if let Ok(raw) = io_probe::read_ok(|| std::fs::read_to_string(path)) {
                let (nanos, size) = body_cache_stamp(path).unwrap_or((0, 0));
                new_agents.push((
                    path.clone(),
                    Arc::new(AgentsEntry {
                        body: raw,
                        mtime_nanos: nanos,
                        size,
                    }),
                ));
            }
        }

        // Publish under short map-only locks.
        {
            let mut rules = self
                .rules_entries
                .write()
                .unwrap_or_else(|p| p.into_inner());
            for (path, entry) in new_rules {
                rules.insert(path, entry);
            }
        }
        {
            let mut agents = self
                .agents_entries
                .write()
                .unwrap_or_else(|p| p.into_inner());
            for (path, entry) in new_agents {
                agents.insert(path, entry);
            }
        }
        {
            let mut listings = self.listings.write().unwrap_or_else(|p| p.into_inner());
            for (dir, listing) in new_listings {
                listings.insert(canon(&dir), listing);
            }
        }
        {
            let mut floors = self.floors.write().unwrap_or_else(|p| p.into_inner());
            floors.insert(
                key.to_path_buf(),
                Arc::new(FloorDiscovery {
                    roots,
                    agents_md,
                    truncated: outcome.truncated,
                    visited_entries: outcome.visited_entries,
                }),
            );
        }
        self.bump();
        // Complete BEFORE dropping the registration (the V45 ordering).
        slot.complete();
        self.walk_slots
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(key);
    }

    /// The workspace-is-a-repo git fallback, run ONCE per walk publish (never
    /// per turn). Best-effort: git missing / failing / non-repo → None.
    fn resolve_repo_root_via_git(working_dir: &Path) -> Option<PathBuf> {
        let output = io_probe::spawn_ok(|| {
            std::process::Command::new("git")
                .arg("-C")
                .arg(working_dir)
                .args(["rev-parse", "--show-toplevel"])
                .output()
        })
        .ok()?;
        if !output.status.success() {
            return None;
        }
        let top = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if top.is_empty() {
            None
        } else {
            Some(PathBuf::from(top))
        }
    }
}

// ── The SnapshotConsumer impl ───────────────────────────────────

impl SnapshotConsumer for RulesSnapshotState {
    fn watch_set(&self) -> Vec<(PathBuf, WatchTarget)> {
        self.compute_watch_set()
    }

    fn apply_events(
        &self,
        _snap: &zeroclaw_infra::fsnapshot::SnapshotHandle<'_>,
        events: &[Event],
    ) {
        self.apply_batch(events);
    }

    fn full_rescan(
        &self,
        _snap: &zeroclaw_infra::fsnapshot::SnapshotHandle<'_>,
        reason: BackstopReason,
    ) {
        // Rebuild EVERYTHING from disk: every known floor re-walked, every
        // known scope re-listed, every catalog entry re-stamped. Runs on the
        // snapshot worker (bounded walks; events queue behind it).
        let floors: Vec<PathBuf> = self
            .floors
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
        for floor in floors {
            let key = canon(&floor);
            let slot = Arc::new(WalkSlot::new());
            self.walk_and_publish_floor(&floor, &key, &slot);
        }
        // The global scopes: re-list (they are plain rules dirs).
        let listings: Vec<PathBuf> = self
            .listings
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
        for dir in listings {
            self.relist_rules_dir(&dir);
        }
        let _ = reason;
        self.bump();
    }
}

// ── Test-only I/O instrumentation ───────────────────────────────

/// The hit-path syscall assertion needs an instrument: every filesystem call
/// THIS module makes goes through these wrappers, which count under test.
/// Production builds compile to the direct call (zero overhead).
#[cfg(test)]
pub(crate) mod io_probe {
    use std::sync::atomic::{AtomicU64, Ordering};

    pub static STATS: AtomicU64 = AtomicU64::new(0);
    pub static READS: AtomicU64 = AtomicU64::new(0);
    pub static READ_DIRS: AtomicU64 = AtomicU64::new(0);
    pub static SPAWNS: AtomicU64 = AtomicU64::new(0);

    pub fn stat_ok<T>(f: impl FnOnce() -> T) -> T {
        STATS.fetch_add(1, Ordering::SeqCst);
        f()
    }

    pub fn read_ok<T>(f: impl FnOnce() -> T) -> T {
        READS.fetch_add(1, Ordering::SeqCst);
        f()
    }

    pub fn read_dir_ok<T>(f: impl FnOnce() -> T) -> T {
        READ_DIRS.fetch_add(1, Ordering::SeqCst);
        f()
    }

    pub fn spawn_ok<T>(f: impl FnOnce() -> T) -> T {
        SPAWNS.fetch_add(1, Ordering::SeqCst);
        f()
    }

    /// `(stats, reads, readdirs, spawns)` deltas since a mark.
    pub fn snapshot() -> (u64, u64, u64, u64) {
        (
            STATS.load(Ordering::SeqCst),
            READS.load(Ordering::SeqCst),
            READ_DIRS.load(Ordering::SeqCst),
            SPAWNS.load(Ordering::SeqCst),
        )
    }
}

// The wrappers are no-ops outside tests: the same call sites compile to the
// direct filesystem call in production.
#[cfg(not(test))]
mod io_probe {
    pub fn stat_ok<T>(f: impl FnOnce() -> T) -> T {
        f()
    }
    pub fn read_ok<T>(f: impl FnOnce() -> T) -> T {
        f()
    }
    pub fn read_dir_ok<T>(f: impl FnOnce() -> T) -> T {
        f()
    }
    pub fn spawn_ok<T>(f: impl FnOnce() -> T) -> T {
        f()
    }
}
