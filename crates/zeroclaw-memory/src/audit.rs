//! Audit trail for memory operations.

use super::traits::{
    ExportFilter, Memory, MemoryCategory, MemoryEntry, MemoryStats, PrincipalScope,
    ProceduralMessage, RecallExcludes, StoreOptions,
};
use crate::sqlite_permissions::{check_sqlite_storage, prepare_sqlite_storage};
use async_trait::async_trait;
use chrono::Local;
use parking_lot::Mutex;
use rusqlite::{Connection, params};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, TrySendError, sync_channel};
use std::time::Duration;

/// The audit write queue's capacity. Under a stalled audit DB the queue
/// absorbs the turns' audit records; records beyond the capacity DROP
/// (counted — [`AuditedMemory::audit_dropped_count`]) instead of blocking
/// the caller. The turn's memory pass NEVER waits on the audit DB.
const AUDIT_QUEUE_CAPACITY: usize = 1024;

/// How long [`AuditedMemory::flush_audit`] waits for the writer to drain
/// before reporting the flush as failed (a stalled audit writer surfaces
/// as an `Err`, never as a hang).
const AUDIT_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

/// One audit record handed to the writer thread. Fields are captured at
/// enqueue time (the caller's turn path) so the row's timestamp names when
/// the operation ran, not when the writer got to it.
struct AuditJob {
    timestamp: String,
    op: AuditOp,
    key: Option<String>,
    namespace: Option<String>,
    session_id: Option<String>,
    metadata: Option<String>,
    /// Set on a drain probe: the writer acks it once every record enqueued
    /// BEFORE it has landed, writing nothing itself.
    flush: bool,
    ack: Option<tokio::sync::oneshot::Sender<()>>,
}

/// Audit log entry operations.
#[derive(Debug, Clone, Copy)]
pub enum AuditOp {
    Store,
    Recall,
    Get,
    List,
    Forget,
    Purge,
    StoreProcedural,
}

impl AuditOp {
    /// The snake_case form stored in the `operation` column and mirrored
    /// into the `memory_action` log attribute (identical to this enum's
    /// former `Display` output).
    fn as_str(self) -> &'static str {
        match self {
            Self::Store => "store",
            Self::Recall => "recall",
            Self::Get => "get",
            Self::List => "list",
            Self::Forget => "forget",
            Self::Purge => "purge",
            Self::StoreProcedural => "store_procedural",
        }
    }
}

/// Decorator that wraps a `Memory` backend with audit logging.
///
/// The audit write runs on a dedicated writer thread (spec: the WS
/// pump-stall's localized root cause — the synchronous insert on the
/// shared audit connection blocked every turn's memory pass). The calling
/// path enqueues the record onto a bounded channel and returns immediately;
/// the writer thread owns the connection and the insert. Under a stalled
/// audit DB the queue absorbs the pressure and records beyond its capacity
/// drop, counted — the turn never waits on the audit DB.
pub struct AuditedMemory<M: Memory> {
    inner: M,
    /// The writer thread's connection handle. The WRITER owns the only
    /// `Connection` (this Arc is the same allocation); the struct holds a
    /// ref only so a test can stall the writer by holding its mutex, and
    /// `Drop` releases it BEFORE waiting for the writer's exit — the
    /// connection's close (and the WAL checkpoint that finalizes the db
    /// file) then happens under the wait.
    writer_conn: Option<Arc<Mutex<Connection>>>,
    /// The audit db's path: the admin surfaces (`audit_count`,
    /// `prune_older_than`) open their own short-lived connections instead
    /// of sharing the writer's (the turn path never touches either).
    audit_db_path: std::path::PathBuf,
    /// The enqueue side of the writer thread's bounded queue. `None` once
    /// this instance's `Drop` released the writer.
    audit_tx: Mutex<Option<SyncSender<AuditJob>>>,
    /// The writer thread's exit signal: the writer sends once it has
    /// drained the queue and closed the connection, so a drop can wait a
    /// bounded moment for the db file's final state (the WAL checkpoint on
    /// close lands on the writer thread). Behind a lock: `Receiver` is
    /// `Send` but not `Sync`, and the decorator must stay `Send + Sync`.
    audit_exit: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    /// Records dropped because the queue was full (or the writer was gone)
    /// instead of blocking the caller.
    audit_dropped: AtomicU64,
}

impl<M: Memory> Drop for AuditedMemory<M> {
    fn drop(&mut self) {
        // Release the writer (its `recv` sees the disconnect, drains the
        // pending records, closes the connection, signals) and wait a
        // bounded moment: the connection's close — and with it the WAL
        // checkpoint that finalizes the db file — happens on the writer
        // thread once this struct's own Arc ref is gone. A stalled writer
        // must not hang the dropper: past the bound the thread detaches
        // and the process moves on (the audit trail is best-effort by
        // design; the counted drops still bound the loss).
        let sender = self.audit_tx.lock().take();
        drop(sender);
        drop(self.writer_conn.take());
        if let Some(exit) = self.audit_exit.lock().take() {
            let _ = exit.recv_timeout(Duration::from_secs(2));
        }
    }
}

impl<M: Memory> ::zeroclaw_api::attribution::Attributable for AuditedMemory<M> {
    fn role(&self) -> ::zeroclaw_api::attribution::Role {
        self.inner.role()
    }
    fn alias(&self) -> &str {
        self.inner.alias()
    }
}

impl<M: Memory> AuditedMemory<M> {
    pub fn new(inner: M, workspace_dir: &Path) -> anyhow::Result<Self> {
        Self::new_with_capacity(inner, workspace_dir, AUDIT_QUEUE_CAPACITY)
    }

    /// Open the audit trail with an explicit write-queue capacity (the
    /// production constructor uses [`AUDIT_QUEUE_CAPACITY`]; tests shrink
    /// it to reach the drop bound in microseconds).
    pub(crate) fn new_with_capacity(
        inner: M,
        workspace_dir: &Path,
        queue_capacity: usize,
    ) -> anyhow::Result<Self> {
        let db_path = prepare_sqlite_storage(workspace_dir, "audit.db")?;

        let flags = rusqlite::OpenFlags::default();
        #[cfg(unix)]
        let flags = flags | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let conn = Connection::open_with_flags(&db_path, flags)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             CREATE TABLE IF NOT EXISTS memory_audit (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 operation TEXT NOT NULL,
                 key TEXT,
                 namespace TEXT,
                 session_id TEXT,
                 timestamp TEXT NOT NULL,
                 metadata TEXT
             );
             CREATE INDEX IF NOT EXISTS idx_audit_timestamp ON memory_audit(timestamp);
             CREATE INDEX IF NOT EXISTS idx_audit_operation ON memory_audit(operation);",
        )?;
        check_sqlite_storage(&db_path)?;

        let writer_conn = Arc::new(Mutex::new(conn));
        let (audit_tx, audit_rx) = sync_channel::<AuditJob>(queue_capacity);
        let (exit_tx, exit_rx) = std::sync::mpsc::channel::<()>();
        let backend = inner.name().to_string();
        let thread_conn = Arc::clone(&writer_conn);
        std::thread::Builder::new()
            .name("memory-audit-writer".to_string())
            .spawn(move || {
                // The writer owns the ONLY Connection ref it keeps alive:
                // when this loop returns, the Arc (and with it the
                // connection and its WAL checkpoint) drops before the exit
                // signal fires, so a waiting Drop observes the db file's
                // final state.
                run_audit_writer(thread_conn, audit_rx, backend);
                let _ = exit_tx.send(());
            })
            .map_err(|e| {
                ::zeroclaw_log::record!(
                    ERROR,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Spawn)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(::serde_json::json!({"error": format!("{e}")})),
                    "memory.audit.writer spawn failed"
                );
                anyhow::Error::msg(format!("spawn the memory audit writer thread: {e}"))
            })?;

        Ok(Self {
            inner,
            writer_conn: Some(writer_conn),
            audit_db_path: db_path,
            audit_tx: Mutex::new(Some(audit_tx)),
            audit_exit: Mutex::new(Some(exit_rx)),
            audit_dropped: AtomicU64::new(0),
        })
    }

    /// The audit detail for a private-plane scope: every dimension the
    /// statement was predicated on, so an audit row names the exact plane.
    fn scope_detail(scope: &PrincipalScope) -> String {
        format!(
            "principal_id={} agent={} namespace={} tenant={}",
            scope.principal_id,
            scope.agent_alias.as_deref().unwrap_or("default"),
            scope.namespace.as_deref().unwrap_or("default"),
            scope.tenant_id.as_deref().unwrap_or("-"),
        )
    }

    /// Enqueue one audit record for the writer thread and return at once —
    /// the calling path (every turn's memory pass) NEVER waits on the audit
    /// DB. A record beyond the queue's capacity, or one the writer cannot
    /// take (its thread is gone), drops FAIL-CLOSED: counted in
    /// [`Self::audit_dropped_count`] and mirrored onto the log stream as a
    /// failed `memory_audit` event, never silently swallowed and never
    /// blocking.
    fn log_audit(
        &self,
        op: AuditOp,
        key: Option<&str>,
        namespace: Option<&str>,
        session_id: Option<&str>,
        metadata: Option<&str>,
    ) {
        let job = AuditJob {
            timestamp: Local::now().to_rfc3339(),
            op,
            key: key.map(str::to_string),
            namespace: namespace.map(str::to_string),
            session_id: session_id.map(str::to_string),
            metadata: metadata.map(str::to_string),
            flush: false,
            ack: None,
        };
        let sender = self.audit_tx.lock().clone();
        match sender.as_ref() {
            Some(sender) => match sender.try_send(job) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => self.count_dropped(op, "queue_full"),
                Err(TrySendError::Disconnected(_)) => self.count_dropped(op, "writer_gone"),
            },
            None => self.count_dropped(op, "writer_gone"),
        }
    }

    /// Count one dropped audit record and mirror the loss onto the log
    /// stream. WARN is the level the production container stream carries
    /// for structured events (the non-verbose fmt layer's floor is
    /// `zeroclaw_log_event=warn`), so the drop is visible exactly where the
    /// stall it belongs to was previously dark.
    fn count_dropped(&self, op: AuditOp, reason: &str) {
        self.audit_dropped.fetch_add(1, Ordering::Relaxed);
        ::zeroclaw_log::record!(
            WARN,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::MemoryAudit)
                .with_category(::zeroclaw_log::EventCategory::Memory)
                .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                .with_attrs(::serde_json::json!({
                    "memory_action": op.as_str(),
                    "backend": self.inner.name(),
                    "success": false,
                    "dropped": true,
                    "drop_reason": reason,
                    "queue_capacity": AUDIT_QUEUE_CAPACITY,
                })),
            "memory.audit.dropped"
        );
    }

    /// Prune audit entries older than the given number of days.
    ///
    /// ADMIN surface — opens its own short-lived connection (the writer owns
    /// the long-lived one; the turn path never touches either). Under a
    /// stalled writer the SQLite file lock may refuse the delete with a
    /// busy error: the admin caller surfaces it, the turn path is untouched.
    pub fn prune_older_than(&self, retention_days: u32) -> anyhow::Result<u64> {
        let flags = rusqlite::OpenFlags::default();
        #[cfg(unix)]
        let flags = flags | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let conn = Connection::open_with_flags(&self.audit_db_path, flags)?;
        let cutoff =
            (Local::now() - chrono::Duration::days(i64::from(retention_days))).to_rfc3339();
        let affected = conn.execute(
            "DELETE FROM memory_audit WHERE timestamp < ?1",
            params![cutoff],
        )?;
        Ok(u64::try_from(affected).unwrap_or(0))
    }

    /// Count total audit entries.
    ///
    /// ADMIN surface — a short-lived read connection (see
    /// [`Self::prune_older_than`]).
    pub fn audit_count(&self) -> anyhow::Result<usize> {
        let flags = rusqlite::OpenFlags::default();
        #[cfg(unix)]
        let flags = flags | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let conn = Connection::open_with_flags(&self.audit_db_path, flags)?;
        let count: i64 =
            conn.query_row("SELECT COUNT(*) FROM memory_audit", [], |row| row.get(0))?;
        Ok(count as usize)
    }

    /// The number of audit records DROPPED instead of written because the
    /// write queue was full (or the writer thread was gone) — the fail-closed
    /// counter for the non-blocking audit path. A record lost to the drop is
    /// also mirrored as a failed `memory_audit` log event at emit time.
    pub fn audit_dropped_count(&self) -> u64 {
        self.audit_dropped.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn inner(&self) -> &M {
        &self.inner
    }

    #[cfg(test)]
    pub(crate) fn audit_conn_handle(&self) -> &Arc<Mutex<Connection>> {
        self.writer_conn
            .as_ref()
            .expect("the writer connection handle lives until Drop")
    }
}

/// The flush's failure mirror: the caller gets the `Err`; the log stream
/// gets the same failure as a `memory.audit.flush_failed` row — the
/// structured emission (not a bare `anyhow!`) is what keeps the span
/// attribution on the record, which is why the macro is disallowed here.
fn emit_flush_failure(backend: &str, failure: &str) {
    ::zeroclaw_log::record!(
        WARN,
        ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::MemoryAudit)
            .with_category(::zeroclaw_log::EventCategory::Memory)
            .with_outcome(::zeroclaw_log::EventOutcome::Failure)
            .with_attrs(::serde_json::json!({
                "memory_action": "flush",
                "backend": backend,
                "success": false,
                "flush_failure": failure,
            })),
        "memory.audit.flush_failed"
    );
}

/// The audit writer loop: owns the audit connection, inserts the queued
/// records in arrival order, and mirrors each outcome onto the log stream.
/// Runs on its own OS thread: a stalled audit DB write blocks THIS thread
/// and nothing else — the turn's memory pass enqueued its record and moved
/// on.
fn run_audit_writer(
    conn: Arc<Mutex<Connection>>,
    rx: std::sync::mpsc::Receiver<AuditJob>,
    backend: String,
) {
    while let Ok(job) = rx.recv() {
        if job.flush {
            // The drain probe writes nothing: it only marks the point up to
            // which every record enqueued before it has landed.
            if let Some(ack) = job.ack {
                let _ = ack.send(());
            }
            continue;
        }
        let started = std::time::Instant::now();
        let recorded = {
            let guard = conn.lock();
            guard
                .execute(
                    "INSERT INTO memory_audit (operation, key, namespace, session_id, timestamp, metadata)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        job.op.as_str(),
                        job.key.as_deref(),
                        job.namespace.as_deref(),
                        job.session_id.as_deref(),
                        job.timestamp,
                        job.metadata.as_deref(),
                    ],
                )
                .is_ok()
        };
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        // Mirror the audit row onto the log stream as a `memory_audit`
        // event. The observer bridge projects this action onto
        // `ObserverEvent::MemoryAudit` for metrics backends; bounded
        // attributes only (no keys, no content). Outcome/duration describe
        // the audit-row insert itself (the trail's own health): a failing
        // or slow audit.db must surface here instead of being silently
        // swallowed.
        //
        // The row is emitted at WARN deliberately: the production container
        // stream's structured floor is WARN (`zeroclaw_log_event=warn` in
        // the non-verbose fmt layer), and this row is the audit segment's
        // light — an INFO row was exactly what left the leg dark in prod
        // when the pump-stall was localized. The emission is also now
        // ASYNCHRONOUS to the wrapped memory operation (the enqueue happens
        // before it; this row may land after the operation completes): the
        // row's duration describes the insert, not the wrapped op.
        let outcome = if recorded {
            ::zeroclaw_log::EventOutcome::Success
        } else {
            ::zeroclaw_log::EventOutcome::Failure
        };
        ::zeroclaw_log::record!(
            WARN,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::MemoryAudit)
                .with_category(::zeroclaw_log::EventCategory::Memory)
                .with_outcome(outcome)
                .with_duration(elapsed_ms)
                .with_attrs(::serde_json::json!({
                    "memory_action": job.op.as_str(),
                    "backend": backend,
                    "success": recorded
                })),
            "memory.audit"
        );
        if let Some(ack) = job.ack {
            let _ = ack.send(());
        }
    }
    // rx disconnected: the AuditedMemory was dropped. `recv` returns Err
    // only once the channel is empty AND disconnected, so every record
    // enqueued before the drop landed before this point.
}

#[async_trait]
impl<M: Memory> Memory for AuditedMemory<M> {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn refresh_embedder(
        &self,
        model_provider: &str,
        api_key: Option<&str>,
        model: &str,
        dimensions: usize,
    ) {
        // Transparent decorator: forward the embedder refresh to the wrapped
        // backend like every other method
        self.inner
            .refresh_embedder(model_provider, api_key, model, dimensions);
    }

    async fn store(
        &self,
        key: &str,
        content: &str,
        category: MemoryCategory,
        session_id: Option<&str>,
    ) -> anyhow::Result<()> {
        self.log_audit(AuditOp::Store, Some(key), None, session_id, None);
        self.inner.store(key, content, category, session_id).await
    }

    async fn recall(
        &self,
        query: &str,
        limit: usize,
        session_id: Option<&str>,
        since: Option<&str>,
        until: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        self.log_audit(
            AuditOp::Recall,
            None,
            None,
            session_id,
            Some(&format!("query={query}")),
        );
        self.inner
            .recall(query, limit, session_id, since, until)
            .await
    }

    async fn get(&self, key: &str) -> anyhow::Result<Option<MemoryEntry>> {
        self.log_audit(AuditOp::Get, Some(key), None, None, None);
        self.inner.get(key).await
    }

    async fn get_for_agent(
        &self,
        key: &str,
        agent_id: &str,
    ) -> anyhow::Result<Option<MemoryEntry>> {
        self.log_audit(
            AuditOp::Get,
            Some(key),
            None,
            None,
            Some(&format!("agent_id={agent_id}")),
        );
        self.inner.get_for_agent(key, agent_id).await
    }

    async fn list(
        &self,
        category: Option<&MemoryCategory>,
        session_id: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        self.log_audit(AuditOp::List, None, None, session_id, None);
        self.inner.list(category, session_id).await
    }

    async fn list_prefixed(
        &self,
        prefix: &str,
        limit: usize,
        session_id: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        // FORWARD, not the default compose (the `list_limited` precedent
        // directly below): the prefix must reach the backend's indexed range
        // scan, not an unbounded full-store `list`.
        self.log_audit(
            AuditOp::List,
            None,
            None,
            session_id,
            Some(&format!("prefix={prefix}")),
        );
        self.inner.list_prefixed(prefix, limit, session_id).await
    }

    async fn list_limited(
        &self,
        category: Option<&MemoryCategory>,
        session_id: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        // FORWARD, not the default compose: the bound must reach the
        // backend's SQL. The limited listing is audited like the plain
        // list.
        self.log_audit(AuditOp::List, None, None, session_id, None);
        self.inner.list_limited(category, session_id, limit).await
    }

    async fn list_limited_filtered(
        &self,
        filter: &ExportFilter,
        offset: usize,
        limit: usize,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        // FORWARD, not the default compose: the export predicates and the
        // paging window must reach the backend's SQL. The filtered export
        // window is audited like the plain list.
        self.log_audit(
            AuditOp::List,
            None,
            None,
            filter.session_id.as_deref(),
            None,
        );
        self.inner
            .list_limited_filtered(filter, offset, limit)
            .await
    }

    async fn forget(&self, key: &str) -> anyhow::Result<bool> {
        self.log_audit(AuditOp::Forget, Some(key), None, None, None);
        self.inner.forget(key).await
    }

    async fn store_for_principal(
        &self,
        scope: &PrincipalScope,
        key: &str,
        content: &str,
        category: MemoryCategory,
        session_id: Option<&str>,
    ) -> anyhow::Result<()> {
        self.log_audit(
            AuditOp::Store,
            Some(key),
            None,
            session_id,
            Some(&Self::scope_detail(scope)),
        );
        self.inner
            .store_for_principal(scope, key, content, category, session_id)
            .await
    }

    async fn recall_for_principal(
        &self,
        scope: &PrincipalScope,
        query: &str,
        limit: usize,
        session_id: Option<&str>,
        since: Option<&str>,
        until: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        self.log_audit(
            AuditOp::Recall,
            None,
            None,
            session_id,
            Some(&format!("{} query={query}", Self::scope_detail(scope))),
        );
        self.inner
            .recall_for_principal(scope, query, limit, session_id, since, until)
            .await
    }

    async fn list_for_principal(
        &self,
        scope: &PrincipalScope,
        category: Option<&MemoryCategory>,
        session_id: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        self.log_audit(
            AuditOp::List,
            None,
            None,
            session_id,
            Some(&Self::scope_detail(scope)),
        );
        self.inner
            .list_for_principal(scope, category, session_id)
            .await
    }

    async fn get_for_principal(
        &self,
        scope: &PrincipalScope,
        key: &str,
    ) -> anyhow::Result<Option<MemoryEntry>> {
        self.log_audit(
            AuditOp::Get,
            Some(key),
            None,
            None,
            Some(&Self::scope_detail(scope)),
        );
        self.inner.get_for_principal(scope, key).await
    }

    async fn forget_for_principal(
        &self,
        scope: &PrincipalScope,
        key: &str,
    ) -> anyhow::Result<bool> {
        self.log_audit(
            AuditOp::Forget,
            Some(key),
            None,
            None,
            Some(&Self::scope_detail(scope)),
        );
        self.inner.forget_for_principal(scope, key).await
    }

    async fn count_for_principal(&self, scope: &PrincipalScope) -> anyhow::Result<usize> {
        self.inner.count_for_principal(scope).await
    }

    async fn export_for_principal(
        &self,
        scope: &PrincipalScope,
        filter: &ExportFilter,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        self.log_audit(
            AuditOp::List,
            None,
            None,
            filter.session_id.as_deref(),
            Some(&format!("{} export", Self::scope_detail(scope))),
        );
        self.inner.export_for_principal(scope, filter).await
    }

    async fn purge_namespace_for_principal(
        &self,
        scope: &PrincipalScope,
        namespace: &str,
    ) -> anyhow::Result<usize> {
        self.log_audit(
            AuditOp::Forget,
            None,
            None,
            None,
            Some(&format!(
                "{} purge namespace={namespace}",
                Self::scope_detail(scope)
            )),
        );
        self.inner
            .purge_namespace_for_principal(scope, namespace)
            .await
    }

    async fn purge_session_for_principal(
        &self,
        scope: &PrincipalScope,
        session_id: &str,
    ) -> anyhow::Result<usize> {
        self.log_audit(
            AuditOp::Forget,
            None,
            None,
            Some(session_id),
            Some(&format!("{} purge session", Self::scope_detail(scope))),
        );
        self.inner
            .purge_session_for_principal(scope, session_id)
            .await
    }

    async fn forget_for_agent(&self, key: &str, agent_id: &str) -> anyhow::Result<bool> {
        self.log_audit(
            AuditOp::Forget,
            Some(key),
            None,
            None,
            Some(&format!("agent_id={agent_id}")),
        );
        self.inner.forget_for_agent(key, agent_id).await
    }

    async fn purge_namespace(&self, namespace: &str) -> anyhow::Result<usize> {
        self.log_audit(AuditOp::Purge, None, Some(namespace), None, None);
        self.inner.purge_namespace(namespace).await
    }

    async fn purge_session(&self, session_id: &str) -> anyhow::Result<usize> {
        self.log_audit(AuditOp::Purge, None, None, Some(session_id), None);
        self.inner.purge_session(session_id).await
    }

    async fn purge_session_for_agent(
        &self,
        session_id: &str,
        agent_id: &str,
    ) -> anyhow::Result<usize> {
        self.log_audit(
            AuditOp::Purge,
            None,
            None,
            Some(session_id),
            Some(&format!("agent_id={agent_id}")),
        );
        self.inner
            .purge_session_for_agent(session_id, agent_id)
            .await
    }

    async fn purge_agent(&self, agent_alias: &str) -> anyhow::Result<usize> {
        self.log_audit(
            AuditOp::Purge,
            None,
            None,
            None,
            Some(&format!("agent_alias={agent_alias}")),
        );
        self.inner.purge_agent(agent_alias).await
    }

    async fn export_agent(&self, agent_alias: &str) -> anyhow::Result<Vec<MemoryEntry>> {
        self.inner.export_agent(agent_alias).await
    }

    async fn rename_agent(&self, from: &str, to: &str) -> anyhow::Result<usize> {
        self.inner.rename_agent(from, to).await
    }

    async fn count_agent(&self, agent_alias: &str) -> anyhow::Result<usize> {
        self.inner.count_agent(agent_alias).await
    }

    async fn count(&self) -> anyhow::Result<usize> {
        self.inner.count().await
    }

    async fn health_check(&self) -> bool {
        self.inner.health_check().await
    }

    /// Drain the audit write queue: resolves once every record enqueued
    /// BEFORE this call has landed in the audit DB (the writer acks a
    /// no-write probe after the records ahead of it). Best-effort with a
    /// bound: the probe retries while the queue is saturated (the writer is
    /// draining), and a stalled writer or a saturated-until-timeout queue
    /// surfaces as `Err`, never as a hang. Tests use this as their
    /// deterministic sync point before asserting on the audit rows; a
    /// future graceful-shutdown drain can call it for the same guarantee.
    async fn flush_audit(&self) -> anyhow::Result<()> {
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        let sender = self.audit_tx.lock().clone();
        let mut job = AuditJob {
            timestamp: Local::now().to_rfc3339(),
            op: AuditOp::Get,
            key: None,
            namespace: None,
            session_id: None,
            metadata: None,
            flush: true,
            ack: Some(ack_tx),
        };
        let deadline = tokio::time::Instant::now() + AUDIT_FLUSH_TIMEOUT;
        let sender = sender.ok_or_else(|| {
            emit_flush_failure(self.inner.name(), "writer_gone");
            anyhow::Error::msg("the audit writer is gone; flush aborted")
        })?;
        loop {
            match sender.try_send(job) {
                Ok(()) => break,
                Err(TrySendError::Full(returned)) => {
                    // The writer is mid-drain; give it a slice and retry —
                    // the flush still covers everything enqueued before it.
                    job = returned;
                    if tokio::time::Instant::now() >= deadline {
                        emit_flush_failure(self.inner.name(), "queue_saturated");
                        return Err(anyhow::Error::msg(format!(
                            "the audit write queue stayed saturated for {AUDIT_FLUSH_TIMEOUT:?}; flush aborted"
                        )));
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(TrySendError::Disconnected(_)) => {
                    emit_flush_failure(self.inner.name(), "writer_gone");
                    return Err(anyhow::Error::msg(
                        "the audit writer is gone; flush aborted",
                    ));
                }
            }
        }
        tokio::time::timeout_at(deadline, ack_rx)
            .await
            .map_err(|_| {
                emit_flush_failure(self.inner.name(), "drain_timeout");
                anyhow::Error::msg(format!(
                    "the audit writer did not drain within {AUDIT_FLUSH_TIMEOUT:?}"
                ))
            })?
            .map_err(|_| anyhow::Error::msg("the audit writer dropped the flush probe"))?;
        Ok(())
    }

    async fn supersede_for_agent(
        &self,
        superseded_ids: &[String],
        replacement: &str,
        agent_id: &str,
    ) -> anyhow::Result<()> {
        self.inner
            .supersede_for_agent(superseded_ids, replacement, agent_id)
            .await
    }

    async fn supersede(&self, superseded_ids: &[String], new_id: &str) -> anyhow::Result<()> {
        self.inner.supersede(superseded_ids, new_id).await
    }

    async fn count_in_scope(
        &self,
        namespace: Option<&str>,
        category: Option<&MemoryCategory>,
    ) -> anyhow::Result<u64> {
        self.inner.count_in_scope(namespace, category).await
    }

    async fn stats(&self) -> anyhow::Result<MemoryStats> {
        self.inner.stats().await
    }

    async fn reindex(&self) -> anyhow::Result<usize> {
        self.inner.reindex().await
    }

    async fn store_procedural(
        &self,
        messages: &[ProceduralMessage],
        session_id: Option<&str>,
    ) -> anyhow::Result<()> {
        self.log_audit(
            AuditOp::StoreProcedural,
            None,
            None,
            session_id,
            Some(&format!("messages={}", messages.len())),
        );
        self.inner.store_procedural(messages, session_id).await
    }

    async fn recall_namespaced(
        &self,
        namespace: &str,
        query: &str,
        limit: usize,
        session_id: Option<&str>,
        since: Option<&str>,
        until: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        self.log_audit(
            AuditOp::Recall,
            None,
            Some(namespace),
            session_id,
            Some(&format!("query={query}")),
        );
        self.inner
            .recall_namespaced(namespace, query, limit, session_id, since, until)
            .await
    }

    async fn store_with_metadata(
        &self,
        key: &str,
        content: &str,
        category: MemoryCategory,
        session_id: Option<&str>,
        namespace: Option<&str>,
        importance: Option<f64>,
    ) -> anyhow::Result<()> {
        self.log_audit(AuditOp::Store, Some(key), namespace, session_id, None);
        self.inner
            .store_with_metadata(key, content, category, session_id, namespace, importance)
            .await
    }

    async fn store_with_options(
        &self,
        key: &str,
        content: &str,
        category: MemoryCategory,
        session_id: Option<&str>,
        options: StoreOptions,
    ) -> anyhow::Result<()> {
        self.log_audit(
            AuditOp::Store,
            Some(key),
            options.namespace.as_deref(),
            session_id,
            None,
        );
        self.inner
            .store_with_options(key, content, category, session_id, options)
            .await
    }

    async fn store_with_options_and_agent(
        &self,
        key: &str,
        content: &str,
        category: MemoryCategory,
        session_id: Option<&str>,
        options: StoreOptions,
        agent_id: Option<&str>,
    ) -> anyhow::Result<()> {
        self.log_audit(
            AuditOp::Store,
            Some(key),
            options.namespace.as_deref(),
            session_id,
            None,
        );
        self.inner
            .store_with_options_and_agent(key, content, category, session_id, options, agent_id)
            .await
    }

    async fn store_with_agent(
        &self,
        key: &str,
        content: &str,
        category: MemoryCategory,
        session_id: Option<&str>,
        namespace: Option<&str>,
        importance: Option<f64>,
        agent_id: Option<&str>,
    ) -> anyhow::Result<()> {
        self.log_audit(AuditOp::Store, Some(key), namespace, session_id, None);
        self.inner
            .store_with_agent(
                key, content, category, session_id, namespace, importance, agent_id,
            )
            .await
    }

    async fn recall_filtered_scoped(
        &self,
        excludes: &RecallExcludes,
        allowed_agent_ids: &[&str],
        query: &str,
        limit: usize,
        session_id: Option<&str>,
        since: Option<&str>,
        until: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        self.log_audit(
            AuditOp::Recall,
            None,
            None,
            session_id,
            Some(&format!("query={query}")),
        );
        self.inner
            .recall_filtered_scoped(
                excludes,
                allowed_agent_ids,
                query,
                limit,
                session_id,
                since,
                until,
            )
            .await
    }

    async fn recall_for_agents(
        &self,
        allowed_agent_ids: &[&str],
        query: &str,
        limit: usize,
        session_id: Option<&str>,
        since: Option<&str>,
        until: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        self.log_audit(
            AuditOp::Recall,
            None,
            None,
            session_id,
            Some(&format!("query={query}")),
        );
        self.inner
            .recall_for_agents(allowed_agent_ids, query, limit, session_id, since, until)
            .await
    }

    async fn export(&self, filter: &ExportFilter) -> anyhow::Result<Vec<MemoryEntry>> {
        self.inner.export(filter).await
    }

    async fn ensure_agent_uuid(&self, alias: &str) -> anyhow::Result<String> {
        self.inner.ensure_agent_uuid(alias).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::none::NoneMemory;
    use tempfile::TempDir;

    #[test]
    fn refresh_embedder_forwards_to_inner_backend() {
        let tmp = TempDir::new().unwrap();
        let inner = crate::sqlite::SqliteMemory::new("test", tmp.path()).unwrap();
        let audited = AuditedMemory::new(inner, tmp.path()).unwrap();
        assert_eq!(audited.inner().embedder_dimensions(), 0);

        Memory::refresh_embedder(
            &audited,
            "openai",
            Some("sk-test"),
            "text-embedding-3-small",
            1536,
        );

        assert_eq!(
            audited.inner().embedder_dimensions(),
            1536,
            "AuditedMemory must forward refresh_embedder to the wrapped backend"
        );
    }

    #[tokio::test]
    async fn audited_memory_logs_store_operation() {
        let tmp = TempDir::new().unwrap();
        let inner = NoneMemory::new("none");
        let audited = AuditedMemory::new(inner, tmp.path()).unwrap();

        audited
            .store("test_key", "test_value", MemoryCategory::Core, None)
            .await
            .unwrap();

        audited.flush_audit().await.expect("audit flush");
        assert_eq!(audited.audit_count().unwrap(), 1);
    }

    #[tokio::test]
    async fn audited_memory_logs_recall_operation() {
        let tmp = TempDir::new().unwrap();
        let inner = NoneMemory::new("none");
        let audited = AuditedMemory::new(inner, tmp.path()).unwrap();

        let _ = audited.recall("query", 10, None, None, None).await;

        audited.flush_audit().await.expect("audit flush");
        assert_eq!(audited.audit_count().unwrap(), 1);
    }

    #[tokio::test]
    async fn audited_memory_prune_removes_only_rows_past_retention() {
        let tmp = TempDir::new().unwrap();
        let inner = NoneMemory::new("none");
        let audited = AuditedMemory::new(inner, tmp.path()).unwrap();

        audited
            .store("k1", "v1", MemoryCategory::Core, None)
            .await
            .unwrap();
        audited.flush_audit().await.expect("audit flush");

        // Plant a stale audit row well past the retention window.
        {
            let conn = Connection::open(tmp.path().join("memory").join("audit.db")).unwrap();
            let old = (Local::now() - chrono::Duration::days(40)).to_rfc3339();
            conn.execute(
                "INSERT INTO memory_audit (operation, timestamp) VALUES ('store', ?1)",
                params![old],
            )
            .unwrap();
        }

        assert_eq!(audited.audit_count().unwrap(), 2);
        let pruned = audited.prune_older_than(30).unwrap();
        assert_eq!(pruned, 1);
        assert_eq!(audited.audit_count().unwrap(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn audited_memory_rejects_permissive_storage_and_reopens_after_operator_repair() {
        use std::os::unix::fs::PermissionsExt;

        fn mode(path: &Path) -> u32 {
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777
        }

        let tmp = TempDir::new().unwrap();
        let memory_dir = tmp.path().join("memory");
        std::fs::create_dir_all(&memory_dir).unwrap();
        std::fs::set_permissions(&memory_dir, std::fs::Permissions::from_mode(0o777)).unwrap();

        let db_path = memory_dir.join("audit.db");
        let seeding_conn = Connection::open(&db_path).unwrap();
        seeding_conn
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE TABLE IF NOT EXISTS memory_audit (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     operation TEXT NOT NULL,
                     key TEXT,
                     namespace TEXT,
                     session_id TEXT,
                     timestamp TEXT NOT NULL,
                     metadata TEXT
                 );
                 INSERT INTO memory_audit (operation, timestamp) VALUES ('store', '2026-01-01T00:00:00Z');",
            )
            .unwrap();
        std::fs::set_permissions(&db_path, std::fs::Permissions::from_mode(0o666)).unwrap();

        for suffix in ["-wal", "-shm"] {
            let sidecar = crate::sqlite_permissions::sqlite_sidecar_path(&db_path, suffix);
            if sidecar.exists() {
                std::fs::set_permissions(&sidecar, std::fs::Permissions::from_mode(0o666)).unwrap();
            }
        }

        assert!(AuditedMemory::new(NoneMemory::new("none"), tmp.path()).is_err());
        assert_eq!(mode(&db_path), 0o666);
        for suffix in ["-wal", "-shm"] {
            let sidecar = crate::sqlite_permissions::sqlite_sidecar_path(&db_path, suffix);
            if sidecar.exists() {
                assert_eq!(mode(&sidecar), 0o666);
                std::fs::set_permissions(&sidecar, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
        }
        std::fs::set_permissions(&db_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let audited = AuditedMemory::new(NoneMemory::new("none"), tmp.path()).unwrap();
        assert_eq!(audited.audit_count().unwrap(), 1);

        assert_eq!(mode(&memory_dir), 0o700);
        assert_eq!(mode(&db_path), 0o600);
        for suffix in ["-wal", "-shm"] {
            let sidecar = crate::sqlite_permissions::sqlite_sidecar_path(&db_path, suffix);
            if sidecar.exists() {
                assert_eq!(mode(&sidecar), 0o600);
            }
        }
    }

    #[tokio::test]
    async fn audited_memory_delegates_correctly() {
        let tmp = TempDir::new().unwrap();
        let inner = NoneMemory::new("none");
        let audited = AuditedMemory::new(inner, tmp.path()).unwrap();

        assert_eq!(audited.name(), "none");
        assert!(audited.health_check().await);
        assert_eq!(audited.count().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn audited_memory_logs_store_with_options_and_forwards() {
        let tmp = TempDir::new().unwrap();
        let inner = crate::sqlite::SqliteMemory::new("test", tmp.path()).unwrap();
        let audited = AuditedMemory::new(inner, tmp.path()).unwrap();

        audited
            .store_with_options(
                "opt_key",
                "opt_value",
                MemoryCategory::Core,
                None,
                StoreOptions::default().with_namespace("ns1"),
            )
            .await
            .unwrap();

        audited.flush_audit().await.expect("audit flush");
        assert_eq!(audited.audit_count().unwrap(), 1);
        let entry = audited.inner().get("opt_key").await.unwrap().unwrap();
        assert_eq!(
            entry.namespace, "ns1",
            "store_with_options must forward the full options to the wrapped backend"
        );
    }

    #[tokio::test]
    async fn audited_memory_purge_session_logs_and_forwards() {
        let tmp = TempDir::new().unwrap();
        let inner = crate::sqlite::SqliteMemory::new("test", tmp.path()).unwrap();
        let audited = AuditedMemory::new(inner, tmp.path()).unwrap();

        audited
            .store("p1", "v1", MemoryCategory::Conversation, Some("s1"))
            .await
            .unwrap();
        let purged = audited.purge_session("s1").await.unwrap();
        assert_eq!(
            purged, 1,
            "purge_session must forward to the wrapped backend"
        );

        audited.flush_audit().await.expect("audit flush");
        let conn = Connection::open(tmp.path().join("memory").join("audit.db")).unwrap();
        let purge_rows: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM memory_audit WHERE operation = 'purge'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(purge_rows, 1);
    }

    /// `supersede` and `stats` have inert trait defaults (no-op / empty);
    /// the decorator must forward both so wrapping a backend does not
    /// silently disable conflict supersede or zero out telemetry.
    #[tokio::test]
    async fn audited_memory_forwards_supersede_and_stats() {
        let tmp = TempDir::new().unwrap();
        let inner = crate::sqlite::SqliteMemory::new("test", tmp.path()).unwrap();
        let audited = AuditedMemory::new(inner, tmp.path()).unwrap();

        audited
            .store(
                "a",
                "the office is in Denver",
                MemoryCategory::Core,
                Some("s"),
            )
            .await
            .unwrap();
        audited
            .store(
                "b",
                "the office is in Boulder",
                MemoryCategory::Core,
                Some("s"),
            )
            .await
            .unwrap();

        let entries = audited.inner().list(None, None).await.unwrap();
        let old_id = entries.iter().find(|e| e.key == "a").unwrap().id.clone();
        let new_id = entries.iter().find(|e| e.key == "b").unwrap().id.clone();

        audited.supersede(&[old_id], &new_id).await.unwrap();

        let stats = audited.stats().await.unwrap();
        assert_eq!(stats.total_rows, 2);
        assert_eq!(
            stats.superseded_rows, 1,
            "supersede must reach the wrapped backend, not the trait default no-op"
        );
        assert_eq!(audited.reindex().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn audited_ops_emit_memory_audit_events_via_bridge() {
        use std::any::Any;
        use std::sync::{Arc as StdArc, Mutex as StdMutex};
        use zeroclaw_api::observability_traits::{Observer, ObserverEvent, ObserverMetric};

        let _writer_guard = zeroclaw_log::__private_test_writer_lock();
        let _hook_guard = zeroclaw_log::__private_test_hook_lock();
        zeroclaw_log::try_install_capture_subscriber();

        #[derive(Default)]
        struct CapturingObserver {
            events: StdMutex<Vec<ObserverEvent>>,
        }

        impl Observer for CapturingObserver {
            fn record_event(&self, event: &ObserverEvent) {
                self.events.lock().unwrap().push(event.clone());
            }
            fn record_metric(&self, _metric: &ObserverMetric) {}
            fn name(&self) -> &str {
                "capturing"
            }
            fn as_any(&self) -> &dyn Any {
                self
            }
        }

        let tmp = TempDir::new().unwrap();
        let audited = AuditedMemory::new(NoneMemory::new("none"), tmp.path()).unwrap();

        let observer = StdArc::new(CapturingObserver::default());
        ::zeroclaw_log::set_observer_bridge(observer.clone());
        audited
            .store("bridge_key", "v", MemoryCategory::Core, None)
            .await
            .unwrap();
        // The memory_audit event now fires from the writer thread; the
        // flush pins the point where it has been emitted.
        audited.flush_audit().await.expect("audit flush");
        ::zeroclaw_log::clear_observer_bridge();

        let events = observer.events.lock().unwrap();
        assert!(
            events.iter().any(|e| matches!(
                e,
                ObserverEvent::MemoryAudit { action, backend, success, .. }
                    if action == "store" && backend == "none" && *success
            )),
            "expected a MemoryAudit store event via the observer bridge"
        );
    }

    /// A backend whose limited read is native: `list_limited` records the
    /// limit and returns rows, while the unbounded `list` must never be
    /// reached on the listing path.
    struct LimitedProbe {
        entries: Vec<MemoryEntry>,
        limits: std::sync::Arc<std::sync::Mutex<Vec<usize>>>,
    }

    impl ::zeroclaw_api::attribution::Attributable for LimitedProbe {
        fn role(&self) -> ::zeroclaw_api::attribution::Role {
            ::zeroclaw_api::attribution::Role::Memory(
                ::zeroclaw_api::attribution::MemoryKind::InMemory,
            )
        }

        fn alias(&self) -> &str {
            "limited-probe"
        }
    }

    #[async_trait::async_trait]
    impl Memory for LimitedProbe {
        fn name(&self) -> &str {
            "limited-probe"
        }

        async fn store(
            &self,
            _key: &str,
            _content: &str,
            _category: MemoryCategory,
            _session_id: Option<&str>,
        ) -> anyhow::Result<()> {
            anyhow::bail!("test backend is read-only")
        }

        async fn recall(
            &self,
            _query: &str,
            _limit: usize,
            _session_id: Option<&str>,
            _since: Option<&str>,
            _until: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            Ok(Vec::new())
        }

        async fn get(&self, _key: &str) -> anyhow::Result<Option<MemoryEntry>> {
            Ok(None)
        }

        async fn list(
            &self,
            _category: Option<&MemoryCategory>,
            _session_id: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            panic!("the limited listing must not ride the unbounded list")
        }

        async fn list_limited(
            &self,
            _category: Option<&MemoryCategory>,
            _session_id: Option<&str>,
            limit: usize,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            self.limits.lock().unwrap().push(limit);
            Ok(self.entries.iter().take(limit).cloned().collect())
        }

        async fn forget(&self, _key: &str) -> anyhow::Result<bool> {
            Ok(false)
        }

        async fn forget_for_agent(&self, _key: &str, _agent_id: &str) -> anyhow::Result<bool> {
            Ok(false)
        }

        async fn count(&self) -> anyhow::Result<usize> {
            Ok(self.entries.len())
        }

        async fn health_check(&self) -> bool {
            true
        }

        async fn store_with_agent(
            &self,
            _key: &str,
            _content: &str,
            _category: MemoryCategory,
            _session_id: Option<&str>,
            _namespace: Option<&str>,
            _importance: Option<f64>,
            _agent_id: Option<&str>,
        ) -> anyhow::Result<()> {
            anyhow::bail!("test backend is read-only")
        }

        async fn recall_for_agents(
            &self,
            _allowed_agent_ids: &[&str],
            _query: &str,
            _limit: usize,
            _session_id: Option<&str>,
            _since: Option<&str>,
            _until: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            Ok(Vec::new())
        }
    }

    /// The limited listing must FORWARD to the backend's `list_limited` —
    /// the SQL-side bound survives the wrapper — and the limited read is
    /// audited like the plain list.
    #[tokio::test]
    async fn audited_memory_forwards_list_limited_and_logs_it() {
        let tmp = TempDir::new().unwrap();
        let limits = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let audited = AuditedMemory::new(
            LimitedProbe {
                entries: vec![],
                limits: limits.clone(),
            },
            tmp.path(),
        )
        .unwrap();

        let page = audited
            .list_limited(None, None, 3)
            .await
            .expect("the limited read forwards through the audit wrapper");

        assert_eq!(
            limits.lock().unwrap().as_slice(),
            &[3],
            "the limit must reach the backend's list_limited"
        );
        assert!(page.is_empty());
        audited.flush_audit().await.expect("audit flush");
        assert_eq!(
            audited.audit_count().unwrap(),
            1,
            "the limited listing is audited like the plain list"
        );
    }

    /// A backend whose filtered export window is native: `list_limited_filtered`
    /// records the `(offset, limit)` window; the unbounded `list` must never
    /// be reached on the export path.
    struct FilteredAuditProbe {
        entries: Vec<MemoryEntry>,
        windows: std::sync::Arc<std::sync::Mutex<Vec<(usize, usize)>>>,
    }

    impl ::zeroclaw_api::attribution::Attributable for FilteredAuditProbe {
        fn role(&self) -> ::zeroclaw_api::attribution::Role {
            ::zeroclaw_api::attribution::Role::Memory(
                ::zeroclaw_api::attribution::MemoryKind::InMemory,
            )
        }

        fn alias(&self) -> &str {
            "filtered-audit-probe"
        }
    }

    #[async_trait::async_trait]
    impl Memory for FilteredAuditProbe {
        fn name(&self) -> &str {
            "filtered-audit-probe"
        }

        async fn store(
            &self,
            _key: &str,
            _content: &str,
            _category: MemoryCategory,
            _session_id: Option<&str>,
        ) -> anyhow::Result<()> {
            anyhow::bail!("test backend is read-only")
        }

        async fn recall(
            &self,
            _query: &str,
            _limit: usize,
            _session_id: Option<&str>,
            _since: Option<&str>,
            _until: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            Ok(Vec::new())
        }

        async fn get(&self, _key: &str) -> anyhow::Result<Option<MemoryEntry>> {
            Ok(None)
        }

        async fn list(
            &self,
            _category: Option<&MemoryCategory>,
            _session_id: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            panic!("the filtered export must not ride the unbounded list")
        }

        async fn list_limited_filtered(
            &self,
            _filter: &ExportFilter,
            offset: usize,
            limit: usize,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            self.windows.lock().unwrap().push((offset, limit));
            Ok(self
                .entries
                .iter()
                .skip(offset)
                .take(limit)
                .cloned()
                .collect())
        }

        async fn forget(&self, _key: &str) -> anyhow::Result<bool> {
            Ok(false)
        }

        async fn forget_for_agent(&self, _key: &str, _agent_id: &str) -> anyhow::Result<bool> {
            Ok(false)
        }

        async fn count(&self) -> anyhow::Result<usize> {
            Ok(self.entries.len())
        }

        async fn health_check(&self) -> bool {
            true
        }

        async fn store_with_agent(
            &self,
            _key: &str,
            _content: &str,
            _category: MemoryCategory,
            _session_id: Option<&str>,
            _namespace: Option<&str>,
            _importance: Option<f64>,
            _agent_id: Option<&str>,
        ) -> anyhow::Result<()> {
            anyhow::bail!("test backend is read-only")
        }

        async fn recall_for_agents(
            &self,
            _allowed_agent_ids: &[&str],
            _query: &str,
            _limit: usize,
            _session_id: Option<&str>,
            _since: Option<&str>,
            _until: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            Ok(Vec::new())
        }
    }

    /// The filtered export window must FORWARD to the backend's
    /// `list_limited_filtered` — the pushed-down predicates and the paging
    /// window survive the wrapper — and the filtered read is audited like
    /// the plain list.
    #[tokio::test]
    async fn audited_memory_forwards_list_limited_filtered_and_logs_it() {
        let tmp = TempDir::new().unwrap();
        let windows = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let audited = AuditedMemory::new(
            FilteredAuditProbe {
                entries: vec![],
                windows: windows.clone(),
            },
            tmp.path(),
        )
        .unwrap();

        let filter = ExportFilter::default();
        let page = audited
            .list_limited_filtered(&filter, 40, 3)
            .await
            .expect("the filtered export window forwards through the audit wrapper");

        assert_eq!(
            windows.lock().unwrap().as_slice(),
            &[(40usize, 3usize)],
            "the paging window must reach the backend's list_limited_filtered"
        );
        assert!(page.is_empty());
        audited.flush_audit().await.expect("audit flush");
        assert_eq!(
            audited.audit_count().unwrap(),
            1,
            "the filtered export window is audited like the plain list"
        );
    }

    /// THE WS PUMP-STALL REGRESSION (the localized root cause, brief
    /// ws-nonblocking-audit): a stalled audit DB write must never block the
    /// turn's memory call. Before the fix, `recall` locked the shared audit
    /// mutex inline and waited on whatever held it — five concurrent
    /// recalls serialized behind one stalled insert and the WS ping loop
    /// starved (1011 at ~55s). The audit leg must absorb the stall off the
    /// caller's path: the call proceeds, and the record still lands once
    /// the stall clears.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn stalled_audit_db_does_not_block_the_memory_call() {
        let tmp = TempDir::new().unwrap();
        let audited = AuditedMemory::new(NoneMemory::new("none"), tmp.path()).unwrap();

        // Stall the audit write path: hold the connection's mutex the way a
        // slow /storage write holds it in production.
        let guard = audited.audit_conn_handle().lock();
        let started = std::time::Instant::now();
        let recalled = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            audited.recall("the query", 5, None, None, None),
        )
        .await;
        assert!(
            recalled.is_ok(),
            "recall must complete while the audit DB write is stalled (waited {:?})",
            started.elapsed()
        );
        drop(guard);

        audited.flush_audit().await.expect("audit flush");
        assert_eq!(
            audited.audit_count().unwrap(),
            1,
            "the audited recall must still land once the stall clears"
        );
    }

    /// The audit queue is bounded and fail-closed: while the writer is
    /// stalled, records beyond the capacity DROP (counted) instead of
    /// blocking the caller, every fired record is accounted for
    /// (landed + dropped == fired), and the drop is mirrored onto the log
    /// stream as a failed `memory_audit` event so the loss is visible in
    /// prod's WARN-floor container stream.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn stalled_audit_writer_bounds_the_queue_and_counts_drops() {
        use std::any::Any;
        use std::sync::{Arc as StdArc, Mutex as StdMutex};
        use zeroclaw_api::observability_traits::{Observer, ObserverEvent, ObserverMetric};

        let _writer_guard = zeroclaw_log::__private_test_writer_lock();
        let _hook_guard = zeroclaw_log::__private_test_hook_lock();
        zeroclaw_log::try_install_capture_subscriber();

        #[derive(Default)]
        struct CapturingObserver {
            events: StdMutex<Vec<ObserverEvent>>,
        }
        impl Observer for CapturingObserver {
            fn record_event(&self, event: &ObserverEvent) {
                self.events.lock().unwrap().push(event.clone());
            }
            fn record_metric(&self, _metric: &ObserverMetric) {}
            fn name(&self) -> &str {
                "capturing-drops"
            }
            fn as_any(&self) -> &dyn Any {
                self
            }
        }

        let tmp = TempDir::new().unwrap();
        // A small queue so the bound is reachable in microseconds.
        let audited =
            AuditedMemory::new_with_capacity(NoneMemory::new("none"), tmp.path(), 4).unwrap();

        let observer = StdArc::new(CapturingObserver::default());
        ::zeroclaw_log::set_observer_bridge(observer.clone());

        // Stall the writer, then fire well past the queue's capacity.
        let guard = audited.audit_conn_handle().lock();
        const FIRED: usize = 20;
        for i in 0..FIRED {
            let recalled = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                audited.recall(&format!("q{i}"), 1, None, None, None),
            )
            .await;
            assert!(
                recalled.is_ok(),
                "recall {i} must not block on the stalled audit DB"
            );
        }
        let dropped = audited.audit_dropped_count();
        assert!(
            dropped >= 1,
            "records beyond the queue capacity must drop and be counted, got {dropped}"
        );
        drop(guard);

        audited.flush_audit().await.expect("audit flush");
        ::zeroclaw_log::clear_observer_bridge();

        let landed = audited.audit_count().unwrap();
        assert_eq!(
            usize::try_from(dropped).unwrap() + landed,
            FIRED,
            "every fired record is either landed in the audit DB or counted as dropped"
        );
        assert!(
            observer
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|e| matches!(e, ObserverEvent::MemoryAudit { success: false, .. })),
            "the drop must be mirrored as a failed memory_audit event"
        );
    }
}
