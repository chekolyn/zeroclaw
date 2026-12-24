//! Per-call wall-clock budget for memory recall (tuning cycle 3).
//!
//! [`BudgetedMemory`] bounds each recall call: the ranked primary attempt
//! gets a soft wall-clock budget, and a call that exceeds it degrades to the
//! backend's recent-entries path (the empty-query contract) instead of
//! stalling the turn. Measured prod shape (2026-10-27): a 50K-row postgres
//! store seq-scanned per recall, costing 6.3–6.7s per `memory_recall` call
//! and 174.5s across 13 calls on one digest run — a latency bound was the
//! missing resource limit (size budgets already exist downstream:
//! `MemoryInjectConfig` caps entries/chars; this bounds TIME).
//!
//! The decorator wraps the per-agent handle (above `AgentScopedMemory`), so
//! the bound covers the whole per-call fan-out including the category-refill
//! loop — one budget per caller-visible recall, not per backend query.
//!
//! Degradation contract:
//!
//! - primary returns within the budget → ranked results, unchanged;
//! - primary errors before the budget elapses → the error propagates (a
//!   real backend failure must not be masked by a recency fallback);
//! - primary times out OR errors at/after the budget → one recent-entries
//!   fallback attempt within a bounded floor, then a WARN with the elapsed
//!   time; if the fallback also exceeds its budget the recall errors — the
//!   call is bounded either way;
//! - `soft_timeout == 0` disables the budget entirely (byte-identical
//!   pass-through, no timing overhead).
//!
//! Every bounded recall emits a trace record carrying `elapsed_ms`, the
//! result count, and whether the result was degraded, so future measurement
//! cycles see recall latency and breadth without new instrumentation.

use crate::traits::{
    ExportFilter, Memory, MemoryCategory, MemoryEntry, PrincipalScope, RecallExcludes,
};
use async_trait::async_trait;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Default per-call recall budget: 2 seconds. Healthy indexed recall is
/// milliseconds; this bounds the degraded tail (the measured prod pathology
/// was 6.3–6.7s per call).
pub const DEFAULT_RECALL_SOFT_TIMEOUT: Duration = Duration::from_millis(2000);

/// Wall-clock budget for the recent-entries fallback attempt. The fallback
/// path is the backend's cheapest recall (indexed recency), so a generous
/// floor is enough; it keeps the TOTAL call bounded at roughly
/// `soft_timeout + FALLBACK_BUDGET_FLOOR` even when the primary hangs.
const FALLBACK_BUDGET_FLOOR: Duration = Duration::from_millis(1000);

/// The recall OUTCOME counter — the denominator the log plane cannot give.
///
/// Success used to be recorded at DEBUG and degradation at WARN, so with the
/// deployed filter (`zeroclaw_log_event=warn`) only failures shipped: every
/// ratio quoted from logs was failures-over-nothing. This counter makes
/// `ok / degraded / error` measurable and joinable with
/// `zeroclaw.memory.recall.duration` (the latency histogram) on the same
/// OTLP→Mimir pipeline.
///
/// `reason` is a bounded CLASS, never the raw error: label cardinality has to
/// stay small enough for a Prometheus series.
#[cfg(feature = "observability-otel")]
mod outcome_telemetry {
    use opentelemetry::KeyValue;
    use opentelemetry::global;
        use std::sync::OnceLock;

    /// The same bucket set as the runtime's `zeroclaw.memory.recall.duration`
    /// (`otel.rs`): explicit SECOND-scale buckets, because OTel's default
    /// millisecond boundaries put every recall above 1 s in `+Inf` and the
    /// quantiles were interpolation artifacts (2026-11-20).
    const ATTEMPT_BUCKETS_S: [f64; 11] =
        [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1.0, 2.0, 4.0, 8.0];

    /// Resolve the instruments from the global provider AT RECORD TIME.
    ///
    /// Never cache them: `global::meter` returns the NO-OP meter until the
    /// runtime installs its SDK provider, and a cached instrument built from
    /// that meter stays a no-op for the life of the process. Production
    /// proved it (v18, 2026-11-21): 36 per-turn injections, the counter
    /// exported from v16/v17, and zero series after v18 — one recall during
    /// boot had poisoned a `OnceLock`. The SDK caches instruments by
    /// descriptor internally, so rebuilding per record costs a lookup.
    pub(crate) fn record(
        label: &str,
        outcome: &'static str,
        reason: Option<&str>,
        elapsed: std::time::Duration,
        rows: usize,
    ) {
        let meter = global::meter("zeroclaw");
        let attrs = outcome_attrs(label, outcome, reason, rows);
        meter
            .u64_counter("zeroclaw.memory.recall.outcome")
            .with_description(
                "Memory recall attempts by outcome (ok | degraded | error) and failure class",
            )
            .build()
            .add(1, &attrs);
        meter
            .f64_histogram("zeroclaw.memory.recall.attempt.duration")
            .with_description("Caller-visible latency of a recall attempt, by shape and outcome")
            .with_unit("s")
            .with_boundaries(ATTEMPT_BUCKETS_S.to_vec())
            .build()
            .record(elapsed.as_secs_f64(), &attrs);
    }

    /// `ZEROCLAW_ENV`, read once. Without it a canary rollout and a prod
    /// rollout write IDENTICAL series and the store alternates between their
    /// cumulative values — which made `increase()` read ~9x high on the prod
    /// counter on 2026-11-21 (raw counter +11, `increase[5m]` +48), so the
    /// ratio the counter exists to provide was unciteable.
    fn env_label() -> &'static str {
        static ENV: OnceLock<String> = OnceLock::new();
        ENV.get_or_init(|| std::env::var("ZEROCLAW_ENV").unwrap_or_else(|_| "unknown".to_string()))
    }

    /// `HOSTNAME` is the pod name in Kubernetes. Two pods of the same image
    /// still emit distinct series, which is what makes a per-image acceptance
    /// run attributable instead of fleet-wide.
    fn pod_label() -> &'static str {
        static POD: OnceLock<String> = OnceLock::new();
        POD.get_or_init(|| std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_string()))
    }

    /// Bucket a returned-row count for use as a metric label.
    ///
    /// The plane knows how FAST a recall is and whether it failed; it has never
    /// known whether the recall returned anything. That is the difference
    /// between "the read path is healthy" and "memory is contributing": after
    /// v19 refused to relax prose, recalls stopped failing and started
    /// returning nothing, and no instrument could see the difference.
    ///
    /// Bucketed, never the raw count: a label per row count is unbounded
    /// cardinality, and the question is a distribution shape, not an identity.
    fn rows_bucket(rows: usize) -> &'static str {
        match rows {
            0 => "0",
            1 => "1",
            2..=5 => "2-5",
            6..=20 => "6-20",
            _ => "20+",
        }
    }

    /// The attribute set shared by every recall instrument.
    fn outcome_attrs(
        label: &str,
        outcome: &'static str,
        reason: Option<&str>,
        rows: usize,
    ) -> Vec<KeyValue> {
        let mut attrs = Vec::with_capacity(6);
        attrs.push(KeyValue::new("recall", label.to_string()));
        attrs.push(KeyValue::new("outcome", outcome));
        if let Some(reason) = reason {
            attrs.push(KeyValue::new("reason", reason.to_string()));
        }
        attrs.push(KeyValue::new("rows", rows_bucket(rows)));
        attrs.push(KeyValue::new("env", env_label()));
        attrs.push(KeyValue::new("pod", pod_label()));
        attrs
    }

    /// The returned-row bucket is the difference between "healthy" and
    /// "contributing".
    ///
    /// The plane could measure recall latency and outcome but never whether a
    /// recall RETURNED anything — so after v19 stopped relaxing prose, recalls
    /// stopped failing and started returning nothing, and no instrument could
    /// tell the difference. Bucketed on purpose: a label per row count is
    /// unbounded cardinality, and the question is a distribution shape.
    #[cfg(feature = "observability-otel")]
    #[test]
    fn rows_bucket_is_bounded_and_monotonic() {
        use crate::recall_budget::outcome_telemetry::rows_bucket_for_test;

        assert_eq!(rows_bucket_for_test(0), "0");
        assert_eq!(rows_bucket_for_test(1), "1");
        assert_eq!(rows_bucket_for_test(2), "2-5");
        assert_eq!(rows_bucket_for_test(5), "2-5");
        assert_eq!(rows_bucket_for_test(6), "6-20");
        assert_eq!(rows_bucket_for_test(20), "6-20");
        assert_eq!(rows_bucket_for_test(21), "20+");
        // A recall limit is clamped to the candidate cap, never unbounded: the
        // top bucket must absorb it without inventing a new series.
        assert_eq!(rows_bucket_for_test(100_000), "20+");
    }

    /// The instruments must be resolved from the global provider at RECORD
    /// time, never captured once from whatever meter existed at first call.
    ///
    /// Production proved the difference (v18, 2026-11-21): 36 per-turn
    /// injections on prod, `zeroclaw.memory.recall.outcome` exported from
    /// v16/v17 — and zero series after v18, while the runtime's own metrics
    /// (built eagerly, after the SDK provider was installed) kept flowing.
    /// A `OnceLock` around instruments built from a meter resolved too early
    /// is a no-op forever: the SDK's global provider is installed lazily by
    /// the runtime, and one recall during boot poisons the cache for the
    /// process lifetime.
    #[test]
    fn instruments_follow_the_global_provider_installed_later() {
        use opentelemetry::KeyValue;
        use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};

        // Record BEFORE any provider exists: the global meter is the no-op.
        record("recall", "ok", None, std::time::Duration::from_millis(5), 0);

        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter.clone()).build())
            .build();
        opentelemetry::global::set_meter_provider(provider.clone());

        record(
            "recall",
            "degraded",
            Some("soft_budget"),
            std::time::Duration::from_secs(9),
            5,
        );
        provider.force_flush().expect("flush");

        let metrics = exporter.get_finished_metrics().expect("exported metrics");
        let names: Vec<String> = metrics
            .iter()
            .flat_map(|rm| rm.scope_metrics())
            .flat_map(|sm| sm.metrics())
            .map(|m| m.name().to_string())
            .collect();
        assert!(
            names.iter().any(|n| n == "zeroclaw.memory.recall.outcome"),
            "the outcome counter must reach the provider installed AFTER the first record: {names:?}"
        );
        assert!(
            names
                .iter()
                .any(|n| n == "zeroclaw.memory.recall.attempt.duration"),
            "the per-shape duration histogram must reach it too: {names:?}"
        );
        let _ = KeyValue::new("recall", "unused");
    }

    #[cfg(test)]
    pub(crate) fn rows_bucket_for_test(rows: usize) -> &'static str {
        rows_bucket(rows)
    }

    #[cfg(test)]
    pub(crate) fn attrs_for_test(
        label: &str,
        outcome: &'static str,
        reason: Option<&str>,
        rows: usize,
    ) -> Vec<KeyValue> {
        outcome_attrs(label, outcome, reason, rows)
    }
}

#[cfg(not(feature = "observability-otel"))]
mod outcome_telemetry {
    pub(crate) fn record(
        _label: &str,
        _outcome: &'static str,
        _reason: Option<&str>,
        _elapsed: std::time::Duration,
        _rows: usize,
    ) {
    }
}

/// Classify a recall failure into a bounded, series-friendly reason.
///
/// The raw error text goes to the log line; the metric label stays a small
/// enum so a Grafana query can group by cause without exploding series.
fn degradation_reason(error: &anyhow::Error) -> String {
    let text = error.to_string().to_ascii_lowercase();
    let class = if text.contains("serializing parameter") {
        "bind_mismatch"
    } else if text.contains("statement timeout") || text.contains("canceling statement") {
        "statement_timeout"
    } else if text.contains("soft budget") {
        "soft_budget"
    } else if text.contains("connection") || text.contains("closed") {
        "connection"
    } else if text.contains("does not exist") || text.contains("syntax") {
        "sql"
    } else {
        "other"
    };
    class.to_string()
}

/// Decorator that bounds recall wall-clock time and degrades gracefully.
/// Wraps the per-agent handle; non-generic over the inner backend so it can
/// wrap `Arc<dyn Memory>` compositions (the [`RetrievalPipeline`] pattern).
pub struct BudgetedMemory {
    inner: Arc<dyn Memory>,
    soft_timeout: Duration,
}

impl BudgetedMemory {
    pub fn new(inner: Arc<dyn Memory>, soft_timeout: Duration) -> Self {
        Self {
            inner,
            soft_timeout,
        }
    }

    fn disabled(&self) -> bool {
        self.soft_timeout.is_zero()
    }

    /// Bound one recall attempt: the ranked primary gets the soft budget; a
    /// budget-exhausted attempt (tokio timeout, or a backend error arriving
    /// at/after the budget — the shape a server-side per-attempt
    /// `statement_timeout` produces) gets exactly one recent-entries
    /// fallback within a bounded floor. Emits the elapsed/count/degraded
    /// trace record either way.
    async fn bounded<P, PF, F, FF>(
        &self,
        primary: P,
        fallback: F,
        label: &str,
    ) -> anyhow::Result<Vec<MemoryEntry>>
    where
        P: FnOnce() -> PF,
        PF: Future<Output = anyhow::Result<Vec<MemoryEntry>>>,
        F: FnOnce() -> FF,
        FF: Future<Output = anyhow::Result<Vec<MemoryEntry>>>,
    {
        let start = Instant::now();
        // The primary attempt's failure, carried into the WARN so the degrade
        // rate is attributable by cause (it used to be DEBUG-only and dropped).
        let mut primary_failure: Option<anyhow::Error> = None;
        let outcome = tokio::time::timeout(self.soft_timeout, primary()).await;
        let elapsed = start.elapsed();
        match outcome {
            Ok(Ok(entries)) => {
                ::zeroclaw_log::record!(
                    DEBUG,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_attrs(::serde_json::json!({
                            "recall": label,
                            "elapsed_ms": elapsed.as_millis() as u64,
                            "count": entries.len(),
                            "degraded": false,
                        })),
                    "memory recall completed within the soft budget"
                );
                outcome_telemetry::record(label, "ok", None, elapsed, entries.len());
                return Ok(entries);
            }
            // A real backend failure that did NOT consume the budget: the
            // recency fallback must not mask it.
            Ok(Err(error)) if elapsed < self.soft_timeout => {
                outcome_telemetry::record(
                    label,
                    "error",
                    Some(&degradation_reason(&error)),
                    elapsed,
                    0,
                );
                return Err(error);
            }
            // Budget exhausted: tokio timeout, or an error that arrived after
            // the budget elapsed (the server-side per-attempt cancel shape).
            Ok(Err(error)) => {
                ::zeroclaw_log::record!(
                    DEBUG,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_attrs(::serde_json::json!({
                            "recall": label,
                            "elapsed_ms": elapsed.as_millis() as u64,
                            "error": error.to_string(),
                        })),
                    "memory recall errored after exhausting the soft budget; degrading"
                );
                primary_failure = Some(error);
            }
            Err(_) => {}
        }

        // Degrade: one recent-entries attempt within a bounded floor. The
        // total call stays bounded at roughly soft + floor even when the
        // primary hangs.
        let fallback_budget = FALLBACK_BUDGET_FLOOR
            .max(self.soft_timeout.saturating_sub(start.elapsed()))
            .min(self.soft_timeout + FALLBACK_BUDGET_FLOOR);
        let fallback_start = Instant::now();
        match tokio::time::timeout(fallback_budget, fallback()).await {
            Ok(Ok(entries)) => {
                // `fallback_elapsed_ms` is the RECOVERY leg, never the recall
                // latency — reading it as "recall got slow" against the 8 s
                // budget is a misread the old field name invited.
                let reason = primary_failure
                    .as_ref()
                    .map(degradation_reason)
                    .unwrap_or_else(|| "soft_budget".to_string());
                ::zeroclaw_log::record!(
                    WARN,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                        .with_attrs(::serde_json::json!({
                            "recall": label,
                            "fallback_elapsed_ms": fallback_start.elapsed().as_millis() as u64,
                            "count": entries.len(),
                            "degraded": true,
                            "reason": reason,
                            "primary_error": primary_failure.as_ref().map(ToString::to_string),
                            "soft_timeout_ms": self.soft_timeout.as_millis() as u64,
                        })),
                    "memory recall exceeded the soft budget; degraded to recent-entries fallback"
                );
                outcome_telemetry::record(
                    label,
                    "degraded",
                    Some(&reason),
                    elapsed + fallback_start.elapsed(),
                    entries.len(),
                );
                Ok(entries)
            }
            Ok(Err(error)) => {
                ::zeroclaw_log::record!(
                    WARN,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(::serde_json::json!({
                            "recall": label,
                            "elapsed_ms": fallback_start.elapsed().as_millis() as u64,
                            "degraded": true,
                            "error": error.to_string(),
                        })),
                    "memory recall fallback errored after the soft budget"
                );
                outcome_telemetry::record(
                    label,
                    "error",
                    Some(&degradation_reason(&error)),
                    elapsed + fallback_start.elapsed(),
                    0,
                );
                Err(error)
            }
            Err(_) => {
                ::zeroclaw_log::record!(
                    WARN,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(::serde_json::json!({
                            "recall": label,
                            "elapsed_ms": fallback_start.elapsed().as_millis() as u64,
                            "soft_timeout_ms": self.soft_timeout.as_millis() as u64,
                        })),
                    "memory recall fallback also exceeded its budget; recall failed bounded"
                );
                outcome_telemetry::record(
                    label,
                    "error",
                    Some("budget_exhausted"),
                    elapsed + fallback_start.elapsed(),
                    0,
                );
                Err(anyhow::anyhow!(
                    "memory recall ({label}) exceeded the soft budget ({:?}) and its fallback budget",
                    self.soft_timeout
                ))
            }
        }
    }
    /// Bound one enumeration attempt with NO fallback: an enumeration has no
    /// recency-fallback semantic — a partial or unrelated listing would
    /// overstate completeness to the caller (the evo SOPs' prefix
    /// enumeration) — so a budget-exhausted attempt (tokio timeout, or a
    /// backend error arriving at/after the budget) FAILS BOUNDED, carrying
    /// the same trace shape as [`Self::bounded`].
    async fn bounded_enumeration<P, PF>(
        &self,
        primary: P,
        label: &str,
    ) -> anyhow::Result<Vec<MemoryEntry>>
    where
        P: FnOnce() -> PF,
        PF: Future<Output = anyhow::Result<Vec<MemoryEntry>>>,
    {
        let start = Instant::now();
        let outcome = tokio::time::timeout(self.soft_timeout, primary()).await;
        let elapsed = start.elapsed();
        match outcome {
            Ok(Ok(entries)) => {
                ::zeroclaw_log::record!(
                    DEBUG,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_attrs(::serde_json::json!({
                            "recall": label,
                            "elapsed_ms": elapsed.as_millis() as u64,
                            "count": entries.len(),
                            "degraded": false,
                        })),
                    "memory enumeration completed within the soft budget"
                );
                outcome_telemetry::record(label, "ok", None, elapsed, entries.len());
                Ok(entries)
            }
            // A real backend failure that did NOT consume the budget: it
            // propagates as-is.
            Ok(Err(error)) if elapsed < self.soft_timeout => {
                outcome_telemetry::record(
                    label,
                    "error",
                    Some(&degradation_reason(&error)),
                    elapsed,
                    0,
                );
                Err(error)
            }
            Ok(Err(error)) => {
                ::zeroclaw_log::record!(
                    DEBUG,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_attrs(::serde_json::json!({
                            "recall": label,
                            "elapsed_ms": elapsed.as_millis() as u64,
                            "error": error.to_string(),
                        })),
                    "memory enumeration errored after exhausting the soft budget"
                );
                outcome_telemetry::record(
                    label,
                    "error",
                    Some(&degradation_reason(&error)),
                    elapsed,
                    0,
                );
                Err(error)
            }
            Err(_) => {
                ::zeroclaw_log::record!(
                    WARN,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(::serde_json::json!({
                            "recall": label,
                            "elapsed_ms": elapsed.as_millis() as u64,
                            "soft_timeout_ms": self.soft_timeout.as_millis() as u64,
                        })),
                    "memory enumeration exceeded the soft budget; failed bounded"
                );
                outcome_telemetry::record(label, "error", Some("soft_budget"), elapsed, 0);
                Err(anyhow::anyhow!(
                    "memory enumeration ({label}) exceeded the soft budget ({:?})",
                    self.soft_timeout
                ))
            }
        }
    }
}

impl ::zeroclaw_api::attribution::Attributable for BudgetedMemory {
    fn role(&self) -> ::zeroclaw_api::attribution::Role {
        self.inner.role()
    }

    fn alias(&self) -> &str {
        self.inner.alias()
    }
}

#[async_trait]
impl Memory for BudgetedMemory {
    fn name(&self) -> &str {
        self.inner.name()
    }

    async fn recall(
        &self,
        query: &str,
        limit: usize,
        session_id: Option<&str>,
        since: Option<&str>,
        until: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        if self.disabled() {
            return self
                .inner
                .recall(query, limit, session_id, since, until)
                .await;
        }
        self.bounded(
            || self.inner.recall(query, limit, session_id, since, until),
            || self.inner.recall("", limit, session_id, since, until),
            "recall",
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
        if self.disabled() {
            return self
                .inner
                .recall_filtered_scoped(
                    excludes,
                    allowed_agent_ids,
                    query,
                    limit,
                    session_id,
                    since,
                    until,
                )
                .await;
        }
        // The degraded fallback keeps the CALLER's excludes: a budget-tripped
        // recall that silently returned excluded rows would be a leak, not a
        // degradation.
        self.bounded(
            || {
                self.inner.recall_filtered_scoped(
                    excludes,
                    allowed_agent_ids,
                    query,
                    limit,
                    session_id,
                    since,
                    until,
                )
            },
            || {
                self.inner.recall_filtered_scoped(
                    excludes,
                    allowed_agent_ids,
                    "",
                    limit,
                    session_id,
                    since,
                    until,
                )
            },
            "recall_filtered_scoped",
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
        if self.disabled() {
            return self
                .inner
                .recall_for_agents(allowed_agent_ids, query, limit, session_id, since, until)
                .await;
        }
        self.bounded(
            || {
                self.inner
                    .recall_for_agents(allowed_agent_ids, query, limit, session_id, since, until)
            },
            || {
                self.inner
                    .recall_for_agents(allowed_agent_ids, "", limit, session_id, since, until)
            },
            "recall_for_agents",
        )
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
        if self.disabled() {
            return self
                .inner
                .recall_for_principal(scope, query, limit, session_id, since, until)
                .await;
        }
        self.bounded(
            || {
                self.inner
                    .recall_for_principal(scope, query, limit, session_id, since, until)
            },
            || {
                self.inner
                    .recall_for_principal(scope, "", limit, session_id, since, until)
            },
            "recall_for_principal",
        )
        .await
    }

    async fn store(
        &self,
        key: &str,
        content: &str,
        category: MemoryCategory,
        session_id: Option<&str>,
    ) -> anyhow::Result<()> {
        self.inner.store(key, content, category, session_id).await
    }

    // The principal-plane surface passes through whole: the budget bounds
    // the RECALL family (the four recall shapes above, including
    // `recall_for_principal`); every other operation is a verbatim
    // delegation. Upstream's principal surface (#v0.9.1) reached this
    // wrapper through the agent stack, so the missing overrides would fail
    // closed at the trait defaults instead of reaching the backend below.
    async fn store_for_principal(
        &self,
        scope: &PrincipalScope,
        key: &str,
        content: &str,
        category: MemoryCategory,
        session_id: Option<&str>,
    ) -> anyhow::Result<()> {
        self.inner
            .store_for_principal(scope, key, content, category, session_id)
            .await
    }

    async fn get_for_principal(
        &self,
        scope: &PrincipalScope,
        key: &str,
    ) -> anyhow::Result<Option<MemoryEntry>> {
        self.inner.get_for_principal(scope, key).await
    }

    async fn list_for_principal(
        &self,
        scope: &PrincipalScope,
        category: Option<&MemoryCategory>,
        session_id: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        self.inner
            .list_for_principal(scope, category, session_id)
            .await
    }

    async fn forget_for_principal(
        &self,
        scope: &PrincipalScope,
        key: &str,
    ) -> anyhow::Result<bool> {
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
        self.inner.export_for_principal(scope, filter).await
    }

    async fn purge_namespace_for_principal(
        &self,
        scope: &PrincipalScope,
        namespace: &str,
    ) -> anyhow::Result<usize> {
        self.inner.purge_namespace_for_principal(scope, namespace).await
    }

    async fn purge_session_for_principal(
        &self,
        scope: &PrincipalScope,
        session_id: &str,
    ) -> anyhow::Result<usize> {
        self.inner.purge_session_for_principal(scope, session_id).await
    }

    async fn get(&self, key: &str) -> anyhow::Result<Option<MemoryEntry>> {
        self.inner.get(key).await
    }

    async fn list(
        &self,
        category: Option<&MemoryCategory>,
        session_id: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        self.inner.list(category, session_id).await
    }

    /// The prefix enumeration rides the backend's `list_prefixed` under the
    /// same wall-clock budget as the ranked recall — but with NO
    /// recent-entries fallback: an enumeration has no recency-fallback
    /// semantic, so an over-budget enumeration fails bounded rather than
    /// returning a partial or unrelated listing (see
    /// [`Self::bounded_enumeration`]).
    async fn list_prefixed(
        &self,
        prefix: &str,
        limit: usize,
        session_id: Option<&str>,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        if self.disabled() {
            return self.inner.list_prefixed(prefix, limit, session_id).await;
        }
        self.bounded_enumeration(
            || self.inner.list_prefixed(prefix, limit, session_id),
            "list_prefixed",
        )
        .await
    }

    /// The filtered export window rides the SAME wall-clock budget, applied
    /// PER PAGE (the export tool pages the full set through this method):
    /// a page that exceeds the budget fails bounded — an export page has no
    /// recent-entries fallback to degrade into — and the export stays
    /// complete via the tool's remaining pages.
    async fn list_limited_filtered(
        &self,
        filter: &ExportFilter,
        offset: usize,
        limit: usize,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        if self.disabled() {
            return self
                .inner
                .list_limited_filtered(filter, offset, limit)
                .await;
        }
        self.bounded_enumeration(
            || self.inner.list_limited_filtered(filter, offset, limit),
            "list_limited_filtered",
        )
        .await
    }

    async fn forget(&self, key: &str) -> anyhow::Result<bool> {
        self.inner.forget(key).await
    }

    async fn forget_for_agent(&self, key: &str, agent_id: &str) -> anyhow::Result<bool> {
        self.inner.forget_for_agent(key, agent_id).await
    }

    // The supersession surface passes through whole (the budget bounds the
    // recall family only). Upstream's supersession test drives the
    // convenience method through this wrapper; the trait's default is a
    // silent no-op, which would eat the call before the agent-scoped layer
    // converts it into the agent-scoped write.
    async fn supersede(&self, superseded_ids: &[String], new_id: &str) -> anyhow::Result<()> {
        self.inner.supersede(superseded_ids, new_id).await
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

    async fn count(&self) -> anyhow::Result<usize> {
        self.inner.count().await
    }

    async fn health_check(&self) -> bool {
        self.inner.health_check().await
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
        self.inner
            .store_with_agent(
                key, content, category, session_id, namespace, importance, agent_id,
            )
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn entry(key: &str, content: &str) -> MemoryEntry {
        MemoryEntry {
            principal_id: None,
            id: key.into(),
            key: key.into(),
            content: content.into(),
            category: MemoryCategory::Core,
            timestamp: "2026-10-27T00:00:00Z".into(),
            session_id: None,
            score: Some(0.9),
            namespace: "default".into(),
            importance: None,
            superseded_by: None,
            kind: None,
            pinned: false,
            tenant_id: None,
            agent_alias: None,
            agent_id: None,
        }
    }

    /// `MemoryEntry` has no `PartialEq` (field set drifts); compare on the
    /// identity pair the recall contract cares about.
    fn shape(entries: &[MemoryEntry]) -> Vec<(&str, &str)> {
        entries
            .iter()
            .map(|e| (e.key.as_str(), e.content.as_str()))
            .collect()
    }

    /// Fake backend: the ranked recall sleeps (the measured prod pathology,
    /// abstracted) while the recent-entries path (empty query) is instant —
    /// the shape the postgres fast path gives the real backend.
    struct SlowPrimaryMemory {
        primary_delay: Duration,
        primary_error: bool,
        fallback_delay: Duration,
        fallback_error: bool,
        ranked: Vec<MemoryEntry>,
        recent: Vec<MemoryEntry>,
        ranked_calls: AtomicUsize,
        recent_calls: AtomicUsize,
        agents_ranked_calls: AtomicUsize,
        agents_recent_calls: AtomicUsize,
    }

    impl SlowPrimaryMemory {
        fn new(primary_delay: Duration) -> Arc<Self> {
            Arc::new(Self {
                primary_delay,
                primary_error: false,
                fallback_delay: Duration::ZERO,
                fallback_error: false,
                ranked: vec![entry("ranked", "ranked result")],
                recent: vec![entry("recent", "recent fallback result")],
                ranked_calls: AtomicUsize::new(0),
                recent_calls: AtomicUsize::new(0),
                agents_ranked_calls: AtomicUsize::new(0),
                agents_recent_calls: AtomicUsize::new(0),
            })
        }

        fn failing_fallback(mut self) -> Self {
            self.fallback_error = true;
            self
        }
    }

    impl ::zeroclaw_api::attribution::Attributable for SlowPrimaryMemory {
        fn role(&self) -> ::zeroclaw_api::attribution::Role {
            ::zeroclaw_api::attribution::Role::Memory(
                ::zeroclaw_api::attribution::MemoryKind::InMemory,
            )
        }
        fn alias(&self) -> &str {
            "slow-primary"
        }
    }

    #[async_trait]
    impl Memory for SlowPrimaryMemory {
        fn name(&self) -> &str {
            "slow-primary"
        }

        async fn store(
            &self,
            _key: &str,
            _content: &str,
            _category: MemoryCategory,
            _session_id: Option<&str>,
        ) -> anyhow::Result<()> {
            Ok(())
        }

        async fn recall(
            &self,
            query: &str,
            _limit: usize,
            _session_id: Option<&str>,
            _since: Option<&str>,
            _until: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            if query.is_empty() {
                self.recent_calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(self.fallback_delay).await;
                if self.fallback_error {
                    anyhow::bail!("fallback backend down");
                }
                return Ok(self.recent.clone());
            }
            self.ranked_calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(self.primary_delay).await;
            if self.primary_error {
                anyhow::bail!("primary backend down");
            }
            Ok(self.ranked.clone())
        }

        async fn get(&self, _key: &str) -> anyhow::Result<Option<MemoryEntry>> {
            Ok(None)
        }

        async fn list(
            &self,
            _category: Option<&MemoryCategory>,
            _session_id: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            Ok(Vec::new())
        }

        async fn forget(&self, _key: &str) -> anyhow::Result<bool> {
            Ok(false)
        }

        async fn forget_for_agent(&self, _key: &str, _agent_id: &str) -> anyhow::Result<bool> {
            Ok(false)
        }

        async fn count(&self) -> anyhow::Result<usize> {
            Ok(0)
        }

        async fn health_check(&self) -> bool {
            true
        }

        async fn store_with_agent(
            &self,
            key: &str,
            content: &str,
            category: MemoryCategory,
            session_id: Option<&str>,
            _namespace: Option<&str>,
            _importance: Option<f64>,
            _agent_id: Option<&str>,
        ) -> anyhow::Result<()> {
            self.store(key, content, category, session_id).await
        }

        async fn recall_for_agents(
            &self,
            _allowed_agent_ids: &[&str],
            query: &str,
            limit: usize,
            session_id: Option<&str>,
            since: Option<&str>,
            until: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            if query.is_empty() {
                self.agents_recent_calls.fetch_add(1, Ordering::SeqCst);
            } else {
                self.agents_ranked_calls.fetch_add(1, Ordering::SeqCst);
            }
            self.recall(query, limit, session_id, since, until).await
        }
    }

    const BUDGET: Duration = Duration::from_millis(100);
    /// CI slack over `BUDGET + FALLBACK_BUDGET_FLOOR` for scheduler jitter.
    const BOUNDED_SLACK: Duration = Duration::from_millis(1500);

    #[tokio::test]
    async fn slow_primary_degrades_to_recent_fallback_within_budget() {
        let fake = SlowPrimaryMemory::new(Duration::from_secs(2));
        let mem = BudgetedMemory::new(fake.clone(), BUDGET);
        let start = Instant::now();

        let results = mem.recall("query", 5, None, None, None).await.unwrap();
        let elapsed = start.elapsed();

        assert_eq!(shape(&results), vec![("recent", "recent fallback result")]);
        assert_eq!(
            fake.recent_calls.load(Ordering::SeqCst),
            1,
            "the recent-entries fallback must run exactly once"
        );
        assert!(
            elapsed < BUDGET + FALLBACK_BUDGET_FLOOR + BOUNDED_SLACK,
            "a recall must stay bounded (soft {BUDGET:?} + fallback floor); took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn fallback_timeout_is_bounded() {
        let mut fake = SlowPrimaryMemory::new(Duration::from_secs(2));
        let fallback_delay = Duration::from_secs(2);
        let mut_inner = Arc::get_mut(&mut fake).expect("single owner");
        mut_inner.fallback_delay = fallback_delay;
        let mem = BudgetedMemory::new(fake, BUDGET);
        let start = Instant::now();

        let result = mem.recall("query", 5, None, None, None).await;
        let elapsed = start.elapsed();

        assert!(result.is_err(), "an unbounded primary AND fallback must error");
        assert!(
            elapsed < BUDGET + FALLBACK_BUDGET_FLOOR + BOUNDED_SLACK,
            "the total call must stay bounded even when both attempts stall; took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn fast_primary_returns_ranked_results_unchanged() {
        let fake = SlowPrimaryMemory::new(Duration::ZERO);
        let mem = BudgetedMemory::new(fake.clone(), BUDGET);

        let results = mem.recall("query", 5, None, None, None).await.unwrap();

        assert_eq!(shape(&results), vec![("ranked", "ranked result")]);
        assert_eq!(
            fake.recent_calls.load(Ordering::SeqCst),
            0,
            "a primary within budget must never touch the fallback"
        );
    }

    #[tokio::test]
    async fn disabled_budget_is_passthrough() {
        let fake = SlowPrimaryMemory::new(Duration::from_millis(250));
        let mem = BudgetedMemory::new(fake.clone(), Duration::ZERO);
        let start = Instant::now();

        let results = mem.recall("query", 5, None, None, None).await.unwrap();
        let elapsed = start.elapsed();

        assert_eq!(shape(&results), vec![("ranked", "ranked result")]);
        assert!(
            elapsed >= Duration::from_millis(250),
            "the disabled budget must not interrupt the primary attempt"
        );
        assert_eq!(fake.recent_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn backend_error_within_budget_propagates() {
        let mut fake = SlowPrimaryMemory::new(Duration::ZERO);
        Arc::get_mut(&mut fake)
            .expect("single owner")
            .primary_error = true;
        let mem = BudgetedMemory::new(fake.clone(), BUDGET);

        let result = mem.recall("query", 5, None, None, None).await;

        assert!(result.is_err(), "a fast backend error must propagate as-is");
        assert_eq!(
            fake.recent_calls.load(Ordering::SeqCst),
            0,
            "a real failure before the budget must not be masked by the fallback"
        );
    }

    #[tokio::test]
    async fn recall_for_agents_degrades_to_recency_fallback() {
        let fake = SlowPrimaryMemory::new(Duration::from_secs(2));
        let mem = BudgetedMemory::new(fake.clone(), BUDGET);
        let start = Instant::now();

        let results = mem
            .recall_for_agents(&["agent-1"], "query", 5, None, None, None)
            .await
            .unwrap();
        let elapsed = start.elapsed();

        assert_eq!(shape(&results), vec![("recent", "recent fallback result")]);
        assert_eq!(
            fake.agents_recent_calls.load(Ordering::SeqCst),
            1,
            "the fallback must reuse the same variant with an empty query"
        );
        assert!(
            elapsed < BUDGET + FALLBACK_BUDGET_FLOOR + BOUNDED_SLACK,
            "took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn degrading_fallback_error_surfaces_with_budget_intact() {
        let fake = Arc::try_unwrap(SlowPrimaryMemory::new(Duration::from_secs(2)))
            .ok()
            .expect("single owner")
            .failing_fallback();
        let fake = Arc::new(fake);
        let mem = BudgetedMemory::new(fake, BUDGET);
        let start = Instant::now();

        let result = mem.recall("query", 5, None, None, None).await;
        let elapsed = start.elapsed();

        assert!(result.is_err(), "the fallback error must surface");
        assert!(
            elapsed < BUDGET + FALLBACK_BUDGET_FLOOR + BOUNDED_SLACK,
            "took {elapsed:?}"
        );
    }

    #[test]
    fn default_soft_timeout_is_two_seconds() {
        assert_eq!(DEFAULT_RECALL_SOFT_TIMEOUT, Duration::from_millis(2000));
    }

    #[tokio::test]
    async fn decorator_coerces_to_arc_dyn_memory() {
        let inner = SlowPrimaryMemory::new(Duration::ZERO);
        let budgeted = Arc::new(BudgetedMemory::new(inner, BUDGET)) as Arc<dyn Memory>;
        let results = budgeted
            .recall("query", 5, None, None, None)
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
    }

    /// Fake backend whose `list_prefixed` sleeps (the measured prod
    /// enumeration shape, abstracted) while `list` is instant — so a test
    /// that observes the budget proves the DECORATOR bounds `list_prefixed`
    /// itself, not a default compose through the fast `list`.
    struct SlowPrefixMemory {
        prefix_delay: Duration,
        prefix_error: bool,
        prefix_calls: AtomicUsize,
        list_calls: AtomicUsize,
    }

    impl SlowPrefixMemory {
        fn new(prefix_delay: Duration) -> Arc<Self> {
            Arc::new(Self {
                prefix_delay,
                prefix_error: false,
                prefix_calls: AtomicUsize::new(0),
                list_calls: AtomicUsize::new(0),
            })
        }

        fn prefixed_entry(key: &str) -> MemoryEntry {
            MemoryEntry {
                principal_id: None,
                id: key.into(),
                key: key.into(),
                content: "prefixed enumeration result".into(),
                category: MemoryCategory::Core,
                timestamp: "2026-10-28T00:00:00Z".into(),
                session_id: None,
                score: None,
                namespace: "default".into(),
                importance: None,
                superseded_by: None,
                kind: None,
                pinned: false,
                tenant_id: None,
                agent_alias: None,
                agent_id: None,
            }
        }
    }

    impl ::zeroclaw_api::attribution::Attributable for SlowPrefixMemory {
        fn role(&self) -> ::zeroclaw_api::attribution::Role {
            ::zeroclaw_api::attribution::Role::Memory(
                ::zeroclaw_api::attribution::MemoryKind::InMemory,
            )
        }
        fn alias(&self) -> &str {
            "slow-prefix"
        }
    }

    #[async_trait]
    impl Memory for SlowPrefixMemory {
        fn name(&self) -> &str {
            "slow-prefix"
        }

        async fn store(
            &self,
            _key: &str,
            _content: &str,
            _category: MemoryCategory,
            _session_id: Option<&str>,
        ) -> anyhow::Result<()> {
            Ok(())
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
            self.list_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        }

        async fn list_prefixed(
            &self,
            _prefix: &str,
            _limit: usize,
            _session_id: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            self.prefix_calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(self.prefix_delay).await;
            if self.prefix_error {
                anyhow::bail!("prefix backend down");
            }
            Ok(vec![Self::prefixed_entry("ws:one"), Self::prefixed_entry("ws:two")])
        }

        async fn forget(&self, _key: &str) -> anyhow::Result<bool> {
            Ok(false)
        }

        async fn forget_for_agent(&self, _key: &str, _agent_id: &str) -> anyhow::Result<bool> {
            Ok(false)
        }

        async fn count(&self) -> anyhow::Result<usize> {
            Ok(0)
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
            Ok(())
        }

        async fn recall_for_agents(
            &self,
            _allowed_agent_ids: &[&str],
            query: &str,
            limit: usize,
            session_id: Option<&str>,
            since: Option<&str>,
            until: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            self.recall(query, limit, session_id, since, until).await
        }
    }

    /// The decorator routes the prefix enumeration through the inner
    /// backend's `list_prefixed` — not the default list-based compose — and
    /// a within-budget enumeration returns the backend's entries unchanged.
    #[tokio::test]
    async fn list_prefixed_within_budget_returns_prefixed_entries() {
        let fake = SlowPrefixMemory::new(Duration::ZERO);
        let mem = BudgetedMemory::new(fake.clone(), BUDGET);

        let results = mem.list_prefixed("ws:", 10, None).await.unwrap();

        assert_eq!(results.len(), 2, "the prefixed entries come through");
        assert_eq!(
            fake.prefix_calls.load(Ordering::SeqCst),
            1,
            "the decorator must call the backend's list_prefixed"
        );
        assert_eq!(
            fake.list_calls.load(Ordering::SeqCst),
            0,
            "the prefix enumeration must not ride the unbounded list compose"
        );
    }

    /// An over-budget enumeration FAILS BOUNDED (no truncated-result
    /// fallback: a partial enumeration would overstate completeness to the
    /// SOP consumer). The call returns an error naming the budget, within
    /// roughly the soft budget.
    #[tokio::test]
    async fn list_prefixed_over_budget_fails_bounded() {
        let fake = SlowPrefixMemory::new(Duration::from_secs(2));
        let mem = BudgetedMemory::new(fake, BUDGET);
        let start = Instant::now();

        let result = mem.list_prefixed("ws:", 10, None).await;
        let elapsed = start.elapsed();

        assert!(
            result.is_err(),
            "an over-budget enumeration must fail bounded, not return a partial listing"
        );
        assert!(
            result
                .err()
                .is_some_and(|e| e.to_string().contains("soft budget")),
            "the bounded failure must name the soft budget"
        );
        assert!(
            elapsed < BUDGET + BOUNDED_SLACK,
            "the enumeration must stay bounded by the soft budget; took {elapsed:?}"
        );
    }

    /// `soft_timeout == 0` disables the budget entirely — the decorator's
    /// disabled contract, mirrored for the enumeration: byte-identical
    /// pass-through.
    #[tokio::test]
    async fn list_prefixed_disabled_budget_is_passthrough() {
        let fake = SlowPrefixMemory::new(Duration::from_millis(250));
        let mem = BudgetedMemory::new(fake, Duration::ZERO);
        let start = Instant::now();

        let results = mem.list_prefixed("ws:", 10, None).await.unwrap();
        let elapsed = start.elapsed();

        assert_eq!(results.len(), 2);
        assert!(
            elapsed >= Duration::from_millis(250),
            "a disabled budget must not interrupt the enumeration"
        );
    }

    /// A backend whose filtered export window is native: `list_limited_filtered`
    /// takes the given delay and records its calls; the unbounded `list`
    /// must never be reached on the export path.
    struct SlowExportMemory {
        export_delay: Duration,
        export_error: bool,
        export_calls: AtomicUsize,
        list_calls: AtomicUsize,
    }

    impl SlowExportMemory {
        fn new(export_delay: Duration) -> Arc<Self> {
            Arc::new(Self {
                export_delay,
                export_error: false,
                export_calls: AtomicUsize::new(0),
                list_calls: AtomicUsize::new(0),
            })
        }

        fn export_entry(key: &str) -> MemoryEntry {
            MemoryEntry {
                principal_id: None,
                id: key.into(),
                key: key.into(),
                content: "filtered export window row".into(),
                category: MemoryCategory::Core,
                timestamp: "2026-11-18T00:00:00Z".into(),
                session_id: None,
                score: None,
                namespace: "default".into(),
                importance: None,
                superseded_by: None,
                kind: None,
                pinned: false,
                tenant_id: None,
                agent_alias: None,
                agent_id: None,
            }
        }
    }

    impl ::zeroclaw_api::attribution::Attributable for SlowExportMemory {
        fn role(&self) -> ::zeroclaw_api::attribution::Role {
            ::zeroclaw_api::attribution::Role::Memory(
                ::zeroclaw_api::attribution::MemoryKind::InMemory,
            )
        }
        fn alias(&self) -> &str {
            "slow-export"
        }
    }

    #[async_trait]
    impl Memory for SlowExportMemory {
        fn name(&self) -> &str {
            "slow-export"
        }

        async fn store(
            &self,
            _key: &str,
            _content: &str,
            _category: MemoryCategory,
            _session_id: Option<&str>,
        ) -> anyhow::Result<()> {
            Ok(())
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
            self.list_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        }

        async fn list_limited_filtered(
            &self,
            _filter: &ExportFilter,
            _offset: usize,
            _limit: usize,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            self.export_calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(self.export_delay).await;
            if self.export_error {
                anyhow::bail!("export backend down");
            }
            Ok(vec![
                Self::export_entry("exp:one"),
                Self::export_entry("exp:two"),
            ])
        }

        async fn forget(&self, _key: &str) -> anyhow::Result<bool> {
            Ok(false)
        }

        async fn forget_for_agent(&self, _key: &str, _agent_id: &str) -> anyhow::Result<bool> {
            Ok(false)
        }

        async fn count(&self) -> anyhow::Result<usize> {
            Ok(0)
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
            Ok(())
        }

        async fn recall_for_agents(
            &self,
            _allowed_agent_ids: &[&str],
            query: &str,
            limit: usize,
            session_id: Option<&str>,
            since: Option<&str>,
            until: Option<&str>,
        ) -> anyhow::Result<Vec<MemoryEntry>> {
            self.recall(query, limit, session_id, since, until).await
        }
    }

    /// The export's filtered window rides the SAME per-call wall-clock
    /// budget, applied PER PAGE (the tool pages the full set): a
    /// within-budget page forwards to the backend's `list_limited_filtered`
    /// — never the default list compose.
    #[tokio::test]
    async fn list_limited_filtered_within_budget_forwards_the_window() {
        let fake = SlowExportMemory::new(Duration::ZERO);
        let mem = BudgetedMemory::new(fake.clone(), BUDGET);

        let filter = ExportFilter::default();
        let results = mem.list_limited_filtered(&filter, 0, 10).await.unwrap();

        assert_eq!(results.len(), 2, "the filtered window comes through");
        assert_eq!(
            fake.export_calls.load(Ordering::SeqCst),
            1,
            "the decorator must call the backend's list_limited_filtered"
        );
        assert_eq!(
            fake.list_calls.load(Ordering::SeqCst),
            0,
            "the export page must not ride the unbounded list compose"
        );
    }

    /// An over-budget export page FAILS BOUNDED — the budget wraps each
    /// page, an export page has no recent-entries fallback to degrade into,
    /// and the tool's remaining pages never run (the whole export errors).
    #[tokio::test]
    async fn list_limited_filtered_over_budget_fails_bounded() {
        let fake = SlowExportMemory::new(Duration::from_secs(2));
        let mem = BudgetedMemory::new(fake, BUDGET);
        let start = Instant::now();

        let filter = ExportFilter::default();
        let result = mem.list_limited_filtered(&filter, 0, 10).await;
        let elapsed = start.elapsed();

        assert!(
            result.is_err(),
            "an over-budget export page must fail bounded, not return a partial window"
        );
        assert!(
            result
                .err()
                .is_some_and(|e| e.to_string().contains("soft budget")),
            "the bounded failure must name the soft budget"
        );
        assert!(
            elapsed < BUDGET + BOUNDED_SLACK,
            "the export page must stay bounded by the soft budget; took {elapsed:?}"
        );
    }

    /// `soft_timeout == 0` disables the budget — the disabled contract
    /// mirrored for the export page: byte-identical pass-through.
    #[tokio::test]
    async fn list_limited_filtered_disabled_budget_is_passthrough() {
        let fake = SlowExportMemory::new(Duration::from_millis(250));
        let mem = BudgetedMemory::new(fake, Duration::ZERO);
        let start = Instant::now();

        let filter = ExportFilter::default();
        let results = mem.list_limited_filtered(&filter, 0, 10).await.unwrap();
        let elapsed = start.elapsed();

        assert_eq!(results.len(), 2);
        assert!(
            elapsed >= Duration::from_millis(250),
            "a disabled budget must not interrupt the export page"
        );
    }
    /// The metric label must stay a bounded CLASS — a raw error string as a
    /// label would explode the series set, and the point of the counter is a
    /// queryable denominator, not a log copy.
    #[test]
    fn degradation_reason_classifies_without_leaking_the_message() {
        let cases: [(&str, &str); 5] = [
            ("error serializing parameter 3", "bind_mismatch"),
            ("canceling statement due to statement timeout", "statement_timeout"),
            ("memory recall (recall) exceeded the soft budget", "soft_budget"),
            ("connection closed", "connection"),
            ("something unexpected happened", "other"),
        ];
        for (message, expected) in cases {
            let err = anyhow::anyhow!("{message}");
            assert_eq!(degradation_reason(&err), expected, "message: {message}");
        }
    }
}
