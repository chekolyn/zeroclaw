use super::traits::{LlmMessageSnapshot, Observer, ObserverEvent, ObserverMetric};
use crate::observability::otel_config::OtelContentConfig;
use opentelemetry::metrics::{Counter, Gauge, Histogram};
use opentelemetry::propagation::TextMapCompositePropagator;
use opentelemetry::trace::{Span, SpanKind, Status, TraceContextExt as _, Tracer};
use opentelemetry::{Context, KeyValue, global};
use opentelemetry_otlp::{WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::propagation::{BaggagePropagator, TraceContextPropagator};
use opentelemetry_sdk::trace::SdkTracerProvider;
use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::SystemTime;
use zeroclaw_config::schema::OtelContentPolicy;
use zeroclaw_infra::redact::scrub_for_export;
use zeroclaw_infra::util::{truncate_field, truncate_json_leaves};

/// The start time of a backdated duration span: `now - measured` (the
/// in-repo backdating pattern every post-hoc duration span uses), saturating
/// at `now` when the clock cannot go back that far.
///
/// Audit-#2 4a: `tool_call.*` and `llm.*` were 0-duration point spans — tool
/// runtime and provider time survived only as attributes/arithmetic, so 958s
/// of a 1066s turn was invisible in Tempo. The `ToolCall` and `LlmResponse`
/// emissions now backdate their spans with this helper so both export real
/// durations while keeping their existing names and attributes compatible.
fn backdated_start(measured: std::time::Duration) -> SystemTime {
    SystemTime::now()
        .checked_sub(measured)
        .unwrap_or(SystemTime::now())
}

/// The span name and attributes of a `TurnPhase` event — the swarm-wedge
/// lane's per-segment between-rows spans. A pure builder so the emission
/// shape is testable without an export pipeline: the span is
/// `turn.<phase>`, backdated by the caller with [`backdated_start`], and the
/// segment's detail attrs flatten in verbatim.
#[allow(clippy::too_many_arguments)]
fn turn_phase_span_fields(
    phase: &str,
    duration: std::time::Duration,
    iteration: usize,
    detail_attrs: &[(String, String)],
    channel: &Option<String>,
    agent_alias: &Option<String>,
    parent_agent_alias: &Option<String>,
    turn_id: &Option<String>,
) -> (String, Vec<KeyValue>) {
    (
        format!("turn.{phase}"),
        vec![
            KeyValue::new("zeroclaw.turn_phase", phase.to_string()),
            KeyValue::new("duration_s", duration.as_secs_f64()),
            KeyValue::new("iteration", iteration as i64),
            KeyValue::new("zeroclaw.channel", channel.clone().unwrap_or_default()),
            KeyValue::new("gen_ai.agent.name", agent_alias.clone().unwrap_or_default()),
            KeyValue::new(
                "zeroclaw.parent_agent_alias",
                parent_agent_alias.clone().unwrap_or_default(),
            ),
            KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
        ]
        .into_iter()
        .chain(
            detail_attrs
                .iter()
                .map(|(key, value)| KeyValue::new(key.clone(), value.clone())),
        )
        .collect(),
    )
}

struct ActiveAgentSpan {
    span: global::BoxedSpan,
    context: Context,
    first_user_input: Option<String>,
    last_output_text: Option<String>,
}

/// Install the W3C `TraceContext` + `Baggage` composite propagator as the
/// process-global text-map propagator.
///
/// Once installed, `global::text_map_propagator().inject(...)` / `.extract(...)`
/// carry `traceparent` + `baggage` across process boundaries (HTTP headers,
/// MQTT5 user-properties). Called once from `OtelObserver::new` after the
/// tracer provider is set.
pub(crate) fn install_w3c_propagator() {
    global::set_text_map_propagator(TextMapCompositePropagator::new(vec![
        Box::new(TraceContextPropagator::new()),
        Box::new(BaggagePropagator::new()),
    ]));
}

/// OpenTelemetry-backed observer — exports traces and metrics via OTLP.
pub struct OtelObserver {
    /// Per-observer OTel content policy, derived once from
    /// `ObservabilityConfig` at construction. Owned by this instance so the
    /// export boundary (`record_event` + attribute builders) consults a stable
    /// privacy policy that no other observer can overwrite.
    content_config: OtelContentConfig,
    tracer_provider: SdkTracerProvider,
    meter_provider: SdkMeterProvider,

    // Metrics instruments
    agent_starts: Counter<u64>,
    agent_duration: Histogram<f64>,
    llm_calls: Counter<u64>,
    llm_duration: Histogram<f64>,
    tool_calls: Counter<u64>,
    tool_duration: Histogram<f64>,
    channel_messages: Counter<u64>,
    heartbeat_ticks: Counter<u64>,
    errors: Counter<u64>,
    request_latency: Histogram<f64>,
    tokens_used: Counter<u64>,
    active_sessions: Gauge<u64>,
    queue_depth: Gauge<u64>,
    memory_recall_count: Counter<u64>,
    memory_recall_duration: Histogram<f64>,
    memory_store_count: Counter<u64>,
    memory_audit_count: Counter<u64>,
    rag_retrieve_count: Counter<u64>,
    rag_retrieve_duration: Histogram<f64>,
    rules_discovery_walk_count: Counter<u64>,
    rules_discovery_duration: Histogram<f64>,
    rules_discovery_wait_duration: Histogram<f64>,
    session_queue_timeouts: Counter<u64>,
    session_queue_full: Counter<u64>,
    steering_refusals: Counter<u64>,
    ws_upgrade_duration: Histogram<f64>,

    // Turn span tracking for parent/child correlation
    active_agent_spans: Mutex<HashMap<String, ActiveAgentSpan>>,
}

/// Process-global OTel export pipeline: exporters, providers, and the global
/// registrations. `create_observer` runs per agent-loop construction and the
/// daemon holds those observers for the loop's lifetime; before this
/// singleton each construction built and pinned a full export stack
/// (batch-processor + periodic-reader threads, a reqwest pool) and re-swapped
/// the global providers — one leaked stack per long-lived observer, provider
/// churn under load, and metric aggregation fragmented across providers that
/// never export. First construction wins; later observers share the
/// pipeline; a failed first construction is retried on the next observer.
struct OtelPipeline {
    tracer_provider: SdkTracerProvider,
    meter_provider: SdkMeterProvider,
    endpoint: String,
}

static PIPELINE_CONSTRUCTIONS: AtomicUsize = AtomicUsize::new(0);

#[cfg(test)]
fn pipeline_construction_count() -> usize {
    PIPELINE_CONSTRUCTIONS.load(Ordering::Relaxed)
}

/// Returns the process's one [`OtelPipeline`], building it on first use.
/// Observability config is process-global (`[observability]`); when a later
/// caller requests a different endpoint the existing pipeline wins and the
/// disagreement is surfaced as a warning.
fn shared_pipeline(
    endpoint: Option<&str>,
    service_name: Option<&str>,
    headers: Option<HashMap<String, String>>,
) -> Result<Arc<OtelPipeline>, String> {
    static PIPELINE: Mutex<Option<Arc<OtelPipeline>>> = Mutex::new(None);
    let mut slot = PIPELINE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(pipeline) = slot.as_ref() {
        if endpoint.unwrap_or("http://localhost:4318") != pipeline.endpoint {
            ::zeroclaw_log::record!(
                WARN,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                    .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                    .with_attrs(::serde_json::json!({
                        "requested": endpoint.unwrap_or("http://localhost:4318"),
                        "active": pipeline.endpoint
                    })),
                "OTel pipeline already initialized; keeping the existing endpoint"
            );
        }
        return Ok(Arc::clone(pipeline));
    }
    let pipeline = Arc::new(build_pipeline(endpoint, service_name, headers)?);
    PIPELINE_CONSTRUCTIONS.fetch_add(1, Ordering::Relaxed);
    *slot = Some(Arc::clone(&pipeline));
    Ok(pipeline)
}

/// Builds the pipeline's exporters and providers, registers them globally,
/// and installs the W3C propagator and the tracing bridge. HTTP/protobuf
/// transport; falls back to `http://localhost:4318` when no endpoint is
/// provided.
fn build_pipeline(
    endpoint: Option<&str>,
    service_name: Option<&str>,
    headers: Option<HashMap<String, String>>,
) -> Result<OtelPipeline, String> {
    let base_endpoint = endpoint.unwrap_or("http://localhost:4318");
    let traces_endpoint = format!("{}/v1/traces", base_endpoint.trim_end_matches('/'));
    let metrics_endpoint = format!("{}/v1/metrics", base_endpoint.trim_end_matches('/'));
    let service_name = service_name.unwrap_or("zeroclaw");

    // ── Trace exporter ──────────────────────────────────────
    let mut span_builder = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(&traces_endpoint);
    if let Some(ref h) = headers {
        span_builder = span_builder.with_headers(h.clone());
    }
    let span_exporter = span_builder
        .build()
        .map_err(|e| format!("Failed to create OTLP span exporter: {e}"))?;

    let tracer_provider = SdkTracerProvider::builder()
        .with_batch_exporter(span_exporter)
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name(service_name.to_string())
                .build(),
        )
        .build();

    global::set_tracer_provider(tracer_provider.clone());

    // Install the W3C TraceContext + Baggage composite propagator so
    // `traceparent` + `baggage` carry across HTTP/MQTT boundaries. Runs once
    // per process now that the pipeline is a singleton.
    install_w3c_propagator();

    // The OTel bridge (a `tracing-opentelemetry` `OpenTelemetryLayer` wired
    // through a `ReloadLayer` slot in `install_global_subscriber`) was
    // installed with a no-op tracer (the provider wasn't set yet). Now
    // that the provider is set, swap the real bridge in so gateway
    // `tracing` spans (cron, SOP engine, channels, providers) export to
    // OTel alongside this observer's agent-loop spans. One activation per
    // process — previously this ran per observer construction.
    zeroclaw_log::activate_otel_bridge();

    // ── Metric exporter ─────────────────────────────────────
    let mut metric_builder = opentelemetry_otlp::MetricExporter::builder()
        .with_http()
        .with_endpoint(&metrics_endpoint);
    if let Some(ref h) = headers {
        metric_builder = metric_builder.with_headers(h.clone());
    }
    let metric_exporter = metric_builder
        .build()
        .map_err(|e| format!("Failed to create OTLP metric exporter: {e}"))?;

    let metric_reader =
        opentelemetry_sdk::metrics::PeriodicReader::builder(metric_exporter).build();

    let meter_provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
        .with_reader(metric_reader)
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name(service_name.to_string())
                .build(),
        )
        .build();

    global::set_meter_provider(meter_provider.clone());

    Ok(OtelPipeline {
        tracer_provider,
        meter_provider,
        endpoint: base_endpoint.to_string(),
    })
}

/// Second-scale buckets for the memory-path histograms.
///
/// The default OTel boundaries are `[0, 5, 10, 25, 50, 75, 100, 250, 500, 750,
/// 1000, 2500, 5000, 7500, 10000]`, which read as SECONDS here (these
/// instruments record seconds): every sample below five seconds lands in the
/// single `(0, 5]` bucket, so `histogram_quantile` answers with interpolation,
/// not measurement — p50 read 2.5 s and p95 4.75 s regardless of the real
/// distribution (2026-11-21), and a decision was nearly taken on those
/// numbers. These boundaries resolve the range that matters (10 ms – 8 s, the
/// recall soft budget).
const MEMORY_DURATION_BUCKETS_S: [f64; 11] =
    [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1.0, 2.0, 4.0, 8.0];

/// WebSocket chat upgrade handshake buckets (seconds). Fine resolution across
/// the stall band the Phase-1 diagnosis measured (7-18 s upgrades the client
/// experienced as dead air), plus the fast band a healthy handshake occupies.
const WS_UPGRADE_DURATION_BUCKETS_S: [f64; 12] = [
    0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 7.5, 10.0, 15.0, 20.0, 30.0,
];

impl OtelObserver {
    /// Create an observer attached to the process-global OTel pipeline (see
    /// [`shared_pipeline`]). The instruments are per-observer; the exporters,
    /// providers, and global registrations are constructed once per process
    /// and shared.
    pub(crate) fn new(
        endpoint: Option<&str>,
        service_name: Option<&str>,
        headers: Option<HashMap<String, String>>,
        content_config: OtelContentConfig,
    ) -> Result<Self, String> {
        let pipeline = shared_pipeline(endpoint, service_name, headers)?;

        // ── Create metric instruments ────────────────────────────
        let meter = global::meter("zeroclaw");

        let agent_starts = meter
            .u64_counter("zeroclaw.agent.starts")
            .with_description("Total agent invocations")
            .build();

        let agent_duration = meter
            .f64_histogram("zeroclaw.agent.duration")
            .with_description("Agent invocation duration in seconds")
            .with_unit("s")
            .build();

        let llm_calls = meter
            .u64_counter("zeroclaw.llm.calls")
            .with_description("Total LLM model_provider calls")
            .build();

        let llm_duration = meter
            .f64_histogram("zeroclaw.llm.duration")
            .with_description("LLM model_provider call duration in seconds")
            .with_unit("s")
            .build();

        let tool_calls = meter
            .u64_counter("zeroclaw.tool.calls")
            .with_description("Total tool calls")
            .build();

        let tool_duration = meter
            .f64_histogram("zeroclaw.tool.duration")
            .with_description("Tool execution duration in seconds")
            .with_unit("s")
            .build();

        let channel_messages = meter
            .u64_counter("zeroclaw.channel.messages")
            .with_description("Total channel messages")
            .build();

        let heartbeat_ticks = meter
            .u64_counter("zeroclaw.heartbeat.ticks")
            .with_description("Total heartbeat ticks")
            .build();

        let errors = meter
            .u64_counter("zeroclaw.errors")
            .with_description("Total errors by component")
            .build();

        let request_latency = meter
            .f64_histogram("zeroclaw.request.latency")
            .with_description("Request latency in seconds")
            .with_unit("s")
            .build();

        let tokens_used = meter
            .u64_counter("zeroclaw.tokens.used")
            .with_description("Total tokens consumed (monotonic)")
            .build();

        let active_sessions = meter
            .u64_gauge("zeroclaw.sessions.active")
            .with_description("Current number of active sessions")
            .build();

        let queue_depth = meter
            .u64_gauge("zeroclaw.queue.depth")
            .with_description("Current message queue depth")
            .build();

        let memory_recall_count = meter
            .u64_counter("zeroclaw.memory.recall.count")
            .with_description("Total memory.recall calls from the runtime boundary")
            .build();

        let memory_recall_duration = meter
            .f64_histogram("zeroclaw.memory.recall.duration")
            .with_description("memory.recall duration in seconds")
            .with_unit("s")
            .with_boundaries(MEMORY_DURATION_BUCKETS_S.to_vec())
            .build();

        let memory_store_count = meter
            .u64_counter("zeroclaw.memory.store.count")
            .with_description("Total memory.store calls from the runtime boundary")
            .build();

        let memory_audit_count = meter
            .u64_counter("zeroclaw.memory.audit.count")
            .with_description("Total memory audit trail actions")
            .build();

        let rag_retrieve_count = meter
            .u64_counter("zeroclaw.rag.retrieve.count")
            .with_description("Total rag.retrieve calls from the runtime boundary")
            .build();

        let rag_retrieve_duration = meter
            .f64_histogram("zeroclaw.rag.retrieve.duration")
            .with_description("rag.retrieve duration in seconds")
            .with_unit("s")
            .build();

        let rules_discovery_walk_count = meter
            .u64_counter("zeroclaw.rules.discovery.walk.count")
            .with_description("Total rules-hook discovery floor walks")
            .build();

        let rules_discovery_duration = meter
            .f64_histogram("zeroclaw.rules.discovery.duration")
            .with_description("Rules-hook discovery walk duration in seconds")
            .with_unit("s")
            .build();

        let rules_discovery_wait_duration = meter
            .f64_histogram("zeroclaw.rules.discovery.wait_duration")
            .with_description(
                "Time rules-hook discovery reads spent blocked (state lock + walk wait) in seconds",
            )
            .with_unit("s")
            .build();

        let session_queue_timeouts = meter
            .u64_counter("zeroclaw.session_queue.timeouts")
            .with_description("Session-queue turn waits that timed out")
            .build();

        let session_queue_full = meter
            .u64_counter("zeroclaw.session_queue.full")
            .with_description("Session-queue admissions rejected pre-wait")
            .build();

        let steering_refusals = meter
            .u64_counter("zeroclaw.steering.refusals")
            .with_description(
                "Mid-turn steering messages refused, by refusal code and session-key class",
            )
            .build();

        let ws_upgrade_duration = meter
            .f64_histogram("zeroclaw.ws.upgrade.duration")
            .with_description("WebSocket chat upgrade handshake duration in seconds")
            .with_unit("s")
            .with_boundaries(WS_UPGRADE_DURATION_BUCKETS_S.to_vec())
            .build();

        Ok(Self {
            content_config,
            tracer_provider: pipeline.tracer_provider.clone(),
            meter_provider: pipeline.meter_provider.clone(),
            agent_starts,
            agent_duration,
            llm_calls,
            llm_duration,
            tool_calls,
            tool_duration,
            channel_messages,
            heartbeat_ticks,
            errors,
            request_latency,
            tokens_used,
            active_sessions,
            queue_depth,
            memory_recall_count,
            memory_recall_duration,
            memory_store_count,
            memory_audit_count,
            rag_retrieve_count,
            rag_retrieve_duration,
            rules_discovery_walk_count,
            rules_discovery_duration,
            rules_discovery_wait_duration,
            session_queue_timeouts,
            session_queue_full,
            steering_refusals,
            ws_upgrade_duration,
            active_agent_spans: Mutex::new(HashMap::new()),
        })
    }

    fn parent_cx_for(&self, turn_id: Option<&str>) -> Context {
        if let Some(tid) = turn_id
            && let Some(entry) = self
                .active_agent_spans
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(tid)
        {
            return entry.context.clone();
        }
        Context::current()
    }
}

impl Observer for OtelObserver {
    fn record_event(&self, event: &ObserverEvent) {
        let tracer = global::tracer("zeroclaw");

        match event {
            ObserverEvent::AgentStart {
                model_provider,
                model,
                channel,
                agent_alias,
                turn_id,
            } => {
                self.agent_starts.add(
                    1,
                    &[
                        KeyValue::new("gen_ai.provider.name", model_provider.clone()),
                        KeyValue::new("gen_ai.request.model", model.clone()),
                    ],
                );

                let span = tracer.build(
                    opentelemetry::trace::SpanBuilder::from_name("gen_ai.agent.invoke")
                        .with_kind(SpanKind::Internal)
                        .with_attributes(vec![
                            KeyValue::new("gen_ai.provider.name", model_provider.clone()),
                            KeyValue::new("gen_ai.request.model", model.clone()),
                            KeyValue::new("zeroclaw.channel", channel.clone().unwrap_or_default()),
                            KeyValue::new(
                                "gen_ai.agent.name",
                                agent_alias.clone().unwrap_or_default(),
                            ),
                            KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
                        ]),
                );

                if let Some(tid) = turn_id {
                    let parent_cx =
                        Context::current().with_remote_span_context(span.span_context().clone());
                    self.active_agent_spans
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(
                            tid.clone(),
                            ActiveAgentSpan {
                                span,
                                context: parent_cx,
                                first_user_input: None,
                                last_output_text: None,
                            },
                        );
                }
            }
            ObserverEvent::LlmRequest {
                model_provider,
                model,
                messages_count,
                channel,
                agent_alias,
                parent_agent_alias,
                turn_id,
            } => {
                let parent_cx = self.parent_cx_for(turn_id.as_deref());
                let mut span = tracer.build_with_context(
                    opentelemetry::trace::SpanBuilder::from_name("llm.request")
                        .with_kind(SpanKind::Client)
                        .with_attributes(vec![
                            KeyValue::new("gen_ai.provider.name", model_provider.clone()),
                            KeyValue::new("gen_ai.request.model", model.clone()),
                            KeyValue::new("gen_ai.operation.name", "llm.request"),
                            KeyValue::new(
                                "zeroclaw.messages_count",
                                i64::try_from(*messages_count).unwrap_or(i64::MAX),
                            ),
                            KeyValue::new("zeroclaw.channel", channel.clone().unwrap_or_default()),
                            KeyValue::new(
                                "gen_ai.agent.name",
                                agent_alias.clone().unwrap_or_default(),
                            ),
                            KeyValue::new(
                                "zeroclaw.parent_agent_alias",
                                parent_agent_alias.clone().unwrap_or_default(),
                            ),
                            KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
                        ]),
                    &parent_cx,
                );
                span.end();
            }
            ObserverEvent::ToolCallStart {
                tool,
                tool_call_id,
                arguments,
                channel,
                agent_alias,
                parent_agent_alias,
                turn_id,
            } => {
                let mut span_attrs = vec![
                    KeyValue::new("gen_ai.operation.name", "execute_tool"),
                    KeyValue::new("tool.name", tool.clone()),
                    KeyValue::new("zeroclaw.channel", channel.clone().unwrap_or_default()),
                    KeyValue::new("gen_ai.agent.name", agent_alias.clone().unwrap_or_default()),
                    KeyValue::new(
                        "zeroclaw.parent_agent_alias",
                        parent_agent_alias.clone().unwrap_or_default(),
                    ),
                    KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
                ];
                if let Some(id) = tool_call_id {
                    span_attrs.push(KeyValue::new("gen_ai.tool.call.id", id.clone()));
                }

                // OTel-only content processing: scrub + truncate based on this
                // observer's instance-owned tool I/O policy.
                span_attrs.extend(tool_start_content_attrs(
                    arguments.as_deref(),
                    self.content_config,
                ));

                let parent_cx = self.parent_cx_for(turn_id.as_deref());
                let mut span = tracer.build_with_context(
                    opentelemetry::trace::SpanBuilder::from_name("tool_call.start")
                        .with_kind(SpanKind::Client)
                        .with_attributes(span_attrs),
                    &parent_cx,
                );
                span.end();
            }
            ObserverEvent::TurnComplete
            | ObserverEvent::CacheHit { .. }
            | ObserverEvent::CacheMiss { .. } => {}
            ObserverEvent::MemoryRecall {
                query_summary,
                duration,
                num_entries,
                backend,
                success,
                channel,
                agent_alias,
                turn_id,
            } => {
                let secs = duration.as_secs_f64();
                let start_time = backdated_start(*duration);

                let mut span_attrs = vec![
                    // Legacy / ZeroClaw-specific attrs
                    KeyValue::new("memory.backend", backend.clone()),
                    KeyValue::new("memory.hits", *num_entries as i64),
                    KeyValue::new("memory.success", *success),
                    KeyValue::new("duration_s", secs),
                    KeyValue::new("gen_ai.operation.name", "retrieval"),
                    KeyValue::new("gen_ai.system", backend.clone()),
                    KeyValue::new("zeroclaw.channel", channel.clone().unwrap_or_default()),
                    KeyValue::new("gen_ai.agent.name", agent_alias.clone().unwrap_or_default()),
                    KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
                ];
                if let Some(q) = query_summary {
                    // Langfuse-specific Input/Output pane attrs. Emitting
                    // both keeps vendor-agnostic backends happy while
                    // Langfuse renders the query and the hit count in its
                    // GenAI-aware retrieval view.
                    span_attrs.push(KeyValue::new("input.value", q.clone()));
                    span_attrs.push(KeyValue::new(
                        "output.value",
                        format!("{} hits", num_entries),
                    ));
                }

                let parent_cx = self.parent_cx_for(turn_id.as_deref());
                let mut span = tracer.build_with_context(
                    opentelemetry::trace::SpanBuilder::from_name("memory.recall")
                        .with_kind(SpanKind::Internal)
                        .with_start_time(start_time)
                        .with_attributes(span_attrs),
                    &parent_cx,
                );
                if *success {
                    span.set_status(Status::Ok);
                } else {
                    span.set_status(Status::error(""));
                }
                span.end();

                let metric_attrs = [KeyValue::new("backend", backend.clone())];
                self.memory_recall_count.add(1, &metric_attrs);
                self.memory_recall_duration.record(secs, &metric_attrs);
            }
            ObserverEvent::RagRetrieve {
                query_summary,
                duration,
                num_chunks,
                num_boards,
                channel,
                agent_alias,
                turn_id,
            } => {
                let secs = duration.as_secs_f64();
                let start_time = backdated_start(*duration);

                let mut span_attrs = vec![
                    KeyValue::new("rag.num_chunks", *num_chunks as i64),
                    KeyValue::new("rag.num_boards", *num_boards as i64),
                    KeyValue::new("duration_s", secs),
                    KeyValue::new("gen_ai.operation.name", "retrieval"),
                    KeyValue::new("gen_ai.system", "zeroclaw_rag"),
                    KeyValue::new("zeroclaw.channel", channel.clone().unwrap_or_default()),
                    KeyValue::new("gen_ai.agent.name", agent_alias.clone().unwrap_or_default()),
                    KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
                ];
                if let Some(q) = query_summary {
                    span_attrs.push(KeyValue::new("input.value", q.clone()));
                    span_attrs.push(KeyValue::new(
                        "output.value",
                        format!("{} chunks across {} boards", num_chunks, num_boards),
                    ));
                }

                let parent_cx = self.parent_cx_for(turn_id.as_deref());
                let mut span = tracer.build_with_context(
                    opentelemetry::trace::SpanBuilder::from_name("rag.retrieve")
                        .with_kind(SpanKind::Internal)
                        .with_start_time(start_time)
                        .with_attributes(span_attrs),
                    &parent_cx,
                );
                span.set_status(Status::Ok);
                span.end();

                self.rag_retrieve_count.add(1, &[]);
                self.rag_retrieve_duration.record(secs, &[]);
            }
            ObserverEvent::RulesHook {
                alias,
                turn_id,
                duration,
                injected_chars,
                manifest_count,
                attached_count,
                discovery_cache_hit,
                discovery_walked,
                discovery_walk_ms,
                discovery_wait_ms,
                discovery_stale_served,
                snapshot_revision,
                render_memo_hit,
                render_memo_hits,
                render_memo_misses,
                snapshot_mode,
            } => {
                // The rules hook's own span, a child of the turn's
                // gen_ai.agent.invoke (the same nesting memory.store/recall
                // get) — the rules leg of the prompt build stops being a dark
                // gap in the trace.
                let start_time = backdated_start(*duration);
                let span_attrs = vec![
                    KeyValue::new("hook", "rules"),
                    KeyValue::new("alias", alias.clone()),
                    KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
                    KeyValue::new(
                        "duration_ms",
                        u64::try_from(duration.as_millis()).unwrap_or(u64::MAX) as i64,
                    ),
                    KeyValue::new("injected_chars", *injected_chars as i64),
                    KeyValue::new("manifest_count", *manifest_count as i64),
                    KeyValue::new("attached_count", *attached_count as i64),
                    KeyValue::new("discovery_cache_hit", *discovery_cache_hit),
                    KeyValue::new("discovery_walked", *discovery_walked),
                    KeyValue::new("discovery_walk_ms", *discovery_walk_ms as i64),
                    KeyValue::new("discovery_wait_ms", *discovery_wait_ms as i64),
                    KeyValue::new("discovery_stale_served", *discovery_stale_served),
                    KeyValue::new("snapshot_revision", *snapshot_revision as i64),
                    KeyValue::new("render_memo_hit", *render_memo_hit),
                    KeyValue::new("render_memo_hits", *render_memo_hits as i64),
                    KeyValue::new("render_memo_misses", *render_memo_misses as i64),
                    KeyValue::new("snapshot_mode", snapshot_mode.clone()),
                ];
                let parent_cx = self.parent_cx_for(turn_id.as_deref());
                let mut span = tracer.build_with_context(
                    opentelemetry::trace::SpanBuilder::from_name("rules.hook")
                        .with_kind(SpanKind::Internal)
                        .with_start_time(start_time)
                        .with_attributes(span_attrs),
                    &parent_cx,
                );
                span.set_status(Status::Ok);
                span.end();
            }
            ObserverEvent::RulesDiscovery {
                floor,
                turn_id,
                background,
                cache_hit,
                walked,
                joined,
                walk_ms,
                wait_ms,
                roots,
                agents_md,
                stale_served,
                walk_truncated,
                visited_entries,
                snapshot_revision,
                snapshot_mode,
            } => {
                // One discovery read: on the stat-only hit path AND on a
                // walk, so the lock-wait time is recorded explicitly on every
                // shape of read. A background refresh walk (no turn of its
                // own) is a root span; a turn-path read nests under the turn.
                // Explicit derefs: `event` is `&ObserverEvent`, so the field
                // bindings are references — `u64::saturating_add` keeps this
                // version-proof across the container's rustc.
                let total_ms = u64::saturating_add(*walk_ms, *wait_ms);
                let start_time = SystemTime::now()
                    .checked_sub(std::time::Duration::from_millis(total_ms))
                    .unwrap_or(SystemTime::now());
                let span_attrs = vec![
                    KeyValue::new("rules.floor", floor.clone()),
                    KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
                    KeyValue::new("background", *background),
                    KeyValue::new("cache_hit", *cache_hit),
                    KeyValue::new("walked", *walked),
                    KeyValue::new("joined", *joined),
                    KeyValue::new("walk_ms", *walk_ms as i64),
                    KeyValue::new("wait_ms", *wait_ms as i64),
                    KeyValue::new("roots", *roots as i64),
                    KeyValue::new("agents_md", *agents_md as i64),
                    KeyValue::new("stale_served", *stale_served),
                    KeyValue::new("walk_truncated", *walk_truncated),
                    KeyValue::new("walk_visited_entries", *visited_entries as i64),
                    KeyValue::new("snapshot_revision", *snapshot_revision as i64),
                    KeyValue::new("snapshot_mode", snapshot_mode.clone()),
                ];
                let parent_cx = if *background {
                    // No turn context exists on the walk thread: a root span.
                    Context::current()
                } else {
                    self.parent_cx_for(turn_id.as_deref())
                };
                let mut span = tracer.build_with_context(
                    opentelemetry::trace::SpanBuilder::from_name("rules.discovery")
                        .with_kind(SpanKind::Internal)
                        .with_start_time(start_time)
                        .with_attributes(span_attrs),
                    &parent_cx,
                );
                span.set_status(Status::Ok);
                span.end();

                // Metrics. The walk counter/duration counts each walk exactly
                // once — on the event of the thread that RAN it (a turn-side
                // read that merely joined a walk sets `joined`). The
                // wait-duration histogram records every turn-path read: the
                // blocked time is the quantity the pre-fix turn path hid.
                let metric_attrs = [KeyValue::new("background", *background)];
                if *walked && !*joined {
                    self.rules_discovery_walk_count.add(1, &metric_attrs);
                    self.rules_discovery_duration
                        .record(*walk_ms as f64 / 1_000.0, &metric_attrs);
                }
                if !*background {
                    self.rules_discovery_wait_duration
                        .record(*wait_ms as f64 / 1_000.0, &metric_attrs);
                }
            }
            ObserverEvent::MemoryStore {
                category,
                backend,
                duration,
                success,
                channel,
                agent_alias,
                turn_id,
            } => {
                let secs = duration.as_secs_f64();
                let start_time = SystemTime::now()
                    .checked_sub(*duration)
                    .unwrap_or(SystemTime::now());

                let span_attrs = vec![
                    KeyValue::new("memory.category", category.clone()),
                    KeyValue::new("memory.backend", backend.clone()),
                    KeyValue::new("memory.success", *success),
                    KeyValue::new("duration_s", secs),
                    KeyValue::new("db.system", backend.clone()),
                    KeyValue::new("db.operation", "INSERT"),
                    KeyValue::new("zeroclaw.channel", channel.clone().unwrap_or_default()),
                    KeyValue::new("gen_ai.agent.name", agent_alias.clone().unwrap_or_default()),
                    KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
                ];

                let parent_cx = self.parent_cx_for(turn_id.as_deref());
                let mut span = tracer.build_with_context(
                    opentelemetry::trace::SpanBuilder::from_name("memory.store")
                        .with_kind(SpanKind::Internal)
                        .with_start_time(start_time)
                        .with_attributes(span_attrs),
                    &parent_cx,
                );
                if *success {
                    span.set_status(Status::Ok);
                } else {
                    span.set_status(Status::error(""));
                }
                span.end();

                let metric_attrs = [
                    KeyValue::new("category", category.clone()),
                    KeyValue::new("backend", backend.clone()),
                    KeyValue::new("success", success.to_string()),
                ];
                self.memory_store_count.add(1, &metric_attrs);
            }
            ObserverEvent::MemoryAudit {
                action,
                backend,
                duration,
                success,
            } => {
                let secs = duration.as_secs_f64();
                let start_time = SystemTime::now()
                    .checked_sub(*duration)
                    .unwrap_or(SystemTime::now());
                let span_attrs = vec![
                    KeyValue::new("memory.action", action.clone()),
                    KeyValue::new("memory.backend", backend.clone()),
                    KeyValue::new("memory.success", *success),
                    KeyValue::new("duration_s", secs),
                    KeyValue::new("db.system", backend.clone()),
                    KeyValue::new("db.operation", action.clone()),
                ];

                let mut span = tracer.build(
                    opentelemetry::trace::SpanBuilder::from_name("memory.audit")
                        .with_kind(SpanKind::Internal)
                        .with_start_time(start_time)
                        .with_attributes(span_attrs),
                );
                if *success {
                    span.set_status(Status::Ok);
                } else {
                    span.set_status(Status::error(""));
                }
                span.end();

                let metric_attrs = [
                    KeyValue::new("action", action.clone()),
                    KeyValue::new("backend", backend.clone()),
                    KeyValue::new("success", success.to_string()),
                ];
                self.memory_audit_count.add(1, &metric_attrs);
            }
            ObserverEvent::LlmResponse {
                model_provider,
                model,
                duration,
                success,
                error_message: _,
                input_tokens,
                output_tokens,
                channel,
                agent_alias,
                parent_agent_alias,
                turn_id,
                messages,
            } => {
                let secs = duration.as_secs_f64();
                let attrs = [
                    KeyValue::new("gen_ai.provider.name", model_provider.clone()),
                    KeyValue::new("gen_ai.request.model", model.clone()),
                    KeyValue::new("gen_ai.response.model", model.clone()),
                    KeyValue::new("gen_ai.operation.name", "llm.response"),
                    KeyValue::new("success", *success),
                    KeyValue::new("duration_s", secs),
                    KeyValue::new("zeroclaw.channel", channel.clone().unwrap_or_default()),
                    KeyValue::new("gen_ai.agent.name", agent_alias.clone().unwrap_or_default()),
                    KeyValue::new(
                        "zeroclaw.parent_agent_alias",
                        parent_agent_alias.clone().unwrap_or_default(),
                    ),
                    KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
                ];
                self.llm_calls.add(1, &attrs);
                self.llm_duration.record(secs, &attrs);

                let mut span_attrs = vec![
                    KeyValue::new("gen_ai.provider.name", model_provider.clone()),
                    KeyValue::new("gen_ai.request.model", model.clone()),
                    KeyValue::new("gen_ai.response.model", model.clone()),
                    KeyValue::new("gen_ai.operation.name", "llm.response"),
                    KeyValue::new("success", *success),
                    KeyValue::new("duration_s", secs),
                    KeyValue::new("zeroclaw.channel", channel.clone().unwrap_or_default()),
                    KeyValue::new("gen_ai.agent.name", agent_alias.clone().unwrap_or_default()),
                    KeyValue::new(
                        "zeroclaw.parent_agent_alias",
                        parent_agent_alias.clone().unwrap_or_default(),
                    ),
                    KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
                ];
                if let Some(input) = input_tokens {
                    span_attrs.push(KeyValue::new("gen_ai.usage.input_tokens", *input as i64));
                }
                if let Some(output) = output_tokens {
                    span_attrs.push(KeyValue::new("gen_ai.usage.output_tokens", *output as i64));
                }
                span_attrs.extend(message_attrs(messages, self.content_config));

                // Update agent span aggregation for turn-level gen_ai.input.messages / gen_ai.output.messages
                if let Some(tid) = turn_id
                    && let Ok(mut spans) = self.active_agent_spans.lock()
                    && let Some(agent_span) = spans.get_mut(tid)
                {
                    // Capture first user input (last user message in the input)
                    if agent_span.first_user_input.is_none()
                        && let Some(snap) = messages
                    {
                        agent_span.first_user_input = snap
                            .input
                            .iter()
                            .rev()
                            .find(|m| m.role == "user")
                            .map(|m| m.content.clone());
                    }
                    // Capture last output text (overwrites on each LLM call)
                    if let Some(snap) = messages
                        && let Some(text) = &snap.output_text
                    {
                        agent_span.last_output_text = Some(text.clone());
                    }
                }

                let parent_cx = self.parent_cx_for(turn_id.as_deref());
                let mut span = tracer.build_with_context(
                    opentelemetry::trace::SpanBuilder::from_name("llm.response")
                        .with_kind(SpanKind::Client)
                        // Audit-#2 4a: backdate with the event's measured
                        // duration so the span exports a real duration
                        // (provider call time), not a 0-duration point.
                        .with_start_time(backdated_start(*duration))
                        .with_attributes(span_attrs),
                    &parent_cx,
                );
                if *success {
                    span.set_status(Status::Ok);
                } else {
                    span.set_status(Status::error(""));
                }
                span.end();
            }
            ObserverEvent::AgentEnd {
                model_provider,
                model,
                duration,
                tokens_used,
                cost_usd,
                channel,
                agent_alias,
                turn_id,
            } => {
                if let Some(tid) = turn_id {
                    let entry = self
                        .active_agent_spans
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(tid);
                    if let Some(mut agent_span) = entry {
                        let secs = duration.as_secs_f64();
                        agent_span
                            .span
                            .set_attribute(KeyValue::new("duration_s", secs));
                        agent_span.span.set_attribute(KeyValue::new(
                            "zeroclaw.channel",
                            channel.clone().unwrap_or_default(),
                        ));
                        agent_span.span.set_attribute(KeyValue::new(
                            "gen_ai.agent.name",
                            agent_alias.clone().unwrap_or_default(),
                        ));
                        if let Some(usage) = tokens_used {
                            agent_span.span.set_attribute(KeyValue::new(
                                "gen_ai.usage.input_tokens",
                                usage.input_tokens as i64,
                            ));
                            agent_span.span.set_attribute(KeyValue::new(
                                "gen_ai.usage.output_tokens",
                                usage.output_tokens as i64,
                            ));
                        }
                        if let Some(c) = cost_usd {
                            agent_span.span.set_attribute(KeyValue::new("cost_usd", *c));
                        }

                        // Set agent span aggregation attributes based on this
                        // observer's instance-owned genai policy. Emit the
                        // GenAI semconv `gen_ai.input.messages` /
                        // `gen_ai.output.messages` (JSON-string encoded).
                        let config = self.content_config;
                        if config.genai_policy != OtelContentPolicy::Off {
                            if let Some(input) = agent_span.first_user_input
                                && let Some(val) = process_agent_message(
                                    &input,
                                    "user",
                                    config.genai_policy,
                                    config.genai_max_chars,
                                )
                            {
                                agent_span
                                    .span
                                    .set_attribute(KeyValue::new("gen_ai.input.messages", val));
                            }
                            if let Some(output) = agent_span.last_output_text
                                && let Some(val) = process_agent_message(
                                    &output,
                                    "assistant",
                                    config.genai_policy,
                                    config.genai_max_chars,
                                )
                            {
                                agent_span
                                    .span
                                    .set_attribute(KeyValue::new("gen_ai.output.messages", val));
                            }
                        }

                        agent_span.span.end();
                    }
                }

                let secs = duration.as_secs_f64();
                self.agent_duration.record(
                    secs,
                    &[
                        KeyValue::new("gen_ai.provider.name", model_provider.clone()),
                        KeyValue::new("gen_ai.request.model", model.clone()),
                        KeyValue::new("gen_ai.agent.name", agent_alias.clone().unwrap_or_default()),
                    ],
                );
            }
            ObserverEvent::ToolCall {
                tool,
                tool_call_id,
                duration,
                success,
                arguments,
                result,
                channel,
                agent_alias,
                parent_agent_alias,
                turn_id,
            } => {
                let secs = duration.as_secs_f64();

                let status = if *success {
                    Status::Ok
                } else {
                    Status::error("")
                };

                let mut span_attrs = vec![
                    KeyValue::new("gen_ai.operation.name", "execute_tool"),
                    KeyValue::new("tool.name", tool.clone()),
                    KeyValue::new("tool.success", *success),
                    KeyValue::new("duration_s", secs),
                    KeyValue::new("zeroclaw.channel", channel.clone().unwrap_or_default()),
                    KeyValue::new("gen_ai.agent.name", agent_alias.clone().unwrap_or_default()),
                    KeyValue::new(
                        "zeroclaw.parent_agent_alias",
                        parent_agent_alias.clone().unwrap_or_default(),
                    ),
                    KeyValue::new("zeroclaw.turn_id", turn_id.clone().unwrap_or_default()),
                ];
                if let Some(id) = tool_call_id {
                    span_attrs.push(KeyValue::new("gen_ai.tool.call.id", id.clone()));
                }

                // OTel-only content processing: scrub + truncate based on this
                // observer's instance-owned tool I/O policy.
                span_attrs.extend(tool_result_content_attrs(
                    arguments.as_deref(),
                    result.as_deref(),
                    self.content_config,
                ));
                let parent_cx = self.parent_cx_for(turn_id.as_deref());
                let mut span = tracer.build_with_context(
                    opentelemetry::trace::SpanBuilder::from_name("tool_call.result")
                        .with_kind(SpanKind::Internal)
                        // Audit-#2 4a: backdate with the tool call's measured
                        // duration so the span exports the tool's real
                        // execution time, not a 0-duration point; the
                        // `duration_s` attribute stays for compatibility.
                        .with_start_time(backdated_start(*duration))
                        .with_attributes(span_attrs),
                    &parent_cx,
                );
                span.set_status(status);
                span.end();

                let metric_attrs = [
                    KeyValue::new("tool", tool.clone()),
                    KeyValue::new("success", success.to_string()),
                ];
                self.tool_calls.add(1, &metric_attrs);
                self.tool_duration
                    .record(secs, &[KeyValue::new("tool", tool.clone())]);
            }
            ObserverEvent::TurnPhase {
                phase,
                duration,
                iteration,
                detail_attrs,
                channel,
                agent_alias,
                parent_agent_alias,
                turn_id,
            } => {
                // The swarm-wedge lane: one backdated duration span per
                // measured between-rows segment (the audit-#2 4a pattern), so
                // the post-tool window — through the SOP live-action drive —
                // is attributable in Tempo as `turn.<phase>`.
                let (span_name, span_attrs) = turn_phase_span_fields(
                    phase,
                    *duration,
                    *iteration,
                    detail_attrs,
                    channel,
                    agent_alias,
                    parent_agent_alias,
                    turn_id,
                );
                let parent_cx = self.parent_cx_for(turn_id.as_deref());
                let mut span = tracer.build_with_context(
                    opentelemetry::trace::SpanBuilder::from_name(span_name)
                        .with_kind(SpanKind::Internal)
                        .with_start_time(backdated_start(*duration))
                        .with_attributes(span_attrs),
                    &parent_cx,
                );
                span.end();
            }
            ObserverEvent::ChannelMessage { channel, direction } => {
                self.channel_messages.add(
                    1,
                    &[
                        KeyValue::new("channel", channel.clone()),
                        KeyValue::new("direction", direction.clone()),
                    ],
                );
            }
            ObserverEvent::HeartbeatTick => {
                self.heartbeat_ticks.add(1, &[]);
            }
            ObserverEvent::Error { component, message } => {
                // Create an error span for visibility in trace backends
                let mut span = tracer.build(
                    opentelemetry::trace::SpanBuilder::from_name("error")
                        .with_kind(SpanKind::Internal)
                        .with_attributes(vec![
                            KeyValue::new("component", component.clone()),
                            KeyValue::new("error.message", message.clone()),
                        ]),
                );
                span.set_status(Status::error(message.clone()));
                span.end();

                self.errors
                    .add(1, &[KeyValue::new("component", component.clone())]);
            }
            // `ObserverEvent` is `#[non_exhaustive]` — silently ignore any
            // future variant added by upstream `zeroclaw-api`.
            _ => {}
        }
    }

    fn record_metric(&self, metric: &ObserverMetric) {
        match metric {
            ObserverMetric::RequestLatency(d) => {
                self.request_latency.record(d.as_secs_f64(), &[]);
            }
            ObserverMetric::TokensUsed(t) => {
                self.tokens_used.add(*t, &[]);
            }
            ObserverMetric::ActiveSessions(s) => {
                self.active_sessions.record(*s, &[]);
            }
            ObserverMetric::QueueDepth(d) => {
                self.queue_depth.record(*d, &[]);
            }
            ObserverMetric::SessionQueueTimeouts(n) => {
                self.session_queue_timeouts.add(*n, &[]);
            }
            ObserverMetric::SessionQueueFull(n) => {
                self.session_queue_full.add(*n, &[]);
            }
            ObserverMetric::SteeringRefusals { code, key_class } => {
                self.steering_refusals.add(
                    1,
                    &[
                        KeyValue::new("code", *code),
                        KeyValue::new("key_class", *key_class),
                    ],
                );
            }
            ObserverMetric::WsUpgradeDuration(d) => {
                self.ws_upgrade_duration.record(d.as_secs_f64(), &[]);
            }
        }
    }

    fn flush(&self) {
        // Flush orphan live spans (turns that ended without AgentEnd)
        let orphans: Vec<ActiveAgentSpan> = self
            .active_agent_spans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .map(|(_, v)| v)
            .collect();
        for mut orphan in orphans {
            orphan.span.end();
        }

        if let Err(e) = self.tracer_provider.force_flush() {
            ::zeroclaw_log::record!(
                WARN,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                    .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                    .with_attrs(::serde_json::json!({"error": format!("{}", e)})),
                "OTel trace flush failed"
            );
        }
        if let Err(e) = self.meter_provider.force_flush() {
            ::zeroclaw_log::record!(
                WARN,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                    .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                    .with_attrs(::serde_json::json!({"error": format!("{}", e)})),
                "OTel metric flush failed"
            );
        }
        zeroclaw_log::flush_log_exporter();
    }

    fn name(&self) -> &str {
        "otel"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn strip_runtime_user_timestamp_prefix(content: &str) -> &str {
    const LABEL: &str = "[CURRENT DATE & TIME:";
    static TIMESTAMP_PATTERN: OnceLock<regex::Regex> = OnceLock::new();

    let Some(rest) = content.strip_prefix(LABEL) else {
        return content;
    };
    let Some(bracket_end) = rest.find(']') else {
        return content;
    };
    let timestamp = rest[..bracket_end].trim();
    let timestamp_regex = TIMESTAMP_PATTERN.get_or_init(|| {
        regex::Regex::new(r"^\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}\s+\S+$")
            .expect("the runtime timestamp pattern is a valid fixed regex")
    });
    if !timestamp_regex.is_match(timestamp) {
        return content;
    }
    let after_label = &rest[bracket_end + 1..];
    after_label
        .strip_prefix("\r\n\r\n")
        .or_else(|| after_label.strip_prefix("\n\n"))
        .unwrap_or(content)
}

fn strip_first_complete_block(content: &mut String, start_marker: &str, end_marker: &str) {
    let Some(start) = content.find(start_marker) else {
        return;
    };
    let end_search_start = start + start_marker.len();
    let Some(relative_end) = content[end_search_start..].find(end_marker) else {
        return;
    };
    let end = end_search_start + relative_end + end_marker.len();
    content.replace_range(start..end, "");
}

fn clean_for_display(content: &str) -> String {
    let mut cleaned = content.to_string();

    strip_first_complete_block(&mut cleaned, "[Memory context]", "[/Memory context]");
    strip_first_complete_block(&mut cleaned, "<tool_result", "</tool_result>");
    strip_first_complete_block(&mut cleaned, "<thinking>", "</thinking>");
    strip_first_complete_block(&mut cleaned, "<think>", "</think>");

    // Preserve the pre-existing cleanup for bare timestamps. The labeled
    // runtime envelope is removed only at the role-aware agent-message export
    // boundary so user-authored examples later in the message remain intact.
    let timestamp_regex = regex::Regex::new(r"\[\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}\s+\S+\]")
        .expect("static OTel timestamp regex must compile");
    cleaned = timestamp_regex.replace_all(&cleaned, "").to_string();

    // Remove tool results prefix
    let tool_results_prefix_regex = regex::Regex::new(r"(?m)^\[Tool results\]\s*\n?")
        .expect("static OTel tool-result prefix regex must compile");
    cleaned = tool_results_prefix_regex
        .replace_all(&cleaned, "")
        .to_string();

    // Clean up extra whitespace
    cleaned = cleaned
        .lines()
        .map(|line| line.trim())
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n");

    cleaned.trim().to_string()
}

fn process_agent_message(
    content: &str,
    role: &str,
    policy: OtelContentPolicy,
    max_chars: usize,
) -> Option<String> {
    let display_content = if role == "user" {
        strip_runtime_user_timestamp_prefix(content)
    } else {
        content
    };
    let cleaned = clean_for_display(display_content);
    let processed = if policy == OtelContentPolicy::Redacted {
        truncate_field(&cleaned, max_chars)
    } else {
        Some(cleaned)
    }?;
    let messages = vec![serde_json::json!({ "role": role, "content": processed })];
    serde_json::to_string(&messages).ok()
}

/// Scrub + (under `Redacted`) JSON-leaf-truncate tool arguments. Shared by
/// `tool_start_content_attrs` and `tool_result_content_attrs` so the JSON
/// truncation / scrubbing logic lives in one place.
fn process_tool_arguments(raw: &str, policy: OtelContentPolicy, max_chars: usize) -> String {
    let scrubbed = scrub_for_export(raw);
    if policy == OtelContentPolicy::Redacted {
        // Try JSON leaf truncation first, fall back to string truncation.
        match serde_json::from_str::<serde_json::Value>(&scrubbed) {
            Ok(parsed) => truncate_json_leaves(&parsed, max_chars)
                .and_then(|v| serde_json::to_string(&v).ok())
                .unwrap_or_else(|| truncate_field(&scrubbed, max_chars).unwrap_or(scrubbed)),
            Err(_) => truncate_field(&scrubbed, max_chars).unwrap_or(scrubbed),
        }
    } else {
        scrubbed
    }
}

/// Scrub + (under `Redacted`) string-truncate tool result text. Result text is
/// not assumed to be JSON, so it does not go through JSON-leaf truncation.
fn process_tool_result(raw: &str, policy: OtelContentPolicy, max_chars: usize) -> String {
    let scrubbed = scrub_for_export(raw);
    if policy == OtelContentPolicy::Redacted {
        truncate_field(&scrubbed, max_chars).unwrap_or(scrubbed)
    } else {
        scrubbed
    }
}

/// Build the `gen_ai.tool.arguments` / `input.value` attributes for a
/// `ToolCallStart` event under the given observer-owned content policy.
/// Returns an empty vec when the policy is `Off` or no arguments were supplied.
fn tool_start_content_attrs(arguments: Option<&str>, config: OtelContentConfig) -> Vec<KeyValue> {
    let (policy, max_chars) = (config.tool_io_policy, config.tool_io_max_chars);
    if policy == OtelContentPolicy::Off {
        return Vec::new();
    }
    let Some(args) = arguments else {
        return Vec::new();
    };
    let processed = process_tool_arguments(args, policy, max_chars);
    vec![
        KeyValue::new("gen_ai.tool.arguments", processed.clone()),
        KeyValue::new("input.value", processed),
    ]
}

/// Build the `gen_ai.tool.arguments` / `input.value` and `gen_ai.tool.result` /
/// `output.value` attributes for a `ToolCall` event under the given
/// observer-owned content policy. Returns an empty vec when the policy is `Off`;
/// otherwise emits whichever of arguments / result are present.
fn tool_result_content_attrs(
    arguments: Option<&str>,
    result: Option<&str>,
    config: OtelContentConfig,
) -> Vec<KeyValue> {
    let (policy, max_chars) = (config.tool_io_policy, config.tool_io_max_chars);
    if policy == OtelContentPolicy::Off {
        return Vec::new();
    }
    let mut attrs = Vec::new();
    if let Some(args) = arguments {
        let processed = process_tool_arguments(args, policy, max_chars);
        attrs.push(KeyValue::new("gen_ai.tool.arguments", processed.clone()));
        attrs.push(KeyValue::new("input.value", processed));
    }
    if let Some(res) = result {
        let processed = process_tool_result(res, policy, max_chars);
        attrs.push(KeyValue::new("gen_ai.tool.result", processed.clone()));
        attrs.push(KeyValue::new("output.value", processed));
    }
    attrs
}

fn message_attrs(
    messages: &Option<LlmMessageSnapshot>,
    config: OtelContentConfig,
) -> Vec<KeyValue> {
    let Some(snap) = messages else {
        return Vec::new();
    };

    let (policy, max_chars) = (config.genai_policy, config.genai_max_chars);

    if policy == OtelContentPolicy::Off {
        return Vec::new();
    }

    let mut attrs = Vec::new();

    if let Some(sys) = snap.system_instructions.as_ref()
        && let Some(truncated) = if policy == OtelContentPolicy::Redacted {
            truncate_field(sys, max_chars)
        } else {
            Some(sys.clone())
        }
    {
        attrs.push(KeyValue::new("gen_ai.system_instructions", truncated));
    }

    if !snap.input.is_empty() {
        let input_json = serde_json::to_string(
            &snap
                .input
                .iter()
                .map(|m| {
                    let source = if m.role == "user" {
                        strip_runtime_user_timestamp_prefix(&m.content)
                    } else {
                        &m.content
                    };
                    let content = if policy == OtelContentPolicy::Redacted {
                        truncate_field(source, max_chars).unwrap_or_else(|| source.to_string())
                    } else {
                        source.to_string()
                    };
                    serde_json::json!({ "role": m.role, "content": content })
                })
                .collect::<Vec<_>>(),
        )
        .unwrap_or_else(|_| "[]".to_string());
        attrs.push(KeyValue::new("gen_ai.input.messages", input_json));
    }

    let mut output_msg = serde_json::Map::new();
    output_msg.insert("role".into(), serde_json::Value::String("assistant".into()));
    if let Some(text) = snap.output_text.as_ref()
        && let Some(truncated) = if policy == OtelContentPolicy::Redacted {
            truncate_field(text, max_chars)
        } else {
            Some(text.clone())
        }
    {
        output_msg.insert("content".into(), serde_json::Value::String(truncated));
    }
    if !snap.output_tool_calls.is_empty() {
        let calls: Vec<serde_json::Value> = snap
            .output_tool_calls
            .iter()
            .map(|tc| {
                let arguments = if policy == OtelContentPolicy::Redacted {
                    match serde_json::from_str::<serde_json::Value>(&tc.arguments_json) {
                        Ok(parsed) => truncate_json_leaves(&parsed, max_chars)
                            .and_then(|v| serde_json::to_string(&v).ok())
                            .unwrap_or_else(|| tc.arguments_json.clone()),
                        Err(_) => truncate_field(&tc.arguments_json, max_chars)
                            .unwrap_or_else(|| tc.arguments_json.clone()),
                    }
                } else {
                    tc.arguments_json.clone()
                };
                serde_json::json!({
                    "id": tc.id,
                    "name": tc.name,
                    "arguments": serde_json::from_str::<serde_json::Value>(&arguments)
                        .unwrap_or(serde_json::Value::String(arguments)),
                })
            })
            .collect();
        output_msg.insert("tool_calls".into(), serde_json::Value::Array(calls));
    }
    if output_msg.contains_key("content") || output_msg.contains_key("tool_calls") {
        let output_json = serde_json::to_string(&vec![serde_json::Value::Object(output_msg)])
            .unwrap_or_else(|_| "[]".to_string());
        attrs.push(KeyValue::new("gen_ai.output.messages", output_json));
    }

    attrs
}

#[cfg(test)]
mod tests {
    use super::super::traits::{LlmMessageSnapshot, MessageSnapshot, ToolCallSnapshot};
    use super::*;
    use std::time::Duration;

    fn attr_value(attrs: &[opentelemetry::KeyValue], key: &str) -> Option<String> {
        attrs
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.as_str().to_string())
    }

    /// `Full` GenAI policy with a generous char cap so truncation is a no-op
    /// and the exact captured strings can be asserted verbatim. Tool I/O is
    /// `Off` so GenAI-only tests don't accidentally exercise tool helpers.
    fn genai_full_config() -> OtelContentConfig {
        OtelContentConfig {
            genai_policy: OtelContentPolicy::Full,
            genai_max_chars: 10_000,
            tool_io_policy: OtelContentPolicy::Off,
            tool_io_max_chars: 0,
        }
    }

    /// `Full` tool I/O policy with a generous char cap. GenAI is `Off`.
    fn tool_io_full_config() -> OtelContentConfig {
        OtelContentConfig {
            genai_policy: OtelContentPolicy::Off,
            genai_max_chars: 0,
            tool_io_policy: OtelContentPolicy::Full,
            tool_io_max_chars: 10_000,
        }
    }

    /// All-off policy — no content attributes emitted.
    fn all_off_config() -> OtelContentConfig {
        OtelContentConfig::off()
    }

    /// A populated snapshot reused by the GenAI policy-isolation tests.
    fn sample_llm_snapshot() -> LlmMessageSnapshot {
        LlmMessageSnapshot {
            input: vec![MessageSnapshot {
                role: "user".into(),
                content: "hi".into(),
            }],
            output_text: Some("hello".into()),
            output_tool_calls: vec![ToolCallSnapshot {
                id: "c1".into(),
                name: "shell".into(),
                arguments_json: r#"{"cmd":"ls"}"#.into(),
            }],
            system_instructions: Some("You are helpful.".into()),
        }
    }

    #[cfg(target_os = "linux")]
    fn count_otel_threads() -> usize {
        let entries =
            std::fs::read_dir("/proc/self/task").expect("/proc/self/task must be readable");
        let mut otel = 0;
        for entry in entries {
            let entry = entry.expect("procfs entry");
            if let Ok(name) = std::fs::read_to_string(entry.path().join("comm")) {
                if name.trim().starts_with("OpenTelemetry") {
                    otel += 1;
                }
            }
        }
        otel
    }
    /// Given: the OTel observer factory. When: five observers are created from
    /// the same config and HELD — the real call pattern, since `create_observer`
    /// runs per agent-loop construction and the daemon keeps those observers
    /// alive for the loop's lifetime. Then: the process must not accumulate a
    /// new export stack (batch-processor + periodic-reader threads, reqwest
    /// pools, a global provider swap) per observer; the pipeline is
    /// process-global. The warm-up construction legitimately starts the one
    /// pipeline; the held repeats must add nothing. (Observers that are
    /// dropped immediately self-clean via the provider's drop-shutdown, which
    /// is why they must be held here to mirror the daemon.)
    #[cfg(target_os = "linux")]
    #[test]
    fn otel_pipeline_threads_stay_singleton_when_observers_repeat() {
        let warmup = OtelObserver::new(
            Some("http://127.0.0.1:14319"),
            Some("singleton-warmup"),
            None,
            all_off_config(),
        )
        .expect("warm-up observer construction must succeed");

        let before = count_otel_threads();

        let repeats: Vec<_> = (0..5)
            .map(|_| {
                OtelObserver::new(
                    Some("http://127.0.0.1:14319"),
                    Some("singleton-repeat"),
                    None,
                    all_off_config(),
                )
                .expect("repeat observer construction must succeed")
            })
            .collect();
        assert!(!repeats.is_empty());

        let after = count_otel_threads();
        let _keep_alive = (warmup, repeats);
        assert_eq!(
            before,
            after,
            "creating 5 more observers added {} OTel threads — the pipeline must be constructed once per process",
            after.saturating_sub(before)
        );
    }

    /// Given: the OTel observer factory. When: three observers are created
    /// (held, mirroring the daemon's per-agent-loop retention). Then: at most
    /// one pipeline construction serves them all — first construction wins,
    /// order-independent of any test that ran before in this process.
    #[test]
    fn otel_pipeline_construction_is_at_most_once_per_process() {
        let before = pipeline_construction_count();
        let observers: Vec<_> = (0..3)
            .map(|_| {
                OtelObserver::new(Some("http://127.0.0.1:14319"), None, None, all_off_config())
                    .expect("observer construction must succeed")
            })
            .collect();
        assert!(!observers.is_empty());

        let constructed = pipeline_construction_count() - before;
        assert!(
            constructed <= 1,
            "three observers constructed the pipeline {constructed} times; \
             first construction must win"
        );
    }

    #[test]
    fn message_attrs_emits_genai_semconv() {
        let snap = sample_llm_snapshot();
        let attrs = message_attrs(&Some(snap), genai_full_config());

        assert_eq!(
            attr_value(&attrs, "gen_ai.system_instructions").as_deref(),
            Some("You are helpful.")
        );

        let input: serde_json::Value =
            serde_json::from_str(&attr_value(&attrs, "gen_ai.input.messages").unwrap()).unwrap();
        assert_eq!(input[0]["role"], "user");
        assert_eq!(input[0]["content"], "hi");

        let output: serde_json::Value =
            serde_json::from_str(&attr_value(&attrs, "gen_ai.output.messages").unwrap()).unwrap();
        assert_eq!(output[0]["role"], "assistant");
        assert_eq!(output[0]["content"], "hello");
        assert_eq!(output[0]["tool_calls"][0]["name"], "shell");
        assert_eq!(output[0]["tool_calls"][0]["arguments"]["cmd"], "ls");
    }

    #[test]
    fn message_attrs_strips_only_leading_runtime_user_envelopes() {
        let snap = LlmMessageSnapshot {
            input: vec![
                MessageSnapshot {
                    role: "user".into(),
                    content: "[CURRENT DATE & TIME: 2026-06-30 16:44:51 UTC]\n\nordinary question"
                        .into(),
                },
                MessageSnapshot {
                    role: "assistant".into(),
                    content: "[CURRENT DATE & TIME: 2026-06-30 16:44:51 UTC]\n\nquoted answer"
                        .into(),
                },
                MessageSnapshot {
                    role: "user".into(),
                    content:
                        "Preserve this example: [CURRENT DATE & TIME: 2026-06-30 16:44:51 UTC]"
                            .into(),
                },
            ],
            output_text: None,
            output_tool_calls: vec![],
            system_instructions: None,
        };

        let attrs = message_attrs(&Some(snap), genai_full_config());
        let input: serde_json::Value =
            serde_json::from_str(&attr_value(&attrs, "gen_ai.input.messages").unwrap()).unwrap();

        assert_eq!(input[0]["content"], "ordinary question");
        assert_eq!(
            input[1]["content"],
            "[CURRENT DATE & TIME: 2026-06-30 16:44:51 UTC]\n\nquoted answer"
        );
        assert_eq!(
            input[2]["content"],
            "Preserve this example: [CURRENT DATE & TIME: 2026-06-30 16:44:51 UTC]"
        );
    }

    #[test]
    fn message_attrs_omits_empty_and_handles_none() {
        // Only system set: input/output omitted.
        let snap = LlmMessageSnapshot {
            input: vec![],
            output_text: None,
            output_tool_calls: vec![],
            system_instructions: Some("sys".into()),
        };
        let attrs = message_attrs(&Some(snap), genai_full_config());
        let keys: Vec<&str> = attrs.iter().map(|kv| kv.key.as_str()).collect();
        assert!(keys.contains(&"gen_ai.system_instructions"));
        assert!(!keys.contains(&"gen_ai.input.messages"));
        assert!(!keys.contains(&"gen_ai.output.messages"));

        // None → no attrs.
        assert!(message_attrs(&None, genai_full_config()).is_empty());
    }

    #[test]
    fn message_attrs_malformed_tool_arguments_falls_back_to_string() {
        let snap = LlmMessageSnapshot {
            input: vec![],
            output_text: None,
            output_tool_calls: vec![ToolCallSnapshot {
                id: "c1".into(),
                name: "shell".into(),
                arguments_json: "not valid json".into(),
            }],
            system_instructions: None,
        };
        let attrs = message_attrs(&Some(snap), genai_full_config());
        let output: serde_json::Value =
            serde_json::from_str(&attr_value(&attrs, "gen_ai.output.messages").unwrap()).unwrap();
        // Malformed arguments fall back to the raw string, not null / dropped.
        assert_eq!(output[0]["tool_calls"][0]["arguments"], "not valid json");
    }

    #[test]
    fn message_attrs_returns_empty_when_genai_policy_off() {
        let snap = sample_llm_snapshot();
        let attrs = message_attrs(&Some(snap), all_off_config());
        assert!(attrs.is_empty());
    }

    fn test_observer() -> OtelObserver {
        // Create with a dummy endpoint — exports will silently fail
        // but the observer itself works fine for recording. Content policy is
        // all-off; smoke tests don't assert exported content, only that the
        // recording path doesn't panic.
        OtelObserver::new(
            Some("http://127.0.0.1:19999"),
            Some("zeroclaw-test"),
            None,
            all_off_config(),
        )
        .expect("observer creation should not fail with valid endpoint format")
    }

    #[test]
    fn otel_observer_name() {
        let obs = test_observer();
        assert_eq!(obs.name(), "otel");
    }

    #[test]
    fn backdated_start_is_now_minus_measured() {
        // A measured duration backdates the span start by that duration:
        // start ∈ [before - d - slack, after - d + slack].
        let before = SystemTime::now();
        let start = backdated_start(std::time::Duration::from_millis(250));
        let after = SystemTime::now();
        let slack = std::time::Duration::from_millis(50);
        let d = std::time::Duration::from_millis(250);
        let lower = before
            .checked_sub(d + slack)
            .expect("clock regression guard");
        let upper = after
            .checked_sub(d - slack)
            .expect("clock regression guard");
        assert!(
            start >= lower && start <= upper,
            "backdated start {start:?} outside [{lower:?}, {upper:?}]"
        );

        // A zero duration backdates to ~now (the pre-fix point-span shape is
        // still reachable for a zero-duration event): the returned instant
        // sits inside its own sample window.
        let zero_before = SystemTime::now();
        let zero = backdated_start(std::time::Duration::ZERO);
        let zero_after = SystemTime::now();
        assert!(
            zero >= zero_before && zero <= zero_after,
            "zero-duration backdate {zero:?} outside its own now-window [{zero_before:?}, {zero_after:?}]"
        );
    }

    /// The swarm-wedge lane's per-segment span shape: a `TurnPhase` event
    /// exports as `turn.<phase>` with its phase, duration, iteration and
    /// provenance attrs, and the segment's detail attrs flatten in verbatim
    /// — so the SOP drive's composition rides the same span that carries its
    /// duration.
    #[test]
    fn turn_phase_span_fields_name_the_segment_and_flatten_details() {
        let (name, attrs) = turn_phase_span_fields(
            "sop_drive",
            std::time::Duration::from_millis(622_000),
            1,
            &[
                ("queued_actions".to_string(), "1".to_string()),
                ("execute_steps".to_string(), "1".to_string()),
                ("assembly_ms".to_string(), "12".to_string()),
            ],
            &Some("cli".to_string()),
            &Some("swarm".to_string()),
            &None,
            &Some("turn-1".to_string()),
        );
        assert_eq!(name, "turn.sop_drive", "the span names the segment");
        assert_eq!(
            attr_value(&attrs, "zeroclaw.turn_phase").as_deref(),
            Some("sop_drive"),
            "the phase attr names the segment, got: {attrs:?}"
        );
        assert_eq!(
            attr_value(&attrs, "duration_s").as_deref(),
            Some("622"),
            "the measured duration rides the span, got: {attrs:?}"
        );
        assert_eq!(
            attr_value(&attrs, "iteration").as_deref(),
            Some("1"),
            "the iteration rides the span, got: {attrs:?}"
        );
        assert_eq!(
            attr_value(&attrs, "zeroclaw.turn_id").as_deref(),
            Some("turn-1"),
            "the turn id rides the span, got: {attrs:?}"
        );
        for (key, want) in [
            ("queued_actions", "1"),
            ("execute_steps", "1"),
            ("assembly_ms", "12"),
        ] {
            assert_eq!(
                attr_value(&attrs, key).as_deref(),
                Some(want),
                "detail attr {key} must flatten in verbatim, got: {attrs:?}"
            );
        }
        assert_eq!(
            attr_value(&attrs, "zeroclaw.parent_agent_alias").as_deref(),
            Some(""),
            "absent provenance stays an empty attr like the sibling spans, got: {attrs:?}"
        );
    }

    #[test]
    fn records_all_events_without_panic() {
        let obs = test_observer();
        obs.record_event(&ObserverEvent::AgentStart {
            model_provider: "openrouter".into(),
            model: "claude-sonnet".into(),
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        // The swarm-wedge lane's per-segment span must run through the real
        // exporter arm too, not only the pure builder: the detail attrs
        // flatten and the span ends without panicking.
        obs.record_event(&ObserverEvent::TurnPhase {
            phase: "sop_drive".into(),
            duration: Duration::from_millis(622_000),
            iteration: 1,
            detail_attrs: vec![
                ("queued_actions".to_string(), "1".to_string()),
                ("execute_steps".to_string(), "1".to_string()),
                ("assembly_ms".to_string(), "12".to_string()),
            ],
            channel: Some("cli".into()),
            agent_alias: Some("swarm".into()),
            parent_agent_alias: None,
            turn_id: Some("turn-smoke-1".into()),
        });
        obs.record_event(&ObserverEvent::RulesHook {
            alias: "smoke-agent".into(),
            turn_id: Some("turn-smoke-1".into()),
            duration: Duration::from_millis(12),
            injected_chars: 2048,
            manifest_count: 3,
            attached_count: 1,
            discovery_cache_hit: false,
            discovery_walked: true,
            discovery_walk_ms: 4,
            discovery_wait_ms: 6,
            discovery_stale_served: false,
            snapshot_revision: 7,
            render_memo_hit: false,
            render_memo_hits: 1,
            render_memo_misses: 2,
            snapshot_mode: "watching".to_string(),
        });
        obs.record_event(&ObserverEvent::RulesDiscovery {
            floor: "/tmp/ws".into(),
            turn_id: Some("turn-smoke-1".into()),
            background: false,
            cache_hit: false,
            walked: true,
            joined: true,
            walk_ms: 4,
            wait_ms: 6,
            roots: 2,
            agents_md: 1,
            stale_served: false,
            walk_truncated: false,
            visited_entries: 0,
            snapshot_revision: 7,
            snapshot_mode: "watching".to_string(),
        });
        obs.record_event(&ObserverEvent::RulesDiscovery {
            floor: "/tmp/ws".into(),
            turn_id: None,
            background: true,
            cache_hit: false,
            walked: true,
            joined: false,
            walk_ms: 90,
            wait_ms: 0,
            roots: 2,
            agents_md: 1,
            stale_served: false,
            walk_truncated: false,
            visited_entries: 0,
            snapshot_revision: 7,
            snapshot_mode: "watching".to_string(),
        });
        obs.record_event(&ObserverEvent::LlmRequest {
            parent_agent_alias: None,
            model_provider: "openrouter".into(),
            model: "claude-sonnet".into(),
            messages_count: 2,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        obs.record_event(&ObserverEvent::LlmResponse {
            parent_agent_alias: None,
            model_provider: "openrouter".into(),
            model: "claude-sonnet".into(),
            duration: Duration::from_millis(250),
            success: true,
            error_message: None,
            input_tokens: Some(100),
            output_tokens: Some(50),
            messages: None,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        obs.record_event(&ObserverEvent::AgentEnd {
            model_provider: "openrouter".into(),
            model: "claude-sonnet".into(),
            duration: Duration::from_millis(500),
            tokens_used: None,
            cost_usd: Some(0.0015),
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        obs.record_event(&ObserverEvent::AgentEnd {
            model_provider: "openrouter".into(),
            model: "claude-sonnet".into(),
            duration: Duration::ZERO,
            tokens_used: None,
            cost_usd: None,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        obs.record_event(&ObserverEvent::ToolCallStart {
            parent_agent_alias: None,
            tool: "shell".into(),
            tool_call_id: None,
            arguments: None,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        obs.record_event(&ObserverEvent::ToolCall {
            parent_agent_alias: None,
            tool: "shell".into(),
            tool_call_id: None,
            duration: Duration::from_millis(10),
            success: true,
            arguments: None,
            result: None,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        obs.record_event(&ObserverEvent::ToolCall {
            parent_agent_alias: None,
            tool: "file_read".into(),
            tool_call_id: None,
            duration: Duration::from_millis(5),
            success: false,
            arguments: None,
            result: None,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        obs.record_event(&ObserverEvent::TurnComplete);
        obs.record_event(&ObserverEvent::ChannelMessage {
            channel: "telegram".into(),
            direction: "inbound".into(),
        });
        obs.record_event(&ObserverEvent::HeartbeatTick);
        obs.record_event(&ObserverEvent::Error {
            component: "model_provider".into(),
            message: "timeout".into(),
        });
    }

    #[test]
    fn records_all_metrics_without_panic() {
        let obs = test_observer();
        obs.record_metric(&ObserverMetric::RequestLatency(Duration::from_secs(2)));
        obs.record_metric(&ObserverMetric::TokensUsed(500));
        obs.record_metric(&ObserverMetric::TokensUsed(0));
        obs.record_metric(&ObserverMetric::ActiveSessions(3));
        obs.record_metric(&ObserverMetric::QueueDepth(42));
        // S3b-by-directive (spec #2984): the WS turn-path metrics ride the
        // same ObserverMetric → OtelObserver instrument path agent_duration
        // proves in prod.
        obs.record_metric(&ObserverMetric::SessionQueueFull(1));
        obs.record_metric(&ObserverMetric::SessionQueueTimeouts(2));
        obs.record_metric(&ObserverMetric::SteeringRefusals {
            code: "STEERING_QUEUE_FULL",
            key_class: "gw",
        });
        obs.record_metric(&ObserverMetric::SteeringRefusals {
            code: "STEERING_CLOSED",
            key_class: "other",
        });
        obs.record_metric(&ObserverMetric::WsUpgradeDuration(Duration::from_millis(
            7_500,
        )));
    }

    #[test]
    fn flush_does_not_panic() {
        let obs = test_observer();
        obs.record_event(&ObserverEvent::HeartbeatTick);
        obs.flush();
    }

    #[test]
    fn memory_rag_events_do_not_panic() {
        let obs = test_observer();

        // MemoryRecall with populated query_summary (Langfuse path).
        obs.record_event(&ObserverEvent::MemoryRecall {
            query_summary: Some("what did the user say about coffee".into()),
            duration: Duration::from_millis(45),
            num_entries: 7,
            backend: "sqlite".into(),
            success: true,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        // MemoryRecall failure path with query_summary: None.
        obs.record_event(&ObserverEvent::MemoryRecall {
            query_summary: None,
            duration: Duration::from_millis(12),
            num_entries: 0,
            backend: "qdrant".into(),
            success: false,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });

        // RagRetrieve with populated query_summary.
        obs.record_event(&ObserverEvent::RagRetrieve {
            query_summary: Some("ESP32-S3 GPIO pinout".into()),
            duration: Duration::from_millis(120),
            num_chunks: 12,
            num_boards: 3,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        // RagRetrieve with query_summary: None.
        obs.record_event(&ObserverEvent::RagRetrieve {
            query_summary: None,
            duration: Duration::ZERO,
            num_chunks: 0,
            num_boards: 0,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });

        // MemoryStore success path.
        obs.record_event(&ObserverEvent::MemoryStore {
            category: "conversation".into(),
            backend: "sqlite".into(),
            duration: Duration::from_millis(8),
            success: true,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        // MemoryStore failure path.
        obs.record_event(&ObserverEvent::MemoryStore {
            category: "fact".into(),
            backend: "qdrant".into(),
            duration: Duration::from_millis(3),
            success: false,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        obs.record_event(&ObserverEvent::MemoryAudit {
            action: "store".into(),
            backend: "sqlite".into(),
            duration: Duration::from_millis(5),
            success: true,
        });
        obs.record_event(&ObserverEvent::MemoryAudit {
            action: "purge".into(),
            backend: "qdrant".into(),
            duration: Duration::from_millis(2),
            success: false,
        });
    }

    #[test]
    fn tool_call_with_id_args_and_result_does_not_panic() {
        let obs = test_observer();
        obs.record_event(&ObserverEvent::ToolCallStart {
            parent_agent_alias: None,
            tool: "shell".into(),
            tool_call_id: Some("toolu_01ABC".into()),
            arguments: Some(r#"{"command":"ls -la /tmp"}"#.into()),
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        obs.record_event(&ObserverEvent::ToolCall {
            parent_agent_alias: None,
            tool: "shell".into(),
            tool_call_id: Some("toolu_01ABC".into()),
            duration: Duration::from_millis(42),
            success: true,
            arguments: Some(r#"{"command":"ls -la /tmp"}"#.into()),
            result: Some("total 0\ndrwxr-xr-x  2 root root 40 Apr 22 12:00 .\n".into()),
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        // Failure case — the issue author specifically wants to see *why*
        // a tool call failed, so the result field is the error text.
        obs.record_event(&ObserverEvent::ToolCall {
            parent_agent_alias: None,
            tool: "shell".into(),
            tool_call_id: Some("toolu_02DEF".into()),
            duration: Duration::from_millis(3),
            success: false,
            arguments: Some(r#"{"command":"rm -rf /"}"#.into()),
            result: Some("Error: command denied by allowlist policy".into()),
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
    }

    // ── §8.2 OTel export failure resilience tests ────────────

    #[test]
    fn otel_records_error_event_without_panic() {
        let obs = test_observer();
        // Simulate an error event — should not panic even with unreachable endpoint
        obs.record_event(&ObserverEvent::Error {
            component: "model_provider".into(),
            message: "connection refused to model endpoint".into(),
        });
    }

    #[test]
    fn otel_records_llm_failure_without_panic() {
        let obs = test_observer();
        obs.record_event(&ObserverEvent::LlmResponse {
            parent_agent_alias: None,
            model_provider: "openrouter".into(),
            model: "missing-model".into(),
            duration: Duration::from_millis(0),
            success: false,
            error_message: Some("404 Not Found".into()),
            input_tokens: None,
            output_tokens: None,
            messages: None,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
    }

    #[test]
    fn otel_flush_idempotent_with_unreachable_endpoint() {
        let obs = test_observer();
        // Multiple flushes should not panic even when endpoint is unreachable
        obs.flush();
        obs.flush();
        obs.flush();
    }

    #[test]
    fn otel_records_zero_duration_metrics() {
        let obs = test_observer();
        obs.record_metric(&ObserverMetric::RequestLatency(Duration::ZERO));
        obs.record_metric(&ObserverMetric::TokensUsed(0));
        obs.record_metric(&ObserverMetric::ActiveSessions(0));
        obs.record_metric(&ObserverMetric::QueueDepth(0));
    }

    #[test]
    fn turn_id_opens_and_closes_agent_span() {
        let obs = test_observer();
        obs.record_event(&ObserverEvent::AgentStart {
            model_provider: "anthropic".into(),
            model: "claude-sonnet-4-6".into(),
            channel: Some("wss".into()),
            agent_alias: Some("default".into()),
            turn_id: Some("turn-1".into()),
        });

        assert!(
            obs.active_agent_spans
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key("turn-1"),
            "AgentStart should open a live span keyed by turn_id"
        );

        obs.record_event(&ObserverEvent::LlmRequest {
            parent_agent_alias: None,
            model_provider: "anthropic".into(),
            model: "claude-sonnet-4-6".into(),
            messages_count: 2,
            channel: Some("wss".into()),
            agent_alias: Some("default".into()),
            turn_id: Some("turn-1".into()),
        });
        obs.record_event(&ObserverEvent::LlmResponse {
            parent_agent_alias: None,
            model_provider: "anthropic".into(),
            model: "claude-sonnet-4-6".into(),
            duration: Duration::from_millis(25),
            success: true,
            error_message: None,
            input_tokens: Some(10),
            output_tokens: Some(5),
            channel: Some("wss".into()),
            agent_alias: Some("default".into()),
            turn_id: Some("turn-1".into()),
            messages: None,
        });
        obs.record_event(&ObserverEvent::ToolCallStart {
            parent_agent_alias: None,
            tool: "shell".into(),
            tool_call_id: Some("call-1".into()),
            arguments: Some(r#"{"command":"date"}"#.into()),
            channel: Some("wss".into()),
            agent_alias: Some("default".into()),
            turn_id: Some("turn-1".into()),
        });
        obs.record_event(&ObserverEvent::ToolCall {
            parent_agent_alias: None,
            tool: "shell".into(),
            tool_call_id: Some("call-1".into()),
            duration: Duration::from_millis(5),
            success: true,
            arguments: Some(r#"{"command":"date"}"#.into()),
            result: Some("Mon Apr 22 12:00:00 UTC 2026".into()),
            channel: Some("wss".into()),
            agent_alias: Some("default".into()),
            turn_id: Some("turn-1".into()),
        });
        obs.record_event(&ObserverEvent::AgentEnd {
            model_provider: "anthropic".into(),
            model: "claude-sonnet-4-6".into(),
            duration: Duration::from_millis(50),
            tokens_used: Some(zeroclaw_api::observability_traits::TurnTokenUsage {
                input_tokens: 10,
                output_tokens: 5,
            }),
            cost_usd: None,
            channel: Some("wss".into()),
            agent_alias: Some("default".into()),
            turn_id: Some("turn-1".into()),
        });

        assert!(
            !obs.active_agent_spans
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key("turn-1"),
            "AgentEnd should close the live span"
        );
    }

    /// Memory/RAG events carrying a live turn_id must parent under the
    /// active agent span. As with the other span tests we
    /// cannot assert exported parent/child linkage (OTLP export is async);
    /// we assert the recording path exercises `parent_cx_for` for all three
    /// arms without panicking and without disturbing the live turn entry.
    #[test]
    fn memory_rag_spans_nest_under_turn() {
        let obs = test_observer();
        obs.record_event(&ObserverEvent::AgentStart {
            model_provider: "anthropic".into(),
            model: "claude-sonnet-4-6".into(),
            channel: Some("cli".into()),
            agent_alias: Some("default".into()),
            turn_id: Some("turn-m1".into()),
        });
        assert!(
            obs.active_agent_spans
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key("turn-m1"),
            "AgentStart should open a live span keyed by turn_id"
        );

        obs.record_event(&ObserverEvent::MemoryRecall {
            query_summary: Some("coffee preferences".into()),
            duration: Duration::from_millis(45),
            num_entries: 3,
            backend: "sqlite".into(),
            success: true,
            channel: Some("cli".into()),
            agent_alias: Some("default".into()),
            turn_id: Some("turn-m1".into()),
        });
        obs.record_event(&ObserverEvent::RagRetrieve {
            query_summary: Some("ESP32 pinout".into()),
            duration: Duration::from_millis(12),
            num_chunks: 4,
            num_boards: 1,
            channel: Some("cli".into()),
            agent_alias: Some("default".into()),
            turn_id: Some("turn-m1".into()),
        });
        obs.record_event(&ObserverEvent::MemoryStore {
            category: "conversation".into(),
            backend: "sqlite".into(),
            duration: Duration::from_millis(8),
            success: true,
            channel: Some("cli".into()),
            agent_alias: Some("default".into()),
            turn_id: Some("turn-m1".into()),
        });

        assert!(
            obs.active_agent_spans
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key("turn-m1"),
            "memory/RAG child events must not remove the live turn entry"
        );

        obs.record_event(&ObserverEvent::AgentEnd {
            model_provider: "anthropic".into(),
            model: "claude-sonnet-4-6".into(),
            duration: Duration::from_millis(90),
            tokens_used: None,
            cost_usd: None,
            channel: Some("cli".into()),
            agent_alias: Some("default".into()),
            turn_id: Some("turn-m1".into()),
        });
        assert!(
            !obs.active_agent_spans
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key("turn-m1"),
            "AgentEnd should close the live span"
        );

        // Unknown or absent turn_id degrades to a root span, no panic.
        obs.record_event(&ObserverEvent::MemoryRecall {
            query_summary: None,
            duration: Duration::from_millis(5),
            num_entries: 0,
            backend: "sqlite".into(),
            success: false,
            channel: None,
            agent_alias: None,
            turn_id: Some("no-such-turn".into()),
        });
    }

    #[test]
    fn otel_observer_creation_with_valid_endpoint_succeeds() {
        // Even though endpoint is unreachable, creation should succeed
        let result = OtelObserver::new(
            Some("http://127.0.0.1:12345"),
            Some("zeroclaw-test"),
            None,
            all_off_config(),
        );
        assert!(
            result.is_ok(),
            "observer creation must succeed even with unreachable endpoint"
        );
    }

    #[test]
    fn otel_observer_creation_with_headers_succeeds() {
        let mut headers = HashMap::new();
        headers.insert("Authorization".to_string(), "Bearer sk-test".to_string());
        headers.insert("X-Custom".to_string(), "value".to_string());
        let result = OtelObserver::new(
            Some("http://127.0.0.1:12345"),
            Some("test"),
            Some(headers),
            all_off_config(),
        );
        assert!(
            result.is_ok(),
            "observer creation with headers must succeed"
        );
    }

    #[test]
    fn otel_observer_with_headers_records_events() {
        let mut headers = HashMap::new();
        headers.insert("Authorization".to_string(), "Bearer sk-test".to_string());
        let obs = OtelObserver::new(
            Some("http://127.0.0.1:19999"),
            Some("test"),
            Some(headers),
            all_off_config(),
        )
        .expect("creation should succeed");
        obs.record_event(&ObserverEvent::LlmResponse {
            parent_agent_alias: None,
            model_provider: "anthropic".into(),
            model: "claude-sonnet".into(),
            duration: Duration::from_millis(100),
            success: true,
            error_message: None,
            input_tokens: Some(10),
            output_tokens: Some(5),
            messages: None,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
        obs.record_event(&ObserverEvent::ToolCall {
            parent_agent_alias: None,
            tool: "shell".into(),
            tool_call_id: None,
            duration: Duration::from_millis(50),
            success: true,
            arguments: None,
            result: None,
            channel: None,
            agent_alias: None,
            turn_id: None,
        });
    }

    #[test]
    fn otel_observer_with_empty_headers_succeeds() {
        let result = OtelObserver::new(
            Some("http://127.0.0.1:12345"),
            Some("test"),
            Some(HashMap::new()),
            all_off_config(),
        );
        assert!(
            result.is_ok(),
            "observer creation with empty headers must succeed"
        );
    }

    #[test]
    fn genai_policy_off_is_not_changed_by_later_full_config() {
        let snap = sample_llm_snapshot();
        let off = all_off_config();
        let full = genai_full_config();

        assert!(message_attrs(&Some(snap.clone()), off).is_empty());
        assert!(!message_attrs(&Some(snap.clone()), full).is_empty());
        // The later `full` config must not have mutated the earlier `off`.
        assert!(message_attrs(&Some(snap), off).is_empty());
    }

    #[test]
    fn genai_policy_full_is_not_changed_by_later_off_config() {
        let snap = sample_llm_snapshot();
        let full = genai_full_config();
        let off = all_off_config();

        assert!(!message_attrs(&Some(snap.clone()), full).is_empty());
        assert!(message_attrs(&Some(snap.clone()), off).is_empty());
        // The later `off` config must not have silenced the earlier `full`.
        assert!(!message_attrs(&Some(snap), full).is_empty());
    }

    #[test]
    fn tool_io_policy_is_instance_owned() {
        let off = all_off_config();
        let full = tool_io_full_config();

        let off_attrs = tool_result_content_attrs(Some(r#"{"cmd":"ls"}"#), Some("ok"), off);
        assert!(off_attrs.is_empty());

        let full_attrs = tool_result_content_attrs(Some(r#"{"cmd":"ls"}"#), Some("ok"), full);
        assert!(attr_value(&full_attrs, "gen_ai.tool.arguments").is_some());
        assert!(attr_value(&full_attrs, "gen_ai.tool.result").is_some());
        assert!(attr_value(&full_attrs, "input.value").is_some());
        assert!(attr_value(&full_attrs, "output.value").is_some());

        // The earlier `off` config is unaffected by the `full` config used above.
        let off_attrs_again = tool_result_content_attrs(Some(r#"{"cmd":"ls"}"#), Some("ok"), off);
        assert!(off_attrs_again.is_empty());
    }

    #[test]
    fn tool_start_content_attrs_off_returns_empty() {
        let attrs = tool_start_content_attrs(Some(r#"{"cmd":"ls"}"#), all_off_config());
        assert!(attrs.is_empty());
    }

    #[test]
    fn tool_start_content_attrs_full_emits_arguments() {
        let attrs = tool_start_content_attrs(Some(r#"{"cmd":"ls"}"#), tool_io_full_config());
        assert!(attr_value(&attrs, "gen_ai.tool.arguments").is_some());
        assert!(attr_value(&attrs, "input.value").is_some());
        assert!(attr_value(&attrs, "gen_ai.tool.result").is_none());
        assert!(attr_value(&attrs, "output.value").is_none());
    }

    #[test]
    fn process_agent_message_emits_genai_messages_json() {
        // Full policy: clean_for_display strips the memory-context block, no
        // truncation; output is a single-message GenAI JSON array.
        let val = process_agent_message(
            "hi [Memory context]old[/Memory context]",
            "user",
            OtelContentPolicy::Full,
            10_000,
        )
        .expect("Some under non-off policy");
        let parsed: serde_json::Value = serde_json::from_str(&val).unwrap();
        assert_eq!(parsed[0]["role"], "user");
        assert_eq!(parsed[0]["content"], "hi");
    }

    #[test]
    fn process_agent_message_strips_leading_runtime_user_envelope() {
        let val = process_agent_message(
            "[CURRENT DATE & TIME: 2026-06-30 16:44:51 UTC]\n\nordinary question",
            "user",
            OtelContentPolicy::Full,
            10_000,
        )
        .expect("aggregate agent input attribute");
        let parsed: serde_json::Value = serde_json::from_str(&val).unwrap();
        assert_eq!(parsed[0]["role"], "user");
        assert_eq!(parsed[0]["content"], "ordinary question");
    }

    #[test]
    fn process_agent_message_preserves_leading_timestamp_text_for_assistant() {
        let content = "[CURRENT DATE & TIME: 2026-06-30 16:44:51 UTC]\n\nquoted assistant answer";
        let val = process_agent_message(content, "assistant", OtelContentPolicy::Full, 10_000)
            .expect("aggregate agent output attribute");
        let parsed: serde_json::Value = serde_json::from_str(&val).unwrap();
        assert_eq!(parsed[0]["role"], "assistant");
        assert_eq!(
            parsed[0]["content"],
            "[CURRENT DATE & TIME: 2026-06-30 16:44:51 UTC]\nquoted assistant answer"
        );
    }

    #[test]
    fn process_agent_message_redacted_truncates() {
        // Truncation drops the content entirely → None.
        assert!(process_agent_message("abcdef", "user", OtelContentPolicy::Redacted, 0,).is_none());
    }

    #[test]
    fn content_config_normalizes_zero_max_chars_to_off() {
        use zeroclaw_config::schema::{ObservabilityConfig, OtelContentPolicy};

        let cfg = ObservabilityConfig {
            otel_genai_content: OtelContentPolicy::Full,
            otel_genai_content_max_chars: 0,
            otel_tool_io: OtelContentPolicy::Full,
            otel_tool_io_max_chars: 0,
            ..ObservabilityConfig::default()
        };

        let content = OtelContentConfig::from_observability_config(&cfg);
        assert_eq!(content.genai_policy, OtelContentPolicy::Off);
        assert_eq!(content.tool_io_policy, OtelContentPolicy::Off);
    }

    #[test]
    fn content_config_preserves_nonzero_max_chars_policy() {
        use zeroclaw_config::schema::{ObservabilityConfig, OtelContentPolicy};

        let cfg = ObservabilityConfig {
            otel_genai_content: OtelContentPolicy::Redacted,
            otel_genai_content_max_chars: 500,
            otel_tool_io: OtelContentPolicy::Full,
            otel_tool_io_max_chars: 800,
            ..ObservabilityConfig::default()
        };

        let content = OtelContentConfig::from_observability_config(&cfg);
        assert_eq!(content.genai_policy, OtelContentPolicy::Redacted);
        assert_eq!(content.genai_max_chars, 500);
        assert_eq!(content.tool_io_policy, OtelContentPolicy::Full);
        assert_eq!(content.tool_io_max_chars, 800);
    }

    // ── clean_for_display tests ───────────────────────────────────────

    #[test]
    fn clean_for_display_removes_memory_context() {
        let input =
            "What is the weather today[Memory context]previous conversation[/Memory context]";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "What is the weather today");
    }

    #[test]
    fn clean_for_display_removes_timestamps() {
        let input = "Hello world[2026-06-30 16:44:51 +08:00]";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "Hello world");
    }

    #[test]
    fn clean_for_display_removes_timestamps_with_different_tz() {
        let input = "Hello world[2026-06-30 16:44:51 UTC]";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "Hello world");
    }

    #[test]
    fn strip_runtime_user_timestamp_prefix_removes_numeric_timezone() {
        let input = "[CURRENT DATE & TIME: 2026-06-30 16:44:51 +08:00]\n\nHello world";
        assert_eq!(strip_runtime_user_timestamp_prefix(input), "Hello world");
    }

    #[test]
    fn strip_runtime_user_timestamp_prefix_removes_named_timezone() {
        let input = "[CURRENT DATE & TIME: 2026-06-30 16:44:51 UTC]\n\nWhat is the weather today";
        assert_eq!(
            strip_runtime_user_timestamp_prefix(input),
            "What is the weather today"
        );
    }

    #[test]
    fn clean_for_display_preserves_labeled_timestamp_examples_in_message_body() {
        let input = "Explain [CURRENT DATE & TIME: 2026-06-30 16:44:51 UTC] as a literal example";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, input);
    }

    #[test]
    fn clean_for_display_removes_thinking_blocks() {
        let input = "Answer<thinking>Let me think about this</thinking>Here is the answer";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "AnswerHere is the answer");
    }

    #[test]
    fn clean_for_display_removes_think_blocks() {
        let input = "Answer<think>Let me think about this</think>Here is the answer";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "AnswerHere is the answer");
    }

    #[test]
    fn clean_for_display_removes_tool_result_blocks() {
        let input = "Result<tool_result>some tool output</tool_result>Final answer";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "ResultFinal answer");
    }

    #[test]
    fn clean_for_display_removes_tool_results_prefix() {
        let input = "[Tool results]\nHere is the answer";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "Here is the answer");
    }

    #[test]
    fn clean_for_display_handles_combined_patterns() {
        let input = "What is the weather today[Memory context]old history[/Memory context][2026-06-30 16:44:51 +08:00]";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "What is the weather today");
    }

    #[test]
    fn clean_for_display_preserves_clean_content() {
        let input = "This is a clean message";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "This is a clean message");
    }

    #[test]
    fn clean_for_display_handles_empty_input() {
        let input = "";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "");
    }

    #[test]
    fn clean_for_display_handles_whitespace_only() {
        let input = "   \n\n   ";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "");
    }

    // Unclosed tags should be preserved (no removal)
    #[test]
    fn clean_for_display_preserves_unclosed_memory_context() {
        let input = "What is the weather today[Memory context]some content";
        let cleaned = clean_for_display(input);
        assert_eq!(
            cleaned,
            "What is the weather today[Memory context]some content"
        );
    }

    #[test]
    fn clean_for_display_preserves_unclosed_thinking() {
        let input = "Answer<thinking>Let me think";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "Answer<thinking>Let me think");
    }

    #[test]
    fn clean_for_display_preserves_unclosed_think() {
        let input = "Answer<think>Let me think";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "Answer<think>Let me think");
    }

    #[test]
    fn clean_for_display_preserves_unclosed_tool_result() {
        let input = "Result<tool_result>some tool output";
        let cleaned = clean_for_display(input);
        assert_eq!(cleaned, "Result<tool_result>some tool output");
    }

    #[test]
    fn clean_for_display_preserves_openings_without_later_closings() {
        let cases = [
            "before[/Memory context]keep[Memory context]after",
            "before</tool_result>keep<tool_result>after",
            "before</thinking>keep<thinking>after",
            "before</think>keep<think>after",
        ];

        for input in cases {
            assert_eq!(clean_for_display(input), input);
        }
    }

    #[test]
    fn clean_for_display_pairs_openings_with_later_closings() {
        let cases = [
            (
                "before[/Memory context]keep[Memory context]hidden[/Memory context]after",
                "before[/Memory context]keepafter",
            ),
            (
                "before</tool_result>keep<tool_result>hidden</tool_result>after",
                "before</tool_result>keepafter",
            ),
            (
                "before</thinking>keep<thinking>hidden</thinking>after",
                "before</thinking>keepafter",
            ),
            (
                "before</think>keep<think>hidden</think>after",
                "before</think>keepafter",
            ),
        ];

        for (input, expected) in cases {
            assert_eq!(clean_for_display(input), expected);
        }
    }

    /// The W3c composite propagator (TraceContext + Baggage), once installed,
    /// must round-trip a `traceparent` + a baggage entry through a carrier
    /// (HashMap standing in for HTTP headers / MQTT5 user-properties). This
    /// proves the propagator is installed + that both signals carry, which
    /// steps 4 (inbound extract) + 5 (outbound inject) rely on.
    #[test]
    fn w3c_propagator_round_trips_traceparent_and_baggage() {
        install_w3c_propagator();

        use opentelemetry::baggage::{Baggage, BaggageExt};
        use opentelemetry::trace::{
            SpanContext, SpanId, TraceContextExt as _, TraceFlags, TraceId, TraceState,
        };

        let span_ctx = SpanContext::new(
            TraceId::from(1),
            SpanId::from(11),
            TraceFlags::new(0x01),
            true,
            TraceState::default(),
        );

        let mut baggage = Baggage::new();
        baggage.insert("correlation_id", "chain-abc");

        let cx = Context::current()
            .with_remote_span_context(span_ctx.clone())
            .with_baggage(baggage);

        // Inject via the installed global propagator (opentelemetry 0.32
        // exposes it through a closure getter, not a by-value clone).
        let mut carrier: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        global::get_text_map_propagator(|p| p.inject_context(&cx, &mut carrier));
        assert!(
            carrier.contains_key("traceparent"),
            "traceparent should be injected: {carrier:?}"
        );
        assert!(
            carrier.contains_key("baggage"),
            "baggage should be injected: {carrier:?}"
        );

        // Extract via the same global propagator + assert round-trip.
        let extracted = global::get_text_map_propagator(|p| p.extract(&carrier));
        let extracted_span = extracted.span();
        let extracted_sc = extracted_span.span_context();
        assert_eq!(
            extracted_sc.trace_id(),
            span_ctx.trace_id(),
            "extracted trace id should match"
        );
        assert_eq!(
            extracted_sc.span_id(),
            span_ctx.span_id(),
            "extracted span id should match"
        );
        assert_eq!(
            extracted_sc.trace_flags(),
            span_ctx.trace_flags(),
            "extracted trace flags should match"
        );
        assert_eq!(
            extracted.baggage().get("correlation_id"),
            Some(&opentelemetry::StringValue::from("chain-abc")),
            "extracted baggage should round-trip the correlation_id"
        );
    }
}
