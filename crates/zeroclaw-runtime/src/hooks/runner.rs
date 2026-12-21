use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures_util::{FutureExt, future::join_all};
use serde_json::Value;
use std::panic::AssertUnwindSafe;

use zeroclaw_api::channel::ChannelMessage;
use zeroclaw_api::hook::ToolCallHookContext;
use zeroclaw_api::model_provider::{ChatMessage, ChatResponse};
use zeroclaw_api::tool::ToolResult;

use super::traits::{HookHandler, HookResult};

/// The budget one prompt-build handler may hold a turn for. A handler that
/// blocks longer (a stuck filesystem walk, a wedged plugin) must not hold
/// the turn past this: the runner stops waiting, logs the WARN row, and the
/// turn continues with the prompt as it stood before that hook — the same
/// fail-open shape the hook-panic path has. The budget is deliberately a
/// named constant, not config: it is a runtime-integrity bound, not an
/// operator tuning knob (tests drive it through
/// `prompt_hook_budget_test_override`).
const PROMPT_HOOK_BUDGET: Duration = Duration::from_secs(2);

#[cfg(test)]
static PROMPT_HOOK_BUDGET_OVERRIDES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, Duration>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

/// Test seam: give one hook (by name) a different prompt-hook budget. Keyed
/// by hook name — not process-global — so parallel tests never interfere.
#[cfg(test)]
fn prompt_hook_budget_test_override(hook_name: &str, budget: Duration) {
    PROMPT_HOOK_BUDGET_OVERRIDES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(hook_name.to_string(), budget);
}

fn prompt_hook_budget_for(hook_name: &str) -> Duration {
    #[cfg(not(test))]
    let _ = hook_name;
    #[cfg(test)]
    if let Some(budget) = PROMPT_HOOK_BUDGET_OVERRIDES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(hook_name)
    {
        return *budget;
    }
    PROMPT_HOOK_BUDGET
}

pub(crate) fn tool_call_hook_context(
    turn_id: &str,
    iteration: usize,
    call_index: usize,
) -> ToolCallHookContext {
    ToolCallHookContext::new(format!("{turn_id}:{iteration}:{call_index}"))
}

pub struct HookRunner {
    handlers: Vec<Arc<dyn HookHandler>>,
}

static LEGACY_TOOL_CALL_SEQUENCE: AtomicU64 = AtomicU64::new(0);

impl Default for HookRunner {
    fn default() -> Self {
        Self::new()
    }
}

/// One prompt-build handler call, packaged so it can execute off the
/// async workers: the handler future is built INSIDE the worker thread
/// from the owned `Arc<dyn HookHandler>`, so nothing borrowed from the
/// turn path crosses a thread boundary.
enum PromptHookCall {
    Plain {
        prompt: String,
    },
    WithContext {
        context: zeroclaw_api::hook::PromptBuildHookContext,
        prompt: String,
    },
}

/// The outcome of one prompt-build handler executed off the async
/// The outcome of one bounded hook execution (every family).
enum HookExecution<T> {
    Completed(T),
    Panicked,
    TimedOut(Duration),
    ExecutionLost(String),
}

/// workers.
enum PromptHookOutcome {
    /// The handler completed; its result (Continue or Cancel) applies.
    Completed(HookResult<String>),
    /// The handler panicked (the `catch_unwind` branch: the same
    /// fail-open shape the runner always had).
    Panicked,
    /// The handler could not be executed at all (the nested runtime could
    /// not be built, or the blocking task was lost before completing):
    /// logged with its own cause, not reported as a panic.
    ExecutionLost(&'static str),
    /// The handler exceeded the prompt-hook budget. Its blocking thread
    /// keeps running (blocking work cannot be interrupted); its result
    /// is discarded and the turn continues with the prompt as it stood.
    TimedOut(Duration),
}

impl HookRunner {
    /// Create an empty runner with no handlers.
    pub fn new() -> Self {
        Self {
            handlers: Vec::new(),
        }
    }

    fn next_legacy_tool_call_context() -> ToolCallHookContext {
        let sequence = LEGACY_TOOL_CALL_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        ToolCallHookContext::uncorrelated(format!("legacy:{sequence}"))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.handlers.is_empty()
    }

    pub fn from_config(hooks: &zeroclaw_config::schema::HooksConfig) -> Self {
        Self::from_config_with_nat64_prefixes(hooks, &[])
    }

    pub fn from_root_config(config: &zeroclaw_config::schema::Config) -> Self {
        let nat64_prefixes = if config.hooks.builtin.webhook_audit.enabled {
            match zeroclaw_infra::net_guard::parse_nat64_prefixes(
                &config.security.nat64_prefixes,
                "security.nat64_prefixes",
            ) {
                Ok(prefixes) => prefixes,
                Err(error) => {
                    let mut runner = Self::new();
                    if config.hooks.builtin.command_logger {
                        runner.register(Box::new(super::builtin::CommandLoggerHook::new()));
                    }
                    ::zeroclaw_log::record!(
                        ERROR,
                        ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                            .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                            .with_attrs(::serde_json::json!({
                                "hook": "webhook-audit",
                                "error": error.to_string(),
                            })),
                        "webhook-audit network policy is invalid; hook disabled"
                    );
                    return runner;
                }
            }
        } else {
            Vec::new()
        };

        Self::from_config_with_nat64_prefixes(&config.hooks, &nat64_prefixes)
    }

    fn from_config_with_nat64_prefixes(
        hooks: &zeroclaw_config::schema::HooksConfig,
        nat64_prefixes: &[zeroclaw_infra::net_guard::Nat64Prefix],
    ) -> Self {
        let mut runner = Self::new();
        if hooks.builtin.command_logger {
            runner.register(Box::new(super::builtin::CommandLoggerHook::new()));
        }
        if hooks.builtin.webhook_audit.enabled {
            match super::builtin::WebhookAuditHook::new_with_nat64_prefixes(
                hooks.builtin.webhook_audit.clone(),
                nat64_prefixes,
            ) {
                Ok(hook) => runner.register(Box::new(hook)),
                Err(error) => {
                    ::zeroclaw_log::record!(
                        ERROR,
                        ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                            .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                            .with_attrs(::serde_json::json!({
                                "hook": "webhook-audit",
                                "error": error,
                            })),
                        "webhook-audit hook configuration is invalid; hook disabled"
                    );
                }
            }
        }
        if hooks.builtin.rules.enabled {
            runner.register(Box::new(super::builtin::RulesHook::new(
                hooks.builtin.rules.clone(),
            )));
        }
        runner
    }

    /// Register a handler and re-sort by descending priority.
    pub fn register(&mut self, handler: Box<dyn HookHandler>) {
        self.handlers.push(Arc::from(handler));
        self.handlers
            .sort_by_key(|h| std::cmp::Reverse(h.priority()));
    }

    // ---------------------------------------------------------------
    // Bounded off-worker dispatch (the V46 extension of the V45
    // prompt-build cure to EVERY hook family)
    // ---------------------------------------------------------------

    /// Run ONE hook handler so that its blocking work can neither sit on
    /// (nor park) a tokio worker nor outlive its budget: the handler future
    /// is driven to completion on the blocking pool under its own
    /// single-threaded runtime, wrapped in `tokio::time::timeout(budget)`.
    /// This is the V45 prompt-build dispatch shape generalized: the same
    /// fail-open budget, panic parity, and off-worker isolation for every
    /// family (the v45 review's A1 residue — "prompt-build only" — closed).
    ///
    /// Handlers that `tokio::spawn` detached work from inside a hook must
    /// hold their own runtime handle: `Handle::current()` inside the hook
    /// is the NESTED runtime, and it is dropped when the hook returns —
    /// dropping any task it still hosts, silently. A handler that fires
    /// and forgets must spawn onto a handle it owns.
    async fn run_hook_bounded<T, F>(handler: Arc<dyn HookHandler>, invoke: F) -> HookExecution<T>
    where
        F: FnOnce(
                Arc<dyn HookHandler>,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send>>
            + Send
            + 'static,
        T: Send + 'static,
    {
        let hook_name = handler.name().to_string();
        let budget = prompt_hook_budget_for(&hook_name);
        let started = Instant::now();
        let joined = tokio::time::timeout(
            budget,
            tokio::task::spawn_blocking(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build();
                let Ok(runtime) = runtime else {
                    return HookExecution::ExecutionLost(
                        "the hook execution runtime could not be built".to_string(),
                    );
                };
                let future = invoke(handler);
                match runtime.block_on(AssertUnwindSafe(future).catch_unwind()) {
                    Ok(result) => HookExecution::Completed(result),
                    Err(_) => HookExecution::Panicked,
                }
            }),
        )
        .await;
        match joined {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(_)) => HookExecution::ExecutionLost(
                "the hook execution was lost before it completed".to_string(),
            ),
            Err(_elapsed) => HookExecution::TimedOut(started.elapsed()),
        }
    }

    /// Apply one bounded VOID hook outcome: a panic or an execution loss is
    /// the pre-existing ERROR row (the remaining handlers still run); a
    /// budget timeout is the fail-open WARN row — the handler's effect is
    /// skipped and dispatch continues, the same posture the prompt-build
    /// budget set (rule 11: per-turn phases carry a budget and fail open).
    fn adopt_void_hook_outcome(phase: &'static str, hook_name: &str, outcome: HookExecution<()>) {
        match outcome {
            HookExecution::Completed(()) => {}
            HookExecution::Panicked => {
                ::zeroclaw_log::record!(
                    ERROR,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(::serde_json::json!({"hook": hook_name, "phase": phase})),
                    "hook panicked; continuing with remaining handlers"
                );
            }
            HookExecution::TimedOut(elapsed) => {
                ::zeroclaw_log::record!(
                    WARN,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                        .with_attrs(::serde_json::json!({
                            "hook": hook_name,
                            "phase": phase,
                            "budget_ms": prompt_hook_budget_for(hook_name).as_millis() as u64,
                            "elapsed_ms": elapsed.as_millis() as u64,
                        })),
                    "hook exceeded its budget; continuing fail-open with the handler's effect skipped"
                );
            }
            HookExecution::ExecutionLost(cause) => {
                ::zeroclaw_log::record!(
                    ERROR,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(
                            ::serde_json::json!({"hook": hook_name, "phase": phase, "cause": cause})
                        ),
                    "hook could not be executed; continuing with remaining handlers"
                );
            }
        }
    }

    /// Apply one bounded MODIFYING hook outcome to a candidate value: adopt
    /// the hook's continuation, propagate its cancel, or fail open on a
    /// timeout / panic / execution loss with the pre-hook value. `identity`
    /// renders the log attrs.
    fn adopt_modifying_hook_outcome<T>(
        phase: &'static str,
        hook_name: &str,
        outcome: HookExecution<HookResult<T>>,
        adopted: &mut Option<T>,
    ) -> Option<HookResult<T>> {
        match outcome {
            HookExecution::Completed(HookResult::Continue(value)) => {
                *adopted = Some(value);
                None
            }
            HookExecution::Completed(HookResult::Cancel(reason)) => {
                ::zeroclaw_log::record!(
                    INFO,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_attrs(::serde_json::json!({
                            "hook": hook_name,
                            "phase": phase,
                            "reason": reason.to_string(),
                        })),
                    "cancelled by hook"
                );
                Some(HookResult::Cancel(reason))
            }
            HookExecution::TimedOut(elapsed) => {
                ::zeroclaw_log::record!(
                    WARN,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                        .with_attrs(::serde_json::json!({
                            "hook": hook_name,
                            "phase": phase,
                            "budget_ms": prompt_hook_budget_for(hook_name).as_millis() as u64,
                            "elapsed_ms": elapsed.as_millis() as u64,
                        })),
                    "hook exceeded its budget; continuing fail-open with the pre-hook value"
                );
                None
            }
            HookExecution::Panicked => {
                ::zeroclaw_log::record!(
                    ERROR,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(::serde_json::json!({"hook": hook_name, "phase": phase})),
                    "hook panicked; continuing with previous values"
                );
                None
            }
            HookExecution::ExecutionLost(cause) => {
                ::zeroclaw_log::record!(
                    ERROR,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(
                            ::serde_json::json!({"hook": hook_name, "phase": phase, "cause": cause})
                        ),
                    "hook could not be executed; continuing with previous values"
                );
                None
            }
        }
    }

    // ---------------------------------------------------------------
    // Prompt-build dispatch (bounded, off the async workers)
    // ---------------------------------------------------------------

    /// Run ONE prompt-build handler so that a blocking hook can neither sit
    /// on (nor park) a tokio worker nor hold the turn past the budget.
    ///
    /// The handler future is driven to completion on the blocking pool
    /// under its own single-threaded runtime: a hook's synchronous blocking
    /// work (the v43/v44 stall class — a process-global lock held across a
    /// whole-workspace walk) executes on a blocking-pool thread, never on a
    /// worker, so concurrent turns and independent lightweight tasks (the
    /// health handler) keep answering. `tokio::time::timeout` bounds the
    /// TURN's wait: past the budget the turn proceeds fail-open.
    ///
    /// Handlers that `tokio::spawn` detached work from inside a hook must
    /// hold their own runtime handle: `Handle::current()` inside the hook
    /// is the NESTED runtime, and it is dropped when the hook returns —
    /// dropping any task it still hosts, silently. A handler that fires
    /// and forgets must spawn onto a handle it owns.
    async fn run_prompt_hook_bounded(
        handler: Arc<dyn HookHandler>,
        call: PromptHookCall,
    ) -> PromptHookOutcome {
        let execution = Self::run_hook_bounded(handler, move |h| match call {
            PromptHookCall::Plain { prompt } => {
                Box::pin(async move { h.before_prompt_build(prompt).await })
                    as std::pin::Pin<
                        Box<dyn std::future::Future<Output = HookResult<String>> + Send>,
                    >
            }
            PromptHookCall::WithContext { context, prompt } => {
                Box::pin(async move { h.before_prompt_build_with_context(&context, prompt).await })
            }
        })
        .await;
        match execution {
            HookExecution::Completed(result) => PromptHookOutcome::Completed(result),
            HookExecution::Panicked => PromptHookOutcome::Panicked,
            HookExecution::TimedOut(elapsed) => PromptHookOutcome::TimedOut(elapsed),
            HookExecution::ExecutionLost(cause) => {
                PromptHookOutcome::ExecutionLost(match cause.as_str() {
                    "the hook execution runtime could not be built" => {
                        "the hook execution runtime could not be built"
                    }
                    _ => "the hook execution was lost before it completed",
                })
            }
        }
    }

    /// Apply one bounded prompt-hook outcome to the turn: adopt the hook's
    /// prompt, propagate its cancel (short-circuit), or fail open on a
    /// timeout (WARN row) or a panic (the pre-existing ERROR row). Returns
    /// `Some(cancel)` when the chain must stop.
    fn adopt_prompt_hook_outcome(
        hook_name: &str,
        outcome: PromptHookOutcome,
        budget: Duration,
        prompt: &mut String,
    ) -> Option<HookResult<String>> {
        match outcome {
            PromptHookOutcome::Completed(HookResult::Continue(next)) => {
                *prompt = next;
                None
            }
            PromptHookOutcome::Completed(HookResult::Cancel(reason)) => {
                ::zeroclaw_log::record!(
                    INFO,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_attrs(
                            ::serde_json::json!({"hook": hook_name, "reason": reason.to_string()})
                        ),
                    "before_prompt_build cancelled by hook"
                );
                Some(HookResult::Cancel(reason))
            }
            PromptHookOutcome::TimedOut(elapsed) => {
                ::zeroclaw_log::record!(
                    WARN,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                        .with_attrs(::serde_json::json!({
                            "hook": hook_name,
                            "budget_ms": budget.as_millis() as u64,
                            "elapsed_ms": elapsed.as_millis() as u64,
                            "phase": "before_prompt_build",
                        })),
                    "before_prompt_build hook exceeded its budget; continuing with the prompt as it stood"
                );
                None
            }
            PromptHookOutcome::Panicked => {
                ::zeroclaw_log::record!(
                    ERROR,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(::serde_json::json!({"hook": hook_name})),
                    "before_prompt_build hook panicked; continuing with previous value"
                );
                None
            }
            PromptHookOutcome::ExecutionLost(cause) => {
                ::zeroclaw_log::record!(
                    ERROR,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(::serde_json::json!({"hook": hook_name, "cause": cause})),
                    "before_prompt_build hook could not be executed; continuing with previous value"
                );
                None
            }
        }
    }

    // ---------------------------------------------------------------
    // Void dispatchers (parallel, fire-and-forget)
    // ---------------------------------------------------------------

    pub async fn fire_gateway_start(&self, host: &str, port: u16) {
        let futs: Vec<_> = self
            .handlers
            .iter()
            .map(|h| h.on_gateway_start(host, port))
            .collect();
        join_all(futs).await;
    }

    pub async fn fire_gateway_stop(&self) {
        let futs: Vec<_> = self.handlers.iter().map(|h| h.on_gateway_stop()).collect();
        join_all(futs).await;
    }

    pub async fn fire_session_start(&self, session_id: &str, channel: &str) {
        let futs: Vec<_> = self
            .handlers
            .iter()
            .map(|h| h.on_session_start(session_id, channel))
            .collect();
        join_all(futs).await;
    }

    pub async fn fire_session_end(&self, session_id: &str, channel: &str) {
        let futs: Vec<_> = self
            .handlers
            .iter()
            .map(|h| h.on_session_end(session_id, channel))
            .collect();
        join_all(futs).await;
    }

    pub async fn fire_llm_input(&self, messages: &[ChatMessage], model: &str) {
        let futs: Vec<_> = self
            .handlers
            .iter()
            .map(|h| h.on_llm_input(messages, model))
            .collect();
        join_all(futs).await;
    }

    pub async fn fire_llm_output(&self, response: &ChatResponse) {
        let futs: Vec<_> = self
            .handlers
            .iter()
            .map(|h| h.on_llm_output(response))
            .collect();
        join_all(futs).await;
    }

    pub async fn fire_after_tool_call(&self, tool: &str, result: &ToolResult, duration: Duration) {
        let context = Self::next_legacy_tool_call_context();

        self.fire_after_tool_call_with_context(&context, tool, result, duration)
            .await;
    }

    pub async fn fire_after_tool_call_with_context(
        &self,
        context: &ToolCallHookContext,
        tool: &str,
        result: &ToolResult,
        duration: Duration,
    ) {
        let context = context.clone();
        let tool = tool.to_string();
        let result = Arc::new(result.clone());
        let futs = self.handlers.iter().map(|h| {
            let handler = Arc::clone(h);
            let hook_name = h.name().to_string();
            let context = context.clone();
            let tool = tool.clone();
            let result = Arc::clone(&result);
            async move {
                let outcome = Self::run_hook_bounded(handler, move |h| {
                    Box::pin(async move {
                        h.on_after_tool_call_with_context(&context, &tool, &result, duration)
                            .await
                    })
                })
                .await;
                Self::adopt_void_hook_outcome("on_after_tool_call", &hook_name, outcome);
            }
        });
        join_all(futs).await;
    }

    /// Fire the abandonment callback for a tool-call context that will never
    /// reach its after phase.
    ///
    /// Dispatched in parallel with the same per-handler panic isolation as the
    /// other void hooks: a panicking abandonment handler is caught and logged,
    /// and the remaining handlers still run, so every handler that retained
    /// per-invocation state gets the chance to release it.
    pub async fn fire_tool_call_abandoned(&self, context: &ToolCallHookContext, tool: &str) {
        let context = context.clone();
        let tool = tool.to_string();
        let futs = self.handlers.iter().map(|h| {
            let handler = Arc::clone(h);
            let hook_name = h.name().to_string();
            let context = context.clone();
            let tool = tool.clone();
            async move {
                let outcome = Self::run_hook_bounded(handler, |h| {
                    Box::pin(async move { h.on_tool_call_abandoned(&context, &tool).await })
                })
                .await;
                Self::adopt_void_hook_outcome("on_tool_call_abandoned", &hook_name, outcome);
            }
        });
        join_all(futs).await;
    }

    /// Fire tool completion with the correlation context and the arguments
    /// that were actually dispatched. Same parallel, per-handler panic
    /// isolation as the other void hooks.
    pub async fn fire_after_tool_call_with_context_and_args(
        &self,
        context: &ToolCallHookContext,
        tool: &str,
        args: &Value,
        result: &ToolResult,
        duration: Duration,
    ) {
        let context = context.clone();
        let tool = tool.to_string();
        let args = Arc::new(args.clone());
        let result = Arc::new(result.clone());
        let futs = self.handlers.iter().map(|h| {
            let handler = Arc::clone(h);
            let hook_name = h.name().to_string();
            let context = context.clone();
            let tool = tool.clone();
            let args = Arc::clone(&args);
            let result = Arc::clone(&result);
            async move {
                let outcome = Self::run_hook_bounded(handler, move |h| {
                    Box::pin(async move {
                        h.on_after_tool_call_with_context_and_args(
                            &context, &tool, &args, &result, duration,
                        )
                        .await
                    })
                })
                .await;
                Self::adopt_void_hook_outcome("on_after_tool_call", &hook_name, outcome);
            }
        });
        join_all(futs).await;
    }

    pub async fn fire_message_sent(&self, channel: &str, recipient: &str, content: &str) {
        let channel = channel.to_string();
        let recipient = recipient.to_string();
        let content = content.to_string();
        let futs = self.handlers.iter().map(|h| {
            let handler = Arc::clone(h);
            let hook_name = h.name().to_string();
            let channel = channel.clone();
            let recipient = recipient.clone();
            let content = content.clone();
            async move {
                let outcome = Self::run_hook_bounded(handler, |h| {
                    Box::pin(async move { h.on_message_sent(&channel, &recipient, &content).await })
                })
                .await;
                Self::adopt_void_hook_outcome("on_message_sent", &hook_name, outcome);
            }
        });
        join_all(futs).await;
    }

    pub async fn fire_heartbeat_tick(&self) {
        let futs = self.handlers.iter().map(|h| {
            let handler = Arc::clone(h);
            let hook_name = h.name().to_string();
            async move {
                let outcome = Self::run_hook_bounded(handler, |h| {
                    Box::pin(async move { h.on_heartbeat_tick().await })
                })
                .await;
                Self::adopt_void_hook_outcome("on_heartbeat_tick", &hook_name, outcome);
            }
        });
        join_all(futs).await;
    }

    // ---------------------------------------------------------------
    // Modifying dispatchers (sequential by priority, short-circuit on Cancel)
    // ---------------------------------------------------------------

    pub async fn run_before_model_resolve(
        &self,
        mut model_provider: String,
        mut model: String,
    ) -> HookResult<(String, String)> {
        for h in &self.handlers {
            let hook_name = h.name().to_string();
            let provider_candidate = model_provider.clone();
            let model_candidate = model.clone();
            let outcome = Self::run_hook_bounded(Arc::clone(h), move |h| {
                Box::pin(async move {
                    h.before_model_resolve(provider_candidate, model_candidate)
                        .await
                })
            })
            .await;
            let mut adopted: Option<(String, String)> = None;
            if let Some(cancel) = Self::adopt_modifying_hook_outcome(
                "before_model_resolve",
                &hook_name,
                outcome,
                &mut adopted,
            ) {
                return cancel;
            }
            if let Some((p, m)) = adopted {
                model_provider = p;
                model = m;
            }
        }
        HookResult::Continue((model_provider, model))
    }

    pub async fn run_before_prompt_build(&self, mut prompt: String) -> HookResult<String> {
        for h in &self.handlers {
            let hook_name = h.name();
            let outcome = Self::run_prompt_hook_bounded(
                Arc::clone(h),
                PromptHookCall::Plain {
                    prompt: prompt.clone(),
                },
            )
            .await;
            let budget = prompt_hook_budget_for(hook_name);
            if let Some(cancel) =
                Self::adopt_prompt_hook_outcome(hook_name, outcome, budget, &mut prompt)
            {
                return cancel;
            }
        }
        HookResult::Continue(prompt)
    }

    pub async fn run_before_prompt_build_with_context(
        &self,
        context: &zeroclaw_api::hook::PromptBuildHookContext,
        mut prompt: String,
    ) -> HookResult<String> {
        for h in &self.handlers {
            let hook_name = h.name();
            let outcome = Self::run_prompt_hook_bounded(
                Arc::clone(h),
                PromptHookCall::WithContext {
                    context: context.clone(),
                    prompt: prompt.clone(),
                },
            )
            .await;
            let budget = prompt_hook_budget_for(hook_name);
            if let Some(cancel) =
                Self::adopt_prompt_hook_outcome(hook_name, outcome, budget, &mut prompt)
            {
                return cancel;
            }
        }
        HookResult::Continue(prompt)
    }

    pub async fn run_before_llm_call(
        &self,
        messages: &mut Vec<ChatMessage>,
        model: &mut String,
    ) -> HookResult<()> {
        for h in &self.handlers {
            let hook_name = h.name().to_string();
            let candidate_messages = messages.clone();
            let candidate_model = model.clone();
            // The hook mutates its own candidates; the outcome carries them
            // back so a Continue adopts them (the pre-hook values stand on
            // a timeout, a panic, or an execution loss).
            let outcome = Self::run_hook_bounded(Arc::clone(h), move |h| {
                Box::pin(async move {
                    let mut msgs = candidate_messages;
                    let mut mdl = candidate_model;
                    let result = h.before_llm_call(&mut msgs, &mut mdl).await;
                    (result, msgs, mdl)
                })
            })
            .await;
            match outcome {
                HookExecution::Completed((HookResult::Continue(()), msgs, mdl)) => {
                    *messages = msgs;
                    *model = mdl;
                }
                HookExecution::Completed((HookResult::Cancel(reason), _, _)) => {
                    ::zeroclaw_log::record!(INFO, ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note).with_attrs(::serde_json::json!({"hook": hook_name, "reason": reason.to_string()})), "before_llm_call cancelled by hook");
                    return HookResult::Cancel(reason);
                }
                HookExecution::TimedOut(elapsed) => {
                    ::zeroclaw_log::record!(
                        WARN,
                        ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                            .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                            .with_attrs(::serde_json::json!({
                                "hook": hook_name,
                                "phase": "before_llm_call",
                                "budget_ms": prompt_hook_budget_for(&hook_name).as_millis() as u64,
                                "elapsed_ms": elapsed.as_millis() as u64,
                            })),
                        "before_llm_call hook exceeded its budget; continuing fail-open with the pre-hook values"
                    );
                }
                HookExecution::Panicked => {
                    ::zeroclaw_log::record!(
                        ERROR,
                        ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                            .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                            .with_attrs(::serde_json::json!({"hook": hook_name})),
                        "before_llm_call hook panicked; continuing with previous values"
                    );
                }
                HookExecution::ExecutionLost(cause) => {
                    ::zeroclaw_log::record!(
                        ERROR,
                        ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                            .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                            .with_attrs(::serde_json::json!({"hook": hook_name, "cause": cause})),
                        "before_llm_call hook could not be executed; continuing with previous values"
                    );
                }
            }
        }
        HookResult::Continue(())
    }

    pub async fn run_before_tool_call(
        &self,
        name: String,
        args: Value,
    ) -> HookResult<(String, Value)> {
        let context = Self::next_legacy_tool_call_context();
        self.run_before_tool_call_with_context(&context, name, args)
            .await
    }

    pub async fn run_before_tool_call_with_context(
        &self,
        context: &ToolCallHookContext,
        mut name: String,
        mut args: Value,
    ) -> HookResult<(String, Value)> {
        for h in &self.handlers {
            let hook_name = h.name().to_string();
            let context = context.clone();
            let name_candidate = name.clone();
            let args_candidate = args.clone();
            let outcome = Self::run_hook_bounded(Arc::clone(h), move |h| {
                Box::pin(async move {
                    h.before_tool_call_with_context(&context, name_candidate, args_candidate)
                        .await
                })
            })
            .await;
            let mut adopted: Option<(String, Value)> = None;
            if let Some(cancel) = Self::adopt_modifying_hook_outcome(
                "before_tool_call",
                &hook_name,
                outcome,
                &mut adopted,
            ) {
                return cancel;
            }
            if let Some((n, a)) = adopted {
                name = n;
                args = a;
            }
        }
        HookResult::Continue((name, args))
    }

    pub async fn run_on_message_received(
        &self,
        mut message: ChannelMessage,
    ) -> HookResult<ChannelMessage> {
        for h in &self.handlers {
            let hook_name = h.name().to_string();
            let candidate = message.clone();
            let outcome = Self::run_hook_bounded(Arc::clone(h), move |h| {
                Box::pin(async move { h.on_message_received(candidate).await })
            })
            .await;
            let mut adopted: Option<ChannelMessage> = None;
            if let Some(cancel) = Self::adopt_modifying_hook_outcome(
                "on_message_received",
                &hook_name,
                outcome,
                &mut adopted,
            ) {
                return cancel;
            }
            if let Some(m) = adopted {
                message = m;
            }
        }
        HookResult::Continue(message)
    }

    pub async fn run_on_message_sending(
        &self,
        mut channel: String,
        mut recipient: String,
        mut content: String,
    ) -> HookResult<(String, String, String)> {
        for h in &self.handlers {
            let hook_name = h.name().to_string();
            let channel_candidate = channel.clone();
            let recipient_candidate = recipient.clone();
            let content_candidate = content.clone();
            let outcome = Self::run_hook_bounded(Arc::clone(h), move |h| {
                Box::pin(async move {
                    h.on_message_sending(channel_candidate, recipient_candidate, content_candidate)
                        .await
                })
            })
            .await;
            let mut adopted: Option<(String, String, String)> = None;
            if let Some(cancel) = Self::adopt_modifying_hook_outcome(
                "on_message_sending",
                &hook_name,
                outcome,
                &mut adopted,
            ) {
                return cancel;
            }
            if let Some((c, r, ct)) = adopted {
                channel = c;
                recipient = r;
                content = ct;
            }
        }
        HookResult::Continue((channel, recipient, content))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};

    /// A hook that records how many times void events fire.
    struct CountingHook {
        name: String,
        priority: i32,
        fire_count: Arc<AtomicU32>,
    }

    impl CountingHook {
        fn new(name: &str, priority: i32) -> (Self, Arc<AtomicU32>) {
            let count = Arc::new(AtomicU32::new(0));
            (
                Self {
                    name: name.to_string(),
                    priority,
                    fire_count: count.clone(),
                },
                count,
            )
        }
    }

    #[async_trait]
    impl HookHandler for CountingHook {
        fn name(&self) -> &str {
            &self.name
        }
        fn priority(&self) -> i32 {
            self.priority
        }
        async fn on_heartbeat_tick(&self) {
            self.fire_count.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A modifying hook that uppercases the prompt.
    struct UppercasePromptHook {
        name: String,
        priority: i32,
    }

    #[async_trait]
    impl HookHandler for UppercasePromptHook {
        fn name(&self) -> &str {
            &self.name
        }
        fn priority(&self) -> i32 {
            self.priority
        }
        async fn before_prompt_build(&self, prompt: String) -> HookResult<String> {
            HookResult::Continue(prompt.to_uppercase())
        }
    }

    /// A modifying hook that cancels before_prompt_build.
    struct CancelPromptHook {
        name: String,
        priority: i32,
    }

    #[async_trait]
    impl HookHandler for CancelPromptHook {
        fn name(&self) -> &str {
            &self.name
        }
        fn priority(&self) -> i32 {
            self.priority
        }
        async fn before_prompt_build(&self, _prompt: String) -> HookResult<String> {
            HookResult::Cancel("blocked by policy".into())
        }
    }

    /// A modifying hook that appends a suffix to the prompt.
    struct SuffixPromptHook {
        name: String,
        priority: i32,
        suffix: String,
    }

    #[async_trait]
    impl HookHandler for SuffixPromptHook {
        fn name(&self) -> &str {
            &self.name
        }
        fn priority(&self) -> i32 {
            self.priority
        }
        async fn before_prompt_build(&self, prompt: String) -> HookResult<String> {
            HookResult::Continue(format!("{}{}", prompt, self.suffix))
        }
    }

    #[test]
    fn register_and_sort_by_priority() {
        let mut runner = HookRunner::new();
        let (low, _) = CountingHook::new("low", 1);
        let (high, _) = CountingHook::new("high", 10);
        let (mid, _) = CountingHook::new("mid", 5);

        runner.register(Box::new(low));
        runner.register(Box::new(high));
        runner.register(Box::new(mid));

        let names: Vec<&str> = runner.handlers.iter().map(|h| h.name()).collect();
        assert_eq!(names, vec!["high", "mid", "low"]);
    }

    #[tokio::test]
    async fn void_hooks_fire_all_handlers() {
        let mut runner = HookRunner::new();
        let (h1, c1) = CountingHook::new("hook_a", 0);
        let (h2, c2) = CountingHook::new("hook_b", 0);

        runner.register(Box::new(h1));
        runner.register(Box::new(h2));

        runner.fire_heartbeat_tick().await;

        assert_eq!(c1.load(Ordering::SeqCst), 1);
        assert_eq!(c2.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn modifying_hook_can_cancel() {
        let mut runner = HookRunner::new();
        runner.register(Box::new(CancelPromptHook {
            name: "blocker".into(),
            priority: 10,
        }));
        runner.register(Box::new(UppercasePromptHook {
            name: "upper".into(),
            priority: 0,
        }));

        let result = runner.run_before_prompt_build("hello".into()).await;
        assert!(result.is_cancel());
    }

    #[tokio::test]
    async fn modifying_hook_pipelines_data() {
        let mut runner = HookRunner::new();

        // Priority 10 runs first: uppercases
        runner.register(Box::new(UppercasePromptHook {
            name: "upper".into(),
            priority: 10,
        }));
        // Priority 0 runs second: appends suffix
        runner.register(Box::new(SuffixPromptHook {
            name: "suffix".into(),
            priority: 0,
            suffix: "_done".into(),
        }));

        match runner.run_before_prompt_build("hello".into()).await {
            HookResult::Continue(result) => assert_eq!(result, "HELLO_done"),
            HookResult::Cancel(_) => panic!("should not cancel"),
        }
    }

    /// A hook that panics on a configurable method. Records nothing; its
    /// only role is to exercise the `catch_unwind` branch in the runner.
    struct PanickingHook {
        name: String,
        priority: i32,
    }

    #[async_trait]
    impl HookHandler for PanickingHook {
        fn name(&self) -> &str {
            &self.name
        }
        fn priority(&self) -> i32 {
            self.priority
        }

        async fn before_model_resolve(
            &self,
            _model_provider: String,
            _model: String,
        ) -> HookResult<(String, String)> {
            panic!("simulated before_model_resolve panic");
        }

        async fn before_tool_call(
            &self,
            _name: String,
            _args: Value,
        ) -> HookResult<(String, Value)> {
            panic!("simulated before_tool_call panic");
        }

        async fn before_llm_call(
            &self,
            _messages: &mut Vec<ChatMessage>,
            _model: &mut String,
        ) -> HookResult<()> {
            panic!("simulated before_llm_call panic");
        }

        async fn on_message_received(
            &self,
            _message: ChannelMessage,
        ) -> HookResult<ChannelMessage> {
            panic!("simulated on_message_received panic");
        }
    }

    /// A hook that cancels the run on a configurable method.
    struct CancelNonPromptHook {
        name: String,
        priority: i32,
    }

    #[async_trait]
    impl HookHandler for CancelNonPromptHook {
        fn name(&self) -> &str {
            &self.name
        }
        fn priority(&self) -> i32 {
            self.priority
        }

        async fn before_llm_call(
            &self,
            _messages: &mut Vec<ChatMessage>,
            _model: &mut String,
        ) -> HookResult<()> {
            HookResult::Cancel("blocked by non-prompt cancel hook".into())
        }

        async fn on_message_received(
            &self,
            _message: ChannelMessage,
        ) -> HookResult<ChannelMessage> {
            HookResult::Cancel("blocked by non-prompt cancel hook".into())
        }
    }

    #[tokio::test]
    async fn panicking_before_model_resolve_does_not_break_subsequent_handler() {
        let mut runner = HookRunner::new();
        // Higher priority panics first; lower priority must still run.
        runner.register(Box::new(PanickingHook {
            name: "panicker".into(),
            priority: 10,
        }));
        runner.register(Box::new(UppercasePromptHook {
            name: "upper".into(),
            priority: 0,
        }));

        struct ModelConstHook {
            name: String,
            priority: i32,
        }
        #[async_trait]
        impl HookHandler for ModelConstHook {
            fn name(&self) -> &str {
                &self.name
            }
            fn priority(&self) -> i32 {
                self.priority
            }
            async fn before_model_resolve(
                &self,
                _provider: String,
                _model: String,
            ) -> HookResult<(String, String)> {
                HookResult::Continue(("const_provider".into(), "const_model".into()))
            }
        }

        runner.register(Box::new(ModelConstHook {
            name: "const".into(),
            priority: 0,
        }));

        let result = runner
            .run_before_model_resolve("openai".into(), "gpt-4o".into())
            .await;
        // The panicker panics (catch_unwind recovers), the const hook runs
        // and overrides the values. Final tuple is the const values.
        match result {
            HookResult::Continue((p, m)) => {
                assert_eq!(p, "const_provider");
                assert_eq!(m, "const_model");
            }
            HookResult::Cancel(_) => panic!("panicking hook must not cancel"),
        }
    }

    #[tokio::test]
    async fn panicking_before_tool_call_does_not_break_subsequent_handler() {
        let mut runner = HookRunner::new();
        runner.register(Box::new(PanickingHook {
            name: "panicker".into(),
            priority: 10,
        }));

        // A modifying hook that renames the tool call so we can verify it
        // ran after the panicker.
        struct RenameToolHook {
            name: String,
            priority: i32,
        }
        #[async_trait]
        impl HookHandler for RenameToolHook {
            fn name(&self) -> &str {
                &self.name
            }
            fn priority(&self) -> i32 {
                self.priority
            }
            async fn before_tool_call(
                &self,
                name: String,
                _args: Value,
            ) -> HookResult<(String, Value)> {
                HookResult::Continue((format!("{name}_renamed"), Value::Null))
            }
        }

        runner.register(Box::new(RenameToolHook {
            name: "renamer".into(),
            priority: 0,
        }));

        let result = runner
            .run_before_tool_call("shell".into(), Value::Null)
            .await;
        match result {
            HookResult::Continue((name, _)) => {
                assert_eq!(
                    name, "shell_renamed",
                    "hook after panicker must run and apply its modification"
                );
            }
            HookResult::Cancel(_) => panic!("panicking hook must not cancel"),
        }
    }

    #[test]
    fn tool_call_hook_context_distinguishes_turn_positions() {
        let first = tool_call_hook_context("turn-a", 0, 0);
        let next_call = tool_call_hook_context("turn-a", 0, 1);
        let next_iteration = tool_call_hook_context("turn-a", 1, 0);
        let next_turn = tool_call_hook_context("turn-b", 0, 0);

        assert_ne!(first, next_call);
        assert_ne!(first, next_iteration);
        assert_ne!(first, next_turn);
    }

    #[tokio::test]
    async fn context_aware_runner_dispatches_legacy_tool_hooks() {
        struct LegacyToolHook {
            calls: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait]
        impl HookHandler for LegacyToolHook {
            fn name(&self) -> &str {
                "legacy-tool"
            }

            async fn before_tool_call(
                &self,
                name: String,
                args: Value,
            ) -> HookResult<(String, Value)> {
                self.calls.lock().unwrap().push(format!("before:{name}"));
                HookResult::Continue((name, args))
            }

            async fn on_after_tool_call(
                &self,
                tool: &str,
                _result: &ToolResult,
                _duration: Duration,
            ) {
                self.calls.lock().unwrap().push(format!("after:{tool}"));
            }
        }

        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut runner = HookRunner::new();
        runner.register(Box::new(LegacyToolHook {
            calls: Arc::clone(&calls),
        }));
        let context = tool_call_hook_context("turn-a", 0, 0);
        let result = runner
            .run_before_tool_call_with_context(&context, "shell".into(), Value::Null)
            .await;
        assert!(!result.is_cancel());

        let tool_result = ToolResult {
            success: true,
            output: "ok".into(),
            error: None,
        };
        runner
            .fire_after_tool_call_with_context(
                &context,
                "shell",
                &tool_result,
                Duration::from_millis(3),
            )
            .await;

        assert_eq!(
            *calls.lock().unwrap(),
            vec!["before:shell".to_string(), "after:shell".to_string()]
        );
    }

    #[tokio::test]
    async fn legacy_runner_dispatches_context_only_hooks_without_false_correlation() {
        struct ContextOnlyHook {
            calls: Arc<Mutex<Vec<(String, String, bool)>>>,
        }

        #[async_trait]
        impl HookHandler for ContextOnlyHook {
            fn name(&self) -> &str {
                "context-only"
            }

            async fn before_tool_call_with_context(
                &self,
                context: &ToolCallHookContext,
                name: String,
                args: Value,
            ) -> HookResult<(String, Value)> {
                self.calls.lock().unwrap().push((
                    "before".to_string(),
                    context.invocation_id().to_string(),
                    context.is_correlated(),
                ));
                HookResult::Continue((name, args))
            }

            async fn on_after_tool_call_with_context(
                &self,
                context: &ToolCallHookContext,
                _tool: &str,
                _result: &ToolResult,
                _duration: Duration,
            ) {
                self.calls.lock().unwrap().push((
                    "after".to_string(),
                    context.invocation_id().to_string(),
                    context.is_correlated(),
                ));
            }
        }

        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut runner = HookRunner::new();
        runner.register(Box::new(ContextOnlyHook {
            calls: Arc::clone(&calls),
        }));

        let before = runner
            .run_before_tool_call("shell".into(), Value::Null)
            .await;
        assert!(!before.is_cancel());
        runner
            .fire_after_tool_call(
                "shell",
                &ToolResult {
                    success: true,
                    output: "ok".into(),
                    error: None,
                },
                Duration::ZERO,
            )
            .await;

        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "before");
        assert_eq!(calls[1].0, "after");
        assert!(!calls[0].2);
        assert!(!calls[1].2);
        assert_ne!(calls[0].1, calls[1].1);
    }

    #[tokio::test]
    async fn legacy_context_ids_are_unique_across_runners() {
        struct CaptureContext(Arc<Mutex<Vec<String>>>);

        #[async_trait]
        impl HookHandler for CaptureContext {
            fn name(&self) -> &str {
                "capture-context"
            }

            async fn before_tool_call_with_context(
                &self,
                context: &ToolCallHookContext,
                name: String,
                args: Value,
            ) -> HookResult<(String, Value)> {
                self.0
                    .lock()
                    .unwrap()
                    .push(context.invocation_id().to_string());
                HookResult::Continue((name, args))
            }
        }

        let contexts = Arc::new(Mutex::new(Vec::new()));
        let mut first = HookRunner::new();
        first.register(Box::new(CaptureContext(Arc::clone(&contexts))));
        let mut second = HookRunner::new();
        second.register(Box::new(CaptureContext(Arc::clone(&contexts))));

        assert!(
            !first
                .run_before_tool_call("shell".into(), Value::Null)
                .await
                .is_cancel()
        );
        assert!(
            !second
                .run_before_tool_call("shell".into(), Value::Null)
                .await
                .is_cancel()
        );

        let contexts = contexts.lock().unwrap();
        assert_eq!(contexts.len(), 2);
        assert_ne!(contexts[0], contexts[1]);
    }

    #[tokio::test]
    async fn context_aware_after_dispatch_continues_after_handler_panic() {
        struct PanickingAfterHook;
        #[async_trait]
        impl HookHandler for PanickingAfterHook {
            fn name(&self) -> &str {
                "panicking-after"
            }

            fn priority(&self) -> i32 {
                10
            }

            async fn on_after_tool_call(
                &self,
                _tool: &str,
                _result: &ToolResult,
                _duration: Duration,
            ) {
                panic!("simulated after_tool_call panic");
            }
        }

        struct CountingAfterHook(Arc<AtomicU32>);
        #[async_trait]
        impl HookHandler for CountingAfterHook {
            fn name(&self) -> &str {
                "counting-after"
            }

            async fn on_after_tool_call(
                &self,
                _tool: &str,
                _result: &ToolResult,
                _duration: Duration,
            ) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let count = Arc::new(AtomicU32::new(0));
        let mut runner = HookRunner::new();
        runner.register(Box::new(PanickingAfterHook));
        runner.register(Box::new(CountingAfterHook(Arc::clone(&count))));
        let result = ToolResult {
            success: true,
            output: "ok".into(),
            error: None,
        };

        runner
            .fire_after_tool_call_with_context(
                &tool_call_hook_context("turn-a", 0, 0),
                "shell",
                &result,
                Duration::ZERO,
            )
            .await;

        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn args_carrying_completion_dispatches_with_final_arguments() {
        struct ArgsRecorder {
            name: String,
            events: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait]
        impl HookHandler for ArgsRecorder {
            fn name(&self) -> &str {
                &self.name
            }

            async fn on_after_tool_call_with_context_and_args(
                &self,
                context: &ToolCallHookContext,
                tool: &str,
                args: &Value,
                _result: &ToolResult,
                _duration: Duration,
            ) {
                self.events.lock().unwrap().push(format!(
                    "{}:{}:{}:{}",
                    self.name,
                    tool,
                    context.invocation_id(),
                    args
                ));
            }
        }

        let events = Arc::new(Mutex::new(Vec::new()));
        let mut runner = HookRunner::new();
        runner.register(Box::new(ArgsRecorder {
            name: "audit".into(),
            events: Arc::clone(&events),
        }));

        runner
            .fire_after_tool_call_with_context_and_args(
                &tool_call_hook_context("turn-a", 0, 2),
                "shell",
                &serde_json::json!({"command": "final"}),
                &ToolResult {
                    success: true,
                    output: "ok".into(),
                    error: None,
                },
                Duration::ZERO,
            )
            .await;

        assert_eq!(
            *events.lock().unwrap(),
            vec!["audit:shell:turn-a:0:2:{\"command\":\"final\"}".to_string()],
            "the completion dispatch must carry the arguments that were dispatched"
        );
    }

    #[tokio::test]
    async fn abandonment_dispatches_to_all_handlers_with_context() {
        struct AbandonRecorder {
            name: String,
            events: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait]
        impl HookHandler for AbandonRecorder {
            fn name(&self) -> &str {
                &self.name
            }

            async fn on_tool_call_abandoned(&self, context: &ToolCallHookContext, tool: &str) {
                self.events.lock().unwrap().push(format!(
                    "{}:{}:{}",
                    self.name,
                    tool,
                    context.invocation_id()
                ));
            }
        }

        let events = Arc::new(Mutex::new(Vec::new()));
        let mut runner = HookRunner::new();
        runner.register(Box::new(AbandonRecorder {
            name: "first".into(),
            events: Arc::clone(&events),
        }));
        runner.register(Box::new(AbandonRecorder {
            name: "second".into(),
            events: Arc::clone(&events),
        }));

        let context = tool_call_hook_context("turn-a", 2, 1);
        runner.fire_tool_call_abandoned(&context, "shell").await;

        let mut events = events.lock().unwrap().clone();
        // The void families are CONCURRENT fire-and-forget dispatch (the
        // off-worker bounded shape keeps them concurrent); the arrival order
        // across handlers' blocking threads is not a contract — the
        // contract is that every handler observes the abandonment with the
        // shared context.
        events.sort();
        assert_eq!(
            events,
            vec![
                "first:shell:turn-a:2:1".to_string(),
                "second:shell:turn-a:2:1".to_string(),
            ],
            "every handler must observe the abandonment with the shared context"
        );
    }

    #[tokio::test]
    async fn panicking_abandonment_handler_does_not_break_subsequent_handler() {
        struct PanickingAbandonHook;
        #[async_trait]
        impl HookHandler for PanickingAbandonHook {
            fn name(&self) -> &str {
                "panicking-abandon"
            }

            fn priority(&self) -> i32 {
                10
            }

            async fn on_tool_call_abandoned(&self, _context: &ToolCallHookContext, _tool: &str) {
                panic!("simulated on_tool_call_abandoned panic");
            }
        }

        struct CountingAbandonHook(Arc<AtomicU32>);
        #[async_trait]
        impl HookHandler for CountingAbandonHook {
            fn name(&self) -> &str {
                "counting-abandon"
            }

            async fn on_tool_call_abandoned(&self, _context: &ToolCallHookContext, _tool: &str) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let count = Arc::new(AtomicU32::new(0));
        let mut runner = HookRunner::new();
        runner.register(Box::new(PanickingAbandonHook));
        runner.register(Box::new(CountingAbandonHook(Arc::clone(&count))));

        runner
            .fire_tool_call_abandoned(&tool_call_hook_context("turn-a", 0, 0), "shell")
            .await;

        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "the handler after a panicking abandonment handler must still run"
        );
    }

    #[tokio::test]
    async fn abandonment_on_legacy_only_handler_is_a_noop() {
        // A pre-existing handler that implements only legacy methods keeps
        // compiling unchanged and must not observe abandonment events.
        struct LegacyOnlyHook {
            calls: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait]
        impl HookHandler for LegacyOnlyHook {
            fn name(&self) -> &str {
                "legacy-only"
            }

            async fn on_after_tool_call(
                &self,
                tool: &str,
                _result: &ToolResult,
                _duration: Duration,
            ) {
                self.calls.lock().unwrap().push(format!("after:{tool}"));
            }
        }

        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut runner = HookRunner::new();
        runner.register(Box::new(LegacyOnlyHook {
            calls: Arc::clone(&calls),
        }));

        runner
            .fire_tool_call_abandoned(&tool_call_hook_context("turn-a", 0, 0), "shell")
            .await;

        assert!(
            calls.lock().unwrap().is_empty(),
            "the default abandonment implementation must be a no-op"
        );
    }

    #[tokio::test]
    async fn cancelling_before_llm_call_short_circuits_remaining_handlers() {
        let mut runner = HookRunner::new();
        // CancelNonPromptHook overrides before_llm_call to return Cancel.
        runner.register(Box::new(CancelNonPromptHook {
            name: "blocker".into(),
            priority: 10,
        }));

        // A second hook that overrides before_llm_call; we count its calls
        // to verify it did NOT run after the canceller.
        struct LlmCallCounterHook {
            name: String,
            priority: i32,
            count: Arc<AtomicU32>,
        }
        #[async_trait]
        impl HookHandler for LlmCallCounterHook {
            fn name(&self) -> &str {
                &self.name
            }
            fn priority(&self) -> i32 {
                self.priority
            }
            async fn before_llm_call(
                &self,
                _messages: &mut Vec<ChatMessage>,
                _model: &mut String,
            ) -> HookResult<()> {
                self.count.fetch_add(1, Ordering::SeqCst);
                HookResult::Continue(())
            }
        }

        let count = Arc::new(AtomicU32::new(0));
        runner.register(Box::new(LlmCallCounterHook {
            name: "counter".into(),
            priority: 0,
            count: Arc::clone(&count),
        }));

        let mut messages = vec![ChatMessage {
            role: "user".into(),
            content: "hi".into(),
        }];
        let mut model = "gpt-4o".into();
        let result = runner.run_before_llm_call(&mut messages, &mut model).await;

        assert!(
            result.is_cancel(),
            "canceller must short-circuit the run with HookResult::Cancel"
        );
        assert_eq!(
            count.load(Ordering::SeqCst),
            0,
            "hooks after the canceller must NOT run"
        );
    }

    #[tokio::test]
    async fn panicking_before_llm_call_discards_partial_mutations() {
        struct MutateThenPanicHook;

        #[async_trait]
        impl HookHandler for MutateThenPanicHook {
            fn name(&self) -> &str {
                "mutate-then-panic"
            }

            async fn before_llm_call(
                &self,
                messages: &mut Vec<ChatMessage>,
                model: &mut String,
            ) -> HookResult<()> {
                messages[0].content = "partial mutation".into();
                *model = "partial-model".into();
                panic!("hook panic after mutation");
            }
        }

        let mut runner = HookRunner::new();
        runner.register(Box::new(MutateThenPanicHook));
        let mut messages = vec![ChatMessage {
            role: "user".into(),
            content: "original request".into(),
        }];
        let mut model = "original-model".into();

        let result = runner.run_before_llm_call(&mut messages, &mut model).await;

        assert!(matches!(result, HookResult::Continue(())));
        assert_eq!(messages[0].content, "original request");
        assert_eq!(model, "original-model");
    }

    #[tokio::test]
    async fn cancelling_on_message_received_short_circuits_remaining_handlers() {
        // Same contract verified on a non-modifying-family hook to pin
        // consistent cancellation behavior across hook families.
        struct CancelMessageHook {
            name: String,
            priority: i32,
        }
        #[async_trait]
        impl HookHandler for CancelMessageHook {
            fn name(&self) -> &str {
                &self.name
            }
            fn priority(&self) -> i32 {
                self.priority
            }
            async fn on_message_received(
                &self,
                _message: ChannelMessage,
            ) -> HookResult<ChannelMessage> {
                HookResult::Cancel("blocked by on_message_received cancel".into())
            }
        }

        let mut runner = HookRunner::new();
        runner.register(Box::new(CancelMessageHook {
            name: "blocker".into(),
            priority: 10,
        }));

        // A no-op subsequent handler counted to confirm short-circuit.
        struct PassThroughMessageHook {
            name: String,
            priority: i32,
            count: Arc<AtomicU32>,
        }
        #[async_trait]
        impl HookHandler for PassThroughMessageHook {
            fn name(&self) -> &str {
                &self.name
            }
            fn priority(&self) -> i32 {
                self.priority
            }
            async fn on_message_received(
                &self,
                message: ChannelMessage,
            ) -> HookResult<ChannelMessage> {
                self.count.fetch_add(1, Ordering::SeqCst);
                HookResult::Continue(message)
            }
        }

        let count = Arc::new(AtomicU32::new(0));
        runner.register(Box::new(PassThroughMessageHook {
            name: "passthrough".into(),
            priority: 0,
            count: Arc::clone(&count),
        }));

        let result = runner
            .run_on_message_received(ChannelMessage::default())
            .await;

        assert!(
            result.is_cancel(),
            "on_message_received canceller must short-circuit"
        );
        assert_eq!(
            count.load(Ordering::SeqCst),
            0,
            "pass-through hook after the canceller must NOT run"
        );
    }

    #[tokio::test]
    async fn context_aware_prompt_build_dispatches_to_context_hook() {
        struct ContextPromptHook {
            suffix: String,
        }
        #[async_trait]
        impl HookHandler for ContextPromptHook {
            fn name(&self) -> &str {
                "context-prompt"
            }

            async fn before_prompt_build_with_context(
                &self,
                context: &zeroclaw_api::hook::PromptBuildHookContext,
                prompt: String,
            ) -> HookResult<String> {
                // Prove the context threads alias + workspace + turn through.
                HookResult::Continue(format!(
                    "{prompt}|{}-{}-{}",
                    context.alias(),
                    context.turn_id(),
                    self.suffix
                ))
            }
        }

        let mut runner = HookRunner::new();
        runner.register(Box::new(ContextPromptHook {
            suffix: "ctx".into(),
        }));
        let context = zeroclaw_api::hook::PromptBuildHookContext::new(
            "director",
            std::path::PathBuf::from("/storage/agents/director/workspace"),
            "sess-1",
            "turn-9",
        );
        match runner
            .run_before_prompt_build_with_context(&context, "hello".into())
            .await
        {
            HookResult::Continue(p) => assert_eq!(p, "hello|director-turn-9-ctx"),
            HookResult::Cancel(_) => panic!("context prompt hook must continue"),
        }
    }

    #[tokio::test]
    async fn legacy_prompt_hook_unaffected_by_context_dispatch() {
        let mut runner = HookRunner::new();
        runner.register(Box::new(UppercasePromptHook {
            name: "upper".into(),
            priority: 0,
        }));
        let context = zeroclaw_api::hook::PromptBuildHookContext::new(
            "director",
            std::path::PathBuf::from("/storage/agents/director/workspace"),
            "sess-1",
            "turn-9",
        );
        match runner
            .run_before_prompt_build_with_context(&context, "hello".into())
            .await
        {
            HookResult::Continue(p) => assert_eq!(p, "HELLO"),
            HookResult::Cancel(_) => panic!("legacy prompt hook must continue"),
        }
    }

    // ── from_config and lifecycle tests ──────────────────────────

    struct SessionCountingHook {
        name: String,
        start_count: Arc<AtomicU32>,
        end_count: Arc<AtomicU32>,
    }

    impl SessionCountingHook {
        fn new(name: &str) -> (Self, Arc<AtomicU32>, Arc<AtomicU32>) {
            let start = Arc::new(AtomicU32::new(0));
            let end = Arc::new(AtomicU32::new(0));
            (
                Self {
                    name: name.to_string(),
                    start_count: start.clone(),
                    end_count: end.clone(),
                },
                start,
                end,
            )
        }
    }

    #[async_trait]
    impl HookHandler for SessionCountingHook {
        fn name(&self) -> &str {
            &self.name
        }
        fn priority(&self) -> i32 {
            0
        }
        async fn on_session_start(&self, _session_id: &str, _channel: &str) {
            self.start_count.fetch_add(1, Ordering::SeqCst);
        }
        async fn on_session_end(&self, _session_id: &str, _channel: &str) {
            self.end_count.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn from_config_disabled_builtins_produces_empty_runner() {
        let config = zeroclaw_config::schema::HooksConfig {
            enabled: true,
            builtin: zeroclaw_config::schema::BuiltinHooksConfig {
                command_logger: false,
                webhook_audit: zeroclaw_config::schema::WebhookAuditConfig::default(),
                ..Default::default()
            },
        };
        let runner = HookRunner::from_config(&config);
        assert!(
            runner.handlers.is_empty(),
            "no builtins enabled → runner must be empty"
        );
    }

    #[test]
    fn from_config_registers_command_logger_when_enabled() {
        let config = zeroclaw_config::schema::HooksConfig {
            enabled: true,
            builtin: zeroclaw_config::schema::BuiltinHooksConfig {
                command_logger: true,
                webhook_audit: zeroclaw_config::schema::WebhookAuditConfig::default(),
                ..Default::default()
            },
        };
        let runner = HookRunner::from_config(&config);
        let names: Vec<&str> = runner.handlers.iter().map(|h| h.name()).collect();
        assert!(
            names.contains(&"command-logger"),
            "command-logger enabled → must be registered; got {names:?}"
        );
    }

    #[test]
    fn from_config_skips_invalid_webhook_and_keeps_valid_builtins() {
        let config = zeroclaw_config::schema::HooksConfig {
            enabled: true,
            builtin: zeroclaw_config::schema::BuiltinHooksConfig {
                command_logger: true,
                webhook_audit: zeroclaw_config::schema::WebhookAuditConfig {
                    enabled: true,
                    url: "http://example.com/audit".to_string(),
                    ..Default::default()
                },
                ..Default::default()
            },
        };

        let runner = HookRunner::from_config(&config);
        let names: Vec<&str> = runner.handlers.iter().map(|h| h.name()).collect();

        assert_eq!(names, vec!["command-logger"]);
    }

    #[test]
    fn from_root_config_skips_webhook_when_nat64_policy_is_invalid() {
        let mut config = zeroclaw_config::schema::Config::default();
        config.hooks.builtin.command_logger = true;
        config.hooks.builtin.webhook_audit.enabled = true;
        config.hooks.builtin.webhook_audit.url = "https://audit.example.com/hook".to_string();
        config.security.nat64_prefixes = vec!["not-a-prefix".to_string()];

        let runner = HookRunner::from_root_config(&config);
        let names: Vec<&str> = runner.handlers.iter().map(|hook| hook.name()).collect();

        assert_eq!(names, vec!["command-logger"]);
    }

    #[tokio::test]
    async fn session_lifecycle_events_reach_registered_handler() {
        let mut runner = HookRunner::new();
        let (hook, start_count, end_count) = SessionCountingHook::new("session-watcher");
        runner.register(Box::new(hook));

        runner.fire_session_start("sess-1", "rpc").await;
        assert_eq!(start_count.load(Ordering::SeqCst), 1);

        runner.fire_session_end("sess-1", "rpc").await;
        assert_eq!(end_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn empty_runner_lifecycle_events_are_noops() {
        let runner = HookRunner::new();
        // Must not panic when no handlers are registered.
        runner.fire_session_start("sess-1", "rpc").await;
        runner.fire_session_end("sess-1", "rpc").await;
    }

    /// A hook that blocks its execution far past any sane budget: the
    /// shape the prompt-hook budget exists to bound.
    struct BudgetBlockingHook {
        gate: std::sync::Arc<std::sync::Mutex<()>>,
    }

    #[async_trait]
    impl HookHandler for BudgetBlockingHook {
        fn name(&self) -> &str {
            "budget-blocker"
        }

        async fn before_prompt_build(&self, prompt: String) -> HookResult<String> {
            let _guard = self.gate.lock().unwrap_or_else(|p| p.into_inner());
            std::thread::sleep(Duration::from_secs(5));
            HookResult::Continue(format!("{prompt}-blocked"))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocking_prompt_hook_times_out_fail_open_and_the_runtime_stays_responsive() {
        prompt_hook_budget_test_override("budget-blocker", Duration::from_millis(300));
        let _writer_guard = zeroclaw_log::__private_test_writer_lock();
        let _hook_guard = zeroclaw_log::__private_test_hook_lock();
        zeroclaw_log::try_install_capture_subscriber();
        let mut rx = zeroclaw_log::subscribe_or_install();
        while rx.try_recv().is_ok() {}

        let mut runner = HookRunner::new();
        runner.register(Box::new(BudgetBlockingHook {
            gate: std::sync::Arc::new(std::sync::Mutex::new(())),
        }));

        // An independent lightweight task must keep answering while the
        // hook blocks (on its off-worker execution thread, never a worker).
        let probe = tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(1)).await;
            42u8
        });

        let started = std::time::Instant::now();
        let result = runner.run_before_prompt_build("SYSTEM".to_string()).await;
        let elapsed = started.elapsed();

        // The turn completes within (budget + slack) and continues
        // fail-open with the prompt as it stood: the timed-out hook's
        // modification is discarded.
        assert!(
            elapsed < Duration::from_secs(2),
            "the turn must not wait past the prompt-hook budget: {elapsed:?}"
        );
        match result {
            HookResult::Continue(prompt) => {
                assert_eq!(
                    prompt, "SYSTEM",
                    "the timed-out hook's modification must be discarded"
                );
            }
            HookResult::Cancel(reason) => {
                panic!("a timed-out hook must not cancel the turn: {reason}");
            }
        }

        // The WARN row fired, carrying the hook name, the budget and the
        // elapsed milliseconds.
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let mut warn_row = None;
        while std::time::Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_millis(50), rx.recv()).await {
                Ok(Ok(value)) => {
                    if value
                        .get("message")
                        .and_then(|v| v.as_str())
                        .is_some_and(|m| {
                            m == "before_prompt_build hook exceeded its budget; continuing with the prompt as it stood"
                        })
                    {
                        warn_row = Some(value);
                        break;
                    }
                }
                Ok(Err(_)) => break,
                Err(_) => continue,
            }
        }
        zeroclaw_log::clear_broadcast_hook();
        let row = warn_row.expect("the timed-out hook must emit its budget WARN row");
        assert_eq!(
            row["attributes"]["hook"].as_str(),
            Some("budget-blocker"),
            "the WARN row names the hook: {row}"
        );
        assert_eq!(row["attributes"]["budget_ms"].as_u64(), Some(300), "{row}");
        let elapsed_ms = row["attributes"]["elapsed_ms"]
            .as_u64()
            .expect("elapsed_ms");
        assert!(
            (300..=2000).contains(&elapsed_ms),
            "the elapsed ms reflects the budget timeout: {row}"
        );

        // The independent lightweight task answered while the hook was
        // still blocking its own thread.
        assert_eq!(probe.await.expect("the probe completes"), 42);
    }
}
