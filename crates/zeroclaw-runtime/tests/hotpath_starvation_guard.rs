//! The hotpath starvation guard: a blocking hook must not starve the runtime.
//!
//! Class under test (the v43/v44 stall class, see PATCHES.md
//! V44-RULES-DISCOVERY-SWR): a hook handler that performs synchronous
//! blocking work (here: a `std::sync::Mutex` held across a
//! `std::thread::sleep`, the exact shape of the pre-#67 rules discovery
//! walk) run by the prompt-build hook chain. When such work executes on a
//! tokio worker, N concurrent turns park every worker on the blocking call
//! and an independent lightweight task (a health-handler-shaped probe) never
//! gets scheduled — the 115-125s pre-recall stalls and the engine-hang class
//! (health/readyz > 30s).
//!
//! The contract asserted here is the CLASS, not the instance: whatever a
//! handler does, its blocking work must not run on (and must not park) the
//! async workers, so an independent lightweight task keeps answering while
//! concurrent turns run the blocking handler, and the turns themselves still
//! complete.
//!
//! The negative control reproduces the raw blocking-on-a-worker shape inline
//! (plain tasks, no hook machinery) and asserts the probe does starve —
//! proof that the positive test's harness can see the failure it guards
//! against.
//!
//! The raw `tokio::spawn`s here are the point: the negative control
//! reproduces the pre-fix dispatch shape (plain tasks whose first poll
//! blocks the worker) and the positive guard races real spawned turns
//! against the probe — task attribution spans are irrelevant to that
//! physics, so this file carries the sanctioned local
//! `clippy::disallowed_methods` exemption (the clippy.toml exemption
//! pattern).
#![allow(clippy::disallowed_methods)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use zeroclaw_runtime::hooks::{HookHandler, HookResult, HookRunner};

/// The probe bound. On a healthy runtime a health-handler-shaped task that
/// needs only two polls answers in milliseconds even while the blocking
/// hook saturates the mutex; the pre-fix shape parks every worker well past
/// this bound (the first mutex release lands one hold-time later).
const PROBE_BOUND: Duration = Duration::from_millis(250);

/// One blocking hold. Must exceed `PROBE_BOUND` so that on the bad shape no
/// worker frees before the probe's deadline.
const HOLD: Duration = Duration::from_millis(400);

/// Concurrent turns. Must exceed the worker count (4, in the test
/// attributes below) so the blocking shape parks every worker and queues
/// the rest.
const TURNS: usize = 6;

/// A hook handler whose `before_prompt_build` blocks the poll that runs it:
/// it takes the shared mutex and holds it across a synchronous sleep — the
/// v43/v44 shape. With the prompt-hook dispatch contract, this blocking
/// body never executes on a tokio worker.
struct BlockingHook {
    gate: Arc<Mutex<()>>,
    invocations: Arc<AtomicUsize>,
}

#[async_trait]
impl HookHandler for BlockingHook {
    fn name(&self) -> &str {
        "blocking-test-hook"
    }

    async fn before_prompt_build(&self, prompt: String) -> HookResult<String> {
        self.invocations.fetch_add(1, Ordering::SeqCst);
        // std mutex + std sleep: the blocking shape the guard exists for.
        let _guard = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        std::thread::sleep(HOLD);
        HookResult::Continue(format!("{prompt}!"))
    }
}

/// A health-handler-shaped probe: an independent lightweight task that needs
/// two polls (a short timer park, then completion) and no lock. Returns the
/// time from its spawn to its completion.
async fn spawn_health_probe() -> Duration {
    let started = Instant::now();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        // Two polls minimum: the timer park forces a second scheduling
        // round-trip, so a probe that only shares a worker with the blocking
        // shape cannot complete until a worker frees up.
        tokio::time::sleep(Duration::from_millis(1)).await;
        let _ = tx.send(());
    });
    rx.await.expect("the probe task completes");
    started.elapsed()
}

/// The positive guard: N concurrent turns run the blocking hook through the
/// real runner while an independent lightweight probe must still answer.
/// The hook's holds serialize on the shared mutex (N x HOLD ~= 2.4s), so
/// the last turns exceed the runner's 2s prompt-hook budget and complete
/// fail-open BY DESIGN here — this test pins the RUNTIME (the probe and the
/// turns complete), not the budget; the budget has its own pin in the
/// runner's unit tests.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocking_hook_does_not_starve_the_runtime() {
    let invocations = Arc::new(AtomicUsize::new(0));
    let runner = Arc::new({
        let mut r = HookRunner::new();
        r.register(Box::new(BlockingHook {
            gate: Arc::new(Mutex::new(())),
            invocations: Arc::clone(&invocations),
        }));
        r
    });

    // N concurrent turns invoking the blocking hook on the shared runtime.
    let mut turns = Vec::new();
    for i in 0..TURNS {
        let runner = Arc::clone(&runner);
        turns.push(tokio::spawn(async move {
            runner.run_before_prompt_build(format!("turn-{i}")).await
        }));
    }

    // The independent lightweight task must answer within the bound even
    // though every turn is running (or queued behind) the blocking hook.
    let probe_elapsed = spawn_health_probe().await;
    assert!(
        probe_elapsed <= PROBE_BOUND,
        "the health-shaped probe answered in {probe_elapsed:?}; the runtime \
         starved under concurrent blocking-hook turns (bound {PROBE_BOUND:?})"
    );

    // Turns not blocked by the budget still complete (fail-open or served):
    // no turn may hang because another turn's hook blocked.
    let mut modified = 0;
    for turn in turns {
        let result = tokio::time::timeout(Duration::from_secs(10), turn)
            .await
            .expect("every turn completes")
            .expect("the turn task does not panic");
        match result {
            HookResult::Continue(prompt) => {
                assert!(
                    prompt.starts_with("turn-"),
                    "the turn prompt passes through: {prompt}"
                );
                if prompt.ends_with('!') {
                    modified += 1;
                }
            }
            HookResult::Cancel(reason) => {
                panic!("the blocking hook must not cancel turns: {reason}");
            }
        }
    }

    // The guard is not vacuous: the hook RAN (the dispatch happened) and at
    // least the first turn — which takes the uncontended mutex — kept its
    // modification. A regression that silently drops prompt-hook execution
    // fails here too.
    let ran = invocations.load(Ordering::SeqCst);
    assert!(ran >= 1, "the blocking hook never ran (vacuous guard)");
    assert!(
        modified >= 1,
        "no turn kept the hook's modification ({ran} invocations, 0 served)"
    );
}

/// The negative control: the raw shape (blocking work executed inline on the
/// workers, what the pre-fix runner did with every handler) must starve the
/// probe. This proves the positive test can detect the class it guards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_blocking_work_on_workers_starves_the_probe() {
    let gate = Arc::new(Mutex::new(()));

    // The pre-fix dispatch shape, reproduced without hook machinery: plain
    // tasks whose first poll blocks the worker inside a std mutex hold.
    let mut turns = Vec::new();
    for _ in 0..TURNS {
        let gate = Arc::clone(&gate);
        turns.push(tokio::spawn(async move {
            let _guard = gate.lock().unwrap_or_else(|p| p.into_inner());
            std::thread::sleep(HOLD);
        }));
    }

    let probe_elapsed = spawn_health_probe().await;
    assert!(
        probe_elapsed > PROBE_BOUND,
        "expected the raw blocking-on-a-worker shape to starve the probe, \
         but it answered in {probe_elapsed:?} — the harness no longer sees \
         the class and the positive guard proves nothing"
    );

    // Drain the blocked turns so the test runtime shuts down cleanly.
    for turn in turns {
        let _ = tokio::time::timeout(Duration::from_secs(10), turn).await;
    }
}

// ── The V46 families: the bounded off-worker dispatch covers EVERY family ──
//
// The v45 review's A1 residue was that only the prompt-build family ran
// off-worker; the V46 lane extends the same dispatch to the void and
// modifying families. These two guards pin the CLASS for those families
// with the same physics: a handler that blocks inside its async fn must
// never park a worker, so an independent lightweight probe keeps answering
// and the turns (or fires) complete.

/// A void-family hook whose `on_heartbeat_tick` blocks the poll that runs
/// it: the exact pre-fix shape, in a void family.
struct BlockingVoidHook {
    gate: Arc<Mutex<()>>,
}

#[async_trait]
impl HookHandler for BlockingVoidHook {
    fn name(&self) -> &str {
        "blocking-void-test-hook"
    }

    async fn on_heartbeat_tick(&self) {
        let _guard = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        std::thread::sleep(HOLD);
    }
}

/// A modifying-family hook whose `before_tool_call` blocks the poll that
/// runs it: the exact pre-fix shape, in a modifying family.
struct BlockingModifyingHook {
    gate: Arc<Mutex<()>>,
}

#[async_trait]
impl HookHandler for BlockingModifyingHook {
    fn name(&self) -> &str {
        "blocking-modifying-test-hook"
    }

    async fn before_tool_call(
        &self,
        name: String,
        args: serde_json::Value,
    ) -> HookResult<(String, serde_json::Value)> {
        let _guard = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        std::thread::sleep(HOLD);
        HookResult::Continue((name, args))
    }
}

/// The void-family positive guard: concurrent `fire_heartbeat_tick` dispatches
/// run the blocking hook through the REAL runner while the probe answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocking_void_hook_does_not_starve_the_runtime() {
    let runner = Arc::new({
        let mut r = HookRunner::new();
        r.register(Box::new(BlockingVoidHook {
            gate: Arc::new(Mutex::new(())),
        }));
        r
    });

    let mut fires = Vec::new();
    for _ in 0..TURNS {
        let runner = Arc::clone(&runner);
        fires.push(tokio::spawn(
            async move { runner.fire_heartbeat_tick().await },
        ));
    }

    let probe_elapsed = spawn_health_probe().await;
    assert!(
        probe_elapsed <= PROBE_BOUND,
        "the health-shaped probe answered in {probe_elapsed:?}; the runtime \
         starved under concurrent blocking VOID-hook fires (bound {PROBE_BOUND:?})"
    );

    for fire in fires {
        tokio::time::timeout(Duration::from_secs(10), fire)
            .await
            .expect("every void fire completes")
            .expect("the fire task does not panic");
    }
}

/// The modifying-family positive guard: concurrent `before_tool_call`
/// dispatches run the blocking hook through the REAL runner while the probe
/// answers, and the calls complete (fail-open past the budget is the
/// documented posture; the runtime may not starve).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocking_modifying_hook_does_not_starve_the_runtime() {
    let runner = Arc::new({
        let mut r = HookRunner::new();
        r.register(Box::new(BlockingModifyingHook {
            gate: Arc::new(Mutex::new(())),
        }));
        r
    });

    let mut calls = Vec::new();
    for i in 0..TURNS {
        let runner = Arc::clone(&runner);
        calls.push(tokio::spawn(async move {
            runner
                .run_before_tool_call(format!("tool-{i}"), serde_json::json!({}))
                .await
        }));
    }

    let probe_elapsed = spawn_health_probe().await;
    assert!(
        probe_elapsed <= PROBE_BOUND,
        "the health-shaped probe answered in {probe_elapsed:?}; the runtime \
         starved under concurrent blocking MODIFYING-hook calls (bound {PROBE_BOUND:?})"
    );

    for call in calls {
        let result = tokio::time::timeout(Duration::from_secs(10), call)
            .await
            .expect("every modifying call completes")
            .expect("the call task does not panic");
        match result {
            HookResult::Continue((name, _)) => {
                assert!(name.starts_with("tool-"), "the call passes through: {name}");
            }
            HookResult::Cancel(reason) => {
                panic!("the blocking hook must not cancel calls: {reason}");
            }
        }
    }
}
