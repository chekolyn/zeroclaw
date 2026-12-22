//! The process-shared SOP engine slot.
//!
//! The daemon generation builds ONE engine (src/main.rs, per reload
//! generation) and shares it with the RPC/gateway surfaces. The per-turn
//! agent paths (`run_inner` / `process_message_inner`) used to build their
//! OWN engine per invocation — a sqlite open, a whole-corpus walk + parse,
//! and a full runs rehydrate, synchronously on the async worker, per turn
//! (the swarm-hotpath audit's F1: p50 8.56 ms measured on a 12-SOP corpus,
//! max 12.9 ms — admitted at src/main.rs's restore-drive comment, which
//! already called the per-turn shape out by name). This slot hands those
//! paths the generation's engine when one exists; a caller with no daemon
//! generation (CLI one-shot, tests) still builds its own, unchanged.
//!
//! Generation handover: a reload builds a new engine and publishes it here;
//! a turn that cloned the previous Arc keeps driving the old engine to its
//! end (the store is the shared truth, and the driver supervisor drains
//! across generations), so the swap needs no coordination beyond the
//! publish.

use std::sync::{Arc, Mutex, RwLock};

use super::engine::SopEngine;

type SharedEngine = Arc<Mutex<SopEngine>>;

static SHARED_ENGINE: RwLock<Option<SharedEngine>> = RwLock::new(None);

/// Publish (or replace, on a reload generation) the process-shared engine.
pub fn publish_shared_engine(engine: SharedEngine) {
    let mut slot = SHARED_ENGINE
        .write()
        .unwrap_or_else(|error| error.into_inner());
    *slot = Some(engine);
}

/// The shared engine, if a daemon generation published one.
#[must_use]
pub fn shared_engine() -> Option<SharedEngine> {
    SHARED_ENGINE
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// Clear the slot (tests only): a published engine must not leak into a
/// parallel test's turn path.
#[cfg(test)]
pub(crate) fn clear_shared_engine_for_test() {
    *SHARED_ENGINE
        .write()
        .unwrap_or_else(|error| error.into_inner()) = None;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The slot is process-global; the two tests below publish into it and
    /// assert on what a read returns, so they serialize on one lock — cargo
    /// runs a crate's tests on parallel threads.
    static SLOT_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn publish_then_read_returns_the_published_engine() {
        let _guard = SLOT_TEST_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let engine = Arc::new(Mutex::new(SopEngine::new(
            zeroclaw_config::schema::SopConfig::default(),
        )));
        let ptr = Arc::as_ptr(&engine);
        publish_shared_engine(Arc::clone(&engine));
        let read = shared_engine().expect("the published engine must be readable");
        assert_eq!(Arc::as_ptr(&read), ptr, "the slot hands back the same Arc");
        clear_shared_engine_for_test();
    }

    #[test]
    fn publish_replaces_the_previous_generation() {
        let _guard = SLOT_TEST_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let first = Arc::new(Mutex::new(SopEngine::new(
            zeroclaw_config::schema::SopConfig::default(),
        )));
        let second = Arc::new(Mutex::new(SopEngine::new(
            zeroclaw_config::schema::SopConfig::default(),
        )));
        publish_shared_engine(Arc::clone(&first));
        publish_shared_engine(Arc::clone(&second));
        let read = shared_engine().expect("the slot must hold an engine after the swap");
        assert_eq!(
            Arc::as_ptr(&read),
            Arc::as_ptr(&second),
            "a reload generation replaces the published engine"
        );
        clear_shared_engine_for_test();
    }
}
