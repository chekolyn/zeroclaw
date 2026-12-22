#!/usr/bin/env bash
set -euo pipefail

# Self-test for the hotpath blocking-lock gate: the pre-#67 incident shape
# must be flagged, the benign shapes must pass, and the live turn-path trees
# at the current tip must be clean (or exactly on the reviewed allowlist).

root_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
gate="${root_dir}/scripts/ci/hotpath_blocking_lock_gate.py"
fixture_dir="$(mktemp -d)"
trap 'rm -rf "$fixture_dir"' EXIT

expect_fail() {
  local message="$1"
  shift
  local rc=0
  python3 "$gate" "$@" >/dev/null 2>&1 || rc=$?
  if [ "$rc" -ne 1 ]; then
    echo "expected the gate to fail with exit 1 (got $rc; 2 = the gate itself is broken): $message" >&2
    exit 1
  fi
}

expect_pass() {
  local message="$1"
  shift
  if ! python3 "$gate" "$@" >/dev/null 2>&1; then
    echo "expected the gate to pass: $message" >&2
    exit 1
  fi
}

# ── Positive: the pre-#67 shape — a process-global std Mutex guard alive
# across a recursive walk call in the same function body. The exact shape of
# the v43 stall (rules.rs at cbb3b6c5fa: the discovery lock held across
# `walk_floor`).
cat > "$fixture_dir/incident_shape.rs" <<'EOF'
fn discover_floor_cached_with_ttl(floor: &Path) -> Vec<PathBuf> {
    let mut guard = discovery_cache().lock().unwrap_or_else(|p| p.into_inner());
    let cache = guard.get_or_insert_with(HashMap::new);
    let (roots, markers, agents_md) = walk_floor(floor, MAX_ROOT_SCAN_DEPTH);
    cache.insert(floor.to_path_buf(), roots.clone());
    roots
}
EOF
expect_fail "the incident shape (guard alive across the walk)" "$fixture_dir/incident_shape.rs"

# ── Positive: a guard alive across std::fs work and across a thread sleep.
cat > "$fixture_dir/fs_shape.rs" <<'EOF'
fn sweep(root: &Path) -> usize {
    let guard = QUEUE.lock().unwrap();
    let count = std::fs::read_dir(root).map(|e| e.count()).unwrap_or(0);
    std::thread::sleep(std::time::Duration::from_millis(1));
    count + guard.len()
}
EOF
expect_fail "guard alive across std::fs::read_dir + thread::sleep" "$fixture_dir/fs_shape.rs"

# ── Negative: the guard's block ends before the blocking work starts.
cat > "$fixture_dir/scoped_shape.rs" <<'EOF'
fn read_manifest(path: &Path) -> Vec<String> {
    let lines = {
        let guard = QUEUE.lock().unwrap();
        guard.keys().cloned().collect::<Vec<_>>()
    };
    let text = std::fs::read_to_string(path).unwrap_or_default();
    text.lines().map(str::to_string).collect()
}
EOF
expect_pass "the guard's block closes before the fs call" "$fixture_dir/scoped_shape.rs"

# ── Negative: an explicit drop ends the guard's liveness.
cat > "$fixture_dir/dropped_shape.rs" <<'EOF'
fn flush(path: &Path) {
    let guard = QUEUE.lock().unwrap();
    let snapshot = guard.clone();
    drop(guard);
    std::fs::write(path, snapshot).ok();
}
EOF
expect_pass "the guard is explicitly dropped before the fs call" "$fixture_dir/dropped_shape.rs"

# ── Negative: test code may block freely (#[cfg(test)] mod + #[test] fns).
cat > "$fixture_dir/tests_shape.rs" <<'EOF'
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn walk_under_lock_in_tests_is_fine() {
        let guard = QUEUE.lock().unwrap();
        let _ = walk_floor(Path::new("/"), 16);
        assert!(!guard.is_empty());
    }
}
EOF
expect_pass "test modules are out of scope" "$fixture_dir/tests_shape.rs"

# ── Negative: a zero-arg call that is not a lock, and unlisted helpers, are
# not blocking signatures (the honest false-negative boundary).
cat > "$fixture_dir/quiet_shape.rs" <<'EOF'
fn read_cached(path: &Path) -> String {
    let guard = QUEUE.lock().unwrap();
    guard.get(path).cloned().unwrap_or_default()
}
EOF
expect_pass "a plain lock-and-read function is clean" "$fixture_dir/quiet_shape.rs"

# ── Positive (the transitive pass): a guard alive across a receiver method
# whose own body does the blocking fs work — the SOP start-phase shape
# (dispatch.rs's start critical section calling engine persist methods).
cat > "$fixture_dir/transitive_callee.rs" <<'EOF'
pub struct Engine {
    path: std::path::PathBuf,
    step: u32,
}

impl Engine {
    pub fn start_run_with_mode(&mut self, mode: u32) {
        self.step = mode;
        let _ = std::fs::write(&self.path, "state");
    }
}
EOF
cat > "$fixture_dir/transitive_caller.rs" <<'EOF'
fn dispatch_start(engine: &std::sync::Mutex<Engine>) {
    let mut eng = engine.lock().unwrap();
    eng.start_run_with_mode(7);
}
EOF
expect_fail "guard alive across a receiver callee whose body writes fs" \
    "$fixture_dir/transitive_callee.rs" "$fixture_dir/transitive_caller.rs"

# ── Negative: the same shape with the callee carrying a documented contract
# name (ALLOWLISTED_BLOCKING_CALLEES) is exempt — the reason prints on every
# run and any OTHER blocking callee still flags.
cat > "$fixture_dir/exempted_callee.rs" <<'EOF'
pub struct Engine {
    path: std::path::PathBuf,
    step: u32,
}

impl Engine {
    pub fn persist_deterministic_state(&mut self, mode: u32) {
        self.step = mode;
        let _ = std::fs::write(&self.path, "state");
    }
}
EOF
cat > "$fixture_dir/exempted_caller.rs" <<'EOF'
fn dispatch_start(engine: &std::sync::Mutex<Engine>) {
    let mut eng = engine.lock().unwrap();
    eng.persist_deterministic_state(7);
}
EOF
expect_pass "an exempted-contract callee passes (the reason prints)" \
    "$fixture_dir/exempted_callee.rs" "$fixture_dir/exempted_caller.rs"

# ── Negative: a receiver callee that does not reach blocking work stays
# clean under the transitive pass.
cat > "$fixture_dir/benign_callee.rs" <<'EOF'
pub struct Engine {
    step: u32,
}

impl Engine {
    pub fn get_run(&self, id: u32) -> u32 {
        self.step + id
    }
}
EOF
cat > "$fixture_dir/benign_caller.rs" <<'EOF'
fn dispatch_start(engine: &std::sync::Mutex<Engine>) {
    let eng = engine.lock().unwrap();
    let _ = eng.get_run(3);
}
EOF
expect_pass "a guard across a benign receiver callee is clean" \
    "$fixture_dir/benign_callee.rs" "$fixture_dir/benign_caller.rs"

# ── The live trees: the turn-path modules at the current tip must be clean
# (or exactly on the reviewed allowlist). This is the real gate run — the
# list mirrors DEFAULT_SCAN_ROOTS; keep the two in sync (the audit-#2 5a
# fix added cron; tools was already missing here).
expect_pass "the turn-path trees at the current tip" \
    crates/zeroclaw-runtime/src/hooks \
    crates/zeroclaw-runtime/src/agent \
    crates/zeroclaw-runtime/src/tools \
    crates/zeroclaw-memory/src \
    crates/zeroclaw-gateway/src \
    crates/zeroclaw-infra/src/fsnapshot.rs \
    crates/zeroclaw-runtime/src/sop \
    crates/zeroclaw-channels/src/orchestrator \
    crates/zeroclaw-runtime/src/cron

echo "hotpath_blocking_lock_gate.test.sh: all fixtures behaved as declared"
