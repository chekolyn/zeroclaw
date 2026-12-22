#!/usr/bin/env python3
"""Hotpath blocking-lock gate: a process-global lock guard must never be alive
across blocking filesystem work or a std thread sleep in the turn-path code.

The incident class this gate freezes (the v43 gateway pre-recall stall, the
V44-RULES-DISCOVERY-SWR lineage row): a hook or hot-path function took a
process-global `std::sync::Mutex`/`RwLock` (or parking_lot equivalent) and,
while the guard was still alive, ran slow blocking filesystem work
(`walk_floor`'s depth-16 whole-workspace walk) — synchronously, on a tokio
worker. One worker burned a core; every concurrent turn parked on the mutex;
health/readyz stopped answering.

What the gate flags: a lock-guard binding (`.lock()`, zero-arg `.read()` /
`.write()`) whose binding is still live — from its `let` (or `if let`) to the
end of its enclosing block, ignoring an explicit `drop(<guard>)` — anywhere in
the same function body that calls blocking filesystem work
(`std::fs::*`, `read_dir`, `canonicalize`, `File::open`, the recursive walk
helpers) or `std::thread::sleep`.

The transitive-callee pass (added by the V47 swarm-hotpath lane): a lock
guard is also flagged when its live window calls a function that itself
reaches a blocking call through same-crate callees — the shape the SOP start
phase carries (dispatch.rs's start critical section holds the shared
`Arc<std::sync::Mutex<SopEngine>>` guard while `start_run_*`/`persist_*`
engine callees write the state file). Resolution is name-based over the
scanned roots: the gate builds every function's call set, seeds the set that
directly match a blocking signature, and closes it transitively. Same-name
functions in other modules can therefore produce a flagged site whose real
callee does not block — such a site is allowlisted with its reason, like the
pre-existing sites.

What it cannot see (the honest false-negative boundary): blocking work hiding
behind a name that is not itself a function call expression in the window,
cross-crate callee bodies whose names are not defined in the scanned roots,
and blocking work on a thread the guard's own
spawned (that is the FIX shape, and it flags nothing — the guard is not held
on the spawning side's function body... unless the spawn is not in the list,
which is why `spawn_blocking`/thread spawns are not blocking-work signatures).
The allowlist exists for pre-existing benign sites; every entry carries a
one-line reason and the count is printed on every run.

Usage: `python3 scripts/ci/hotpath_blocking_lock_gate.py [paths...]`
With no arguments the gate scans the turn-path module trees. Exits 1 on any
unallowlisted site; exit 2 on a usage/environment error.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent.parent

# The turn-path module trees, scoped by the lane brief. Keep this list short;
# additions are reviewed via the diff on this script.
DEFAULT_SCAN_ROOTS = [
    "crates/zeroclaw-runtime/src/hooks",
    "crates/zeroclaw-runtime/src/agent",
    "crates/zeroclaw-runtime/src/tools",
    "crates/zeroclaw-memory/src",
    "crates/zeroclaw-gateway/src",
    # The watched-snapshot module (the V46 hotpath lane): its worker
    # thread drives the consumers' rebuilds — a lock guard alive across
    # the consumers' filesystem work here would be the same stall class
    # one layer down.
    "crates/zeroclaw-infra/src/fsnapshot.rs",
    # The SOP/swarm hotpath (the V47 swarm-hotpath lane): the shared
    # Arc<std::sync::Mutex<SopEngine>> serializes every SOP surface
    # (gateway API/WS/MQTT dispatch/webhook triggers/cron), so a guard
    # alive across blocking fs work here stalls every SOP surface at
    # once — the same class the sop engine's own persist paths carry.
    "crates/zeroclaw-runtime/src/sop",
    # The channels orchestrator drives MQTT dispatch into the same
    # shared engine; a guard-across-fs here is the same stall class on
    # the MQTT bus path.
    "crates/zeroclaw-channels/src/orchestrator",
    # The cron scheduler (audit #2 §5): the scheduler's poll loop takes
    # locks around blocking sqlite reads (due_jobs per poll,
    # scheduler.rs -> cron/store.rs) on its own worker — the same stall
    # class one layer the gate did not scan. The gate flags lock-across-
    # fs/sleep, not blocking-sqlite-on-worker, so this root closes the
    # scan-coverage gap for the fs/sleep shapes in the cron tree.
    "crates/zeroclaw-runtime/src/cron",
]

# Zero-argument lock-acquisition calls whose guard binding is tracked. A
# zero-arg `.read()`/`.write()` in Rust is a RwLock lock; the buffered-reader
# `read`/`write` take arguments and do not match.
LOCK_CALLS = ("lock", "read", "write")

# Blocking-work signatures: filesystem syscalls that can take unbounded time
# on a large tree, the recursive walk helpers, and the std thread sleep.
BLOCKING_CALLS = (
    "std::fs::",
    ".read_dir(",
    ".canonicalize(",
    ".symlink_metadata(",
    "File::open(",
    "mtime_secs(",
    "body_cache_stamp(",
    "walk_floor(",
    "walk_floor_bounded(",
    "walk_and_publish(",
    "discover_floor_blocking(",
    "std::thread::sleep(",
)

# Lock-guard bindings whose site is pre-existing and reviewed-benign, one
# line each. Keyed by "<repo-relative path>::<function name>". Keep short.
ALLOWLIST: dict[str, str] = {
    # Single-flight PREPARATION mutex whose purpose is to serialize this
    # one-time storage init; bounded mkdir/stat calls on explicit paths.
    "crates/zeroclaw-memory/src/sqlite_permissions.rs::prepare_sqlite_storage":
        "single-flight storage preparation; bounded mkdir/stat on explicit paths",
    "crates/zeroclaw-memory/src/sqlite_permissions.rs::prepare_existing_sqlite_storage":
        "single-flight storage admission; bounded stat/canonicalize on explicit paths",
    # The config read guard is held while reading small, explicit cert files
    # during enrollment (bounded reads, no walk, not the per-turn path).
    "crates/zeroclaw-gateway/src/api_oidc_enroll.rs::handle_certificate":
        "config guard across bounded explicit-file cert reads (enrollment, not the turn path)",
}

# SOP engine state-file operations whose blocking shape is the documented
# contract, exempted BY CALLEE NAME from the transitive pass (one reason each
# instead of one entry per call site). The checkpoint write's synchronous
# error propagation is test-pinned
# (engine.rs checkpoint_state_file_failure_keeps_run_executing_and_claim_renewed),
# the park snapshot's presence is asserted synchronously by the park tests,
# and the store — not the file — is the durability gate; each op is one
# bounded small write/unlink/read measured p50 sub-millisecond in the
# swarm-hotpath audit. A NEW blocking-reaching callee is not exempted: any
# other chain still flags.
ALLOWLISTED_BLOCKING_CALLEES: dict[str, str] = {
    "persist_deterministic_state":
        "the deterministic park snapshot's synchronous write is the checkpoint error contract (test-pinned); one bounded write, the store is the durability gate",
    "remove_deterministic_state_file":
        "best-effort single unlink of a terminal run's snapshot; missing-file tolerated; one bounded dirent op",
    "load_deterministic_state":
        "the state-file read has no production caller (test-only resume artifact); one bounded read",
}


def strip_comments_and_strings(source: str) -> str:
    """Blank out comments and string/char literal contents, preserving every
    byte offset (newlines, braces, and identifiers outside them stay put)."""
    out = []
    i, n = 0, len(source)
    while i < n:
        ch = source[i]
        nxt = source[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            j = source.find("\n", i)
            j = n if j == -1 else j
            out.append(" " * (j - i))
            i = j
        elif ch == "/" and nxt == "*":
            depth, j = 1, i + 2
            while j < n and depth:
                if source.startswith("/*", j):
                    depth += 1
                    j += 2
                elif source.startswith("*/", j):
                    depth -= 1
                    j += 2
                else:
                    j += 1
            out.append(" " * (j - i))
            i = j
        elif ch == '"':
            j, chunk = i + 1, ['"']
            while j < n:
                if source[j] == "\\":
                    chunk.append(source[j : j + 2])
                    j += 2
                    continue
                if source[j] == '"':
                    chunk.append('"')
                    j += 1
                    break
                chunk.append("\n" if source[j] == "\n" else " ")
                j += 1
            out.append("".join(chunk))
            i = j
        elif ch == "r" and nxt in ('"', "#"):
            hashes = 0
            k = i + 1
            while k < n and source[k] == "#":
                hashes += 1
                k += 1
            if k < n and source[k] == '"':
                closer = '"' + "#" * hashes
                j = source.find(closer, k + 1)
                j = n if j == -1 else j + len(closer)
                out.append(" " * (j - i))
                i = j
            else:
                out.append(ch)
                i += 1
        elif ch == "'":
            # A char literal, a lifetime, or a closure-lifetime generic.
            if nxt == "\\":
                j = source.find("'", i + 2)
                j = n if j == -1 else j + 1
                out.append(" " * (j - i))
                i = j
            elif i + 2 < n and source[i + 2] == "'":
                out.append("   ")
                i += 3
            else:
                out.append(ch)  # a lifetime like 'a — keep it
                i += 1
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def brace_matches(clean: str) -> dict[int, int]:
    """Every open brace's matching close brace, in one pass."""
    matches: dict[int, int] = {}
    stack: list[int] = []
    for i, ch in enumerate(clean):
        if ch == "{":
            stack.append(i)
        elif ch == "}" and stack:
            matches[stack.pop()] = i
    return matches


def function_bodies(clean: str) -> list[tuple[int, int, str]]:
    """Every `fn name(..) .. { .. }` region as (open_brace, close_brace, name),
    innermost regions listed after their parents (so a call site can resolve
    to the innermost enclosing function)."""
    bodies = []
    for m in re.finditer(r"\bfn\s+([a-zA-Z_][a-zA-Z0-9_]*)", clean):
        open_brace = clean.find("{", m.end())
        if open_brace == -1:
            continue
        depth, j = 1, open_brace + 1
        while j < len(clean) and depth:
            if clean[j] == "{":
                depth += 1
            elif clean[j] == "}":
                depth -= 1
            j += 1
        if depth == 0:
            bodies.append((open_brace, j - 1, m.group(1)))
    # Innermost first: sort by (open, -close) so a nested fn precedes its parent.
    bodies.sort(key=lambda b: (b[0], -b[1]))
    return bodies


def innermost_fn(bodies: list[tuple[int, int, str]], offset: int) -> tuple[int, int, str] | None:
    for open_brace, close_brace, name in bodies:
        if open_brace <= offset <= close_brace:
            return (open_brace, close_brace, name)
    return None


def skip_test_regions(clean: str, matches: dict[int, int]) -> tuple[list[tuple[int, int]], set[int]]:
    """Regions to ignore: `#[cfg(test)] mod tests {..}` bodies, every
    `#[test]`-annotated function body, and every `#[cfg(test)]`-annotated
    function body. Returns (regions, fn-open offsets)."""
    regions: list[tuple[int, int]] = []
    for m in re.finditer(r"#\[cfg\(test\)\]\s*mod\s+[a-zA-Z_][a-zA-Z0-9_]*", clean):
        open_brace = clean.find("{", m.end())
        if open_brace == -1:
            continue
        regions.append((open_brace, matches.get(open_brace, len(clean) - 1)))
    for m in re.finditer(
        r"#\[cfg\(test\)\]\s*(?:pub(?:\(crate\))?\s+)?fn\s", clean
    ):
        open_brace = clean.find("{", m.end())
        if open_brace == -1:
            continue
        regions.append((open_brace, matches.get(open_brace, len(clean) - 1)))
    for m in re.finditer(r"#\[(?:tokio::)?test\]", clean):
        fn_m = re.search(r"\bfn\s+[a-zA-Z_][a-zA-Z0-9_]*", clean[m.end() : m.end() + 200])
        if not fn_m:
            continue
        open_brace = clean.find("{", m.end() + fn_m.end())
        if open_brace == -1:
            continue
        regions.append((open_brace, matches.get(open_brace, len(clean) - 1)))
    return regions


def line_of(source: str, offset: int) -> int:
    return source.count("\n", 0, offset) + 1


# Files that are test modules by convention (included behind #[cfg(test)] by
# their parent) never gate — test code may block freely.
TEST_FILE_SUFFIXES = ("_tests.rs", "_test.rs")

# A call-expression shape: `name(` — macro invocations (`name!(`) do not match.
CALL_EXPRESSION = re.compile(r"\b([a-zA-Z_][a-zA-Z0-9_]*)\s*\(")

# The roots whose function definitions form the transitive-callee universe.
# The transitive pass exists to freeze the SOP/swarm stall class (the shared
# `Arc<std::sync::Mutex<SopEngine>>` held across engine callees that write
# state files); a whole-tree universe drowns the signal in ubiquitous
# std/collection method names, so the closure is computed over the class's
# home trees only, and a guard window anywhere in the scanned roots is
# checked against it.
CALLEE_SCAN_ROOTS = [
    "crates/zeroclaw-runtime/src/sop/engine.rs",
    "crates/zeroclaw-runtime/src/sop/dispatch.rs",
    "crates/zeroclaw-runtime/src/sop/executor.rs",
    "crates/zeroclaw-runtime/src/sop/store",
    "crates/zeroclaw-runtime/src/sop/restore_drive.rs",
    "crates/zeroclaw-runtime/src/sop/audit.rs",
    "crates/zeroclaw-runtime/src/sop/approval",
    "crates/zeroclaw-runtime/src/sop/procedural_memory.rs",
]

# Ubiquitous method names excluded from the call graph's edges. A blocking
# function carrying one of these names is invisible to the transitive pass
# (the documented boundary); the direct per-function check still sees its own
# body everywhere.
UBIQUITOUS_CALLEE_NAMES = frozenset(
    {
        "get", "get_mut", "insert", "remove", "clone", "iter", "iter_mut",
        "len", "is_empty", "entry", "push", "pop", "count", "into_inner",
        "unwrap", "expect", "ok", "err", "as_str", "to_string", "to_owned",
        "from", "new", "default", "lock", "read", "write", "contains_key",
        "keys", "values", "drain", "retain", "extend", "map", "filter",
        "fold", "sum", "min", "max", "last", "first", "next", "collect",
        "join", "split", "trim", "chars", "bytes", "index", "par_iter",
        "take", "replace", "swap", "dedup", "sort", "reverse", "clear",
        "with_capacity", "capacity", "reserve", "shrink_to_fit", "as_ref",
        "as_mut", "borrow", "borrow_mut", "upgrade", "downgrade", "poll",
        # The std iterator/option/result vocabulary whose names collide with
        # function definitions somewhere in any large tree; an edge through
        # one of them poisons innocent functions into the reach set.
        "find", "and_then", "or_else", "map_err", "filter_map", "cloned",
        "copied", "as_deref", "as_slice", "as_bytes", "is_ok", "is_err",
        "is_some", "is_none", "contains", "starts_with", "ends_with",
        "parse", "to_vec", "from_str", "sort_by", "sort_by_key", "rev",
        "enumerate", "zip", "chain", "then", "then_some", "rfind",
        "position", "any", "all", "inspect", "for_each", "flat_map",
        "unwrap_or", "unwrap_or_else", "unwrap_or_default", "ok_or",
        "ok_or_else", "to_owned", "as_mut_slice", "split_once", "rsplit",
        "splitn", "matches", "trim_start", "trim_end", "to_lowercase",
        "to_uppercase", "display", "to_string_lossy", "into_string",
        "into_owned", "repeat", "pow", "sqrt", "checked_add", "saturating_sub",
    }
)


def collect_function_graph(path: Path) -> list[tuple[str, set[str], bool]]:
    """One entry per non-test function: (name, called names, directly blocking).

    The call set is every call-expression identifier in the body; the blocking
    flag is a direct blocking-signature match in the body. Test-region
    functions are excluded — test code may block freely and must not poison
    the reach set with calls production code never makes.
    """
    raw = path.read_text(encoding="utf-8", errors="replace")
    if raw.lstrip().startswith("#![cfg(test)]"):
        return []
    clean = strip_comments_and_strings(raw)
    matches = brace_matches(clean)
    skips = skip_test_regions(clean, matches)
    bodies = function_bodies(clean)
    out: list[tuple[str, set[str], bool]] = []
    for open_brace, close_brace, name in bodies:
        if any(a <= open_brace <= b for a, b in skips):
            continue
        body = clean[open_brace:close_brace]
        calls = {m.group(1) for m in CALL_EXPRESSION.finditer(body)}
        blocking = any(call in body for call in BLOCKING_CALLS)
        out.append((name, calls, blocking))
    return out


def scan_file(
    path: Path,
    repo_root: Path,
    blocking_reach: frozenset[str] = frozenset(),
) -> list[tuple[str, str, str]]:
    """Return (function name, reason, line) findings for one file."""
    raw = path.read_text(encoding="utf-8", errors="replace")
    if raw.lstrip().startswith("#![cfg(test)]"):
        return []
    clean = strip_comments_and_strings(raw)
    matches = brace_matches(clean)
    skips = skip_test_regions(clean, matches)
    bodies = function_bodies(clean)
    findings: list[tuple[str, str, str]] = []
    seen_site: set[tuple[str, str]] = set()

    # Lock-guard bindings: `let name = ... .lock()...` and `if let ... = x.lock()`.
    binding_re = re.compile(
        r"(?:let\s+(?:mut\s+)?([a-zA-Z_][a-zA-Z0-9_]*)"
        r"|(?:if|while)\s+let\s+(?:Ok|Err|Some|None)\((?:mut\s+)?([a-zA-Z_][a-zA-Z0-9_]*)\))"
        r"\s*(?::[^={;]+)?=\s*([^;{]*)",
    )
    for m in binding_re.finditer(clean):
        name = m.group(1) or m.group(2)
        rhs = m.group(3)
        lock_pos = None
        for call in LOCK_CALLS:
            pos = rhs.find(f".{call}()")
            if pos != -1 and (lock_pos is None or pos < lock_pos):
                lock_pos = pos
        if lock_pos is None:
            continue
        fn_region = innermost_fn(bodies, m.start())
        if fn_region is None:
            continue
        fn_open, fn_close, fn_name = fn_region
        if any(a <= m.start() <= b for a, b in skips):
            continue
        # Guard liveness: from this binding to the end of its innermost
        # enclosing BLOCK (conservative — NLL may drop earlier; an early
        # `drop(<guard>)` is honoured), minus nothing else. A guard whose
        # block closes before the blocking call is not flagged.
        enclosing = None
        for open_brace, close_brace in sorted(matches.items()):
            if open_brace > m.start():
                break
            if close_brace > m.start():
                enclosing = open_brace
        guard_end = matches.get(enclosing, fn_close) if enclosing is not None else fn_close
        if guard_end > fn_close:
            guard_end = fn_close
        dropped = re.search(rf"drop\(\s*{re.escape(name)}\s*\)", clean[m.end() : guard_end])
        if dropped:
            guard_end = m.end() + dropped.start()
        window = clean[m.end() : guard_end]
        hit = None
        for call in BLOCKING_CALLS:
            pos = window.find(call)
            if pos != -1:
                hit = (call, m.end() + pos, "direct")
                break
        if hit is None and blocking_reach:
            # Receiver-scoped callee matching: the shared-holder shape is the
            # guard variable's own method call reaching blocking work inside
            # the callee (`eng.start_run_with_mode(...)` under the engine
            # guard). Calls on OTHER receivers (`conn.execute(...)`,
            # `tx.send(...)`) are different holders of different locks and
            # stay out of this pass.
            receiver_re = re.compile(
                rf"(?<![\w.]){re.escape(name)}\s*\.\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*\("
            )
            best: tuple[str, int] | None = None
            for callee_m in receiver_re.finditer(window):
                method = callee_m.group(1)
                if method in UBIQUITOUS_CALLEE_NAMES or method not in blocking_reach:
                    continue
                if method in ALLOWLISTED_BLOCKING_CALLEES:
                    continue  # the documented contract; the reason prints on every run
                candidate = (method, callee_m.start(), "callee")
                if best is None or candidate[1] < best[1]:
                    best = candidate
            if best is not None:
                hit = best
        if hit is not None:
            call, hit_offset, kind = hit
            line = line_of(raw, hit_offset)
            site = (fn_name, name)
            if site not in seen_site:
                seen_site.add(site)
                reason = (
                    f"lock guard `{name}` alive across blocking call `{call.strip('(')}`"
                    if kind == "direct"
                    else f"lock guard `{name}` alive across blocking-reaching callee `{call}()`"
                )
                findings.append((fn_name, reason, str(line)))
    return findings


def collect_reach(root_paths: list[Path]) -> tuple[frozenset[str], int]:
    """The transitive blocking-reach set over the callee roots' functions.

    Seeds: functions whose own body directly matches a blocking signature.
    Closure: a function joins the set when it calls a member (ubiquitous
    method names excluded from the edges). Name-based over `CALLEE_SCAN_ROOTS`
    plus any explicitly passed files (the self-test's fixtures), so a fixture
    pair can exercise the transitive shape; a same-named function in an
    unscanned module is invisible to it (the documented boundary).
    """
    callee_roots = []
    for root in CALLEE_SCAN_ROOTS:
        p = Path(root)
        if not p.is_absolute():
            p = REPO_ROOT / root
        if p.exists():
            callee_roots.append(p)
    callee_roots.extend(p for p in root_paths if p.is_file())
    universe: dict[str, set[str]] = {}
    callers: dict[str, set[str]] = {}
    seeds: set[str] = set()
    for root in callee_roots:
        files = sorted(root.rglob("*.rs")) if root.is_dir() else [root]
        for path in files:
            if path.name.endswith(TEST_FILE_SUFFIXES):
                continue
            try:
                for name, calls, blocking in collect_function_graph(path):
                    calls.difference_update(UBIQUITOUS_CALLEE_NAMES)
                    universe.setdefault(name, set()).update(calls)
                    for callee in calls:
                        callers.setdefault(callee, set()).add(name)
                    if blocking:
                        seeds.add(name)
            except OSError:
                continue  # the scan pass reports unreadable files itself
    # The shared-holder shape flows UP the call graph: a guard window calling
    # a function that transitively CALLS a blocking seed is the stall shape,
    # so the closure walks callers-of-seeds, not callees-of-seeds. Seeds that
    # carry a documented contract (ALLOWLISTED_BLOCKING_CALLEES) are excluded
    # from the closure, so a chain that terminates only in an exempted seed
    # is exempt while any chain through a non-exempted seed still flags.
    exempted = set(ALLOWLISTED_BLOCKING_CALLEES)
    reach: set[str] = seeds - exempted
    worklist = list(reach)
    while worklist:
        current = worklist.pop()
        for caller in callers.get(current, ()):
            if caller in reach or caller not in universe:
                continue
            reach.add(caller)
            worklist.append(caller)
    return frozenset(reach), len(universe)


def main(argv: list[str]) -> int:
    args = argv[1:]
    scan_roots = args if args else DEFAULT_SCAN_ROOTS
    root_paths = []
    for root in scan_roots:
        p = Path(root)
        if not p.is_absolute():
            p = REPO_ROOT / root
        if not p.exists():
            print(f"FATAL: scan root does not exist: {p}", file=sys.stderr)
            return 2
        root_paths.append(p)

    findings: list[tuple[str, str, str]] = []
    scanned = 0
    blocking_reach, universe_size = collect_reach(root_paths)
    for root in root_paths:
        files = sorted(root.rglob("*.rs")) if root.is_dir() else [root]
        for path in files:
            if path.name.endswith(TEST_FILE_SUFFIXES):
                continue
            scanned += 1
            rel = path.as_posix()
            if path.is_absolute():
                try:
                    rel = path.relative_to(REPO_ROOT).as_posix()
                except ValueError:
                    pass  # an out-of-repo fixture path: key it as-is
            try:
                for fn_name, reason, line in scan_file(path, REPO_ROOT, blocking_reach):
                    key = f"{rel}::{fn_name}"
                    if key in ALLOWLIST:
                        continue
                    findings.append((f"{rel}:{line}", reason, fn_name))
            except OSError as error:
                print(f"FATAL: cannot read {path}: {error}", file=sys.stderr)
                return 2

    print(f"hotpath-blocking-lock gate: scanned {scanned} file(s) across {len(scan_roots)} root(s)")
    print(f"blocking-reach closure: {len(blocking_reach)} function(s) of {universe_size} indexed")
    print(f"exempted blocking callees (documented contracts): {len(ALLOWLISTED_BLOCKING_CALLEES)}")
    for name, reason in sorted(ALLOWLISTED_BLOCKING_CALLEES.items()):
        print(f"  {name}() — {reason}")
    allowlisted = [
        f"  {key} — {reason}" for key, reason in sorted(ALLOWLIST.items())
    ]
    print(f"allowlisted pre-existing sites: {len(allowlisted)}")
    for entry in allowlisted:
        print(entry)
    if findings:
        print(f"VIOLATIONS: {len(findings)}")
        for place, reason, fn_name in findings:
            print(f"  {place}: fn `{fn_name}` — {reason}")
        print(
            "A process-global lock guard must not stay alive across blocking "
            "filesystem work in the turn path (the v43/v44 stall class). Move "
            "the blocking work off the locked region (run it before taking the "
            "guard, or off-worker), or add an allowlist entry with a reason."
        )
        return 1
    print("result: CLEAN — no lock guard is alive across blocking filesystem work in the turn path")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
