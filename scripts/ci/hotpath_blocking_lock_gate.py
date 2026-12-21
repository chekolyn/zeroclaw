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

What it cannot see (the honest false-negative boundary): blocking work hiding
behind an unlisted helper name, locks taken and guarded across callee bodies
(the check is per function), and blocking work on a thread the guard's own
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


def scan_file(path: Path, repo_root: Path) -> list[tuple[str, str, str]]:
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
        for call in BLOCKING_CALLS:
            pos = window.find(call)
            if pos != -1:
                line = line_of(raw, m.end() + pos)
                site = (fn_name, name)
                if site not in seen_site:
                    seen_site.add(site)
                    findings.append(
                        (
                            fn_name,
                            f"lock guard `{name}` alive across blocking call `{call.strip('(')}`",
                            str(line),
                        )
                    )
                break
    return findings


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
                for fn_name, reason, line in scan_file(path, REPO_ROOT):
                    key = f"{rel}::{fn_name}"
                    if key in ALLOWLIST:
                        continue
                    findings.append((f"{rel}:{line}", reason, fn_name))
            except OSError as error:
                print(f"FATAL: cannot read {path}: {error}", file=sys.stderr)
                return 2

    print(f"hotpath-blocking-lock gate: scanned {scanned} file(s) across {len(scan_roots)} root(s)")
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
