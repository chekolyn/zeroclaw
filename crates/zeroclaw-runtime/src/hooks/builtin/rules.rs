//! The rules builtin hook: pod-side instruction loading over a `rules/*.md`
//! corpus with YAML frontmatter, implementing VS Code-style
//! global / workspace / repo scopes and deterministic `applyTo`/`agents:`
//! attach.
//!
//! This is the fork leg of the "ZeroClaw Context Layers" design. It ships the
//! SAME corpus the opencode `rules-bind` plugin manifest-injects, as a bounded
//! manifest + core block appended to the system prompt, with rule bodies
//! attaching when an `applyTo` glob matches an in-play path or an `agents:`
//! frontmatter lists the turn's alias.
//!
//! Failure model (§4.7): the hook can never break a turn. Every path that can
//! fail fails open — a missing dir degrades to no injection, a malformed
//! frontmatter skips that file, and the runner's panic isolation catches any
//! panic. Each rung of the fail-open ladder logs once with a stable reason.

use async_trait::async_trait;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::hooks::traits::{HookHandler, HookResult};
use crate::observability::{Observer, ObserverEvent};
use zeroclaw_api::hook::{PromptBuildHookContext, ToolCallHookContext};
use zeroclaw_api::tool::ToolResult;
use zeroclaw_config::schema::RulesHookConfig;

// ── Frontmatter grammar ─────────────────────────────────────────

/// Parsed YAML frontmatter for one rules file.
///
/// `name` must equal the file stem; `description` must carry a when-trigger in
/// its first sentence; `applyTo` is a comma-separated glob list (optional);
/// `agents` is a list of aliases the rule always attaches for (optional);
/// `core` marks a rule whose lines are eager-injected (optional).
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct RuleFrontmatter {
    pub name: String,
    pub description: String,
    pub apply_to: Vec<String>,
    pub agents: Vec<String>,
    pub core: bool,
}

/// A discovered rule: the on-disk path, its parsed frontmatter, and the
/// resolved scope it came from.
#[derive(Debug, Clone)]
pub(crate) struct Rule {
    pub path: PathBuf,
    pub frontmatter: RuleFrontmatter,
    /// Which scope supplied this rule: `"global"`, `"workspace"`, or a repo
    /// root path for `"repo"`.
    pub scope: String,
    /// File modification time (unix seconds) for recency ordering.
    pub mtime_secs: u64,
    /// Raw body (text after the frontmatter block).
    pub body: String,
    /// Depth of the rule's path relative to its scope root, in path
    /// components. Used by deepest-wins dedup (§4.10/N4): when the same name
    /// appears twice within a scope, the deeper (more nested) file wins.
    pub depth: usize,
}

impl Rule {
    fn name(&self) -> &str {
        let fm = &self.frontmatter.name;
        if !fm.is_empty() {
            fm
        } else {
            // Fall back to the file stem when frontmatter omits `name`.
            self.path.file_stem().and_then(|s| s.to_str()).unwrap_or("")
        }
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

// ── AGENTS.md delivery (§4.10) ──────────────────────────────────

/// The stable block-start marker for idempotent injection (I1). On build, if
/// this marker is already present in the prompt, the hook replaces everything
/// from the marker to the end rather than appending — a body delivered twice
/// within a turn, or re-sent across turns, cannot accumulate.
const RULES_HOOK_MARKER: &str = "<!-- rules-hook:v1 -->";

/// The inline `<!-- core -->` marker. The IDENTICAL marker opens AND closes
/// extraction (a toggle state machine) — ported from the opencode
/// `rules-bind` plugin's `extractCoreBlock` (spec §3.5a/§4.4). Only the lines
/// BETWEEN marker pairs are eager-injected as the core block; an ODD marker
/// count yields no extraction (never capture-to-EOF).
const CORE_MARKER: &str = "<!-- core -->";

/// The toggle-state-machine core extractor (the `rules-bind` plugin's
/// `extractCoreBlock`, ported). Each `<!-- core -->` line toggles extraction;
/// the identical marker opens AND closes, and multiples are handled (a file
/// may carry several pairs). Returns `None` on an odd marker count — the
/// caller treats the rule as contributing nothing to the core block rather
/// than capturing the trailing un-closed region to EOF (the odd-marker parity
/// guarantee, spec §4.4).
fn extract_core_block(body: &str) -> Option<String> {
    let mut out: Vec<&str> = Vec::new();
    let mut in_core = false;
    for line in body.lines() {
        if line.trim() == CORE_MARKER {
            in_core = !in_core;
            continue;
        }
        if in_core {
            out.push(line);
        }
    }
    if in_core {
        // Odd marker count: an un-closed pair — refuse to capture-to-EOF.
        return None;
    }
    Some(out.join("\n").trim().to_string())
}

/// Chars cap for a repo-root `AGENTS.md` body delivered once per session.
///
/// Canary parity: ~12,000 chars (~11.7K measured on canary) keeps the
/// once-per-session repo instructions digest small without losing the root
/// body's narrative spine. A 67K-char workspace/fork AGENTS.md is head-
/// truncated here rather than injected whole. Over-budget bodies are head-
/// truncated with an explicit note (§4.10 "bounded digest when over budget").
const AGENTS_MD_ROOT_BODY_MAX_CHARS: usize = 12_000;

/// Total char budget for the ENTIRE AGENTS.md block a turn injects — root
/// bodies + in-play attached bodies + the nested index + pointers.
///
/// The per-body cap alone does not bound the block: a workspace with several
/// repos delivers several root bodies, and (measured on prod) the nested index
/// alone was ~54K chars of `<instruction><folder>` entries for 261 discovered
/// `AGENTS.md` files, against ~13K of bodies. Without a total budget the block
/// grows with the workspace, not with what the turn needs.
const AGENTS_MD_BLOCK_BUDGET: usize = 16_000;
/// Char budget for the nested (out-of-play) `AGENTS.md` INDEX. Nested files are
/// discoverability, not law: the index tells the agent a file exists so it can
/// `read` it when it works there. Beyond this budget the listing is truncated
/// with a count, because 261 entries × ~200 chars was the dominant cost of the
/// measured 67,592-char block.
const AGENTS_MD_INDEX_BUDGET: usize = 2_000;

/// A discovered `AGENTS.md` delivery item (§4.10): VS Code's root + nested
/// `AGENTS.md` listing, with the pod's location-driven attach replacing the
/// model's judgment.
#[derive(Debug, Clone)]
pub(crate) struct AgentsMd {
    /// Absolute path to the `AGENTS.md` file.
    pub path: PathBuf,
    /// The directory containing this file — its implicit `applyTo: <dir>/**`.
    pub dir: PathBuf,
    /// Scope: `"workspace"` or `"repo:<root>"`.
    pub scope: String,
    /// Whether this is the scope's ROOT `AGENTS.md` (delivered once per
    /// session) rather than a nested one (implicit-dir attach).
    pub is_root: bool,
    /// Raw body text.
    pub body: String,
}

// ── The matcher (§4.5) ─────────────────────────────────────────

/// Whether an empty `applyTo` list means "never matches in-play" (manifest-only)
/// vs. the `**`/`**/*`/`*` always-match semantics.
fn pattern_always_matches(pattern: &str) -> bool {
    matches!(pattern.trim(), "**" | "**/*" | "*")
}

/// Partition rules into the two attach lifecycles.
///
/// Returns `(in_play_matched, agent_scoped)` where `in_play_matched` are rules
/// whose `applyTo` glob matches an in-play path, and `agent_scoped` are rules
/// whose `agents:` frontmatter lists `alias`. A rule matching BOTH is counted
/// only on the agent-scoped side (agent-scoping is the always-on contract).
/// Pure on `(rules, alias, in_play)` — no global state — so the ordering law
/// is unit-testable without the process-global registry.
fn partition_attach_rules<'a>(
    rules: &'a [Rule],
    alias: &str,
    in_play: &[String],
) -> (Vec<&'a Rule>, Vec<&'a Rule>) {
    let mut agent_scoped: Vec<&Rule> = Vec::new();
    let mut in_play_matched: Vec<&Rule> = Vec::new();
    for rule in rules {
        let matches_agent = rule
            .frontmatter
            .agents
            .iter()
            .any(|a| a.eq_ignore_ascii_case(alias));
        if matches_agent {
            agent_scoped.push(rule);
            continue;
        }
        let matches_in_play = if rule.frontmatter.apply_to.is_empty() {
            false
        } else {
            in_play
                .iter()
                .any(|path| apply_to_matches(&rule.frontmatter.apply_to.join(", "), path))
        };
        if matches_in_play {
            in_play_matched.push(rule);
        }
    }
    (in_play_matched, agent_scoped)
}

/// Match a single comma-separated `applyTo` entry against a path.
///
/// VS Code `_matches` semantics: comma-separated patterns; bare relative
/// patterns are prefixed `**/`; matching is case-insensitive; `**`, `**/*`
/// and `*` always match. A pattern is `!`-negated to exclude.
pub(crate) fn apply_to_matches(apply_to: &str, path: &str) -> bool {
    let mut matched = false;
    let mut saw_positive = false;
    for raw in apply_to.split(',') {
        let pattern = raw.trim();
        if pattern.is_empty() {
            continue;
        }
        let (negate, pattern) = match pattern.strip_prefix('!') {
            Some(rest) => (true, rest.trim()),
            None => (false, pattern),
        };
        let hits = pattern_always_matches(pattern) || glob_matches_pattern(pattern, path);
        if negate {
            if hits {
                matched = false;
            }
        } else {
            saw_positive = true;
            matched |= hits;
        }
    }
    if !saw_positive { false } else { matched }
}

/// Glob-match a single (non-negated) pattern against a path, applying the
/// `**/` bare-pattern prefix and case-insensitivity.
fn glob_matches_pattern(pattern: &str, path: &str) -> bool {
    // Bare relative patterns are prefixed `**/` (VS Code semantics).
    let candidate =
        if pattern.starts_with('/') || pattern.contains("**/") || pattern.starts_with("**") {
            pattern.to_string()
        } else {
            format!("**/{pattern}")
        };
    let haystack = path.replace('\\', "/");
    let haystack_lc = haystack.to_lowercase();
    let candidate_lc = candidate.to_lowercase();
    // Translate the prefix-stripped candidate into a glob that also matches
    // the bare basename for multi-segment patterns.
    match glob::Pattern::new(&candidate_lc) {
        Ok(pat) => pat.matches(&haystack_lc) || pat.matches_path(Path::new(&haystack)),
        Err(_) => false,
    }
}

// ── Frontmatter parse + body split ──────────────────────────────

/// Split a raw file into `(frontmatter_yaml, body)`.
///
/// Frontmatter is delimited by a leading `---` line and a closing `---` line
/// (the `...` terminator is also accepted). A file without a leading `---`
/// has no frontmatter.
pub(crate) fn split_frontmatter(raw: &str) -> Option<(String, String)> {
    let mut lines = raw.lines();
    let first = lines.next()?;
    if first.trim() != "---" {
        return None;
    }
    let mut fm_lines: Vec<&str> = Vec::new();
    let mut body_start = first.len() + 1; // skip "---\n"
    for line in lines {
        if line.trim() == "---" || line.trim() == "..." {
            // Body starts after the closing delimiter line.
            let body = if let Some(rest) = raw[body_start..].find('\n') {
                raw[body_start + rest + 1..].to_string()
            } else {
                String::new()
            };
            return Some((
                fm_lines.join("\n"),
                body.trim_start_matches('\n').to_string(),
            ));
        }
        fm_lines.push(line);
        body_start += line.len() + 1;
    }
    None
}

/// Parse `(name, description, applyTo, agents, core)` from frontmatter YAML.
///
/// Absent keys default; `applyTo` accepts either a scalar (comma-separated) or
/// a YAML list; `agents` accepts a scalar or a list.
pub(crate) fn parse_frontmatter(yaml: &str) -> Result<RuleFrontmatter, String> {
    #[derive(serde::Deserialize, Default)]
    #[serde(untagged)]
    enum ListOrScalar {
        #[default]
        Empty,
        List(Vec<String>),
        Scalar(String),
    }
    impl ListOrScalar {
        fn into_vec(self) -> Vec<String> {
            match self {
                ListOrScalar::List(v) => v,
                ListOrScalar::Scalar(s) => s
                    .split(',')
                    .map(|p| p.trim().to_string())
                    .filter(|p| !p.is_empty())
                    .collect(),
                ListOrScalar::Empty => Vec::new(),
            }
        }
    }

    #[derive(serde::Deserialize, Default)]
    struct RawFm {
        #[serde(default)]
        name: Option<String>,
        #[serde(default)]
        description: Option<String>,
        #[serde(default)]
        #[serde(rename = "applyTo")]
        apply_to: Option<ListOrScalar>,
        #[serde(default)]
        agents: Option<ListOrScalar>,
        #[serde(default)]
        core: Option<bool>,
    }

    let raw: RawFm = yaml_serde::from_str(yaml).map_err(|e| format!("yaml: {e}"))?;
    Ok(RuleFrontmatter {
        name: raw.name.unwrap_or_default(),
        description: raw.description.unwrap_or_default(),
        apply_to: raw.apply_to.map(ListOrScalar::into_vec).unwrap_or_default(),
        agents: raw.agents.map(ListOrScalar::into_vec).unwrap_or_default(),
        core: raw.core.unwrap_or(false),
    })
}

// ── Discovery ───────────────────────────────────────────────────

/// Recursively scan a directory for `*.md` rules files, skipping `AGENTS.md`
/// (which is engine bootstrap territory, not the rules corpus).
///
/// Symlink-safety (N6): a symlinked directory is NOT followed. Following a
/// self-referential symlink recurses forever, and following a symlink back up
/// the tree re-scans already-seen files. We track canonicalised directory
/// paths in `seen` and skip any directory whose canonical path was already
/// visited; a symlink resolves to its target's canonical path, so a loop or a
/// back-dip lands on an already-seen path and is skipped.
fn scan_rules_dir(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if !dir.is_dir() {
        return out;
    }
    let mut seen: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        if let Ok(canon) = std::fs::canonicalize(&current)
            && !seen.insert(canon)
        {
            // Already visited (directly or via a symlink) — skip.
            continue;
        }
        let Ok(entries) = std::fs::read_dir(&current) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("md") {
                let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
                if stem.eq_ignore_ascii_case("AGENTS")
                    || stem.eq_ignore_ascii_case("CLAUDE")
                    || stem.eq_ignore_ascii_case("copilot-instructions")
                {
                    continue;
                }
                out.push(path);
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Recursively scan a directory for `AGENTS.md` files (§4.10).
///
/// Returns `(path, is_root)` pairs: the directory's own `AGENTS.md` is the
/// root (`is_root = true`); any `AGENTS.md` in a subdirectory is nested
/// (`is_root = false`). Unlike the rules corpus, AGENTS.md files are NOT
/// skipped here — the exclusion of the agent-workspace ROOT `AGENTS.md`
/// (engine bootstrap) happens at the call sites that know which of these is
/// the workspace floor.
fn scan_agents_md(dir: &Path) -> Vec<(PathBuf, bool)> {
    scan_agents_md_with(dir, &DiscoveryFilter::default())
}

/// A directory-prune + ignore filter for a bounded discovery walk. Applied by
/// [`scan_agents_md_with`] and the repo-root finder so both honour the same
/// law: `.git/` internals and caches that can never hold a discovery marker
/// (`.agents/rules`, `AGENTS.md`) are pruned, and a gitignore-style exclusion
/// hides the rest where practical.
#[derive(Debug, Clone, Default)]
struct DiscoveryFilter {
    /// A gitignore matcher governing this walk (the root repo's own ignore
    /// rules), if the caller supplied one.
    ignores: Option<GitIgnore>,
}

/// Minimal gitignore matcher: a list of literal directory-prefix patterns and
/// file patterns, evaluated against a path RELATIVE to the walk root.
///
/// This is deliberately a small subset (glob prefix + suffix `*` matching, `!`
/// negation dropped) rather than a full spec implementation — its only job is
/// to keep the discovery walk from descending into heavy dirs (`target/`,
/// `node_modules/`, `build/`) that a repo has already told git to ignore, and
/// failing to match is always safe (an unmatched path is scanned, which is the
/// current status quo, not a regression).
#[derive(Debug, Clone, Default)]
pub(crate) struct GitIgnore {
    /// Directory prefixes to prune (normalised, trailing `/` dropped).
    dirs: Vec<String>,
    /// Bare file-name matches (exact stem) to skip.
    files: Vec<String>,
}

impl GitIgnore {
    /// Parse `.gitignore` / `.git/info/exclude` lines into a matcher. Only
    /// non-negated, non-comment lines are kept; anchored `/`-prefixed and
    /// `**`-patterns are treated as literal dir/file prefixes (best effort).
    fn parse(spec: &str) -> Self {
        let mut dirs = Vec::new();
        let mut files = Vec::new();
        for raw in spec.lines() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
                continue;
            }
            let pat = line.trim_start_matches('/');
            if pat.is_empty() {
                continue;
            }
            // A trailing `/**` means "this dir and everything under it".
            let mut p = pat;
            if let Some(stripped) = p.strip_suffix("/**") {
                dirs.push(stripped.trim_end_matches('/').to_string());
                continue;
            }
            p = p.trim_end_matches('/');
            if p.contains('/') {
                dirs.push(p.to_string());
            } else {
                files.push(p.replace('*', "").to_string());
            }
        }
        GitIgnore { dirs, files }
    }

    /// Whether `rel` (a path relative to the walk root) should be pruned.
    fn prunes(&self, rel: &Path) -> bool {
        let s = rel.to_string_lossy().replace('\\', "/");
        for d in &self.dirs {
            if s == *d || s.starts_with(&format!("{d}/")) {
                return true;
            }
        }
        if let Some(name) = rel.file_name().and_then(|n| n.to_str()) {
            for f in &self.files {
                if name == *f {
                    return true;
                }
            }
        }
        false
    }
}

/// Load the combined ignore spec for a repo root (`.gitignore` +
/// `.git/info/exclude`), or `None` when no spec is readable.
fn load_gitignore(root: &Path) -> Option<GitIgnore> {
    let mut spec = String::new();
    let gi = root.join(".gitignore");
    if let Ok(s) = std::fs::read_to_string(&gi) {
        spec.push_str(&s);
        spec.push('\n');
    }
    let ex = root.join(".git").join("info").join("exclude");
    if let Ok(s) = std::fs::read_to_string(&ex) {
        spec.push_str(&s);
        spec.push('\n');
    }
    if spec.trim().is_empty() {
        None
    } else {
        Some(GitIgnore::parse(&spec))
    }
}

/// Directory names that can NEVER hold a discovery marker (`AGENTS.md` or
/// `.agents/rules`) and are pruned unconditionally on every walk. These are
/// the heavy, infinite-regrowth dirs (`.git` internals, Rust/uv caches) that
/// dominate the ~957K-file workspace. Deliberately NOT a name blocklist for
/// checkout dirs: `.worktrees/` and `skill-lab.gen/` are legitimately scanned
/// — a worktree can be the working repo.
pub(crate) fn is_pruned_dir(name: &str) -> bool {
    // `.git`/`.cargo`/`.cache` are hidden infrastructure. The rest are
    // generated/dependency trees (package-manager and build outputs) that
    // never hold a repo root or `.agents/rules`: on the prod floor
    // (/storage/agents/rocky/workspace, 2026-12-21 measure) these names
    // covered 67,005 of 3,128,736 dirs, so pruning them removes ~85% of the
    // walk's directory visits. `build`/`dist` are common PROJECT names, but
    // the scan never enters a recorded repo root, so these names only matter
    // OUTSIDE a checkout — where a checkout named `build/` or `dist/` would
    // now be found via the in-play path resolution instead of the scan.
    matches!(
        name,
        ".git"
            | ".cargo"
            | ".cache"
            | "node_modules"
            | "target"
            | "dist"
            | "build"
            | ".venv"
            | "venv"
            | "site-packages"
            | "__pycache__"
            | ".pytest_cache"
            | ".mypy_cache"
            | ".ruff_cache"
            | ".next"
            | ".turbo"
            | ".tox"
    )
}

/// A bounded, prune + ignore-aware AGENTS.md walk. Prunes `.git`/`.cargo`/
/// `.cache` dirs always, honours the root's gitignore, and never follows a
/// symlinked directory (N6).
fn scan_agents_md_with(dir: &Path, filter: &DiscoveryFilter) -> Vec<(PathBuf, bool)> {
    let mut out = Vec::new();
    if !dir.is_dir() {
        return out;
    }
    let mut seen: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        if let Ok(canon) = std::fs::canonicalize(&current)
            && !seen.insert(canon)
        {
            continue; // already visited (directly or via a symlink) — skip
        }
        let Ok(entries) = std::fs::read_dir(&current) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            // Prune by NAME first (cheap, no ignore eval): `.git`, `.cargo`,
            // `.cache`. Symlinked dirs are only recursed when not pruned.
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if path.is_dir() {
                if is_pruned_dir(name) {
                    continue;
                }
                if let Some(ig) = &filter.ignores {
                    // rel path = path relative to `dir`, eval'd as the walk root.
                    if let Ok(rel) = path.strip_prefix(dir)
                        && ig.prunes(rel)
                    {
                        continue;
                    }
                }
                // Do not follow symlinked dirs (N6): `path.is_dir()` is true for
                // a symlink-to-dir, so stat to detect + skip symlinks.
                if path
                    .symlink_metadata()
                    .map(|m| m.file_type().is_symlink())
                    .unwrap_or(false)
                {
                    continue;
                }
                stack.push(path);
            } else if path.file_name().and_then(|n| n.to_str()) == Some("AGENTS.md") {
                let is_root = path.parent() == Some(dir);
                out.push((path, is_root));
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Resolve a repo scope root for a working directory.
///
/// Order: `git rev-parse --show-toplevel`, then the nearest ancestor
/// containing `.agents/rules`; if neither, no repo scope.
fn resolve_repo_root(working_dir: &Path) -> Option<PathBuf> {
    // git rev-parse --show-toplevel (best-effort; a non-git dir returns None).
    if let Ok(output) = std::process::Command::new("git")
        .arg("-C")
        .arg(working_dir)
        .args(["rev-parse", "--show-toplevel"])
        .output()
        && output.status.success()
    {
        let top = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if !top.is_empty() {
            return Some(PathBuf::from(top));
        }
    }
    // Nearest ancestor containing `.agents/rules`.
    for ancestor in working_dir.ancestors() {
        if ancestor.join(".agents").join("rules").is_dir() {
            return Some(ancestor.to_path_buf());
        }
    }
    None
}

// ── Bounded repo-root discovery + manifest cache ─────────────────
//
// The discovery hot path: the per-turn full-tree walk (scan_agents_md over
// the whole workspace + every resolved repo root — ~957K files, 42 .git dirs)
// is replaced by (a) a BOUNDED root finder that locates candidate repos (dirs
// with `.git` or `.agents/rules`) at limited depth, pruning `.git`/`.cargo`/
// `.cache` and honouring gitignore along the way, and (b) an MTIME-CACHED
// manifest keyed per floor. A turn that changes nothing does NO traversal —
// it only stats the small set of marker paths recorded at first discovery.

/// Maximum depth (below the floor) the SHALLOW root scan descends (the V45
/// scan-shaping contract). The prod floor measure (2026-12-21) settled this
/// shape: 1,129 repo markers exist at depth ≤ 16 but only 447 at depth ≤ 3,
/// the roots the hook can use are capped at `repo_roots_max` = 4 anyway, and
/// the roots live at `./<name>`, `./wt/<name>`, `./.worktrees/<name>` — so a
/// depth-16 descent through every checkout's working tree (>99.9% of the
/// 3.1M visited dirs) cannot change the result. The scan stops at this depth
/// and NEVER descends into a recorded repo root; markers below a root come
/// from the session's in-play paths instead ([`collect_ancestral_markers`]).
/// Deeper repos are still resolved per in-play path via [`resolve_repo_root`]
/// (git rev-parse / ancestor `.agents/rules`) — that mechanism predates this
/// constant.
pub(crate) const SHALLOW_ROOT_SCAN_DEPTH: usize = 3;

/// The discovery markers a walk records: a `.git` entry (file or dir), a
/// `.agents/rules` dir, or an `AGENTS.md` file. These are the ONLY paths whose
/// mtime invalidates the cached manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum MarkerKind {
    Git,
    AgentsRulesDir,
    AgentsMd,
}

/// A snapshot of one floor's discovery: the marker paths (and their mtimes)
/// plus the discovered repo roots and AGENTS.md files, all built from one
/// bounded walk. On a later turn we stat ONLY the markers; if none changed,
/// the snapshot is reused without a walk.
#[derive(Debug, Clone, Default)]
pub(crate) struct DiscoveryEntry {
    /// `(path, kind, mtime_secs)` for every marker discovered.
    markers: Vec<(PathBuf, MarkerKind, u64)>,
    /// The discovered repo roots (canonical).
    roots: Vec<PathBuf>,
    /// Every discovered `AGENTS.md` path (absolute), from the same bounded walk.
    agents_md: Vec<PathBuf>,
    /// When the walk that produced this entry ran. Drives [`DISCOVERY_CACHE_TTL`]
    /// — the backstop for markers that APPEAR without touching a recorded
    /// marker (a new `AGENTS.md`/`.agents/rules`/repo in an existing dir).
    walked_at: Option<std::time::Instant>,
    /// The walk that produced this entry hit its budget: the manifest is
    /// PARTIAL (the served roots/AGENTS.md lists are incomplete). Reported
    /// on every read served from this entry so the degradation is visible.
    truncated: bool,
    /// Entries the producing walk read before it stopped (0 when untruncated
    /// walks are not instrumented — the value is the truncation's evidence).
    visited_entries: u64,
}

/// How long a cached floor is trusted for STRUCTURAL changes (a marker that
/// appeared or disappeared) before a refresh walk is kicked regardless of
/// mtimes.
///
/// Validity is deliberately CHEAP: every recorded marker's mtime unchanged,
/// and the entry younger than this TTL. The floor directory's own mtime is
/// NOT part of the rule — on a busy workspace it moves whenever a top-level
/// entry appears, which re-entered the walk far more often than every TTL and
/// caused the pre-recall gateway hang (each re-walk held the process-global
/// lock for the whole walk). The cost of the cheap rule: a NEWLY CREATED repo
/// root or `AGENTS.md` is not seen until the next refresh (at most one TTL
/// after the last walk, served stale until then). Rule and `AGENTS.md`
/// CONTENT edits are still picked up immediately: the served list keeps the
/// same paths, `scan_rules_dir` re-lists live, and the per-file body cache
/// re-stats each file at load time.
///
/// V45 raised this from 300s to 3600s: even bounded, a refresh walk costs
/// seconds of the dedicated walk thread plus real disk I/O — at 300s that
/// was ~40% of a core on the prod floor (a ~2-min walk every 5 min). The
/// TTL is the STRUCTURAL-change backstop only; marker mtime changes trigger
/// earlier refreshes regardless, and `hooks.builtin.rules.discovery_ttl_secs`
/// overrides the default per deployment.
const DISCOVERY_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(3600);

/// The floor the configured TTL is clamped to. `discovery_ttl_secs: 0` would
/// re-serve stale and kick a walk on EVERY read — the continuous-walk shape
/// the TTL was raised to 3600s to cure — so an operator setting below a
/// minute is clamped (the marker-mtime triggers still fire immediately).
const MIN_DISCOVERY_TTL_SECS: u64 = 60;

/// The process-global discovery state: the per-floor snapshots plus the
/// single-flight registry, keyed by canonical floor path. Entries are bounded
/// by [`DISCOVERY_CACHE_CAPACITY`] with whole-table flush on overflow (floors
/// are few; a flush is cheap relative to the walk it saves).
///
/// The lock is held ONLY for map reads and writes — NEVER across a walk. A
/// walk runs lock-free and publishes under a short lock ([`walk_and_publish`]);
/// a caller that needs a walk either joins the one in flight for its floor
/// (single-flight) or is served its stale snapshot while a refresh runs
/// (stale-while-revalidate). Holding the lock across a walk is what stalled
/// every concurrent turn behind one workspace walk.
#[derive(Debug, Default)]
struct DiscoveryState {
    entries: HashMap<PathBuf, DiscoveryEntry>,
    /// At most ONE walk per floor in flight. A caller that finds its floor
    /// here either joins the walk (cold start: it needs the fresh result) or
    /// is served its stale snapshot (an entry exists: stale-while-revalidate).
    inflight: HashMap<PathBuf, std::sync::Arc<WalkSlot>>,
}

static DISCOVERY_STATE: Mutex<Option<DiscoveryState>> = Mutex::new(None);

fn discovery_state() -> &'static Mutex<Option<DiscoveryState>> {
    &DISCOVERY_STATE
}

/// The completion slot of one in-flight walk: waiters park on the condvar
/// until the walk publishes. It owns its own tiny mutex so a waiter never
/// holds the discovery state lock while waiting.
#[derive(Debug)]
struct WalkSlot {
    done: Mutex<bool>,
    cv: std::sync::Condvar,
}

impl WalkSlot {
    fn new() -> WalkSlot {
        WalkSlot {
            done: Mutex::new(false),
            cv: std::sync::Condvar::new(),
        }
    }

    /// Block until the walk that owns this slot publishes. The caller must
    /// NOT hold the discovery state lock while waiting.
    fn wait(&self) {
        let mut done = self.done.lock().unwrap_or_else(|p| p.into_inner());
        while !*done {
            done = self.cv.wait(done).unwrap_or_else(|p| p.into_inner());
        }
    }

    fn complete(&self) {
        *self.done.lock().unwrap_or_else(|p| p.into_inner()) = true;
        self.cv.notify_all();
    }
}

/// Diagnostic counters for the discovery hot path: how many times a turn did a
/// stat-only cache hit (no walk) vs a re-walk, and the cumulative walk cost.
/// These let the `rules block injected` log line carry the before/after timing
/// evidence the operator asked for (first walk, stat-only turn, changed turn),
/// plus the per-file body-cache hit ratio (`body_hits`/`body_misses`).
#[derive(Debug, Default)]
pub(crate) struct DiscoveryStats {
    /// Stat-only cache hits (no traversal).
    pub stat_hits: u64,
    /// Stale-while-revalidate serves: the caller got the previous snapshot
    /// while a refresh walk for the floor ran in the background.
    pub stale_serves: u64,
    /// Full walks performed (first turn + any invalidated turn).
    pub walks: u64,
    /// Cumulative millis spent walking.
    pub walk_millis: u128,
    /// Millis spent in the last stat-only revalidation (the cheap path).
    pub last_stat_millis: u128,
    /// Per-file body-cache hits: `load_rule`/`load_agents_md` served the
    /// parsed content WITHOUT reading the file (stamp matched).
    pub body_hits: u64,
    /// Per-file body-cache misses: first load, mtime/size moved, or a new
    /// file appeared in the (never-cached) rules-dir listing.
    pub body_misses: u64,
}

static DISCOVERY_STATS: Mutex<DiscoveryStats> = Mutex::new(DiscoveryStats::EMPTY);

impl DiscoveryStats {
    const EMPTY: DiscoveryStats = DiscoveryStats {
        stat_hits: 0,
        stale_serves: 0,
        walks: 0,
        walk_millis: 0,
        last_stat_millis: 0,
        body_hits: 0,
        body_misses: 0,
    };

    fn snapshot() -> DiscoveryStats {
        let g = DISCOVERY_STATS.lock().unwrap_or_else(|p| p.into_inner());
        DiscoveryStats {
            stat_hits: g.stat_hits,
            stale_serves: g.stale_serves,
            walks: g.walks,
            walk_millis: g.walk_millis,
            last_stat_millis: g.last_stat_millis,
            body_hits: g.body_hits,
            body_misses: g.body_misses,
        }
    }
}

const DISCOVERY_CACHE_CAPACITY: usize = 64;

pub(crate) fn mtime_secs(p: &Path) -> Option<u64> {
    std::fs::metadata(p)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
}

// ── Per-file body cache (rules-body-cache) ──────────────────────

/// One cached rules-file load: the (mtime NANOSECONDS, size) stamp it was
/// built from plus the parsed frontmatter and raw body. Keyed by file path;
/// served ONLY when the fresh stat matches BOTH stamp components.
#[derive(Debug, Clone)]
struct CachedRule {
    mtime_nanos: u128,
    size: u64,
    frontmatter: RuleFrontmatter,
    body: String,
}

/// One cached `AGENTS.md` load (same stamping contract as [`CachedRule`];
/// AGENTS.md carries no parsed frontmatter, only the raw body).
#[derive(Debug, Clone)]
struct CachedAgentsMd {
    mtime_nanos: u128,
    size: u64,
    body: String,
}

/// Capacity of each per-file body cache, with whole-table clear on overflow
/// (the [`DISCOVERY_CACHE`] pattern): a flush costs one pass over a fresh
/// corpus — cheap relative to the ~40-file corpus it serves per turn.
const BODY_CACHE_CAPACITY: usize = 512;

/// The process-global per-file rule body cache: on a hit (same path, mtime
/// NANOSECONDS and byte size) `load_rule` serves the parsed frontmatter and
/// body WITHOUT reading the file; a miss reads + parses once and inserts.
static RULE_BODY_CACHE: Mutex<Option<HashMap<PathBuf, CachedRule>>> = Mutex::new(None);

/// The process-global per-file AGENTS.md body cache (same contract).
static AGENTS_MD_BODY_CACHE: Mutex<Option<HashMap<PathBuf, CachedAgentsMd>>> = Mutex::new(None);

/// Stat a file for the body-cache stamp: mtime in NANOSECONDS since the epoch
/// (nanos, not the seconds the discovery cache uses — same-second edits are
/// exactly what this cache must distinguish) plus byte size. `None`
/// (unreadable, or a pre-epoch mtime) is never cached — the loader falls
/// through to the direct read path.
pub(crate) fn body_cache_stamp(p: &Path) -> Option<(u128, u64)> {
    let md = std::fs::metadata(p).ok()?;
    let nanos = md
        .modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_nanos();
    Some((nanos, md.len()))
}

fn record_body_hit() {
    // Test-only override (see BODY_CACHE_COUNT_SINK): a test measuring exact
    // per-thread deltas captures its own events locally instead of contending
    // on the global stats mutex — and, critically, without holding either
    // body-cache lock across a measuring window, which would delay OTHER
    // tests' loader calls and widen their setup→assertion windows.
    #[cfg(test)]
    if BODY_CACHE_COUNT_SINK
        .try_with(|sink| {
            let mut sink = sink.borrow_mut();
            match sink.as_mut() {
                Some((hits, _)) => {
                    *hits += 1;
                    true
                }
                None => false,
            }
        })
        .unwrap_or(false)
    {
        return;
    }
    let mut s = DISCOVERY_STATS.lock().unwrap_or_else(|p| p.into_inner());
    s.body_hits += 1;
}

fn record_body_miss() {
    #[cfg(test)]
    if BODY_CACHE_COUNT_SINK
        .try_with(|sink| {
            let mut sink = sink.borrow_mut();
            match sink.as_mut() {
                Some((_, misses)) => {
                    *misses += 1;
                    true
                }
                None => false,
            }
        })
        .unwrap_or(false)
    {
        return;
    }
    let mut s = DISCOVERY_STATS.lock().unwrap_or_else(|p| p.into_inner());
    s.body_misses += 1;
}

#[cfg(test)]
thread_local! {
    /// Test-only counting sink: when `Some((hits, misses))`, body-cache hit/
    /// miss events on THIS thread are captured into the local bucket instead
    /// of the global [`DISCOVERY_STATS`]. A test sets the bucket, drives the
    /// public loaders on its own thread, and reads exact deltas — with no
    /// global lock held across the measuring window (no cross-test blocking,
    /// no counter pollution).
    static BODY_CACHE_COUNT_SINK: std::cell::RefCell<Option<(u64, u64)>> =
        const { std::cell::RefCell::new(None) };
}

pub(crate) fn canon(p: &Path) -> PathBuf {
    p.canonicalize().unwrap_or_else(|_| p.to_path_buf())
}

/// Canonicalize a path that MAY NOT EXIST (an in-play path the session is
/// about to create): canonicalize the deepest existing ancestor and keep
/// the non-existing tail. A plain `canonicalize()` on a virtual path fails
/// and leaves the RAW spelling — on macOS the raw `/var/...` then never
/// prefix-matches a canonical dir, and the attach decision (a dir match)
/// would depend on whether the session's file exists yet.
pub(crate) fn canon_loose(p: &Path) -> PathBuf {
    let mut anc: Option<&Path> = Some(p);
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    while let Some(current) = anc {
        if let Ok(resolved) = current.canonicalize() {
            let mut out = resolved;
            for component in tail.iter().rev() {
                out.push(component);
            }
            return out;
        }
        match current.file_name() {
            Some(name) => tail.push(name.to_os_string()),
            None => break,
        }
        anc = current.parent();
    }
    p.to_path_buf()
}

/// The hard backstop on one discovery walk (the V45 hotpath guard): a walk
/// stops — and its result is marked TRUNCATED — once it has read this many
/// directory entries or run this long. Normal source trees finish far inside
/// both; the prod floor (3.1M dirs / 22M entries, 2026-12-21) is the shape
/// this backstop exists for: its discovery degrades visibly (the WARN row +
/// the `walk_truncated` span attr) instead of burning a core for ~2 minutes
/// per walk in the background.
const WALK_MAX_ENTRIES: usize = 500_000;
const WALK_MAX_DURATION: std::time::Duration = std::time::Duration::from_secs(5);

/// The budget one walk is allowed to consume. `production` is the default;
/// tests drive a smaller budget through [`walk_budget_test_override_set`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct WalkBudget {
    pub(crate) max_entries: usize,
    pub(crate) max_duration: std::time::Duration,
}

impl WalkBudget {
    const fn production() -> Self {
        Self {
            max_entries: WALK_MAX_ENTRIES,
            max_duration: WALK_MAX_DURATION,
        }
    }
}

#[cfg(test)]
static WALK_BUDGET_TEST_OVERRIDE: std::sync::Mutex<Option<(PathBuf, WalkBudget)>> =
    std::sync::Mutex::new(None);

/// Test seam: replace the production walk budget with a smaller one FOR ONE
/// FLOOR (keyed by path, like the walk slowdown seam, so parallel tests on
/// other floors never see it) so a test can drive the truncation path
/// without a 500k-entry tree.
#[cfg(test)]
fn walk_budget_test_override_set(floor: &Path, budget: WalkBudget) {
    *WALK_BUDGET_TEST_OVERRIDE
        .lock()
        .unwrap_or_else(|p| p.into_inner()) = Some((floor.to_path_buf(), budget));
}

#[cfg(test)]
fn walk_budget_test_override_clear() {
    *WALK_BUDGET_TEST_OVERRIDE
        .lock()
        .unwrap_or_else(|p| p.into_inner()) = None;
}

pub(crate) fn walk_budget_in_effect(floor: &Path) -> WalkBudget {
    #[cfg(not(test))]
    let _ = floor;
    #[cfg(test)]
    if let Some((test_floor, budget)) = WALK_BUDGET_TEST_OVERRIDE
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
    {
        if test_floor == floor {
            return *budget;
        }
    }
    WalkBudget::production()
}

/// One walk's result: the discovery tuples plus whether the walk hit its
/// budget (TRUNCATED — the served manifest is partial) and how much it
/// visited before stopping.
#[derive(Debug, Clone, Default)]
pub(crate) struct WalkOutcome {
    pub(crate) roots: Vec<PathBuf>,
    pub(crate) markers: Vec<(PathBuf, MarkerKind)>,
    pub(crate) agents_md: Vec<PathBuf>,
    pub(crate) truncated: bool,
    pub(crate) visited_entries: u64,
    pub(crate) visited_dirs: u64,
}

/// A single (bounded) walk of one floor: find every repo root (dir containing
/// `.git` or `.agents/rules`) up to `max_depth`, and every marker path
/// (`AGENTS.md`, `.git`, `.agents/rules`) for the cache. Stops at its budget
/// ([`WalkBudget`]), marking the result truncated; returns `(roots, markers,
/// agents_md_paths)`.
///
/// Test-only today: every production caller takes [`walk_floor_bounded`]
/// (which reads the truncation this wrapper would discard).
#[cfg(test)]
fn walk_floor(
    floor: &Path,
    max_depth: usize,
) -> (Vec<PathBuf>, Vec<(PathBuf, MarkerKind)>, Vec<PathBuf>) {
    let outcome = walk_floor_bounded(floor, max_depth, WalkBudget::production());
    (outcome.roots, outcome.markers, outcome.agents_md)
}

/// [`walk_floor`] with an explicit budget: the walk counts every directory
/// entry it reads and stops — truncating the result — once the entry or the
/// elapsed budget is hit.
pub(crate) fn walk_floor_bounded(
    floor: &Path,
    max_depth: usize,
    budget: WalkBudget,
) -> WalkOutcome {
    let mut outcome = WalkOutcome::default();
    if !floor.is_dir() {
        return outcome;
    }

    // The floor itself is a candidate root if it holds a marker directly.
    let floor_is_root = floor.join(".git").exists() || floor.join(".agents").join("rules").is_dir();
    if floor_is_root {
        outcome.roots.push(canon(floor));
    }
    if floor.join(".git").exists() {
        outcome.markers.push((floor.join(".git"), MarkerKind::Git));
    }
    let agents_rules = floor.join(".agents").join("rules");
    if agents_rules.is_dir() {
        outcome
            .markers
            .push((agents_rules, MarkerKind::AgentsRulesDir));
    }
    if floor.join("AGENTS.md").is_file() {
        outcome
            .markers
            .push((floor.join("AGENTS.md"), MarkerKind::AgentsMd));
        outcome.agents_md.push(floor.join("AGENTS.md"));
    }

    // The floor's ignore spec (.gitignore + .git/info/exclude).
    let filter = DiscoveryFilter {
        ignores: load_gitignore(floor),
    };

    // The seen-set keys on the pushed (lexical) path: symlinked dirs are
    // never pushed (the N6 check below), so two lexical paths can only alias
    // through a symlink that is never followed. That is why the per-directory
    // `canonicalize()` is gone — it cost a syscall round-trip on EVERY
    // visited directory (a third of the prod floor's walk cost) to dedupe
    // aliases that cannot occur.
    let mut seen: HashSet<PathBuf> = HashSet::new();
    let mut stack: Vec<(PathBuf, usize)> = vec![(floor.to_path_buf(), 0)];
    let started = std::time::Instant::now();
    while let Some((current, depth)) = stack.pop() {
        if depth >= max_depth {
            continue;
        }
        outcome.visited_dirs += 1;
        if !seen.insert(current.clone()) {
            continue;
        }
        if started.elapsed() >= budget.max_duration {
            outcome.truncated = true;
            break;
        }
        let Ok(entries) = std::fs::read_dir(&current) else {
            continue;
        };
        let mut over_budget = false;
        for entry in entries.flatten() {
            outcome.visited_entries += 1;
            if outcome.visited_entries >= budget.max_entries as u64
                || started.elapsed() >= budget.max_duration
            {
                outcome.truncated = true;
                over_budget = true;
                break;
            }
            let path = entry.path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            let ft = match entry.file_type() {
                Ok(ft) => ft,
                Err(_) => continue,
            };

            if name == "AGENTS.md" && ft.is_file() {
                outcome.markers.push((path.clone(), MarkerKind::AgentsMd));
                outcome.agents_md.push(path.clone());
                continue;
            }
            if !ft.is_dir() {
                if name == ".git" {
                    outcome.markers.push((path.clone(), MarkerKind::Git));
                }
                continue;
            }

            // Prune always-pruned dirs, but record `.git` as a marker first.
            if is_pruned_dir(name) {
                if name == ".git" {
                    outcome.markers.push((path.clone(), MarkerKind::Git));
                }
                continue;
            }
            // Honour gitignore (evaluated relative to the floor).
            if let Some(ig) = &filter.ignores
                && let Ok(rel) = path.strip_prefix(floor)
                && ig.prunes(rel)
            {
                continue;
            }
            // Do not follow symlinked dirs (N6).
            if ft.is_symlink() {
                continue;
            }
            let child_agents_rules = path.join(".agents").join("rules");
            let is_root = path.join(".git").exists() || child_agents_rules.is_dir();
            if is_root {
                outcome.roots.push(canon(&path));
                // The root's own marker paths live INSIDE the root and the
                // scan does not descend: record them here so the stat-only
                // freshness validation still watches them.
                let root_git = path.join(".git");
                if root_git.exists() {
                    outcome.markers.push((root_git, MarkerKind::Git));
                }
                let root_agents_md = path.join("AGENTS.md");
                if root_agents_md.is_file() {
                    outcome
                        .markers
                        .push((root_agents_md.clone(), MarkerKind::AgentsMd));
                    outcome.agents_md.push(root_agents_md);
                }
            }
            if child_agents_rules.is_dir() {
                outcome
                    .markers
                    .push((child_agents_rules, MarkerKind::AgentsRulesDir));
            }
            if is_root {
                // The scan-shaping contract: a recorded repo root is NOT
                // descended into — the root's working tree (its `.git`
                // internals, dependency and build trees) cannot hold a repo
                // root the hook would use, and descending there is what made
                // the walk visit 3.1M dirs to find 1,129 markers. Markers
                // BELOW a root are discovered on demand from the session's
                // in-play paths ([`collect_ancestral_markers`]); the root's
                // OWN AGENTS.md and `.agents/rules` were recorded just above.
                continue;
            }
            stack.push((path, depth + 1));
        }
        if over_budget {
            break;
        }
    }
    outcome.roots.sort();
    outcome.roots.dedup();
    outcome.markers.sort();
    outcome.markers.dedup();
    outcome.agents_md.sort();
    outcome.agents_md.dedup();
    outcome
}

/// The on-demand nested-marker discovery (the scan-shaping contract's other
/// half): the floor walk records a repo root and STOPS there — it never
/// descends into a checkout's working tree — so markers BELOW a root (a
/// subproject's `AGENTS.md`, a nested repo) are discovered from the
/// session's in-play paths instead. For every seed path, walk UP from the
/// path's directory to the floor (inclusive), collecting each ancestor's
/// `AGENTS.md` and each ancestor that is itself a repo root (`.git` or
/// `.agents/rules`).
///
/// Accepted difference, documented in the lineage row: a nested `AGENTS.md`
/// far from any in-play path is not listed until the session touches
/// something under it. The upward walk costs a handful of stats per in-play
/// path — never a floor scan.
pub(crate) fn collect_ancestral_markers(
    floor: &Path,
    seeds: &[PathBuf],
) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let mut roots: Vec<PathBuf> = Vec::new();
    let mut agents_md: Vec<PathBuf> = Vec::new();
    let floor_canon = canon(floor);
    for seed in seeds {
        // Canonicalise the seed once: on macOS the temp dir's raw path
        // (`/var/...`) aliases its canonical form (`/private/var/...`), and
        // the ancestor chain must prefix-match the canonical floor. The
        // chain below then stays canonical without a stat per level.
        let mut owned_dir = if seed.is_dir() {
            seed.clone()
        } else {
            match seed.parent() {
                Some(parent) => parent.to_path_buf(),
                None => continue,
            }
        };
        // The seed's directory may not exist yet (a path the agent is about
        // to create): `canon` then falls back to the raw path, which never
        // prefix-matches the canonical floor and breaks the chain after one
        // level. Ascend to the deepest EXISTING ancestor first.
        while !owned_dir.exists() {
            match owned_dir.parent() {
                Some(parent) => owned_dir = parent.to_path_buf(),
                None => break,
            }
        }
        let mut dir = canon(&owned_dir);
        loop {
            if dir.join("AGENTS.md").is_file() {
                agents_md.push(dir.join("AGENTS.md"));
            }
            if dir.join(".git").exists() || dir.join(".agents").join("rules").is_dir() {
                roots.push(canon(&dir));
            }
            if dir == floor_canon {
                break;
            }
            let Some(parent) = dir.parent() else {
                break;
            };
            let parent = parent.to_path_buf();
            if !parent.starts_with(&floor_canon) {
                // The chain left the workspace floor (or the seed itself sat
                // outside it): the floor bounds the walk.
                break;
            }
            dir = parent;
        }
    }
    roots.sort();
    roots.dedup();
    agents_md.sort();
    agents_md.dedup();
    (roots, agents_md)
}

/// What one discovery read did, with the timings the rules telemetry reports.
#[derive(Debug, Clone, Default)]
pub(crate) struct DiscoveryRead {
    /// The discovered repo roots (canonical).
    pub roots: Vec<PathBuf>,
    /// The discovered AGENTS.md paths (absolute).
    pub agents_md: Vec<PathBuf>,
    /// The read's result came from a walk (run by this read, or joined).
    pub walked: bool,
    /// The read was a stat-only cache hit.
    pub cache_hit: bool,
    /// The read served the stale-while-revalidate snapshot.
    pub stale_served: bool,
    /// The walk behind this read hit its entry/time budget: the manifest is
    /// PARTIAL. False for every read whose producing walk finished whole.
    pub truncated: bool,
    /// Entries the producing walk read before it stopped (0 when the read
    /// was a cache hit or served a whole snapshot).
    pub visited_entries: u64,
    /// The read waited on a walk it did not run (a cold-start join).
    pub joined: bool,
    /// The walk's duration when this read ran or joined one (ms).
    pub walk_ms: u128,
    /// Time the read spent BLOCKED: acquiring the discovery state lock plus
    /// waiting on a walk's completion slot (ms). The quantity the pre-fix
    /// turn path left invisible.
    pub wait_ms: u128,
}

/// Per-turn aggregate of the discovery reads one prompt build performed.
#[derive(Debug, Default, Clone)]
pub(crate) struct DiscoveryAgg {
    reads: u32,
    hits: u32,
    walks: u32,
    stale_serves: u32,
    walk_ms: u128,
    wait_ms: u128,
}

impl DiscoveryAgg {
    fn absorb(&mut self, r: &DiscoveryRead) {
        self.reads += 1;
        if r.cache_hit {
            self.hits += 1;
        }
        if r.walked {
            self.walks += 1;
        }
        if r.stale_served {
            self.stale_serves += 1;
        }
        self.walk_ms += r.walk_ms;
        self.wait_ms += r.wait_ms;
    }

    /// Every read was a stat-only cache hit (no walk, no stale serve).
    fn all_cache_hits(&self) -> bool {
        self.reads > 0 && self.hits == self.reads
    }

    /// The memo-hit shape: the build served a stored block, so every read
    /// it WOULD have made was a hit — reported as one hit so the row's
    /// `discovery_cache_hit` stays true on memo-hit turns.
    fn all_hits() -> Self {
        Self {
            reads: 1,
            hits: 1,
            walks: 0,
            stale_serves: 0,
            walk_ms: 0,
            wait_ms: 0,
        }
    }
}

/// The turn-scoped emission handle a discovery read reports through: the
/// turn's observer (when the prompt-build site attached one) and its turn id.
/// The background refresh reuses the kicker's observer with `turn_id: None`.
#[derive(Clone)]
pub(crate) struct DiscoveryEmit {
    observer: std::sync::Arc<dyn crate::observability::Observer>,
    turn_id: Option<String>,
}

impl DiscoveryEmit {
    fn from_ctx(ctx: &PromptBuildHookContext) -> Option<DiscoveryEmit> {
        let observer = std::sync::Arc::clone(ctx.observer()?);
        Some(DiscoveryEmit {
            observer,
            turn_id: Some(ctx.turn_id().to_string()),
        })
    }

    pub(crate) fn emit_read(&self, read: &DiscoveryRead, floor: &Path, background: bool) {
        let st = super::rules_snapshot::snapshot_state();
        let (snapshot_revision, snapshot_mode) = (st.revision(), st.mode().as_str().to_string());
        self.observer.record_event(&ObserverEvent::RulesDiscovery {
            floor: floor.display().to_string(),
            turn_id: if background {
                None
            } else {
                self.turn_id.clone()
            },
            background,
            cache_hit: read.cache_hit,
            walked: read.walked,
            joined: read.joined,
            walk_ms: u64::try_from(read.walk_ms).unwrap_or(u64::MAX),
            wait_ms: u64::try_from(read.wait_ms).unwrap_or(u64::MAX),
            roots: read.roots.len(),
            agents_md: read.agents_md.len(),
            stale_served: read.stale_served,
            walk_truncated: read.truncated,
            visited_entries: read.visited_entries,
            snapshot_revision,
            snapshot_mode,
        });
    }

    /// The walk thread's own event for a spawned walk: the walk's real
    /// duration and result, with no turn id (a root span).
    fn emit_background_walk(
        &self,
        floor: &Path,
        walk_ms: u128,
        roots: usize,
        agents_md: usize,
        truncated: bool,
        visited_entries: u64,
    ) {
        let st = super::rules_snapshot::snapshot_state();
        self.observer.record_event(&ObserverEvent::RulesDiscovery {
            floor: floor.display().to_string(),
            turn_id: None,
            background: true,
            cache_hit: false,
            walked: true,
            joined: false,
            walk_ms: u64::try_from(walk_ms).unwrap_or(u64::MAX),
            wait_ms: 0,
            roots,
            agents_md,
            stale_served: false,
            walk_truncated: truncated,
            visited_entries,
            snapshot_revision: st.revision(),
            snapshot_mode: st.mode().as_str().to_string(),
        });
    }
}

/// The discovery engine: decide under the state lock, execute without it,
/// emit the read's telemetry through `emit` (when the turn attached an
/// observer), and return the read with its timings.
fn discover_floor_core(
    floor: &Path,
    ttl: std::time::Duration,
    walk_inline: bool,
    emit: Option<&DiscoveryEmit>,
) -> DiscoveryRead {
    let t0 = std::time::Instant::now();
    let key = canon(floor);
    let plan = decide_discovery_plan(floor, &key, ttl, walk_inline, emit);
    // The decide phase IS the blocked cost of every non-walk read: acquiring
    // the discovery state lock plus the stat-only validation.
    let decide_ms = t0.elapsed().as_millis();
    let read = match plan {
        DiscoveryPlan::Hit(roots, agents_md, truncated, visited_entries) => DiscoveryRead {
            roots,
            agents_md,
            walked: false,
            cache_hit: true,
            stale_served: false,
            joined: false,
            walk_ms: 0,
            wait_ms: decide_ms,
            truncated,
            visited_entries,
        },
        // Stale-while-revalidate: the previous snapshot is served now; the
        // refresh (kicked here or already in flight) lands for a later call.
        DiscoveryPlan::ServeStale(roots, agents_md, truncated, visited_entries) => DiscoveryRead {
            roots,
            agents_md,
            walked: false,
            cache_hit: false,
            stale_served: true,
            joined: false,
            walk_ms: 0,
            wait_ms: decide_ms,
            truncated,
            visited_entries,
        },
        DiscoveryPlan::WalkCold { floor, key, slot } => {
            if walk_inline {
                // The caller already runs on a dedicated thread (the startup
                // warm): walk HERE, off every async worker.
                let (walk_ms, _roots, _agents, _truncated, _visited) =
                    walk_and_publish(&floor, &key, &slot);
                let mut read = read_published(&key);
                read.walked = true;
                read.joined = false;
                read.walk_ms = walk_ms;
                read.wait_ms = decide_ms;
                read
            } else {
                // Cold start: the walk runs on a dedicated thread — never on
                // the caller's thread (which may be a tokio worker) — and
                // this caller joins it. Concurrent cold callers share the
                // same walk.
                let join_start = std::time::Instant::now();
                if !spawn_walk_thread(
                    key.clone(),
                    floor.clone(),
                    std::sync::Arc::clone(&slot),
                    emit.cloned(),
                ) {
                    // Thread creation failed (extremely rare): walk inline so
                    // this caller is still served; the join below is then a
                    // no-op.
                    walk_and_publish(&floor, &key, &slot);
                }
                slot.wait();
                let joined_ms = join_start.elapsed().as_millis();
                let mut read = read_published(&key);
                read.walked = true;
                read.joined = true;
                read.walk_ms = joined_ms;
                read.wait_ms = decide_ms + joined_ms;
                read
            }
        }
        DiscoveryPlan::JoinWalk(slot) => {
            // A walk for this floor is already in flight: share it instead of
            // walking again.
            let join_start = std::time::Instant::now();
            slot.wait();
            let joined_ms = join_start.elapsed().as_millis();
            let mut read = read_published(&key);
            read.walked = true;
            read.joined = true;
            read.walk_ms = joined_ms;
            read.wait_ms = decide_ms + joined_ms;
            read
        }
    };
    if let Some(e) = emit {
        e.emit_read(&read, floor, false);
    }
    read
}

/// What a discover call decided to do, decided under the state lock and
/// executed WITHOUT it (no lock is ever held across a walk).
enum DiscoveryPlan {
    /// Stat-valid hit: serve the cached snapshot (with the producing walk's
    /// truncation state — a partial manifest stays visible on every read).
    Hit(Vec<PathBuf>, Vec<PathBuf>, bool, u64),
    /// An entry exists but is invalid, and a refresh is already in flight:
    /// serve the stale snapshot; the refresh lands for a later call.
    ServeStale(Vec<PathBuf>, Vec<PathBuf>, bool, u64),
    /// The caller must walk (no entry, or the caller asked to walk inline):
    /// `floor`/`key` identify the floor, `slot` the single-flight registration.
    WalkCold {
        floor: PathBuf,
        key: PathBuf,
        slot: std::sync::Arc<WalkSlot>,
    },
    /// No entry and a walk is already in flight: join it, serve its result.
    JoinWalk(std::sync::Arc<WalkSlot>),
}

/// Decide what a discover call does, under the state lock. `walk_inline`
/// marks a caller that already runs on a dedicated thread (the startup warm):
/// an expired entry is refreshed synchronously instead of served stale.
/// `emit` rides along on a spawned walk so the walk thread can emit its own
/// background telemetry.
fn decide_discovery_plan(
    floor: &Path,
    key: &Path,
    ttl: std::time::Duration,
    walk_inline: bool,
    emit: Option<&DiscoveryEmit>,
) -> DiscoveryPlan {
    // Phase 1 — under the state lock, MAP OPERATIONS ONLY: read the entry,
    // collect the marker paths with their recorded mtimes, and drop the
    // lock. The stat-only validation itself runs in phase 2 WITHOUT the
    // lock — a process-global lock must never span I/O (the hotpath rule;
    // the stats are bounded — one per recorded marker — but the rule's
    // letter is the letter that keeps the gate honest).
    let snapshot = {
        let mut guard = discovery_state().lock().unwrap_or_else(|p| p.into_inner());
        let st = guard.get_or_insert_with(DiscoveryState::default);
        st.entries.get(key).map(|e| {
            (
                e.roots.clone(),
                e.agents_md.clone(),
                e.markers
                    .iter()
                    .map(|(p, _, m)| (p.clone(), *m))
                    .collect::<Vec<_>>(),
                e.walked_at,
                e.truncated,
                e.visited_entries,
            )
        })
    };

    let Some((roots, agents_md, markers, walked_at, truncated, visited_entries)) = snapshot else {
        // Cold: no entry.
        let mut guard = discovery_state().lock().unwrap_or_else(|p| p.into_inner());
        let st = guard.get_or_insert_with(DiscoveryState::default);
        if let Some(slot) = st.inflight.get(key).cloned() {
            return DiscoveryPlan::JoinWalk(slot);
        }
        let slot = std::sync::Arc::new(WalkSlot::new());
        st.inflight
            .insert(key.to_path_buf(), std::sync::Arc::clone(&slot));
        return DiscoveryPlan::WalkCold {
            floor: floor.to_path_buf(),
            key: key.to_path_buf(),
            slot,
        };
    };

    // Phase 2 — the stat-only validation, NO lock held. Structural
    // freshness is the TTL backstop for markers that APPEARED (mtimes of
    // recorded markers cannot see a new sibling/deep marker). The floor's
    // own mtime is deliberately NOT checked — on a busy workspace it moves
    // whenever a top-level entry appears, which re-entered the walk far
    // more often than every TTL (the pre-recall gateway hang). Cost,
    // stated: a newly created root/AGENTS.md waits for the next refresh;
    // content edits are immediate (body cache).
    let stat_start = std::time::Instant::now();
    let structure_ok = walked_at
        .map(|t| stat_start.duration_since(t) < ttl)
        .unwrap_or(false);
    let markers_ok = markers
        .iter()
        .all(|(p, m)| mtime_secs(p).map(|cur| cur == *m).unwrap_or(false));
    let all_ok = structure_ok && markers_ok;

    // Phase 3 — re-acquire the lock and act on the verdict. The entry may
    // have been replaced (a newer walk published) or flushed while the
    // lock was down: a NEWER walked_at wins — serve the newer snapshot —
    // and a vanished entry falls back to the cold path.
    let mut guard = discovery_state().lock().unwrap_or_else(|p| p.into_inner());
    let st = guard.get_or_insert_with(DiscoveryState::default);
    match st.entries.get(key) {
        Some(e) if e.walked_at != walked_at => {
            // A newer walk published while the stats ran: serve IT.
            return DiscoveryPlan::Hit(
                e.roots.clone(),
                e.agents_md.clone(),
                e.truncated,
                e.visited_entries,
            );
        }
        None => {
            // The entry was flushed while the stats ran: cold path.
            if let Some(slot) = st.inflight.get(key).cloned() {
                return DiscoveryPlan::JoinWalk(slot);
            }
            let slot = std::sync::Arc::new(WalkSlot::new());
            st.inflight
                .insert(key.to_path_buf(), std::sync::Arc::clone(&slot));
            return DiscoveryPlan::WalkCold {
                floor: floor.to_path_buf(),
                key: key.to_path_buf(),
                slot,
            };
        }
        _ => {}
    }
    if all_ok {
        // Stat-only cache hit: NO traversal.
        let stat_millis = stat_start.elapsed().as_millis();
        {
            let mut s = DISCOVERY_STATS.lock().unwrap_or_else(|p| p.into_inner());
            s.stat_hits += 1;
            s.last_stat_millis = stat_millis;
        }
        return DiscoveryPlan::Hit(roots, agents_md, truncated, visited_entries);
    }

    // Invalid (expired TTL or a changed marker): serve the stale snapshot
    // NOW. If no walk is in flight for this floor, kick one — single-
    // flight means at most one walk per floor at any moment.
    let stale_roots = roots.clone();
    let stale_agents = agents_md.clone();
    {
        let mut s = DISCOVERY_STATS.lock().unwrap_or_else(|p| p.into_inner());
        s.stale_serves += 1;
    }
    if st.inflight.contains_key(key) {
        return DiscoveryPlan::ServeStale(stale_roots, stale_agents, truncated, visited_entries);
    }
    let slot = std::sync::Arc::new(WalkSlot::new());
    st.inflight
        .insert(key.to_path_buf(), std::sync::Arc::clone(&slot));
    if walk_inline {
        return DiscoveryPlan::WalkCold {
            floor: floor.to_path_buf(),
            key: key.to_path_buf(),
            slot,
        };
    }
    if !spawn_walk_thread(key.to_path_buf(), floor.to_path_buf(), slot, emit.cloned()) {
        // No walker could be started: drop the registration so later
        // callers kick their own refresh instead of joining a walk that
        // never runs. The served-stale snapshot stands until then.
        slot_complete_and_unregister(key);
    }
    DiscoveryPlan::ServeStale(stale_roots, stale_agents, truncated, visited_entries)
}

/// Spawn the walk on a dedicated thread named for the discovery walks. The
/// thread publishes under a short lock when it finishes; the caller never
/// holds a discovery lock here. `background_emit` rides along so the walk
/// thread emits its own RulesDiscovery event (no turn id, `background: true`)
/// once the walk publishes.
fn spawn_walk_thread(
    key: PathBuf,
    floor: PathBuf,
    slot: std::sync::Arc<WalkSlot>,
    background_emit: Option<DiscoveryEmit>,
) -> bool {
    std::thread::Builder::new()
        .name("rules-discovery-walk".to_string())
        .spawn(move || {
            let (walk_ms, roots, agents_md, truncated, visited_entries) =
                walk_and_publish(&floor, &key, &slot);
            if let Some(emit) = background_emit.as_ref() {
                emit.emit_background_walk(
                    &floor,
                    walk_ms,
                    roots,
                    agents_md,
                    truncated,
                    visited_entries,
                );
            }
        })
        .is_ok()
}

/// Fail-safe for a refresh kick whose thread could not be started: complete
/// the slot (a cold joiner wakes and fails open with an empty read) and drop
/// the registration so later callers re-kick instead of joining a walk that
/// never runs.
fn slot_complete_and_unregister(key: &Path) {
    let mut guard = discovery_state().lock().unwrap_or_else(|p| p.into_inner());
    if let Some(slot) = guard.as_mut().and_then(|st| st.inflight.remove(key)) {
        slot.complete();
    }
}

/// The walk itself: NO discovery lock is held while it runs. Publishes the
/// fresh entry under a short lock, completes the slot (waiters wake and read
/// the entry), then drops the single-flight registration. Returns the walk's
/// duration, the discovered cardinalities, and the walk's truncation (the
/// hard budget backstop) for the walk's own telemetry.
fn walk_and_publish(
    floor: &Path,
    key: &Path,
    slot: &std::sync::Arc<WalkSlot>,
) -> (u128, usize, usize, bool, u64) {
    #[cfg(test)]
    apply_walk_test_slowdown(floor);

    let budget = walk_budget_in_effect(floor);
    let start = std::time::Instant::now();
    let outcome = walk_floor_bounded(floor, SHALLOW_ROOT_SCAN_DEPTH, budget);
    let walk_millis = start.elapsed().as_millis();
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
            "rules discovery walk truncated at its budget; the served manifest is partial"
        );
    }
    {
        let mut s = DISCOVERY_STATS.lock().unwrap_or_else(|p| p.into_inner());
        s.walks += 1;
        s.walk_millis += walk_millis;
    }
    let marker_entries: Vec<(PathBuf, MarkerKind, u64)> = outcome
        .markers
        .into_iter()
        .map(|(p, k)| {
            let m = mtime_secs(&p).unwrap_or(0);
            (p, k, m)
        })
        .collect();
    {
        let mut guard = discovery_state().lock().unwrap_or_else(|p| p.into_inner());
        let st = guard.get_or_insert_with(DiscoveryState::default);
        st.entries.insert(
            key.to_path_buf(),
            DiscoveryEntry {
                markers: marker_entries,
                roots: outcome.roots.clone(),
                agents_md: outcome.agents_md.clone(),
                walked_at: Some(start),
                truncated: outcome.truncated,
                visited_entries: outcome.visited_entries,
            },
        );
        if st.entries.len() > DISCOVERY_CACHE_CAPACITY {
            st.entries.clear();
        }
    }
    // Complete BEFORE dropping the registration: a caller that races in
    // between finds either the slot (and joins) or the fresh entry (a hit).
    slot.complete();
    let mut guard = discovery_state().lock().unwrap_or_else(|p| p.into_inner());
    if let Some(st) = guard.as_mut() {
        st.inflight.remove(key);
    }
    (
        walk_millis,
        outcome.roots.len(),
        outcome.agents_md.len(),
        outcome.truncated,
        outcome.visited_entries,
    )
}

/// Read the entry a completed walk published. Unreachable-empty in practice
/// (the walk publishes BEFORE completing its slot): fail open with no
/// injection rather than guess.
fn read_published(key: &Path) -> DiscoveryRead {
    let guard = discovery_state().lock().unwrap_or_else(|p| p.into_inner());
    if let Some(st) = guard.as_ref()
        && let Some(e) = st.entries.get(key)
    {
        return DiscoveryRead {
            roots: e.roots.clone(),
            agents_md: e.agents_md.clone(),
            truncated: e.truncated,
            visited_entries: e.visited_entries,
            ..DiscoveryRead::default()
        };
    }
    DiscoveryRead::default()
}

/// The blocking discovery read for a caller that ALREADY runs on a dedicated
/// thread (the daemon startup warm): an expired entry is refreshed inline
/// (the walk happens on this thread, off every async worker) instead of being
/// served stale. A turn racing the warm joins the same single-flight slot.
fn discover_floor_blocking(floor: &Path) -> DiscoveryRead {
    discover_floor_core(floor, DISCOVERY_CACHE_TTL, true, None)
}

/// Warm the discovery cache for one workspace floor.
///
/// Called from daemon startup (in a background thread, once per configured
/// agent workspace) so the FIRST turn of a fresh pod finds a populated cache
/// instead of paying the bounded walk. Idempotent and best-effort: a floor
/// that vanished between config load and the warm is simply skipped, and a
/// failing walk leaves the cache empty for the turn to fill. The walk runs
/// HERE, on this dedicated thread; a turn that arrives mid-warm joins the
/// same single-flight walk instead of starting another.
pub fn warm_discovery(floor: &Path) {
    if !floor.is_dir() {
        return;
    }
    let start = std::time::Instant::now();
    // Snapshot mode: warm the maintained floor state (the cold build runs
    // on its dedicated thread; this warm thread joins it).
    {
        let st = super::rules_snapshot::snapshot_state();
        if st.mode() == zeroclaw_infra::fsnapshot::SnapshotMode::Watching {
            let read = st.read_floor(floor, DISCOVERY_CACHE_TTL, None);
            if read.is_some() {
                ::zeroclaw_log::record!(
                    INFO,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Load)
                        .with_attrs(::serde_json::json!({
                            "hook": "rules",
                            "event": "discovery-warm",
                            "engine": "snapshot",
                            "floor": floor.display().to_string(),
                            "warm_millis": start.elapsed().as_millis(),
                        })),
                    "rules discovery cache warmed at startup"
                );
                return;
            }
            // The snapshot could not serve in time: fall through to the
            // V45 warm (which also populates the V45 fallback state).
        }
    }
    let read = discover_floor_blocking(floor);
    if read.walked {
        ::zeroclaw_log::record!(
            INFO,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Load).with_attrs(
                ::serde_json::json!({
                    "hook": "rules",
                    "event": "discovery-warm",
                    "floor": floor.display().to_string(),
                    "roots": read.roots.len(),
                    "agents_md": read.agents_md.len(),
                    "warm_millis": start.elapsed().as_millis(),
                })
            ),
            "rules discovery cache warmed at startup"
        );
    }
}

/// Test-only: the V45 warm, WITHOUT the snapshot consult — the fallback
/// engine's tests pin ITS warm path (the production `warm_discovery` tries
/// the snapshot first when the process-global state is watching).
#[cfg(test)]
fn warm_discovery_engine(floor: &Path) {
    if !floor.is_dir() {
        return;
    }
    let read = discover_floor_blocking(floor);
    let _ = read;
}

// ── Test-only walk seams (never compiled into production) ───────

/// The tests' read entry: the real discovery engine with no telemetry, in
/// the `(roots, agents_md, walked)` tuple shape the discovery tests
/// destructure. Production callers use [`discover_floor_core`] directly.
#[cfg(test)]
fn discover_floor_read_tuple(floor: &Path, ttl: Duration) -> (Vec<PathBuf>, Vec<PathBuf>, bool) {
    let r = discover_floor_core(floor, ttl, false, None);
    (r.roots, r.agents_md, r.walked)
}

/// Test seam: one slow walk for ONE floor, consumed by the walk that runs it.
/// Lets a test hold a walk "in flight" deterministically instead of racing a
/// wall clock. Keyed by the exact floor path the test passes.
#[cfg(test)]
static WALK_TEST_SLOWDOWN: Mutex<Option<(PathBuf, Duration)>> = Mutex::new(None);

#[cfg(test)]
fn walk_floor_test_slowdown_set(floor: &Path, d: Duration) {
    *WALK_TEST_SLOWDOWN.lock().unwrap_or_else(|p| p.into_inner()) = Some((floor.to_path_buf(), d));
}

/// Consume the seam: sleeps once when this walk is the one the test slowed.
#[cfg(test)]
fn apply_walk_test_slowdown(floor: &Path) {
    let hit = WALK_TEST_SLOWDOWN
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .as_ref()
        .map(|(p, d)| (p == floor, *d))
        .filter(|(matches, _)| *matches)
        .map(|(_, d)| d);
    if let Some(d) = hit {
        std::thread::sleep(d);
        *WALK_TEST_SLOWDOWN.lock().unwrap_or_else(|p| p.into_inner()) = None;
    }
}

#[cfg(test)]
fn discovery_inflight_contains(floor: &Path) -> bool {
    let key = canon(floor);
    let guard = discovery_state().lock().unwrap_or_else(|p| p.into_inner());
    guard
        .as_ref()
        .map(|st| st.inflight.contains_key(&key))
        .unwrap_or(false)
}

#[cfg(test)]
fn discovery_wait_walk_done(floor: &Path, max: Duration) -> bool {
    let key = canon(floor);
    let deadline = std::time::Instant::now() + max;
    loop {
        {
            let guard = discovery_state().lock().unwrap_or_else(|p| p.into_inner());
            if guard
                .as_ref()
                .map(|st| !st.inflight.contains_key(&key))
                .unwrap_or(true)
            {
                return true;
            }
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

// ── The in-play registry (process-global, LRU/TTL) ──────────────

const SESSION_REGISTRY_CAPACITY: usize = 256;
const SESSION_TTL_SECS: u64 = 24 * 60 * 60; // 24h

/// A session's in-play set: ordered, deduped, capped at `in_play_paths`.
#[derive(Debug, Clone, Default)]
struct SessionInPlay {
    paths: Vec<String>,
    last_seen_secs: u64,
}

/// Process-global registry keyed `(alias, session_id) → SessionInPlay`, LRU/
/// TTL evicted. Shared across the three `HookRunner::from_root_config` sites
/// so tool events populate the in-play set the prompt build reads regardless
/// of which runner instance dispatches them.
///
/// `delivered_roots` carries the once-per-session repo-root `AGENTS.md`
/// delivery set (§4.10), keyed by the SAME `(alias, session_id)` as the
/// in-play set — the spec's single session registry. Each value holds the
/// canonicalised repo-root `AGENTS.md` paths already delivered this session.
struct Registry {
    sessions: HashMap<(String, String), SessionInPlay>,
    delivered_roots: HashMap<(String, String), HashSet<String>>,
    /// Monotonic per-session epoch bumped every time a repo-root AGENTS.md
    /// joins the delivered set: the render memo's key carries it, so a memo
    /// hit can never serve a block built before this session's latest
    /// once-per-session delivery.
    delivered_epochs: HashMap<(String, String), u64>,
    order: Vec<(String, String)>,
}

static REGISTRY: Mutex<Option<Registry>> = Mutex::new(None);

fn registry_inner() -> &'static Mutex<Option<Registry>> {
    &REGISTRY
}

fn with_registry<T>(f: impl FnOnce(&mut Registry) -> T) -> T {
    let mut guard = registry_inner().lock().unwrap_or_else(|p| p.into_inner());
    let reg = guard.get_or_insert_with(|| Registry {
        sessions: HashMap::new(),
        delivered_roots: HashMap::new(),
        delivered_epochs: HashMap::new(),
        order: Vec::new(),
    });
    f(reg)
}

impl Registry {
    fn record_in_play(&mut self, alias: &str, session_id: &str, path: &str, cap: usize, now: u64) {
        let key = (alias.to_string(), session_id.to_string());
        let entry = self.sessions.entry(key.clone()).or_default();
        entry.last_seen_secs = now;
        if !entry.paths.iter().any(|p| p == path) {
            entry.paths.push(path.to_string());
        }
        if entry.paths.len() > cap {
            let overflow = entry.paths.len() - cap;
            entry.paths.drain(0..overflow);
        }
        self.touch(&key);
    }

    fn in_play(&mut self, alias: &str, session_id: &str, now: u64) -> Vec<String> {
        let key = (alias.to_string(), session_id.to_string());
        // TTL eviction.
        self.sessions
            .retain(|_, entry| now.saturating_sub(entry.last_seen_secs) <= SESSION_TTL_SECS);
        self.order.retain(|k| self.sessions.contains_key(k));
        let found = match self.sessions.get_mut(&key) {
            Some(entry) => {
                entry.last_seen_secs = now;
                Some(entry.paths.clone())
            }
            None => None,
        };
        if found.is_some() {
            self.touch(&key);
        }
        found.unwrap_or_default()
    }

    fn touch(&mut self, key: &(String, String)) {
        self.order.retain(|k| k != key);
        self.order.push(key.clone());
        while self.order.len() > SESSION_REGISTRY_CAPACITY {
            if let Some(evicted) = self.order.first().cloned() {
                self.sessions.remove(&evicted);
                self.delivered_roots.remove(&evicted);
                self.order.remove(0);
            } else {
                break;
            }
        }
    }

    /// Record that a repo-root `AGENTS.md` path was delivered this session.
    fn record_delivered_root(&mut self, alias: &str, session_id: &str, path: &str) {
        let key = (alias.to_string(), session_id.to_string());
        let set = self.delivered_roots.entry(key.clone()).or_default();
        if set.insert(path.to_string()) {
            // A NEW delivery: bump the epoch so memo keys built before it
            // stop matching (the block they froze lacks this body).
            let epoch = self.delivered_epochs.entry(key.clone()).or_default();
            *epoch = epoch.saturating_add(1);
        }
        self.touch(&key);
    }

    /// The session's delivery epoch (the render memo key's member).
    fn delivered_epoch(&self, alias: &str, session_id: &str) -> u64 {
        self.delivered_epochs
            .get(&(alias.to_string(), session_id.to_string()))
            .copied()
            .unwrap_or(0)
    }

    /// Whether a repo-root `AGENTS.md` path was already delivered this session.
    fn root_delivered(&mut self, alias: &str, session_id: &str, path: &str) -> bool {
        let key = (alias.to_string(), session_id.to_string());
        self.delivered_roots
            .get(&key)
            .map(|set| set.contains(path))
            .unwrap_or(false)
    }
}

/// Record an attributed path into the in-play set (attach trigger only).
fn record_in_play_path(alias: &str, session_id: &str, path: &str, cap: usize) {
    let now = now_secs();
    with_registry(|reg| reg.record_in_play(alias, session_id, path, cap, now));
}

fn read_in_play_paths(alias: &str, session_id: &str) -> Vec<String> {
    let now = now_secs();
    with_registry(|reg| reg.in_play(alias, session_id, now))
}

/// Mark a repo-root `AGENTS.md` as delivered this session (§4.10 once-per-
/// session delivery, tracked in the same registry key as the in-play set).
fn record_root_agents_delivered(alias: &str, session_id: &str, path: &str) {
    with_registry(|reg| reg.record_delivered_root(alias, session_id, path));
}

fn root_agents_delivered(alias: &str, session_id: &str, path: &str) -> bool {
    with_registry(|reg| reg.root_delivered(alias, session_id, path))
}

/// The session's delivered-roots epoch (render-memo key member).
fn delivered_roots_epoch(alias: &str, session_id: &str) -> u64 {
    with_registry(|reg| reg.delivered_epoch(alias, session_id))
}

// ── Tool-arg path extraction (best-effort) ──────────────────────

const WRITE_TOOLS: &[&str] = &[
    "file_write",
    "file_edit",
    "edit",
    "apply_patch",
    "write",
    "create_file",
    "file_replace",
];
const READ_TOOLS: &[&str] = &["file_read", "read", "read_file", "glob_search"];

fn is_write_tool(tool: &str) -> bool {
    WRITE_TOOLS.iter().any(|t| t.eq_ignore_ascii_case(tool))
}

fn is_read_tool(tool: &str) -> bool {
    READ_TOOLS.iter().any(|t| t.eq_ignore_ascii_case(tool))
}

/// Extract the best candidate path from a tool call's arguments.
///
/// Write/edit tools: the `path` / `file_path` / `file` argument is
/// authoritative (the attach trigger). Read tools: recorded but treated as
/// resolution-only by the caller. `shell`/`bash`: best-effort workspace-
/// relative path tokens (`/path` or `./relative` or `.md`/`.rs`/… suffixes).
fn extract_path(tool: &str, args: &serde_json::Value) -> Option<String> {
    if is_write_tool(tool) || is_read_tool(tool) {
        if let Some(obj) = args.as_object() {
            for key in ["path", "file_path", "file", "filename", "target"] {
                if let Some(v) = obj.get(key).and_then(|v| v.as_str())
                    && !v.trim().is_empty()
                {
                    return Some(v.to_string());
                }
            }
        }
        return None;
    }
    if tool.eq_ignore_ascii_case("shell") || tool.eq_ignore_ascii_case("bash") {
        // Argument keys differ by tool: `command` or `cmd`.
        let obj = match args {
            serde_json::Value::String(s) => return extract_path_from_cmd(s),
            serde_json::Value::Object(obj) => obj,
            _ => return None,
        };
        let cmd = obj
            .get("command")
            .or_else(|| obj.get("cmd"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        return extract_path_from_cmd(cmd);
    }
    None
}

/// Extract a plausible path token from a shell command string.
fn extract_path_from_cmd(cmd: &str) -> Option<String> {
    for token in cmd.split_whitespace() {
        let t = token.trim_matches(|c| c == '"' || c == '\'' || c == '`');
        if t.is_empty() {
            continue;
        }
        let looks_like_path = t.starts_with('/')
            || t.starts_with("./")
            || t.starts_with("../")
            || [
                ".md", ".rs", ".toml", ".yml", ".yaml", ".json", ".py", ".ts", ".go", ".sh",
            ]
            .iter()
            .any(|ext| t.contains(ext));
        if looks_like_path {
            return Some(t.to_string());
        }
    }
    None
}

// ── The hook ────────────────────────────────────────────────────

/// The rules builtin hook handler.
///
/// Stateless on the instance by design: the three `HookRunner::from_root_config`
/// construction sites each build one, and all shared state lives in the
/// process-global [`registry`] keyed `(alias, session_id)`.
pub struct RulesHook {
    config: RulesHookConfig,
}

impl RulesHook {
    pub fn new(config: RulesHookConfig) -> Self {
        Self { config }
    }

    /// Register the turn → (alias, session) correlation so later tool events
    /// (keyed only by `turn_id:iteration:call_index`) attribute to this
    /// session's in-play set.
    fn record_turn(&self, ctx: &PromptBuildHookContext) {
        record_turn_session(ctx.turn_id(), ctx.alias(), ctx.session_id());
    }

    /// Discover rules across the active scopes and return them ordered
    /// scopes-first (global → workspace → repo), deduped by `name` later.
    fn discover(&self, ctx: &PromptBuildHookContext, agg: &mut DiscoveryAgg) -> Vec<Rule> {
        // Snapshot mode: the event-maintained state serves every scope.
        if self.config.snapshot_enabled
            && let Some(rules) = self.discover_via_snapshot(ctx, agg)
        {
            return rules;
        }
        let mut rules: Vec<Rule> = Vec::new();

        // Global scope (absolute path).
        if !self.config.global_dir.is_empty() {
            let dir = PathBuf::from(&self.config.global_dir);
            if dir.is_dir() {
                for p in scan_rules_dir(&dir) {
                    if let Some(rule) = self.load_rule(&p, "global".to_string(), &dir) {
                        rules.push(rule);
                    }
                }
            } else {
                // Whole dir missing: degrade to no global scope (logged once).
                log_once(
                    &format!("rules-global-dir-missing:{}", self.config.global_dir),
                    "rules hook: global rules dir missing; skipping global scope",
                );
            }
        }

        // Workspace scope (workspace-relative).
        let ws_dir = ctx.workspace().join(&self.config.workspace_dir);
        if ws_dir.is_dir() {
            for p in scan_rules_dir(&ws_dir) {
                if let Some(rule) = self.load_rule(&p, "workspace".to_string(), &ws_dir) {
                    rules.push(rule);
                }
            }
        }

        // Repo scope (dynamic, from the working dir of in-play paths first,
        // then the session workspace).
        if self.config.repo_discovery {
            let repo_roots = self.resolve_repo_roots(ctx, agg);
            for root in repo_roots {
                let rules_root = root.join(".agents").join("rules");
                if rules_root.is_dir() {
                    for p in scan_rules_dir(&rules_root) {
                        if let Some(rule) =
                            self.load_rule(&p, format!("repo:{}", root.display()), &rules_root)
                        {
                            rules.push(rule);
                        }
                    }
                }
            }
        }

        rules
    }

    fn resolve_repo_roots(
        &self,
        ctx: &PromptBuildHookContext,
        agg: &mut DiscoveryAgg,
    ) -> Vec<PathBuf> {
        // Snapshot mode: the maintained roots + the in-memory root map.
        if self.config.snapshot_enabled
            && let Some(roots) = self.resolve_repo_roots_via_snapshot(ctx, agg)
        {
            return roots;
        }
        let mut seen: HashSet<PathBuf> = HashSet::new();
        let mut roots: Vec<PathBuf> = Vec::new();

        // 1. Session workspace / working directory first (the turn-1 corpus).
        let ws = ctx.workspace();
        // Fast path: the bounded, mtime-cached walker finds every candidate
        // repo root below the workspace floor WITHOUT a full tree walk, and
        // stats-only on unchanged turns. The read's telemetry (cache/walk
        // outcome, blocked time) rides the turn's observer when one is
        // attached, and aggregates into the build's DiscoveryAgg.
        let emit = DiscoveryEmit::from_ctx(ctx);
        let ttl = std::time::Duration::from_secs(
            self.config.discovery_ttl_secs.max(MIN_DISCOVERY_TTL_SECS),
        );
        let read = discover_floor_core(ws, ttl, false, emit.as_ref());
        agg.absorb(&read);
        for root in &read.roots {
            if seen.insert(root.clone()) {
                roots.push(root.clone());
            }
        }
        // Fallback: git rev-parse for the workspace itself (covers a floor
        // that IS a repo but whose `.git`/`.agents/rules` marker is unusual,
        // and the ancestor `.agents/rules` case).
        if let Some(root) = resolve_repo_root(ws)
            && seen.insert(root.clone())
        {
            roots.push(root);
        }

        // 2. Refine by in-play paths that point into another repo.
        let in_play = read_in_play_paths(ctx.alias(), ctx.session_id());
        for path in in_play {
            let p = Path::new(&path);
            // In-play paths come from tool args and are usually WORKSPACE-
            // RELATIVE (e.g. `demo-repo/HELLO.md`); the daemon's CWD is not the
            // agent workspace, so a bare relative path resolves against the
            // wrong root (or fails) and the nested repo is never found. Anchor
            // relative paths to the session workspace before probing.
            let anchored = if p.is_absolute() {
                p.to_path_buf()
            } else {
                ctx.workspace().join(p)
            };
            let dir = if anchored.is_file() {
                anchored.parent().map(Path::to_path_buf).unwrap_or_default()
            } else {
                anchored
            };
            if let Some(root) = resolve_repo_root(&dir)
                && seen.insert(root.clone())
                && roots.len() < self.config.repo_roots_max as usize
            {
                roots.push(root);
            }
        }

        // 3. Most-recently-modified first; overflow logged.
        roots.sort_by_key(|r| {
            let rules_dir = r.join(".agents").join("rules");
            let mtime = std::fs::metadata(&rules_dir)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .unwrap_or(0);
            std::cmp::Reverse(mtime)
        });
        if roots.len() > self.config.repo_roots_max as usize {
            log_once(
                "rules-repo-roots-overflow",
                "rules hook: repo roots exceed repo_roots_max; truncating",
            );
            roots.truncate(self.config.repo_roots_max as usize);
        }
        roots
    }

    fn load_rule(&self, path: &Path, scope: String, scope_root: &Path) -> Option<Rule> {
        // Per-file body cache, keyed by (path, mtime NANOSECONDS, size): on a
        // hit the parsed frontmatter + body are served WITHOUT reading the
        // file; on a miss (first load, mtime/size moved, or a new file) the
        // file is read + parsed once and inserted. The rules-dir LISTING is
        // never cached — `scan_rules_dir` re-reads the directory every turn,
        // so an ADDED file is simply a new miss and a REMOVED one stops being
        // listed. Residual staleness window: content changes while BOTH the
        // nanosecond mtime and the byte size stay identical — unreachable in
        // practice.
        let stamp = body_cache_stamp(path);
        if let Some((nanos, size)) = stamp {
            // The cache lock guards map operations ONLY: clone the hit and
            // drop the guard BEFORE any file read — a lock guard alive across
            // blocking I/O is the hotpath stall class the
            // hotpath_blocking_lock_gate.py freezes.
            let cached_hit = RULE_BODY_CACHE
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_ref()
                .and_then(|map| map.get(path))
                .filter(|cached| cached.mtime_nanos == nanos && cached.size == size)
                .map(|cached| (cached.frontmatter.clone(), cached.body.clone()));
            if let Some((frontmatter, body)) = cached_hit {
                // Cache hit: serve the parsed pieces WITHOUT reading the file.
                record_body_hit();
                // Scope-relative depth (path components) drives deepest-wins
                // dedup.
                let depth = path
                    .strip_prefix(scope_root)
                    .map(|rel| rel.components().count())
                    .unwrap_or(0);
                return Some(Rule {
                    path: path.to_path_buf(),
                    frontmatter,
                    scope,
                    mtime_secs: (nanos / 1_000_000_000) as u64,
                    body,
                    depth,
                });
            }
        }
        record_body_miss();
        let Ok(raw) = std::fs::read_to_string(path) else {
            // Unreadable file: skip, log once per condition.
            log_once(
                &format!("rules-unreadable:{}", path.display()),
                "rules hook: unreadable rules file skipped",
            );
            return None;
        };
        let (fm_yaml, body) = match split_frontmatter(&raw) {
            Some((fm, body)) => (fm.to_string(), body.to_string()),
            None => {
                // No frontmatter: skip (the corpus requires name/description).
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
        if let Some((nanos, size)) = stamp {
            let mut cache = RULE_BODY_CACHE.lock().unwrap_or_else(|p| p.into_inner());
            let map = cache.get_or_insert_with(HashMap::new);
            map.insert(
                path.to_path_buf(),
                CachedRule {
                    mtime_nanos: nanos,
                    size,
                    frontmatter: frontmatter.clone(),
                    body: body.clone(),
                },
            );
            if map.len() > BODY_CACHE_CAPACITY {
                map.clear();
            }
        }
        // Scope-relative depth (path components) drives deepest-wins dedup.
        let depth = path
            .strip_prefix(scope_root)
            .map(|rel| rel.components().count())
            .unwrap_or(0);
        Some(Rule {
            path: path.to_path_buf(),
            frontmatter,
            scope,
            mtime_secs: stamp.map_or(0, |(nanos, _)| (nanos / 1_000_000_000) as u64),
            body,
            depth,
        })
    }

    /// Build the deduped union of rules across scopes, repo instance wins over
    /// shared copy when both are active; within a scope, the deepest (most
    /// nested) scope-relative path wins and the winner is logged (N4/§4.10).
    fn dedup_by_name(&self, rules: Vec<Rule>) -> Vec<Rule> {
        let mut by_name: HashMap<String, Rule> = HashMap::new();
        for rule in rules {
            let name = rule.name().to_string();
            if name.is_empty() {
                continue;
            }
            let replace = match by_name.get(&name) {
                None => true,
                Some(existing) => {
                    let is_repo = rule.scope.starts_with("repo:");
                    let existing_is_repo = existing.scope.starts_with("repo:");
                    if is_repo && !existing_is_repo {
                        // Repo instance beats a global/workspace shared copy.
                        true
                    } else if !is_repo && existing_is_repo {
                        // A shared copy never displaces a repo instance.
                        false
                    } else if rule.scope == existing.scope {
                        // Same scope: deepest scope-relative path wins (N4).
                        let deeper = rule.depth > existing.depth;
                        if deeper {
                            log_once(
                                &format!("rules-deepest-wins:{name}"),
                                &format!(
                                    "rules hook: same name '{name}' at depth {} overrides depth {} in scope '{}'",
                                    rule.depth, existing.depth, rule.scope
                                ),
                            );
                        }
                        deeper
                    } else {
                        // Different non-repo scopes (global vs workspace): the
                        // first discovery order wins (global comes first).
                        false
                    }
                }
            };
            if replace {
                by_name.insert(name, rule.clone());
            }
        }
        let mut out: Vec<Rule> = by_name.into_values().collect();
        out.sort_by(|a, b| a.scope.cmp(&b.scope).then(a.name().cmp(b.name())));
        out
    }

    /// Render the manifest + core block, bounded by `manifest_budget`.
    fn render_manifest(&self, rules: &[Rule]) -> String {
        let mut instructions = String::from("<instructions>\n");
        instructions.push_str(
            "Here is a list of instruction files that contain rules for working with this repo.\n",
        );
        instructions.push_str(
            "When an instruction file applies to your task (based on its description or applyTo\n",
        );
        instructions.push_str(
            "pattern), follow it. If the content is not already included, read the file before\n",
        );
        instructions
            .push_str("proceeding. Only load instruction files relevant to the current task.\n");
        instructions.push_str(
            "When modifying or creating files, check for instructions whose applyTo matches.\n",
        );

        let mut core_lines: Vec<String> = Vec::new();
        for rule in rules {
            let name = rule.name();
            instructions.push_str("<instruction>\n");
            // Pod-form: emit the rule's file name (basename, i.e. its `name`),
            // not the absolute on-disk path. The absolute path is noisy and
            // inflates the manifest (~25 chars × N rules) well past
            // `manifest_budget` for the global scope — the spec's measured
            // 6.8k assumed relative paths. The agent reads the rule by name
            // from its active scopes.
            instructions.push_str(&format!("<file>{name}.md</file>\n"));
            instructions.push_str(&format!(
                "<description>{}</description>\n",
                rule.frontmatter.description
            ));
            if !rule.frontmatter.apply_to.is_empty() {
                instructions.push_str(&format!(
                    "<applyTo>{}</applyTo>\n",
                    rule.frontmatter.apply_to.join(", ")
                ));
            }
            instructions.push_str("</instruction>\n");
            if rule.frontmatter.core {
                // Port the `rules-bind` toggle extraction (§4.4): only the
                // lines INSIDE the `<!-- core -->` markers are eager-injected
                // as the core block — NOT the rule's full body (the defect: the
                // full body of every `core: true` rule was injected, inflating
                // the core block to ~47k chars and truncating it to ~1%,
                // falsifying the "core never skipped" guarantee). An odd marker
                // count or a `core: true` rule with no markers contributes
                // nothing (fail-open, never capture-to-EOF).
                if let Some(block) = extract_core_block(&rule.body)
                    && !block.is_empty()
                {
                    // Match the plugin's format: a `<!-- from <name> -->`
                    // comment prefix, then the extracted block.
                    core_lines.push(format!("<!-- from {name} -->"));
                    core_lines.push(block);
                }
            }
        }
        instructions.push_str("</instructions>\n");

        let mut out = instructions;
        if !core_lines.is_empty() {
            out.push_str("\n## Core (never skipped)\n");
            for line in &core_lines {
                out.push_str(line);
                out.push('\n');
            }
        }
        out
    }

    /// Deterministically attach rule bodies for the turn, bounded by
    /// `attach_budget`.
    fn build_attach_block(
        &self,
        rules: &[Rule],
        alias: &str,
        session_id: &str,
    ) -> (String, usize, usize) {
        let in_play: Vec<String> = read_in_play_paths(alias, session_id);
        let (in_play_matched, agent_scoped) = partition_attach_rules(rules, alias, &in_play);

        // Ordering: in-play (location-specific) rules FIRST, then agent-scoped;
        // within each, core first, then most-recently-modified.
        //
        // The spec's §4.5 "agent-scoped outranks in-play" orders *precedence for
        // equal-budget readers*, but the G2 guarantee is zero SILENT law loss:
        // an always-on agent-scoped rule (the relocated SOUL appendix, often
        // several KB each) must not crowd the budget so far that the specific
        // law for the file the session just edited is dropped to zero — the
        // edit-triggered rule is the more specific, contextual signal. In-play
        // bodies attach first so they are never starved; agent-scoped bodies
        // fill the remainder and are head-truncated when over budget.
        let order_key = |r: &&Rule| {
            (
                if r.frontmatter.core { 0u8 } else { 1u8 },
                std::cmp::Reverse(r.mtime_secs),
            )
        };
        let mut in_play_matched = in_play_matched;
        let mut agent_scoped = agent_scoped;
        in_play_matched.sort_by_key(order_key);
        agent_scoped.sort_by_key(order_key);

        let mut out = String::new();
        let mut attached_chars = 0usize;
        let mut attached_count = 0usize;

        let budget = self.config.attach_budget;
        for rule in in_play_matched.into_iter().chain(agent_scoped) {
            let block = format!("\n### {} ({})\n{}", rule.name(), rule.scope, rule.body);
            if out.is_empty() {
                out.push_str("\n## Attached — files in play this session\n");
            }
            if attached_chars + block.len() > budget {
                // Head-fit: if the whole block exceeds the remaining budget,
                // append a head-truncated slice with an explicit note.
                let remaining = budget.saturating_sub(attached_chars);
                if remaining < 64 {
                    break;
                }
                let head = head_truncate(&block, remaining);
                out.push_str(head);
                out.push_str("\n[... attached rule body truncated]\n");
                attached_chars = budget;
                break;
            }
            out.push_str(&block);
            attached_chars += block.len();
            attached_count += 1;
        }

        (out, attached_count, attached_chars)
    }

    /// Discover `AGENTS.md` delivery items across the active scopes (§4.10).
    ///
    /// Repo scopes contribute their ROOT `AGENTS.md` (deliver once per session)
    /// plus every NESTED `AGENTS.md` (implicit `applyTo: <dir>/**` attach). The
    /// workspace contributes only its NESTED `AGENTS.md` files: the workspace
    /// ROOT `AGENTS.md` is the engine bootstrap file and is never re-listed.
    /// Discovered files are deduped by canonicalised path so a repo root that
    /// coincides with the workspace floor is not listed twice.
    fn discover_agents_md(
        &self,
        ctx: &PromptBuildHookContext,
        agg: &mut DiscoveryAgg,
    ) -> Vec<AgentsMd> {
        let roots = if self.config.repo_discovery {
            self.resolve_repo_roots(ctx, agg)
        } else {
            Vec::new()
        };
        let emit = DiscoveryEmit::from_ctx(ctx);
        // The seeds for the on-demand nested markers: the session's in-play
        // paths, anchored to the workspace exactly as the root refiner does.
        let seeds: Vec<PathBuf> = read_in_play_paths(ctx.alias(), ctx.session_id())
            .into_iter()
            .map(|p| {
                let path = Path::new(&p);
                if path.is_absolute() {
                    path.to_path_buf()
                } else {
                    ctx.workspace().join(path)
                }
            })
            .collect();
        self.discover_agents_md_from_roots(roots, ctx.workspace(), &seeds, agg, emit.as_ref())
    }

    /// The deterministic part of AGENTS.md discovery: given the resolved repo
    /// roots + the workspace, classify root vs nested and dedupe. Separated
    /// from [`Self::discover_agents_md`] so the classification law (repo-first,
    /// deepest-first, canonical dedup) is unit-testable without the
    /// process-global in-play registry.
    fn discover_agents_md_from_roots(
        &self,
        roots: Vec<PathBuf>,
        ws: &Path,
        seeds: &[PathBuf],
        agg: &mut DiscoveryAgg,
        emit: Option<&DiscoveryEmit>,
    ) -> Vec<AgentsMd> {
        // Snapshot mode: the maintained floor state + the body catalog.
        if self.config.snapshot_enabled
            && let Some(out) =
                self.discover_agents_md_via_snapshot(roots.clone(), ws, seeds, agg, emit)
        {
            return out;
        }
        let mut out: Vec<AgentsMd> = Vec::new();
        // Dedupe by CANONICALISED path: a repo root from `git rev-parse` is
        // canonical (macOS `/var` → `/private/var`), while the workspace path
        // may not be — the same on-disk file must not be listed twice.
        let mut seen: HashSet<PathBuf> = HashSet::new();
        let canon = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());

        // The workspace floor's AGENTS.md set comes from the SAME bounded,
        // mtime-cached walk the root finder uses — no second full scan here.
        // `is_root` is recomputed per path relative to a resolved repo root or
        // the workspace floor below.
        let floor_agents = discover_floor_core(
            ws,
            std::time::Duration::from_secs(
                self.config.discovery_ttl_secs.max(MIN_DISCOVERY_TTL_SECS),
            ),
            false,
            emit,
        );
        agg.absorb(&floor_agents);
        let mut floor_agents = floor_agents.agents_md;
        // The scan-shaping contract: the shallow walk stopped at repo roots,
        // so markers BELOW a root (a subproject's AGENTS.md) come from the
        // session's in-play paths — walk up each anchored seed to the floor.
        let (_, ancestral_agents) = collect_ancestral_markers(ws, seeds);
        floor_agents.extend(ancestral_agents);
        let ws_canon = canon(ws);
        // Canonicalise each discovered AGENTS.md ONCE (not per repo root): the
        // filter below then does pure path-prefix comparisons, so a workspace
        // with many nested `AGENTS.md` files × several repo roots costs a few
        // hundred `canonicalize` calls instead of `agents × roots`.
        let floor_agents_canon: Vec<(PathBuf, PathBuf)> =
            floor_agents.iter().map(|p| (canon(p), p.clone())).collect();

        // Repo scopes FIRST — root + nested AGENTS.md. A repo root that is also
        // a workspace subdirectory must keep its repo-root classification
        // (deliver-once-per-session), so the repo scan claims the path before
        // the workspace nested scan can mis-classify it. Deeper roots claim
        // first (an inner repo's own root AGENTS.md is root, not parent-nested).
        let mut roots = roots;
        roots.sort_by_key(|r| std::cmp::Reverse(r.components().count()));
        for root in roots {
            if !root.is_dir() {
                continue;
            }
            let root_canon = canon(&root);
            // For a root under the workspace floor, its AGENTS.md files are
            // already in `floor_agents` (the floor walk covers the subtree).
            // For a root OUTSIDE the floor (an in-play absolute path into
            // another checkout), scan it directly.
            let candidates: Vec<(PathBuf, bool)> = if root_canon.starts_with(&ws_canon) {
                floor_agents_canon
                    .iter()
                    .filter(|(canon_p, _)| canon_p.starts_with(&root_canon))
                    .map(|(canon_p, p)| {
                        let is_root = canon_p
                            .parent()
                            .map(|d| d == root_canon.as_path())
                            .unwrap_or(false);
                        (p.clone(), is_root)
                    })
                    .collect()
            } else {
                scan_agents_md(&root)
            };
            for (path, is_root) in candidates {
                if let Some(md) =
                    self.load_agents_md(&path, format!("repo:{}", root.display()), is_root)
                    && seen.insert(canon(&path))
                {
                    out.push(md);
                }
            }
        }

        // Workspace scope — nested AGENTS.md only (root = engine bootstrap),
        // and only when the repo scope above has not already claimed the path.
        if ws.is_dir() {
            for (canon_p, path) in &floor_agents_canon {
                let is_root = canon_p
                    .parent()
                    .map(|d| d == ws_canon.as_path())
                    .unwrap_or(false);
                if is_root {
                    continue; // engine bootstrap, never re-listed
                }
                if let Some(md) = self.load_agents_md(path, "workspace".to_string(), false)
                    && seen.insert(canon_p.clone())
                {
                    out.push(md);
                }
            }
        }

        out.sort_by(|a, b| a.scope.cmp(&b.scope).then(a.path.cmp(&b.path)));
        out
    }

    fn load_agents_md(&self, path: &Path, scope: String, is_root: bool) -> Option<AgentsMd> {
        // Per-file body cache (see `load_rule` for the contract).
        let stamp = body_cache_stamp(path);
        if let Some((nanos, size)) = stamp {
            // The cache lock guards map operations ONLY: clone the hit and
            // drop the guard BEFORE any file read (see `load_rule`).
            let cached_hit = AGENTS_MD_BODY_CACHE
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_ref()
                .and_then(|map| map.get(path))
                .filter(|cached| cached.mtime_nanos == nanos && cached.size == size)
                .map(|cached| cached.body.clone());
            if let Some(body) = cached_hit {
                // Cache hit: serve the body WITHOUT reading the file.
                record_body_hit();
                let dir = path.parent().map(Path::to_path_buf).unwrap_or_default();
                return Some(AgentsMd {
                    path: path.to_path_buf(),
                    dir,
                    scope,
                    is_root,
                    body,
                });
            }
        }
        record_body_miss();
        let Ok(body) = std::fs::read_to_string(path) else {
            log_once(
                &format!("agents-md-unreadable:{}", path.display()),
                "rules hook: unreadable AGENTS.md skipped",
            );
            return None;
        };
        if let Some((nanos, size)) = stamp {
            let mut cache = AGENTS_MD_BODY_CACHE
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let map = cache.get_or_insert_with(HashMap::new);
            map.insert(
                path.to_path_buf(),
                CachedAgentsMd {
                    mtime_nanos: nanos,
                    size,
                    body: body.clone(),
                },
            );
            if map.len() > BODY_CACHE_CAPACITY {
                map.clear();
            }
        }
        let dir = path.parent().map(Path::to_path_buf).unwrap_or_default();
        Some(AgentsMd {
            path: path.to_path_buf(),
            dir,
            scope,
            is_root,
            body,
        })
    }

    /// Build the AGENTS.md delivery block (§4.10).
    ///
    /// - Repo-root `AGENTS.md`: the first repo-scope turn delivers the body
    ///   (bounded digest), later turns emit the one-line pointer. Delivery is
    ///   tracked in the session registry so the body is injected exactly once
    ///   per session per repo root.
    /// - Nested `AGENTS.md`: when an in-play (modified) path is under its
    ///   directory, the body attaches (bounded by `attach_budget`); otherwise
    ///   it contributes an index entry with its folder description.
    ///
    /// Returns the block text and the count of root bodies delivered.
    fn build_agents_md_block(
        &self,
        ctx: &PromptBuildHookContext,
        agg: &mut DiscoveryAgg,
    ) -> (String, usize) {
        let agents = self.discover_agents_md(ctx, agg);
        if agents.is_empty() {
            return (String::new(), 0);
        }

        let alias = ctx.alias();
        let session_id = ctx.session_id();
        let in_play: Vec<PathBuf> = read_in_play_paths(alias, session_id)
            .into_iter()
            .map(|p| {
                let path = Path::new(&p);
                if path.is_absolute() {
                    path.to_path_buf()
                } else {
                    ctx.workspace().join(path)
                }
            })
            .collect();

        let mut root_bodies: Vec<&AgentsMd> = Vec::new();
        let mut root_pointers: Vec<&AgentsMd> = Vec::new();
        let mut nested_attached: Vec<&AgentsMd> = Vec::new();
        let mut nested_indexed: Vec<&AgentsMd> = Vec::new();

        // The in-play paths are canonicalized for the DIR match: the same
        // AGENTS.md can enter the discovery list under either spelling (the
        // live walk reports raw paths, the ancestral seed walk reports
        // canonical ones — on macOS the temp dir's `/var` aliases its
        // `/private/var`), and a spelling-sensitive prefix check makes the
        // attach decision depend on which source won the dedup. The match
        // is on the DIRECTORY, not the spelling.
        let in_play_canon: Vec<PathBuf> = in_play.iter().map(|p| canon_loose(p)).collect();

        for md in &agents {
            if md.is_root {
                let key = md.path.canonicalize().unwrap_or_else(|_| md.path.clone());
                let key = key.to_string_lossy();
                if root_agents_delivered(alias, session_id, &key) {
                    root_pointers.push(md);
                } else {
                    root_bodies.push(md);
                    record_root_agents_delivered(alias, session_id, &key);
                }
            } else {
                let dir_canon = canon_loose(&md.dir);
                let under_dir = in_play_canon.iter().any(|p| p.starts_with(&dir_canon));
                if under_dir {
                    nested_attached.push(md);
                } else {
                    nested_indexed.push(md);
                }
            }
        }

        let mut out = String::new();
        let mut delivered = 0usize;
        // The block budget is shared by every section below: root bodies first
        // (the law), then pointers (cheap), then in-play attached bodies, then
        // the index (discoverability, capped hardest).
        let mut remaining = AGENTS_MD_BLOCK_BUDGET;

        // 1. Root bodies (once per session).
        for md in root_bodies {
            if out.is_empty() {
                out.push_str("\n## Repo instructions (AGENTS.md)\n");
            }
            delivered += 1;
            let heading = format!("### {} {}\n", md.scope, md.path.display());
            let body_cap = AGENTS_MD_ROOT_BODY_MAX_CHARS
                .min(remaining.saturating_sub(heading.chars().count()));
            let (head, truncated) = bounded_digest(&md.body, body_cap);
            out.push_str(&heading);
            out.push_str(head);
            if truncated {
                out.push_str("\n[... AGENTS.md truncated — read the file for full content]\n");
            }
            out.push('\n');
            remaining = remaining.saturating_sub(heading.chars().count() + head.chars().count());
        }

        // 2. Root pointers (already delivered this session).
        for md in root_pointers {
            if out.is_empty() {
                out.push_str("\n## Repo instructions (AGENTS.md)\n");
            }
            let line = format!(
                "{} — repo instructions loaded (AGENTS.md, {} chars) — re-read with file_read if needed\n",
                md.scope,
                md.body.chars().count()
            );
            if line.chars().count() > remaining {
                break;
            }
            remaining = remaining.saturating_sub(line.chars().count());
            out.push_str(&line);
        }

        // 3. Nested attached bodies (in-play dir match).
        let mut nested_budget = self.config.attach_budget.min(remaining);
        for md in nested_attached {
            let block = format!("### {} {}\n{}", md.scope, md.path.display(), md.body);
            if nested_budget == 0 {
                break;
            }
            if block.len() > nested_budget {
                let head = head_truncate(&block, nested_budget);
                out.push_str("\n## Attached AGENTS.md — in-play directory\n");
                out.push_str(head);
                out.push_str("\n[... attached AGENTS.md truncated]\n");
                remaining = remaining.saturating_sub(head.chars().count());
                break;
            }
            out.push_str("\n## Attached AGENTS.md — in-play directory\n");
            out.push_str(&block);
            nested_budget -= block.len();
            remaining = remaining.saturating_sub(block.chars().count());
        }

        // 4. Nested indexed-only entries (out of play): a bounded listing, most
        // general first (shallow paths), with an explicit count when truncated.
        // The index is discoverability, not law — 261 entries × ~200 chars was
        // the dominant cost of the measured 67,592-char block.
        let mut index_budget = AGENTS_MD_INDEX_BUDGET.min(remaining);
        let mut indexed = nested_indexed;
        indexed.sort_by_key(|md| (md.dir.components().count(), md.dir.clone()));
        let total_indexed = indexed.len();
        let mut listed = 0usize;
        let mut skipped = 0usize;
        for md in indexed {
            let entry = format!(
                "<instruction>\n<file>{}</file>\n<folder>{}</folder>\n</instruction>\n",
                md.scope,
                md.dir.display()
            );
            if entry.chars().count() > index_budget {
                skipped += 1;
                continue; // keep trying shorter entries that still fit
            }
            if listed == 0 {
                out.push_str("\n## AGENTS.md index\n");
            }
            index_budget -= entry.chars().count();
            out.push_str(&entry);
            listed += 1;
        }
        if skipped > 0 {
            out.push_str(&format!(
                "[... {} more AGENTS.md files not listed ({} of {}) — locate with a file search when working in that directory]\n",
                skipped, listed, total_indexed
            ));
        }

        (out, delivered)
    }

    /// Compose the full rules block appended to the prompt.
    ///
    /// Returns ``(block, manifest_count, attached_count, attached_chars,
    /// manifest_chars, agents_md_chars, manifest_truncated)`` — the three
    /// component sizes in addition to the combined block so the caller (and the
    /// ``rules block injected`` log line) can assert each budget independently:
    /// ``manifest_chars ≤ manifest_budget`` (index + core), ``attached_chars ≤
    /// attach_budget`` (attached rule bodies), and ``agents_md_chars`` (the
    /// once-per-session AGENTS.md delivery, budgeted SEPARATELY by
    /// ``AGENTS_MD_ROOT_BODY_MAX_CHARS`` — NOT counted against
    /// ``manifest_budget``). ``injected_chars`` (computed by the caller from
    /// ``block.len()``) remains the truthful TOTAL of all three.
    fn build_block(
        &self,
        ctx: &PromptBuildHookContext,
    ) -> (
        String,
        usize,
        usize,
        usize,
        usize,
        usize,
        bool,
        DiscoveryAgg,
    ) {
        let mut discovery = DiscoveryAgg::default();
        let rules = self.dedup_by_name(self.discover(ctx, &mut discovery));
        let manifest = self.render_manifest(&rules);
        let (attach, attached_count, attached_chars) =
            self.build_attach_block(&rules, ctx.alias(), ctx.session_id());
        let (agents_md_block, _agents_delivered) = self.build_agents_md_block(ctx, &mut discovery);

        // Budget the manifest + core block (head-truncate with a note). The
        // `<instructions>` block must STAY well-formed even when truncated: cut
        // the inner entries and re-append the closing tag, so a downstream
        // consumer (or the inventory parser) always sees a closed block. Only
        // the instruction index itself is truncated; the core block (already
        // counted in the manifest) is head-truncated too when it is what
        // overflows.
        let mut manifest_truncated = false;
        let manifest = if manifest.len() > self.config.manifest_budget {
            manifest_truncated = true;
            let mut budget = self.config.manifest_budget;
            let mut out = String::new();
            if let Some((head, tail)) = split_manifest_tail(&manifest) {
                // head = everything through the closing ``</instructions>`` (or
                // the whole manifest when unclosed); tail = the core block.
                if head.len() <= budget {
                    // The instruction index fits; truncate the core tail only.
                    out.push_str(&head);
                    budget -= head.len();
                    if !tail.is_empty() && budget > 0 {
                        out.push_str(head_truncate(&tail, budget));
                    }
                    out.push_str("\n[... instruction index truncated]\n");
                } else {
                    // The instruction index itself overflows: keep the opening
                    // tag + as many entries as fit + a re-closed tag.
                    let open_len = "<instructions>\n".len();
                    let close_len = "</instructions>\n".len();
                    let inner_budget = budget.saturating_sub(open_len + close_len);
                    out.push_str("<instructions>\n");
                    let body = &manifest
                        [open_len..manifest.rfind("</instructions>").unwrap_or(manifest.len())];
                    out.push_str(head_truncate(body, inner_budget));
                    out.push_str("\n[... instruction index truncated]\n");
                    out.push_str("</instructions>\n");
                }
            } else {
                out.push_str(head_truncate(&manifest, budget));
                out.push_str("\n[... instruction index truncated]\n");
            }
            out
        } else {
            manifest
        };

        let mut block = manifest.clone();
        block.push_str(&attach);
        block.push_str(&agents_md_block);
        (
            block,
            rules.len(),
            attached_count,
            attached_chars,
            manifest.len(),
            agents_md_block.len(),
            manifest_truncated,
            discovery,
        )
    }
}

/// The memoized rules block build: the block bytes plus the count surface
/// the injection row reports. The render memo's value in snapshot mode — a
/// memo hit serves these bytes with zero filesystem work.
#[derive(Debug, Clone)]
pub(crate) struct BlockBuild {
    pub block: String,
    pub manifest_count: usize,
    pub attached_count: usize,
    pub attached_chars: usize,
    pub manifest_chars: usize,
    pub agents_md_chars: usize,
    pub manifest_truncated: bool,
}

impl RulesHook {
    // ── The snapshot read path (V46) ─────────────────────────────
    //
    // Every per-turn read serves from the event-maintained snapshot state;
    // the V45 engine above stays intact as the fallback (a watcher that
    // cannot start, the kill switch, or `snapshot_enabled: false`). A cold
    // floor runs the SAME bounded walk the V45 engine runs, on a dedicated
    // thread, and the caller joins it — the turn-1 cost is unchanged.

    /// The memo key: (snapshot revision, alias, session, in-play set,
    /// delivered-roots epoch, workspace, the config's scope/budget fields).
    /// Any member changing produces a different key and a fresh render —
    /// the prompt_memo key law, applied to the rules block.
    fn memo_key(&self, ctx: &PromptBuildHookContext) -> u64 {
        let st = super::rules_snapshot::snapshot_state();
        let mut hasher = crate::agent::prompt_memo::KeyHasher::new();
        hasher.str(&st.revision().to_string());
        hasher.str(ctx.alias());
        hasher.str(ctx.session_id());
        let mut in_play = read_in_play_paths(ctx.alias(), ctx.session_id());
        in_play.sort();
        for path in in_play {
            hasher.str(&path);
        }
        hasher.str(&delivered_roots_epoch(ctx.alias(), ctx.session_id()).to_string());
        hasher.str(&ctx.workspace().display().to_string());
        hasher.str(&self.config.global_dir);
        hasher.str(&self.config.workspace_dir);
        hasher.bool(self.config.repo_discovery);
        hasher.str(&self.config.repo_roots_max.to_string());
        hasher.str(&self.config.manifest_budget.to_string());
        hasher.str(&self.config.attach_budget.to_string());
        hasher.finish()
    }

    /// Build the block from the SNAPSHOT state (the memo-miss render).
    fn build_block_snapshot(&self, ctx: &PromptBuildHookContext) -> BlockBuild {
        let mut discovery = DiscoveryAgg::default();
        let rules = self.dedup_by_name(self.discover(ctx, &mut discovery));
        let manifest = self.render_manifest(&rules);
        let (attach, attached_count, attached_chars) =
            self.build_attach_block(&rules, ctx.alias(), ctx.session_id());
        let (agents_md_block, _delivered) = self.build_agents_md_block(ctx, &mut discovery);

        // The manifest budget (identical to the V45 path above).
        let mut manifest_truncated = false;
        let manifest = if manifest.len() > self.config.manifest_budget {
            manifest_truncated = true;
            let mut budget = self.config.manifest_budget;
            let mut out = String::new();
            if let Some((head, tail)) = split_manifest_tail(&manifest) {
                if head.len() <= budget {
                    out.push_str(&head);
                    budget -= head.len();
                    if !tail.is_empty() && budget > 0 {
                        out.push_str(&head_truncate(&tail, budget));
                    }
                    out.push_str("\n[... instruction index truncated]\n");
                } else {
                    let open_len = "<instructions>\n".len();
                    let close_len = "</instructions>\n".len();
                    let inner_budget = budget.saturating_sub(open_len + close_len);
                    out.push_str("<instructions>\n");
                    let body = &manifest
                        [open_len..manifest.rfind("</instructions>").unwrap_or(manifest.len())];
                    out.push_str(head_truncate(body, inner_budget));
                    out.push_str("\n[... instruction index truncated]\n");
                    out.push_str("</instructions>\n");
                }
            } else {
                out.push_str(head_truncate(&manifest, budget));
                out.push_str("\n[... instruction index truncated]\n");
            }
            out
        } else {
            manifest
        };

        let mut block = manifest.clone();
        block.push_str(&attach);
        block.push_str(&agents_md_block);
        BlockBuild {
            block,
            manifest_count: rules.len(),
            attached_count,
            attached_chars,
            manifest_chars: manifest.len(),
            agents_md_chars: agents_md_block.len(),
            manifest_truncated,
        }
    }

    /// Discover rules from the snapshot state. Returns `None` when the
    /// snapshot cannot serve (fallback mode) — the V45 engine runs instead.
    fn discover_via_snapshot(
        &self,
        ctx: &PromptBuildHookContext,
        agg: &mut DiscoveryAgg,
    ) -> Option<Vec<Rule>> {
        let st = super::rules_snapshot::snapshot_state();
        if st.mode() != zeroclaw_infra::fsnapshot::SnapshotMode::Watching {
            return None;
        }
        let mut rules: Vec<Rule> = Vec::new();

        // Global scope (absolute path).
        if !self.config.global_dir.is_empty() {
            let dir = PathBuf::from(&self.config.global_dir);
            if let Some(listing) = st.ensure_listing(&dir)
                && listing.exists
            {
                for p in &listing.files {
                    if let Some(entry) = st.rule(p) {
                        rules.push(Self::rule_from_entry(p, &entry, "global".to_string(), &dir));
                    }
                }
            } else {
                log_once(
                    &format!("rules-global-dir-missing:{}", self.config.global_dir),
                    "rules hook: global rules dir missing; skipping global scope",
                );
            }
        }

        // Workspace scope (workspace-relative).
        let ws_dir = ctx.workspace().join(&self.config.workspace_dir);
        if let Some(listing) = st.ensure_listing(&ws_dir)
            && listing.exists
        {
            for p in &listing.files {
                if let Some(entry) = st.rule(p) {
                    rules.push(Self::rule_from_entry(
                        p,
                        &entry,
                        "workspace".to_string(),
                        &ws_dir,
                    ));
                }
            }
        }

        // Repo scope (dynamic, from the working dir of in-play paths first,
        // then the session workspace) — the same shape as the V45 engine,
        // sourced from the maintained listings.
        if self.config.repo_discovery {
            let repo_roots = self.resolve_repo_roots(ctx, agg);
            for root in repo_roots {
                let rules_root = root.join(".agents").join("rules");
                if let Some(listing) = st.ensure_listing(&rules_root)
                    && listing.exists
                {
                    for p in &listing.files {
                        if let Some(entry) = st.rule(p) {
                            rules.push(Self::rule_from_entry(
                                p,
                                &entry,
                                format!("repo:{}", root.display()),
                                &rules_root,
                            ));
                        }
                    }
                }
            }
        }

        Some(rules)
    }

    /// Build a V45 `Rule` from a catalog entry (same shape `load_rule`
    /// produced, sourced from the catalog instead of a stat + read).
    fn rule_from_entry(
        path: &Path,
        entry: &super::rules_snapshot::RuleEntry,
        scope: String,
        scope_root: &Path,
    ) -> Rule {
        let depth = path
            .strip_prefix(scope_root)
            .map(|rel| rel.components().count())
            .unwrap_or(0);
        Rule {
            path: path.to_path_buf(),
            frontmatter: entry.frontmatter.clone(),
            scope,
            mtime_secs: entry.mtime_secs,
            body: entry.body.clone(),
            depth,
        }
    }

    /// Resolve repo roots from the snapshot state: the maintained floor
    /// roots, then the in-play refinement through the in-memory longest-
    /// prefix root map (the git spawn's replacement), with the stat-only
    /// ancestor walk for a path outside the known set. The
    /// most-recently-modified ordering reads the RECORDED rules-dir mtimes
    /// (event-maintained), never a per-turn stat.
    fn resolve_repo_roots_via_snapshot(
        &self,
        ctx: &PromptBuildHookContext,
        agg: &mut DiscoveryAgg,
    ) -> Option<Vec<PathBuf>> {
        let st = super::rules_snapshot::snapshot_state();
        if st.mode() != zeroclaw_infra::fsnapshot::SnapshotMode::Watching {
            return None;
        }
        let ws = ctx.workspace();
        let emit = DiscoveryEmit::from_ctx(ctx);
        let ttl = std::time::Duration::from_secs(
            self.config.discovery_ttl_secs.max(MIN_DISCOVERY_TTL_SECS),
        );
        let read = st.read_floor(ws, ttl, emit.as_ref())?;
        agg.absorb(&read);

        let mut seen: HashSet<PathBuf> = HashSet::new();
        let mut roots: Vec<PathBuf> = Vec::new();
        for root in &read.roots {
            if seen.insert(root.clone()) {
                roots.push(root.clone());
            }
        }

        // In-play refinement: the root map first (zero syscalls); a path
        // outside the known set takes the stat-only ancestor walk (the V45
        // `collect_ancestral_markers`), and a root it finds is registered
        // (its corpus listed once, its watches armed).
        let in_play = read_in_play_paths(ctx.alias(), ctx.session_id());
        for path in in_play {
            let p = Path::new(&path);
            let anchored = if p.is_absolute() {
                p.to_path_buf()
            } else {
                ctx.workspace().join(p)
            };
            let dir = if anchored.is_file() {
                anchored.parent().map(Path::to_path_buf).unwrap_or_default()
            } else {
                anchored.clone()
            };
            if let Some(root) = st.longest_prefix_root(&dir) {
                if seen.insert(root.clone()) && roots.len() < self.config.repo_roots_max as usize {
                    roots.push(root);
                }
            } else {
                let (found, _) = collect_ancestral_markers(ws, std::slice::from_ref(&anchored));
                for r in found {
                    if seen.insert(r.clone()) && roots.len() < self.config.repo_roots_max as usize {
                        st.register_refined_root(ws, &r);
                        roots.push(r);
                    }
                }
            }
        }

        // Most-recently-modified first (recorded mtimes); overflow logged.
        roots.sort_by_key(|r| std::cmp::Reverse(st.root_rules_mtime(r)));
        if roots.len() > self.config.repo_roots_max as usize {
            log_once(
                "rules-repo-roots-overflow",
                "rules hook: repo roots exceed repo_roots_max; truncating",
            );
            roots.truncate(self.config.repo_roots_max as usize);
        }
        Some(roots)
    }

    /// Discover AGENTS.md delivery items from the snapshot state: the same
    /// classification law as the V45 engine (repo-first, deepest-first,
    /// canonical dedup, workspace root = engine bootstrap), sourced from
    /// the maintained floor state and the body catalog. Out-of-floor roots
    /// (in-play paths into another checkout) serve their recursive scan
    /// from the state's per-root cache, maintained by events.
    fn discover_agents_md_via_snapshot(
        &self,
        roots: Vec<PathBuf>,
        ws: &Path,
        seeds: &[PathBuf],
        agg: &mut DiscoveryAgg,
        emit: Option<&DiscoveryEmit>,
    ) -> Option<Vec<AgentsMd>> {
        let st = super::rules_snapshot::snapshot_state();
        if st.mode() != zeroclaw_infra::fsnapshot::SnapshotMode::Watching {
            return None;
        }
        let mut out: Vec<AgentsMd> = Vec::new();
        let mut seen: HashSet<PathBuf> = HashSet::new();
        let canon = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());

        let floor_agents = st.read_floor(
            ws,
            std::time::Duration::from_secs(
                self.config.discovery_ttl_secs.max(MIN_DISCOVERY_TTL_SECS),
            ),
            emit,
        )?;
        agg.absorb(&floor_agents);
        let mut floor_agents = floor_agents.agents_md;
        let (_, ancestral_agents) = collect_ancestral_markers(ws, seeds);
        floor_agents.extend(ancestral_agents);
        let ws_canon = canon(ws);
        let floor_agents_canon: Vec<(PathBuf, PathBuf)> =
            floor_agents.iter().map(|p| (canon(p), p.clone())).collect();

        let mut roots = roots;
        roots.sort_by_key(|r| std::cmp::Reverse(r.components().count()));
        for root in roots {
            if !root.is_dir() {
                continue;
            }
            let root_canon = canon(&root);
            let candidates: Vec<(PathBuf, bool)> = if root_canon.starts_with(&ws_canon) {
                floor_agents_canon
                    .iter()
                    .filter(|(canon_p, _)| canon_p.starts_with(&root_canon))
                    .map(|(canon_p, p)| {
                        let is_root = canon_p
                            .parent()
                            .map(|d| d == root_canon.as_path())
                            .unwrap_or(false);
                        (p.clone(), is_root)
                    })
                    .collect()
            } else {
                st.external_agents_for(&root)
            };
            for (path, is_root) in candidates {
                if let Some(entry) = st.agents_body(&path)
                    && seen.insert(canon(&path))
                {
                    let dir = path.parent().map(Path::to_path_buf).unwrap_or_default();
                    out.push(AgentsMd {
                        path,
                        dir,
                        scope: format!("repo:{}", root.display()),
                        is_root,
                        body: entry.body.clone(),
                    });
                }
            }
        }

        // Workspace scope — nested AGENTS.md only (root = engine bootstrap).
        if ws.is_dir() {
            for (canon_p, path) in &floor_agents_canon {
                let is_root = canon_p
                    .parent()
                    .map(|d| d == ws_canon.as_path())
                    .unwrap_or(false);
                if is_root {
                    continue;
                }
                if let Some(entry) = st.agents_body(path)
                    && seen.insert(canon_p.clone())
                {
                    let dir = path.parent().map(Path::to_path_buf).unwrap_or_default();
                    out.push(AgentsMd {
                        path: path.clone(),
                        dir,
                        scope: "workspace".to_string(),
                        is_root: false,
                        body: entry.body.clone(),
                    });
                }
            }
        }

        out.sort_by(|a, b| a.scope.cmp(&b.scope).then(a.path.cmp(&b.path)));
        Some(out)
    }
}

fn head_truncate(s: &str, max_chars: usize) -> &str {
    if s.len() <= max_chars || max_chars == 0 {
        return &s[..std::cmp::min(s.len(), max_chars)];
    }
    let mut end = max_chars;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Head-truncate a body to `max_chars`, returning `(head, truncated)`.
fn bounded_digest(body: &str, max_chars: usize) -> (&str, bool) {
    if body.len() <= max_chars {
        (body, false)
    } else {
        (head_truncate(body, max_chars), true)
    }
}

/// Apply the rules block to the prompt idempotently (I1).
///
/// The block (if non-empty) is emitted after the `<!-- rules-hook:v1 -->`
/// marker at the block start. If the marker is already present in the prompt,
/// everything from the marker to the end is replaced rather than appended, so
/// running the hook twice on one prompt yields exactly one block. When the
/// block is empty and a prior block is present, the prior block is stripped.
fn apply_rules_hook(prompt: String, block: &str) -> String {
    let block = block.trim_matches('\n');
    if let Some(idx) = prompt.find(RULES_HOOK_MARKER) {
        // Replace from the marker to the end.
        let mut out = prompt[..idx].to_string();
        if !block.is_empty() {
            let _ = out.pop(); // drop the trailing newline before the marker
            out.push('\n');
            out.push_str(RULES_HOOK_MARKER);
            out.push('\n');
            out.push_str(block);
            out.push('\n');
        }
        out
    } else if block.is_empty() {
        prompt
    } else {
        let mut out = prompt;
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str(RULES_HOOK_MARKER);
        out.push('\n');
        out.push_str(block);
        out.push('\n');
        out
    }
}

/// Split the rendered manifest into `(instruction_index_through_closing_tag,
/// trailing_core_block)`. The instruction index is everything through the
/// closing ``</instructions>``; the core block (``## Core``) trails it. When
/// the manifest is not as expected, returns the whole thing with an empty tail
/// so the caller can safely head-truncate.
fn split_manifest_tail(manifest: &str) -> Option<(String, String)> {
    let close_marker = "</instructions>\n";
    match manifest.find(close_marker) {
        Some(idx) => {
            let end = idx + close_marker.len();
            Some((manifest[..end].to_string(), manifest[end..].to_string()))
        }
        None => Some((manifest.to_string(), String::new())),
    }
}

#[async_trait]
impl HookHandler for RulesHook {
    fn name(&self) -> &str {
        "rules"
    }

    fn priority(&self) -> i32 {
        -100
    }

    async fn before_prompt_build_with_context(
        &self,
        ctx: &PromptBuildHookContext,
        prompt: String,
    ) -> HookResult<String> {
        self.record_turn(ctx);
        let build_start = std::time::Instant::now();
        // Snapshot mode: the render memo first. A turn whose key is
        // unchanged (same snapshot revision, session shape, in-play set,
        // delivery epoch, workspace, config budgets) serves the stored
        // block bytes with ZERO filesystem work — the hit path this lane
        // exists for. The fallback engine never memoizes: its per-turn
        // stat validation must see fresh state every turn.
        let (block_build, discovery, memo_hit) = if self.config.snapshot_enabled {
            let st = super::rules_snapshot::snapshot_state();
            if st.mode() == zeroclaw_infra::fsnapshot::SnapshotMode::Watching {
                let key = self.memo_key(ctx);
                let build = st.memo_get_or_render(key, || self.build_block_snapshot(ctx));
                (build, DiscoveryAgg::all_hits(), true)
            } else {
                let (
                    block,
                    manifest_count,
                    attached_count,
                    attached_chars,
                    manifest_chars,
                    agents_md_chars,
                    manifest_truncated,
                    discovery,
                ) = self.build_block(ctx);
                (
                    Arc::new(BlockBuild {
                        block,
                        manifest_count,
                        attached_count,
                        attached_chars,
                        manifest_chars,
                        agents_md_chars,
                        manifest_truncated,
                    }),
                    discovery,
                    false,
                )
            }
        } else {
            let (
                block,
                manifest_count,
                attached_count,
                attached_chars,
                manifest_chars,
                agents_md_chars,
                manifest_truncated,
                discovery,
            ) = self.build_block(ctx);
            (
                Arc::new(BlockBuild {
                    block,
                    manifest_count,
                    attached_count,
                    attached_chars,
                    manifest_chars,
                    agents_md_chars,
                    manifest_truncated,
                }),
                discovery,
                false,
            )
        };
        let build_duration = build_start.elapsed();
        // Clone the fields out of the Arc (a memo hit shares the build with
        // the memo table; the clone is a few KB of memcpy, ~µs).
        let block = block_build.block.clone();
        let manifest_count = block_build.manifest_count;
        let attached_count = block_build.attached_count;
        let attached_chars = block_build.attached_chars;
        let manifest_chars = block_build.manifest_chars;
        let agents_md_chars = block_build.agents_md_chars;
        let manifest_truncated = block_build.manifest_truncated;
        let injected_chars = block.len();
        let stats = DiscoveryStats::snapshot();
        let (prompt_memo_hits, prompt_memo_misses) = crate::agent::prompt_memo::prompt_memo_stats();
        let snapshot_state_ref = if self.config.snapshot_enabled {
            Some(super::rules_snapshot::snapshot_state())
        } else {
            None
        };
        let (render_memo_hits, render_memo_misses) = snapshot_state_ref
            .as_ref()
            .map(|st| st.memo_stats())
            .unwrap_or((0, 0));
        let snapshot_revision = snapshot_state_ref
            .as_ref()
            .map(|st| st.revision())
            .unwrap_or(0);
        let snapshot_mode = snapshot_state_ref
            .as_ref()
            .map(|st| st.mode().as_str().to_string())
            .unwrap_or_else(|| "disabled".to_string());
        let (snapshot_watch_count, snapshot_backstops, snapshot_last_backstop) = snapshot_state_ref
            .as_ref()
            .and_then(|st| st.service_metrics())
            .map(|m| {
                (
                    m.watch_count.load(std::sync::atomic::Ordering::SeqCst),
                    m.rescans_total(),
                    m.last_rescan_reason(),
                )
            })
            .unwrap_or((0, 0, "none"));

        // The rules.hook observer event: the hook's own span under the turn's
        // gen_ai.agent.invoke (the same nesting memory.store/memory.recall
        // get), carrying the build's size, budget and discovery outcome.
        // Emitted through the turn's observer when the prompt-build site
        // attached one; hooks must never fail on telemetry.
        if let Some(observer) = ctx.observer() {
            observer.record_event(&ObserverEvent::RulesHook {
                alias: ctx.alias().to_string(),
                turn_id: Some(ctx.turn_id().to_string()),
                duration: build_duration,
                injected_chars,
                manifest_count,
                attached_count,
                discovery_cache_hit: discovery.all_cache_hits(),
                discovery_walked: discovery.walks > 0,
                discovery_walk_ms: u64::try_from(discovery.walk_ms).unwrap_or(u64::MAX),
                discovery_wait_ms: u64::try_from(discovery.wait_ms).unwrap_or(u64::MAX),
                discovery_stale_served: discovery.stale_serves > 0,
                snapshot_revision,
                render_memo_hit: memo_hit,
                render_memo_hits,
                render_memo_misses,
                snapshot_mode: snapshot_mode.clone(),
            });
        }

        // The prod-visible row. The non-verbose fmt floor is
        // zeroclaw_log_event=warn (crates/zeroclaw-log/src/subscriber.rs), so
        // the INFO row below never reached the container stream — the rules
        // leg was dark in prod exactly like the pre-v43 audit leg. This WARN
        // twin (Action::Note keeps it out of any observer-bridge projection)
        // carries the per-turn fields the after-proof reads.
        ::zeroclaw_log::record!(
            WARN,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                .with_category(::zeroclaw_log::EventCategory::Agent)
                .with_attrs(::serde_json::json!({
                    "hook": "rules",
                    "alias": ctx.alias(),
                    "turn_id": ctx.turn_id(),
                    "duration_ms": build_duration.as_millis(),
                    "injected_chars": injected_chars,
                    "manifest_count": manifest_count,
                    "attached_count": attached_count,
                    "discovery_cache_hit": discovery.all_cache_hits(),
                    "discovery_walked": discovery.walks > 0,
                    "discovery_walk_ms": discovery.walk_ms,
                    "discovery_wait_ms": discovery.wait_ms,
                    "discovery_stale_served": discovery.stale_serves > 0,
                    "snapshot_revision": snapshot_revision,
                    "render_memo_hit": memo_hit,
                    "render_memo_hits": render_memo_hits,
                    "render_memo_misses": render_memo_misses,
                    "snapshot_mode": snapshot_mode,
                    "snapshot_watch_count": snapshot_watch_count,
                    "snapshot_backstops": snapshot_backstops,
                    "snapshot_last_backstop": snapshot_last_backstop,
                })),
            "rules.hook"
        );

        if !block.is_empty() {
            ::zeroclaw_log::record!(
                INFO,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Load)
                    .with_category(::zeroclaw_log::EventCategory::Agent)
                    .with_attrs(::serde_json::json!({
                        "hook": "rules",
                        "alias": ctx.alias(),
                        "turn_id": ctx.turn_id(),
                        "injected_chars": injected_chars,
                        "manifest_chars": manifest_chars,
                        "agents_md_chars": agents_md_chars,
                        "manifest_count": manifest_count,
                        "attached_count": attached_count,
                        "attached_chars": attached_chars,
                        "manifest_truncated": manifest_truncated,
                        "discovery_stat_hits": stats.stat_hits,
                        "discovery_walks": stats.walks,
                        "discovery_walk_millis": stats.walk_millis,
                        "discovery_stale_serves": stats.stale_serves,
                        "discovery_last_stat_millis": stats.last_stat_millis,
                        "body_cache_hits": stats.body_hits,
                        "body_cache_misses": stats.body_misses,
                        "prompt_memo_hits": prompt_memo_hits,
                        "prompt_memo_misses": prompt_memo_misses,
                    })),
                "rules block injected into system prompt"
            );
        }
        // I1 idempotency: emit the marker at the block start; if it is already
        // present in the prompt, replace from the marker rather than append.
        HookResult::Continue(apply_rules_hook(prompt, &block))
    }

    async fn on_after_tool_call_with_context_and_args(
        &self,
        context: &ToolCallHookContext,
        tool: &str,
        args: &serde_json::Value,
        _result: &ToolResult,
        _duration: Duration,
    ) {
        // Only correlate when the context carries a stable turn identity, and
        // attribute to the session via the turn_id prefix.
        if !context.is_correlated() {
            return;
        }
        let invocation_id = context.invocation_id();
        let turn_id = invocation_id.split(':').next().unwrap_or(invocation_id);
        // turn_id → (alias, session_id) is the correlation key: the prompt
        // build records the turn's session, and tool events are attributed to
        // that same session. We look it up through the turn→session map.
        let Some((alias, session_id)) = resolve_turn_session(turn_id) else {
            return;
        };
        let Some(path) = extract_path(tool, args) else {
            return;
        };
        if is_write_tool(tool) {
            // Attach trigger.
            record_in_play_path(&alias, &session_id, &path, self.config.in_play_paths);
        } else if is_read_tool(tool) {
            // Resolution only: recorded for repo-scope refinement but
            // not as an attach trigger.
            record_read_path(&alias, &session_id, &path);
        }
        // shell: best-effort; a write-looking token is an attach trigger
        // only when the command appears to modify a file.
        if tool.eq_ignore_ascii_case("shell") || tool.eq_ignore_ascii_case("bash") {
            record_in_play_path(&alias, &session_id, &path, self.config.in_play_paths);
        }
    }
}

/// Turn id → (alias, session_id) lookup, populated at prompt build.
///
/// The prompt-build hook records the `(alias, session_id)` for the turn so
/// later tool events (which only carry `turn_id:iteration:call_index`) can be
/// attributed to the right session's in-play set.
type TurnSessionMap = HashMap<String, (String, String)>;

static TURN_SESSIONS: Mutex<Option<TurnSessionMap>> = Mutex::new(None);

fn resolve_turn_session(turn_id: &str) -> Option<(String, String)> {
    let guard = TURN_SESSIONS.lock().unwrap_or_else(|p| p.into_inner());
    guard.as_ref().and_then(|m| m.get(turn_id).cloned())
}

/// Record the `(alias, session_id)` for a turn at prompt-build time.
pub(crate) fn record_turn_session(turn_id: &str, alias: &str, session_id: &str) {
    let mut guard = TURN_SESSIONS.lock().unwrap_or_else(|p| p.into_inner());
    let map = guard.get_or_insert_with(HashMap::new);
    if map.len() >= SESSION_REGISTRY_CAPACITY * 4 {
        // Bounded: clear the oldest half.
        let keys: Vec<String> = map.keys().cloned().collect();
        let half = keys.len() / 2;
        for k in keys.into_iter().take(half) {
            map.remove(&k);
        }
    }
    map.insert(
        turn_id.to_string(),
        (alias.to_string(), session_id.to_string()),
    );
}

/// Read paths (resolution-only), keyed separately so repo-scope refinement can
/// use them without triggering attach.
type ReadPathMap = HashMap<(String, String), Vec<String>>;

static READ_PATHS: Mutex<Option<ReadPathMap>> = Mutex::new(None);

fn record_read_path(alias: &str, session_id: &str, path: &str) {
    let mut guard = READ_PATHS.lock().unwrap_or_else(|p| p.into_inner());
    let map = guard.get_or_insert_with(HashMap::new);
    let key = (alias.to_string(), session_id.to_string());
    let entry = map.entry(key).or_default();
    if !entry.iter().any(|p| p == path) {
        entry.push(path.to_string());
    }
    if entry.len() > 256 {
        let overflow = entry.len() - 256;
        entry.drain(0..overflow);
    }
}

// ── Fail-open logging (once per condition) ──────────────────────

static LOGGED_CONDITIONS: Mutex<Option<HashSet<String>>> = Mutex::new(None);

pub(crate) fn log_once(condition: &str, message: &str) {
    let mut guard = LOGGED_CONDITIONS.lock().unwrap_or_else(|p| p.into_inner());
    let set = guard.get_or_insert_with(HashSet::new);
    if set.insert(condition.to_string()) {
        ::zeroclaw_log::record!(
            WARN,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                .with_attrs(::serde_json::json!({"hook": "rules", "condition": condition})),
            message
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observability::traits::ObserverMetric;
    use crate::observability::{Observer, ObserverEvent};

    #[test]
    fn scan_rules_dir_does_not_follow_symlink_dirs() {
        // N6: a symlinked directory inside the corpus must not be followed —
        // following a self-referential symlink recurses forever (or, for a
        // non-cyclic but duplicating symlink, double-scans the same files).
        let dir = std::env::temp_dir().join(format!("zc-rules-symlink-{}", std::process::id()));
        let rules = dir.join("rules");
        std::fs::create_dir_all(&rules).unwrap();
        std::fs::write(
            rules.join("real-rule.md"),
            "---\nname: real-rule\ndescription: when\n---\nBody.\n",
        )
        .unwrap();
        // A self-referential symlink (would loop forever if followed) AND a
        // symlink back up to the parent (would re-scan real-rule.md twice).
        #[cfg(unix)]
        {
            let _ = std::os::unix::fs::symlink(".", rules.join("self-loop"));
            let _ = std::os::unix::fs::symlink("..", rules.join("up"));
        }

        let found = scan_rules_dir(&rules);
        // Only the single real rule, once — no cycle, no duplicates.
        let real: Vec<_> = found
            .iter()
            .filter(|p| p.file_name().map(|n| n == "real-rule.md").unwrap_or(false))
            .collect();
        assert_eq!(
            real.len(),
            1,
            "real-rule.md must be discovered exactly once (no symlink cycle/dup); got {found:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn scan_agents_md_does_not_follow_symlink_dirs() {
        // N6 (AGENTS.md twin): the same symlink-cycle hazard in scan_agents_md.
        let dir = std::env::temp_dir().join(format!("zc-agents-symlink-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("AGENTS.md"), "root\n").unwrap();
        std::fs::write(dir.join("sub").join("AGENTS.md"), "nested\n").unwrap();
        #[cfg(unix)]
        {
            let _ = std::os::unix::fs::symlink(".", dir.join("self-loop"));
        }

        let found = scan_agents_md(&dir);
        let real: Vec<_> = found
            .iter()
            .filter(|(p, _)| p.file_name().map(|n| n == "AGENTS.md").unwrap_or(false))
            .collect();
        assert_eq!(
            real.len(),
            2,
            "root + nested only, no symlink re-scan; got {found:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn apply_to_matches_always_match_patterns() {
        assert!(apply_to_matches("**", "any/path.rs"));
        assert!(apply_to_matches("**/*", "src/main.rs"));
        assert!(apply_to_matches("*", "whatever"));
    }

    #[test]
    fn apply_to_matches_bare_pattern_is_prefixed() {
        // Bare ".rs" → "**/*.rs" matches any .rs path.
        assert!(apply_to_matches("*.rs", "src/lib.rs"));
        assert!(apply_to_matches("*.rs", "lib.rs"));
        assert!(!apply_to_matches("*.rs", "src/lib.go"));
    }

    #[test]
    fn apply_to_matches_is_case_insensitive() {
        assert!(apply_to_matches("**/*.TOML", "a/b/config.toml"));
    }

    #[test]
    fn apply_to_matches_comma_separated() {
        assert!(apply_to_matches("*.rs, *.go", "main.go"));
        assert!(apply_to_matches("*.rs, *.go", "main.rs"));
        assert!(!apply_to_matches("*.rs, *.go", "main.py"));
    }

    #[test]
    fn apply_to_matches_negation() {
        assert!(!apply_to_matches("*.rs, !vendor/*.rs", "vendor/lib.rs"));
        assert!(apply_to_matches("*.rs, !vendor/*.rs", "src/lib.rs"));
    }

    #[test]
    fn empty_apply_to_matches_nothing() {
        assert!(!apply_to_matches("", "src/lib.rs"));
    }

    #[test]
    fn split_frontmatter_detects_and_splits() {
        let raw = "---\nname: foo\ndescription: when triggered\n---\nbody line\n";
        let (fm, body) = split_frontmatter(raw).expect("has frontmatter");
        assert!(fm.contains("name: foo"));
        assert!(body.contains("body line"));
    }

    #[test]
    fn split_frontmatter_none_without_delimiter() {
        let raw = "no frontmatter here\njust body\n";
        assert!(split_frontmatter(raw).is_none());
    }

    #[test]
    fn parse_frontmatter_scalar_and_list_apply_to() {
        let fm = parse_frontmatter(
            "name: foo\ndescription: when\napplyTo: \"*.rs, *.go\"\ncore: true\n",
        )
        .unwrap();
        assert_eq!(fm.name, "foo");
        assert_eq!(fm.apply_to, vec!["*.rs".to_string(), "*.go".to_string()]);
        assert!(fm.core);

        let fm =
            parse_frontmatter("applyTo:\n  - '*.rs'\n  - '*.go'\nagents:\n  - director\n").unwrap();
        assert_eq!(fm.apply_to.len(), 2);
        assert_eq!(fm.agents, vec!["director".to_string()]);
    }

    #[test]
    fn parse_frontmatter_defaults() {
        let fm = parse_frontmatter("name: foo\ndescription: when\n").unwrap();
        assert!(fm.apply_to.is_empty());
        assert!(fm.agents.is_empty());
        assert!(!fm.core);
    }

    // ── The `<!-- core -->` toggle extraction (§4.4) ──────────────────────
    //
    // The defect: `render_manifest` injected the FULL BODY of every
    // `core: true` rule into the core block (47k chars for 5 rules), instead
    // of extracting only the `<!-- core -->`-marked lines (the rules-bind
    // plugin's `extractCoreBlock` toggle semantics + spec §4.4). These tests
    // pin the toggle state machine at the `extract_core_block` seam.

    #[test]
    fn extract_core_block_yields_only_marked_lines() {
        let body = "leading prose\n<!-- core -->\nALWAYS LAW ONE\nALWAYS LAW TWO\n<!-- core -->\ntrailing prose\n";
        let out = extract_core_block(body).expect("even markers extract");
        assert_eq!(
            out, "ALWAYS LAW ONE\nALWAYS LAW TWO",
            "only the marked lines are emitted"
        );
        assert!(
            !out.contains("leading prose"),
            "text before the open marker is dropped"
        );
        assert!(
            !out.contains("trailing prose"),
            "text after the close marker is dropped"
        );
    }

    #[test]
    fn extract_core_block_handles_multiple_pairs() {
        // The identical marker opens AND closes; multiples are handled (the
        // rules-bind plugin verified canary-main-reconciliation.md carries two
        // pairs: l.21/23 and l.133/135).
        let body = "<!-- core -->\nPAIR ONE\n<!-- core -->\nbetween\n<!-- core -->\nPAIR TWO\n<!-- core -->\n";
        let out = extract_core_block(body).expect("two even pairs extract");
        assert_eq!(
            out, "PAIR ONE\nPAIR TWO",
            "both pairs' interiors are emitted"
        );
        assert!(
            !out.contains("between"),
            "text between the pairs is dropped"
        );
    }

    #[test]
    fn extract_core_block_odd_markers_yield_none() {
        // An odd marker count (unclosed pair) yields NO extraction — never
        // capture-to-EOF (the odd-marker parity guarantee).
        let body = "<!-- core -->\nALWAYS LAW\n(unclosed)";
        assert!(
            extract_core_block(body).is_none(),
            "odd markers → no extraction"
        );
    }

    #[test]
    fn extract_core_block_no_markers_yields_empty() {
        assert_eq!(
            extract_core_block("no markers here\n").unwrap(),
            "",
            "no markers → empty block"
        );
    }

    #[test]
    fn render_manifest_core_true_without_markers_contributes_nothing() {
        // §4.4 + the litmus: a `core: true` rule with NO `<!-- core -->`
        // markers (or an odd count) contributes NOTHING to the core block —
        // the fix's fail-open contract (never capture the full body, never
        // capture-to-EOF).
        let hook = RulesHook::new(RulesHookConfig::default());
        let rule = Rule {
            path: PathBuf::from("/global/no-marker-core.md"),
            frontmatter: RuleFrontmatter {
                name: "no-marker-core".into(),
                description: "when".into(),
                core: true,
                ..Default::default()
            },
            scope: "global".into(),
            mtime_secs: 0,
            body: "The FULL body must NOT be injected.\n".into(),
            depth: 0,
        };
        let manifest = hook.render_manifest(&[rule]);
        assert!(
            !manifest.contains("## Core (never skipped)"),
            "a core rule with no markers emits no core block"
        );
        assert!(
            !manifest.contains("The FULL body"),
            "the full body is never injected as core"
        );
    }

    #[test]
    fn render_manifest_core_char_count_drops_to_marked_size() {
        // The manifest char count must drop to the ~index + marked-core size —
        // NOT the index + full-body size the defect produced. A large
        // `core: true` body of 40,000 chars with a tiny marked interior yields
        // a manifest far below the body size (and below the 11,000 budget the
        // post-fix spec cleanly fits).
        let hook = RulesHook::new(RulesHookConfig::default());
        let raw = format!(
            "---\nname: big-core\ndescription: marks a tiny core over a huge body\ncore: true\n---\n{}\n<!-- core -->\nONLY THIS IS CORE\nAND THIS\n<!-- core -->\n{}\n",
            "X".repeat(40_000),
            "Y".repeat(20_000),
        );
        let (_, body) = split_frontmatter(&raw).unwrap();
        let rule = Rule {
            path: PathBuf::from("/global/big-core.md"),
            frontmatter: RuleFrontmatter {
                name: "big-core".into(),
                description: "marks a tiny core over a huge body".into(),
                core: true,
                ..Default::default()
            },
            scope: "global".into(),
            mtime_secs: 0,
            body,
            depth: 0,
        };
        let manifest = hook.render_manifest(&[rule]);
        assert!(
            manifest.contains("ONLY THIS IS CORE"),
            "the marked interior is emitted"
        );
        assert!(
            manifest.contains("AND THIS"),
            "the second marked line is emitted"
        );
        assert!(
            manifest.len() < 11_000,
            "the manifest (index + marked core) must fit under the post-fix 11,000 budget — got {}",
            manifest.len()
        );
        assert!(
            !manifest.contains(&"X".repeat(40_000)),
            "the 40k-char bulk section is not in the manifest"
        );
        assert!(
            !manifest.contains(&"Y".repeat(20_000)),
            "the 20k-char trailing section is not in the manifest"
        );
    }

    #[test]
    fn extract_path_write_read_shell() {
        assert_eq!(
            extract_path("file_write", &serde_json::json!({"path": "a/b.md"})),
            Some("a/b.md".to_string())
        );
        assert_eq!(
            extract_path("file_read", &serde_json::json!({"file_path": "c/d.rs"})),
            Some("c/d.rs".to_string())
        );
        assert_eq!(
            extract_path("shell", &serde_json::json!({"command": "vim src/main.rs"})),
            Some("src/main.rs".to_string())
        );
        assert_eq!(
            extract_path("shell", &serde_json::json!({"command": "echo hello"})),
            None
        );
    }

    #[test]
    fn registry_records_and_reads_in_play_with_cap() {
        // Isolate: clear the registry first.
        {
            let mut guard = registry_inner().lock().unwrap();
            *guard = None;
        }
        record_in_play_path("director", "sess", "a.md", 50);
        record_in_play_path("director", "sess", "b.rs", 50);
        let paths = read_in_play_paths("director", "sess");
        assert_eq!(paths, vec!["a.md".to_string(), "b.rs".to_string()]);
        // Different session is isolated.
        assert!(read_in_play_paths("director", "other").is_empty());
        // Different alias is isolated.
        assert!(read_in_play_paths("worker", "sess").is_empty());
    }

    #[test]
    fn dedup_by_name_repo_wins_over_global() {
        let hook = RulesHook::new(RulesHookConfig::default());
        let mk = |name: &str, scope: &str, depth: usize| Rule {
            path: PathBuf::from(format!("/{scope}/{name}.md")),
            frontmatter: RuleFrontmatter {
                name: name.to_string(),
                description: "when".into(),
                ..Default::default()
            },
            scope: scope.to_string(),
            mtime_secs: 0,
            body: String::new(),
            depth,
        };
        let rules = vec![
            mk("event-driven-swarm", "global", 0),
            mk("event-driven-swarm", "repo:/repo", 0),
            mk("quorum-review", "global", 0),
        ];
        let deduped = hook.dedup_by_name(rules);
        assert_eq!(deduped.len(), 2);
        let ed = deduped
            .iter()
            .find(|r| r.name() == "event-driven-swarm")
            .unwrap();
        assert_eq!(ed.scope, "repo:/repo");
    }

    #[test]
    fn dedup_by_name_deepest_wins_within_scope() {
        // N4/§4.10: the same rule name within a scope resolves to the deepest
        // (most nested) scope-relative path; repo still beats global across
        // scopes regardless of depth.
        let hook = RulesHook::new(RulesHookConfig::default());
        let mk = |name: &str, scope: &str, depth: usize| Rule {
            path: PathBuf::from(format!("/{scope}/{name}.md")),
            frontmatter: RuleFrontmatter {
                name: name.to_string(),
                description: "when".into(),
                ..Default::default()
            },
            scope: scope.to_string(),
            mtime_secs: 0,
            body: String::new(),
            depth,
        };
        // Same global scope, two depths → the deeper (depth 2) wins.
        let global_shallow = mk("shared-rule", "global", 0);
        let global_deep = mk("shared-rule", "global", 2);
        let deduped = hook.dedup_by_name(vec![global_shallow.clone(), global_deep.clone()]);
        assert_eq!(deduped.len(), 1);
        assert_eq!(deduped[0].depth, 2, "deepest within a scope wins");

        // Repo still beats global even when the repo instance is shallower.
        let repo_shallow = mk("shared-rule", "repo:/repo", 0);
        let global_deep2 = mk("shared-rule", "global", 5);
        let deduped2 = hook.dedup_by_name(vec![global_deep2, repo_shallow]);
        assert_eq!(deduped2.len(), 1);
        assert_eq!(
            deduped2[0].scope, "repo:/repo",
            "repo still beats global across scopes, depth notwithstanding"
        );
    }

    #[tokio::test]
    async fn prompt_build_manifest_truncation_preserves_closing_tag() {
        // When the manifest is over `manifest_budget`, the `<instructions>`
        // block must STAY well-formed: the closing `</instructions>` tag must
        // survive so downstream parsers (the eval inventory) see a closed block
        // — the P1 AFTER run caught the old head-truncate cutting the close tag
        // and leaving a dangling block.
        let dir = std::env::temp_dir().join(format!("zc-rules-trunc-{}", std::process::id()));
        let rules_dir = dir.join("rules");
        std::fs::create_dir_all(&rules_dir).unwrap();
        // A corpus large enough to overflow a deliberately tiny budget.
        for i in 0..40 {
            std::fs::write(
                rules_dir.join(format!("rule-{i:02}.md")),
                format!(
                    "---\nname: rule-{i:02}\ndescription: binds when doing rule-{i:02} work with a long enough description to fill the manifest quickly\n---\nBody {i}.\n"
                ),
            )
            .unwrap();
        }

        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: rules_dir.to_string_lossy().into_owned(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: false,
            manifest_budget: 1024, // force truncation
            attach_budget: 8000,
            ..RulesHookConfig::default()
        });
        let ctx = PromptBuildHookContext::new("director", dir.clone(), "sess-1", "turn-1");
        match hook
            .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(prompt) => {
                assert!(prompt.contains("<instructions>"), "opening tag present");
                assert!(
                    prompt.contains("</instructions>"),
                    "closing tag must survive truncation — got a dangling block"
                );
                assert!(
                    prompt.contains("instruction index truncated"),
                    "the truncation note is emitted"
                );
            }
            HookResult::Cancel(_) => panic!("rules hook must continue"),
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn prompt_build_row_carries_prompt_memo_counters() {
        let _writer_guard = zeroclaw_log::__private_test_writer_lock();
        let _hook_guard = zeroclaw_log::__private_test_hook_lock();
        zeroclaw_log::try_install_capture_subscriber();
        let mut rx = zeroclaw_log::subscribe_or_install();
        while rx.try_recv().is_ok() {}

        let dir = std::env::temp_dir().join(format!("zc-rules-memo-test-{}", std::process::id()));
        let ws = dir.join("workspace");
        let rules_dir = ws.join(".agents").join("rules");
        std::fs::create_dir_all(&rules_dir).unwrap();
        std::fs::write(
            rules_dir.join("memo-probe.md"),
            "---\nname: memo-probe\ndescription: binds when probing memo counters\n---\nBody here.\n",
        )
        .unwrap();

        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: false,
            ..RulesHookConfig::default()
        });
        let ctx = PromptBuildHookContext::new("memo-probe-agent", ws, "sess-1", "turn-memo-1");
        match hook
            .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(_) => {}
            HookResult::Cancel(_) => panic!("rules hook must continue"),
        }

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let mut row = None;
        while std::time::Instant::now() < deadline {
            match tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await {
                Ok(Ok(value)) => {
                    if value
                        .get("message")
                        .and_then(|v| v.as_str())
                        .is_some_and(|m| m == "rules block injected into system prompt")
                    {
                        row = Some(value);
                        break;
                    }
                }
                Ok(Err(_)) => break,
                Err(_) => continue,
            }
        }

        zeroclaw_log::clear_broadcast_hook();
        let value = row.expect("a non-empty rules block must emit its injection row");
        assert!(
            value["attributes"]["prompt_memo_hits"].is_u64()
                && value["attributes"]["prompt_memo_misses"].is_u64(),
            "the rules row must carry the production memo counters, got: {value}"
        );
    }

    async fn prompt_build_appends_manifest_and_core_for_workspace_scope() {
        let dir = std::env::temp_dir().join(format!("zc-rules-test-{}", std::process::id()));
        let ws = dir.join("workspace");
        let rules_dir = ws.join(".agents").join("rules");
        std::fs::create_dir_all(&rules_dir).unwrap();
        std::fs::write(
            rules_dir.join("event-driven-swarm.md"),
            "---\nname: event-driven-swarm\ndescription: binds when doing async work\ncore: true\n---\nPreamble prose (NOT core — outside the markers).\n<!-- core -->\nNever sleep-poll; watch.\nSecond core line.\n<!-- core -->\nTrailing prose (NOT core).\n",
        )
        .unwrap();
        std::fs::write(
            rules_dir.join("quorum-review.md"),
            "---\nname: quorum-review\ndescription: binds when running a review\napplyTo: \"*.rs\"\n---\nBody here.\n",
        )
        .unwrap();

        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: false,
            ..RulesHookConfig::default()
        });
        // Write hook needs the config passed; it's already set. Use the hook's
        // block builder directly by invoking the prompt hook.
        let ctx = PromptBuildHookContext::new("director", ws.clone(), "sess-1", "turn-9");
        match hook
            .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(prompt) => {
                assert!(prompt.contains("SYSTEM"), "original prompt preserved");
                assert!(prompt.contains("<instructions>"), "manifest present");
                assert!(prompt.contains("event-driven-swarm"), "rule indexed");
                assert!(prompt.contains("quorum-review"), "rule indexed");
                assert!(
                    prompt.contains("## Core (never skipped)"),
                    "core block present"
                );
                assert!(
                    prompt.contains("Never sleep-poll"),
                    "marked core line injected"
                );
                assert!(
                    prompt.contains("Second core line."),
                    "second marked line injected"
                );
                assert!(
                    prompt.contains("<!-- from event-driven-swarm -->"),
                    "the core block carries the source rule name as a comment prefix"
                );
                assert!(
                    !prompt.contains("Preamble prose"),
                    "text OUTSIDE the markers is NOT in the core block"
                );
                assert!(
                    !prompt.contains("Trailing prose"),
                    "trailing text after the closing marker is NOT in the core block"
                );
                assert!(
                    !prompt.contains("Body here."),
                    "no in-play paths → no attach body"
                );
            }
            HookResult::Cancel(_) => panic!("rules hook must continue"),
        }

        // After a write-tool event touches a `.rs` path, the matching rule's
        // body attaches on the next prompt build.
        let turn_key = format!("turn-9:0:0");
        let tc = ToolCallHookContext::new(&turn_key);
        hook.on_after_tool_call_with_context_and_args(
            &tc,
            "file_write",
            &serde_json::json!({"path": "src/lib.rs"}),
            &ToolResult {
                success: true,
                output: "ok".into(),
                error: None,
            },
            Duration::ZERO,
        )
        .await;

        let ctx2 = PromptBuildHookContext::new("director", ws.clone(), "sess-1", "turn-9");
        match hook
            .before_prompt_build_with_context(&ctx2, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(prompt) => {
                assert!(prompt.contains("## Attached — files in play this session"));
                assert!(prompt.contains("Body here."), "in-play `.rs` attaches body");
            }
            HookResult::Cancel(_) => panic!("rules hook must continue"),
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn repo_scope_resolves_from_workspace_relative_in_play_path() {
        // CONTEXT-LAYERS-REPO-SCOPE-ANCHOR: an in-play path recorded from a
        // tool arg is workspace-RELATIVE (`demo-repo/HELLO.md`), but the
        // daemon's CWD is not the agent workspace — the bare relative path
        // resolved against `git -C`/ancestor-walk from the wrong root, so a
        // nested repo's rules were never discovered. The path must be anchored
        // to the session workspace before repo-root resolution.
        let dir = std::env::temp_dir().join(format!("zc-rules-repo-{}", std::process::id()));
        let ws = dir.join("workspace");
        let repo = ws.join("demo-repo");
        let rules_dir = repo.join(".agents").join("rules");
        std::fs::create_dir_all(&rules_dir).unwrap();
        std::fs::write(
            rules_dir.join("demo-scope.md"),
            "---\nname: demo-scope\ndescription: binds when working inside demo-repo.\n---\nBody.\n",
        )
        .unwrap();
        // A real git repo so `git rev-parse --show-toplevel` resolves, and a
        // touch file so the in-play path's parent is a filename's parent.
        std::fs::write(repo.join("HELLO.md"), "# hi\n").unwrap();
        let _ = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .arg("init")
            .arg("-q")
            .status();
        let _ = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["-c", "user.email=t@t", "-c", "user.name=t", "add", "-A"])
            .status();
        let _ = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args([
                "-c",
                "user.email=t@t",
                "-c",
                "user.name=t",
                "commit",
                "-q",
                "-m",
                "seed",
            ])
            .status();

        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: true,
            repo_roots_max: 4,
            manifest_budget: 8192,
            attach_budget: 8000,
            ..RulesHookConfig::default()
        });

        // Record a workspace-relative in-play path (the tool-arg shape).
        {
            let mut guard = registry_inner().lock().unwrap_or_else(|p| p.into_inner());
            *guard = None;
        }
        record_in_play_path("director", "sess", "demo-repo/HELLO.md", 50);

        // The `director` replica of the workspace model the prompt build uses:
        // the workspace is `ws`, the in-play path is relative.
        let ctx = PromptBuildHookContext::new("director", ws.clone(), "sess", "turn-1");
        let mut discovery = DiscoveryAgg::default();
        let roots = hook.resolve_repo_roots(&ctx, &mut discovery);
        // git resolves the repo root canonically (macOS `/var` → `/private/var`),
        // so compare canonicalized.
        let expected = repo.canonicalize().unwrap_or(repo.clone());
        assert!(
            roots
                .iter()
                .any(|r| r.canonicalize().map(|c| c == expected).unwrap_or(false)),
            "a workspace-relative in-play path must resolve its nested repo root; got {roots:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn scan_agents_md_lists_root_and_nested() {
        let dir = std::env::temp_dir().join(format!("zc-agents-scan-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("AGENTS.md"), "root\n").unwrap();
        std::fs::write(dir.join("sub").join("AGENTS.md"), "nested\n").unwrap();

        let found = scan_agents_md(&dir);
        assert_eq!(found.len(), 2);
        let by_name: Vec<(bool, String)> = found
            .iter()
            .map(|(p, is_root)| (*is_root, p.to_string_lossy().into_owned()))
            .collect();
        assert!(
            by_name
                .iter()
                .any(|(r, p)| *r && p.ends_with("AGENTS.md") && !p.contains("/sub/"))
        );
        assert!(
            by_name
                .iter()
                .any(|(r, p)| !*r && p.contains("/sub/AGENTS.md"))
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Bounded discovery + mtime cache (discovery-fix) ──────────

    #[test]
    fn walk_floor_finds_nested_repo_and_prunes_git() {
        // A nested repo (dir with `.git`) under a non-repo floor is discovered;
        // `.git/` INTERNALS (a file inside `.git/`) are never marked/indexed.
        let dir = std::env::temp_dir().join(format!("zc-bounded-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("nested").join(".git")).unwrap();
        std::fs::write(dir.join("nested").join(".git").join("index"), "x").unwrap();
        std::fs::write(dir.join("nested").join("AGENTS.md"), "law\n").unwrap();

        let (roots, markers, agents) = walk_floor(&dir, 16);

        // The nested repo is a discovered root.
        let canon_nested = canon(&dir.join("nested"));
        assert!(
            roots.iter().any(|r| *r == canon_nested),
            "nested repo root discovered; got {roots:?}"
        );
        // The nested AGENTS.md is indexed.
        assert!(
            agents.iter().any(|p| p.ends_with("AGENTS.md")),
            "nested AGENTS.md indexed; got {agents:?}"
        );
        // No marker descends INTO `.git/` internals.
        assert!(
            !markers
                .iter()
                .any(|(p, _)| p.to_string_lossy().contains("/.git/index")),
            "`.git/` internals are pruned from markers; got {markers:?}"
        );
        // The `.git` dir itself IS a marker (signals the repo root).
        assert!(
            markers
                .iter()
                .any(|(p, k)| *k == MarkerKind::Git && p.ends_with(".git")),
            "the `.git` dir itself is recorded as a marker"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn walk_floor_prunes_cargo_cache_and_honours_gitignore() {
        let dir = std::env::temp_dir().join(format!("zc-prune-{}", std::process::id()));
        // `.cargo` and `.cache` always pruned.
        std::fs::create_dir_all(dir.join(".cargo").join("registry")).unwrap();
        std::fs::create_dir_all(dir.join(".cache").join("uv")).unwrap();
        std::fs::write(dir.join(".cache").join("uv").join("blob"), "x").unwrap();
        // A gitignored dir (`target/`) pruned via .gitignore.
        std::fs::create_dir_all(dir.join("target")).unwrap();
        std::fs::write(dir.join("target").join("AGENTS.md"), "ignored\n").unwrap();
        std::fs::write(dir.join(".gitignore"), "target/\n").unwrap();
        // A legitimate nested repo that must STILL be found.
        std::fs::create_dir_all(dir.join("skill-lab.gen")).unwrap();
        std::fs::write(dir.join("skill-lab.gen").join(".git"), "gitdir: fake\n").unwrap();
        std::fs::write(dir.join("skill-lab.gen").join("AGENTS.md"), "lab\n").unwrap();

        let (roots, markers, agents) = walk_floor(&dir, 16);

        // No marker/index descends into `.cargo`, `.cache`, or `target`.
        let s = |p: &Path| p.to_string_lossy().into_owned();
        assert!(
            !markers.iter().any(|(p, _)| s(p).contains("/.cargo/")),
            ".cargo pruned"
        );
        assert!(
            !markers.iter().any(|(p, _)| s(p).contains("/.cache/")),
            ".cache pruned"
        );
        assert!(
            !agents.iter().any(|p| s(p).contains("/target/AGENTS.md")),
            "gitignored target/ AGENTS.md is not indexed"
        );
        // `skill-lab.gen` is NOT pruned (a worktree-like dir can be a repo).
        let mut found_lab = roots.iter().any(|r| s(r).ends_with("skill-lab.gen"));
        found_lab = found_lab
            || agents
                .iter()
                .any(|p| s(p).ends_with("/skill-lab.gen/AGENTS.md"));
        assert!(
            found_lab,
            "skill-lab.gen (a possible checkout) is still scanned"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_hit_is_stat_only_no_second_walk() {
        // A second discover_floor_cached on an unchanged tree must reuse the
        // cached manifest (was_walked == false): no re-traversal.
        let dir = std::env::temp_dir().join(format!("zc-cache-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("repo").join(".agents").join("rules")).unwrap();
        std::fs::write(dir.join("repo").join("AGENTS.md"), "law\n").unwrap();

        let (roots1, agents1, walked1) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(walked1, "first call walks");
        assert!(
            roots1.iter().any(|r| r.ends_with("repo")),
            "first walk finds the nested repo; got {roots1:?}"
        );

        // Second call: stat-only cache hit.
        let (roots2, agents2, walked2) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(!walked2, "unchanged tree → stat-only cache hit, no re-walk");
        assert_eq!(roots1, roots2, "cached roots match the first walk");
        assert_eq!(agents1, agents2, "cached AGENTS.md set matches");

        // Changing an EXISTING marker's mtime invalidates the cache → the
        // stale snapshot is SERVED and a refresh walk is kicked in the
        // background (stale-while-revalidate: a turn never waits on a walk).
        // Set the marker to a deterministically older mtime (avoids second-
        // granularity flakiness of a same-second content write).
        std::fs::write(dir.join("repo").join("AGENTS.md"), "law v2\n").unwrap();
        {
            let f = std::fs::File::options()
                .write(true)
                .open(dir.join("repo").join("AGENTS.md"))
                .unwrap();
            let older = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
            f.set_modified(older).unwrap();
        }
        let (_roots3, _agents3, walked3) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(
            !walked3,
            "a changed marker invalidates → stale served, refresh kicked (no inline walk)"
        );
        assert!(
            discovery_wait_walk_done(&dir, std::time::Duration::from_secs(5)),
            "the kicked background refresh completes"
        );
        let (roots4, _agents4, walked4) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(!walked4, "the refreshed entry is a stat-only hit");
        assert!(
            roots4 == roots1,
            "the refresh re-found the same repo roots; got {roots4:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discovery_cache_ttl_picks_up_markers_that_appear() {
        // The mtime check only sees markers it RECORDED. A marker that appears
        // later (a new AGENTS.md, a newly cloned repo) must be found by the
        // structural TTL re-walk — that is the bounded-invalidation contract:
        // never re-walk every turn, but never go permanently blind either.
        let dir = std::env::temp_dir().join(format!("zc-ttl-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("nested")).unwrap();
        std::fs::write(dir.join("nested").join("keep"), "x").unwrap();

        let (roots1, agents1, walked1) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(walked1, "first call walks");
        assert!(roots1.is_empty(), "no repo yet: {roots1:?}");
        assert!(agents1.is_empty(), "no AGENTS.md yet: {agents1:?}");

        // A NEW marker appears one level down (the floor's own mtime does not
        // move for a grandchild, and no recorded marker changed).
        std::fs::write(dir.join("nested").join("AGENTS.md"), "new law\n").unwrap();

        // Within the TTL the cached view is served (documented bounded staleness).
        let (_r, agents_within_ttl, walked_within_ttl) =
            discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(!walked_within_ttl, "within the TTL: stat-only, no re-walk");
        assert!(
            agents_within_ttl.is_empty(),
            "bounded staleness: the new marker is not seen inside the TTL window"
        );

        // Once the TTL elapses the stale snapshot is SERVED and a structural
        // refresh walk is kicked in the background; the next call sees the
        // refreshed markers.
        let (_r2, agents_served_stale, walked_after_ttl) =
            discover_floor_read_tuple(&dir, std::time::Duration::ZERO);
        assert!(
            !walked_after_ttl,
            "TTL elapsed → stale-while-revalidate: the snapshot is served, the refresh is kicked"
        );
        assert!(
            agents_served_stale.is_empty(),
            "the served snapshot is the pre-appearance view"
        );
        assert!(
            discovery_wait_walk_done(&dir, std::time::Duration::from_secs(5)),
            "the kicked background refresh completes"
        );
        let (_r3, agents_after_ttl, walked_after_refresh) =
            discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(
            !walked_after_refresh,
            "the refreshed entry is a stat-only hit"
        );
        assert!(
            agents_after_ttl
                .iter()
                .any(|p| p.ends_with("nested/AGENTS.md")),
            "the marker that appeared is discovered after the refresh; got {agents_after_ttl:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn warm_discovery_populates_the_cache_for_the_first_turn() {
        // Startup warm-up: after `warm_discovery`, the first turn's read is a
        // stat-only cache hit — the pod never pays the walk on a live turn.
        let dir = std::env::temp_dir().join(format!("zc-warm-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("repo").join(".agents").join("rules")).unwrap();
        std::fs::write(dir.join("repo").join("AGENTS.md"), "law\n").unwrap();

        warm_discovery_engine(&dir);

        let (roots, agents, walked) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(
            !walked,
            "after warm-up the turn is a stat-only hit (no walk)"
        );
        assert!(
            roots.iter().any(|r| r.ends_with("repo")),
            "warm found the repo"
        );
        assert!(
            agents.iter().any(|p| p.ends_with("AGENTS.md")),
            "warm indexed AGENTS.md"
        );

        // A missing floor is a no-op, never a panic.
        warm_discovery(&dir.join("does-not-exist"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Discovery walk concurrency (stale-while-revalidate / single-flight)
    // ── The rules-discovery-walk fix's behavior boundary: a turn NEVER waits
    // ── on a walk, and the discovery state lock is NEVER held across one.

    #[test]
    fn discovery_stale_while_revalidate_serves_snapshot_then_refresh_lands() {
        // After the structural TTL expires the cached snapshot is SERVED
        // immediately and the refresh is kicked in the background; the NEXT
        // call sees the refreshed markers.
        let dir = std::env::temp_dir().join(format!("zc-swr-c-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("repo").join(".agents").join("rules")).unwrap();
        std::fs::write(dir.join("repo").join("AGENTS.md"), "law\n").unwrap();

        let (roots1, _a1, walked1) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(walked1, "first call walks (the cold path still delivers)");
        assert!(roots1.iter().any(|r| r.ends_with("repo")));

        // A NEW repo appears — invisible to the recorded markers' mtimes.
        std::fs::create_dir_all(dir.join("repo2").join(".agents").join("rules")).unwrap();
        std::fs::write(dir.join("repo2").join("AGENTS.md"), "law2\n").unwrap();

        // TTL forced to ZERO: the entry is structurally expired. The call must
        // SERVE the cached snapshot and kick the refresh in the background.
        let (stale_roots, _sa, walked_stale) =
            discover_floor_read_tuple(&dir, std::time::Duration::ZERO);
        assert!(
            !walked_stale,
            "SWR: an expired entry is served without an inline walk"
        );
        assert!(
            !stale_roots.iter().any(|r| r.ends_with("repo2")),
            "the stale snapshot is served while the refresh runs; got {stale_roots:?}"
        );

        assert!(
            discovery_wait_walk_done(&dir, std::time::Duration::from_secs(5)),
            "the kicked background refresh completes"
        );
        let (roots2, _a2, walked2) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(!walked2, "the refreshed entry is a stat-only hit");
        assert!(
            roots2.iter().any(|r| r.ends_with("repo2")),
            "the next call sees the refreshed markers; got {roots2:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discovery_stale_serve_does_not_block_while_refresh_walk_runs() {
        // A caller whose entry went stale returns the STALE snapshot at once
        // while the refresh walk runs in the background; a concurrent caller
        // inside the flight window is served the same way (single-flight — no
        // second walk, no block).
        let dir = std::env::temp_dir().join(format!("zc-swr-a-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("repo").join(".agents").join("rules")).unwrap();
        std::fs::write(dir.join("repo").join("AGENTS.md"), "law\n").unwrap();

        let (roots1, _a1, walked1) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(walked1, "first call walks");
        assert!(roots1.iter().any(|r| r.ends_with("repo")));

        std::fs::create_dir_all(dir.join("repo2").join(".agents").join("rules")).unwrap();
        walk_floor_test_slowdown_set(&dir, std::time::Duration::from_millis(400));

        // Caller 1: must return the STALE snapshot while the background
        // refresh runs — never wait for the walk. The kick registers the
        // slot before returning, so the in-flight premise holds without
        // polling.
        let (r1, _a1, walked1s) = discover_floor_read_tuple(&dir, std::time::Duration::ZERO);
        assert!(!walked1s, "stale serve, not an inline walk");
        assert!(
            !r1.iter().any(|r| r.ends_with("repo2")),
            "the stale snapshot is served while the refresh runs; got {r1:?}"
        );
        assert!(
            discovery_inflight_contains(&dir),
            "the refresh is STILL in flight: the caller did not block on it"
        );

        // A second caller inside the flight window is served stale too.
        let (r2, _a2, walked2) = discover_floor_read_tuple(&dir, std::time::Duration::ZERO);
        assert!(
            !walked2,
            "concurrent caller: stale serve, no block, no second walk"
        );
        assert!(!r2.iter().any(|r| r.ends_with("repo2")));

        assert!(
            discovery_wait_walk_done(&dir, std::time::Duration::from_secs(5)),
            "the refresh completes"
        );
        let (r3, _a3, _w3) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        assert!(
            r3.iter().any(|r| r.ends_with("repo2")),
            "the refresh landed for later callers; got {r3:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discovery_cached_hit_answers_while_another_floor_walk_runs() {
        // The discovery state lock must never be held across a walk: a cached
        // hit for floor B answers while floor A's walk is in flight.
        let dir_a = std::env::temp_dir().join(format!("zc-swr-b-a-{}", std::process::id()));
        let dir_b = std::env::temp_dir().join(format!("zc-swr-b-b-{}", std::process::id()));
        std::fs::create_dir_all(dir_a.join("repo-a").join(".agents").join("rules")).unwrap();
        std::fs::write(dir_a.join("repo-a").join("AGENTS.md"), "law-a\n").unwrap();
        std::fs::create_dir_all(dir_b.join("repo-b").join(".agents").join("rules")).unwrap();

        warm_discovery_engine(&dir_a); // A: cached (a real walk happened).
        warm_discovery_engine(&dir_b); // B: cached through the synchronous warm path.

        // Invalidate A's recorded marker and slow its refresh walk: the next
        // A read serves stale and KICKS the walk, returning with the slot
        // registered — so the in-flight premise holds without any polling.
        {
            let f = std::fs::File::options()
                .write(true)
                .open(dir_a.join("repo-a").join("AGENTS.md"));
            if let Ok(f) = f {
                let older = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
                f.set_modified(older).unwrap();
            }
        }
        walk_floor_test_slowdown_set(&dir_a, std::time::Duration::from_millis(400));
        let (_stale_roots, _stale_agents, stale_walked) =
            discover_floor_read_tuple(&dir_a, DISCOVERY_CACHE_TTL);
        assert!(
            !stale_walked,
            "A's invalidated read serves stale (the walk is kicked, not run inline)"
        );
        assert!(
            discovery_inflight_contains(&dir_a),
            "premise: floor A's walk is in flight"
        );

        // B's cached hit must answer while A's walk is still running.
        let (roots_b, _ab, walked_b) = discover_floor_read_tuple(&dir_b, DISCOVERY_CACHE_TTL);
        assert!(!walked_b, "B is a stat-only hit");
        assert!(
            roots_b.iter().any(|r| r.ends_with("repo-b")),
            "B answers from its cache; got {roots_b:?}"
        );
        assert!(
            discovery_inflight_contains(&dir_a),
            "A's walk was still in flight when B answered: the lock is not held across a walk"
        );

        assert!(
            discovery_wait_walk_done(&dir_a, std::time::Duration::from_secs(5)),
            "A's refresh completes"
        );
        let (roots_a, _aa, walked_a) = discover_floor_read_tuple(&dir_a, DISCOVERY_CACHE_TTL);
        assert!(!walked_a, "A's refreshed entry is a stat-only hit");
        assert!(roots_a.iter().any(|r| r.ends_with("repo-a")));

        let _ = std::fs::remove_dir_all(&dir_a);
        let _ = std::fs::remove_dir_all(&dir_b);
    }

    // ── Rules-hook OTel instrumentation (the dark-gap scope, Dec 21) ──

    /// Records every observer event the rules hook emits, for field
    /// assertions. Observers receive clones; the hook must never see a
    /// failure from recording.
    #[derive(Default)]
    struct RecordingObserver(std::sync::Mutex<Vec<ObserverEvent>>);

    impl RecordingObserver {
        fn events(&self) -> Vec<ObserverEvent> {
            self.0.lock().unwrap_or_else(|p| p.into_inner()).clone()
        }
    }

    impl Observer for RecordingObserver {
        fn record_event(&self, event: &ObserverEvent) {
            self.0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(event.clone());
        }

        fn record_metric(&self, _metric: &ObserverMetric) {}

        fn name(&self) -> &str {
            "recording-rules-test"
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    fn instr_workspace(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("{tag}-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("repo").join(".agents").join("rules")).unwrap();
        std::fs::write(
            dir.join("repo")
                .join(".agents")
                .join("rules")
                .join("instr-rule.md"),
            "---\nname: instr-rule\ndescription: instrumentation probe rule\ncore: true\n---\n<!-- core -->\nInstrumented law.\n<!-- core -->\n",
        )
        .unwrap();
        std::fs::write(dir.join("repo").join("AGENTS.md"), "law\n").unwrap();
        dir
    }

    #[tokio::test]
    async fn rules_hook_emits_observer_events_with_discovery_fields() {
        // The rules.hook / rules.discovery telemetry contract: the hook emits
        // one RulesHook event per prompt build (child-of-turn fields set) and
        // one RulesDiscovery event per discovery read, with the walk/cache
        // outcome and the blocked-time fields.
        let dir = instr_workspace("zc-rules-otel");
        let obs = std::sync::Arc::new(RecordingObserver::default());
        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: true,
            snapshot_enabled: false, // pins the V45 fallback engine's contract
            ..RulesHookConfig::default()
        });

        let ctx1 = PromptBuildHookContext::new("instr-agent", dir.clone(), "sess-1", "turn-1")
            .with_observer(obs.clone());
        match hook
            .before_prompt_build_with_context(&ctx1, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(_) => {}
            HookResult::Cancel(_) => panic!("rules hook must continue"),
        }

        let events = obs.events();
        let hook_events: Vec<&ObserverEvent> = events
            .iter()
            .filter(|e| matches!(e, ObserverEvent::RulesHook { .. }))
            .collect();
        assert!(
            !hook_events.is_empty(),
            "the prompt build must emit a RulesHook event; got {events:?}"
        );
        let first = hook_events[0];
        let ObserverEvent::RulesHook {
            alias,
            turn_id,
            duration,
            injected_chars,
            manifest_count,
            attached_count: _,
            discovery_cache_hit,
            discovery_walked,
            ..
        } = first
        else {
            unreachable!()
        };
        assert_eq!(alias, "instr-agent");
        assert_eq!(turn_id.as_deref(), Some("turn-1"));
        assert!(
            *duration > std::time::Duration::ZERO,
            "the build measured its duration"
        );
        assert!(*injected_chars > 0, "the rules block was injected");
        assert!(*manifest_count >= 1, "the manifest lists the probe rule");
        assert!(
            !*discovery_cache_hit,
            "the first build's discovery walked (cold)"
        );
        assert!(*discovery_walked, "the first build's read walked");

        let discovery_events: Vec<&ObserverEvent> = events
            .iter()
            .filter(|e| matches!(e, ObserverEvent::RulesDiscovery { .. }))
            .collect();
        assert!(
            !discovery_events.is_empty(),
            "the build must emit RulesDiscovery events per read"
        );
        assert!(
            discovery_events.iter().any(|e| matches!(
                e,
                ObserverEvent::RulesDiscovery {
                    walked: true,
                    background: false,
                    ..
                }
            )),
            "the first build's substantive read reports its walk"
        );
        assert!(
            discovery_events
                .iter()
                .filter(|e| matches!(
                    e,
                    ObserverEvent::RulesDiscovery {
                        background: false,
                        ..
                    }
                ))
                .all(|e| matches!(
                    e,
                    ObserverEvent::RulesDiscovery {
                        turn_id: Some(_),
                        ..
                    }
                )),
            "turn-path discovery events carry the turn id"
        );

        // Second turn: the discovery cache is warm — stat-only hit, no walk.
        let ctx2 = PromptBuildHookContext::new("instr-agent", dir.clone(), "sess-1", "turn-2")
            .with_observer(obs.clone());
        match hook
            .before_prompt_build_with_context(&ctx2, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(_) => {}
            HookResult::Cancel(_) => panic!("rules hook must continue"),
        }
        let events2 = obs.events();
        let hook2: Vec<&ObserverEvent> = events2
            .iter()
            .filter(|e| matches!(e, ObserverEvent::RulesHook { .. }))
            .collect();
        assert!(
            hook2.len() >= 2,
            "the second build emits its own RulesHook event"
        );
        let ObserverEvent::RulesHook {
            turn_id: turn2,
            discovery_cache_hit: hit2,
            discovery_walked: walked2,
            ..
        } = hook2[1]
        else {
            unreachable!()
        };
        assert_eq!(turn2.as_deref(), Some("turn-2"));
        assert!(*hit2, "the warm build's reads are stat-only cache hits");
        assert!(!*walked2, "the warm build walked nothing");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn rules_background_refresh_emits_its_own_discovery_event() {
        // The stale-while-revalidate refresh walk runs on its own thread with
        // no turn of its own: it emits a RulesDiscovery event with
        // turn_id=None and background=true, carrying the walk's real timings.
        let dir = instr_workspace("zc-rules-otel-bg");
        let obs = std::sync::Arc::new(RecordingObserver::default());
        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: true,
            snapshot_enabled: false, // pins the V45 fallback engine's contract
            ..RulesHookConfig::default()
        });

        let ctx1 = PromptBuildHookContext::new("instr-agent", dir.clone(), "sess-1", "turn-1")
            .with_observer(obs.clone());
        let _ = hook
            .before_prompt_build_with_context(&ctx1, "SYSTEM".to_string())
            .await;

        // Invalidate a recorded marker's mtime, then slow the refresh walk so
        // it is observably in flight.
        {
            let f = std::fs::File::options()
                .write(true)
                .open(dir.join("repo").join("AGENTS.md"))
                .unwrap();
            let older = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
            f.set_modified(older).unwrap();
        }
        walk_floor_test_slowdown_set(&dir, std::time::Duration::from_millis(400));

        let ctx2 = PromptBuildHookContext::new("instr-agent", dir.clone(), "sess-1", "turn-2")
            .with_observer(obs.clone());
        let _ = hook
            .before_prompt_build_with_context(&ctx2, "SYSTEM".to_string())
            .await;

        // The background walk (slow) must publish its own event.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut background_event = None;
        while std::time::Instant::now() < deadline {
            let events = obs.events();
            if let Some(e) = events.iter().find(|e| {
                matches!(
                    e,
                    ObserverEvent::RulesDiscovery {
                        background: true,
                        ..
                    }
                )
            }) {
                background_event = Some(e.clone());
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let e =
            background_event.expect("the background refresh emits its own RulesDiscovery event");
        let ObserverEvent::RulesDiscovery {
            turn_id,
            background,
            walked,
            cache_hit,
            roots,
            ..
        } = &e
        else {
            unreachable!()
        };
        assert!(*background, "emitted by the walk thread");
        assert!(turn_id.is_none(), "the background walk has no turn id");
        assert!(*walked, "the background event reports the walk");
        assert!(!*cache_hit, "a walk is not a cache hit");
        assert!(*roots >= 1, "the walk found the repo");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn walk_prunes_generated_dependency_dirs() {
        // The generated/dependency dir names (node_modules, target, …) can
        // never hold a repo root or `.agents/rules`; on the prod floor they
        // covered 67,005 of 3,128,736 dirs (2026-12-21 measure). The walk
        // must skip their whole subtrees — including any `.git` or
        // `AGENTS.md` planted inside them — so the visited count stays at
        // the real tree's size.
        let dir = std::env::temp_dir().join(format!("zc-rules-prune-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        // The real tree: one repo root with a rules dir + AGENTS.md, plus a
        // plain nested directory that is walked normally.
        std::fs::create_dir_all(dir.join("repo").join(".agents").join("rules")).unwrap();
        std::fs::write(dir.join("repo").join("AGENTS.md"), "law\n").unwrap();
        std::fs::write(
            dir.join("repo").join(".agents").join("rules").join("r.md"),
            "---\nname: r\ndescription: probe\n---\nBody.\n",
        )
        .unwrap();
        for i in 0..200 {
            std::fs::create_dir_all(dir.join("src").join(format!("mod-{i}"))).unwrap();
        }
        // The dependency trees: 500 dirs under node_modules and 300 under
        // target, each carrying markers that must NEVER be discovered.
        for i in 0..500 {
            std::fs::create_dir_all(dir.join("node_modules").join(format!("pkg-{i}"))).unwrap();
        }
        std::fs::create_dir_all(dir.join("node_modules").join("vendored").join(".git")).unwrap();
        std::fs::write(
            dir.join("node_modules").join("vendored").join("AGENTS.md"),
            "must never be discovered\n",
        )
        .unwrap();
        for i in 0..300 {
            std::fs::create_dir_all(dir.join("target").join(format!("build-{i}"))).unwrap();
        }
        std::fs::create_dir_all(dir.join("target").join("fake-repo").join(".git")).unwrap();

        let started = std::time::Instant::now();
        let outcome = walk_floor_bounded(&dir, SHALLOW_ROOT_SCAN_DEPTH, WalkBudget::production());
        let walk_ms = started.elapsed().as_millis();

        assert_eq!(
            outcome.roots.len(),
            1,
            "exactly one root — the real repo, nothing under the pruned trees: {:?}",
            outcome.roots
        );
        assert_eq!(
            outcome.agents_md,
            vec![dir.join("repo").join("AGENTS.md")],
            "no AGENTS.md under the pruned trees: {:?}",
            outcome.agents_md
        );
        assert!(
            outcome.visited_dirs < 300,
            "the dependency subtrees (800 dirs) were not visited: visited_dirs={}",
            outcome.visited_dirs
        );
        println!(
            "walk-prune fixture: dirs_present=1000+ visited_dirs={} visited_entries={} walk_ms={walk_ms} truncated={}",
            outcome.visited_dirs, outcome.visited_entries, outcome.truncated
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn walk_budget_truncates_marks_the_result_and_reports_the_attr() {
        // The hard backstop: a walk past its entry budget stops, marks its
        // result TRUNCATED, emits the budget WARN row, and every read served
        // from it — turn-path read and background walk event alike — carries
        // walk_truncated=true with the visited count.
        let dir = instr_workspace("zc-rules-walk-budget");
        for i in 0..40 {
            let d = dir.join(format!("deep-{i}"));
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("filler.txt"), "x\n").unwrap();
        }
        walk_budget_test_override_set(
            &dir,
            WalkBudget {
                max_entries: 10,
                max_duration: std::time::Duration::from_secs(30),
            },
        );

        let _writer_guard = zeroclaw_log::__private_test_writer_lock();
        let _hook_guard = zeroclaw_log::__private_test_hook_lock();
        zeroclaw_log::try_install_capture_subscriber();
        let mut rx = zeroclaw_log::subscribe_or_install();
        while rx.try_recv().is_ok() {}

        let obs = std::sync::Arc::new(RecordingObserver::default());
        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: true,
            snapshot_enabled: false, // pins the V45 fallback engine's contract
            ..RulesHookConfig::default()
        });
        let ctx = PromptBuildHookContext::new("budget-agent", dir.clone(), "sess-1", "turn-1")
            .with_observer(obs.clone());
        let _ = hook
            .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
            .await;

        // Both the turn-path read and the background walk event report the
        // truncation with the visited count.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut truncated_turn_event = false;
        let mut truncated_background_event = false;
        while std::time::Instant::now() < deadline
            && (!truncated_turn_event || !truncated_background_event)
        {
            for e in obs.events() {
                if let ObserverEvent::RulesDiscovery {
                    background,
                    walk_truncated,
                    visited_entries,
                    ..
                } = e
                {
                    if walk_truncated && visited_entries == 10 {
                        if background {
                            truncated_background_event = true;
                        } else {
                            truncated_turn_event = true;
                        }
                    }
                }
            }
            if !(truncated_turn_event && truncated_background_event) {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
        assert!(
            truncated_turn_event,
            "the turn-path read reports walk_truncated=true with the visited count"
        );
        assert!(
            truncated_background_event,
            "the background walk event reports walk_truncated=true with the visited count"
        );

        // The budget WARN row fired on the walk thread.
        let mut warn_row = None;
        let warn_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while std::time::Instant::now() < warn_deadline {
            match tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await {
                Ok(Ok(value)) => {
                    if value
                        .get("message")
                        .and_then(|v| v.as_str())
                        .is_some_and(|m| {
                            m == "rules discovery walk truncated at its budget; the served manifest is partial"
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
        walk_budget_test_override_clear();
        let row = warn_row.expect("the truncated walk emits its budget WARN row");
        assert_eq!(
            row["attributes"]["visited_entries"].as_u64(),
            Some(10),
            "{row}"
        );
        assert_eq!(
            row["attributes"]["budget_entries"].as_u64(),
            Some(10),
            "{row}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Build the prod-shaped floor: top-level repos, `wt/<name>` checkouts,
    /// `.worktrees/<name>`, a nested subproject INSIDE a checkout, and heavy
    /// dependency/scratch trees.
    fn prod_shaped_floor(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        // Top-level repos (depth 1).
        for name in ["alpha", "beta", "gamma"] {
            std::fs::create_dir_all(dir.join(name).join(".git")).unwrap();
            std::fs::write(dir.join(name).join("AGENTS.md"), "law\n").unwrap();
            // Heavy dependency tree INSIDE each checkout — never visited.
            for i in 0..40 {
                std::fs::create_dir_all(dir.join(name).join("node_modules").join(format!("p{i}")))
                    .unwrap();
            }
        }
        // wt/<name> checkouts (depth 2), one with a nested subproject whose
        // AGENTS.md sits BELOW the recorded root (depth 4 under the floor).
        std::fs::create_dir_all(dir.join("wt").join("checkout-a").join(".git")).unwrap();
        std::fs::write(dir.join("wt").join("checkout-a").join("AGENTS.md"), "law\n").unwrap();
        std::fs::create_dir_all(dir.join("wt").join("checkout-a").join("subproject")).unwrap();
        std::fs::write(
            dir.join("wt")
                .join("checkout-a")
                .join("subproject")
                .join("AGENTS.md"),
            "nested law\n",
        )
        .unwrap();
        for i in 0..40 {
            std::fs::create_dir_all(
                dir.join("wt")
                    .join("checkout-a")
                    .join("target")
                    .join(format!("b{i}")),
            )
            .unwrap();
        }
        std::fs::create_dir_all(
            dir.join("wt")
                .join("checkout-b")
                .join(".agents")
                .join("rules"),
        )
        .unwrap();
        // .worktrees/<name> (depth 2).
        std::fs::create_dir_all(dir.join(".worktrees").join("wt-1").join(".git")).unwrap();
        std::fs::write(
            dir.join(".worktrees").join("wt-1").join("AGENTS.md"),
            "law\n",
        )
        .unwrap();
        // Scratch + dependency trees at the top level (pruned by name).
        for i in 0..60 {
            std::fs::create_dir_all(dir.join("node_modules").join(format!("n{i}"))).unwrap();
            std::fs::create_dir_all(dir.join(format!("scratch-{i}"))).unwrap();
        }
        dir
    }

    #[test]
    fn shallow_scan_finds_the_roots_without_descending_into_them() {
        let dir = prod_shaped_floor("zc-rules-shallow");
        let started = std::time::Instant::now();
        let outcome = walk_floor_bounded(&dir, SHALLOW_ROOT_SCAN_DEPTH, WalkBudget::production());
        let walk_ms = started.elapsed().as_millis();

        // The depth≤3 root set, found WITHOUT descending into any checkout.
        // Roots: alpha/beta/gamma (top level), wt/checkout-a (.git),
        // .worktrees/wt-1 (.git), wt/checkout-b (.agents/rules) = 6.
        let root_names: Vec<String> = outcome
            .roots
            .iter()
            .filter_map(|r| r.file_name().map(|n| n.to_string_lossy().to_string()))
            .collect();
        assert_eq!(
            root_names.len(),
            6,
            "exactly the six shallow roots: {root_names:?}"
        );
        for expected in ["alpha", "beta", "gamma", "checkout-a", "checkout-b", "wt-1"] {
            assert!(
                root_names.contains(&expected.to_string()),
                "root {expected} discovered: {root_names:?}"
            );
        }
        // Every root's OWN AGENTS.md is listed…
        for name in ["alpha", "beta", "gamma"] {
            assert!(
                outcome
                    .agents_md
                    .iter()
                    .any(|p| p.ends_with(format!("{name}/AGENTS.md"))),
                "the root AGENTS.md of {name} is listed"
            );
        }
        // …but the nested subproject AGENTS.md BELOW checkout-a is NOT: it
        // comes from the in-play paths (collect_ancestral_markers).
        assert!(
            outcome
                .agents_md
                .iter()
                .all(|p| !p.ends_with("subproject/AGENTS.md")),
            "no marker below a recorded root was walked: {:?}",
            outcome.agents_md
        );
        // The visit count is the shallow shell, orders of magnitude below
        // the tree's real size (~370 dirs exist).
        println!(
            "shallow-scan fixture: dirs_present=370+ visited_dirs={} visited_entries={} walk_ms={walk_ms}",
            outcome.visited_dirs, outcome.visited_entries
        );
        assert!(
            outcome.visited_dirs < 90,
            "the scan stayed in the shallow shell: visited_dirs={}",
            outcome.visited_dirs
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn collect_ancestral_markers_walks_up_from_in_play_paths() {
        let dir = prod_shaped_floor("zc-rules-ancestral");
        let checkout = dir.join("wt").join("checkout-a");
        let seed = checkout.join("subproject").join("src.rs");
        std::fs::write(&seed, "fn main() {}\n").unwrap();

        let (roots, agents_md) = collect_ancestral_markers(&dir, &[seed]);

        // The ancestor chain (subproject → checkout-a → wt → floor) yields
        // the nested AGENTS.md files AND the root on that chain.
        assert!(
            agents_md
                .iter()
                .any(|p| p.ends_with("subproject/AGENTS.md")),
            "the subproject's nested AGENTS.md is discovered on demand: {agents_md:?}"
        );
        assert!(
            agents_md
                .iter()
                .any(|p| p.ends_with("checkout-a/AGENTS.md")),
            "the root's own AGENTS.md is on the chain: {agents_md:?}"
        );
        assert!(
            roots.iter().any(|r| r.ends_with("checkout-a")),
            "the checkout root is recorded from the chain: {roots:?}"
        );
        assert!(
            !agents_md.iter().any(|p| p.ends_with("alpha/AGENTS.md")),
            "unrelated roots are not collected: {agents_md:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Per-file body cache (rules-body-cache) ──────────────────────

    /// Build one rules file's text with a distinct name + description. The
    /// body is core-marked so the (changed) body text lands in the rendered
    /// block's core section — the manifest index carries only names, not
    /// bodies, so a body-content assertion needs the core path.
    fn body_cache_rule_text(name: &str, body: &str) -> String {
        format!(
            "---\nname: {name}\ndescription: body-cache probe rule {name}.\ncore: true\n---\n\n<!-- core -->\n{body}\n<!-- core -->\n"
        )
    }

    /// The three body-cache tests below assert EXACT hit/miss counts on the
    /// process-global cache. They capture their own events through the
    /// test-only BODY_CACHE_COUNT_SINK thread-local instead of holding the
    /// body-cache locks across a measuring window: holding those global locks
    /// would delay OTHER tests' loader calls and widen their setup→assertion
    /// windows (it surfaced the pre-existing registry-reset race as flaky
    /// failures). With the sink, the tests hold NO global lock, drive the
    /// public loaders on their own thread, and still get exact deltas.
    fn body_cache_counting_begin() {
        BODY_CACHE_COUNT_SINK.with(|s| *s.borrow_mut() = Some((0, 0)));
    }

    /// Take and reset the local (misses, hits) bucket.
    fn body_cache_counting_take() -> (u64, u64) {
        BODY_CACHE_COUNT_SINK.with(|s| s.borrow_mut().take().unwrap_or((0, 0)))
    }

    /// One discover pass over the listing (what `discover` does each turn:
    /// fresh `scan_rules_dir` + one `load_rule` per listed file).
    fn body_cache_load_pass(hook: &RulesHook, dir: &Path) -> Vec<Rule> {
        let mut rules = Vec::new();
        for p in scan_rules_dir(dir) {
            if let Some(rule) = hook.load_rule(&p, "global".to_string(), dir) {
                rules.push(rule);
            }
        }
        rules
    }

    #[test]
    fn body_cache_serves_unchanged_files() {
        // N rule files, two full discover/load passes: the second pass must be
        // ALL hits (0 misses) — the parsed frontmatter + body are served from
        // the per-file cache without a single file read.
        let hook = RulesHook::new(RulesHookConfig::default());
        let dir = std::env::temp_dir().join(format!("zc-bodycache-a-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for i in 0..3 {
            std::fs::write(
                dir.join(format!("rule-{i}.md")),
                body_cache_rule_text(&format!("cache-serve-{i}"), "unchanged law"),
            )
            .unwrap();
        }

        // Pass 1: first loads — every file a miss.
        body_cache_counting_begin();
        let first = body_cache_load_pass(&hook, &dir);
        let (hits1, misses1) = body_cache_counting_take();
        assert_eq!(
            first.len(),
            3,
            "all three rules loaded; got {}",
            first.len()
        );
        assert_eq!(misses1, 3, "first pass: one miss per file");
        assert_eq!(hits1, 0, "first pass: no hits yet");

        // Pass 2: unchanged files — all hits, zero misses.
        body_cache_counting_begin();
        let second = body_cache_load_pass(&hook, &dir);
        let (hits2, misses2) = body_cache_counting_take();
        assert_eq!(second.len(), 3);
        assert_eq!(hits2, 3, "second pass: one hit per file");
        assert_eq!(misses2, 0, "second pass: no re-reads of unchanged files");

        // And the served content is real: names + bodies intact on the hit path.
        assert!(
            second.iter().all(|r| r.name().starts_with("cache-serve-")),
            "hit-path rules carry their frontmatter names; got {:?}",
            second.iter().map(|r| r.name()).collect::<Vec<_>>()
        );
        assert!(
            second.iter().all(|r| r.body.contains("unchanged law")),
            "hit-path rules carry their bodies"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn body_cache_reparses_only_the_changed_file() {
        // Touch ONE file (content changed AND mtime forced to a deterministic
        // past time, avoiding same-second granularity flakes): exactly ONE
        // miss on the next pass — the changed file re-parses, every other
        // file stays a hit — and the NEW content appears in the rendered
        // manifest.
        let hook = RulesHook::new(RulesHookConfig::default());
        let dir = std::env::temp_dir().join(format!("zc-bodycache-b-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let changed = dir.join("rule-changed.md");
        std::fs::write(
            dir.join("rule-still.md"),
            body_cache_rule_text("cache-still", "old"),
        )
        .unwrap();
        std::fs::write(&changed, body_cache_rule_text("cache-changed", "OLD LAW")).unwrap();

        // Pass 1: both files miss (first load).
        body_cache_counting_begin();
        let _ = body_cache_load_pass(&hook, &dir);
        let (_hits1, misses1) = body_cache_counting_take();
        assert_eq!(misses1, 2);

        // The touch: different-length content + a forced past mtime.
        std::fs::write(
            &changed,
            body_cache_rule_text("cache-changed", "THE NEW LAW, longer"),
        )
        .unwrap();
        {
            let f = std::fs::File::options().write(true).open(&changed).unwrap();
            let older = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
            f.set_modified(older).unwrap();
        }

        // Pass 2: exactly one miss (the changed file), one hit (the rest).
        body_cache_counting_begin();
        let second = body_cache_load_pass(&hook, &dir);
        let (hits2, misses2) = body_cache_counting_take();
        assert_eq!(misses2, 1, "only the changed file re-parses");
        assert_eq!(hits2, 1, "the unchanged file stays a hit");
        let changed_rule = second
            .iter()
            .find(|r| r.name() == "cache-changed")
            .expect("changed rule loaded");
        assert!(
            changed_rule.body.contains("THE NEW LAW, longer"),
            "the re-parsed rule carries the new body; got: {}",
            changed_rule.body
        );
        let manifest = hook.render_manifest(&second);
        assert!(
            manifest.contains("THE NEW LAW, longer"),
            "the new content appears in the rendered block; got: {manifest}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn body_cache_tracks_added_and_removed_files() {
        // The LISTING is never cached: scan_rules_dir re-reads the directory
        // every pass, so an ADDED rule file is discovered (and its first load
        // is a miss), and a DELETED one drops out of the rendered block even
        // though its stale cache entry lingers harmlessly.
        let hook = RulesHook::new(RulesHookConfig::default());
        let dir = std::env::temp_dir().join(format!("zc-bodycache-c-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let a = dir.join("rule-a.md");
        let b = dir.join("rule-b.md");
        std::fs::write(&a, body_cache_rule_text("cache-add-gone-a", "law a")).unwrap();

        // Pass 1: only A exists.
        body_cache_counting_begin();
        let first = body_cache_load_pass(&hook, &dir);
        let (_hits1, misses1) = body_cache_counting_take();
        assert_eq!(first.len(), 1);
        assert_eq!(misses1, 1);
        assert!(hook.render_manifest(&first).contains("cache-add-gone-a"));

        // ADD B: the fresh listing finds it; its first load is a miss; A stays
        // a hit.
        std::fs::write(&b, body_cache_rule_text("cache-add-gone-b", "law b")).unwrap();
        body_cache_counting_begin();
        let second = body_cache_load_pass(&hook, &dir);
        let (hits2, misses2) = body_cache_counting_take();
        assert_eq!(second.len(), 2, "the added file is discovered immediately");
        assert_eq!(misses2, 1, "the added file's first load is a miss");
        assert_eq!(hits2, 1, "the pre-existing file stays a hit");
        let rendered_second = hook.render_manifest(&second);
        assert!(
            rendered_second.contains("cache-add-gone-b"),
            "added rule renders"
        );
        assert!(rendered_second.contains("cache-add-gone-a"));

        // DELETE A: the fresh listing drops it from the block.
        std::fs::remove_file(&a).unwrap();
        let third = body_cache_load_pass(&hook, &dir);
        assert_eq!(third.len(), 1, "the deleted file leaves the listing");
        let rendered_third = hook.render_manifest(&third);
        assert!(rendered_third.contains("cache-add-gone-b"));
        assert!(
            !rendered_third.contains("cache-add-gone-a"),
            "the deleted rule is gone from the rendered block; got: {rendered_third}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn agents_md_block_respects_the_total_budget_with_many_nested_files() {
        // The per-body cap does not bound the BLOCK: a workspace with many
        // nested AGENTS.md files used to inject ~54K chars of index alone. The
        // block budget caps the whole delivery and the index gets the smallest
        // share, with an explicit count of what was dropped.
        let dir = std::env::temp_dir().join(format!("zc-blockbudget-{}", std::process::id()));
        let repo = dir.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::write(
            repo.join("AGENTS.md"),
            format!("ROOT LAW: kept.\n{}", "X".repeat(60_000)),
        )
        .unwrap();
        let _ = std::process::Command::new("git")
            .args(["-C", repo.to_str().unwrap(), "init", "-q"])
            .status();
        for i in 0..200 {
            let sub = dir.join(format!("area{i:03}"));
            std::fs::create_dir_all(&sub).unwrap();
            std::fs::write(sub.join("AGENTS.md"), format!("nested {i}\n")).unwrap();
        }

        {
            let mut guard = registry_inner().lock().unwrap_or_else(|p| p.into_inner());
            *guard = None;
        }
        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: true,
            snapshot_enabled: false, // pins the V45 fallback engine's contract
            ..RulesHookConfig::default()
        });
        let ctx = PromptBuildHookContext::new("director", dir.clone(), "sess-budget", "turn-1");
        let (block, _count, _ac, _ac_chars, _manifest_chars, agents_md_chars, _truncated, _d) =
            hook.build_block(&ctx);

        assert!(
            agents_md_chars <= AGENTS_MD_BLOCK_BUDGET + 512,
            "the WHOLE AGENTS.md block stays within the total budget; agents_md_chars={agents_md_chars}"
        );
        assert!(
            block.contains("ROOT LAW: kept"),
            "the root body's head survives (law before index)"
        );
        assert!(
            block.contains("more AGENTS.md files not listed"),
            "the dropped index entries are declared, not silently lost"
        );
        assert!(
            block.chars().count() < 20_000,
            "200 nested files + a 60k root body do not inflate the block; got {}",
            block.chars().count()
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    // Timing evidence for the discovery-fix report. `#[ignore]` by default:
    // run explicitly with
    //   cargo test -p zeroclaw-runtime --lib discovery_timing_report -- --ignored --nocapture
    // to print first-walk / stat-only / mtime-changed timings on a realistic
    // fixture (many files, nested repos, .git internals, .cargo/.cache, and a
    // gitignored dir).
    #[test]
    #[ignore]
    fn discovery_timing_report() {
        let dir = std::env::temp_dir().join(format!("zc-timing-{}", std::process::id()));
        // A floor that resembles a workspace: a nested repo with .git internals,
        // a heavy .cargo + .cache, a gitignored target/, and many leaf files.
        std::fs::create_dir_all(dir.join("repo").join(".git").join("objects")).unwrap();
        std::fs::write(
            dir.join("repo").join(".git").join("objects").join("b1"),
            "x",
        )
        .unwrap();
        std::fs::write(dir.join("repo").join("AGENTS.md"), &"X".repeat(67_592)).unwrap();
        std::fs::create_dir_all(dir.join(".cargo").join("registry").join("src")).unwrap();
        std::fs::create_dir_all(dir.join(".cache").join("uv")).unwrap();
        std::fs::write(dir.join(".gitignore"), "target/\nnode_modules/\n").unwrap();
        std::fs::create_dir_all(dir.join("target").join("debug")).unwrap();
        std::fs::write(dir.join("target").join("debug").join("blob"), "x").unwrap();
        // A spread of leaf files to give the walker real work.
        for i in 0..20_000 {
            let sub = dir.join(format!("d{}", i % 50));
            std::fs::create_dir_all(&sub).unwrap();
            std::fs::write(sub.join(format!("f{i}.rs")), "x").unwrap();
        }

        // First walk (cold) — the discovery-fix must NOT scan .cargo/.cache/
        // .git internals, but DOES build the manifest in one bounded pass.
        let t0 = std::time::Instant::now();
        let (roots1, agents1, walked1) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        let first_walk = t0.elapsed();
        assert!(walked1, "first call walks");
        assert!(
            roots1.iter().any(|r| r.ends_with("repo")),
            "nested repo found"
        );

        // Stat-only turn (unchanged).
        let t0 = std::time::Instant::now();
        let (_r2, _a2, walked2) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        let stat_only = t0.elapsed();
        assert!(!walked2, "unchanged → stat-only");

        // mtime-changed turn (a marker changed) → the stale snapshot is
        // served (fast) and the re-walk runs in the background.
        let f = std::fs::File::options()
            .write(true)
            .open(dir.join("repo").join("AGENTS.md"))
            .unwrap();
        f.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(60))
            .unwrap();
        let t0 = std::time::Instant::now();
        let (_r3, _a3, walked3) = discover_floor_read_tuple(&dir, DISCOVERY_CACHE_TTL);
        let stale_serve = t0.elapsed();
        assert!(!walked3, "changed marker → stale serve, refresh kicked");
        assert!(
            discovery_wait_walk_done(&dir, std::time::Duration::from_secs(30)),
            "the background refresh completes"
        );

        let stats = DiscoveryStats::snapshot();
        eprintln!("\n=== discovery timing report ===");
        eprintln!(
            "first walk:        {:?}  (agents_md files: {})",
            first_walk,
            agents1.len()
        );
        eprintln!(
            "stat-only turn:    {:?}  (cache hit, no traversal)",
            stat_only
        );
        eprintln!(
            "stale-serve turn:  {:?}  (SWR; the re-walk ran in the background)",
            stale_serve
        );
        eprintln!(
            "cumulative: walks={} stat_hits={} walk_millis={} last_stat_millis={}",
            stats.walks, stats.stat_hits, stats.walk_millis, stats.last_stat_millis
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn repo_root_agents_md_body_is_capped_at_12k() {
        // A >12k repo-root AGENTS.md must be head-truncated to ~12k chars in
        // the delivered block (canary parity), never injected whole.
        let dir = std::env::temp_dir().join(format!("zc-cap-{}", std::process::id()));
        let repo = dir.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        // A 60k body: well over the 12k cap. The narrative spine is at the HEAD so
        // head-truncation keeps it (the tail X's are dropped).
        let body = format!("PROJECT LAW: the spine survives.\n{}", "X".repeat(60_000));
        std::fs::write(repo.join("AGENTS.md"), &body).unwrap();
        let _ = std::process::Command::new("git")
            .args(["-C", repo.to_str().unwrap(), "init", "-q"])
            .status();

        {
            let mut guard = registry_inner().lock().unwrap_or_else(|p| p.into_inner());
            *guard = None;
        }

        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: true,
            snapshot_enabled: false, // pins the V45 fallback engine's contract
            ..RulesHookConfig::default()
        });

        let ctx = PromptBuildHookContext::new("director", repo.clone(), "sess-cap", "turn-1");
        let (block, _count, _ac, _ac_chars, _manifest_chars, agents_md_chars, _truncated, _d) =
            hook.build_block(&ctx);

        // The delivered AGENTS.md block is bounded by the 12k cap (plus heading
        // + truncation note overhead).
        assert!(
            agents_md_chars <= AGENTS_MD_ROOT_BODY_MAX_CHARS + 512,
            "repo AGENTS.md body is capped (~12k) not injected whole; agents_md_chars={agents_md_chars}"
        );
        assert!(
            block.contains("PROJECT LAW: the spine survives"),
            "the head of the body (where the narrative spine lives) survives truncation"
        );
        assert!(
            block.chars().count() < 20_000,
            "the 60k body is NOT injected whole (block is bounded)"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn repo_root_agents_md_delivers_once_then_pointer() {
        // §4.10: the repo-root AGENTS.md body is delivered exactly once per
        // session; later turns emit the one-line pointer instead of the body.
        let dir = std::env::temp_dir().join(format!("zc-agents-root-{}", std::process::id()));
        let repo = dir.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let body = "PROJECT LAW: never sleep-poll.\n";
        std::fs::write(repo.join("AGENTS.md"), body).unwrap();
        // Make it a git repo so resolve_repo_root returns the repo root.
        let _ = std::process::Command::new("git")
            .args(["-C", repo.to_str().unwrap(), "init", "-q"])
            .status();

        // Isolate the registry.
        {
            let mut guard = registry_inner().lock().unwrap_or_else(|p| p.into_inner());
            *guard = None;
        }

        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: true,
            snapshot_enabled: false, // pins the V45 fallback engine's contract
            ..RulesHookConfig::default()
        });

        let ctx = PromptBuildHookContext::new("director", repo.clone(), "sess-root", "turn-1");
        match hook
            .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(p) => {
                assert!(
                    p.contains("PROJECT LAW: never sleep-poll"),
                    "first turn delivers body"
                );
            }
            HookResult::Cancel(_) => panic!("must continue"),
        }

        // Second turn: pointer, not body.
        let ctx2 = PromptBuildHookContext::new("director", repo.clone(), "sess-root", "turn-2");
        match hook
            .before_prompt_build_with_context(&ctx2, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(p) => {
                assert!(
                    p.contains("repo instructions loaded (AGENTS.md"),
                    "later turns emit the pointer"
                );
                assert!(
                    !p.contains("PROJECT LAW: never sleep-poll"),
                    "body is not re-delivered"
                );
            }
            HookResult::Cancel(_) => panic!("must continue"),
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_block_accounts_agents_md_separately_from_manifest_budget() {
        // The manifest budget scopes index + core ONLY. The once-per-session
        // repo-root AGENTS.md body is budgeted by AGENTS_MD_ROOT_BODY_MAX_CHARS
        // and must NOT count against manifest_budget — otherwise a long
        // AGENTS.md body (≈6,000 chars) would trip manifest_truncated or push
        // `manifest_chars` past budget. The combined `block.len()` (what the
        // log reports as `injected_chars`) legitimately EXCEEDS manifest_budget
        // when an AGENTS.md body is delivered; the accounting must keep the
        // three components separable so a consumer can assert the manifest
        // budget independently.
        let dir = std::env::temp_dir().join(format!("zc-agents-acct-{}", std::process::id()));
        let repo = dir.join("repo");
        std::fs::create_dir_all(repo.join(".agents").join("rules")).unwrap();
        // One rule so the manifest (index) is small; a body under the default
        // cap so nothing is digested away, but large enough to blow a small
        // manifest_budget if it were (wrongly) counted against it.
        std::fs::write(
            repo.join(".agents").join("rules").join("demo-rule.md"),
            "---\nname: demo-rule\ndescription: binds on demo work\n---\nBody.\n",
        )
        .unwrap();
        let agents_body = format!("{}LAW: prove-the-budget.\n", "X".repeat(4000));
        std::fs::write(repo.join("AGENTS.md"), &agents_body).unwrap();
        let _ = std::process::Command::new("git")
            .args(["-C", repo.to_str().unwrap(), "init", "-q"])
            .status();

        // Isolate the registry (the build path reads in-play + delivered sets).
        {
            let mut guard = registry_inner().lock().unwrap_or_else(|p| p.into_inner());
            *guard = None;
        }

        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: true,
            // A manifest budget generous enough to hold the tiny index but far
            // smaller than the 4,000-char AGENTS.md body.
            manifest_budget: 1024,
            attach_budget: 8000,
            ..RulesHookConfig::default()
        });

        let ctx = PromptBuildHookContext::new("director", repo.clone(), "sess-acct", "turn-1");
        let (
            block,
            _count,
            _ac,
            _ac_chars,
            manifest_chars,
            agents_md_chars,
            manifest_truncated,
            _d,
        ) = hook.build_block(&ctx);

        // The AGENTS.md body WAS delivered (once-per-session root) …
        assert!(
            agents_md_chars > 0,
            "a repo-root AGENTS.md body must be delivered on turn 1 (agents_md_chars={agents_md_chars})"
        );
        assert!(
            block.contains("LAW: prove-the-budget"),
            "the AGENTS.md body text is present in the delivered block"
        );
        // … and it is tracked SEPARATELY: the manifest (index + core) must not
        // be inflated by it. The index itself is tiny, so a correct accounting
        // keeps manifest_chars ≤ budget even though the combined block exceeds
        // it.
        assert!(
            manifest_chars <= 1024,
            "manifest_cars must stay within manifest_budget=1024 (got {manifest_chars}) — the AGENTS.md body is a separate budget"
        );
        // The combined block (what injected_chars reports) DOES exceed the
        // manifest budget — that is expected and correct, but only because the
        // AGENTS.md body is inside it.
        assert!(
            block.len() > 1024,
            "combined block (injected_chars) exceeds manifest_budget when an AGENTS.md body is delivered — expected"
        );
        assert!(
            !manifest_truncated,
            "the small index must NOT be truncated (manifest_truncated=false)"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn workspace_root_agents_md_is_excluded() {
        // §4.10: the agent-workspace ROOT AGENTS.md is the engine bootstrap
        // file and never appears in the hook's index.
        let dir = std::env::temp_dir().join(format!("zc-agents-ws-excl-{}", std::process::id()));
        let ws = dir.join("workspace");
        std::fs::create_dir_all(ws.join("pkg")).unwrap();
        std::fs::write(ws.join("AGENTS.md"), "bootstrap root\n").unwrap();
        std::fs::write(ws.join("pkg").join("AGENTS.md"), "nested pkg\n").unwrap();

        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: false,
            ..RulesHookConfig::default()
        });
        let ctx = PromptBuildHookContext::new("director", ws.clone(), "sess", "turn-1");
        let mut discovery = DiscoveryAgg::default();
        let agents = hook.discover_agents_md(&ctx, &mut discovery);
        assert_eq!(
            agents.len(),
            1,
            "only the nested AGENTS.md is discovered; the root is excluded"
        );
        assert!(!agents[0].is_root);
        assert!(agents[0].path.ends_with("pkg/AGENTS.md"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn repo_root_agents_md_in_workspace_subdir_wins_root_classification() {
        // N3b: a git repo cloned INSIDE the agent workspace has its own root
        // AGENTS.md. When both the workspace floor and the inner git repo are
        // resolved repo roots, the repo's root AGENTS.md must be classified as
        // a REPO ROOT (delivered once per session), NOT as a workspace-NESTED
        // AGENTS.md (implicit applyTo attach). The workspace-first nested scan
        // previously poisoned the seen-set so a repo root that is also a
        // workspace subdirectory was mis-classified as nested and never got
        // once-per-session delivery. Tested at the `_from_roots` seam (no
        // process-global in-play registry) so the classification law is
        // deterministic.
        let dir = std::env::temp_dir().join(format!(
            "zc-agents-repo-sub-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let ws = dir.join("workspace");
        std::fs::create_dir_all(&ws).unwrap();
        // The workspace has the (empty) workspace scope, mimicking the shipped
        // deployment whose workspace always carries `.agents/rules`.
        std::fs::create_dir_all(ws.join(".agents").join("rules")).unwrap();
        // A nested git repo with its own root AGENTS.md + a nested one.
        let repo = ws.join("checkout");
        std::fs::create_dir_all(repo.join("pkg")).unwrap();
        std::fs::write(repo.join("AGENTS.md"), "REPO ROOT LAW.\n").unwrap();
        std::fs::write(repo.join("pkg").join("AGENTS.md"), "nested pkg law.\n").unwrap();

        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: true,
            repo_roots_max: 4,
            ..RulesHookConfig::default()
        });

        // Both roots resolved (workspace floor + the inner git repo).
        let mut discovery = DiscoveryAgg::default();
        let agents = hook.discover_agents_md_from_roots(
            vec![ws.clone(), repo.clone()],
            &ws,
            &[],
            &mut discovery,
            None,
        );
        // The repo-root AGENTS.md must be classified as a repo root.
        let root = agents
            .iter()
            .find(|a| a.path.to_string_lossy().ends_with("/checkout/AGENTS.md"));
        assert!(
            root.is_some(),
            "the checkout's root AGENTS.md must be discovered; got {agents:?}"
        );
        let root = root.unwrap();
        assert!(
            root.is_root,
            "repo-root AGENTS.md must be is_root=true; got {agents:?}"
        );
        assert!(
            root.scope.starts_with("repo:"),
            "repo-root AGENTS.md must carry a repo: scope, got {}",
            root.scope
        );
        // The nested pkg AGENTS.md is still discovered as nested.
        assert!(
            agents.iter().any(|a| {
                a.path
                    .to_string_lossy()
                    .ends_with("/checkout/pkg/AGENTS.md")
                    && !a.is_root
            }),
            "nested AGENTS.md must remain nested; got {agents:?}"
        );
        // No duplicate: each file once.
        let checkout_count = agents
            .iter()
            .filter(|a| a.path.to_string_lossy().ends_with("/checkout/AGENTS.md"))
            .count();
        assert_eq!(checkout_count, 1, "no duplicate listing; got {agents:?}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn nested_agents_md_attaches_on_in_play_dir_match() {
        // §4.10: a nested AGENTS.md attaches its body when a modified in-play
        // path is under its directory (implicit applyTo: <dir>/**).
        let dir = std::env::temp_dir().join(format!("zc-agents-nested-{}", std::process::id()));
        let ws = dir.join("workspace");
        let sub = ws.join("pkg");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(sub.join("AGENTS.md"), "PKG RULE: only touch pkg files.\n").unwrap();

        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: false,
            ..RulesHookConfig::default()
        });

        {
            let mut guard = registry_inner().lock().unwrap_or_else(|p| p.into_inner());
            *guard = None;
        }
        // An in-play path under the nested AGENTS.md's dir.
        record_in_play_path("director", "sess-nested", "pkg/main.rs", 50);

        let ctx = PromptBuildHookContext::new("director", ws.clone(), "sess-nested", "turn-1");
        match hook
            .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(p) => {
                assert!(
                    p.contains("PKG RULE: only touch pkg files"),
                    "nested AGENTS.md body attaches on in-play dir match"
                );
            }
            HookResult::Cancel(_) => panic!("must continue"),
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn idempotent_injection_yields_one_block() {
        // I1: running the hook twice on one prompt yields exactly one
        // `<!-- rules-hook:v1 -->` marker and one block (no double injection).
        let dir = std::env::temp_dir().join(format!("zc-agents-idem-{}", std::process::id()));
        let ws = dir.join("workspace");
        let rules_dir = ws.join(".agents").join("rules");
        std::fs::create_dir_all(&rules_dir).unwrap();
        std::fs::write(
            rules_dir.join("idem-rule.md"),
            "---\nname: idem-rule\ndescription: when idempotent work is done\n---\nBody.\n",
        )
        .unwrap();

        let hook = RulesHook::new(RulesHookConfig {
            enabled: true,
            global_dir: String::new(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: false,
            ..RulesHookConfig::default()
        });

        let ctx = PromptBuildHookContext::new("director", ws.clone(), "sess-idem", "turn-1");
        let first = match hook
            .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(p) => p,
            HookResult::Cancel(_) => panic!("must continue"),
        };
        let second = match hook.before_prompt_build_with_context(&ctx, first).await {
            HookResult::Continue(p) => p,
            HookResult::Cancel(_) => panic!("must continue"),
        };

        assert_eq!(
            second.matches(RULES_HOOK_MARKER).count(),
            1,
            "exactly one marker after two builds"
        );
        assert_eq!(
            second.matches("<instructions>").count(),
            1,
            "exactly one instruction block"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Scenario reproductions (U1 / N2 / N4) ──────────────────────────────
    //
    // These pin the three defects the context-layers scenario suite caught —
    // all at deterministic seams (no process-global registry, no git
    // subprocess) so they are parallel-safe.

    fn mk_rule(
        name: &str,
        scope: &str,
        depth: usize,
        desc: &str,
        body: &str,
        apply_to: Option<&str>,
        agents: Option<&str>,
    ) -> Rule {
        Rule {
            path: PathBuf::from(format!("/{scope}/{name}.md")),
            frontmatter: RuleFrontmatter {
                name: name.to_string(),
                description: desc.to_string(),
                apply_to: apply_to.map(|s| s.to_string()).into_iter().collect(),
                agents: agents.map(|s| vec![s.to_string()]).unwrap_or_default(),
                core: false,
            },
            scope: scope.to_string(),
            mtime_secs: 0,
            body: body.to_string(),
            depth,
        }
    }

    #[test]
    fn repro_n4_deepest_wins_depth_and_body() {
        // N4: the same rule name at two depths in ONE scope. Dedup keeps the
        // deepest (highest depth) only; its description AND body win; the
        // shallow body is deduped out. This is the load→dedup→attach law.
        let hook = RulesHook::new(RulesHookConfig::default());
        let shallow = mk_rule(
            "shared",
            "repo:/r",
            1,
            "N4-SHALLOW-DESC shallow shared rule",
            "N4-SHALLOW-BODY.\n",
            Some("**/*.n4"),
            None,
        );
        let deep = mk_rule(
            "shared",
            "repo:/r",
            3,
            "N4-DEEP-DESC deep shared rule",
            "N4-DEEP-BODY.\n",
            Some("**/*.n4"),
            None,
        );

        let deduped = hook.dedup_by_name(vec![shallow.clone(), deep.clone()]);
        assert_eq!(deduped.len(), 1, "one 'shared' entry survives");
        let winner = &deduped[0];
        assert_eq!(winner.depth, 3, "deepest wins");
        assert!(
            winner.frontmatter.description.contains("N4-DEEP-DESC"),
            "deepest description"
        );
        assert!(winner.body.contains("N4-DEEP-BODY"), "deepest body");

        // And that same winner is the ONLY rule that attaches for an in-play `.n4`.
        let (in_play, _agent) =
            partition_attach_rules(&deduped, "researcher", &["n4-repo/f.n4".to_string()]);
        assert_eq!(in_play.len(), 1, "the surviving rule attaches in-play");
        assert!(
            in_play[0].body.contains("N4-DEEP-BODY"),
            "the DEEP body attaches, never shallow"
        );
    }

    #[test]
    fn repro_n4_depth_is_scope_root_relative() {
        // The depth driving deepest-wins must be measured against the SCOPE
        // root (the `.agents/rules` dir), not the process CWD or an absolute
        // prefix — a scope-relative path resolved against the wrong root yields
        // equal (or inverted) depths and breaks dedup. Pin it at the load seam.
        let hook = RulesHook::new(RulesHookConfig::default());
        let dir = std::env::temp_dir().join(format!("zc-n4-depth-{}", std::process::id()));
        let scope_root = dir.join("rules");
        let shallow_p = scope_root.join("shared.md");
        let deep_p = scope_root.join("sub").join("deep").join("shared.md");
        std::fs::create_dir_all(deep_p.parent().unwrap()).unwrap();
        let fm = |desc: &str| format!("---\nname: shared\ndescription: {desc}\n---\nbody\n");
        std::fs::write(&shallow_p, fm("shallow")).unwrap();
        std::fs::write(&deep_p, fm("deep")).unwrap();

        let s = hook
            .load_rule(&shallow_p, "repo:/r".into(), &scope_root)
            .unwrap();
        let d = hook
            .load_rule(&deep_p, "repo:/r".into(), &scope_root)
            .unwrap();
        assert_eq!(s.depth, 1, "shared.md at scope root is depth 1");
        assert_eq!(d.depth, 3, "sub/deep/shared.md is depth 3");
        assert!(d.depth > s.depth, "nested path is deeper");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn repro_n2_scope_root_relative_apply_to_attaches() {
        // N2: a nested repo rule with `applyTo: **/*.gradle` matches a path
        // that includes the repo dirname (`n2-repo/app/build.gradle`) because
        // the bare pattern is `**/`-prefixed — the nested rule must land in the
        // in-play partition, not be missed.
        let rule = mk_rule(
            "n2-anchored",
            "repo:/r",
            1,
            "binds on nested path",
            "N2-ANCHORED-BODY marker.\n",
            Some("**/*.gradle"),
            None,
        );
        let rules = vec![rule];
        let (in_play, _agent) =
            partition_attach_rules(&rules, "gandalf", &["n2-repo/app/build.gradle".to_string()]);
        assert_eq!(
            in_play.len(),
            1,
            "nested applyTo matches scope-root-relative path"
        );
        assert!(in_play[0].body.contains("N2-ANCHORED-BODY"));
    }

    #[test]
    fn repro_u1_in_play_partitions_before_agent_scoped() {
        // U1: the in-play rule (declarative-pod-content, matched by an edit to
        // a chart file) must survive even when an always-on agent-scoped rule
        // is large. The ordering law is that in-play rules attach FIRST, so
        // agent-scoped bulk cannot starve the specific edit-triggered law to
        // zero — the regression the scenario caught.
        let chart_rule = mk_rule(
            "declarative-pod-content",
            "repo:/r",
            1,
            "binds when touching pod content",
            "U1-CHART-BODY declarative pod content law.\n",
            Some("ansible/roles/cheknet.zeroclaw/files/charts/zeroclaw/**"),
            None,
        );
        let coder_rule = mk_rule(
            "coder-discipline-core",
            "repo:/r",
            1,
            "binds for the coder agent",
            &format!("{}\n", "X".repeat(9000)),
            None,
            Some("coder"),
        );

        let rules = vec![chart_rule.clone(), coder_rule.clone()];
        let (in_play, agent) = partition_attach_rules(&rules, "coder", &["debops-checknet/ansible/roles/cheknet.zeroclaw/files/charts/zeroclaw/templates/foo.j2".to_string()]);
        assert_eq!(agent.len(), 1, "coder rule is agent-scoped");
        assert_eq!(in_play.len(), 1, "chart rule is in-play matched");
        assert!(
            in_play[0].body.contains("U1-CHART-BODY"),
            "the in-play body is preserved in its partition"
        );

        // The hook's attach ordering concatenates in-play FIRST, so the chart
        // body precedes the (oversized) agent-scoped body — the exact law that
        // prevents in-play starvation. Assert the concatenated order.
        let mut ordered: Vec<&Rule> = in_play.clone();
        ordered.extend(agent.iter().copied());
        assert_eq!(ordered.len(), 2);
        assert!(
            ordered[0].body.contains("U1-CHART-BODY"),
            "in-play rule is FIRST in attachment order, never starved"
        );
        assert_eq!(
            ordered[1].name(),
            "coder-discipline-core",
            "agent-scoped rule follows"
        );
    }

    // ── The snapshot engine (V46) ─────────────────────────────────────
    //
    // The fixture mirrors the prod floor shape (the Dec 21 measure): a
    // workspace floor with top-level dirs, wt/<n> checkouts carrying .git +
    // AGENTS.md + .agents/rules, generated dirs the walk prunes, and a
    // global corpus OUTSIDE the floor.

    #[cfg(test)]
    fn fixture_rule(
        name: &str,
        description: &str,
        apply_to: Option<&str>,
        body: impl std::fmt::Display,
    ) -> String {
        let apply_line = apply_to
            .map(|a| format!("applyTo: \"{a}\"\n"))
            .unwrap_or_default();
        format!("---\nname: {name}\ndescription: {description}\n{apply_line}---\n{body}\n")
    }

    #[cfg(test)]
    fn build_fixture_floor(base: &Path, checkout_count: usize) -> (PathBuf, PathBuf) {
        let ws = base.join("workspace");
        // The floor's own root corpus.
        std::fs::create_dir_all(ws.join(".agents").join("rules")).unwrap();
        std::fs::write(ws.join("AGENTS.md"), "FLOOR ROOT AGENTS.md\n").unwrap();
        std::fs::write(
            ws.join(".agents").join("rules").join("floor-rule.md"),
            fixture_rule("floor-rule", "binds on floor work", None, "Floor law body."),
        )
        .unwrap();
        // Plain top-level dirs (walked, hold nothing).
        for top in ["docs", "notes", "archive"] {
            std::fs::create_dir_all(ws.join(top).join("nested")).unwrap();
        }
        // wt/<n> checkouts: .git (a plain dir — no real git repo, so BOTH
        // engines resolve the same root set), AGENTS.md, a rules corpus.
        for i in 0..checkout_count {
            let repo = ws.join("wt").join(format!("co-{i:02}"));
            std::fs::create_dir_all(repo.join(".git")).unwrap();
            std::fs::create_dir_all(repo.join(".agents").join("rules")).unwrap();
            std::fs::write(repo.join("AGENTS.md"), format!("REPO {i} ROOT LAW\n")).unwrap();
            std::fs::write(
                repo.join(".agents").join("rules").join("repo-rule.md"),
                fixture_rule(
                    "repo-rule",
                    "binds inside its repo",
                    Some("*.rs"),
                    format!("Repo {i} law body."),
                ),
            )
            .unwrap();
        }
        // Generated dirs (the prune set): deep, marker-free.
        for generated in ["node_modules", "target", ".venv"] {
            for i in 0..12 {
                std::fs::create_dir_all(ws.join(generated).join(format!("pkg-{i}")).join("deep"))
                    .unwrap();
            }
        }
        // The global corpus (absolute, outside the floor).
        let global = base.join("global-rules");
        std::fs::create_dir_all(&global).unwrap();
        for i in 0..4 {
            std::fs::write(
                global.join(format!("global-rule-{i}.md")),
                fixture_rule(
                    &format!("global-rule-{i}"),
                    "binds everywhere",
                    None,
                    format!("Global law {i}."),
                ),
            )
            .unwrap();
        }
        (ws, global)
    }

    #[cfg(test)]
    fn fixture_config(global_dir: &Path, snapshot_enabled: bool) -> RulesHookConfig {
        RulesHookConfig {
            enabled: true,
            global_dir: global_dir.to_string_lossy().into_owned(),
            workspace_dir: ".agents/rules".to_string(),
            repo_discovery: true,
            repo_roots_max: 8,
            manifest_budget: 7500,
            attach_budget: 8000,
            snapshot_enabled,
            ..RulesHookConfig::default()
        }
    }

    /// The equivalence contract: on the prod-shaped fixture corpus, the
    /// snapshot engine's rendered block is BYTE-IDENTICAL to the V45
    /// fallback engine's — same roots set, same manifest/attach/AGENTS.md
    /// sections, same counts.
    #[tokio::test]
    async fn snapshot_block_is_byte_identical_to_the_fallback_engine_on_a_fixture_corpus() {
        let _state_lock = crate::hooks::builtin::rules_snapshot::SNAPSHOT_TEST_LOCK
            .lock()
            .await;
        let dir = std::env::temp_dir().join(format!("zc-snapshot-equiv-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (ws, global) = build_fixture_floor(&dir, 6);

        // The fallback engine first (it must not need the snapshot state):
        // two builds, so the once-per-session delivery shape (body then
        // pointer) is compared per build.
        let fallback_blocks = {
            let hook = RulesHook::new(fixture_config(&global, false));
            let mut blocks = Vec::new();
            for turn in ["turn-1", "turn-2"] {
                let ctx = PromptBuildHookContext::new("director", ws.clone(), "sess-equiv", turn);
                blocks.push(
                    match hook
                        .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
                        .await
                    {
                        HookResult::Continue(p) => p,
                        HookResult::Cancel(_) => panic!("must continue"),
                    },
                );
            }
            blocks
        };

        // The snapshot engine on the SAME fixture (fresh registry so the
        // once-per-session deliveries replay identically): same two builds.
        {
            let mut guard = registry_inner().lock().unwrap_or_else(|p| p.into_inner());
            *guard = None;
        }
        let hook = RulesHook::new(fixture_config(&global, true));
        let mut snapshot_blocks = Vec::new();
        for turn in ["turn-1", "turn-2"] {
            let ctx = PromptBuildHookContext::new("director", ws.clone(), "sess-equiv", turn);
            snapshot_blocks.push(
                match hook
                    .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
                    .await
                {
                    HookResult::Continue(p) => p,
                    HookResult::Cancel(_) => panic!("must continue"),
                },
            );
        }

        assert_eq!(
            snapshot_blocks[0], fallback_blocks[0],
            "the snapshot's first build must be byte-identical to the fallback engine's"
        );
        assert_eq!(
            snapshot_blocks[1], fallback_blocks[1],
            "the snapshot's second build (the once-per-session pointers) must be \
             byte-identical to the fallback engine's"
        );

        // And the THIRD snapshot build is the memo HIT path: same key
        // (nothing new delivered, no events), same bytes.
        let ctx3 = PromptBuildHookContext::new("director", ws.clone(), "sess-equiv", "turn-3");
        let third = match hook
            .before_prompt_build_with_context(&ctx3, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(p) => p,
            HookResult::Cancel(_) => panic!("must continue"),
        };
        assert_eq!(
            third, snapshot_blocks[1],
            "the memo hit serves the same bytes"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The hit-path syscall assertion: after the cold build, a turn whose
    /// key is unchanged makes ZERO filesystem calls through the snapshot
    /// module's instrumented wrappers (stats, reads, readdirs, spawns).
    #[tokio::test]
    async fn snapshot_hit_path_makes_no_filesystem_calls() {
        let _state_lock = crate::hooks::builtin::rules_snapshot::SNAPSHOT_TEST_LOCK
            .lock()
            .await;
        let dir = std::env::temp_dir().join(format!("zc-snapshot-hit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (ws, global) = build_fixture_floor(&dir, 4);

        let hook = RulesHook::new(fixture_config(&global, true));
        let ctx = PromptBuildHookContext::new("director", ws.clone(), "sess-hit", "turn-1");
        let first = match hook
            .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(p) => p,
            HookResult::Cancel(_) => panic!("must continue"),
        };

        // Build 2 rebuilds (the once-per-session deliveries bumped the
        // epoch) and delivers nothing new; build 3's key equals build 2's —
        // THE hit path: same revision, session shape, workspace, no new
        // deliveries, no events.
        let ctx2 = PromptBuildHookContext::new("director", ws.clone(), "sess-hit", "turn-2");
        let second = match hook
            .before_prompt_build_with_context(&ctx2, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(p) => p,
            HookResult::Cancel(_) => panic!("must continue"),
        };
        let before = crate::hooks::builtin::rules_snapshot::io_probe_snapshot_totals();
        let ctx3 = PromptBuildHookContext::new("director", ws.clone(), "sess-hit", "turn-3");
        let third = match hook
            .before_prompt_build_with_context(&ctx3, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(p) => p,
            HookResult::Cancel(_) => panic!("must continue"),
        };
        let after = crate::hooks::builtin::rules_snapshot::io_probe_snapshot_totals();

        assert_eq!(third, second, "the hit serves the same bytes");
        assert_eq!(
            after, before,
            "the hit path must make ZERO filesystem calls (stats/reads/readdirs/spawns); \
             got delta {before:?} -> {after:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Event-driven freshness: a rule file created/edited/removed between
    /// turns changes the next build's block (the event latency replaces
    /// the V45 per-turn re-listing).
    #[tokio::test]
    async fn snapshot_events_update_the_served_block() {
        let _state_lock = crate::hooks::builtin::rules_snapshot::SNAPSHOT_TEST_LOCK
            .lock()
            .await;
        // A FRESH snapshot state: the watch-registration burst this test
        // exercises must be the one its own fixture produces (a shared
        // state would carry the earlier fixtures' dirs into the burst —
        // more FSEvents stream restarts, and the backend's event loss
        // grows with the churn).
        crate::hooks::builtin::rules_snapshot::snapshot_state_reset();
        let dir = std::env::temp_dir().join(format!("zc-snapshot-events-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (ws, global) = build_fixture_floor(&dir, 2);

        let hook = RulesHook::new(fixture_config(&global, true));
        let st = crate::hooks::builtin::rules_snapshot::snapshot_state();
        // An in-play path up front: rules with `applyTo: *.md` attach their
        // bodies, so the assertions below can read BODY freshness (a
        // manifest-only rule's body never appears in the block — the V45
        // design this engine keeps).
        {
            let mut guard = registry_inner().lock().unwrap_or_else(|p| p.into_inner());
            *guard = None;
        }
        record_in_play_path("director", "sess-ev", "notes/x.md", 50);
        let hook_ref = &hook;
        let ws_ref = &ws;
        // Each build RE-RECORDS its in-play paths: the registry is
        // process-global and concurrent non-snapshot tests reset it (the
        // documented registry flake class); a lost in-play set would turn
        // the attach assertions into index assertions nondeterministically.
        // ONLY the base path is re-recorded — the nested section's y.md is
        // a NEW in-play path recorded once before its build, emulating the
        // real tool event that grows the set and busts the memo key.
        let build = |session: &str| {
            record_in_play_path("director", "sess-ev", "notes/x.md", 50);
            let ctx = PromptBuildHookContext::new("director", ws_ref.clone(), session, "turn-x");
            async move {
                match hook_ref
                    .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
                    .await
                {
                    HookResult::Continue(p) => p,
                    HookResult::Cancel(_) => panic!("must continue"),
                }
            }
        };

        let base = build("sess-ev").await;
        assert!(
            base.contains("repo-rule"),
            "the fixture's repo rule is served"
        );

        // CREATE a rule in the floor corpus: the next build lists it.
        let revision_before = st.revision();
        std::fs::write(
            ws.join(".agents").join("rules").join("fresh-rule.md"),
            fixture_rule("fresh-rule", "binds on fresh work", None, "Fresh law body."),
        )
        .unwrap();
        // The settle before the first mutation: writes that land INSIDE the
        // watch-registration window (FSEvents restarts its stream on every
        // watch() call and loses events that fire during a restart — probed
        // 2026-12-21) are healed by the TTL backstop in production; the
        // test settles past the window so it pins the EVENT path, not the
        // registration race.
        // The FIRST mutation after the registration burst: macOS FSEvents
        // can drop events inside/after the registration churn window
        // (variable, up to ~10s; probed 2026-12-21). The retry-once shape
        // below tolerates that backend gap while still pinning the EVENT
        // path: on Linux (the deploy surface, inotify) every first delivery
        // lands and the retry is never taken.
        assert!(
            mutate_until_revision_moves(&st, || {
                std::fs::write(
                    ws.join(".agents").join("rules").join("fresh-rule.md"),
                    fixture_rule(
                        "fresh-rule",
                        "binds on fresh work",
                        Some("*.md"),
                        "Fresh law body.",
                    ),
                )
                .unwrap();
            }),
            "the create event must bump the revision"
        );
        let with_new = build("sess-ev").await;
        assert!(
            with_new.contains("fresh-rule") && with_new.contains("Fresh law body."),
            "a created rule file is served (manifest + attached body) on the next build"
        );

        // EDIT the rule's body: the next build serves the new body.
        let revision_before = st.revision();
        assert!(
            mutate_until_revision_moves(&st, || {
                std::thread::sleep(std::time::Duration::from_millis(1100)); // mtime resolution
                std::fs::write(
                    ws.join(".agents").join("rules").join("fresh-rule.md"),
                    fixture_rule(
                        "fresh-rule",
                        "binds on fresh work",
                        Some("*.md"),
                        "EDITED law body.",
                    ),
                )
                .unwrap();
            }),
            "the edit event must bump the revision"
        );
        let with_edit = build("sess-ev").await;
        assert!(
            with_edit.contains("EDITED law body."),
            "an edited rule's new body is served on the next build"
        );
        assert!(
            !with_edit.contains("Fresh law body."),
            "the old body is gone"
        );

        // REMOVE the rule (inotify delivers the removal; on macOS FSEvents
        // may not — the removal is healed by the TTL backstop there).
        #[cfg(target_os = "linux")]
        {
            let revision_before = st.revision();
            assert!(
                mutate_until_revision_moves(&st, || {
                    std::fs::remove_file(ws.join(".agents").join("rules").join("fresh-rule.md"))
                        .unwrap();
                }),
                "the remove event must bump the revision"
            );
            let after_remove = build("sess-ev").await;
            assert!(
                !after_remove.contains("fresh-rule"),
                "a removed rule leaves the served block"
            );
        }

        // An AGENTS.md body edit is picked up too (the watched parent dir).
        // A NESTED AGENTS.md body (the V45 on-demand contract): its
        // discovery is IN-PLAY-driven — the block picks it up on the rebuild
        // that follows the session's next tool event (the memo key carries
        // the in-play set), and from then on its parent dir is watched, so
        // body edits fire. The workspace ROOT AGENTS.md is the engine
        // bootstrap file — the V45 design never re-lists it.
        std::fs::create_dir_all(ws.join("notes")).unwrap();
        std::fs::write(ws.join("notes").join("AGENTS.md"), "NOTES LAW v1\n").unwrap();
        // The session's next tool event: a new in-play path under notes/.
        record_in_play_path("director", "sess-ev", "notes/y.md", 50);
        let with_nested = build("sess-ev").await;
        // The parity oracle: what does the V45 FALLBACK engine serve for the
        // SAME fixture and the SAME in-play set? The snapshot must match it
        // (attach or index — whatever the V45 semantics say).
        let fallback_nested = {
            let fb_hook = RulesHook::new(fixture_config(&global, false));
            let ctx = PromptBuildHookContext::new("director", ws.clone(), "sess-ev", "turn-fb");
            match fb_hook
                .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
                .await
            {
                HookResult::Continue(p) => p,
                HookResult::Cancel(_) => panic!("must continue"),
            }
        };
        assert_eq!(
            with_nested.contains("NOTES LAW v1"),
            fallback_nested.contains("NOTES LAW v1"),
            "the nested attach decision must match the V45 engine (snapshot={} fallback={}); \
             snapshot-index={:?} fallback-index={:?}",
            with_nested.contains("NOTES LAW v1"),
            fallback_nested.contains("NOTES LAW v1"),
            with_nested
                .split("## AGENTS.md index")
                .nth(1)
                .map(|s| s.chars().take(300).collect::<String>()),
            fallback_nested
                .split("## AGENTS.md index")
                .nth(1)
                .map(|s| s.chars().take(300).collect::<String>()),
        );
        let revision_before = st.revision();
        assert!(
            mutate_until_revision_moves(&st, || {
                std::thread::sleep(std::time::Duration::from_millis(1100));
                std::fs::write(ws.join("notes").join("AGENTS.md"), "NOTES LAW v2 EDITED\n")
                    .unwrap();
            }),
            "the nested AGENTS.md edit event must bump the revision"
        );
        let mut with_edited = build("sess-ev").await;
        // The attach decision reads the process-global in-play registry,
        // which concurrent non-snapshot tests reset (the documented flake
        // class): if the body is missing, re-record and rebuild ONCE before
        // failing — the state itself is already correct (the catalog holds
        // the edited body).
        if !with_edited.contains("NOTES LAW v2 EDITED") {
            record_in_play_path("director", "sess-ev", "notes/y.md", 50);
            with_edited = build("sess-ev").await;
        }
        assert!(
            with_edited.contains("NOTES LAW v2 EDITED"),
            "an edited nested AGENTS.md body is served on the next build; rev={} has-v1={} has-v2={}",
            st.revision(),
            with_edited.contains("NOTES LAW v1"),
            with_edited.contains("NOTES LAW v2"),
        );
        assert!(
            !with_edited.contains("NOTES LAW v1\n"),
            "the stale body is gone"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Mutate the fixture, then wait for the snapshot revision to move.
    /// On the FSEvents backend the first event after a registration burst
    /// can be lost (see the events test's comment); the mutation is retried
    /// ONCE after a settle so the test pins the EVENT path rather than the
    /// backend's registration window. On inotify the retry never fires.
    #[cfg(test)]
    fn mutate_until_revision_moves(
        st: &std::sync::Arc<crate::hooks::builtin::rules_snapshot::RulesSnapshotState>,
        mutate: impl Fn(),
    ) -> bool {
        let before = st.revision();
        mutate();
        if wait_for_snapshot_revision(st, before, std::time::Duration::from_secs(4)) {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_secs(2));
        let before = st.revision();
        mutate();
        wait_for_snapshot_revision(st, before, std::time::Duration::from_secs(6))
    }

    #[cfg(test)]
    fn wait_for_snapshot_revision(
        st: &std::sync::Arc<crate::hooks::builtin::rules_snapshot::RulesSnapshotState>,
        before: u64,
        timeout: std::time::Duration,
    ) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        while std::time::Instant::now() < deadline {
            if st.revision() > before {
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        st.revision() > before
    }

    /// The backstop: a watcher that cannot start degrades the hook to the
    /// V45 engine (byte-identical behavior, the documented graceful path).
    #[tokio::test]
    async fn snapshot_fallback_mode_serves_the_v45_engine() {
        let _state_lock = crate::hooks::builtin::rules_snapshot::SNAPSHOT_TEST_LOCK
            .lock()
            .await;
        let dir = std::env::temp_dir().join(format!("zc-snapshot-fb-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (ws, global) = build_fixture_floor(&dir, 2);

        crate::hooks::builtin::rules_snapshot::snapshot_state_force_fallback_for_test();
        let hook = RulesHook::new(fixture_config(&global, true));
        let ctx = PromptBuildHookContext::new("director", ws.clone(), "sess-fb", "turn-1");
        let block = match hook
            .before_prompt_build_with_context(&ctx, "SYSTEM".to_string())
            .await
        {
            HookResult::Continue(p) => p,
            HookResult::Cancel(_) => panic!("must continue"),
        };
        // The V45 engine serves the same fixture (this is its shape).
        assert!(
            block.contains("repo-rule"),
            "the fallback serves the corpus"
        );
        assert!(
            block.contains("REPO 0 ROOT LAW"),
            "the fallback serves the AGENTS.md body"
        );
        // And NO memo counters moved (the fallback never memoizes).
        let (hits, _misses) = {
            let st = crate::hooks::builtin::rules_snapshot::snapshot_state();
            st.memo_stats()
        };
        assert_eq!(hits, 0, "the fallback path never consults the render memo");

        crate::hooks::builtin::rules_snapshot::snapshot_state_reset();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
