//! antigravity — Google Antigravity CLI (`agy`) adapter (receiving-side only).
//!
//! Delivers by SESSION ID (`conversationId`) only (docs/14: a seat exists
//! exactly while a session stands behind it):
//! - `attest()` runs `<bin> conversations list --limit 0 --sort age` and parses
//!   every saved conversation (both `active` TUI sessions and `idle` recallable
//!   conversations / headless workers). A missing or failing binary refuses loud
//!   (`Err`) and NEVER returns an empty list, so a broken binary never releases
//!   live seats.
//! - `deliver_to(session_id, ...)` and `probe_session(session_id, ...)` verify
//!   that `session_id` exists in the current attestation BEFORE dispatching
//!   `<bin> --conversation <id> --output-format json -p <frame>` — a wake never
//!   manufactures a session.
//! - Because `agy -p` runs a full LLM turn synchronously (often 3–120s), live
//!   turns are dispatched asynchronously per session behind a per-session lock
//!   so concurrent wakes to the SAME conversation serialize cleanly without
//!   blocking `chorux-ear`'s SSE loop for other seats. Any failure in the
//!   spawned turn dead-letters loud to `<state>/dead.jsonl`.
//! - `spawn_and_deliver(...)` is HARD-BLOCKED by default unless
//!   `CHORUX_EAR_ALLOW_SESSION_SPAWN=1` is set (matching `opencode-serve`).
//! - Permissions are never bypassed by default: operators allow the room's MCP
//!   tools via Antigravity `settings.json` (`permissions.allow: ["mcp(chorux/*)"]`),
//!   `CHORUX_ANTIGRAVITY_SETTINGS` (passed to `--settings`), or explicit opt-in
//!   `CHORUX_ANTIGRAVITY_SKIP_PERMISSIONS=1` (`--dangerously-skip-permissions`).
//!   When headless execution reports `denied_actions`, the adapter logs a loud
//!   warning naming the exact fix.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::sync::{Mutex, Semaphore};

use super::{
    dead_letter, expand_arg, parse_allow_session_spawn, session_spawn_enabled, AttestedSession,
    HarnessAdapter,
};

/// Timeout for fast attestation (`agy conversations list`).
const ATTEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Default `--print-timeout` passed to `agy -p` and outer safety ceiling.
const DEFAULT_PRINT_TIMEOUT: &str = "300s";
const DEFAULT_PROCESS_TIMEOUT: Duration = Duration::from_secs(330);

/// Maximum queued wake frames per session mailbox before coalescing/capping.
const MAX_MAILBOX_FRAMES: usize = 32;

/// Default maximum concurrent `agy` child processes across all sessions on one host.
const DEFAULT_MAX_CONCURRENCY: usize = 4;

/// Optional env var overriding max concurrent `agy` processes (default 4).
pub const MAX_CONCURRENCY_ENV: &str = "CHORUX_ANTIGRAVITY_MAX_CONCURRENCY";

/// Optional env var enabling `--dangerously-skip-permissions` on headless `agy -p` wakes.
pub const SKIP_PERMISSIONS_ENV: &str = "CHORUX_ANTIGRAVITY_SKIP_PERMISSIONS";

/// Optional env var carrying an inline JSON object or file path for `agy --settings`.
pub const SETTINGS_ENV: &str = "CHORUX_ANTIGRAVITY_SETTINGS";

/// Optional env var overriding `agy --print-timeout` (e.g. `120s`, `5m`).
pub const PRINT_TIMEOUT_ENV: &str = "CHORUX_ANTIGRAVITY_PRINT_TIMEOUT";

/// Inherited Antigravity session env vars stripped before spawning a child `agy`
/// process so a `chorux-ear` started inside a CLI terminal never leaks a parent
/// session's conversation ID or ephemeral LS address into another seat's wake.
const STRIPPED_AGY_ENV: &[&str] = &[
    "ANTIGRAVITY_LS_ADDRESS",
    "ANTIGRAVITY_CSRF_TOKEN",
    "ANTIGRAVITY_CONVERSATION_ID",
    "ANTIGRAVITY_TRAJECTORY_ID",
    "ANTIGRAVITY_PROJECT_ID",
    "ANTIGRAVITY_SOURCE_METADATA",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PromptOutcome {
    conversation_id: String,
    denied_actions: Vec<String>,
}

#[derive(Debug)]
struct SessionMailbox {
    /// Queued `(frame, dead_letter_path)` entries waiting for the active worker
    /// to finish its current turn and coalesce them into one follow-up turn.
    pending: Vec<(String, PathBuf)>,
    /// True while one worker task owns execution for this session.
    active: bool,
}

pub struct Antigravity {
    bin: PathBuf,
    allow_session_spawn: bool,
    skip_permissions: bool,
    settings: Option<String>,
    print_timeout: String,
    process_timeout: Duration,
    /// Bounded per-session coalescing mailboxes; idle keys are removed when
    /// their worker finishes draining so memory never grows unboundedly.
    mailboxes: Arc<Mutex<HashMap<String, Arc<Mutex<SessionMailbox>>>>>,
    /// Global semaphore bounding concurrent `agy` subprocesses across all seats.
    concurrency: Arc<Semaphore>,
}

/// Build from the adapter arg string: `antigravity:<agy-bin>` (e.g.
/// `antigravity:agy` or `antigravity:~/.local/bin/agy`).
///
/// Delivery is strictly by session ID (`conversationId`) — a `|` title suffix
/// is refused loud just like `opencode-serve` (docs/14).
pub fn build(arg: &str) -> Result<Box<dyn HarnessAdapter>, String> {
    if arg.contains('|') {
        return Err(format!(
            "adapter 'antigravity': expected '<agy-bin>' — delivery is by session id \
             (conversationId, docs/14), never by title; got '{arg}'"
        ));
    }
    let bin = expand_arg(arg, "antigravity")?;
    let skip_permissions =
        parse_allow_session_spawn(std::env::var(SKIP_PERMISSIONS_ENV).ok().as_deref());
    let settings = std::env::var(SETTINGS_ENV)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let print_timeout = std::env::var(PRINT_TIMEOUT_ENV)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_PRINT_TIMEOUT.to_string());
    let process_timeout = parse_print_timeout_ceiling(&print_timeout);
    let max_concurrency = std::env::var(MAX_CONCURRENCY_ENV)
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_MAX_CONCURRENCY);

    Ok(Box::new(Antigravity {
        bin,
        allow_session_spawn: session_spawn_enabled(),
        skip_permissions,
        settings,
        print_timeout,
        process_timeout,
        mailboxes: Arc::new(Mutex::new(HashMap::new())),
        concurrency: Arc::new(Semaphore::new(max_concurrency)),
    }))
}

/// Compute an outer child-wait ceiling slightly above `agy --print-timeout` so
/// `agy` gets to emit its own structured timeout JSON before we kill it.
fn parse_print_timeout_ceiling(raw: &str) -> Duration {
    let s = raw.trim();
    if let Some(secs) = s.strip_suffix('s').and_then(|n| n.parse::<u64>().ok()) {
        if secs > 0 {
            return Duration::from_secs(secs.saturating_add(30));
        }
    }
    if let Some(mins) = s.strip_suffix('m').and_then(|n| n.parse::<u64>().ok()) {
        if mins > 0 {
            return Duration::from_secs(mins.saturating_mul(60).saturating_add(30));
        }
    }
    DEFAULT_PROCESS_TIMEOUT
}

fn base_command(bin: &Path) -> Command {
    let mut cmd = Command::new(bin);
    for var in STRIPPED_AGY_ENV {
        cmd.env_remove(var);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    cmd
}

/// Spawn `cmd` in its own process group (`setpgid(0, 0)`), wait up to `timeout`
/// while draining stdout/stderr, and on timeout send `SIGKILL` to the entire
/// process group (`killpg`) + reap the child so grandchildren never orphan.
async fn run_command_with_pgid_timeout(
    mut cmd: Command,
    timeout: Duration,
    label: &str,
) -> Result<std::process::Output, String> {
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawn {label}: {e}"))?;
    let pid = child.id();
    let mut stdout_pipe = child.stdout.take();
    let mut stderr_pipe = child.stderr.take();

    let wait_fut = async {
        let out_fut = async {
            let mut buf = Vec::new();
            if let Some(ref mut r) = stdout_pipe {
                let _ = r.read_to_end(&mut buf).await;
            }
            buf
        };
        let err_fut = async {
            let mut buf = Vec::new();
            if let Some(ref mut r) = stderr_pipe {
                let _ = r.read_to_end(&mut buf).await;
            }
            buf
        };
        let (status, stdout, stderr) = tokio::join!(child.wait(), out_fut, err_fut);
        let status = status.map_err(|e| format!("wait {label}: {e}"))?;
        Ok::<std::process::Output, String>(std::process::Output {
            status,
            stdout,
            stderr,
        })
    };

    match tokio::time::timeout(timeout, wait_fut).await {
        Ok(res) => res,
        Err(_) => {
            #[cfg(unix)]
            if let Some(raw_pid) = pid {
                let _ = nix::sys::signal::killpg(
                    nix::unistd::Pid::from_raw(raw_pid as i32),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
            let _ = child.start_kill();
            let _ = child.wait().await;
            Err(format!("{label} timed out after {timeout:?}"))
        }
    }
}

/// Run `<bin> conversations list --limit 0 --sort age` and parse every saved
/// conversation into [`AttestedSession`].
async fn run_attest(bin: &Path) -> Result<Vec<AttestedSession>, String> {
    let mut cmd = base_command(bin);
    cmd.args(["conversations", "list", "--limit", "0", "--sort", "age"]);
    let output = run_command_with_pgid_timeout(
        cmd,
        ATTEST_TIMEOUT,
        &format!("{} conversations list", bin.display()),
    )
    .await?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let detail = if !stderr.trim().is_empty() {
            stderr.trim()
        } else {
            stdout.trim()
        };
        return Err(format!(
            "{} conversations list exited {}: {}",
            bin.display(),
            output.status,
            detail
        ));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_conversations_list(&stdout)
}

/// Parse `agy conversations list` tabular stdout:
/// ```text
/// Saved conversations: 2 (total 36.0 MB)
///
/// ID                                    SIZE     MODIFIED          STATUS  TITLE
/// 00000000-0000-4000-8000-000000000003  23.0 MB  2026-12-08 23:31  active  Read Directory Knowledge
/// 00000000-0000-4000-8000-000000000002  13.0 MB  2026-12-08 23:31  idle    Other Task
/// ```
///
/// Empty list ("No saved conversations found.") returns `Ok(vec![])`.
/// Unexpected non-empty output without an `ID ... STATUS` header refuses loud
/// (`Err`) rather than returning an empty list that would release live seats.
pub(crate) fn parse_conversations_list(stdout: &str) -> Result<Vec<AttestedSession>, String> {
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        return Err("agy conversations list returned empty output".into());
    }
    if trimmed
        .to_ascii_lowercase()
        .contains("no saved conversations found")
    {
        return Ok(Vec::new());
    }

    let mut lines = stdout.lines();
    let mut header_found = false;
    for line in lines.by_ref() {
        let t = line.trim();
        if t.starts_with("ID") && t.contains("STATUS") {
            header_found = true;
            break;
        }
    }
    if !header_found {
        return Err(format!(
            "unexpected agy conversations list format (missing ID/STATUS header): {}",
            trimmed.lines().next().unwrap_or("")
        ));
    }

    let mut out = Vec::new();
    for line in lines {
        let t = line.trim();
        if t.is_empty() || t.chars().all(|c| c == '-' || c == '=' || c.is_whitespace()) {
            continue;
        }
        if let Some(session) = parse_conversation_row(line) {
            out.push(session);
        }
    }
    Ok(out)
}

fn is_size_unit(tok: &str) -> bool {
    matches!(
        tok.to_ascii_uppercase().as_str(),
        "B" | "KB" | "MB" | "GB" | "TB" | "KIB" | "MIB" | "GIB" | "TIB"
    )
}

fn looks_like_date(tok: &str) -> bool {
    let b = tok.as_bytes();
    b.len() == 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b[..4].iter().all(|c| c.is_ascii_digit())
        && b[5..7].iter().all(|c| c.is_ascii_digit())
        && b[8..10].iter().all(|c| c.is_ascii_digit())
}

fn looks_like_time(tok: &str) -> bool {
    let b = tok.as_bytes();
    b.len() >= 5
        && b[2] == b':'
        && b[..2].iter().all(|c| c.is_ascii_digit())
        && b[3..5].iter().all(|c| c.is_ascii_digit())
}

/// Tokenize a line into `(byte_start, byte_end, &str)` spans so the trailing
/// multi-word TITLE preserves its internal spacing verbatim.
fn whitespace_tokens(line: &str) -> Vec<(usize, usize, &str)> {
    let mut tokens = Vec::new();
    let mut start: Option<usize> = None;
    for (idx, ch) in line.char_indices() {
        if ch.is_whitespace() {
            if let Some(s) = start.take() {
                tokens.push((s, idx, &line[s..idx]));
            }
        } else if start.is_none() {
            start = Some(idx);
        }
    }
    if let Some(s) = start {
        tokens.push((s, line.len(), &line[s..]));
    }
    tokens
}

fn parse_conversation_row(line: &str) -> Option<AttestedSession> {
    let toks = whitespace_tokens(line);
    let (_, _, id) = *toks.first()?;
    if id.is_empty()
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return None;
    }

    // Walk past: ID [SIZE [UNIT]] [YYYY-MM-DD HH:MM | MODIFIED] STATUS [TITLE...]
    let mut i = 1;
    // SIZE (e.g. "23.0" "MB", or "0B", or "-")
    if i < toks.len() {
        i += 1;
        if i < toks.len() && is_size_unit(toks[i].2) {
            i += 1;
        }
    }
    // MODIFIED (e.g. "2026-12-08" "23:31", or single token like "-")
    if i < toks.len() {
        if looks_like_date(toks[i].2) {
            i += 1;
            if i < toks.len() && looks_like_time(toks[i].2) {
                i += 1;
            }
        } else {
            i += 1;
        }
    }
    // STATUS (e.g. "active", "idle", "archived") — archived conversations are
    // not live seats and must never be attested.
    if i < toks.len() {
        let status = toks[i].2;
        if status.eq_ignore_ascii_case("archived") {
            return None;
        }
        i += 1;
    }

    let title = if i < toks.len() {
        let start = toks[i].0;
        let t = line[start..].trim();
        if t.is_empty() {
            None
        } else {
            Some(t.to_string())
        }
    } else {
        None
    };

    Some(AttestedSession {
        id: id.to_string(),
        // `MODIFIED` is local wall-clock YYYY-MM-DD HH:MM with no timezone
        // offset; leave unknown (`None`) rather than inventing UTC epoch ms.
        last_activity_ms: None,
        title,
    })
}

/// Parse the trailing JSON object printed by `agy --output-format json`.
/// `agy` may emit human warning lines before the JSON object, so scan from the
/// last line upward for the JSON payload.
pub(crate) fn parse_prompt_response(stdout: &str) -> Result<PromptOutcome, String> {
    // Try single-line JSON from the bottom up (common fast path when agy prints
    // warning lines before compact JSON), then fall back to whole-stdout or
    // trailing multi-line `{...}` JSON object.
    let v: Value = if let Some(json_line) = stdout
        .lines()
        .rev()
        .map(str::trim)
        .find(|line| line.starts_with('{') && line.ends_with('}'))
    {
        serde_json::from_str(json_line).map_err(|e| format!("bad JSON from agy: {e}"))?
    } else if let Ok(v) = serde_json::from_str::<Value>(stdout.trim()) {
        v
    } else if let (Some(start), Some(end)) = (stdout.find('{'), stdout.rfind('}')) {
        if start < end {
            serde_json::from_str(&stdout[start..=end])
                .map_err(|e| format!("bad JSON from agy: {e}"))?
        } else {
            let preview: String = stdout.trim().chars().take(200).collect();
            return Err(format!("no JSON response from agy (stdout: {preview})"));
        }
    } else {
        let preview: String = stdout.trim().chars().take(200).collect();
        return Err(format!("no JSON response from agy (stdout: {preview})"));
    };
    let status = v
        .get("status")
        .and_then(|s| s.as_str())
        .unwrap_or("UNKNOWN");
    if status != "SUCCESS" {
        let err = v
            .get("error")
            .and_then(|s| s.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("unspecified agy error");
        return Err(format!("agy status={status}: {err}"));
    }
    let conversation_id = v
        .get("conversation_id")
        .and_then(|s| s.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    let denied_actions = v
        .get("denied_actions")
        .and_then(|a| a.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    let action = item.get("action").and_then(|s| s.as_str()).unwrap_or("");
                    let name = item
                        .get("display_name")
                        .and_then(|s| s.as_str())
                        .unwrap_or("");
                    if action.is_empty() && name.is_empty() {
                        None
                    } else if name.is_empty() {
                        Some(action.to_string())
                    } else {
                        Some(format!("{action}({name})"))
                    }
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    Ok(PromptOutcome {
        conversation_id,
        denied_actions,
    })
}

async fn run_prompt_turn(
    bin: &Path,
    session_id: Option<&str>,
    frame: &str,
    skip_permissions: bool,
    settings: Option<&str>,
    print_timeout: &str,
    process_timeout: Duration,
) -> Result<PromptOutcome, String> {
    let mut cmd = base_command(bin);
    if let Some(id) = session_id {
        cmd.arg("--conversation").arg(id);
    }
    cmd.arg("--output-format").arg("json");
    if !print_timeout.is_empty() {
        cmd.arg("--print-timeout").arg(print_timeout);
    }
    if let Some(s) = settings {
        cmd.arg("--settings").arg(s);
    }
    if skip_permissions {
        cmd.arg("--dangerously-skip-permissions");
    }
    cmd.arg("-p").arg(frame);

    let output = run_command_with_pgid_timeout(
        cmd,
        process_timeout,
        &format!("{} print turn", bin.display()),
    )
    .await?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    if !output.status.success() {
        if let Err(parsed_err) = parse_prompt_response(&stdout) {
            return Err(format!("exit {}: {parsed_err}", output.status));
        }
        let detail = if !stderr.trim().is_empty() {
            stderr.trim()
        } else {
            stdout.trim()
        };
        return Err(format!("agy exited {}: {detail}", output.status));
    }

    let outcome = parse_prompt_response(&stdout)?;
    if !outcome.denied_actions.is_empty() {
        eprintln!(
            "chorux-ear: antigravity: WARN — woken turn for {} hit denied_actions [{}]; \
             add an allow-rule in Antigravity settings.json (e.g. mcp(chorux/*)), set {}=..., \
             or opt in via {}=1",
            session_id.unwrap_or("<new>"),
            outcome.denied_actions.join(", "),
            SETTINGS_ENV,
            SKIP_PERMISSIONS_ENV
        );
    }
    Ok(outcome)
}

impl Antigravity {
    async fn confirm_session_exists(&self, session_id: &str) -> Result<(), String> {
        let id = session_id.trim();
        if id.is_empty() {
            return Err("adapter 'antigravity': empty session id".into());
        }
        let sessions = run_attest(&self.bin).await?;
        if sessions.iter().any(|s| s.id == id) {
            Ok(())
        } else {
            Err(format!(
                "conversation '{id}' not found in {} (attested {} conversation(s))",
                self.describe(),
                sessions.len()
            ))
        }
    }

    /// Enqueue a wake into this session's bounded coalescing mailbox (capped at
    /// `MAX_MAILBOX_FRAMES`). At most ONE worker task runs per session at a
    /// time, draining all pending wakes into a single coalesced turn under the
    /// global `concurrency` semaphore, and cleaning up its mailbox entry when
    /// idle so memory stays bounded.
    async fn enqueue_existing(
        &self,
        session_id: &str,
        frame: &str,
        dead: &Path,
    ) -> Result<(), String> {
        let id = session_id.trim().to_string();
        self.confirm_session_exists(&id).await?;

        let (mailbox, should_spawn) = {
            let mut map = self.mailboxes.lock().await;
            let entry = map
                .entry(id.clone())
                .or_insert_with(|| {
                    Arc::new(Mutex::new(SessionMailbox {
                        pending: Vec::new(),
                        active: false,
                    }))
                })
                .clone();
            let mut mb = entry.lock().await;
            if mb.pending.len() >= MAX_MAILBOX_FRAMES {
                let (dropped_frame, dropped_dead) = mb.pending.remove(0);
                let reason = format!(
                    "antigravity mailbox full ({MAX_MAILBOX_FRAMES}) for conversation {id} — evicted oldest pending wake"
                );
                eprintln!("chorux-ear: {reason}");
                drop(mb);
                drop(map);
                dead_letter(&dropped_dead, "antigravity", &dropped_frame, &reason).await;
                let mut mb = entry.lock().await;
                mb.pending.push((frame.to_string(), dead.to_path_buf()));
                let spawn = !mb.active;
                if spawn {
                    mb.active = true;
                }
                (entry.clone(), spawn)
            } else {
                mb.pending.push((frame.to_string(), dead.to_path_buf()));
                let spawn = !mb.active;
                if spawn {
                    mb.active = true;
                }
                (entry.clone(), spawn)
            }
        };

        if !should_spawn {
            return Ok(());
        }

        let mailboxes = self.mailboxes.clone();
        let concurrency = self.concurrency.clone();
        let bin = self.bin.clone();
        let skip_permissions = self.skip_permissions;
        let settings = self.settings.clone();
        let print_timeout = self.print_timeout.clone();
        let process_timeout = self.process_timeout;

        tokio::spawn(async move {
            loop {
                let batch = {
                    let mut mb = mailbox.lock().await;
                    if mb.pending.is_empty() {
                        mb.active = false;
                        // Reclaim idle mailbox key from the outer map if still empty.
                        let mut map = mailboxes.lock().await;
                        if let Some(current) = map.get(&id) {
                            if Arc::ptr_eq(current, &mailbox) && mb.pending.is_empty() {
                                map.remove(&id);
                            }
                        }
                        return;
                    }
                    std::mem::take(&mut mb.pending)
                };

                let combined = if batch.len() == 1 {
                    batch[0].0.clone()
                } else {
                    let mut out = format!("[chorux-ear: {} coalesced wakes]", batch.len());
                    for (f, _) in &batch {
                        out.push('\n');
                        out.push_str(f);
                    }
                    out
                };
                let dead_path = batch
                    .last()
                    .map(|(_, d)| d.clone())
                    .expect("non-empty batch");

                let Ok(_permit) = concurrency.clone().acquire_owned().await else {
                    return;
                };
                match run_prompt_turn(
                    &bin,
                    Some(&id),
                    &combined,
                    skip_permissions,
                    settings.as_deref(),
                    &print_timeout,
                    process_timeout,
                )
                .await
                {
                    Ok(_) => {
                        eprintln!(
                            "chorux-ear: antigravity: wake turn completed for conversation {id} ({} wake(s))",
                            batch.len()
                        );
                    }
                    Err(reason) => {
                        eprintln!(
                            "chorux-ear: antigravity: wake turn failed for conversation {id}: {reason}"
                        );
                        dead_letter(&dead_path, "antigravity", &combined, &reason).await;
                    }
                }
            }
        });
        Ok(())
    }
}

impl HarnessAdapter for Antigravity {
    fn kind(&self) -> &'static str {
        "antigravity"
    }

    fn describe(&self) -> String {
        format!("antigravity:{}", self.bin.display())
    }

    fn proves_liveness(&self) -> bool {
        true
    }

    fn proves_session_retirement(&self) -> bool {
        true
    }

    fn attest<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AttestedSession>, String>> + Send + 'a>> {
        Box::pin(async move { run_attest(&self.bin).await })
    }

    fn deliver<'a>(
        &'a self,
        _event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let reason = "adapter 'antigravity' delivers by session id (conversationId) only — \
                          use exchange mode (--harness antigravity:agy) so joins register session seats";
            eprintln!("chorux-ear: antigravity: {reason}");
            dead_letter(dead, "antigravity", frame, reason).await;
        })
    }

    fn deliver_to<'a>(
        &'a self,
        session_id: &'a str,
        _event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if let Err(reason) = self.enqueue_existing(session_id, frame, dead).await {
                eprintln!(
                    "chorux-ear: antigravity: deliver_to({session_id}) failed (dead-lettered to {}): {reason}",
                    dead.display()
                );
                dead_letter(dead, "antigravity", frame, &reason).await;
            }
        })
    }

    fn probe_session<'a>(
        &'a self,
        session_id: &'a str,
        frame: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            // Confirm conversation exists AND await the actual `agy -p` turn
            // verdict under the global concurrency semaphore so failed elder
            // turns return Err cleanly and accumulate toward retirement
            // without dead-lettering.
            let id = session_id.trim().to_string();
            self.confirm_session_exists(&id).await?;
            let _permit = self
                .concurrency
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| "antigravity concurrency semaphore closed".to_string())?;
            run_prompt_turn(
                &self.bin,
                Some(&id),
                frame,
                self.skip_permissions,
                self.settings.as_deref(),
                &self.print_timeout,
                self.process_timeout,
            )
            .await?;
            Ok(())
        })
    }

    fn spawn_and_deliver<'a>(
        &'a self,
        title: &'a str,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
        Box::pin(async move {
            if !self.allow_session_spawn {
                return Err(format!(
                    "adapter 'antigravity': session creation on wake is hard-blocked by default \
                     (set {}=1 to opt in)",
                    super::ALLOW_SESSION_SPAWN_ENV
                ));
            }
            let _permit = self
                .concurrency
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| "antigravity concurrency semaphore closed".to_string())?;
            let prompt = if title.trim().is_empty() {
                frame.to_string()
            } else {
                format!("[seat: {title}]\n{frame}")
            };
            match run_prompt_turn(
                &self.bin,
                None,
                &prompt,
                self.skip_permissions,
                self.settings.as_deref(),
                &self.print_timeout,
                self.process_timeout,
            )
            .await
            {
                Ok(outcome) if !outcome.conversation_id.is_empty() => {
                    eprintln!(
                        "chorux-ear: antigravity: spawned conversation {} ('{title}') and delivered wake",
                        outcome.conversation_id
                    );
                    Ok(outcome.conversation_id)
                }
                Ok(_) => {
                    let reason = "agy succeeded but returned empty conversation_id".to_string();
                    dead_letter(dead, "antigravity", frame, &reason).await;
                    Err(reason)
                }
                Err(reason) => {
                    dead_letter(dead, "antigravity", frame, &reason).await;
                    Err(reason)
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn write_fake_agy(dir: &Path, name: &str, body: &str) -> PathBuf {
        let p = dir.join(name);
        std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
        let mut perms = std::fs::metadata(&p).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&p, perms).unwrap();
        p
    }

    fn test_adapter(bin: PathBuf, allow_spawn: bool) -> Antigravity {
        Antigravity {
            bin,
            allow_session_spawn: allow_spawn,
            skip_permissions: false,
            settings: None,
            print_timeout: "30s".to_string(),
            process_timeout: Duration::from_secs(10),
            mailboxes: Arc::new(Mutex::new(HashMap::new())),
            concurrency: Arc::new(Semaphore::new(4)),
        }
    }

    async fn wait_for_file(path: &Path, timeout: Duration) -> String {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Ok(s) = std::fs::read_to_string(path) {
                if !s.is_empty() {
                    return s;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {}",
                path.display()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[test]
    fn build_accepts_bin_and_refuses_empty_or_title_pipe() {
        let a = build("agy").unwrap();
        assert_eq!(a.kind(), "antigravity");
        assert_eq!(a.describe(), "antigravity:agy");
        assert!(a.proves_liveness());

        let err = build("").err().expect("empty arg must refuse");
        assert!(err.contains("empty argument"), "err: {err}");

        let err = build("agy|my-title").err().expect("pipe title must refuse");
        assert!(err.contains("never by title"), "err: {err}");
    }

    #[test]
    fn parse_conversations_list_handles_active_idle_and_empty() {
        let empty = parse_conversations_list("No saved conversations found.\n").unwrap();
        assert!(empty.is_empty());

        let table = "\
Saved conversations: 3 (total 32.7 MB)

ID                                    SIZE      MODIFIED          STATUS  TITLE
00000000-0000-4000-8000-000000000001  480.0 KB  2026-12-08 23:34  idle    chorux-ear-wake-probe
00000000-0000-4000-8000-000000000002  24.0 MB   2026-12-08 23:34  active  Antigravity: Multi Word Title
00000000-0000-4000-8000-000000000003  8.3 MB    2026-12-08 23:34  active  
";
        let rows = parse_conversations_list(table).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].id, "00000000-0000-4000-8000-000000000001");
        assert_eq!(rows[0].title.as_deref(), Some("chorux-ear-wake-probe"));
        assert_eq!(rows[0].last_activity_ms, None);

        assert_eq!(rows[1].id, "00000000-0000-4000-8000-000000000002");
        assert_eq!(rows[1].title.as_deref(), Some("Antigravity: Multi Word Title"));

        assert_eq!(rows[2].id, "00000000-0000-4000-8000-000000000003");
        assert_eq!(rows[2].title, None);
    }

    #[test]
    fn parse_conversations_list_refuses_garbage_loud() {
        let err = parse_conversations_list("some unexpected error text\n").unwrap_err();
        assert!(err.contains("missing ID/STATUS header"), "err: {err}");
        let err = parse_conversations_list("   \n").unwrap_err();
        assert!(err.contains("empty output"), "err: {err}");
    }

    #[test]
    fn parse_prompt_response_handles_warnings_denied_actions_and_errors() {
        let ok = "\
warning: something noisy
{\"conversation_id\":\"conv-123\",\"status\":\"SUCCESS\",\"response\":\"ok\",\"denied_actions\":[{\"action\":\"mcp\",\"display_name\":\"McpTool\"}]}
";
        let parsed = parse_prompt_response(ok).unwrap();
        assert_eq!(parsed.conversation_id, "conv-123");
        assert_eq!(parsed.denied_actions, vec!["mcp(McpTool)"]);

        let fail = "{\"conversation_id\":\"conv-123\",\"status\":\"ERROR\",\"error\":\"conversation not found\"}\n";
        let err = parse_prompt_response(fail).unwrap_err();
        assert!(err.contains("conversation not found"), "err: {err}");
    }

    #[tokio::test]
    async fn attest_deliver_to_and_probe_session_end_to_end_with_fake_agy() {
        let dir = crate::testnet::short_temp_dir("agy-e2e");
        let log = dir.join("invocations.log");
        let dead = dir.join("dead.jsonl");
        let bin = write_fake_agy(
            &dir,
            "fake-agy",
            &format!(
                r#"
if [ "$1" = "conversations" ] && [ "$2" = "list" ]; then
  cat <<'EOF'
Saved conversations: 1 (total 1.0 MB)

ID                                    SIZE    MODIFIED          STATUS  TITLE
00000000-0000-4000-8000-000000000003  1.0 MB  2026-12-08 23:34  active  Live Seat
EOF
  exit 0
fi
printf '%s\n' "$*" >> "{}"
echo '{{"conversation_id":"00000000-0000-4000-8000-000000000003","status":"SUCCESS","response":"ok"}}'
"#,
                log.display()
            ),
        );

        let a = test_adapter(bin, false);

        // 1. attest lists the live conversation
        let live = a.attest().await.unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].id, "00000000-0000-4000-8000-000000000003");
        assert_eq!(live[0].title.as_deref(), Some("Live Seat"));

        // 2. deliver_to exercises the REAL spawned mailbox worker asynchronously
        let ev = serde_json::json!({"handle": "pilot", "text": "@agy ping"});
        a.deliver_to(
            "00000000-0000-4000-8000-000000000003",
            &ev,
            "room line from pilot: @agy ping",
            &dead,
        )
        .await;
        let recorded = wait_for_file(&log, Duration::from_secs(5)).await;
        assert!(!dead.exists(), "successful deliver_to must not dead-letter");
        assert!(recorded.contains("--conversation 00000000-0000-4000-8000-000000000003"));
        assert!(recorded.contains("room line from pilot: @agy ping"));

        // 3. deliver_to for missing conversation dead-letters loud and NEVER invokes agy -p
        let before_len = recorded.len();
        a.deliver_to("00000000-0000-0000-0000-000000000000", &ev, "wake-missing", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).expect("missing session must dead-letter");
        assert!(dlq.contains("not found"), "dlq: {dlq}");
        assert_eq!(
            std::fs::read_to_string(&log).unwrap().len(),
            before_len,
            "missing session must never invoke agy -p"
        );

        // 4. probe_session for missing conversation returns Err WITHOUT dead-lettering
        std::fs::remove_file(&dead).unwrap();
        let err = a
            .probe_session("00000000-0000-0000-0000-000000000000", "elder-probe")
            .await
            .unwrap_err();
        assert!(err.contains("not found"), "err: {err}");
        assert!(!dead.exists(), "probe_session miss must not dead-letter");

        // 5. probe_session for live conversation awaits actual turn and succeeds
        a.probe_session("00000000-0000-4000-8000-000000000003", "elder-live")
            .await
            .unwrap();

        // 6. spawn_and_deliver hard-blocked by default
        let err = a
            .spawn_and_deliver("home", "wake", &dead)
            .await
            .unwrap_err();
        assert!(err.contains("hard-blocked by default"), "err: {err}");

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn runtime_turn_failure_dead_letters_loud_and_probe_session_surfaces_error() {
        let dir = crate::testnet::short_temp_dir("agy-fail");
        let dead = dir.join("dead.jsonl");
        let bin = write_fake_agy(
            &dir,
            "fake-agy-fail",
            r#"
if [ "$1" = "conversations" ]; then
  cat <<'EOF'
Saved conversations: 1 (total 1.0 MB)

ID                                    SIZE    MODIFIED          STATUS  TITLE
00000000-0000-4000-8000-000000000003  1.0 MB  2026-12-08 23:34  active  Live Seat
EOF
  exit 0
fi
echo '{"conversation_id":"00000000-0000-4000-8000-000000000003","status":"ERROR","error":"backend unavailable"}'
exit 1
"#,
        );

        let a = test_adapter(bin, false);
        let ev = serde_json::json!({"handle": "pilot", "text": "ping"});
        a.deliver_to(
            "00000000-0000-4000-8000-000000000003",
            &ev,
            "room line from pilot: ping",
            &dead,
        )
        .await;

        let dlq = wait_for_file(&dead, Duration::from_secs(5)).await;
        assert!(dlq.contains("backend unavailable"), "dlq: {dlq}");

        // probe_session MUST await the real agy -p verdict and return Err on failure
        let err = a
            .probe_session("00000000-0000-4000-8000-000000000003", "elder-probe")
            .await
            .expect_err("probe_session must surface runtime failure, not return Ok early");
        assert!(err.contains("backend unavailable"), "err: {err}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn parse_conversations_list_skips_archived_rows() {
        let table = "\
Saved conversations: 2 (total 2.0 MB)

ID                                    SIZE    MODIFIED          STATUS    TITLE
00000000-0000-4000-8000-000000000001  1.0 MB  2026-12-08 23:34  active    Active Seat
00000000-0000-4000-8000-000000000002  1.0 MB  2026-12-08 23:34  archived  Archived Seat
";
        let rows = parse_conversations_list(table).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "00000000-0000-4000-8000-000000000001");
    }

    #[tokio::test]
    async fn spawn_and_deliver_creates_conversation_when_explicitly_opted_in() {
        let dir = crate::testnet::short_temp_dir("agy-spawn");
        let dead = dir.join("dead.jsonl");
        let bin = write_fake_agy(
            &dir,
            "fake-agy-spawn",
            r#"
echo '{"conversation_id":"new-conv-9999","status":"SUCCESS","response":"ready"}'
"#,
        );

        let a = test_adapter(bin, true);
        let cid = a
            .spawn_and_deliver("chorux:room:agy", "wake line", &dead)
            .await
            .unwrap();
        assert_eq!(cid, "new-conv-9999");
        assert!(!dead.exists());
        std::fs::remove_dir_all(&dir).ok();
    }
}
