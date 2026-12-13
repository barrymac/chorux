//! opencode-serve — the opencode serve HTTP adapter (receiving-side only).
//!
//! Delivers by SESSION ID only (docs/14: a seat exists exactly while a
//! session stands behind it): the adapter attests the serve's live sessions,
//! receives a wake addressed to one of them, and POSTs the room line as an
//! async prompt. There is no by-title resolve-or-create path — a wake never
//! manufactures a session. The serve's password comes from the standard env
//! var — the same one every other EE component reads
//! (`OPENCODE_SERVER_PASSWORD`), so the ear never stores secrets and never
//! self-seeds them.
//!
//! Wire shape (the opencode serve API, measured live — v2):
//!   GET  /api/session                  → {"data": [sessions]} (v2 wrapper)
//!   POST /api/session                  → {"data": {session}} — body {title, parentID}
//!   POST /api/session/<id>/prompt      → {"data": {message}} — body
//!       {"text": "...", "delivery": "steer", "id": "msg_…"} — the id is the
//!       deterministic wake key over (session id, text), `msg_`-prefixed
//!       because the serve's own OpenAPI pins the prompt id to ^msg_: a
//!       duplicate id on the same session is an idempotent retry, never a
//!       double injection, and the same broadcast waking two roles (two
//!       sessions) never collides on it
//!   GET  /api/agent                    → the pod's role catalogue (v2 only —
//!       the multi-agent → harness pod → scope view)
//!   Auth: basic auth, user "opencode", password from OPENCODE_SERVER_PASSWORD
//!   (v1 serves return bare arrays/objects without the "data" wrapper — the
//!   adapter handles both shapes)
//!
//! Adapter law: never drop a wake quietly — every refusal dead-letters
//! the exact payload to <state>/dead.jsonl, loud. A serve that cannot
//! be reached is a failed delivery, not a silent skip.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::time::Duration;

use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;

use super::{dead_letter, AttestedSession, HarnessAdapter};

const CONNECT_TIMEOUT_SECS: u64 = 5;
const READ_TIMEOUT_SECS: u64 = 15;
const IO_TIMEOUT_SECS: u64 = 30;

/// Detected OpenCode serve wire generation (settled once via `OnceCell` on
/// whichever entry point runs first: `attest`, `session_exists`, `post_prompt`,
/// or `create_session`).
/// - `V2`: `GET/POST /api/session`, `POST /api/session/<id>/prompt` (`{"text"}`).
/// - `V1`: `GET/POST /session`, `POST /session/<id>/prompt_async` (`{"parts":[{"type":"text","text"}]}`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WireApi {
    V1,
    V2,
}

pub struct OpencodeServe {
    /// The serve's base URL (e.g. "http://127.0.0.1:4096"), stripped of trailing `/`
    base: String,
    /// The serve password, read from the standard env at build time
    /// (never stored, never logged, never self-seeded)
    password: String,
    /// Pooled HTTP client (handles HTTP/1.1 keep-alive, TLS, chunked/gzip,
    /// Basic auth, and bounded connect/read/total timeouts).
    client: reqwest::Client,
    /// Session creation (`POST /api/session` or `POST /session`) is
    /// HARD-BLOCKED by default unless explicitly enabled via
    /// `CHORUX_EAR_ALLOW_SESSION_SPAWN=1`.
    allow_session_spawn: bool,
    /// Lazily detected OpenCode v2 vs v1 wire API mode.
    wire: OnceCell<WireApi>,
}

fn build_http_client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(CONNECT_TIMEOUT_SECS))
        .read_timeout(Duration::from_secs(READ_TIMEOUT_SECS))
        .timeout(Duration::from_secs(IO_TIMEOUT_SECS))
        .pool_idle_timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| format!("adapter 'opencode-serve': http client build: {e}"))
}

fn validate_base_url(raw: &str) -> Result<String, String> {
    let base = raw.trim().trim_end_matches('/');
    if base.is_empty() {
        return Err("adapter 'opencode-serve': empty base URL".into());
    }
    let normalized = if base.starts_with("http://") || base.starts_with("https://") {
        base.to_string()
    } else {
        format!("http://{base}")
    };
    let parsed = reqwest::Url::parse(&normalized)
        .map_err(|e| format!("adapter 'opencode-serve': bad base URL '{raw}': {e}"))?;
    if parsed.host_str().is_none() {
        return Err(format!("adapter 'opencode-serve': bad base URL '{raw}'"));
    }
    Ok(normalized)
}

/// Build from the adapter arg string: `opencode-serve:<base-url>`
pub fn build(arg: &str) -> Result<Box<dyn HarnessAdapter>, String> {
    if arg.contains('|') {
        return Err(format!(
            "adapter 'opencode-serve': expected '<base-url>' — the by-title \
             '<base-url>|<session-title>' shape is retired (delivery is by session id, \
             docs/14); got '{}'",
            arg
        ));
    }
    let base = validate_base_url(arg)?;

    // The password from the standard env (fail loud, never silent — the
    // serve-password drift card exists precisely because of silent failure
    // in this env var)
    let password = std::env::var("OPENCODE_SERVER_PASSWORD").map_err(|_| {
        "adapter 'opencode-serve': OPENCODE_SERVER_PASSWORD not set — the serve's \
             auth is required; this is the same env var every EE component reads"
    })?;

    Ok(Box::new(OpencodeServe {
        base,
        password,
        client: build_http_client()?,
        allow_session_spawn: super::session_spawn_enabled(),
        wire: OnceCell::new(),
    }))
}

impl HarnessAdapter for OpencodeServe {
    fn kind(&self) -> &'static str {
        "opencode-serve"
    }

    fn describe(&self) -> String {
        format!("opencode serve {} → session seats by id", self.base)
    }

    /// The harness's live sessions, for reconcile (docs/14: never invent).
    fn attest<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AttestedSession>, String>> + Send + 'a>> {
        Box::pin(async move { self.attest_inner().await })
    }

    /// Delivery to one session id. A session the serve no longer has
    /// dead-letters and releases the seat — a wake never manufactures a
    /// session, so there is deliberately no create on this path.
    fn deliver_to<'a>(
        &'a self,
        session_id: &'a str,
        _event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let id = session_id.trim();
            if id.is_empty() {
                let reason = "adapter 'opencode-serve': deliver_to called with an empty session id";
                dead_letter(dead, "opencode-serve", frame, reason).await;
                eprintln!("chorux-ear: opencode-serve: {reason}");
                return;
            }
            match self.post_prompt(id, frame).await {
                Ok(()) => {
                    eprintln!("chorux-ear: opencode-serve: prompt delivered to session {id}");
                }
                Err(e) => {
                    // a session the serve no longer has is a dead-letter, loud
                    dead_letter(dead, "opencode-serve", frame, &e).await;
                    eprintln!(
                        "chorux-ear: opencode-serve: deliver_to({id}) failed (dead-lettered to {:?}): {e}",
                        dead
                    );
                }
            }
        })
    }

    /// The liveness probe for a claim-less (elder) seat (docs/09/14): the
    /// POST is the attempt and the serve's answer is the evidence. `Ok` = the
    /// prompt landed (the session is alive and takes the turn); `Err` = the
    /// serve refused or is unreachable. No dead-letter and no session create:
    /// a dead elder is a quiet skip the caller backs off from, and a wake
    /// never manufactures a session.
    ///
    /// `Err` here IS an answer ("this serve has no such session", a refused
    /// connection, a timeout), which is what makes its failures count toward
    /// the seat's bounded retirement.
    fn proves_liveness(&self) -> bool {
        true
    }
    fn proves_session_retirement(&self) -> bool {
        true
    }
    fn probe_session<'a>(
        &'a self,
        session_id: &'a str,
        frame: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            let id = session_id.trim();
            if id.is_empty() {
                return Err("adapter 'opencode-serve': empty session id".into());
            }
            self.post_prompt(id, frame).await
        })
    }

    fn session_exists<'a>(
        &'a self,
        session_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<Result<bool, String>>> + Send + 'a>> {
        Box::pin(async move {
            let id = session_id.trim();
            if id.is_empty() {
                return Some(Ok(false));
            }
            Some(self.session_exists_inner(id).await)
        })
    }

    fn spawn_and_deliver<'a>(
        &'a self,
        title: &'a str,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
        Box::pin(async move {
            let sid = match self.create_session(title).await {
                Ok(id) => id,
                Err(e) => {
                    dead_letter(dead, "opencode-serve", frame, &format!("spawn failed: {e}")).await;
                    return Err(format!("spawn failed: {e}"));
                }
            };
            if let Err(e) = self.post_prompt(&sid, frame).await {
                dead_letter(dead, "opencode-serve", frame, &format!("spawned {sid} prompt failed: {e}")).await;
                return Err(format!("spawned {sid} prompt failed: {e}"));
            }
            eprintln!("chorux-ear: opencode-serve: spawned session {sid} ('{title}') and delivered wake prompt");
            Ok(sid)
        })
    }

    /// There is no by-title delivery: a serve seat is addressed by session id
    /// ([`HarnessAdapter::deliver_to`]). A bare `deliver` has no lawful target
    /// on a serve — inventing one would be the "manufacture a session" docs/14
    /// forbids — so it dead-letters loud with the adapter's name and touches
    /// nothing on the serve.
    fn deliver<'a>(
        &'a self,
        _event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let reason = "adapter 'opencode-serve' cannot deliver to a title — \
                          seats are addressed by session id";
            dead_letter(dead, "opencode-serve", frame, reason).await;
            eprintln!("chorux-ear: opencode-serve: {reason}");
        })
    }
}

impl OpencodeServe {
    /// Settle OpenCode v2 vs v1 wire detection exactly once via `OnceCell`
    /// so `session_exists`/`post_prompt`/`create_session` called before the
    /// first `attest()` never misroute a v1 serve onto v2 paths.
    async fn resolve_wire_api(&self) -> Result<WireApi, String> {
        if let Some(&api) = self.wire.get() {
            return Ok(api);
        }
        let _ = self.fetch_session_list_raw().await?;
        Ok(self.wire.get().copied().unwrap_or(WireApi::V2))
    }

    /// Perform one authenticated GET or POST request via the pooled `reqwest::Client`.
    /// Strict status law: ONLY 2xx returns `Ok(body)`. 401/403, 404, 5xx, AND
    /// any other non-2xx (400, 409, 422, 429, 3xx) return `Err(...)` so wakes
    /// are NEVER silently dropped!
    async fn send_json(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<String>,
    ) -> Result<String, String> {
        let url = format!("{}{}", self.base, path);
        let mut req = self
            .client
            .request(method, &url)
            .basic_auth("opencode", Some(&self.password));
        if let Some(json) = body {
            req = req
                .header("content-type", "application/json")
                .body(json);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("connect/send to {url}: {e}"))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("read response from {url}: {e}"))?;
        map_http_status(status, &text)?;
        Ok(text)
    }

    /// Direct O(1) lookup for ONE session id (`GET /api/session/<id>` on v2,
    /// `GET /session/<id>` on v1). Rejects non-JSON HTML SPA fallbacks and
    /// lazily falls back to v1 if wire detection has not settled yet.
    async fn session_exists_inner(&self, session_id: &str) -> Result<bool, String> {
        if self.wire.get() == Some(&WireApi::V1) {
            return self.session_exists_on_path(&format!("/session/{session_id}")).await;
        }
        let v2_path = format!("/api/session/{session_id}");
        match self.send_json(reqwest::Method::GET, &v2_path, None).await {
            Ok(body) => {
                if let Ok(parsed) = serde_json::from_str::<Value>(&body) {
                    let obj = parsed.get("data").unwrap_or(&parsed);
                    if obj.get("id").and_then(|v| v.as_str()).is_some() {
                        let _ = self.wire.set(WireApi::V2);
                        return Ok(true);
                    }
                    return Err("session_exists: JSON response carried no session id".into());
                }
                // Non-JSON 200 (e.g. v1 SPA HTML on unknown /api/* path):
                // settle wire generation via session list and retry on v1.
                if self.wire.get().is_none() && self.resolve_wire_api().await == Ok(WireApi::V1) {
                    return self.session_exists_on_path(&format!("/session/{session_id}")).await;
                }
                Err("session_exists: non-JSON response from serve".into())
            }
            Err(e) if e.contains("session not found") => Ok(false),
            Err(e) => Err(e),
        }
    }

    async fn session_exists_on_path(&self, path: &str) -> Result<bool, String> {
        match self.send_json(reqwest::Method::GET, path, None).await {
            Ok(body) => {
                let parsed: Value = serde_json::from_str(&body)
                    .map_err(|e| format!("session_exists: non-JSON response from serve: {e}"))?;
                let obj = parsed.get("data").unwrap_or(&parsed);
                if obj.get("id").and_then(|v| v.as_str()).is_some() {
                    Ok(true)
                } else {
                    Err("session_exists: JSON response carried no session id".into())
                }
            }
            Err(e) if e.contains("session not found") => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Fetch the raw session list JSON, auto-detecting OpenCode v2
    /// (`GET /api/session?limit=500`) vs OpenCode v1 (`GET /session`) once and
    /// caching the detected generation on this adapter instance.
    async fn fetch_session_list_raw(&self) -> Result<String, String> {
        if let Some(&WireApi::V1) = self.wire.get() {
            return self.send_json(reqwest::Method::GET, "/session", None).await;
        }
        match self
            .send_json(reqwest::Method::GET, "/api/session?limit=500", None)
            .await
        {
            Ok(body) => {
                if parse_session_list(&body).is_ok() {
                    let _ = self.wire.set(WireApi::V2);
                    return Ok(body);
                }
                if self.wire.get() == Some(&WireApi::V2) {
                    return Ok(body);
                }
                match self.send_json(reqwest::Method::GET, "/session", None).await {
                    Ok(v1_body) if parse_session_list(&v1_body).is_ok() => {
                        let _ = self.wire.set(WireApi::V1);
                        Ok(v1_body)
                    }
                    _ => Ok(body),
                }
            }
            Err(v2_err) => {
                if self.wire.get() == Some(&WireApi::V2) || !v2_err.contains("session not found") {
                    return Err(v2_err);
                }
                let v1_body = self
                    .send_json(reqwest::Method::GET, "/session", None)
                    .await
                    .map_err(|_| v2_err)?;
                if parse_session_list(&v1_body).is_ok() {
                    let _ = self.wire.set(WireApi::V1);
                }
                Ok(v1_body)
            }
        }
    }

    async fn attest_inner(&self) -> Result<Vec<AttestedSession>, String> {
        let body = self.fetch_session_list_raw().await?;
        parse_session_list(&body)
    }

    async fn create_session(&self, title: &str) -> Result<String, String> {
        if !self.allow_session_spawn {
            return Err(format!(
                "session creation on wake is hard-blocked by default (set {}=1 to opt in)",
                super::ALLOW_SESSION_SPAWN_ENV
            ));
        }
        let is_v1 = self.wire.get() == Some(&WireApi::V1);
        let (path, create_body) = if is_v1 {
            ("/session", serde_json::json!({ "title": title }))
        } else {
            (
                "/api/session",
                serde_json::json!({ "title": title, "parentID": null }),
            )
        };
        let body = self
            .send_json(reqwest::Method::POST, path, Some(create_body.to_string()))
            .await?;
        let resp: Value = serde_json::from_str(&body)
            .map_err(|e| format!("create: bad JSON from serve: {}", e))?;
        let session = resp.get("data").unwrap_or(&resp);
        session
            .get("id")
            .and_then(|i| i.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| format!("create: no session id in response: {}", body))
    }

    async fn post_prompt(&self, session_id: &str, text: &str) -> Result<(), String> {
        if self.wire.get() == Some(&WireApi::V1) {
            let path = format!("/session/{session_id}/prompt_async");
            let prompt_body = serde_json::json!({
                "parts": [{ "type": "text", "text": text }],
            });
            let _ = self
                .send_json(reqwest::Method::POST, &path, Some(prompt_body.to_string()))
                .await?;
            return Ok(());
        }
        let path = format!("/api/session/{session_id}/prompt");
        let prompt_body = serde_json::json!({
            "text": text,
            "delivery": "steer",
            "id": wake_id(session_id, text),
        });
        let body = self
            .send_json(reqwest::Method::POST, &path, Some(prompt_body.to_string()))
            .await?;
        // Guard against a v1 serve returning 200 OK HTML (`<!doctype html>`) on
        // an unknown `/api/*` path before wire detection settled.
        let trimmed = body.trim();
        if !trimmed.is_empty() && trimmed.starts_with('<') {
            if self.wire.get().is_none() && self.resolve_wire_api().await == Ok(WireApi::V1) {
                let v1_path = format!("/session/{session_id}/prompt_async");
                let v1_body = serde_json::json!({
                    "parts": [{ "type": "text", "text": text }],
                });
                let _ = self
                    .send_json(reqwest::Method::POST, &v1_path, Some(v1_body.to_string()))
                    .await?;
                return Ok(());
            }
            return Err("serve returned HTML instead of prompt response".into());
        }
        Ok(())
    }
}

fn map_http_status(status: reqwest::StatusCode, body: &str) -> Result<(), String> {
    if status.is_success() {
        return Ok(());
    }
    let code = status.as_u16();
    if code == 401 || code == 403 {
        return Err("authentication refused — check OPENCODE_SERVER_PASSWORD".into());
    }
    if code == 404 {
        return Err("session not found — the serve may have compacted".into());
    }
    if (500..600).contains(&code) {
        return Err(format!("serve internal error (HTTP {code})"));
    }
    let snippet: String = body.trim().chars().take(160).collect();
    if snippet.is_empty() {
        Err(format!("serve refused HTTP {code}"))
    } else {
        Err(format!("serve refused HTTP {code}: {snippet}"))
    }
}

#[cfg(test)]
impl OpencodeServe {
    pub(crate) fn for_tests(base: &str, password: &str) -> OpencodeServe {
        OpencodeServe {
            base: validate_base_url(base).expect("valid test serve url"),
            password: password.to_string(),
            client: build_http_client().expect("test http client"),
            allow_session_spawn: false,
            wire: OnceCell::new(),
        }
    }

    pub async fn inspect_sessions(&self) -> Result<Vec<InspectedSession>, String> {
        let body = self.fetch_session_list_raw().await?;
        parse_inspected_sessions(&body)
    }

    async fn list_agents(&self) -> Result<Vec<AgentInfo>, String> {
        let api = self.resolve_wire_api().await?;
        if api == WireApi::V1 {
            return Err(
                "opencode-serve: GET /api/agent is a v2-only surface — this serve \
                 speaks the v1 wire"
                    .into(),
            );
        }
        let body = self
            .send_json(reqwest::Method::GET, "/api/agent", None)
            .await?;
        parse_agent_list(&body)
    }
}

/// Parse the session-list response into attested sessions.
/// v2 wraps: {"data": [sessions]}; v1 serves a bare array — both shapes are
/// measured live, so neither may be guessed away.
fn parse_session_list(body: &str) -> Result<Vec<AttestedSession>, String> {
    let resp: Value =
        serde_json::from_str(body).map_err(|e| format!("attest: bad JSON from serve: {}", e))?;
    let sessions = match resp.get("data").and_then(|d| d.as_array()) {
        Some(arr) => arr.clone(),
        None => resp.as_array().cloned().ok_or_else(|| {
            format!(
                "attest: unexpected response shape: {}",
                body.chars().take(100).collect::<String>()
            )
        })?,
    };
    Ok(sessions
        .iter()
        .filter_map(|s| {
            Some(AttestedSession {
                id: s.get("id").and_then(|i| i.as_str())?.to_string(),
                last_activity_ms: session_last_activity_ms(s),
                title: s.get("title").and_then(|t| t.as_str()).map(|t| t.to_string()),
            })
        })
        .collect())
}

/// Last activity a serve reports for a session, where it reports one. Absent
/// stays absent (the ear's own clock is the fallback) — it never degrades to
/// `Some(0)`, which would read as "last seen at the epoch".
fn session_last_activity_ms(session: &Value) -> Option<u64> {
    [
        session.get("time").and_then(|t| t.get("updated")),
        session.get("time").and_then(|t| t.get("created")),
        session.get("updatedAt"),
        session.get("updated"),
        session.get("lastActivity"),
    ]
    .into_iter()
    .flatten()
    .find_map(|v| v.as_u64())
}

/// The deterministic wake key for a v2 steer prompt, scoped to
/// `(session_id, text)`: `msg_` + the first 24 hex chars (96 bits) of a
/// SHA-256 over the pair (a NUL separator keeps `("ab", "c")` and
/// `("a", "bc")` distinct pairs). The `msg_` prefix is not a choice: the
/// live serve's OpenAPI pins the prompt `id` to `^msg_`. OpenCode v2
/// treats a duplicate `id` on the same session as an idempotent retry (it
/// 409s only when the id is reused on a *different* session), so the
/// ear's own re-deliveries collapse to one injected prompt — and the same
/// room broadcast waking two roles (different sessions) always carries
/// distinct ids.
fn wake_id(session_id: &str, text: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(session_id.as_bytes());
    hasher.update(b"\x00"); // the pair separator
    hasher.update(text.as_bytes());
    let digest = hasher.finalize();
    // hand-rolled hex, like base64_encode below — no dependency for a
    // dozen bytes. 12 bytes → 24 hex chars, the compact key form.
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut hex = String::with_capacity(24);
    for b in digest.iter().take(12) {
        hex.push(HEX[(b >> 4) as usize] as char);
        hex.push(HEX[(b & 0x0f) as usize] as char);
    }
    format!("msg_{hex}")
}

/// One v2 session with its role facts — the multi-role harness pod view
/// (multi-agent → harness pod → scope): `agent` names the pod role the
/// session runs as, `metadata` is the session's own JSON object (e.g. the
/// seat's scope). Both are optional: a session without a role fact is
/// still a session. The public inspection surface beside the shared
/// `AttestedSession` (which stays exactly as it was).
///
/// Pinned by the tests; the pod-role seat wiring consumes it downwind
/// (the `kind()` pattern from mod.rs — hence the allow). The fields are
/// `pub` so the cross-module end-to-end pod tests (`multi_role_pod_tests`)
/// can assert the role facts directly (cleared with the wave-1 author).
#[cfg(test)]
#[derive(Debug, Clone, PartialEq)]
pub struct InspectedSession {
    pub id: String,
    pub title: Option<String>,
    pub agent: Option<String>,
    pub metadata: Option<Value>,
}

#[cfg(test)]
fn parse_inspected_sessions(body: &str) -> Result<Vec<InspectedSession>, String> {
    let resp: Value =
        serde_json::from_str(body).map_err(|e| format!("roles: bad JSON from serve: {}", e))?;
    let sessions = match resp.get("data").and_then(|d| d.as_array()) {
        Some(arr) => arr.clone(),
        None => resp.as_array().cloned().ok_or_else(|| {
            format!(
                "roles: unexpected response shape: {}",
                body.chars().take(100).collect::<String>()
            )
        })?,
    };
    Ok(sessions
        .iter()
        .filter_map(|s| {
            Some(InspectedSession {
                id: s.get("id").and_then(|i| i.as_str())?.to_string(),
                title: s.get("title").and_then(|t| t.as_str()).map(|t| t.to_string()),
                agent: s.get("agent").and_then(|a| a.as_str()).map(|a| a.to_string()),
                metadata: s.get("metadata").filter(|m| m.is_object()).cloned(),
            })
        })
        .collect())
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
struct AgentInfo {
    name: String,
    description: Option<String>,
    mode: Option<String>,
    model: Option<String>,
}

#[cfg(test)]
fn parse_agent_list(body: &str) -> Result<Vec<AgentInfo>, String> {
    let resp: Value =
        serde_json::from_str(body).map_err(|e| format!("agents: bad JSON from serve: {}", e))?;
    let agents = match resp
        .get("data")
        .and_then(|d| d.as_array())
        .or_else(|| resp.get("agents").and_then(|a| a.as_array()))
        .or_else(|| resp.as_array())
    {
        Some(arr) => arr.clone(),
        None => {
            return Err(format!(
                "agents: unexpected response shape: {}",
                body.chars().take(100).collect::<String>()
            ))
        }
    };
    Ok(agents
        .iter()
        .filter_map(|a| {
            Some(AgentInfo {
                name: a.get("name").and_then(|n| n.as_str())?.to_string(),
                description: a
                    .get("description")
                    .and_then(|d| d.as_str())
                    .map(|d| d.to_string()),
                mode: a.get("mode").and_then(|m| m.as_str()).map(|m| m.to_string()),
                model: a.get("model").and_then(|m| m.as_str()).map(|m| m.to_string()),
            })
        })
        .collect())
}

// ---------------------------------------------------------------------------
// tests — every test is self-documenting: the name says what law it pins
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testnet::ENV_LOCK;
    use serde_json::json;

    // -- build(): the config contract --------------------------------------

    #[test]
    fn build_parses_valid_spec() {
        // the happy path: one fact, the base URL
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("OPENCODE_SERVER_PASSWORD", "test-pw");
        let a = build("http://127.0.0.1:4096").unwrap();
        assert_eq!(a.kind(), "opencode-serve");
        assert!(a.describe().contains("127.0.0.1:4096"));
        // docs/14: a host declares an adapter and an endpoint — never a title.
        // "<base-url>" is the session-seat path; delivery is by session id.
        assert!(
            a.describe().contains("session seats by id"),
            "describe: {}",
            a.describe()
        );
    }

    #[test]
    fn build_refuses_the_retired_by_title_shape() {
        // the '<base-url>|<session-title>' shape is gone: a spec carrying a
        // pipe refuses loud and names why, instead of quietly dropping the
        // title (a title no delivery path would ever use is a config lie).
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("OPENCODE_SERVER_PASSWORD", "test-pw");
        for spec in ["http://x:1|a", "http://x:1|a|b", "http://x:1|"] {
            let err = match build(spec) {
                Ok(a) => panic!("a by-title spec must refuse; built: {}", a.describe()),
                Err(e) => e,
            };
            assert!(err.contains("expected '<base-url>'"), "{spec}: err: {err}");
            assert!(err.contains("retired"), "{spec}: err: {err}");
        }
    }

    #[test]
    fn build_refuses_an_empty_base() {
        // pipe-less but blank: fail loud, name the empty fact
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("OPENCODE_SERVER_PASSWORD", "test-pw");
        let err = build("   ").err().expect("empty base must refuse");
        assert!(err.contains("empty"), "err: {err}");
    }

    #[test]
    fn aa_build_refuses_missing_password_env() {
        // the adapter law: auth comes from OPENCODE_SERVER_PASSWORD env,
        // never stored in config, never self-seeded — fail loud when absent
        // (save/restore so we don't break other tests; under ENV_LOCK so a
        // sibling's set_var cannot repopulate it mid-build)
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let saved = std::env::var("OPENCODE_SERVER_PASSWORD").ok();
        std::env::remove_var("OPENCODE_SERVER_PASSWORD");
        let err = build("http://127.0.0.1:4096")
            .err()
            .expect("must refuse");
        assert!(err.contains("OPENCODE_SERVER_PASSWORD"), "err: {err}");
        if let Some(pw) = saved {
            std::env::set_var("OPENCODE_SERVER_PASSWORD", pw);
        }
    }

    // -- validate_base_url(): URL validation ---------------------------------

    #[test]
    fn validate_base_url_normalizes_and_accepts_paths() {
        assert_eq!(
            validate_base_url("http://127.0.0.1:4096").unwrap(),
            "http://127.0.0.1:4096"
        );
        assert_eq!(
            validate_base_url("http://localhost:8080/api/").unwrap(),
            "http://localhost:8080/api"
        );
        assert_eq!(
            validate_base_url("https://localhost:4096").unwrap(),
            "https://localhost:4096"
        );
    }

    // -- map_http_status(): strict 2xx status law ----------------------------

    #[test]
    fn map_http_status_rejects_all_non_2xx_including_400_409_422_429() {
        assert!(map_http_status(reqwest::StatusCode::OK, "").is_ok());
        assert!(map_http_status(reqwest::StatusCode::ACCEPTED, "").is_ok());
        assert!(map_http_status(reqwest::StatusCode::NO_CONTENT, "").is_ok());

        assert!(map_http_status(reqwest::StatusCode::UNAUTHORIZED, "")
            .unwrap_err()
            .contains("authentication refused"));
        assert!(map_http_status(reqwest::StatusCode::NOT_FOUND, "")
            .unwrap_err()
            .contains("session not found"));
        assert!(map_http_status(reqwest::StatusCode::BAD_GATEWAY, "")
            .unwrap_err()
            .contains("serve internal error"));

        for status in [
            reqwest::StatusCode::BAD_REQUEST,
            reqwest::StatusCode::CONFLICT,
            reqwest::StatusCode::UNPROCESSABLE_ENTITY,
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            reqwest::StatusCode::FOUND,
        ] {
            let err = map_http_status(status, "busy")
                .expect_err("every non-2xx must refuse rather than silently dropping wakes");
            assert!(err.contains(&status.as_u16().to_string()), "err: {err}");
        }
    }

    // -- the adapter law: dead-letter on failure ------------------------------

    #[tokio::test]
    async fn refusal_unreachable_serve_dead_letters() {
        // the adapter law: never drop a wake quietly — an unreachable serve
        // is a failed delivery, the payload dead-letters with the reason
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("OPENCODE_SERVER_PASSWORD", "test-pw");
        let d = std::env::temp_dir().join(format!("ear-test-opencode-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let dead = d.join("dead.jsonl");

        // a port the kernel just handed back as closed — NOT the hardcoded
        // ":1", which is only "guaranteed closed" where the host's sysctl
        // forbids unprivileged low ports (it does not: measured live, a
        // listener on :1 turned this test red with "Connection reset by
        // peer" instead of a connect refusal). See ear/src/testnet.rs.
        let a = build(&crate::testnet::closed_loopback_url()).unwrap();
        let event = json!({"handle": "vip", "text": "ping @test-session"});
        let frame = "room line from vip: ping @test-session";
        a.deliver_to("ses_test_session", &event, frame, &dead).await;

        let dlq = std::fs::read_to_string(&dead)
            .expect("dead.jsonl must exist — the wake was not dropped quietly");
        assert!(dlq.contains("opencode-serve"), "adapter name in: {dlq}");
        assert!(dlq.contains("connect"), "connect failure reason in: {dlq}");
        assert!(
            dlq.contains("ping @test-session"),
            "the payload preserved: {dlq}"
        );
        std::fs::remove_dir_all(&d).ok();
    }

    // -- the session-seat surface (docs/14) against a stub serve ----------

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// One canned HTTP response per connection, recording the request line of
    /// each. The stub is the oracle for both wire questions: which path was
    /// called, and whether an unrequested call happened at all.
    async fn stub_serve(
        responses: Vec<&'static str>,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("stub bind");
        let addr = listener.local_addr().expect("stub local addr");
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            for resp in responses {
                let (mut sock, _) = match listener.accept().await {
                    Ok(v) => v,
                    Err(_) => return,
                };
                let mut buf = vec![0u8; 16384];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                if let Some(line) = req.lines().next() {
                    log.lock().unwrap().push(line.to_string());
                }
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://127.0.0.1:{}", addr.port()), seen)
    }

    /// A dead-letter path unique per test, with its directory removed at the end.
    fn dlq_path(name: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        let d = std::env::temp_dir().join(format!("ear-test-{}-{}", name, std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let dead = d.join("dead.jsonl");
        (d, dead)
    }

    fn adapter_at(base: &str) -> OpencodeServe {
        OpencodeServe {
            base: validate_base_url(base).unwrap(),
            password: "test-pw".to_string(),
            client: build_http_client().unwrap(),
            allow_session_spawn: false,
            wire: OnceCell::new(),
        }
    }

    fn adapter_at_with_spawn(base: &str, allow: bool) -> OpencodeServe {
        OpencodeServe {
            base: validate_base_url(base).unwrap(),
            password: "test-pw".to_string(),
            client: build_http_client().unwrap(),
            allow_session_spawn: allow,
            wire: OnceCell::new(),
        }
    }

    #[tokio::test]
    async fn attest_parses_the_v2_wrapped_shape() {
        // the live v2 shape: {"data": [session, ...]}
        let (base, seen) = stub_serve(vec![concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "{\"data\":[{\"id\":\"ses_a\",\"title\":\"t\",\"time\":{\"updated\":1712345678000}}]}"
        )])
        .await;
        let sessions = adapter_at(&base)
            .attest()
            .await
            .expect("attest must succeed");
        assert_eq!(sessions.len(), 1, "sessions: {sessions:?}");
        assert_eq!(sessions[0].id, "ses_a");
        assert_eq!(sessions[0].last_activity_ms, Some(1712345678000));
        assert_eq!(
            seen.lock().unwrap()[0],
            "GET /api/session?limit=500 HTTP/1.1",
            "attest is a read of the session list with explicit limit"
        );
    }

    #[tokio::test]
    async fn attest_parses_the_v1_bare_shape() {
        // the live v1 shape: a bare array, no wrapper — and no activity field
        let (base, _) = stub_serve(vec![concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "[{\"id\":\"ses_b\"}]"
        )])
        .await;
        let sessions = adapter_at(&base)
            .attest()
            .await
            .expect("attest must succeed");
        assert_eq!(sessions.len(), 1, "sessions: {sessions:?}");
        assert_eq!(sessions[0].id, "ses_b");
        assert_eq!(
            sessions[0].last_activity_ms, None,
            "unknown activity stays unknown — never Some(0)"
        );
    }

    #[tokio::test]
    async fn attest_refuses_an_unknown_shape_loud() {
        // an unreadable body must refuse: reading it as "no sessions" would
        // release every seat on the host, silently
        let (base, _) = stub_serve(vec![concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "{\"nope\":1}"
        )])
        .await;
        let err = adapter_at(&base)
            .attest()
            .await
            .expect_err("an unknown shape must refuse");
        assert!(err.contains("unexpected response shape"), "err: {err}");
    }

    #[tokio::test]
    async fn deliver_to_posts_the_prompt_to_exactly_that_session_id() {
        let (base, seen) = stub_serve(vec![concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "{\"data\":{\"id\":\"m1\"}}"
        )])
        .await;
        let (dir, dead) = dlq_path("deliver-to-ok");
        let event = json!({"handle": "vip/ses_x", "text": "ping"});
        adapter_at(&base)
            .deliver_to("ses_x", &event, "room line from vip/ses_x: ping", &dead)
            .await;
        assert_eq!(
            seen.lock().unwrap()[0],
            "POST /api/session/ses_x/prompt HTTP/1.1"
        );
        assert!(!dead.exists(), "a successful delivery must not dead-letter");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn deliver_to_404_dead_letters_and_never_creates_a_session() {
        // docs/14: a wake never manufactures a session. The stub answers the
        // prompt with 404 and would serve a create if one were attempted —
        // exactly one request must be seen, and it must be the prompt.
        let (base, seen) = stub_serve(vec![concat!(
            "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "{\"error\":\"no such session\"}"
        )])
        .await;
        let (dir, dead) = dlq_path("deliver-to-404");
        let event = json!({"handle": "vip/ses_gone", "text": "ping"});
        adapter_at(&base)
            .deliver_to(
                "ses_gone",
                &event,
                "room line from vip/ses_gone: ping",
                &dead,
            )
            .await;
        let dlq = std::fs::read_to_string(&dead)
            .expect("a gone session must dead-letter, never drop quietly");
        assert!(
            dlq.contains("session not found"),
            "the reason is carried: {dlq}"
        );
        assert!(
            dlq.contains("room line from vip/ses_gone: ping"),
            "the payload is preserved: {dlq}"
        );
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(reqs.len(), 1, "no create may be attempted: {reqs:?}");
        assert_eq!(reqs[0], "POST /api/session/ses_gone/prompt HTTP/1.1");
        assert!(
            !reqs.iter().any(|r| r.starts_with("POST /api/session ")),
            "a wake never manufactures a session: {reqs:?}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn probe_session_lands_on_a_live_session_without_a_dead_letter() {
        // the elder-liveness path: one prompt POST, and the serve's 200 is the
        // proof of life. No by-title lookup, no create, no DLQ.
        let (base, seen) = stub_serve(vec![concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "{\"data\":{\"id\":\"m1\"}}"
        )])
        .await;
        let (dir, dead) = dlq_path("probe-ok");
        adapter_at(&base)
            .probe_session("ses_live", "room line from pilot: @vip ping")
            .await
            .expect("a live session must answer Ok");
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(reqs.len(), 1, "one request, no create: {reqs:?}");
        assert_eq!(reqs[0], "POST /api/session/ses_live/prompt HTTP/1.1");
        assert!(
            !dead.exists(),
            "a landed probe is evidence, not a refusal — nothing dead-letters"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn probe_session_404_reports_dead_and_never_dead_letters() {
        // a gone session is a quiet dead-elder skip: the caller's backoff is
        // the record, and one DLQ line per room line would be noise.
        let (base, seen) = stub_serve(vec![concat!(
            "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "{\"error\":\"no such session\"}"
        )])
        .await;
        let (dir, dead) = dlq_path("probe-404");
        let err = adapter_at(&base)
            .probe_session("ses_gone", "room line from pilot: @vip ping")
            .await
            .expect_err("a gone session must report dead");
        assert!(err.contains("session not found"), "err: {err}");
        assert!(
            !dead.exists(),
            "the probe's answer is the record — no dead-letter for a dead elder"
        );
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(reqs.len(), 1, "no create may be attempted: {reqs:?}");
        assert_eq!(reqs[0], "POST /api/session/ses_gone/prompt HTTP/1.1");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn the_by_title_deliver_dead_letters_loud_and_touches_no_session() {
        // the by-title path is retired: a bare deliver() (no session id) has
        // no lawful target on a serve, so it dead-letters with the adapter's
        // name and makes ZERO HTTP calls — it never lists, never resolves a
        // title, never creates a session (docs/14: a wake never manufactures
        // a session).
        let (base, seen) = stub_serve(vec![concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "{\"data\":[{\"id\":\"ses_must_never_be_reached\",\"title\":\"lane-omo\"}]}"
        )])
        .await;
        let (dir, dead) = dlq_path("deliver-no-title");
        let event = json!({"handle": "vip/ses_x", "text": "ping"});
        adapter_at(&base).deliver(&event, "room line from vip: ping", &dead).await;
        let dlq = std::fs::read_to_string(&dead).expect("must dead-letter");
        assert!(dlq.contains("opencode-serve"), "dlq: {dlq}");
        assert!(dlq.contains("cannot deliver to a title"), "dlq: {dlq}");
        assert!(dlq.contains("room line from vip: ping"), "payload kept: {dlq}");
        assert!(
            seen.lock().unwrap().is_empty(),
            "no by-title resolve, no create: {:?}",
            seen.lock().unwrap()
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn validate_base_url_rejects_empty_and_invalid_ports() {
        assert!(validate_base_url("").is_err());
        assert!(validate_base_url("http://127.0.0.1:notaport").is_err());
        assert_eq!(
            validate_base_url("http://127.0.0.1:4096/").unwrap(),
            "http://127.0.0.1:4096"
        );
    }

    #[test]
    fn allow_session_spawn_env_parser_defaults_off() {
        use crate::adapters::parse_allow_session_spawn;
        assert!(!parse_allow_session_spawn(None));
        assert!(!parse_allow_session_spawn(Some("")));
        assert!(!parse_allow_session_spawn(Some("0")));
        assert!(!parse_allow_session_spawn(Some("false")));
        assert!(!parse_allow_session_spawn(Some("no")));
        assert!(parse_allow_session_spawn(Some("1")));
        assert!(parse_allow_session_spawn(Some("true")));
        assert!(parse_allow_session_spawn(Some("TRUE")));
        assert!(parse_allow_session_spawn(Some(" yes ")));
    }

    #[tokio::test]
    async fn spawn_and_deliver_is_hard_blocked_by_default_without_opt_in() {
        let (base, seen) = stub_serve(vec![concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "{\"data\":{\"id\":\"ses_must_never_be_created\"}}"
        )])
        .await;
        let (dir, dead) = dlq_path("spawn-blocked-default");
        let err = adapter_at(&base)
            .spawn_and_deliver("chorux:home:worker", "room line from lead: @worker wake", &dead)
            .await
            .expect_err("spawn_and_deliver must refuse by default");
        assert!(
            err.contains("CHORUX_EAR_ALLOW_SESSION_SPAWN"),
            "refusal must name opt-in env var: {err}"
        );
        let reqs = seen.lock().unwrap().clone();
        assert!(
            reqs.is_empty(),
            "zero HTTP requests (no POST /api/session) when hard-blocked: {reqs:?}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn deliver_to_a_gone_session_dead_letters_and_never_creates() {
        // the session-seat path: a session the serve no longer has is a
        // dead-letter (loud, exact payload), and — unlike the retired
        // by-title path — it never lists to resolve and never POSTs /session,
        // even when spawn-on-wake is explicitly opted in.
        let (base, seen) = stub_serve(vec![
            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "{\"data\":{\"id\":\"ses_must_never_be_created\"}}"
            ),
        ])
        .await;
        let (dir, dead) = dlq_path("deliver-to-gone");
        let event = json!({"handle": "vip", "text": "ping"});
        adapter_at_with_spawn(&base, true)
            .deliver_to("ses_gone", &event, "room line from vip: ping", &dead)
            .await;
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(
            reqs,
            vec!["POST /api/session/ses_gone/prompt HTTP/1.1"],
            "one prompt attempt, no list, no create: {reqs:?}"
        );
        let dlq = std::fs::read_to_string(&dead).expect("refusal must dead-letter loudly");
        assert!(
            dlq.contains("room line from vip: ping"),
            "the payload is preserved: {dlq}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn autodetects_opencode_v1_on_html_and_uses_prompt_async_204() {
        // OpenCode v1 serve: GET /api/session returns SPA HTML,
        // GET /session returns bare JSON array, POST /session/<id>/prompt_async returns 204.
        let (base, seen) = stub_serve(vec![
            "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\n\r\n<!doctype html><html></html>",
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "[{\"id\":\"ses_v1_agent\",\"title\":\"agent-room\"}]"
            ),
            "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n",
            // Subsequent attest uses cached V1 directly (zero /api/session probe!)
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "[{\"id\":\"ses_v1_agent\",\"title\":\"agent-room\"}]"
            ),
        ])
        .await;
        let (dir, dead) = dlq_path("v1-autodetect");
        let adapter = adapter_at(&base);
        // the v2 probe (HTML → v1 fallback) is driven by attest, not delivery
        let first = adapter.attest().await.expect("first attest autodetects v1");
        assert_eq!(adapter.wire.get(), Some(&WireApi::V1), "wire must be cached as V1");
        assert_eq!(first.len(), 1);
        let event = json!({"handle": "lead", "text": "@agent hello"});
        adapter
            .deliver_to("ses_v1_agent", &event, "room line from lead: @agent hello", &dead)
            .await;
        assert!(!dead.exists(), "v1 deliver must succeed cleanly");

        let sessions = adapter.attest().await.expect("cached v1 attest must succeed");
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].id, "ses_v1_agent");

        let reqs = seen.lock().unwrap().clone();
        assert_eq!(
            reqs,
            vec![
                "GET /api/session?limit=500 HTTP/1.1",
                "GET /session HTTP/1.1",
                "POST /session/ses_v1_agent/prompt_async HTTP/1.1",
                "GET /session HTTP/1.1",
            ],
            "v1 autodetect sequence: {reqs:?}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn autodetects_opencode_v1_on_404_and_refuses_a_gone_session_without_creating() {
        // frames: the closed v2 probe, the v1 list, the gone-session prompt
        let (base, seen) = stub_serve(vec![
            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n[]",
            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ])
        .await;
        let (dir, dead) = dlq_path("v1-create-blocked");
        let adapter = adapter_at(&base);
        adapter
            .attest()
            .await
            .expect("a 404 v2 probe falls back to the v1 list");
        assert_eq!(adapter.wire.get(), Some(&WireApi::V1));
        let event = json!({"handle": "lead", "text": "@agent hello"});
        adapter
            .deliver_to("ses_gone_v1", &event, "room line from lead: @agent hello", &dead)
            .await;
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(
            reqs,
            vec![
                "GET /api/session?limit=500 HTTP/1.1",
                "GET /session HTTP/1.1",
                "POST /session/ses_gone_v1/prompt_async HTTP/1.1",
            ],
            "v1 delivery posts to the session id and never creates: {reqs:?}"
        );
        let dlq = std::fs::read_to_string(&dead).expect("must dead-letter refusal loud");
        assert!(
            dlq.contains("session not found"),
            "the serve's own refusal is the reason: {dlq}"
        );
        assert!(
            dlq.contains("room line from lead: @agent hello"),
            "the payload is preserved: {dlq}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn consult_recovers_live_session_beyond_attest_pagination_window() {
        // Simulates a busy pod where GET /api/session?limit=500 omits an older
        // live session, but direct O(1) GET /api/session/<id> returns 200 OK
        // (and 404 for a genuinely gone session).
        let (base, seen) = stub_serve(vec![
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "{\"data\":[{\"id\":\"ses_newest_1\"}]}"
            ),
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "{\"data\":{\"id\":\"ses_older_than_500\"}}"
            ),
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "{\"data\":[{\"id\":\"ses_newest_1\"}]}"
            ),
            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        ])
        .await;
        let adapter = adapter_at(&base);
        let live = crate::liveness::consult(&adapter, "ses_older_than_500").await;
        assert_eq!(live, crate::liveness::Liveness::Live);

        let gone = crate::liveness::consult(&adapter, "ses_really_gone").await;
        assert!(matches!(gone, crate::liveness::Liveness::Absent { .. }), "got: {gone:?}");

        let reqs = seen.lock().unwrap().clone();
        assert_eq!(
            reqs,
            vec![
                "GET /api/session?limit=500 HTTP/1.1",
                "GET /api/session/ses_older_than_500 HTTP/1.1",
                "GET /api/session?limit=500 HTTP/1.1",
                "GET /api/session/ses_really_gone HTTP/1.1",
            ],
            "direct session lookup fallback sequence: {reqs:?}"
        );
    }

    #[tokio::test]
    async fn spawn_and_deliver_creates_session_and_posts_prompt_when_opted_in() {
        let (base, seen) = stub_serve(vec![
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "{\"data\":{\"id\":\"ses_spawned_1\"}}"
            ),
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "{\"data\":{\"id\":\"m1\"}}"
            ),
        ])
        .await;
        let (dir, dead) = dlq_path("spawn-deliver-ok");
        let sid = adapter_at_with_spawn(&base, true)
            .spawn_and_deliver("chorux:home:worker", "room line from lead: @worker wake", &dead)
            .await
            .expect("spawn_and_deliver must create and prompt when explicitly opted in");
        assert_eq!(sid, "ses_spawned_1");
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(reqs.len(), 2, "create then prompt: {reqs:?}");
        assert_eq!(reqs[0], "POST /api/session HTTP/1.1");
        assert_eq!(reqs[1], "POST /api/session/ses_spawned_1/prompt HTTP/1.1");
        assert!(!dead.exists(), "successful spawn_and_deliver must not dead-letter");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn attest_against_a_chunked_serving_harness() {
        // the end-to-end form of the live defect: the harness answers the
        // attest GET with Transfer-Encoding: chunked — the seat must stand
        let json = r#"{"data":[{"id":"ses_live","title":"lane"}]}"#;
        let full = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
            json.len(),
            json
        );
        // stub_serve takes &'static str — the built response lives for the test
        let full: &'static str = Box::leak(full.into_boxed_str());
        let (base, seen) = stub_serve(vec![full]).await;
        let sessions = adapter_at(&base)
            .attest()
            .await
            .expect("a chunked-served harness must attest");
        assert_eq!(sessions.len(), 1, "sessions: {sessions:?}");
        assert_eq!(sessions[0].id, "ses_live");
        assert_eq!(
            seen.lock().unwrap()[0],
            "GET /api/session?limit=500 HTTP/1.1",
            "attest is a read of the session list with explicit limit"
        );
    }

    // -- v2 multi-role harness pods: the wake id and the pod-role surfaces --

    /// Like [`stub_serve`], but records the FULL request — request line,
    /// headers, and body — the oracle for wire-BODY questions (which JSON
    /// fields a prompt actually carried).
    async fn stub_serve_full(
        responses: Vec<&'static str>,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("stub bind");
        let addr = listener.local_addr().expect("stub local addr");
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            for resp in responses {
                let (mut sock, _) = match listener.accept().await {
                    Ok(v) => v,
                    Err(_) => return,
                };
                let mut buf = vec![0u8; 16384];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                log.lock().unwrap().push(req);
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://127.0.0.1:{}", addr.port()), seen)
    }

    /// The request line and the parsed JSON body of one full recorded request.
    fn request_line_and_body(recorded: &str) -> (&str, Value) {
        let (head, body) = recorded
            .split_once("\r\n\r\n")
            .expect("a recorded request carries headers and a body");
        let line = head.lines().next().expect("a request line");
        let sent: Value = serde_json::from_str(body).expect("the request body is JSON");
        (line, sent)
    }

    /// A canned 200 JSON response for [`stub_serve`], leaked to `&'static str`
    /// (the stub takes `&'static str`; the built response lives for the test).
    fn ok_json(body: String) -> &'static str {
        Box::leak(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{body}"
            )
            .into_boxed_str(),
        )
    }

    #[test]
    fn wake_id_is_stable_for_retries_and_distinct_across_roles() {
        // the idempotence law: OpenCode v2 folds a duplicate id on the same
        // session into one retry, so the id must be a pure function of
        // (session_id, text) — and the same broadcast waking two roles
        // (different sessions) must never collide on it
        let frame = "room line from lead: @all morning sync";
        let first = wake_id("ses_admin", frame);
        assert_eq!(
            wake_id("ses_admin", frame),
            first,
            "a retry of the same (session, text) reuses the id"
        );
        assert_ne!(
            wake_id("ses_accountant", frame),
            first,
            "the same text waking a second role is a different id"
        );
        assert_ne!(
            wake_id("ses_admin", "room line from lead: @all evening sync"),
            first,
            "a different text on the same session is a different id"
        );
        // the pair is hashed with a separator: ("ab","c") ≠ ("a","bc")
        assert_ne!(wake_id("ab", "c"), wake_id("a", "bc"));
        assert!(first.starts_with("msg_"), "shape: {first}");
        assert_eq!(
            first.len(),
            "msg_".len() + 24,
            "the key is the msg_ prefix (the serve's OpenAPI pins ^msg_) + 24 hex chars: {first}"
        );
    }

    #[tokio::test]
    async fn v2_prompt_carries_text_delivery_steer_and_the_deterministic_id() {
        // the v2 wire: POST /api/session/<id>/prompt with the steer delivery
        // and the idempotent wake id — never the v1 parts body
        let (base, seen) = stub_serve_full(vec![concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "{\"data\":{\"id\":\"m1\"}}"
        )])
        .await;
        let frame = "room line from lead: @admin reconcile the ledger";
        adapter_at(&base)
            .post_prompt("ses_admin", frame)
            .await
            .expect("the v2 prompt must land");
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(reqs.len(), 1, "one request: {reqs:?}");
        let (line, sent) = request_line_and_body(&reqs[0]);
        assert_eq!(line, "POST /api/session/ses_admin/prompt HTTP/1.1");
        assert_eq!(sent["text"], json!(frame), "the frame rides the text field");
        assert_eq!(sent["delivery"], "steer", "the delivery mode is steer");
        assert_eq!(
            sent["id"],
            json!(wake_id("ses_admin", frame)),
            "the id is the deterministic wake key — retries fold, not double-inject"
        );
        assert!(
            sent.get("parts").is_none(),
            "a v2 prompt never carries the v1 parts shape: {sent}"
        );
    }

    #[tokio::test]
    async fn v1_prompt_keeps_the_legacy_parts_body_untouched() {
        // the v1 wire is frozen: prompt_async with parts only — the v2
        // delivery/id fields must never leak onto it
        let (base, seen) =
            stub_serve_full(vec!["HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"])
                .await;
        let adapter = OpencodeServe {
            base: validate_base_url(&base).unwrap(),
            password: "test-pw".to_string(),
            client: build_http_client().unwrap(),
            allow_session_spawn: false,
            wire: OnceCell::const_new_with(WireApi::V1),
        };
        let frame = "room line from lead: @agent hello";
        adapter
            .post_prompt("ses_v1_agent", frame)
            .await
            .expect("the v1 prompt must land");
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(reqs.len(), 1, "one request: {reqs:?}");
        let (line, sent) = request_line_and_body(&reqs[0]);
        assert_eq!(line, "POST /session/ses_v1_agent/prompt_async HTTP/1.1");
        assert_eq!(
            sent["parts"],
            json!([{ "type": "text", "text": frame }]),
            "the v1 body is parts-only, exactly as it always was"
        );
        for v2_field in ["text", "delivery", "id"] {
            assert!(
                sent.get(v2_field).is_none(),
                "v1 must never receive the v2 field '{v2_field}': {sent}"
            );
        }
    }

    #[test]
    fn parse_inspected_sessions_reads_agent_and_metadata_from_the_v2_items() {
        let body = "{\"data\":[
            {\"id\":\"ses_admin\",\"title\":\"admin seat\",\"agent\":\"lead\",\"metadata\":{\"scope\":\"chorux:home\"}},
            {\"id\":\"ses_scratch\"},
            {\"title\":\"no id — skipped, the same law as the session list\"}
        ]}";
        let roles = parse_inspected_sessions(body).expect("the v2 shape must parse");
        assert_eq!(roles.len(), 2, "an item without an id is skipped: {roles:?}");
        assert_eq!(roles[0].id, "ses_admin");
        assert_eq!(roles[0].title.as_deref(), Some("admin seat"));
        assert_eq!(roles[0].agent.as_deref(), Some("lead"));
        assert_eq!(roles[0].metadata, Some(json!({"scope": "chorux:home"})));
        assert_eq!(roles[1].id, "ses_scratch");
        assert_eq!(
            roles[1].agent, None,
            "a session without a role fact stays None, never guessed"
        );
        assert_eq!(roles[1].metadata, None);
    }

    #[test]
    fn parse_inspected_sessions_accepts_the_v1_bare_array_and_refuses_unknowns() {
        let roles = parse_inspected_sessions("[{\"id\":\"ses_b\"}]")
            .expect("the bare array must parse");
        assert_eq!(roles.len(), 1);
        assert_eq!(roles[0].id, "ses_b");
        assert_eq!(roles[0].agent, None, "v1 items carry no agent field");

        let err =
            parse_inspected_sessions("{\"nope\":1}").expect_err("an unknown shape must refuse");
        assert!(err.contains("unexpected response shape"), "err: {err}");
    }

    #[tokio::test]
    async fn v2_pod_surfaces_read_roles_and_the_agent_catalogue() {
        // the multi-role pod view end to end: the session list settles wire
        // detection AND carries the role facts; the catalogue answers in all
        // three live shapes (data wrapper, agents wrapper, bare array)
        let session_list = concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "{\"data\":[{\"id\":\"ses_admin\",\"title\":\"admin seat\",\"agent\":\"lead\",\"metadata\":{\"scope\":\"chorux:home\"}}]}"
        );
        let agents_json = concat!(
            "[{\"name\":\"build\",\"description\":\"writes the code\",\"mode\":\"primary\",\"model\":\"anthropic/claude-sonnet-4\"},",
            "{\"name\":\"plan\",\"description\":\"plans the work\",\"mode\":\"subtasks\"}]"
        );
        let (base, seen) = stub_serve(vec![
            session_list,
            ok_json(format!("{{\"data\":{agents_json}}}")),
            ok_json(format!("{{\"agents\":{agents_json}}}")),
            ok_json(agents_json.to_string()),
        ])
        .await;
        let adapter = adapter_at(&base);

        // the pod view: sessions with their role facts
        let roles = adapter
            .inspect_sessions()
            .await
            .expect("the v2 session list must parse with roles");
        assert_eq!(roles.len(), 1, "roles: {roles:?}");
        assert_eq!(roles[0].id, "ses_admin");
        assert_eq!(roles[0].agent.as_deref(), Some("lead"));
        assert_eq!(roles[0].metadata, Some(json!({"scope": "chorux:home"})));

        // the catalogue: all three live response shapes parse identically
        for shape in ["data", "agents", "bare"] {
            let agents = adapter
                .list_agents()
                .await
                .unwrap_or_else(|e| panic!("shape '{shape}' must parse: {e}"));
            assert_eq!(agents.len(), 2, "shape '{shape}': {agents:?}");
            assert_eq!(agents[0].name, "build");
            assert_eq!(agents[0].description.as_deref(), Some("writes the code"));
            assert_eq!(agents[0].mode.as_deref(), Some("primary"));
            assert_eq!(
                agents[0].model.as_deref(),
                Some("anthropic/claude-sonnet-4")
            );
            assert_eq!(agents[1].name, "plan");
            assert_eq!(
                agents[1].model, None,
                "an agent without a model stays unknown — never guessed"
            );
        }

        let reqs = seen.lock().unwrap().clone();
        assert_eq!(
            reqs,
            vec![
                "GET /api/session?limit=500 HTTP/1.1",
                "GET /api/agent HTTP/1.1",
                "GET /api/agent HTTP/1.1",
                "GET /api/agent HTTP/1.1",
            ],
            "one session-list GET (settling wire detection), then one catalogue GET per shape: {reqs:?}"
        );
    }

    #[tokio::test]
    async fn list_agents_refuses_by_name_on_a_v1_serve() {
        // /api/agent is v2-only: the wire settles through the session list
        // (HTML on /api/session → bare array on /session), and the refusal
        // names the v2-only law — never a misleading "session not found"
        let v1_list = concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            "[{\"id\":\"ses_v1_agent\"}]"
        );
        let (base, seen) = stub_serve(vec![
            "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\n\r\n<!doctype html>",
            v1_list,
            v1_list,
        ])
        .await;
        let adapter = adapter_at(&base);

        // wire still Unknown here: list_agents settles detection itself,
        // finds the v1 wire, and refuses by name
        let err = adapter
            .list_agents()
            .await
            .expect_err("a v1 serve must refuse the v2-only catalogue");
        assert!(err.contains("v2-only"), "err: {err}");
        assert_eq!(adapter.wire.get(), Some(&WireApi::V1), "detection settled as v1");

        // the role view still reads the v1 list — agent/metadata stay None
        let roles = adapter
            .inspect_sessions()
            .await
            .expect("the v1 bare array must still parse for the role view");
        assert_eq!(roles.len(), 1, "roles: {roles:?}");
        assert_eq!(roles[0].agent, None, "v1 items carry no agent field");

        let reqs = seen.lock().unwrap().clone();
        assert_eq!(
            reqs,
            vec![
                "GET /api/session?limit=500 HTTP/1.1",
                "GET /session HTTP/1.1",
                "GET /session HTTP/1.1",
            ],
            "detection, then the v1 role list — /api/agent is never probed: {reqs:?}"
        );
    }
}
