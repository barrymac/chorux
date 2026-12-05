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

use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{dead_letter, AttestedSession, HarnessAdapter};

// ---------------------------------------------------------------------------
// dependencies: we need an HTTP client that works in a static musl binary.
// `reqwest` with default features pulls tokio + hyper + rustls — too heavy.
// For one simple POST call, a hand-rolled minimal HTTP client over
// `tokio::net::TcpStream` keeps the binary lean and the deps list short.
// The opencode serve is always on localhost, so TLS is never needed.
// ---------------------------------------------------------------------------

use std::sync::atomic::{AtomicU8, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const CONNECT_TIMEOUT_SECS: u64 = 5;
const IO_TIMEOUT_SECS: u64 = 30;

/// Detected OpenCode serve wire generation (cached per adapter instance).
/// - `Unknown`: tries v2 (`/api/session`) first, caches `V1` on 404/non-JSON
///   fallback to `/session`.
/// - `V2`: `GET/POST /api/session`, `POST /api/session/<id>/prompt` (`{"text"}`).
/// - `V1`: `GET/POST /session`, `POST /session/<id>/prompt_async` (`{"parts":[{"type":"text","text"}]}`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum WireApi {
    Unknown = 0,
    V1 = 1,
    V2 = 2,
}

impl WireApi {
    fn from_u8(v: u8) -> Self {
        match v {
            1 => WireApi::V1,
            2 => WireApi::V2,
            _ => WireApi::Unknown,
        }
    }
}

pub struct OpencodeServe {
    /// The serve's base URL (e.g. "http://127.0.0.1:4096")
    base: String,
    /// The serve password, read from the standard env at build time
    /// (never stored, never logged, never self-seeded)
    password: String,
    /// Session creation (`POST /api/session` or `POST /session`) is
    /// HARD-BLOCKED by default unless explicitly enabled via
    /// `CHORUX_EAR_ALLOW_SESSION_SPAWN=1`.
    allow_session_spawn: bool,
    /// Cached OpenCode v2 vs v1 wire API mode.
    wire: AtomicU8,
}

/// Build from the adapter arg string: `opencode-serve:<base-url>`
///
/// The spec is exactly one fact: the serve's base URL, arriving per harness on
/// the ear's own command line (the seats file that once carried it is retired
/// — docs/14). Delivery is by session id, so there is no title part: a spec
/// carrying one is refused loud rather than silently read as a title that no
/// code path would ever use.
/// The password is always read from OPENCODE_SERVER_PASSWORD env (the
/// standard EE mechanism — the adapter never holds a password in config).
pub fn build(arg: &str) -> Result<Box<dyn HarnessAdapter>, String> {
    if arg.contains('|') {
        return Err(format!(
            "adapter 'opencode-serve': expected '<base-url>' — the by-title \
             '<base-url>|<session-title>' shape is retired (delivery is by session id, \
             docs/14); got '{}'",
            arg
        ));
    }
    let base = arg.trim().to_string();
    if base.is_empty() {
        return Err("adapter 'opencode-serve': empty base URL".into());
    }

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
        allow_session_spawn: super::session_spawn_enabled(),
        wire: AtomicU8::new(WireApi::Unknown as u8),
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
    fn wire_api(&self) -> WireApi {
        WireApi::from_u8(self.wire.load(Ordering::Acquire))
    }

    fn set_wire_api(&self, api: WireApi) {
        self.wire.store(api as u8, Ordering::Release);
    }

    /// Direct O(1) lookup for ONE session id (`GET /api/session/<id>` on v2,
    /// `GET /session/<id>` on v1). Prevents busy pods with >500 sessions from
    /// false-negative `WAKE HELD` when the list window omits an older live seat.
    async fn session_exists_inner(&self, session_id: &str) -> Result<bool, String> {
        let (host, port, base_path) = self.parse_url()?;
        let path = if self.wire_api() == WireApi::V1 {
            format!("{}/session/{}", base_path, session_id)
        } else {
            format!("{}/api/session/{}", base_path, session_id)
        };
        match self
            .http_request(&host, port, &format!("GET {} HTTP/1.1", path))
            .await
        {
            Ok(_) => Ok(true),
            Err(e) if e.contains("session not found") => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Fetch the raw session list JSON, auto-detecting OpenCode v2
    /// (`GET /api/session?limit=500`) vs OpenCode v1 (`GET /session`) once and
    /// caching the detected generation on this adapter instance.
    /// OpenCode v2 defaults to `limit=50` when omitted, truncating active seats
    /// on busy worker pods.
    async fn fetch_session_list_raw(&self) -> Result<String, String> {
        let (host, port, base_path) = self.parse_url()?;
        if self.wire_api() == WireApi::V1 {
            return self
                .http_request(&host, port, &format!("GET {}/session HTTP/1.1", base_path))
                .await;
        }
        let v2_path = format!("{}/api/session?limit=500", base_path);
        match self
            .http_request(&host, port, &format!("GET {} HTTP/1.1", v2_path))
            .await
        {
            Ok(body) => {
                // OpenCode v1 serves SPA HTML (<!doctype html>) on unknown
                // /api/* paths; fall back to v1 GET /session only when the
                // body is clearly not a valid session-list JSON payload.
                if parse_session_list(&body).is_ok() {
                    self.set_wire_api(WireApi::V2);
                    return Ok(body);
                }
                if self.wire_api() == WireApi::V2 {
                    return Ok(body);
                }
                match self
                    .http_request(&host, port, &format!("GET {}/session HTTP/1.1", base_path))
                    .await
                {
                    Ok(v1_body) if parse_session_list(&v1_body).is_ok() => {
                        self.set_wire_api(WireApi::V1);
                        Ok(v1_body)
                    }
                    _ => Ok(body),
                }
            }
            Err(v2_err) => {
                if self.wire_api() == WireApi::V2 || !v2_err.contains("session not found") {
                    return Err(v2_err);
                }
                let v1_body = self
                    .http_request(&host, port, &format!("GET {}/session HTTP/1.1", base_path))
                    .await
                    .map_err(|_| v2_err)?;
                if parse_session_list(&v1_body).is_ok() {
                    self.set_wire_api(WireApi::V1);
                }
                Ok(v1_body)
            }
        }
    }

    /// GET /api/session (v2) or GET /session (v1) → the harness's live
    /// sessions (docs/14: attest). An unknown shape refuses: reading it as
    /// "no sessions" would silently release every seat on the host.
    async fn attest_inner(&self) -> Result<Vec<AttestedSession>, String> {
        let body = self.fetch_session_list_raw().await?;
        parse_session_list(&body)
    }

    /// POST /api/session (v2) or POST /session (v1) — create a session with the title.
    ///
    /// Hard-blocked by default unless `CHORUX_EAR_ALLOW_SESSION_SPAWN=1` was
    /// explicitly set in the environment: waking existing live seats is always
    /// permitted, but creating new LLM sessions on wake is refused by default.
    async fn create_session(&self, title: &str) -> Result<String, String> {
        if !self.allow_session_spawn {
            return Err(format!(
                "session creation on wake is hard-blocked by default (set {}=1 to opt in)",
                super::ALLOW_SESSION_SPAWN_ENV
            ));
        }
        let (host, port, base_path) = self.parse_url()?;
        let (path, create_body) = if self.wire_api() == WireApi::V1 {
            (
                format!("{}/session", base_path),
                serde_json::json!({
                    "title": title,
                }),
            )
        } else {
            (
                format!("{}/api/session", base_path),
                serde_json::json!({
                    "title": title,
                    "parentID": null,
                }),
            )
        };
        let body = self
            .http_request_with_body(
                &host,
                port,
                &format!("POST {} HTTP/1.1", path),
                &create_body.to_string(),
            )
            .await?;
        let resp: Value = serde_json::from_str(&body)
            .map_err(|e| format!("create: bad JSON from serve: {}", e))?;
        // v2 wraps: {"data": {"id": ...}}; v1 is bare: {"id": ...}
        let session = resp.get("data").unwrap_or(&resp);
        session
            .get("id")
            .and_then(|i| i.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| format!("create: no session id in response: {}", body))
    }

    /// POST /api/session/<id>/prompt (v2: `{"text", "delivery": "steer",
    /// "id"}`) or POST /session/<id>/prompt_async (v1: `{"parts": [{"type":
    /// "text", "text": ...}]}`) — inject the text as an async turn. The v2
    /// `id` is the deterministic wake key ([`wake_id`]): OpenCode v2 folds a
    /// duplicate `id` on the same session into one idempotent retry, so an
    /// ear re-delivery never double-injects the same room line — while the
    /// same broadcast waking two roles (different sessions) always carries
    /// distinct ids. The v1 body stays exactly as it was: v1 knows no
    /// `delivery`/`id` fields and must never receive them.
    async fn post_prompt(&self, session_id: &str, text: &str) -> Result<(), String> {
        let (host, port, base_path) = self.parse_url()?;
        let (path, prompt_body) = if self.wire_api() == WireApi::V1 {
            (
                format!("{}/session/{}/prompt_async", base_path, session_id),
                serde_json::json!({
                    "parts": [{ "type": "text", "text": text }],
                }),
            )
        } else {
            (
                format!("{}/api/session/{}/prompt", base_path, session_id),
                serde_json::json!({
                    "text": text,
                    "delivery": "steer",
                    "id": wake_id(session_id, text),
                }),
            )
        };
        let body = self
            .http_request_with_body(
                &host,
                port,
                &format!("POST {} HTTP/1.1", path),
                &prompt_body.to_string(),
            )
            .await?;
        // a successful prompt returns 200, 202, or 204 (v1 prompt_async)
        // if we got here without an HTTP error, the prompt landed
        let _ = body; // the response body is the new message (or empty 204), we don't need it
        Ok(())
    }

    /// Parse the base URL into (host, port, base_path)
    fn parse_url(&self) -> Result<(String, u16, String), String> {
        // strip http://
        let stripped = self
            .base
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        // split host:port from path
        let (hostport, path) = match stripped.find('/') {
            Some(i) => (&stripped[..i], &stripped[i..]),
            None => (stripped, ""),
        };
        // split host from port
        let (host, port) = match hostport.rfind(':') {
            Some(i) => (
                &hostport[..i],
                hostport[i + 1..].parse::<u16>().unwrap_or(4096),
            ),
            None => (hostport, 4096),
        };
        if host.is_empty() {
            return Err(format!("opencode-serve: bad base URL '{}'", self.base));
        }
        // base_path should be empty or start with /
        let base_path = if path.is_empty() {
            String::new()
        } else {
            path.to_string()
        };
        Ok((host.to_string(), port, base_path))
    }

    /// Minimal HTTP request over TCP (no external HTTP client dependency —
    /// the serve is always localhost, so TLS is never needed)
    async fn http_request(
        &self,
        host: &str,
        port: u16,
        request_line: &str,
    ) -> Result<String, String> {
        self.http_request_with_body(host, port, request_line, "")
            .await
    }

    async fn http_request_with_body(
        &self,
        host: &str,
        port: u16,
        request_line: &str,
        body: &str,
    ) -> Result<String, String> {
        let addr = format!("{}:{}", host, port);
        let mut stream = tokio::time::timeout(
            std::time::Duration::from_secs(CONNECT_TIMEOUT_SECS),
            TcpStream::connect(&addr),
        )
        .await
        .map_err(|_| format!("connect timeout to {}", addr))?
        .map_err(|e| format!("connect to {}: {}", addr, e))?;

        // build the HTTP request with basic auth
        let auth = base64_encode(&format!("opencode:{}", self.password));
        let content_len = body.len();
        let request = if body.is_empty() {
            // GET (no body): bare request, no Content-Type/Content-Length
            // (some HTTP servers — notably Bun — reject body headers on
            // bodyless requests with 400 Bad Request, measured live)
            format!(
                "{}\r\nHost: {}\r\nAuthorization: Basic {}\r\nConnection: close\r\n\r\n",
                request_line, host, auth
            )
        } else {
            // POST (with JSON body): full headers
            format!(
                "{}\r\nHost: {}\r\nAuthorization: Basic {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                request_line, host, auth, content_len, body
            )
        };

        // write
        stream
            .write_all(request.as_bytes())
            .await
            .map_err(|e| format!("write: {}", e))?;

        // read (with timeout)
        let mut response = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            let n = tokio::time::timeout(
                std::time::Duration::from_secs(IO_TIMEOUT_SECS),
                stream.read(&mut buf),
            )
            .await
            .map_err(|_| "read timeout".to_string())?
            .map_err(|e| format!("read: {}", e))?;
            if n == 0 {
                break;
            }
            response.extend_from_slice(&buf[..n]);
        }

        // headers split, status law, chunked decode — one tested place
        extract_body(&response)
    }
}

// ---------------------------------------------------------------------------
// the pod-role surfaces (multi-agent → harness pod → scope): the role view
// of the session list and the pod's role catalogue. Diagnostic surface for
// the pod-role seat wiring that lands downwind of this change's file scope;
// the tests below pin it (the same pattern `kind()` carries in mod.rs).
// ---------------------------------------------------------------------------

#[allow(dead_code)]
impl OpencodeServe {
    /// Test-only construction: the cross-module end-to-end pod tests
    /// (`multi_role_pod_tests`) must hold the CONCRETE type to prove the
    /// pod-role inspection surface — `build()` erases it behind the adapter
    /// trait. Compiled only under `cfg(test)`; production always constructs
    /// through `build` (env auth and all).
    #[cfg(test)]
    pub(crate) fn for_tests(base: &str, password: &str) -> OpencodeServe {
        OpencodeServe {
            base: base.to_string(),
            password: password.to_string(),
            allow_session_spawn: false,
            wire: AtomicU8::new(WireApi::Unknown as u8),
        }
    }

    /// v2 `GET /api/session` items with their role facts: `agent` names the
    /// pod role a session runs as, `metadata` is the session's own JSON
    /// object (e.g. its scope). v1 items carry neither field, so both stay
    /// `None` there — the same list, the richer reading, no trait change
    /// (the shared `AttestedSession` stays exactly as it was).
    pub async fn inspect_sessions(&self) -> Result<Vec<InspectedSession>, String> {
        let body = self.fetch_session_list_raw().await?;
        parse_inspected_sessions(&body)
    }

    /// v2 `GET /api/agent` — the pod's role catalogue, so callers and tests
    /// can verify which roles a harness pod exposes. `/api/agent` is a
    /// v2-only surface: an unknown wire settles through the session list
    /// first (detection is cached per adapter), and a v1 serve then refuses
    /// BY NAME instead of surfacing a misleading "session not found" 404
    /// from the probe itself.
    async fn list_agents(&self) -> Result<Vec<AgentInfo>, String> {
        if self.wire_api() == WireApi::Unknown {
            self.fetch_session_list_raw().await?; // settle detection once
        }
        if self.wire_api() == WireApi::V1 {
            return Err(
                "opencode-serve: GET /api/agent is a v2-only surface — this serve \
                 speaks the v1 wire"
                    .into(),
            );
        }
        let (host, port, base_path) = self.parse_url()?;
        let body = self
            .http_request(
                &host,
                port,
                &format!("GET {}/api/agent HTTP/1.1", base_path),
            )
            .await?;
        parse_agent_list(&body)
    }
}

/// Split a raw HTTP response into its body. The header/body split runs on
/// BYTES — a chunk boundary may split a UTF-8 char, and a lossy String first
/// would corrupt it — the status line is parsed for the error law (never a
/// substring scan of the whole response), and `Transfer-Encoding: chunked`
/// is DECODED: the harness answers chunked on /api/session (measured live),
/// and handing the raw chunk stream to serde was the defect that kept every
/// seat from standing (the hex size parsed as a number, the first hex letter
/// behind it died as "trailing characters") — no attestation, no seats,
/// no wakes, anywhere.
fn extract_body(response: &[u8]) -> Result<String, String> {
    let header_end = find_sub(response, b"\r\n\r\n")
        .ok_or_else(|| format!("no HTTP body in response: {}", preview(response)))?;
    let headers = String::from_utf8_lossy(&response[..header_end]).to_string();
    let body = &response[header_end + 4..];

    let status = status_code(&headers)?;
    if status == 401 || status == 403 {
        return Err("authentication refused — check OPENCODE_SERVER_PASSWORD".into());
    }
    if status == 404 {
        return Err("session not found — the serve may have compacted".into());
    }
    if (500..600).contains(&status) {
        return Err("serve internal error".into());
    }

    let chunked = headers.lines().any(|l| {
        l.split_once(':')
            .map(|(k, v)| {
                k.trim().eq_ignore_ascii_case("transfer-encoding")
                    && v.trim().eq_ignore_ascii_case("chunked")
            })
            .unwrap_or(false)
    });
    let decoded = if chunked {
        decode_chunked(body)?
    } else {
        body.to_vec()
    };
    Ok(String::from_utf8_lossy(&decoded).to_string())
}

/// The status code from the status line — the first line IS the verdict; a
/// body that happens to mention a status string is content, not an error.
fn status_code(headers: &str) -> Result<u16, String> {
    let first = headers.lines().next().unwrap_or("");
    let mut parts = first.split_whitespace();
    if !parts.next().unwrap_or("").starts_with("HTTP/") {
        return Err(format!("not an HTTP response: {}", first));
    }
    parts
        .next()
        .and_then(|c| c.parse().ok())
        .ok_or_else(|| format!("no status code in response line: {}", first))
}

/// RFC 7230 chunked decoding, on bytes: `<hex-size>[;ext]\r\n<data>\r\n` …
/// until a zero size (anything after it is trailers, never body). A
/// truncated or malformed stream refuses loud — a half-read body handed to
/// serde as JSON is the silent-loss class this codebase refuses everywhere.
fn decode_chunked(mut body: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    loop {
        let line_end = find_sub(body, b"\r\n")
            .ok_or_else(|| format!("chunked: unterminated size line: {}", preview(body)))?;
        let size_line = String::from_utf8_lossy(&body[..line_end]).to_string();
        let size = usize::from_str_radix(size_line.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|_| format!("chunked: bad size line '{}'", size_line))?;
        body = &body[line_end + 2..];
        if size == 0 {
            return Ok(out);
        }
        if body.len() < size + 2 || &body[size..size + 2] != b"\r\n" {
            return Err(format!(
                "chunked: truncated or unterminated chunk (want {} bytes, have {})",
                size,
                body.len()
            ));
        }
        out.extend_from_slice(&body[..size]);
        body = &body[size + 2..];
    }
}

fn find_sub(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn preview(bytes: &[u8]) -> String {
    String::from_utf8_lossy(&bytes[..bytes.len().min(200)]).to_string()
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
                &body[..body.len().min(100)]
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
#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq)]
pub struct InspectedSession {
    pub id: String,
    pub title: Option<String>,
    pub agent: Option<String>,
    pub metadata: Option<Value>,
}

/// Parse the session-list body into [`InspectedSession`]s — the same two
/// live shapes as [`parse_session_list`] (v2 `{"data": [...]}` wrapper,
/// v1 bare array), read through the role lens an OpenCode v2 pod reports.
#[allow(dead_code)]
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

/// One pod role from v2 `GET /api/agent`: its name, what it is for, its
/// mode where the serve reports one (`primary` / `all` / `subtasks`), and
/// the model it runs — the facts a pod-role seat is verified against.
///
/// Pinned by the tests; the pod-role seat wiring consumes it downwind
/// (the `kind()` pattern from mod.rs — hence the allow).
#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq)]
struct AgentInfo {
    name: String,
    description: Option<String>,
    mode: Option<String>,
    model: Option<String>,
}

/// Parse the v2 `GET /api/agent` response. Three live shapes are accepted —
/// the `{"data": [...]}` wrapper, an `{"agents": [...]}` wrapper, and a
/// bare array; anything else refuses loud, the same law as the session
/// list. Pinned by the tests; the pod-role seat wiring consumes it downwind.
#[allow(dead_code)]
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

/// Base64 encode (hand-rolled, no dependency — the password is short)
fn base64_encode(input: &str) -> String {
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let bytes = input.as_bytes();
    let mut result = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;
        result.push(CHARSET[(triple >> 18) as usize & 0x3F] as char);
        result.push(CHARSET[(triple >> 12) as usize & 0x3F] as char);
        if chunk.len() > 1 {
            result.push(CHARSET[(triple >> 6) as usize & 0x3F] as char);
        } else {
            result.push('=');
        }
        if chunk.len() > 2 {
            result.push(CHARSET[triple as usize & 0x3F] as char);
        } else {
            result.push('=');
        }
    }
    result
}

// ---------------------------------------------------------------------------
// tests — every test is self-documenting: the name says what law it pins
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // OPENCODE_SERVER_PASSWORD is process-global state: the tests that touch it
    // serialize behind one lock — parallel test threads racing set/remove made
    // aa_build_refuses_missing_password_env flake in CI (measured live,
    // the v0.0.11 release run: "must refuse" while a sibling had just set it)
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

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

    // -- parse_url(): the URL decomposition ----------------------------------

    #[test]
    fn parse_url_simple() {
        let a = OpencodeServe {
            base: "http://127.0.0.1:4096".to_string(),
            password: "x".to_string(),
            allow_session_spawn: false,
            wire: AtomicU8::new(WireApi::Unknown as u8),
        };
        let (host, port, path) = a.parse_url().unwrap();
        assert_eq!(host, "127.0.0.1");
        assert_eq!(port, 4096);
        assert_eq!(path, "");
    }

    #[test]
    fn parse_url_with_path() {
        let a = OpencodeServe {
            base: "http://localhost:8080/api".to_string(),
            password: "x".to_string(),
            allow_session_spawn: false,
            wire: AtomicU8::new(WireApi::Unknown as u8),
        };
        let (host, port, path) = a.parse_url().unwrap();
        assert_eq!(host, "localhost");
        assert_eq!(port, 8080);
        assert_eq!(path, "/api");
    }

    #[test]
    fn parse_url_no_port_defaults() {
        let a = OpencodeServe {
            base: "http://localhost".to_string(),
            password: "x".to_string(),
            allow_session_spawn: false,
            wire: AtomicU8::new(WireApi::Unknown as u8),
        };
        let (_, port, _) = a.parse_url().unwrap();
        assert_eq!(port, 4096, "default port is the opencode serve standard");
    }

    // -- base64_encode(): the auth encoding ----------------------------------

    #[test]
    fn base64_known_vectors() {
        // RFC 4648 test vectors — the standard correctness oracle
        assert_eq!(base64_encode(""), "");
        assert_eq!(base64_encode("f"), "Zg==");
        assert_eq!(base64_encode("fo"), "Zm8=");
        assert_eq!(base64_encode("foo"), "Zm9v");
        assert_eq!(base64_encode("foob"), "Zm9vYg==");
        assert_eq!(base64_encode("fooba"), "Zm9vYmE=");
        assert_eq!(base64_encode("foobar"), "Zm9vYmFy");
    }

    #[test]
    fn base64_auth_pair() {
        // the actual shape we encode: "opencode:<password>"
        let encoded = base64_encode("opencode:secret123");
        // verify by decoding: 3 chunks of 3 bytes + 2 remainder = 12 chars + 2 padding
        assert!(encoded.len() >= 16);
        assert!(!encoded.is_empty());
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
            base: base.to_string(),
            password: "test-pw".to_string(),
            allow_session_spawn: false,
            wire: AtomicU8::new(WireApi::Unknown as u8),
        }
    }

    fn adapter_at_with_spawn(base: &str, allow: bool) -> OpencodeServe {
        OpencodeServe {
            base: base.to_string(),
            password: "test-pw".to_string(),
            allow_session_spawn: allow,
            wire: AtomicU8::new(WireApi::Unknown as u8),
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

    // -- extract_body(): the chunked-response law --------------------------
    // The live defect class: the harness answers the attest GET with 200 +
    // `Transfer-Encoding: chunked`, the body starts with the hex chunk size,
    // and the old body-slice handed that raw to serde — the size parsed as a
    // number and the first hex letter behind it died as "trailing
    // characters", so no attestation ever succeeded and no seat ever stood.

    #[test]
    fn extract_body_decodes_the_live_chunked_shape() {
        let json = r#"{"data":[{"id":"ses_e0465b36","title":"lane"}]}"#;
        let mut response =
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n"
                .to_vec();
        response.extend_from_slice(format!("{:x}\r\n", json.len()).as_bytes());
        response.extend_from_slice(json.as_bytes());
        response.extend_from_slice(b"\r\n0\r\n\r\n");

        let body = extract_body(&response).expect("a chunked 200 must decode");
        assert_eq!(body, json);
        let sessions = parse_session_list(&body).expect("the de-chunked body must parse");
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].id, "ses_e0465b36");
    }

    #[test]
    fn extract_body_reassembles_chunks_split_mid_utf8_char() {
        // a chunk boundary may land inside a multibyte char: the split is on
        // BYTES and the reassembly is byte-exact — a lossy String first
        // would replace the split half-char with a replacement char forever
        let payload = "{\"data\":[{\"id\":\"s1\",\"title\":\"hélloWORLD\"}]}".as_bytes();
        let e_pos = payload
            .windows(2)
            .position(|w| w == "é".as_bytes())
            .expect("fixture carries a two-byte é");
        let split = e_pos + 1; // between the é's own two bytes
        let mut response =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        response.extend_from_slice(format!("{:x}\r\n", split).as_bytes());
        response.extend_from_slice(&payload[..split]);
        response.extend_from_slice(b"\r\n");
        response.extend_from_slice(format!("{:x}\r\n", payload.len() - split).as_bytes());
        response.extend_from_slice(&payload[split..]);
        response.extend_from_slice(b"\r\n0\r\n\r\n");

        let body = extract_body(&response).expect("split chunks must reassemble");
        assert_eq!(body.as_bytes(), payload);
    }

    #[test]
    fn extract_body_accepts_chunk_extensions_and_header_case() {
        // RFC 7230: a size line may carry `;ext`, and header case is free
        let json = r#"{"data":[]}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\ntransfer-encoding: Chunked\r\n\r\n{:x};x=y\r\n{}\r\n0\r\n\r\n",
            json.len(),
            json
        );
        let body = extract_body(response.as_bytes())
            .expect("extensions and free header case must decode");
        assert_eq!(body, json);
    }

    #[test]
    fn extract_body_passes_a_plain_body_through_unchanged() {
        let response =
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{\"data\":[]}"
                .to_vec();
        let body = extract_body(&response).expect("a plain 200 must pass through");
        assert_eq!(body, "{\"data\":[]}");
    }

    #[test]
    fn extract_body_refuses_a_truncated_chunk_loud() {
        let response = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n64\r\nonly-nine".to_vec();
        let err = extract_body(&response).expect_err("a truncated chunk must refuse");
        assert!(err.contains("truncated"), "err: {err}");
    }

    #[test]
    fn extract_body_keeps_the_error_law_from_the_status_line() {
        // the status line is the verdict — and it alone: a body that mentions
        // a status string is content, never an error (the class the old
        // whole-response substring scan allowed)
        let auth = extract_body(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n")
            .expect_err("401 must refuse");
        assert!(auth.contains("authentication refused"), "err: {auth}");
        let gone = extract_body(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
            .expect_err("404 must refuse");
        assert!(gone.contains("session not found"), "err: {gone}");
        let bad = extract_body(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
            .expect_err("5xx must refuse");
        assert!(bad.contains("serve internal error"), "err: {bad}");
        // a 200 whose BODY mentions "HTTP/1.1 404" is a success, not an error
        let ok = extract_body(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"note\":\"HTTP/1.1 404 in prose\"}",
        )
        .expect("a 200 with status-like prose is still a 200");
        assert!(ok.contains("HTTP/1.1 404 in prose"));
    }

    #[test]
    fn extract_body_refuses_a_response_with_no_body_loud() {
        let err = extract_body(b"not http at all").expect_err("no separator must refuse");
        assert!(err.contains("no HTTP body"), "err: {err}");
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
        assert_eq!(adapter.wire_api(), WireApi::V1, "wire must be cached as V1");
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
        assert_eq!(adapter.wire_api(), WireApi::V1);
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
            base,
            password: "test-pw".to_string(),
            allow_session_spawn: false,
            wire: AtomicU8::new(WireApi::V1 as u8),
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
        assert_eq!(adapter.wire_api(), WireApi::V1, "detection settled as v1");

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
