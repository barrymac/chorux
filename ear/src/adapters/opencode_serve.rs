//! opencode-serve — the opencode serve HTTP adapter (receiving-side only).
//!
//! Resolves or creates a session on the local opencode serve by title,
//! then POSTs the room line as an async prompt. The serve's password
//! comes from the standard env var — the same one every other EE
//! component reads (`OPENCODE_SERVER_PASSWORD`), so the ear never
//! stores secrets and never self-seeds them.
//!
//! Wire shape (the opencode serve API, measured live — v2):
//!   GET  /api/session                  → {"data": [sessions]} (v2 wrapper)
//!   POST /api/session                  → {"data": {session}} — body {title, parentID}
//!   POST /api/session/<id>/prompt      → {"data": {message}} — body {"text": "..."}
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
    /// The session title to resolve-or-create (the legacy by-title path).
    /// `None` is the session-seat path: delivery is by session id and no
    /// title is ever resolved or created.
    session_title: Option<String>,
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

/// Build from the adapter arg string: `opencode-serve:<base-url>|<session-title>`
/// The base URL and session title arrive per seat on the ear's own command
/// line (the seats file that once carried them is retired — docs/14).
/// The password is always read from OPENCODE_SERVER_PASSWORD env (the
/// standard EE mechanism — the adapter never holds a password in config).
pub fn build(arg: &str) -> Result<Box<dyn HarnessAdapter>, String> {
    // two arg shapes are live:
    //   "<base-url>|<session-title>"  — the by-title path (resolve-or-create)
    //   "<base-url>"                  — the session-seat path (by session id)
    let parts: Vec<&str> = arg.split('|').collect();
    if parts.len() > 2 {
        return Err(format!(
            "adapter 'opencode-serve': expected '<base-url>' or '<base-url>|<session-title>', got '{}'",
            arg
        ));
    }
    let base = parts[0].trim().to_string();
    if base.is_empty() {
        return Err("adapter 'opencode-serve': empty base URL".into());
    }
    let session_title = match parts.get(1) {
        Some(t) => {
            let t = t.trim().to_string();
            if t.is_empty() {
                return Err(
                    "adapter 'opencode-serve': empty session title — omit the '|' for the \
                     session-seat path"
                        .into(),
                );
            }
            Some(t)
        }
        None => None,
    };

    // The password from the standard env (fail loud, never silent — the
    // serve-password drift card exists precisely because of silent failure
    // in this env var)
    let password = std::env::var("OPENCODE_SERVER_PASSWORD").map_err(|_| {
        "adapter 'opencode-serve': OPENCODE_SERVER_PASSWORD not set — the serve's \
             auth is required; this is the same env var every EE component reads"
    })?;

    Ok(Box::new(OpencodeServe {
        base,
        session_title,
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
        match &self.session_title {
            Some(title) => format!("opencode serve {} → session '{}'", self.base, title),
            None => format!("opencode serve {} → session seats by id", self.base),
        }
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

    fn deliver<'a>(
        &'a self,
        _event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let text = frame.to_string();
            // the by-title path needs a title. Without one the wake cannot be
            // resolved to a session, and inventing one is exactly what docs/14
            // forbids — so it dead-letters, loudly.
            let title = match &self.session_title {
                Some(t) => t.clone(),
                None => {
                    let reason = "adapter 'opencode-serve': no session title configured — the \
                                  by-title path needs '<base-url>|<session-title>'; use \
                                  deliver_to for a session seat"
                        .to_string();
                    dead_letter(dead, "opencode-serve", frame, &reason).await;
                    eprintln!("chorux-ear: opencode-serve: {reason}");
                    return;
                }
            };
            match self.deliver_inner(&title, &text).await {
                Ok(session_id) => {
                    // success: the prompt landed, the session will take a turn
                    eprintln!(
                        "chorux-ear: opencode-serve: prompt delivered to session {}",
                        session_id
                    );
                }
                Err(e) => {
                    // failure: dead-letter loud, never drop
                    dead_letter(dead, "opencode-serve", frame, &e).await;
                    eprintln!(
                        "chorux-ear: opencode-serve: deliver failed (dead-lettered to {:?}): {}",
                        dead, e
                    );
                }
            }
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

    /// Resolve or create a session by title, then POST the prompt.
    /// (The by-title path — unchanged; the session-seat path is
    /// [`OpencodeServe::deliver_to_inner`], which never creates.)
    async fn deliver_inner(&self, title: &str, text: &str) -> Result<String, String> {
        // 1. resolve the session by title (also detects v2 vs v1 wire)
        let session_id = match self.resolve_session(title).await? {
            Some(id) => id,
            None => self.create_session(title).await?, // 2. not found → create (gated by allow_session_spawn)
        };

        // 3. POST the prompt (async — the session takes a turn)
        self.post_prompt(&session_id, text).await?;

        Ok(session_id)
    }

    /// GET /api/session (v2) or GET /session (v1) — list sessions, find by title
    async fn resolve_session(&self, title: &str) -> Result<Option<String>, String> {
        let body = self.fetch_session_list_raw().await?;
        // parse the JSON array, find the session by title
        // The response shape is: [{"id": "...", "title": "...", ...}, ...]
        let resp: Value = serde_json::from_str(&body)
            .map_err(|e| format!("resolve: bad JSON from serve: {}", e))?;
        // v2 serves wrap responses in {"data": ...}; v1 serves return bare
        // arrays. Handle both: unwrap "data" if present, else use as-is.
        let sessions = match resp.get("data").and_then(|d| d.as_array()) {
            Some(arr) => arr.clone(),
            None => match resp.as_array() {
                Some(arr) => arr.clone(),
                None => {
                    return Err(format!(
                        "resolve: unexpected response shape: {}",
                        &body[..body.len().min(100)]
                    ))
                }
            },
        };
        for s in &sessions {
            if s.get("title").and_then(|t| t.as_str()) == Some(title) {
                if let Some(id) = s.get("id").and_then(|i| i.as_str()) {
                    return Ok(Some(id.to_string()));
                }
            }
        }
        Ok(None)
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

    /// POST /api/session/<id>/prompt (v2: `{"text": ...}`) or
    /// POST /session/<id>/prompt_async (v1: `{"parts": [{"type": "text", "text": ...}]}`)
    /// — inject the text as an async turn.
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
        // the happy path: base URL and session title, split on '|'
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("OPENCODE_SERVER_PASSWORD", "test-pw");
        let a = build("http://127.0.0.1:4096|lane-omo-9p").unwrap();
        assert_eq!(a.kind(), "opencode-serve");
        assert!(a.describe().contains("127.0.0.1:4096"));
        assert!(a.describe().contains("lane-omo-9p"));
    }

    #[test]
    fn build_accepts_the_session_seat_spec_without_a_title() {
        // docs/14: a host declares an adapter and an endpoint — never a title.
        // "<base-url>" is the session-seat path; delivery is by session id.
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("OPENCODE_SERVER_PASSWORD", "test-pw");
        let a = build("http://127.0.0.1:4096").expect("the no-title spec must build");
        assert_eq!(a.kind(), "opencode-serve");
        assert!(
            a.describe().contains("session seats by id"),
            "describe: {}",
            a.describe()
        );
    }

    #[test]
    fn build_refuses_a_third_part() {
        // more than one '|' is a spec we cannot read: fail loud, name both shapes
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("OPENCODE_SERVER_PASSWORD", "test-pw");
        let err = build("http://x:1|a|b").err().expect("must refuse");
        assert!(err.contains("expected"), "err: {err}");
    }

    #[test]
    fn build_refuses_empty_parts() {
        // pipe present but empty side: fail loud
        let err = build("|title").err().expect("empty base must refuse");
        assert!(err.contains("empty"), "err: {err}");
        let err = build("http://x:1|").err().expect("empty title must refuse");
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
        let err = build("http://127.0.0.1:4096|test")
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
            session_title: Some("t".to_string()),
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
            session_title: Some("t".to_string()),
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
            session_title: Some("t".to_string()),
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

        // a port that is guaranteed closed (1 is never a serve)
        let a = build("http://127.0.0.1:1|test-session").unwrap();
        let event = json!({"handle": "vip", "text": "ping @test-session"});
        let frame = "room line from vip: ping @test-session";
        a.deliver(&event, frame, &dead).await;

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
            session_title: None,
            password: "test-pw".to_string(),
            allow_session_spawn: false,
            wire: AtomicU8::new(WireApi::Unknown as u8),
        }
    }

    fn adapter_at_with_spawn(base: &str, allow: bool) -> OpencodeServe {
        OpencodeServe {
            base: base.to_string(),
            session_title: None,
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
        assert!(dlq.contains("ses_gone"), "the payload is preserved: {dlq}");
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
    async fn deliver_without_a_title_dead_letters_loud() {
        // the by-title path needs a title; without one the wake is not
        // silently dropped — it dead-letters and names the reason
        let (dir, dead) = dlq_path("deliver-no-title");
        let event = json!({"handle": "vip/ses_x", "text": "ping"});
        adapter_at("http://127.0.0.1:1")
            .deliver(&event, "room line from vip: ping", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).expect("must dead-letter");
        assert!(dlq.contains("no session title configured"), "dlq: {dlq}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn the_by_title_path_still_resolves_and_prompts() {
        // the legacy path stays working: list → find by title → prompt to that id
        let (base, seen) = stub_serve(vec![
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "{\"data\":[{\"id\":\"ses_t\",\"title\":\"lane-omo\"}]}"
            ),
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "{\"data\":{\"id\":\"m1\"}}"
            ),
        ])
        .await;
        let (dir, dead) = dlq_path("title-path");
        let a = OpencodeServe {
            base,
            session_title: Some("lane-omo".to_string()),
            password: "test-pw".to_string(),
            allow_session_spawn: false,
            wire: AtomicU8::new(WireApi::Unknown as u8),
        };
        let event = json!({"handle": "vip", "text": "ping"});
        a.deliver(&event, "room line from vip: ping", &dead).await;
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(reqs.len(), 2, "list then prompt: {reqs:?}");
        assert_eq!(reqs[0], "GET /api/session?limit=500 HTTP/1.1");
        assert_eq!(reqs[1], "POST /api/session/ses_t/prompt HTTP/1.1");
        assert!(
            !dead.exists(),
            "the by-title path must not dead-letter here"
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
    async fn deliver_by_title_refuses_create_by_default_when_session_missing() {
        let (base, seen) = stub_serve(vec![
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "{\"data\":[]}"
            ),
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                "{\"data\":{\"id\":\"ses_must_never_be_created\"}}"
            ),
        ])
        .await;
        let (dir, dead) = dlq_path("title-create-blocked");
        let a = OpencodeServe {
            base,
            session_title: Some("chorux:dev:worker".to_string()),
            password: "test-pw".to_string(),
            allow_session_spawn: false,
            wire: AtomicU8::new(WireApi::Unknown as u8),
        };
        let event = json!({"handle": "vip", "text": "ping"});
        a.deliver(&event, "room line from vip: ping", &dead).await;
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(reqs, vec!["GET /api/session?limit=500 HTTP/1.1"], "must list only and never POST /api/session: {reqs:?}");
        let dlq = std::fs::read_to_string(&dead).expect("refusal must dead-letter loudly");
        assert!(dlq.contains("CHORUX_EAR_ALLOW_SESSION_SPAWN"), "dlq: {dlq}");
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
        let adapter = OpencodeServe {
            base,
            session_title: Some("agent-room".to_string()),
            password: "test-pw".to_string(),
            allow_session_spawn: false,
            wire: AtomicU8::new(WireApi::Unknown as u8),
        };
        let event = json!({"handle": "lead", "text": "@agent hello"});
        adapter
            .deliver(&event, "room line from lead: @agent hello", &dead)
            .await;
        assert!(!dead.exists(), "v1 deliver must succeed cleanly");
        assert_eq!(adapter.wire_api(), WireApi::V1, "wire must be cached as V1");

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
    async fn autodetects_opencode_v1_on_404_and_still_hard_blocks_create_by_default() {
        let (base, seen) = stub_serve(vec![
            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n[]",
        ])
        .await;
        let (dir, dead) = dlq_path("v1-create-blocked");
        let adapter = OpencodeServe {
            base,
            session_title: Some("agent-room".to_string()),
            password: "test-pw".to_string(),
            allow_session_spawn: false,
            wire: AtomicU8::new(WireApi::Unknown as u8),
        };
        let event = json!({"handle": "lead", "text": "@agent hello"});
        adapter
            .deliver(&event, "room line from lead: @agent hello", &dead)
            .await;
        assert_eq!(adapter.wire_api(), WireApi::V1);
        let reqs = seen.lock().unwrap().clone();
        assert_eq!(
            reqs,
            vec!["GET /api/session?limit=500 HTTP/1.1", "GET /session HTTP/1.1"],
            "must never POST /session when allow_session_spawn=false: {reqs:?}"
        );
        let dlq = std::fs::read_to_string(&dead).expect("must dead-letter refusal loud");
        assert!(dlq.contains("CHORUX_EAR_ALLOW_SESSION_SPAWN"), "dlq: {dlq}");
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
}
