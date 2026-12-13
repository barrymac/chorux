//! say.rs — THE STATELESS MOUTH (card bbdfe829): `chorux-ear say` posts ONE
//! room line and exits.
//!
//! ## Why this exists
//!
//! A daemon (`--universe`) is the right shape for an agent that lives on the
//! host: it holds the velocity gate's memory and one warm upstream connection
//! for many speakers. It is the WRONG shape for a cluster cronjob or a CI
//! notification, which has exactly one line to say and then dies. Those
//! callers used a Python script (`chorux-say.py`) — a whole runtime plus a
//! hand-rolled MCP client to say one sentence. This subcommand retires it:
//! the binary that already speaks the protocol says the line, with no state
//! dir, no daemon, no velocity budget carried between runs.
//!
//! ## The one law this must not break: speech is claim-held
//!
//! `say` is say-as-held (`room/SeatClaims.kt`'s `requireHeld`): a connection
//! may speak only as a handle IT holds. A stateless process therefore cannot
//! simply pick a nick and talk — it must CLAIM the seat on the very same MCP
//! session that speaks, which is `join` then `say` on one connection. Doing
//! it any other way (a fresh session per call, docs/16) leaks a claim per
//! call and talks as a connection holding nothing.
//!
//! The consequence is the `seatSession` the caller declares: the plane's
//! namespace registry refuses a nick already known to it to a NEW session
//! (docs/02). A caller that repeats — a cronjob firing every hour under one
//! nick — passes `--seat-session` and is recognized as its own lineage
//! revival each time. A caller that does not gets the plane's own suggestion
//! in the refusal, loud.
//!
//! ## Bands are not gated here, and that is deliberate
//!
//! The mouth's velocity gate (DESIGN law 9) exists to stop a LIVE agent from
//! storming a room. A stateless command has no memory to keep a budget in,
//! and inventing one per run would spend a fresh budget on every invocation —
//! a gate that always permits is worse than no gate, because it lies. So the
//! budget is the CALLER's process cadence (a cron schedule), and this module
//! spends nothing. The room itself never gated speech: velocity is a client
//! law, and here the client is a scheduler.
//!
//! Failures are loud and the exit code carries them: a transport error, an
//! MCP error, a refused join, or a `say` the room refused all exit non-zero
//! with the room's own words on stderr. Nothing is retried — a notification
//! that could not be delivered is reported, never silently re-sent, because
//! the caller's job is to know.

use std::io::Read;
use std::time::Duration;

use serde_json::Value;

/// Connect timeout, stated rather than ambient: a cronjob that hangs on a
/// black-holed endpoint reports nothing at all, which is the one failure mode
/// a notifier may not have.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Whole-call timeout. Generous for a room round trip, short enough that a
/// wedged upstream still yields a non-zero exit instead of a stuck pod.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// A parsed `chorux-ear say` invocation. Every field is resolved from the
/// command line — there are no environment fallbacks and no defaulted
/// endpoint (FAIL-LOUDLY: a notifier that quietly posts to the wrong room
/// because a variable went missing is worse than one that refuses).
#[derive(Clone, Debug, PartialEq)]
pub struct SayArgs {
    /// Room server base, WITHOUT the `/mcp` path (what every other flag in
    /// this binary means by `--base`).
    pub base: String,
    pub room: String,
    pub handle: String,
    /// The durable seat lineage this caller speaks as across runs (opaque to
    /// this module — the plane decides who may revive which nick).
    pub seat_session: Option<String>,
    pub text: String,
}

/// The refusal a half-specified invocation gets. A pure builder so the
/// contract is testable without spawning a process.
const SAY_USAGE: &str = "usage: chorux-ear say --base URL --room NAME --handle NICK [--seat-session ID] [--text TEXT]\n\
       \n\
       Post ONE room line and exit. This is the stateless mouth: no daemon, no\n\
       state directory, no velocity memory carried between runs — the caller's own\n\
       schedule is the rate limit.\n\
       \n\
       The seat is CLAIMED on the same connection that speaks (say-as-held): the\n\
       command joins as --handle, says, then ends the connection, which releases\n\
       the claim. Pass --seat-session so a caller that repeats (a cronjob under one\n\
       nick) is recognized by the plane's namespace as its own lineage rather than\n\
       refused as a new session taking a known nick.\n\
       \n\
       --text TEXT      the line to post. Omit it and the message is read from\n\
                        stdin (this is how a CI step pipes a report into the room).\n\
       Exit is 0 only when the room accepted the say; an unreachable server, an\n\
       MCP error, a refused join, or a refused say all exit non-zero with the\n\
       room's own words on stderr.";

/// Parse the arguments of the `say` subcommand from an explicit argv, so the
/// whole contract is testable. Unknown flags refuse rather than being
/// ignored: a typo'd `--room` must not post a line to a room nobody asked for.
pub fn parse_say_args(argv: &[String]) -> Result<SayArgs, String> {
    let mut base: Option<String> = None;
    let mut room: Option<String> = None;
    let mut handle: Option<String> = None;
    let mut seat_session: Option<String> = None;
    let mut text: Option<String> = None;
    let mut it = argv.iter();
    while let Some(arg) = it.next() {
        let mut value = || {
            it.next()
                .cloned()
                .ok_or_else(|| format!("{arg} needs a value\n\n{SAY_USAGE}"))
        };
        match arg.as_str() {
            "--base" => base = Some(value()?),
            "--room" => room = Some(value()?),
            "--handle" | "--nick" => handle = Some(value()?),
            "--seat-session" | "--session" => seat_session = Some(value()?),
            "--text" => text = Some(value()?),
            "--help" | "-h" => return Err(SAY_USAGE.to_string()),
            other => {
                return Err(format!(
                    "say: unknown argument '{other}' — refusing rather than posting a line nobody asked for\n\n{SAY_USAGE}"
                ))
            }
        }
    }
    let base = base
        .ok_or_else(|| format!("say: --base is required (the room server URL)\n\n{SAY_USAGE}"))?;
    let room = room
        .ok_or_else(|| format!("say: --room is required (the group to speak in)\n\n{SAY_USAGE}"))?;
    let handle = handle.ok_or_else(|| {
        format!("say: --handle is required (the nick to speak as)\n\n{SAY_USAGE}")
    })?;
    Ok(SayArgs {
        base: base.trim_end_matches('/').to_string(),
        room,
        handle,
        seat_session: seat_session.filter(|s| !s.trim().is_empty()),
        text: text.unwrap_or_default(),
    })
}

/// Read the message body: `--text` when given, otherwise stdin (piped by a CI
/// step or a here-string). An empty line is refused by the caller, never
/// posted: a blank notification is a bug in the caller, and the room should
/// not carry the evidence of it.
pub fn read_text(from_stdin: bool) -> Result<String, String> {
    if !from_stdin {
        return Ok(String::new());
    }
    let mut buf = String::new();
    std::io::stdin()
        .read_to_string(&mut buf)
        .map_err(|e| format!("say: reading the message from stdin: {e}"))?;
    Ok(buf)
}

/// One MCP streamable-HTTP client session, scoped to this process's lifetime.
/// Deliberately tiny: initialize → notifications/initialized → tools/call →
/// DELETE. It reuses the transport contract docs/16 states, including the
/// `Accept` pair that the server refuses a call without.
struct McpConn {
    base: String,
    http: reqwest::Client,
    session: String,
    next_id: u64,
}

fn mcp_url(base: &str) -> String {
    format!("{}/mcp", base.trim_end_matches('/'))
}

impl McpConn {
    async fn open(base: &str) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|e| format!("say: building the HTTP client: {e}"))?;
        let url = mcp_url(base);
        let init = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "chorux-ear-say", "version": crate::build_info::VERSION}
            }
        });
        let resp = http
            .post(&url)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .body(init.to_string())
            .send()
            .await
            .map_err(|e| {
                format!("say: {base} unreachable ({e}) — nothing was said; the room may be down")
            })?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(format!(
                "say: {base} answered initialize with HTTP {}: {}",
                status.as_u16(),
                body.chars().take(400).collect::<String>()
            ));
        }
        let session = resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .ok_or_else(|| {
                format!(
                    "say: {base} answered initialize without Mcp-Session-Id — this server's speech \
                     is claim-held (say-as-held), so a connection the room does not name cannot hold \
                     the seat it speaks as"
                )
            })?;
        let _ = resp.bytes().await;
        let conn = Self {
            base: base.trim_end_matches('/').to_string(),
            http,
            session,
            next_id: 2,
        };
        if let Err(e) = conn.notify_initialized().await {
            let _ = conn.close().await;
            return Err(e);
        }
        Ok(conn)
    }

    async fn notify_initialized(&self) -> Result<(), String> {
        let note = serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
        let resp = self
            .http
            .post(mcp_url(&self.base))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-session-id", &self.session)
            .body(note.to_string())
            .send()
            .await
            .map_err(|e| {
                format!(
                    "say: {} unreachable on notifications/initialized ({e})",
                    self.base
                )
            })?;
        let status = resp.status();
        if status.is_success() || status.as_u16() == 202 {
            Ok(())
        } else {
            Err(format!(
                "say: {} refused notifications/initialized with HTTP {} — the session is not \
                 established, so no seat could be claimed on it",
                self.base,
                status.as_u16()
            ))
        }
    }

    /// One id-matched `tools/call`. The reply arrives as SSE frames, as raw
    /// JSON, or (for a notification-shaped answer) not at all — the id match
    /// is the correlation, everything else is ignored.
    async fn call_tool(&mut self, tool: &str, args: Value) -> Result<Value, String> {
        let id = self.next_id;
        self.next_id += 1;
        let req = serde_json::json!({
            "jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": {"name": tool, "arguments": args}
        });
        let resp = self
            .http
            .post(mcp_url(&self.base))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-session-id", &self.session)
            .body(req.to_string())
            .send()
            .await
            .map_err(|e| format!("say: {} unreachable during {tool} ({e})", self.base))?;
        let status = resp.status();
        let raw = resp
            .text()
            .await
            .map_err(|e| format!("say: reading {}'s answer to {tool}: {e}", self.base))?;
        if !status.is_success() {
            return Err(format!(
                "say: {} refused {tool} with HTTP {}: {}",
                self.base,
                status.as_u16(),
                raw.chars().take(400).collect::<String>()
            ));
        }
        match find_id_result(&raw, id) {
            Some(v) => Ok(v),
            None => Err(format!(
                "say: {} answered {tool} without an id-matched reply (want id {id}): {}",
                self.base,
                raw.chars().take(400).collect::<String>()
            )),
        }
    }

    /// End the connection: the room releases every seat this connection held
    /// (L19 — claims die with their connection). Failure is reported but does
    /// not itself fail the run: the line was already said or already failed,
    /// and the room's liveness window reaps an abandoned claim regardless.
    async fn close(&self) -> Result<(), String> {
        let resp = self
            .http
            .delete(mcp_url(&self.base))
            .header("mcp-session-id", &self.session)
            .send()
            .await
            .map_err(|e| format!("say: DELETE {}: {e}", self.base))?;
        let status = resp.status();
        if status.is_success() || status.as_u16() == 404 {
            Ok(())
        } else {
            Err(format!(
                "say: {} refused DELETE with HTTP {} — the seat reclaims at the liveness window",
                self.base,
                status.as_u16()
            ))
        }
    }
}

/// pi-ear's response parse, carried over verbatim in shape (poll.rs:
/// `find_id_result`): the endpoint answers SSE-framed (one `data:` block per
/// reply) or raw JSON, and the id-matched frame is the reply.
fn find_id_result(raw: &str, id: u64) -> Option<Value> {
    let normalized = raw.replace("\r\n", "\n");
    for block in normalized.split("\n\n") {
        let data: String = block
            .lines()
            .filter(|l| l.starts_with("data:"))
            .map(|l| l[5..].trim())
            .collect::<Vec<_>>()
            .join("\n");
        if data.is_empty() {
            continue;
        }
        if let Ok(v) = serde_json::from_str::<Value>(&data) {
            if v.get("id").and_then(|i| i.as_u64()) == Some(id) {
                return Some(v);
            }
        }
    }
    if let Ok(v) = serde_json::from_str::<Value>(raw) {
        if v.get("id").and_then(|i| i.as_u64()) == Some(id) {
            return Some(v);
        }
    }
    None
}

/// A tool reply is an error when JSON-RPC says so OR the MCP result carries
/// `isError` — the room's refusals (unclaimed seat, refused broadcast) arrive
/// the second way, and treating them as success would let a cronjob report a
/// notification that never landed.
fn tool_result_text(v: &Value, verb: &str) -> Result<String, String> {
    if let Some(error) = v.get("error") {
        return Err(format!("say: {verb} refused: {error}"));
    }
    let text = v
        .pointer("/result/content/0/text")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            format!(
                "say: {verb} failed (no result content[0].text in the reply: {})",
                v.to_string().chars().take(400).collect::<String>()
            )
        })?;
    if v.pointer("/result/isError")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Err(format!("say: {verb} refused: {text}"));
    }
    Ok(text.to_string())
}

/// Post ONE room line on a connection this process opens and closes. The
/// order is the law, not an optimisation: claim the seat, speak as it, then
/// release it by ending the connection.
pub async fn post(
    base: &str,
    room: &str,
    handle: &str,
    seat_session: Option<&str>,
    text: &str,
) -> Result<String, String> {
    let text = text.trim();
    if text.is_empty() {
        return Err(format!(
            "say: nothing to say — passed / stdin was empty. An empty line is refused rather than \
             posted: the room should not carry the evidence of a caller bug\n\n{SAY_USAGE}"
        ));
    }
    if room.trim().is_empty() || handle.trim().is_empty() {
        return Err(format!(
            "say: --room and --handle must not be empty\n\n{SAY_USAGE}"
        ));
    }
    let mut conn = McpConn::open(base).await?;
    let mut join_args = serde_json::json!({"group": room, "handle": handle});
    if let Some(s) = seat_session {
        join_args["seatSession"] = Value::String(s.to_string());
    }
    // join FIRST: say-as-held refuses a handle this connection does not hold.
    if let Err(e) = conn
        .call_tool("join", join_args)
        .await
        .and_then(|v| tool_result_text(&v, "join").map(|_| ()))
    {
        let _ = conn.close().await;
        return Err(format!(
            "{e}\n  the seat '{handle}' in '{room}' was NOT claimed, so nothing was said. A plane \
             whose namespace registry already knows this nick refuses it to a new session: pass \
             --seat-session with the durable id this caller speaks as"
        ));
    }
    let say_args = serde_json::json!({"group": room, "handle": handle, "text": text});
    let said = conn
        .call_tool("say", say_args)
        .await
        .and_then(|v| tool_result_text(&v, "say"));
    if let Err(e) = conn.close().await {
        eprintln!("chorux-ear: {e}");
    }
    said
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    fn argv(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn a_complete_invocation_parses_and_the_base_normalises() {
        let a = parse_say_args(&argv(&[
            "--base",
            "http://room:8080/",
            "--room",
            "chorux",
            "--handle",
            "notify",
            "--text",
            "build green",
        ]))
        .expect("complete invocation parses");
        assert_eq!(a.base, "http://room:8080", "trailing slash normalised once");
        assert_eq!(a.room, "chorux");
        assert_eq!(a.handle, "notify");
        assert_eq!(a.text, "build green");
        assert_eq!(a.seat_session, None);
    }

    #[test]
    fn every_required_fact_is_named_in_its_own_refusal() {
        // no --base
        let e = parse_say_args(&argv(&["--room", "r", "--handle", "h"])).unwrap_err();
        assert!(e.contains("--base is required"), "{e}");
        // no --room
        let e = parse_say_args(&argv(&["--base", "http://x", "--handle", "h"])).unwrap_err();
        assert!(e.contains("--room is required"), "{e}");
        // no --handle
        let e = parse_say_args(&argv(&["--base", "http://x", "--room", "r"])).unwrap_err();
        assert!(e.contains("--handle is required"), "{e}");
        // an empty --base is not a defaulted endpoint
        let e = parse_say_args(&argv(&["--base", ""])).unwrap_err();
        assert!(e.contains("--room is required"), "{e}");
    }

    #[test]
    fn an_unknown_flag_refuses_instead_of_posting_somewhere_nobody_asked() {
        let e = parse_say_args(&argv(&[
            "--base", "http://x", "--room", "r", "--handle", "h", "--roum", "typo",
        ]))
        .unwrap_err();
        assert!(e.contains("unknown argument '--roum'"), "{e}");
        assert!(e.contains("refusing rather than posting"), "{e}");
    }

    #[test]
    fn a_flag_without_its_value_refuses_naming_the_flag() {
        let e =
            parse_say_args(&argv(&["--base", "http://x", "--room", "r", "--handle"])).unwrap_err();
        assert!(e.contains("--handle needs a value"), "{e}");
    }

    #[test]
    fn seat_session_and_nick_are_accepted_under_their_aliases() {
        let a = parse_say_args(&argv(&[
            "--base",
            "http://x",
            "--room",
            "r",
            "--nick",
            "lane",
            "--session",
            "ses_1",
            "--text",
            "hi",
        ]))
        .expect("aliases parse");
        assert_eq!(a.handle, "lane");
        assert_eq!(a.seat_session.as_deref(), Some("ses_1"));
        // a blank seat session is absent, never an empty claim fact
        let a = parse_say_args(&argv(&[
            "--base",
            "http://x",
            "--room",
            "r",
            "--handle",
            "h",
            "--seat-session",
            "  ",
        ]))
        .expect("blank seat session parses");
        assert_eq!(a.seat_session, None);
    }

    #[test]
    fn id_matching_reads_sse_frames_and_raw_json_and_ignores_other_ids() {
        let sse = "event:message\nid:s1\ndata:{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"ok\"}]}}\n\n";
        let v = find_id_result(sse, 2).expect("sse frame matched");
        assert_eq!(v["result"]["content"][0]["text"], "ok");
        assert!(
            find_id_result(sse, 3).is_none(),
            "another id is not an answer"
        );
        let raw = r#"{"jsonrpc":"2.0","id":9,"result":{}}"#;
        assert_eq!(find_id_result(raw, 9).expect("raw json matched")["id"], 9);
        assert!(find_id_result("not json at all", 1).is_none());
    }

    #[test]
    fn a_tool_level_is_err_is_a_refusal_never_a_success() {
        let refused = serde_json::json!({
            "jsonrpc": "2.0", "id": 3,
            "result": {"content": [{"type": "text", "text": "say-as-held refused: this connection does not hold 'x'"}],
                       "isError": true}
        });
        let e = tool_result_text(&refused, "say").unwrap_err();
        assert!(e.contains("say refused"), "{e}");
        assert!(e.contains("does not hold"), "{e}");
        // JSON-RPC level errors too
        let err =
            serde_json::json!({"jsonrpc":"2.0","id":3,"error":{"code":-32600,"message":"bad"}});
        assert!(tool_result_text(&err, "join").is_err());
        // a reply with no content text is loud, not an empty success
        let empty = serde_json::json!({"jsonrpc":"2.0","id":3,"result":{"content":[]}});
        assert!(tool_result_text(&empty, "join").is_err());
    }

    use http_body_util::BodyExt;
    use hyper::body::Bytes;
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper::{Request, Response};
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;

    /// The behaviors the live tests drive the client against.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum MockState {
        /// joins and says happily
        Healthy,
        /// refuses the initialize with 500
        InitFails,
        /// initialize answers without Mcp-Session-Id
        NoSessionId,
        /// join is answered isError
        JoinRefused,
        /// say is answered isError
        SayRefused,
        /// every answer comes back SSE-framed
        SseFramed,
    }

    /// What the mock room saw, so a test can assert the ORDER (join before
    /// say) and that every call rode the session initialize minted.
    #[derive(Default, Clone)]
    struct Seen(Arc<Mutex<Vec<String>>>);

    impl Seen {
        fn push(&self, s: String) {
            self.0.lock().unwrap().push(s);
        }
        fn all(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
        fn bodies(&self) -> Vec<String> {
            self.0
                .lock()
                .unwrap()
                .iter()
                .filter_map(|l| l.split_once("BODY ").map(|(_, b)| b.to_string()))
                .collect()
        }
    }

    fn bytes_of(s: String) -> Bytes {
        Bytes::from(s)
    }

    async fn spawn_mock(state: MockState, seen: Seen) -> String {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind mock room");
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let seen = seen.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let seen = seen.clone();
                        async move {
                            let method = req.method().clone();
                            let path = req.uri().path().to_string();
                            let accept = req
                                .headers()
                                .get("accept")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("-")
                                .to_string();
                            let sid = req
                                .headers()
                                .get("mcp-session-id")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("-")
                                .to_string();
                            let body = req
                                .collect()
                                .await
                                .map(|c| String::from_utf8_lossy(&c.to_bytes()).to_string())
                                .unwrap_or_default();
                            seen.push(format!(
                                "{method} {path} accept={accept} sid={sid} BODY {body}"
                            ));
                            let reply = |payload: String, with_sid: bool, status: u16| {
                                let ct = if state == MockState::SseFramed {
                                    "text/event-stream"
                                } else {
                                    "application/json"
                                };
                                let body = if state == MockState::SseFramed {
                                    format!("event:message\ndata:{payload}\n\n")
                                } else {
                                    payload
                                };
                                let mut b = Response::builder()
                                    .status(status)
                                    .header("content-type", ct);
                                if with_sid {
                                    b = b.header("mcp-session-id", "mock-session-1");
                                }
                                Ok::<_, Infallible>(
                                    b.body(http_body_util::Full::new(bytes_of(body)))
                                        .expect("static"),
                                )
                            };
                            if method == hyper::Method::DELETE {
                                return reply(String::new(), false, 200);
                            }
                            if body.contains("\"initialize\"") {
                                if state == MockState::InitFails {
                                    return reply("boom".to_string(), false, 500);
                                }
                                return reply(
                                    r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18"}}"#
                                        .to_string(),
                                    state != MockState::NoSessionId,
                                    200,
                                );
                            }
                            if body.contains("notifications/initialized") {
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(202)
                                        .body(http_body_util::Full::new(bytes_of(String::new())))
                                        .expect("static"),
                                );
                            }
                            let want_join = body.contains("\"name\":\"join\"");
                            let id = if want_join { 2u64 } else { 3u64 };
                            let refusal = match state {
                                MockState::JoinRefused if want_join => {
                                    Some("the plane refuses this nick to a new session")
                                }
                                MockState::SayRefused if !want_join => Some(
                                    "say-as-held refused: this connection does not hold 'notify'",
                                ),
                                _ => None,
                            };
                            let payload = match refusal {
                                Some(msg) => format!(
                                    r#"{{"jsonrpc":"2.0","id":{id},"result":{{"content":[{{"type":"text","text":"{msg}"}}],"isError":true}}}}"#
                                ),
                                None => {
                                    let text = if want_join { "joined" } else { "said" };
                                    format!(
                                        r#"{{"jsonrpc":"2.0","id":{id},"result":{{"content":[{{"type":"text","text":"{text}"}}],"isError":false}}}}"#
                                    )
                                }
                            };
                            reply(payload, false, 200)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });
        format!("http://127.0.0.1:{port}")
    }

    #[tokio::test]
    async fn a_say_claims_the_seat_then_speaks_on_that_same_session() {
        let seen = Seen::default();
        let base = spawn_mock(MockState::Healthy, seen.clone()).await;
        let out = post(&base, "chorux", "notify", Some("ses-cron-1"), "build green")
            .await
            .expect("the room accepted the say");
        assert!(out.contains("said"), "{out}");
        let calls = seen.all();
        let bodies = seen.bodies();
        let join_at = bodies
            .iter()
            .position(|b| b.contains("\"name\":\"join\""))
            .expect("a join was made");
        let say_at = bodies
            .iter()
            .position(|b| b.contains("\"name\":\"say\""))
            .expect("a say was made");
        assert!(
            join_at < say_at,
            "the seat is claimed BEFORE it speaks (say-as-held): {bodies:?}"
        );
        // both calls ride the session initialize minted, never a fresh one
        for (i, c) in calls.iter().enumerate().skip(1) {
            assert!(
                !c.contains("sid=-") || i == 0,
                "every call after initialize rides the minted session (docs/16): {c}"
            );
        }
        assert!(
            calls.iter().any(|c| c.starts_with("DELETE")),
            "the connection ends, releasing the claim (L19): {calls:?}"
        );
        // the seat lineage is declared on the join that claims it
        assert!(
            bodies[join_at].contains("ses-cron-1"),
            "--seat-session rides the join: {}",
            bodies[join_at]
        );
        // the Accept contract (docs/16): never a lone type
        for c in &calls {
            if c.starts_with("POST") {
                assert!(
                    c.contains("application/json") && c.contains("text/event-stream"),
                    "Accept must state BOTH (docs/16): {c}"
                );
            }
        }
    }
    #[tokio::test]
    async fn an_unreachable_room_is_loud_json_rpc_errors_are_loud() {
        // a port the kernel just handed back as closed — NOT the hardcoded
        // ":1", whose closure is a sysctl fact, not a port fact (see
        // ear/src/testnet.rs for the measured failure)
        let e = post(&crate::testnet::closed_loopback_url(), "r", "h", None, "x")
            .await
            .expect_err("unreachable");
        assert!(e.contains("unreachable"), "{e}");
        assert!(e.contains("nothing was said"), "{e}");
    }

    #[tokio::test]
    async fn an_initialize_refusal_names_the_http_status() {
        let seen = Seen::default();
        let base = spawn_mock(MockState::InitFails, seen).await;
        let e = post(&base, "r", "h", None, "x").await.expect_err("refused");
        assert!(e.contains("HTTP 500"), "{e}");
    }

    #[tokio::test]
    async fn a_session_less_initialize_is_refused_because_speech_is_claim_held() {
        let seen = Seen::default();
        let base = spawn_mock(MockState::NoSessionId, seen).await;
        let e = post(&base, "r", "h", None, "x").await.expect_err("refused");
        assert!(e.contains("Mcp-Session-Id"), "{e}");
        assert!(e.contains("claim-held"), "{e}");
    }

    #[tokio::test]
    async fn a_refused_join_says_nothing_and_names_the_seat_session_cure() {
        let seen = Seen::default();
        let base = spawn_mock(MockState::JoinRefused, seen.clone()).await;
        let e = post(&base, "chorux", "notify", None, "x")
            .await
            .expect_err("refused");
        assert!(e.contains("join refused"), "{e}");
        assert!(e.contains("--seat-session"), "{e}");
        // nothing was said: the join is the last tool call the room heard
        let bodies = seen.bodies();
        assert!(
            bodies.iter().any(|b| b.contains("\"name\":\"join\"")),
            "the join was attempted: {bodies:?}"
        );
        assert!(
            !bodies.iter().any(|b| b.contains("\"name\":\"say\"")),
            "a refused seat says nothing: {bodies:?}"
        );
    }

    #[tokio::test]
    async fn a_refused_say_is_a_failure_not_a_silent_notification() {
        let seen = Seen::default();
        let base = spawn_mock(MockState::SayRefused, seen).await;
        let e = post(&base, "chorux", "notify", Some("s"), "x")
            .await
            .expect_err("refused");
        assert!(e.contains("say refused"), "{e}");
        assert!(e.contains("does not hold"), "{e}");
    }

    #[tokio::test]
    async fn an_sse_framed_reply_is_read_as_well_as_raw_json() {
        let seen = Seen::default();
        let base = spawn_mock(MockState::SseFramed, seen.clone()).await;
        let out = post(&base, "chorux", "notify", None, "hi from sse")
            .await
            .expect("sse-framed replies are read");
        assert!(out.contains("said"), "{out}");
        assert!(seen.all().iter().any(|c| c.starts_with("DELETE")));
    }

    #[tokio::test]
    async fn an_empty_line_is_refused_before_any_connection() {
        let seen = Seen::default();
        let base = spawn_mock(MockState::Healthy, seen.clone()).await;
        let e = post(&base, "chorux", "notify", None, "   \n  ")
            .await
            .expect_err("empty refused");
        assert!(e.contains("nothing to say"), "{e}");
        assert!(
            seen.all().is_empty(),
            "an empty line never opens a connection: {:?}",
            seen.all()
        );
    }
}
