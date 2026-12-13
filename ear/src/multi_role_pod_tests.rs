//! multi_role_pod_tests — the whole multi-agent → ONE harness pod → ONE
//! scope stack, proven end to end (card 747b62f4, epic d1bd5152).
//!
//! The deployment shape under test: ONE OpenCode v2 serve hosts FOUR
//! concurrent role sessions (admin, accountant, bizdev, secretary) on one
//! pod; ONE chorux-ear mouth (the deployment's :18099) is bound to that
//! serve's attestation and to ONE chorux room — one scope. Every mock is a
//! real HTTP server on an ephemeral port (the ports belong to the
//! deployment; ONE serve + ONE mouth + ONE room is the shape under test),
//! and every wait is an awaited round-trip or the serve's `Notify` ring —
//! zero fixed sleeps.
//!
//! What is proven, in the order the stack lives it:
//! 1. `OpencodeServe::inspect_sessions()` reads all four roles off the
//!    pod's session list with their exact `agent` and `metadata` facts.
//! 2. All four roles self-seat CONCURRENTLY through the same mouth with
//!    bare handles, naming their sessions ONLY through OpenCode v2's
//!    `params._meta["ai.opencode/sessionID"]` — zero `seatSession`
//!    argument, zero `/ses_` handle suffix (the `bash: deny` world, where
//!    a role cannot learn its own session id). The room sees four distinct
//!    `Mcp-Session-Id` claims, each join stamped with its own durable id,
//!    and each role's say rides only its own claim: zero cross-role bleed.
//! 3. A room line addressed ONLY to @accountant wakes ONLY ses_acct_02 —
//!    through the production `deliver_to_seats` path, gated exactly as the
//!    ear gates a live line: zero cross-role wake leak.
//! 4. The v2 steer-prompt idempotency keys: re-delivering the same prompt
//!    to one session folds to the SAME `msg_…` id, while the same
//!    broadcast waking two roles carries DISTINCT ids — the cross-session
//!    id reuse is exactly the 409 OpenCode v2 refuses.

use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::join_all;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use tokio::sync::Notify;

use crate::adapters::opencode_serve::{self, OpencodeServe};
use crate::adapters::HarnessAdapter;
use crate::mouth::{bind_mouth, BudgetPolicy, MouthSpec, MouthState};
use crate::session::{Claims, ElderProbes, Retirement};
use crate::{budget, deliver_to_seats, session, seats, DedupRings};

/// The one scope every seat of the pod lives in.
const GROUP: &str = "pod-ops";
/// Every awaited step is bounded — a hung mock fails the test, never stalls it.
const TIMEOUT: Duration = Duration::from_secs(10);

// -- the pod's four roles, one table of truth ------------------------------

/// One role session on the pod: its bare handle (the nick it speaks as),
/// its durable session id, and the v2 facts the serve reports for it.
struct Role {
    handle: &'static str,
    session: &'static str,
    title: &'static str,
    display: &'static str,
}

static ROLES: [Role; 4] = [
    Role {
        handle: "admin",
        session: "ses_admin_01",
        title: "Admin desk",
        display: "Admin",
    },
    Role {
        handle: "accountant",
        session: "ses_acct_02",
        title: "Accounting desk",
        display: "Accountant",
    },
    Role {
        handle: "bizdev",
        session: "ses_biz_03",
        title: "Biz dev desk",
        display: "Biz Dev",
    },
    Role {
        handle: "secretary",
        session: "ses_sec_04",
        title: "Secretariat desk",
        display: "Secretary",
    },
];

fn roles() -> std::slice::Iter<'static, Role> {
    ROLES.iter()
}

/// What each role says through the room — distinct per role so every
/// recorded say is attributable to exactly one speaker.
fn say_text(handle: &str) -> &'static str {
    match handle {
        "admin" => "roster reviewed, nothing blocked",
        "accountant" => "books balanced through friday",
        "bizdev" => "pipeline updated, two warm leads",
        "secretary" => "minutes filed to the scope",
        other => panic!("unknown role '{other}'"),
    }
}

// -- the mock OpenCode v2 serve ---------------------------------------------

/// One accepted v2 steer prompt, exactly as the serve's door saw it.
#[derive(Clone, Debug)]
struct PromptHit {
    session: String,
    id: String,
    text: String,
}

/// The mock serve's whole state.
struct ServeState {
    sessions: String,
    agents: String,
    prompts: Mutex<Vec<PromptHit>>,
    /// Every prompt-door contract refusal — each test asserts this stayed
    /// empty, so a violation is a named failure, never a silent shrug.
    violations: Mutex<Vec<String>>,
}

impl ServeState {
    fn refuse(&self, why: String) {
        eprintln!("mock opencode serve: prompt refused: {why}");
        self.violations.lock().unwrap().push(why);
    }
}

fn ok_json(body: String) -> Response<Full<Bytes>> {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body)))
        .expect("static response builds")
}

fn plain(status: StatusCode, body: &str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", "text/plain")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("static response builds")
}

/// ONE mock OpenCode v2 serve hosting the pod's four role sessions: the
/// session list (each item carrying `id`, `title`, `agent`, `metadata`,
/// `time`), the agent catalogue (`GET /api/agent`), the O(1) session probe,
/// and the steer-prompt door. The door validates the live OpenAPI contract
/// — `text` present, `delivery == "steer"`, `id` pinned to `^msg_` — and
/// records every accepted `(session, id, text)` before ringing the
/// `Notify`. The ring is `notify_one`, which STORES a permit when no
/// waiter is registered: awaiting `notified()` after an awaited
/// round-trip is deterministic in either arrival order — zero fixed sleeps.
async fn mock_opencode_serve() -> (String, Arc<ServeState>, Arc<Notify>) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind mock opencode serve");
    let port = listener.local_addr().unwrap().port();
    let state = Arc::new(ServeState {
        sessions: json!({"data": ROLES.iter().map(|r| json!({
            "id": r.session,
            "title": r.title,
            "agent": r.handle,
            "metadata": {"role": r.handle, "displayName": r.display},
            "time": {"created": 1_764_000_000_000u64, "updated": 1_764_000_000_000u64},
        })).collect::<Vec<_>>()})
        .to_string(),
        agents: json!({"data": ROLES.iter().map(|r| json!({
            "name": r.handle,
            "description": format!("the pod's {} role seat", r.handle),
            "mode": "primary",
        })).collect::<Vec<_>>()})
        .to_string(),
        prompts: Mutex::new(Vec::new()),
        violations: Mutex::new(Vec::new()),
    });
    let ring = Arc::new(Notify::new());
    let state2 = state.clone();
    let ring2 = ring.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let state = state2.clone();
            let ring = ring2.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let state = state.clone();
                    let ring = ring.clone();
                    async move {
                        let method = req.method().clone();
                        let path = req.uri().path().to_string();
                        let body = req
                            .collect()
                            .await
                            .map(|c| c.to_bytes())
                            .unwrap_or_default();
                        serve_door(&state, &ring, method, path, body).await
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });
    (format!("http://127.0.0.1:{port}"), state, ring)
}

/// The mock serve's one request door.
async fn serve_door(
    state: &ServeState,
    ring: &Notify,
    method: Method,
    path: String,
    body: Bytes,
) -> Result<Response<Full<Bytes>>, Infallible> {
    if method == Method::GET {
        if path == "/api/session" {
            return Ok(ok_json(state.sessions.clone()));
        }
        if path == "/api/agent" {
            return Ok(ok_json(state.agents.clone()));
        }
        if let Some(id) = path.strip_prefix("/api/session/") {
            // the O(1) probe the liveness consult falls back to: a known
            // live session answers, an unknown one 404s by name
            return Ok(if roles().any(|r| r.session == id) {
                ok_json(json!({"data": {"id": id}}).to_string())
            } else {
                plain(
                    StatusCode::NOT_FOUND,
                    "session not found — the serve may have compacted",
                )
            });
        }
        return Ok(plain(StatusCode::NOT_FOUND, "no such surface"));
    }
    if method == Method::POST {
        if let Some(id) = path
            .strip_prefix("/api/session/")
            .and_then(|rest| rest.strip_suffix("/prompt"))
        {
            return Ok(prompt_door(state, ring, id, body));
        }
        return Ok(plain(StatusCode::NOT_FOUND, "no such surface"));
    }
    Ok(plain(
        StatusCode::METHOD_NOT_ALLOWED,
        "the serve speaks GET and POST",
    ))
}

/// The v2 prompt door, validating the live OpenAPI contract exactly as the
/// serve enforces it: `text` present, `delivery == "steer"`, `id` matching
/// `^msg_`. Accepted prompts are recorded and ring the Notify.
fn prompt_door(
    state: &ServeState,
    ring: &Notify,
    session: &str,
    body: Bytes,
) -> Response<Full<Bytes>> {
    let Ok(v) = serde_json::from_slice::<Value>(&body) else {
        state.refuse(format!("{session}: prompt body is not JSON"));
        return plain(StatusCode::BAD_REQUEST, "prompt body must be JSON");
    };
    let text = v.get("text").and_then(Value::as_str).unwrap_or("");
    let delivery = v.get("delivery").and_then(Value::as_str).unwrap_or("");
    let id = v.get("id").and_then(Value::as_str).unwrap_or("");
    if text.is_empty() {
        state.refuse(format!("{session}: prompt carries no text"));
        return plain(StatusCode::BAD_REQUEST, "prompt must carry text");
    }
    if delivery != "steer" {
        state.refuse(format!(
            "{session}: delivery must be 'steer', got '{delivery}'"
        ));
        return plain(StatusCode::BAD_REQUEST, "delivery must be steer");
    }
    if !id.starts_with("msg_") {
        state.refuse(format!(
            "{session}: the live OpenAPI pins the prompt id to ^msg_, got '{id}'"
        ));
        return plain(StatusCode::BAD_REQUEST, "prompt id must match ^msg_");
    }
    state.prompts.lock().unwrap().push(PromptHit {
        session: session.to_string(),
        id: id.to_string(),
        text: text.to_string(),
    });
    ring.notify_one();
    ok_json(json!({"data": {"id": id}}).to_string())
}

// -- the mock chorux room ----------------------------------------------------

/// One handle-bearing call the room's `/mcp` door saw: the upstream
/// `Mcp-Session-Id` it rode (the claim), the tool, the handle, the
/// `seatSession` the mouth stamped on a join, the invoking `_meta` session,
/// and the text.
#[derive(Clone, Debug)]
struct RoomCall {
    sid: String,
    tool: String,
    handle: String,
    seat_session: Option<String>,
    meta_session: Option<String>,
    text: Option<String>,
}

struct RoomState {
    calls: Mutex<Vec<RoomCall>>,
    /// Every `Mcp-Session-Id` the room minted at an initialize.
    issued: Mutex<Vec<String>>,
    next: AtomicU64,
}

/// ONE mock chorux room: every `initialize` mints a fresh unique
/// `Mcp-Session-Id` (`claim-<n>`); every `join`/`say` is recorded with the
/// claim it rode and the facts it carried.
async fn mock_chorux_room() -> (String, Arc<RoomState>) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind mock chorux room");
    let port = listener.local_addr().unwrap().port();
    let state = Arc::new(RoomState {
        calls: Mutex::new(Vec::new()),
        issued: Mutex::new(Vec::new()),
        next: AtomicU64::new(1),
    });
    let state2 = state.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let state = state2.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let state = state.clone();
                    async move {
                        let method = req.method().clone();
                        let path = req.uri().path().to_string();
                        let carried = req
                            .headers()
                            .get("mcp-session-id")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("-")
                            .to_string();
                        let body = req
                            .collect()
                            .await
                            .map(|c| c.to_bytes())
                            .unwrap_or_default();
                        room_door(&state, method, path, carried, body).await
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });
    (format!("http://127.0.0.1:{port}"), state)
}

/// The room's one MCP door.
async fn room_door(
    state: &RoomState,
    method: Method,
    path: String,
    carried: String,
    body: Bytes,
) -> Result<Response<Full<Bytes>>, Infallible> {
    if method != Method::POST || path != "/mcp" {
        return Ok(plain(
            StatusCode::NOT_FOUND,
            "the room's MCP door is POST /mcp",
        ));
    }
    let Ok(v) = serde_json::from_slice::<Value>(&body) else {
        return Ok(plain(StatusCode::BAD_REQUEST, "not JSON-RPC"));
    };
    let id = v.get("id").cloned().unwrap_or(Value::Null);
    match v.get("method").and_then(Value::as_str).unwrap_or("") {
        "initialize" => {
            let n = state.next.fetch_add(1, Ordering::SeqCst);
            let sid = format!("claim-{n}");
            state.issued.lock().unwrap().push(sid.clone());
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json")
                .header("mcp-session-id", sid.as_str())
                .body(Full::new(Bytes::from(
                    json!({
                        "jsonrpc": "2.0", "id": id,
                        "result": {
                            "protocolVersion": "2025-06-18",
                            "capabilities": {},
                            "serverInfo": {"name": "mock-chorux-room"}
                        }
                    })
                    .to_string(),
                )))
                .expect("static response builds"))
        }
        "notifications/initialized" => Ok(Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(Full::new(Bytes::new()))
            .expect("static response builds")),
        "tools/call" => {
            let args = v.pointer("/params/arguments").cloned().unwrap_or(Value::Null);
            // the _meta session id: chained `.get`s, never a JSON Pointer
            // (the key's `/` would split) — the same law the ear itself reads
            let meta_session = v
                .get("params")
                .and_then(|p| p.get("_meta"))
                .and_then(|m| m.get("ai.opencode/sessionID"))
                .and_then(Value::as_str)
                .map(str::to_string);
            state.calls.lock().unwrap().push(RoomCall {
                sid: carried,
                tool: v
                    .pointer("/params/name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                handle: args
                    .get("handle")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                seat_session: args
                    .get("seatSession")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                meta_session,
                text: args.get("text").and_then(Value::as_str).map(str::to_string),
            });
            Ok(ok_json(
                json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": {"content": [{"type": "text", "text": "{\"ok\":true}"}]}
                })
                .to_string(),
            ))
        }
        other => Ok(plain(
            StatusCode::NOT_FOUND,
            &format!("unexpected JSON-RPC method: {other}"),
        )),
    }
}

/// The room's record of one tool call from one handle.
fn call_of(room: &RoomState, tool: &str, handle: &str) -> RoomCall {
    let calls = room.calls.lock().unwrap();
    let found = calls
        .iter()
        .find(|c| c.tool == tool && c.handle == handle)
        .cloned();
    found.unwrap_or_else(|| panic!("no recorded {tool} from @{handle}: {calls:?}"))
}

// -- the whole stack, as the deployment wires it -----------------------------

/// ONE pod stack: the mock OpenCode v2 serve (four role sessions), the
/// mock chorux room, and ONE chorux-ear mouth whose `Claims` are attested
/// by the pod's serve and whose upstream is the room.
struct PodStack {
    room_base: String,
    mouth_port: u16,
    adapter: Arc<dyn HarnessAdapter>,
    claims: Arc<Claims>,
    serve: Arc<ServeState>,
    ring: Arc<Notify>,
    room: Arc<RoomState>,
}

async fn pod_stack() -> PodStack {
    let (serve_base, serve, ring) = mock_opencode_serve().await;
    let (room_base, room) = mock_chorux_room().await;
    let adapter = build_serve_adapter(&serve_base);
    let claims = Arc::new(Claims::new(
        seats::Registry::new(
            seats::Decay::new(Duration::from_secs(86_400), Duration::from_secs(604_800))
                .expect("docs/14's stated durations"),
            None,
        ),
        vec![adapter.clone()],
        reqwest::Client::new(),
    ));
    let (mouth_port, _task) = bind_mouth(
        &MouthSpec {
            port: 0,
            upstream: room_base.clone(),
            ..Default::default()
        },
        MouthState::new(BudgetPolicy::standard(), claims.clone()),
    )
    .await
    .expect("bind the pod's one mouth");
    PodStack {
        room_base,
        mouth_port,
        adapter,
        claims,
        serve,
        ring,
        room,
    }
}

/// The production constructor, env and all. `OPENCODE_SERVER_PASSWORD` is
/// process-global and sibling adapter tests remove/restore it under their
/// own lock — re-set and retry (bounded, no sleeps) so a crossing removal
/// never fails this build.
fn build_serve_adapter(base: &str) -> Arc<dyn HarnessAdapter> {
    let _env = crate::testnet::ENV_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let prev = std::env::var_os("OPENCODE_SERVER_PASSWORD");
    std::env::set_var("OPENCODE_SERVER_PASSWORD", "pod-test-pw");
    let built = opencode_serve::build(base);
    match prev {
        Some(v) => std::env::set_var("OPENCODE_SERVER_PASSWORD", v),
        None => std::env::remove_var("OPENCODE_SERVER_PASSWORD"),
    }
    Arc::from(built.unwrap_or_else(|e| panic!("opencode-serve failed to build against {base}: {e}")))
}

/// One role's tool call through the mouth — the exact OpenCode v2 shape:
/// bare handle (zero `/ses_` suffix), ZERO `seatSession` argument, the
/// invoking session named ONLY by `params._meta["ai.opencode/sessionID"]`.
async fn role_call(mouth_port: u16, tool: &str, r: &Role, text: Option<&str>) -> String {
    let mut arguments = json!({"group": GROUP, "handle": r.handle});
    if let Some(t) = text {
        arguments["text"] = json!(t);
    }
    let body = json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {
            "name": tool,
            "arguments": arguments,
            "_meta": {"ai.opencode/sessionID": r.session}
        }
    })
    .to_string();
    reqwest::Client::new()
        .post(format!("http://127.0.0.1:{mouth_port}/mcp"))
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .body(body)
        .send()
        .await
        .expect("the mouth answered")
        .text()
        .await
        .unwrap_or_default()
}

/// All four roles join, then all four speak, CONCURRENTLY through the one
/// mouth — the multi-agent rush a pod's shared MCP transport produces.
async fn self_seat_concurrently(stack: &PodStack) {
    let joins = tokio::time::timeout(
        TIMEOUT,
        join_all(roles().map(|r| role_call(stack.mouth_port, "join", r, None))),
    )
    .await
    .expect("all four joins carried within the bound");
    for (r, resp) in roles().zip(joins) {
        assert!(!resp.contains("isError"), "@{} join carried: {resp}", r.handle);
    }
    let says = tokio::time::timeout(
        TIMEOUT,
        join_all(
            roles().map(|r| role_call(stack.mouth_port, "say", r, Some(say_text(r.handle)))),
        ),
    )
    .await
    .expect("all four says carried within the bound");
    for (r, resp) in roles().zip(says) {
        assert!(!resp.contains("isError"), "@{} say carried: {resp}", r.handle);
    }
}

// -- the tests ----------------------------------------------------------------

/// The pod's own reading of itself: `inspect_sessions()` returns all four
/// roles with their exact `agent` and `metadata` facts preserved — the
/// session list is the role table the pod's seats are wired from.
#[tokio::test]
async fn inspect_sessions_returns_all_four_roles_with_exact_facts() {
    let (serve_base, serve, _ring) = mock_opencode_serve().await;

    // the concrete instance the pod-role surface lives on (`build()` erases
    // the type behind the adapter trait)
    let inspector = OpencodeServe::for_tests(&serve_base, "pod-test-pw");
    let sessions = inspector
        .inspect_sessions()
        .await
        .expect("the v2 session list must read as the pod's role table");
    assert_eq!(sessions.len(), 4, "roles: {sessions:?}");
    for r in roles() {
        let s = sessions.iter().find(|s| s.id == r.session).unwrap_or_else(|| {
            panic!("role @{} (id {}) missing: {sessions:?}", r.handle, r.session)
        });
        assert_eq!(
            s.agent.as_deref(),
            Some(r.handle),
            "@{}: the pod role the session runs as",
            r.handle
        );
        assert_eq!(
            s.metadata,
            Some(json!({"role": r.handle, "displayName": r.display})),
            "@{}: the session's own facts, verbatim",
            r.handle
        );
    }

    // the pod's role catalogue is hosted too — the same v2-only surface the
    // agent list reads, carrying all four roles
    let agents: Value = serde_json::from_str(
        &reqwest::Client::new()
            .get(format!("{serve_base}/api/agent"))
            .send()
            .await
            .expect("the agent catalogue answers")
            .text()
            .await
            .expect("the agent catalogue answers with a body"),
    )
    .expect("the agent catalogue is JSON");
    let names: Vec<&str> = agents
        .pointer("/data")
        .and_then(Value::as_array)
        .expect("the catalogue's data array")
        .iter()
        .filter_map(|a| a.get("name").and_then(Value::as_str))
        .collect();
    assert_eq!(names.len(), 4, "the pod hosts four roles: {agents}");
    for r in roles() {
        assert!(names.contains(&r.handle), "@{} is in the catalogue", r.handle);
    }

    // inspection is a read: no prompts, no refusals
    assert!(serve.prompts.lock().unwrap().is_empty());
    assert!(serve.violations.lock().unwrap().is_empty());
}

/// The card's own scenario: four concurrent role sessions share ONE pod and
/// ONE mouth. All four join — bare handles, `_meta`-named sessions only —
/// and the room sees FOUR distinct `Mcp-Session-Id` claims, each join
/// stamped with its own durable id; all four then speak, and each say rides
/// ONLY its own claim. Zero cross-role bleed.
#[tokio::test]
async fn four_roles_self_seat_concurrently_each_riding_its_own_claim() {
    let stack = pod_stack().await;
    self_seat_concurrently(&stack).await;

    // the room minted exactly four claims — one per role session, nothing
    // else — and they are claim-1..claim-4, all distinct
    let issued = stack.room.issued.lock().unwrap().clone();
    assert_eq!(issued.len(), 4, "one claim per role session: {issued:?}");
    let mut distinct: std::collections::HashSet<String> = issued.iter().cloned().collect();
    assert_eq!(distinct.len(), 4, "four distinct claims: {issued:?}");
    for n in 1..=4u32 {
        let want = format!("claim-{n}");
        assert!(distinct.remove(&want), "the room named {want}: {issued:?}");
    }

    // each role's join and say rode the SAME claim, and the four claims are
    // pairwise distinct — no role ever rode another's connection
    let mut claims_by_role: Vec<(&str, String)> = Vec::new();
    for r in roles() {
        let join = call_of(&stack.room, "join", r.handle);
        let say = call_of(&stack.room, "say", r.handle);
        assert!(
            issued.contains(&join.sid),
            "@{} rode a claim the room minted: {join:?}",
            r.handle
        );
        assert_eq!(
            join.sid, say.sid,
            "@{}: its say rode its own join's claim",
            r.handle
        );
        // the join the mouth carried stamps the INVOKING session's durable
        // id — the registry's revival key — and the `_meta` rode verbatim
        assert_eq!(
            join.seat_session.as_deref(),
            Some(r.session),
            "@{}: the mouth stamped its durable id into the join",
            r.handle
        );
        assert_eq!(
            join.meta_session.as_deref(),
            Some(r.session),
            "@{}: the _meta session rode verbatim",
            r.handle
        );
        assert_eq!(
            say.meta_session.as_deref(),
            Some(r.session),
            "@{}: the say named its invoking session through _meta alone",
            r.handle
        );
        assert_eq!(
            say.text.as_deref(),
            Some(say_text(r.handle)),
            "@{}: the say text rode verbatim",
            r.handle
        );
        assert!(
            say.seat_session.is_none(),
            "@{}: a say carries no seatSession — the handle is bare",
            r.handle
        );
        claims_by_role.push((r.handle, join.sid.clone()));
    }
    let sids: std::collections::HashSet<&str> =
        claims_by_role.iter().map(|(_, s)| s.as_str()).collect();
    assert_eq!(
        sids.len(),
        4,
        "zero cross-role claim collision: {claims_by_role:?}"
    );

    // the ear's own registry holds the four sessions apart, each seated
    // under its bare handle in the one scope
    {
        let reg = stack.claims.registry();
        let seated_in_scope = reg
            .seats()
            .filter(|s| s.universe == stack.room_base && s.room == GROUP)
            .count();
        assert_eq!(seated_in_scope, 4, "four seats, one scope");
        for r in roles() {
            let seat = reg
                .seat_in(&stack.room_base, GROUP, r.session)
                .unwrap_or_else(|| panic!("@{} ({}) never seated", r.handle, r.session));
            assert_eq!(seat.handle.name, r.handle, "@{} seated as itself", r.handle);
            assert!(seat.bare_handle, "@{} seated as a bare handle", r.handle);
        }
    }

    // this half is speech, not wakes: the pod saw no prompts and no refusals
    assert!(stack.serve.prompts.lock().unwrap().is_empty());
    assert!(stack.serve.violations.lock().unwrap().is_empty());
}

/// Wake isolation: a room line addressed ONLY to @accountant crosses the
/// production `deliver_to_seats` path — gated exactly as the ear gates a
/// live line, liveness-consulted, quoted-provenance frame and all — and
/// ONLY ses_acct_02 is poked: one steer prompt with a `^msg_` id, zero
/// prompts to the other three roles.
#[tokio::test]
async fn a_room_mention_wakes_only_the_addressed_role() {
    let stack = pod_stack().await;
    self_seat_concurrently(&stack).await;

    let budgets = Arc::new(Mutex::new(budget::Budgets::new(budget::Budget {
        burst: 10,
        refill_per_day: 1,
    })));
    let dedup = Arc::new(Mutex::new(DedupRings::default()));
    let elder_probes = ElderProbes::new(
        Duration::from_secs(300),
        Retirement::new(3, Duration::from_secs(3_600)).expect("retirement"),
    );
    let dir = std::env::temp_dir().join(format!("chorux-pod-wake-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("wake state dir");
    let dead = dir.join("dead.jsonl");
    let retired = dir.join("retired.jsonl");

    let event = json!({
        "id": 9001,
        "handle": "operator",
        "at": "2026-12-05T10:00:00Z",
        "text": "hey @accountant please close the books before standup"
    });
    deliver_to_seats(
        &event,
        &stack.room_base,
        GROUP,
        &stack.claims,
        std::slice::from_ref(&stack.adapter),
        &budgets,
        &dedup,
        &elder_probes,
        &dead,
        &retired,
        &dir,
        session::now_ms(),
    )
    .await;

    // the wake prompt landed — awaited on the serve's ring, bounded
    tokio::time::timeout(TIMEOUT, stack.ring.notified())
        .await
        .expect("the accountant's wake prompt rang the serve");

    let prompts = stack.serve.prompts.lock().unwrap().clone();
    assert_eq!(prompts.len(), 1, "exactly one seat is poked: {prompts:?}");
    assert_eq!(
        prompts[0].session, "ses_acct_02",
        "the ADDRESSED seat, by session id: {prompts:?}"
    );
    assert!(
        prompts[0].id.starts_with("msg_"),
        "the live OpenAPI pins the steer prompt id to ^msg_: {prompts:?}"
    );
    assert!(
        prompts[0].text.contains("room line from operator:"),
        "the poke is the room line QUOTED (provenance in): {prompts:?}"
    );
    assert!(
        prompts[0]
            .text
            .contains("hey @accountant please close the books"),
        "the line itself, verbatim: {prompts:?}"
    );
    // zero cross-role wake leak: nobody else was poked
    for other in ["ses_admin_01", "ses_biz_03", "ses_sec_04"] {
        assert!(
            !prompts.iter().any(|p| p.session == other),
            "@{other} must not hear the accountant's mention: {prompts:?}"
        );
    }
    // nothing dead-lettered, nothing refused at the door
    assert!(!dead.exists(), "the wake landed — nothing dead-lettered");
    assert!(stack.serve.violations.lock().unwrap().is_empty());
}

/// The v2 steer-prompt keys: re-delivering the exact same prompt to ONE
/// session folds to the IDENTICAL `msg_…` idempotency key (OpenCode v2
/// treats a duplicate id on the same session as one idempotent retry),
/// while the SAME broadcast text waking TWO roles carries DISTINCT keys —
/// cross-session id reuse is exactly the 409 OpenCode v2 refuses.
#[tokio::test]
async fn wake_keys_fold_per_session_and_split_across_roles() {
    let (serve_base, serve, ring) = mock_opencode_serve().await;
    let adapter = build_serve_adapter(&serve_base);
    let dir = std::env::temp_dir().join(format!("chorux-pod-keys-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("keys state dir");
    let dead = dir.join("dead.jsonl");

    let event = json!({
        "handle": "operator",
        "at": "2026-12-05T10:05:00Z",
        "text": "@all hands: weekly pod sync"
    });
    let frame = "room line from operator: @all hands: weekly pod sync";

    // the same prompt, twice, to the accountant: one key
    adapter
        .deliver_to("ses_acct_02", &event, frame, &dead)
        .await;
    tokio::time::timeout(TIMEOUT, ring.notified())
        .await
        .expect("the first prompt rang the serve");
    adapter
        .deliver_to("ses_acct_02", &event, frame, &dead)
        .await;
    tokio::time::timeout(TIMEOUT, ring.notified())
        .await
        .expect("the re-delivery rang the serve too");

    // the SAME broadcast text to the admin: a different session, so a
    // different key
    adapter
        .deliver_to("ses_admin_01", &event, frame, &dead)
        .await;
    tokio::time::timeout(TIMEOUT, ring.notified())
        .await
        .expect("the admin's prompt rang the serve");

    let prompts = serve.prompts.lock().unwrap().clone();
    assert_eq!(prompts.len(), 3, "three prompts, three pokes: {prompts:?}");
    let acct: Vec<&PromptHit> = prompts
        .iter()
        .filter(|p| p.session == "ses_acct_02")
        .collect();
    assert_eq!(acct.len(), 2, "the accountant was poked twice: {prompts:?}");
    assert!(
        acct[0].id.starts_with("msg_"),
        "the idempotency key matches ^msg_: {prompts:?}"
    );
    assert_eq!(
        acct[0].id, acct[1].id,
        "a re-delivery folds to the SAME idempotency key: {prompts:?}"
    );
    let admin = prompts
        .iter()
        .find(|p| p.session == "ses_admin_01")
        .expect("the admin's prompt");
    assert_ne!(
        admin.id, acct[0].id,
        "the same broadcast waking two roles carries DISTINCT keys — OpenCode v2 409s an id reused across sessions: {prompts:?}"
    );
    assert!(
        admin.id.starts_with("msg_"),
        "every key matches ^msg_: {prompts:?}"
    );
    for p in &prompts {
        assert_eq!(
            p.text, frame,
            "the prompt text is the quoted frame, verbatim: {prompts:?}"
        );
    }
    assert!(!dead.exists(), "every prompt landed — nothing dead-lettered");
    assert!(serve.violations.lock().unwrap().is_empty());
}

/// Multi-role pod UAT: `sayTo` + `pulse` direct-reply isolation.
/// All four roles self-seat concurrently through ONE mouth (`:18099`).
/// When `admin` sends `sayTo(to="accountant")` and every role calls `pulse`,
/// each role's `pulse` MUST ride THAT role's exact upstream `Mcp-Session-Id`
/// (matching its `join` claim), never the pass-through connection and never
/// another role's claim — so `McpDialogueTransport.drain(group, session)`
/// delivers `directReplies` exclusively to the addressed role.
async fn post_mouth_json(client: &reqwest::Client, mouth_port: u16, body: &Value) -> String {
    client
        .post(format!("http://127.0.0.1:{mouth_port}/mcp"))
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .body(body.to_string())
        .send()
        .await
        .expect("the mouth answered")
        .text()
        .await
        .expect("body text")
}

#[tokio::test]
async fn multi_role_sayto_and_pulse_each_ride_own_claim_with_zero_cross_role_bleed() {
    let stack = pod_stack().await;
    let client = reqwest::Client::new();

    // 1. All four roles self-seat concurrently via bare handle + `_meta`
    let joins = join_all(roles().map(|r| {
        let c = client.clone();
        let port = stack.mouth_port;
        async move {
            let body = json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {
                    "name": "join",
                    "arguments": {"group": GROUP, "handle": r.handle},
                    "_meta": {"ai.opencode/sessionID": r.session}
                }
            });
            let text = post_mouth_json(&c, port, &body).await;
            assert!(!text.contains("isError"), "join refused for @{}: {text}", r.handle);
        }
    }))
    .await;
    assert_eq!(joins.len(), 4);

    // 2. admin sends a 1-to-1 sayTo addressed to accountant
    let say_to = json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": {
            "name": "sayTo",
            "arguments": {
                "group": GROUP,
                "handle": "admin",
                "to": "accountant",
                "text": "R20-R23 full wording (off-wall)"
            },
            "_meta": {"ai.opencode/sessionID": "ses_admin_01"}
        }
    });
    let st_resp = post_mouth_json(&client, stack.mouth_port, &say_to).await;
    assert!(!st_resp.contains("isError"), "sayTo refused: {st_resp}");

    // 3. Every role calls `pulse(group)` carrying only its `_meta` session id
    for r in roles() {
        let p = json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {
                "name": "pulse",
                "arguments": {"group": GROUP},
                "_meta": {"ai.opencode/sessionID": r.session}
            }
        });
        let p_resp = post_mouth_json(&client, stack.mouth_port, &p).await;
        assert!(!p_resp.contains("isError"), "pulse refused for @{}: {p_resp}", r.handle);
    }

    // 4. Verify each role's `pulse` rode THAT role's exact `join` claim `Mcp-Session-Id`
    let calls = stack.room.calls.lock().unwrap().clone();
    for r in roles() {
        let join_call = call_of(&stack.room, "join", r.handle);
        let pulse_call = calls
            .iter()
            .find(|c| c.tool == "pulse" && c.meta_session.as_deref() == Some(r.session))
            .unwrap_or_else(|| panic!("no pulse recorded for @{}: {calls:?}", r.handle));
        assert!(
            !pulse_call.sid.is_empty(),
            "@{} pulse rode empty pass-through sid instead of claim {}",
            r.handle,
            join_call.sid
        );
        assert_eq!(
            pulse_call.sid, join_call.sid,
            "@{} pulse MUST ride its own claim sid ({}) so directReplies drain exclusively to it",
            r.handle, join_call.sid
        );
    }
    let admin_join = call_of(&stack.room, "join", "admin");
    let admin_sayto = call_of(&stack.room, "sayTo", "admin");
    assert_eq!(admin_sayto.sid, admin_join.sid);
}
