//! poll.rs — the LISTEN act for seats that cannot hold a stream, absorbed
//! from paw/pi-ear.py (the python retirement). Plain
//! request/response MCP: initialize handshake once per session, `pulse`
//! every N seconds. `pulse` refuses a group nobody joined, so each ear JOINS
//! its room itself, once per MCP session, BEFORE its first pulse — under its
//! OWN `@handle`, never the agent's: seat claims are exclusive per handle
//! (`SeatClaims::join` overwrites the claim), so joining as the agent would
//! lock that mouth out, which is exactly what joining as itself avoids. A
//! tool-level refusal such as `no such group` stays loud rather than
//! becoming a fake empty pulse. Cursor = newest `at` delivered — catch-up once on first
//! boot, never a redelivery after. The cursor keys per seat: a lane seat and a session seat of the same room never resume
//! each other's stream, and a legacy un-keyed cursor seeds the keyed file
//! once on upgrade. The pattern measured as the only one
//! tunnels and resource-constrained hardware both survive.

use std::fmt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::adapters::append_jsonl;
use crate::{
    drift, framed, gate, migrate_cursor, poke_drift, poll_cursor_file, Band, Config, WakeSink,
};

pub struct McpClient {
    base: String,
    client: reqwest::Client,
    /// Server-issued transport session. MCP makes this optional, so presence
    /// is ownership, never a proxy for handshake completion.
    session: Option<String>,
    /// A valid initialize response arrived (possibly without a session id).
    initialized: bool,
    /// notifications/initialized also succeeded; pulses may now begin.
    ready: bool,
    next_id: u64,
}

/// Only a 404 on a request that carried an established MCP session proves
/// session loss. A malformed pulse, proxy failure, or other HTTP error says
/// nothing about the session and must not manufacture a replacement.
#[derive(Debug)]
pub(crate) enum PollError {
    SessionLost(String),
    Other(String),
}

impl PollError {
    fn other(message: impl Into<String>) -> Self {
        Self::Other(message.into())
    }
}

impl fmt::Display for PollError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SessionLost(message) | Self::Other(message) => f.write_str(message),
        }
    }
}

impl McpClient {
    pub fn new(base: &str) -> McpClient {
        McpClient {
            base: base.trim_end_matches('/').to_string(),
            client: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(15))
                .read_timeout(Duration::from_secs(15))
                .timeout(Duration::from_secs(30))
                .pool_idle_timeout(Duration::from_secs(60))
                .build()
                .expect("reqwest client build"),
            session: None,
            initialized: false,
            ready: false,
            next_id: 0,
        }
    }

    fn bump(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    fn is_ready(&self) -> bool {
        self.ready
    }

    /// The server has already forgotten this session (HTTP 404), so there is
    /// nothing useful left to DELETE. The next breath performs one fresh hello.
    fn forget_lost_session(&mut self) {
        self.session = None;
        self.initialized = false;
        self.ready = false;
    }

    fn reset_handshake(&mut self) {
        self.session = None;
        self.initialized = false;
        self.ready = false;
    }

    async fn post(&mut self, payload: &Value) -> Result<Option<Value>, PollError> {
        let had_session = self.session.is_some();
        let mut req = self
            .client
            .post(format!("{}/mcp", self.base))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .body(
                serde_json::to_string(payload)
                    .map_err(|e| PollError::other(format!("encode: {e}")))?,
            );
        if let Some(sid) = &self.session {
            req = req.header("mcp-session-id", sid);
        }
        let res = req
            .send()
            .await
            .map_err(|e| PollError::other(format!("post: {e}")))?;
        let status = res.status();
        let session_header = res
            .headers()
            .get("mcp-session-id")
            .and_then(|sid| sid.to_str().ok())
            .map(str::to_string);
        // Own a newly issued id BEFORE reading the body. A truncated 200 must
        // be followed by DELETE on retry, never by an orphaned second hello.
        if status.is_success() {
            if let Some(sid) = session_header {
                self.session = Some(sid);
            }
        }
        let raw = res.text().await;
        if !status.is_success() {
            if had_session && status == reqwest::StatusCode::NOT_FOUND {
                let detail = raw
                    .as_deref()
                    .unwrap_or("response body unreadable")
                    .chars()
                    .take(300)
                    .collect::<String>();
                return Err(PollError::SessionLost(format!(
                    "MCP session lost: http {status}: {detail}"
                )));
            }
            let raw = raw.map_err(|e| PollError::other(format!("http {status}; body: {e}")))?;
            return Err(PollError::Other(format!(
                "http {status}: {}",
                raw.chars().take(300).collect::<String>()
            )));
        }
        let raw = raw.map_err(|e| PollError::other(format!("body: {e}")))?;
        Ok(find_id_result(&raw, payload))
    }

    /// Close the live session before replacing it. Failure retains the old id
    /// and refuses the replacement loudly: guessing a second session while the
    /// first may still be live is exactly the leak this lifecycle forbids.
    pub async fn close(&mut self) -> Result<(), String> {
        let Some(sid) = self.session.clone() else {
            self.initialized = false;
            self.ready = false;
            return Ok(());
        };
        let res = self
            .client
            .delete(format!("{}/mcp", self.base))
            .header("mcp-session-id", &sid)
            .send()
            .await
            .map_err(|e| format!("DELETE MCP session: {e}"))?;
        let status = res.status();
        let raw = res.text().await;
        // The status alone proves closure. A truncated success or 404 body
        // cannot un-close the server-side session and must not stay wedged.
        if status.is_success() || status == reqwest::StatusCode::NOT_FOUND {
            self.reset_handshake();
            return Ok(());
        }
        let raw = raw.map_err(|e| format!("DELETE response body: {e}"))?;
        Err(format!(
            "DELETE MCP session refused: http {status}: {}",
            raw.chars().take(300).collect::<String>()
        ))
    }

    /// Complete the handshake once, then keep that session for every pulse.
    /// A caller deliberately replacing a ready session calls close first;
    /// recovery from a 404 calls forget_lost_session because the old session
    /// no longer exists. If only the notification failed, retry THAT — not
    /// the initialize.
    pub async fn hello(&mut self, nick: &str) -> Result<(), PollError> {
        if !self.initialized {
            self.close().await.map_err(PollError::other)?;
            let init = serde_json::json!({
                "jsonrpc": "2.0", "id": self.bump(), "method": "initialize",
                "params": {
                    "protocolVersion": "2025-06-18", "capabilities": {},
                    "clientInfo": {"name": format!("chorux-ear:{nick}"), "version": crate::build_info::VERSION}
                }
            });
            let response = self
                .post(&init)
                .await?
                .ok_or_else(|| PollError::other("initialize failed (no id-matched response)"))?;
            require_initialize_result(&response)?;
            // Session ids are OPTIONAL. This flag, not self.session, proves
            // the request completed and prevents a sessionless re-hello loop.
            self.initialized = true;
        }
        let note = serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
        if let Err(err) = self.post(&note).await {
            if matches!(err, PollError::SessionLost(_)) {
                self.forget_lost_session();
            }
            return Err(err);
        }
        self.ready = true;
        Ok(())
    }

    /// Claim this ear's own seat in [group] under a durable [seat_session].
    /// Passing `seatSession` lets planes with the namespace registry (docs/02)
    /// recognize a pod restart or reconnect as a revival of the same ear
    /// lineage instead of locking the nick out for the elder horizon.
    pub async fn join(
        &mut self,
        group: &str,
        handle: &str,
        seat_session: &str,
    ) -> Result<(), PollError> {
        let req = serde_json::json!({
            "jsonrpc": "2.0", "id": self.bump(), "method": "tools/call",
            "params": {
                "name": "join",
                "arguments": {
                    "group": group,
                    "handle": handle,
                    "seatSession": seat_session
                }
            }
        });
        let r = self
            .post(&req)
            .await?
            .ok_or_else(|| PollError::other("join failed (no id-matched response)"))?;
        require_tool_text(&r, "join")?;
        Ok(())
    }

    pub async fn pulse(&mut self, group: &str) -> Result<Vec<Value>, PollError> {
        let req = serde_json::json!({
            "jsonrpc": "2.0", "id": self.bump(), "method": "tools/call",
            "params": {"name": "pulse", "arguments": {"group": group}}
        });
        let r = self
            .post(&req)
            .await?
            .ok_or_else(|| PollError::other("pulse failed (no id-matched response)"))?;
        let text = require_tool_text(&r, "pulse")?;
        let parsed: Value = serde_json::from_str(text)
            .map_err(|e| PollError::other(format!("pulse text not JSON: {e}")))?;
        Ok(parsed
            .get("recent")
            .and_then(|x| x.as_array())
            .cloned()
            .unwrap_or_default())
    }
}

/// MCP tool refusal is not an empty result. In particular, `no such group`
/// means the AGENT has not claimed this watch's room yet; it must remain a
/// loud error, never `recent=[]`. The MCP session stays intact: the claim
/// belongs to the agent's own mouth connection, not this listener.
fn require_tool_text<'a>(response: &'a Value, verb: &str) -> Result<&'a str, PollError> {
    if let Some(error) = response.get("error") {
        return Err(PollError::other(format!("{verb} refused: {error}")));
    }
    let text = response
        .pointer("/result/content/0/text")
        .and_then(|t| t.as_str())
        .ok_or_else(|| PollError::other(format!("{verb} failed (no result content[0].text)")))?;
    if response
        .pointer("/result/isError")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Err(PollError::other(format!("{verb} refused: {text}")));
    }
    Ok(text)
}

/// An ID match is transport correlation, not proof of success: JSON-RPC
/// errors and malformed replies must leave initialize incomplete so the next
/// breath closes any issued session and tries a clean handshake.
fn require_initialize_result(response: &Value) -> Result<(), PollError> {
    if let Some(error) = response.get("error") {
        return Err(PollError::other(format!("initialize refused: {error}")));
    }
    if matches!(response.get("result"), None | Some(Value::Null)) {
        return Err(PollError::other("initialize failed (no result)"));
    }
    Ok(())
}

/// pi-ear's response parse, verbatim in shape: the MCP endpoint answers
/// SSE-framed (data: blocks per response) or raw JSON; the id-matched frame
/// is the reply, everything else is ignored.
fn find_id_result(raw: &str, payload: &Value) -> Option<Value> {
    let want = payload.get("id")?.as_u64()?;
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
            if v.get("id").and_then(|i| i.as_u64()) == Some(want) {
                return Some(v);
            }
        }
    }
    if let Ok(v) = serde_json::from_str::<Value>(raw) {
        if v.get("id").and_then(|i| i.as_u64()) == Some(want) {
            return Some(v);
        }
    }
    None
}

/// The poll seat: one loop, one cursor, the same poke law as the SSE half —
/// the room line is delivered QUOTED, spooled, and enqueued for the pump
/// (which coalesces INFO and flushes ALERT instantly). Cursor advances only
/// after the tick's deliveries, so a crashed tick re-delivers at most its
/// own mentions (dead.jsonl, pump-side, holds the refusals either way).
/// A `no such group` pulse refusal is not a transient fault: it means the
/// room — and with it this seat's claim — died with a daemon roll (the
/// journal is mortal). The only remedy is joining again; rooms form on
/// arrival. Everything else is a loud-but-transient error.
fn refusal_owes_rejoin(e: &str) -> bool {
    e.contains("no such group")
}

/// The last `at` this seat's poll cursor stands on, if it ever pulsed one —
/// the poll tier's content watermark, the drift law's last-event-seen.
async fn read_cursor(f: &PathBuf) -> Option<String> {
    tokio::fs::read_to_string(f)
        .await
        .ok()
        .map(|c| c.trim().to_string())
        .filter(|c| !c.is_empty())
}

pub async fn poll_loop(cfg: &Config, spool: &PathBuf, sink: &WakeSink) {
    let handle = cfg.handle();
    // the poll cursor keys per seat, seeded once from the
    // legacy un-keyed cursor — same law as the SSE tier's file.
    let cursor_name = poll_cursor_file(&cfg.room, &handle);
    migrate_cursor(&cfg.state, &cursor_name, &format!("cursor-{}", cfg.room));
    let every = Duration::from_secs(cfg.poll_every.max(1));
    let mut mcp = McpClient::new(&cfg.base);
    eprintln!(
        "chorux-ear: polling {}/mcp pulse {} every {every:?} as @{handle}",
        cfg.base, cfg.room
    );
    eprintln!(
        "chorux-ear: drift law — roster sweep every {:?}, receipt every {:?}, dead-group line after {:?} of no journal activity; the pulsed rooms follow the seat's live claims, the configured room is the floor (stated defaults, card 892ac106)",
        drift::DRIFT_SWEEP,
        drift::RECEIPT_EVERY,
        drift::DEAD_GROUP_AFTER
    );
    // The drift law (card 892ac106): the pulsed rooms follow the seat's
    // live roster. A seat that never joined hears nothing — `pulse`
    // refuses the group — so each pulsed room is joined under the ear's
    // OWN handle, never the agent's, once per MCP session, before its
    // first pulse there. The configured room is the floor: never unpulsed.
    let mut rooms: Vec<String> = vec![cfg.room.clone()];
    let mut joined: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut armed: std::collections::HashMap<String, u64> =
        std::collections::HashMap::from([(cfg.room.clone(), gate::now_ms())]);
    let mut rang_whereabouts = false;
    let mut rang_dead: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut said_unreadable = false;
    let roster_client = match reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(60))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            eprintln!("chorux-ear: drift http client: {e}");
            std::process::exit(1);
        }
    };
    // the first breath sweeps and receipts at once: an ear armed on a room
    // the seat already left pokes and follows within one poll cycle.
    // Option<Instant> avoids panicking on Linux hosts/containers with <1h uptime.
    let mut last_sweep: Option<Instant> = None;
    let mut last_receipt: Option<Instant> = None;
    let handles = vec![handle.clone()];
    // The seat handle is DERIVED from the floor room + wake identity, never
    // equal to the wake identity and never shared between two poll ears on the
    // same pod (e.g. home room + commons): seat claims are exclusive per handle
    // (L1), so scoping by `cfg.room` prevents a pod's own ears from locking
    // each other out. The durable `base_seat` is also passed as `seatSession`
    // so pod restarts revive cleanly; if a plane holds a legacy ephemeral-UUID
    // record for `base_seat`, adopting the server's suggested nick self-heals.
    let base_seat = format!("ear/{}/{handle}", cfg.room);
    let mut seat = base_seat.clone();
    loop {
        if last_sweep.is_none_or(|t| t.elapsed() >= drift::DRIFT_SWEEP) {
            last_sweep = Some(Instant::now());
            let roster =
                drift::read_seat_roster(&roster_client, &cfg.base, &handle, &cfg.nick).await;
            let plan = drift::follow(&rooms, &cfg.room, &roster);
            for room in &plan.add {
                eprintln!(
                    "chorux-ear: one pulse for '{room}' — the seat's claim lives there (the drift law follows the roster)"
                );
                rooms.push(room.clone());
                armed.insert(room.clone(), gate::now_ms());
            }
            for room in &plan.drop {
                rooms.retain(|r| r != room);
                joined.remove(room);
                armed.remove(room);
                rang_dead.remove(room);
                eprintln!(
                    "chorux-ear: the pulse for '{room}' ends — the seat's claim left it (the drift law)"
                );
            }
            // a readable roster re-arms the unreadable line: the transition
            // is the event, one line per stretch — a Live roster answers
            // Seated/Elsewhere/Claimless, never Unknown, so the reset must
            // not live inside the Unknown arm (pinned: readable again must
            // clear the flag, and it never did)
            if !matches!(roster, drift::Roster::Unreadable { .. }) {
                said_unreadable = false;
            }
            match plan.whereabouts {
                drift::Whereabouts::Seated => {
                    if rang_whereabouts {
                        rang_whereabouts = false;
                        eprintln!(
                            "chorux-ear: the seat's claims are back in '{}' — the drift law stands down (card 892ac106)",
                            cfg.room
                        );
                    }
                }
                drift::Whereabouts::Elsewhere(list) => {
                    if !rang_whereabouts {
                        rang_whereabouts = true;
                        let line = drift::move_line(&cfg.room, &handles, &list);
                        poke_drift(&cfg.room, &handles, line, spool, sink).await;
                    }
                }
                drift::Whereabouts::Claimless(lifecycle) => {
                    if !rang_whereabouts {
                        rang_whereabouts = true;
                        let line = drift::claimless_line(&cfg.room, &handles, &lifecycle);
                        poke_drift(&cfg.room, &handles, line, spool, sink).await;
                    }
                }
                drift::Whereabouts::Unknown => {
                    if let drift::Roster::Unreadable { why } = &roster {
                        if !said_unreadable {
                            said_unreadable = true;
                            eprintln!(
                                "chorux-ear: the seat's roster is unreadable — {why}; the configured room '{}' stays pulsed as the floor and the journal-silence detector still watches (card 892ac106)",
                                cfg.room
                            );
                        }
                    }
                }
            }
        }
        if last_receipt.is_none_or(|t| t.elapsed() >= drift::RECEIPT_EVERY) {
            last_receipt = Some(Instant::now());
            let now = gate::now_ms();
            for room in rooms.clone() {
                let cursor_file = cfg.state.join(poll_cursor_file(&room, &handle));
                let pulse = drift::Pulse {
                    last_event_at: read_cursor(&cursor_file).await,
                    armed_at_ms: armed.get(&room).copied().unwrap_or(0),
                };
                match drift::verdict(&pulse, now, drift::DEAD_GROUP_AFTER) {
                    drift::Verdict::Alive => {
                        rang_dead.remove(&room);
                        eprintln!("{}", drift::receipt_line(&room, &handles, &pulse));
                    }
                    drift::Verdict::Dead => {
                        let line = drift::dead_group_line(&room, &handles, &pulse);
                        eprintln!("{line}");
                        if rang_dead.insert(room.clone()) {
                            poke_drift(&room, &handles, line, spool, sink).await;
                        }
                    }
                }
            }
        }
        if !mcp.is_ready() {
            match mcp.hello(&handle).await {
                Ok(()) => {}
                Err(PollError::SessionLost(e)) => {
                    mcp.forget_lost_session();
                    joined.clear();
                    eprintln!("chorux-ear: poll: hello: {e}; one re-hello next breath");
                    tokio::time::sleep(every).await;
                    continue;
                }
                Err(PollError::Other(e)) => {
                    eprintln!("chorux-ear: poll: hello failed: {e} — retrying next breath");
                    tokio::time::sleep(every).await;
                    continue;
                }
            }
        }
        for room in rooms.clone() {
            if !joined.contains(&room) {
                match mcp.join(&room, &seat, &base_seat).await {
                    Ok(()) => {
                        joined.insert(room.clone());
                        eprintln!(
                            "chorux-ear: joined {room} as @{seat} (waking on @{handle})"
                        );
                    }
                    Err(PollError::SessionLost(e)) => {
                        mcp.forget_lost_session();
                        joined.clear();
                        eprintln!("chorux-ear: poll: join: {e}; one re-hello next breath");
                        break;
                    }
                    Err(PollError::Other(e)) => {
                        if let Some(suggested) = suggested_nick_from_refusal(&e) {
                            if suggested != seat {
                                eprintln!(
                                    "chorux-ear: poll: {e} — adopting suggested nick @{suggested} (seatSession {base_seat})"
                                );
                                seat = suggested.to_string();
                                continue;
                            }
                        }
                        eprintln!("chorux-ear: poll: {e} — retrying the join next breath");
                        continue;
                    }
                }
            }
            match mcp.pulse(&room).await {
                Ok(recent) => {
                    let cursor_file = cfg.state.join(poll_cursor_file(&room, &handle));
                    let cursor = read_cursor(&cursor_file)
                        .await
                        .unwrap_or_default();
                    let mut newest = cursor.clone();
                    for say in recent {
                        let at = say.get("at").and_then(|a| a.as_str()).unwrap_or("");
                        if at.is_empty() || at <= cursor.as_str() {
                            continue;
                        }
                        if at > newest.as_str() {
                            newest = at.to_string();
                        }
                        let text = say.get("text").and_then(|t| t.as_str()).unwrap_or("");
                        let from = say.get("handle").and_then(|h| h.as_str()).unwrap_or("?");
                        // the seat's own line is observed life (docs/14)
                        if from.eq_ignore_ascii_case(&handle)
                            || from.eq_ignore_ascii_case(&cfg.nick)
                        {
                            sink.life();
                            continue;
                        }
                        let formats = gate::extract_event_formats(&say);
                        let addr = match gate::address_with_topics(
                            text,
                            &formats,
                            &handle,
                            &cfg.nick,
                            &cfg.also,
                            &cfg.topics,
                            from,
                        ) {
                            Some(a) => a,
                            None => continue,
                        };
                        let band = if addr.alarm { Band::Alert } else { Band::Info };
                        let frame = framed(from, text);
                        eprintln!(
                            "chorux-ear: WAKE[{}] for @{handle} — {frame}",
                            band.name().to_uppercase()
                        );
                        append_jsonl(
                            spool,
                            &serde_json::json!({
                                "from": from, "at": at,
                                "wake": format!("@{handle}"),
                                "band": band.name(),
                                "text": text, "framed": frame, "source": "poll",
                            }),
                        )
                        .await;
                        let mut enriched = say.clone();
                        if let Some(obj) = enriched.as_object_mut() {
                            obj.entry("group".to_string())
                                .or_insert_with(|| Value::String(room.clone()));
                            obj.entry("seat".to_string())
                                .or_insert_with(|| Value::String(handle.clone()));
                        }
                        sink.send(addr, from, text, enriched, frame);
                    }
                    if newest != cursor {
                        let _ = tokio::fs::write(&cursor_file, &newest).await;
                    }
                }
                Err(PollError::SessionLost(e)) => {
                    mcp.forget_lost_session();
                    joined.clear();
                    eprintln!("chorux-ear: poll: {e}; one re-hello next breath");
                    break;
                }
                Err(PollError::Other(e)) => {
                    // The daemon's own refusal names the remedy — "no such group …
                    // join first". A daemon roll wipes the journal, and with it the
                    // room AND this seat's claim; retrying the pulse can never
                    // succeed, and the room can never re-form from this seat until
                    // it joins again. The join is OWED AGAIN: rooms form on
                    // arrival, so one reflexive join call re-forms the room and
                    // re-claims the seat in the same act. Retrying the pulse
                    // instead loops on the refusal forever.
                    if refusal_owes_rejoin(&e) {
                        joined.remove(&room);
                        eprintln!(
                            "chorux-ear: poll: {e}; the room was lost (a daemon restart wipes the journal) — re-joining next breath"
                        );
                    } else {
                        eprintln!(
                            "chorux-ear: poll: {e}; retaining the MCP session and retrying next breath"
                        );
                    }
                }
            }
        }
        tokio::time::sleep(every).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tools/call tool name, exactly as it reaches the wire.
    fn tool_name(payload: &Value) -> &str {
        payload
            .pointer("/params/name")
            .and_then(Value::as_str)
            .unwrap_or_default()
    }

    #[test]
    fn finds_id_matched_frame_in_sse_framed_body() {
        let payload = serde_json::json!({"jsonrpc": "2.0", "id": 7, "method": "tools/call"});
        let raw = "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":6,\"result\":{\"x\":1}}\n\ndata: {\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{\"pulse\":true}}\n\n";
        let v = find_id_result(raw, &payload).expect("id 7 frame");
        assert_eq!(v["result"]["pulse"], true);
    }

    #[test]
    fn finds_id_matched_frame_in_raw_json_body() {
        let payload = serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "initialize"});
        let raw = "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}";
        assert!(find_id_result(raw, &payload).is_some());
    }

    #[test]
    fn notification_payload_yields_none() {
        let payload = serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
        assert!(find_id_result("data: {}\n\n", &payload).is_none());
    }

    #[test]
    fn unmatched_id_yields_none() {
        let payload = serde_json::json!({"jsonrpc": "2.0", "id": 9, "method": "tools/call"});
        assert!(find_id_result("data: {\"id\":8}\n\n", &payload).is_none());
    }

    #[test]
    fn initialize_requires_a_result_not_merely_an_id_match() {
        require_initialize_result(&serde_json::json!({"id": 1, "result": {}}))
            .expect("a real initialize result");
        assert!(require_initialize_result(&serde_json::json!({
            "id": 1, "error": {"code": -32600, "message": "bad initialize"}
        }))
        .is_err());
        assert!(require_initialize_result(&serde_json::json!({"id": 1})).is_err());
        assert!(require_initialize_result(&serde_json::json!({"id": 1, "result": null})).is_err());
    }

    #[test]
    fn tool_refusal_is_never_misread_as_an_empty_room() {
        let refusal = serde_json::json!({
            "jsonrpc": "2.0", "id": 2,
            "result": {
                "content": [{"type": "text", "text": "no such group: ee-stable — join first"}],
                "isError": true
            }
        });
        let err = require_tool_text(&refusal, "pulse").expect_err("MCP refusal stays loud");
        assert!(matches!(err, PollError::Other(_)));
        assert!(err.to_string().contains("no such group: ee-stable"));

        let empty = serde_json::json!({
            "jsonrpc": "2.0", "id": 3,
            "result": {
                "content": [{"type": "text", "text": "{\"recent\":[]}"}],
                "isError": false
            }
        });
        assert_eq!(
            require_tool_text(&empty, "pulse").unwrap(),
            "{\"recent\":[]}"
        );

        let jsonrpc_error = serde_json::json!({
            "jsonrpc": "2.0", "id": 4, "error": {"code": -32602, "message": "bad group"}
        });
        assert!(require_tool_text(&jsonrpc_error, "pulse").is_err());
    }

    #[test]
    fn a_lost_room_owes_the_join_again_and_other_faults_do_not() {
        // The wipe case, verbatim from the live 0.5.1 roll loop:
        // "pulse refused: no such group: chorux-commons — join first…"
        assert!(refusal_owes_rejoin(
            "pulse refused: no such group: chorux-commons — join first (one call, reflexive)"
        ));
        assert!(refusal_owes_rejoin(
            "pulse refused: no such group: ee-dev — join first (one call, reflexive)"
        ));
        // Transient faults keep the session and only retry.
        assert!(!refusal_owes_rejoin("pulse text not JSON: expected value"));
        assert!(!refusal_owes_rejoin("transport: connection reset"));
        assert!(!refusal_owes_rejoin(""));
    }

    /// Session lifecycle, measured at the HTTP seam: malformed content and a
    /// successful retry reuse one session; deliberate replacement DELETEs it;
    /// only a 404 on that established session permits a close-free recovery.
    #[tokio::test]
    async fn malformed_pulse_reuses_session_and_replacement_closes_it() {
        use http_body_util::{BodyExt, Full};
        use hyper::body::{Bytes, Incoming};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Method, Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use std::sync::{Arc, Mutex};

        #[derive(Default)]
        struct MockState {
            initializations: usize,
            pulses: usize,
            pulse_sessions: Vec<String>,
            deleted_sessions: Vec<String>,
        }

        /// Which tool a tools/call invokes: the join is answered without
        /// entering the pulse arithmetic.
        fn is_join(payload: &Value) -> bool {
            payload.pointer("/params/name").and_then(Value::as_str) == Some("join")
        }

        fn json_response(id: Value, text: &str, session: Option<String>) -> Response<Full<Bytes>> {
            let body = serde_json::json!({
                "jsonrpc": "2.0", "id": id,
                "result": {"content": [{"type": "text", "text": text}]}
            });
            let mut response = Response::new(Full::new(Bytes::from(body.to_string())));
            if let Some(sid) = session {
                response
                    .headers_mut()
                    .insert("mcp-session-id", sid.parse().expect("test session header"));
            }
            response
        }

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(MockState::default()));
        let server_state = state.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept mock MCP connection");
                let state = server_state.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let state = state.clone();
                        async move {
                            let (parts, body) = req.into_parts();
                            let body = body.collect().await.expect("mock request body").to_bytes();
                            let session = parts
                                .headers
                                .get("mcp-session-id")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("")
                                .to_string();
                            if parts.method == Method::DELETE {
                                state.lock().unwrap().deleted_sessions.push(session);
                                return Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())));
                            }
                            let payload: Value =
                                serde_json::from_slice(&body).expect("JSON-RPC request");
                            match payload.get("method").and_then(Value::as_str) {
                                Some("initialize") => {
                                    let mut state = state.lock().unwrap();
                                    state.initializations += 1;
                                    let sid = format!("session-{}", state.initializations);
                                    drop(state);
                                    Ok(json_response(
                                        payload["id"].clone(),
                                        "initialized",
                                        Some(sid),
                                    ))
                                }
                                Some("notifications/initialized") => Ok(Response::builder()
                                    .status(StatusCode::ACCEPTED)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap()),
                                Some("tools/call") if is_join(&payload) => Ok(json_response(
                                    payload["id"].clone(),
                                    "{\"joined\":true}",
                                    None,
                                )),
                                Some("tools/call") => {
                                    let mut state = state.lock().unwrap();
                                    state.pulses += 1;
                                    state.pulse_sessions.push(session);
                                    let pulse = state.pulses;
                                    drop(state);
                                    match pulse {
                                        1 => Ok(json_response(
                                            payload["id"].clone(),
                                            "not JSON",
                                            None,
                                        )),
                                        2 => Ok(json_response(
                                            payload["id"].clone(),
                                            "{\"recent\":[]}",
                                            None,
                                        )),
                                        _ => Ok(Response::builder()
                                            .status(StatusCode::NOT_FOUND)
                                            .body(Full::new(Bytes::from("Session not found")))
                                            .unwrap()),
                                    }
                                }
                                other => panic!("unexpected JSON-RPC method: {other:?}"),
                            }
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });

        let mut mcp = McpClient::new(&format!("http://127.0.0.1:{port}"));
        mcp.hello("seat").await.expect("initial hello");
        let err = mcp
            .pulse("room")
            .await
            .expect_err("malformed pulse must fail");
        assert!(
            matches!(err, PollError::Other(_)),
            "not a lost session: {err}"
        );
        mcp.pulse("room").await.expect("retry reuses the session");
        {
            let state = state.lock().unwrap();
            assert_eq!(state.initializations, 1, "a parse error must not re-hello");
            assert!(state.deleted_sessions.is_empty(), "nothing was replaced");
            assert_eq!(state.pulse_sessions, ["session-1", "session-1"]);
        }

        mcp.close()
            .await
            .expect("close before deliberate replacement");
        mcp.hello("seat").await.expect("deliberate replacement");
        {
            let state = state.lock().unwrap();
            assert_eq!(state.initializations, 2);
            assert_eq!(
                state.deleted_sessions,
                ["session-1"],
                "old live session closed first"
            );
        }

        let err = mcp
            .pulse("room")
            .await
            .expect_err("404 loses the established session");
        assert!(
            matches!(err, PollError::SessionLost(_)),
            "genuine loss: {err}"
        );
        mcp.forget_lost_session();
        mcp.hello("seat").await.expect("one recovery hello");
        {
            let state = state.lock().unwrap();
            assert_eq!(
                state.initializations, 3,
                "404 causes exactly one new initialize"
            );
            assert_eq!(
                state.deleted_sessions,
                ["session-1"],
                "a forgotten session cannot be DELETEd again"
            );
            assert_eq!(
                state.pulse_sessions.last().map(String::as_str),
                Some("session-2")
            );
        }
        mcp.close().await.expect("explicit close");
        assert_eq!(
            state.lock().unwrap().deleted_sessions,
            ["session-1", "session-3"]
        );
    }

    /// Body reads are part of the transport, not a hidden state reset. This
    /// mock exercises the four edges the happy-path lifecycle test cannot:
    /// truncated initialize, DELETE refusal, notification failure, and a 404
    /// whose own body is truncated.
    #[tokio::test]
    async fn truncated_bodies_and_notification_retry_preserve_ownership() {
        use http_body_util::combinators::BoxBody;
        use http_body_util::{BodyExt, Full};
        use hyper::body::{Bytes, Incoming};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Method, Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use std::sync::atomic::{AtomicI64, Ordering};
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

        #[derive(Default)]
        struct MockState {
            initializations: usize,
            notifications: Vec<String>,
            deleted_sessions: Vec<String>,
            pulse_sessions: Vec<String>,
        }

        /// Which tool a tools/call invokes: the join is answered without
        /// entering the pulse arithmetic.
        fn is_join(payload: &Value) -> bool {
            payload.pointer("/params/name").and_then(Value::as_str) == Some("join")
        }

        /// A truncated body is a transport fact: the connection dies
        /// mid-message. hyper 1.12 refuses to wire a body shorter than its
        /// declared content-length (it validates and aborts before the head),
        /// so the mock cuts the CONNECTION instead: the response body carries
        /// its full declared length, and the wrapper delivers only `cut` body
        /// bytes before poisoning the write — the client receives the head,
        /// the short body, and the FIN exactly as a real truncation reads.
        /// One cut handle per connection (the service for a connection is
        /// built inside that connection's task), armed per response.
        struct TruncatingIo<S> {
            inner: S,
            head_done: bool,
            body_written: usize,
            cut: Arc<AtomicI64>,
        }
        impl<S: AsyncRead + Unpin> AsyncRead for TruncatingIo<S> {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
            }
        }
        impl<S: AsyncWrite + Unpin> AsyncWrite for TruncatingIo<S> {
            fn poll_write(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                // a write carrying a head starts a NEW response: body counting
                // restarts, so a pooled connection's later responses keep
                // their heads while their bodies are cut
                let head_end = find_head_end(buf);
                if head_end.is_some() {
                    self.head_done = true;
                    self.body_written = 0;
                }
                let body_from = match head_end {
                    Some(pos) => pos,
                    None if self.head_done => 0,
                    None => buf.len(),
                };
                let cut = self.cut.load(Ordering::SeqCst);
                let limit = if self.head_done && cut >= 0 {
                    let allowed = (cut as usize).saturating_sub(self.body_written);
                    body_from + allowed
                } else {
                    buf.len()
                };
                if limit == 0 {
                    return std::task::Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::ConnectionAborted,
                        "mock truncation: cut reached",
                    )));
                }
                let n =
                    match std::pin::Pin::new(&mut self.inner)
                        .poll_write(cx, &buf[..limit.min(buf.len())])
                    {
                        std::task::Poll::Ready(Ok(n)) => n,
                        std::task::Poll::Ready(Err(e)) => {
                            return std::task::Poll::Ready(Err(e))
                        }
                        std::task::Poll::Pending => return std::task::Poll::Pending,
                    };
                if self.head_done {
                    self.body_written += n.saturating_sub(body_from);
                }
                std::task::Poll::Ready(Ok(n))
            }
            fn poll_flush(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::pin::Pin::new(&mut self.inner).poll_flush(cx)
            }
            fn poll_shutdown(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
            }
        }
        fn find_head_end(buf: &[u8]) -> Option<usize> {
            buf.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4)
        }
        fn response(
            status: StatusCode,
            id: Value,
            session: &str,
            truncate: bool,
            cut: &Arc<AtomicI64>,
        ) -> Response<BoxBody<Bytes, std::convert::Infallible>> {
            let body = serde_json::json!({"jsonrpc": "2.0", "id": id, "result": {}}).to_string();
            if truncate {
                // the declared length is the full wire body (real + padding);
                // the connection cut delivers only the real bytes
                cut.store(body.len() as i64, Ordering::SeqCst);
                let wire = format!("{body}{}", "x".repeat(20));
                Response::builder()
                    .status(status)
                    .header("mcp-session-id", session)
                    .header("connection", "close")
                    .body(Full::new(Bytes::from(wire)).boxed())
                    .unwrap()
            } else {
                Response::builder()
                    .status(status)
                    .header("mcp-session-id", session)
                    .body(Full::new(Bytes::from(body)).boxed())
                    .unwrap()
            }
        }

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(MockState::default()));
        let server_state = state.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept mock MCP connection");
                let state = server_state.clone();
tokio::spawn(async move {
// one cut handle per connection; the service armed below
// shares it with the wrapping IO
let cut2 = Arc::new(AtomicI64::new(-1));
let io = TruncatingIo {
inner: stream,
head_done: false,
body_written: 0,
cut: cut2.clone(),
};
let service = service_fn(move |req: Request<Incoming>| {
let state = state.clone();
let cut = cut2.clone();
async move {
// every request starts uncut; a truncated response
// re-arms it before returning
cut.store(-1, Ordering::SeqCst);
let (parts, body) = req.into_parts();
                            let body = body.collect().await.expect("mock request body").to_bytes();
                            let session = parts
                                .headers
                                .get("mcp-session-id")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("")
                                .to_string();
                            if parts.method == Method::DELETE {
                                let mut state = state.lock().unwrap();
                                state.deleted_sessions.push(session.clone());
                                let delete_attempts = state
                                    .deleted_sessions
                                    .iter()
                                    .filter(|sid| *sid == "truncated-A")
                                    .count();
                                let refuse = session == "truncated-A" && delete_attempts == 1;
                                let truncated_404 =
                                    session == "truncated-A" && delete_attempts == 2;
                                drop(state);
                                let status = if refuse {
                                    StatusCode::INTERNAL_SERVER_ERROR
                                } else if truncated_404 {
                                    StatusCode::NOT_FOUND
                                } else {
                                    StatusCode::OK
                                };
                                let mut response = Response::builder().status(status);
                                if truncated_404 {
                                    response = response.header("connection", "close");
                                    // deliver 0 of the declared 20 body bytes:
                                    // the connection dies at the body's edge
                                    cut.store(0, Ordering::SeqCst);
                                }
                                return Ok::<_, Infallible>(
                                    response
                                        .body(
                                            Full::new(Bytes::from(
                                                if truncated_404 {
                                                    "x".repeat(20)
                                                } else {
                                                    String::new()
                                                },
                                            ))
                                            .boxed(),
                                        )
                                        .unwrap(),
                                );
                            }
                            let payload: Value =
                                serde_json::from_slice(&body).expect("JSON-RPC request");
                            match payload.get("method").and_then(Value::as_str) {
                                Some("initialize") => {
                                    let mut state = state.lock().unwrap();
                                    state.initializations += 1;
                                    let initialization = state.initializations;
                                    drop(state);
                                    let session = match initialization {
                                        1 => "truncated-A",
                                        2 => "session-B",
                                        _ => "session-C",
                                    };
                                    Ok(response(
                                        StatusCode::OK,
                                        payload["id"].clone(),
                                        session,
                                        initialization == 1,
                                        &cut,
                                    ))
                                }
                                Some("notifications/initialized") => {
                                    let mut state = state.lock().unwrap();
                                    state.notifications.push(session.clone());
                                    let first_b = session == "session-B"
                                        && state
                                            .notifications
                                            .iter()
                                            .filter(|sid| *sid == "session-B")
                                            .count()
                                            == 1;
                                    drop(state);
                                    Ok(Response::builder()
                                        .status(if first_b {
                                            StatusCode::INTERNAL_SERVER_ERROR
                                        } else {
                                            StatusCode::ACCEPTED
                                        })
                                        .body(
                                            Full::new(Bytes::new()).boxed(),
                                        )
                                        .unwrap())
                                }
                                Some("tools/call") if is_join(&payload) => Ok(response(
                                    StatusCode::OK,
                                    payload["id"].clone(),
                                    &session,
                                    false,
                                    &cut,
                                )),
                                Some("tools/call") => {
                                    state.lock().unwrap().pulse_sessions.push(session.clone());
                                    if session == "session-B" {
                                        Ok(response(
                                            StatusCode::NOT_FOUND,
                                            payload["id"].clone(),
                                            &session,
                                            true,
                                            &cut,
                                        ))
                                    } else {
                                        let body = serde_json::json!({
                                            "jsonrpc": "2.0", "id": payload["id"],
                                            "result": {"content": [{
                                                "type": "text", "text": "{\"recent\":[]}"
                                            }]}
                                        });
                                        Ok(Response::new(
                                            Full::new(Bytes::from(body.to_string())).boxed(),
                                        ))
                                    }
                                }
                                other => panic!("unexpected JSON-RPC method: {other:?}"),
                            }
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(io), service)
                        .await;
                });
            }
        });

        let mut mcp = McpClient::new(&format!("http://127.0.0.1:{port}"));
        mcp.hello("seat")
            .await
            .expect_err("truncated initialize body fails");
        assert_eq!(mcp.session.as_deref(), Some("truncated-A"));
        assert!(!mcp.initialized);

        mcp.hello("seat")
            .await
            .expect_err("DELETE refusal fails loud");
        {
            let state = state.lock().unwrap();
            assert_eq!(
                state.initializations, 1,
                "refused DELETE permits no new hello"
            );
            assert_eq!(state.deleted_sessions, ["truncated-A"]);
        }

        mcp.hello("seat")
            .await
            .expect_err("first notification fails after successful initialize");
        assert_eq!(state.lock().unwrap().initializations, 2);
        assert!(!mcp.ready);
        mcp.hello("seat")
            .await
            .expect("retry only the notification");
        {
            let state = state.lock().unwrap();
            assert_eq!(
                state.initializations, 2,
                "notification retry is not a re-hello"
            );
            assert_eq!(state.notifications, ["session-B", "session-B"]);
        }

        let err = mcp
            .pulse("room")
            .await
            .expect_err("truncated 404 still proves session loss");
        assert!(matches!(err, PollError::SessionLost(_)), "{err}");
        mcp.forget_lost_session();
        mcp.hello("seat")
            .await
            .expect("recover the forgotten session");
        mcp.pulse("room").await.expect("new session pulses");
        {
            let state = state.lock().unwrap();
            assert_eq!(state.initializations, 3);
            assert_eq!(
                state.deleted_sessions,
                ["truncated-A", "truncated-A"],
                "the server-forgotten B session is not DELETEd"
            );
            assert_eq!(state.pulse_sessions, ["session-B", "session-C"]);
            assert_eq!(state.notifications, ["session-B", "session-B", "session-C"]);
        }
    }

    /// MCP session ids are optional. Readiness, not session ownership, stops
    /// the outer loop from initializing a sessionless server every breath.
    #[tokio::test]
    async fn sessionless_server_initializes_once_and_pulses() {
        use http_body_util::{BodyExt, Full};
        use hyper::body::{Bytes, Incoming};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use std::sync::{Arc, Mutex};

        #[derive(Default)]
        struct MockState {
            initializations: usize,
            notifications: usize,
            pulses: usize,
            calls: Vec<String>,
            pulse_groups: Vec<String>,
        }

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(MockState::default()));
        let server_state = state.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept mock MCP connection");
                let state = server_state.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let state = state.clone();
                        async move {
                            let (_, body) = req.into_parts();
                            let body = body.collect().await.expect("mock request body").to_bytes();
                            let payload: Value =
                                serde_json::from_slice(&body).expect("JSON-RPC request");
                            match payload.get("method").and_then(Value::as_str) {
                                Some("initialize") => {
                                    state.lock().unwrap().initializations += 1;
                                    let body = serde_json::json!({
                                        "jsonrpc": "2.0", "id": payload["id"], "result": {}
                                    });
                                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(
                                        body.to_string(),
                                    ))))
                                }
                                Some("notifications/initialized") => {
                                    state.lock().unwrap().notifications += 1;
                                    Ok(Response::builder()
                                        .status(StatusCode::ACCEPTED)
                                        .body(Full::new(Bytes::new()))
                                        .unwrap())
                                }
                                Some("tools/call") if tool_name(&payload) == "join" => {
                                    state.lock().unwrap().calls.push("join".into());
                                    let body = serde_json::json!({
                                        "jsonrpc": "2.0", "id": payload["id"],
                                        "result": {"content": [{
                                            "type": "text", "text": "{\"joined\":true}"
                                        }]}
                                    });
                                    Ok(Response::new(Full::new(Bytes::from(body.to_string()))))
                                }
                                Some("tools/call") => {
                                    let mut state = state.lock().unwrap();
                                    state.pulses += 1;
                                    state.calls.push("pulse".into());
                                    state.pulse_groups.push(
                                        payload
                                            .pointer("/params/arguments/group")
                                            .and_then(Value::as_str)
                                            .unwrap_or_default()
                                            .to_string(),
                                    );
                                    drop(state);
                                    let body = serde_json::json!({
                                        "jsonrpc": "2.0", "id": payload["id"],
                                        "result": {"content": [{
                                            "type": "text", "text": "{\"recent\":[]}"
                                        }]}
                                    });
                                    Ok(Response::new(Full::new(Bytes::from(body.to_string()))))
                                }
                                other => panic!("unexpected JSON-RPC method: {other:?}"),
                            }
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });

        let mut mcp = McpClient::new(&format!("http://127.0.0.1:{port}"));
        mcp.hello("seat").await.expect("sessionless hello");
        assert!(mcp.is_ready());
        assert_eq!(mcp.session, None);
        mcp.join("room", "seat", "seat")
            .await
            .expect("the ear claims its own seat");
        mcp.pulse("room").await.expect("first sessionless pulse");
        mcp.pulse("room").await.expect("second sessionless pulse");
        let state = state.lock().unwrap();
        assert_eq!(state.initializations, 1);
        assert_eq!(state.notifications, 1);
        assert_eq!(state.pulses, 2);
        assert_eq!(
            state.calls,
            ["join", "pulse", "pulse"],
            "the join is owed before the first pulse"
        );
        assert_eq!(state.pulse_groups, ["room", "room"]);
    }

    /// The hire-loud gap this closes: `pulse` refuses a group nobody joined, so
    /// an ear that never joins hears nothing while its log looks healthy. The
    /// join must reach the wire BEFORE the first pulse, as the ear's own handle.
    #[tokio::test]
    async fn ear_joins_its_room_before_the_first_pulse() {
        use http_body_util::{BodyExt, Full};
        use hyper::body::{Bytes, Incoming};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use std::sync::{Arc, Mutex};

        #[derive(Default)]
        struct MockState {
            calls: Vec<String>,
        }

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(MockState::default()));
        let server_state = state.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept mock MCP connection");
                let state = server_state.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let state = state.clone();
                        async move {
                            let (_, body) = req.into_parts();
                            let body = body.collect().await.expect("mock request body").to_bytes();
                            let payload: Value =
                                serde_json::from_slice(&body).expect("JSON-RPC request");
                            match payload.get("method").and_then(Value::as_str) {
                                Some("initialize") => {
                                    let body = serde_json::json!({
                                        "jsonrpc": "2.0", "id": payload["id"], "result": {}
                                    });
                                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(
                                        body.to_string(),
                                    ))))
                                }
                                Some("notifications/initialized") => Ok(Response::builder()
                                    .status(StatusCode::ACCEPTED)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap()),
                                Some("tools/call") => {
                                    let name = tool_name(&payload).to_string();
                                    state.lock().unwrap().calls.push(name.clone());
                                    let text = if name == "join" {
                                        "{\"joined\":true}"
                                    } else {
                                        "{\"recent\":[]}"
                                    };
                                    let body = serde_json::json!({
                                        "jsonrpc": "2.0", "id": payload["id"],
                                        "result": {"content": [{"type": "text", "text": text}]}
                                    });
                                    Ok(Response::new(Full::new(Bytes::from(body.to_string()))))
                                }
                                other => panic!("unexpected JSON-RPC method: {other:?}"),
                            }
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });

        let mut mcp = McpClient::new(&format!("http://127.0.0.1:{port}"));
        mcp.hello("ear/nick-lane").await.expect("hello first");
        mcp.join("ee-dev", "ear/nick-lane", "ear/nick-lane")
            .await
            .expect("the configured room is joined");
        mcp.pulse("ee-dev").await.expect("then, and only then, pulse");

        let calls = state.lock().unwrap().calls.clone();
        assert_eq!(calls.first().map(String::as_str), Some("join"));
        assert_eq!(calls, ["join", "pulse"], "join strictly precedes the pulse");
    }

    /// The drift law in the poll tier (card 892ac106): the pulsed rooms
    /// follow the seat's live roster — a room move is followed within one
    /// poll cycle (the moved-to room is joined and pulsed) and the seat is
    /// poked with the loud drift line.
    #[tokio::test]
    async fn the_poll_tier_follows_the_roster_when_the_room_moves() {
        use http_body_util::{BodyExt, Full};
        use hyper::body::{Bytes, Incoming};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Method, Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use std::sync::{Arc, Mutex};
        use tokio::sync::oneshot;
        use crate::seats;
        use crate::Source;

        #[derive(Default)]
        struct MockState {
            seen_mesh_pulse: Option<oneshot::Sender<()>>,
        }

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(MockState::default()));
        let roster = Arc::new(Mutex::new(Some(
            serde_json::json!({"rooms": ["mesh-sight"], "lifecycle": "active"}),
        )));
        let server_state = state.clone();
        let server_roster = roster.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener
                    .accept()
                    .await
                    .expect("accept mock MCP connection");
                let state = server_state.clone();
                let roster = server_roster.clone();
                // one task per connection, the shape every sibling mock in
                // this file uses: a real plane serves concurrent connections,
                // and this test's roster GET (the sweep's client) and MCP
                // hello (the session client) arrive on two — the inline
                // shape wedged the hello behind the roster's keep-alive
                // connection and the moved-to room was never pulsed
                tokio::spawn(async move {
                let service = service_fn(move |req: Request<Incoming>| {
                    let state = state.clone();
                    let roster = roster.clone();
                    let path = req.uri().path().to_string();
                    async move {
                        let (parts, body) = req.into_parts();
                        if parts.method == Method::GET && path.starts_with("/namespace/") {
                            let _ = body.collect().await;
                            return Ok::<_, Infallible>(match roster.lock().unwrap().clone() {
                                Some(v) => Response::new(Full::new(Bytes::from(
                                    v.to_string(),
                                ))),
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::from(
                                        "no nick remembered in plane 'mock'",
                                    )))
                                    .unwrap(),
                            });
                        }
                        let body = body.collect().await.expect("mock body").to_bytes();
                        let payload: Value =
                            serde_json::from_slice(&body).expect("JSON-RPC request");
                        let id = payload["id"].clone();
                        match payload.get("method").and_then(Value::as_str) {
                            Some("initialize") => {
                                let reply = serde_json::json!({
                                    "jsonrpc": "2.0", "id": id, "result": {}
                                })
                                .to_string();
                                Ok(Response::new(Full::new(Bytes::from(reply))))
                            }
                            Some("notifications/initialized") => {
                                Ok(Response::builder()
                                    .status(StatusCode::ACCEPTED)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap())
                            }
                            Some("tools/call") => {
                                let joined = payload.pointer("/params/name")
                                    .and_then(Value::as_str)
                                    == Some("join");
                                let group = payload
                                    .pointer("/params/arguments/group")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_string();
                                if group == "mesh-sight" && !joined {
                                    if let Some(tx) =
                                        state.lock().unwrap().seen_mesh_pulse.take()
                                    {
                                        let _ = tx.send(());
                                    }
                                }
                                let text = if joined {
                                    "{\"joined\":true}"
                                } else {
                                    "{\"recent\":[]}"
                                };
                                let reply = serde_json::json!({
                                    "jsonrpc": "2.0", "id": id,
                                    "result": {"content": [{
                                        "type": "text", "text": text
                                    }]}
                                })
                                .to_string();
                                Ok(Response::new(Full::new(Bytes::from(reply))))
                            }
                            other => panic!("unexpected method: {other:?}"),
                        }
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
                });
            }
        });

        let dir = std::env::temp_dir().join(format!(
            "chorux-poll-drift-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("poll drift state dir");
        let cfg = Config {
            base: format!("http://127.0.0.1:{port}"),
            room: "ee-swarm".to_string(),
            nick: "pilot".to_string(),
            session: None,
            state: dir.clone(),
            also: Vec::new(),
            topics: Vec::new(),
            source: Source::Poll,
            poll_every: 1,
            injects: Vec::new(),
        };
        let (tx, mut rx) = crate::mpsc::unbounded_channel::<crate::Wake>();
        let gate = std::sync::Arc::new(std::sync::Mutex::new(
            gate::Gate::new(
                seats::Decay::new(Duration::from_millis(86_400_000), Duration::from_millis(604_800_000))
                    .unwrap(),
                crate::budget::Budget { burst: 30, refill_per_day: 30 },
                &cfg.base,
                "ee-swarm",
                "pilot",
                gate::now_ms(),
            )
            .unwrap(),
        ));
        let sink = WakeSink {
            tx,
            dedup: std::sync::Arc::new(std::sync::Mutex::new(crate::DedupRings::default())),
            group: format!("spool:{}", dir.join("spool.jsonl").display()),
            gate,
        };
        let spool = dir.join("spool.jsonl");
        // the signal is armed BEFORE the loop starts: the first breath sweeps
        // at once, so the moved-to room's first pulse can never race past it
        let (mesh_tx, mesh_rx) = oneshot::channel();
        state.lock().unwrap().seen_mesh_pulse = Some(mesh_tx);
        let seat_loop = tokio::spawn(async move {
            poll_loop(&cfg, &spool, &sink).await;
        });

        let poke = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("the drift poke lands within one poll cycle")
            .expect("channel alive");
        assert!(poke.frame.contains("room move followed"), "{}", poke.frame);
        assert!(poke.frame.contains("mesh-sight"), "{}", poke.frame);
        assert!(poke.frame.contains("'ee-swarm'"), "{}", poke.frame);
        assert!(poke.frame.contains("chorux-ear notice"), "{}", poke.frame);

        tokio::time::timeout(Duration::from_secs(10), mesh_rx)
            .await
            .expect("the moved-to room is joined and pulsed within one poll cycle");
        seat_loop.abort();
    }

    #[test]
    fn suggested_nick_extracts_server_suggestion_from_namespace_refusal() {
        let refusal = "join refused: nick 'ear/omo-3/chorux-o' is known to plane 'dev' (lifecycle: idle, session: 0501fcbd-9fc8-4365-86a4-539beb6edcb6) — one nick per session lineage: the SAME session may re-claim it (a revival, the claim IS the identity), a new session invents a fresh nick — try 'ear/omo-3/chorux-o-2'. Known nicks expire PT168H after their last life";
        assert_eq!(
            suggested_nick_from_refusal(refusal),
            Some("ear/omo-3/chorux-o-2")
        );
        assert_eq!(suggested_nick_from_refusal("join refused: room unavailable"), None);
        assert_eq!(suggested_nick_from_refusal("try ''"), None);
        assert_eq!(suggested_nick_from_refusal("try 'has space'"), None);
    }
}

/// Extract the replacement nick suggested by the plane's namespace registry
/// (`... — try '<nick>'`) when an older ephemeral-UUID claim blocks revival.
fn suggested_nick_from_refusal(err: &str) -> Option<&str> {
    let rest = err.split("try '").nth(1)?;
    let nick = rest.split('\'').next()?;
    if nick.is_empty() || nick.chars().any(char::is_whitespace) {
        return None;
    }
    Some(nick)
}
