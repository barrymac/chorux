//! omo-rpc — the omo/senpi runtime's RPC host: one shard socket per session.
//!
//! Wire shape, measured from the runtime's own client code
//! (`dist/modes/rpc/rpc-auth-client.js`, `rpc-public-auth.js`,
//! `rpc-auth-proof.js`, `host-endpoint-names.js`, `admit-external-message-wire.js`):
//!   - a session's address is its parent-session shard socket
//!     `<shards-root>/p-<sha256("p:" + owner_session_id) hex[:16]>.sock`; beside
//!     each socket a `<name>.meta.json` carries `owner_session_id` — the
//!     session registry. A meta without its socket is a dead session.
//!   - every exchange is newline-delimited JSON, one record per line, matched
//!     by request id:
//!     1. `{"type":"get_protocol_info","id":…,"observe":true,
//!        "auth":{"client_nonce":<64 hex>}}` → the answer's `data.auth` names
//!        the endpoint's `launch_id`, a fresh `server_nonce`, and a
//!        `server_proof`
//!     2. the launch key record `<keys-dir>/<launch_id>` (`{"version":1,
//!        "launch_id","key":<64 hex>,"endpoint"}`) proves the host:
//!        `server_proof == HMAC-SHA256(key, "senpi-rpc-server\n" + launch_id
//!        + "\n" + client_nonce + "\n" + server_nonce)`
//!     3. `{"id":…,"type":"authenticate","client_proof":…}` with
//!        `client_proof == HMAC-SHA256(key, "senpi-rpc-client\n" + launch_id
//!        + "\n" + server_nonce + "\n" + client_nonce)`
//!     4. `{"type":"admit_external_message","deliveryId":…,"text":<the quoted
//!        frame>,"deliverAs":"steer","whenIdle":"start","sender":{"kind":
//!        "command_line","user":"chorux-ear"}}` →
//!        `{"data":{"kind","turnId"}}`; a repeated `deliveryId` answers
//!        `already_admitted` (idempotent), a `success:false` answer names its
//!        `errorCode`.
//!   - one connection per wake — connect, prove both ways, admit one frame,
//!     drop. A wake is not a seat.
//!
//! The keys dir is `<shards-root>/../keys` (the canonical layout puts shards
//! and keys under one `rpc/` dir), or `<SENPI_RPC_KEY_ROOT>/rpc/keys` when
//! the runtime's own env var is set. The key root is the ear's own
//! resolution — never a path the server named.
//!
//! There is NO create path: a wake for a session with no live shard socket
//! is a dead-letter, never a manufactured session. The by-token path
//! resolves an 8-char session token by scanning the metas (the omo
//! equivalent of opencode-serve's by-title resolution); a full owner id
//! addresses its socket by hash directly.
//!
//! Adapter law: never drop a wake quietly — every refusal dead-letters the
//! exact payload to <state>/dead.jsonl, loud.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{Duration, Instant};

use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use super::{dead_letter, shellexpand, AttestedSession, HarnessAdapter};

const CONNECT_TIMEOUT_SECS: u64 = 5;
/// The runtime's own handshake budget (`SOCKET_HANDSHAKE_TIMEOUT_MS`): one
/// authentication exchange may not outlast it on either side.
const HANDSHAKE_TIMEOUT_SECS: u64 = 2;
const IO_TIMEOUT_SECS: u64 = 10;
/// The runtime client's own line ceiling for the auth reader (jsonl
/// `maxLineLength`): a longer line is refused, never buffered whole.
const MAX_LINE_BYTES: usize = 1024 * 1024;
/// One hex-encoded HMAC digest or nonce: 32 bytes.
const PROOF_HEX_LEN: usize = 64;
/// A launch id is a lowercase-hex uuid v4 (the runtime's `RPC_LAUNCH_ID`).
const LAUNCH_ID_LEN: usize = 36;

type HmacSha256 = Hmac<Sha256>;

/// One live session: its shard socket and the owner session id the registry
/// reports behind it.
#[derive(Debug, Clone)]
struct Shard {
    socket: PathBuf,
    owner: String,
}

pub struct OmoRpc {
    /// The runtime's shards root — where `p-<key>.sock` and its meta live.
    shards_root: PathBuf,
    /// Where launch key records live: `<shards-root>/../keys`, or
    /// `<SENPI_RPC_KEY_ROOT>/rpc/keys` when the runtime's env names another
    /// agent dir.
    keys_dir: PathBuf,
    /// The by-token path's target: the 8-char session token a wake resolves.
    /// `None` is the session-seat path: delivery is by session id, and no
    /// token is ever resolved.
    token: Option<String>,
}

/// Build from the adapter arg string: `omo-rpc:<shards-root>|<session-token>`
/// (the by-token path) or `omo-rpc:<shards-root>` (the session-seat path).
pub fn build(arg: &str) -> Result<Box<dyn HarnessAdapter>, String> {
    let parts: Vec<&str> = arg.split('|').collect();
    if parts.len() > 2 {
        return Err(format!(
            "adapter 'omo-rpc': expected '<shards-root>' or '<shards-root>|<session-token>', got '{arg}'"
        ));
    }
    let root = shellexpand(parts[0].trim());
    if root.is_empty() {
        return Err("adapter 'omo-rpc': empty shards root".into());
    }
    let shards_root = PathBuf::from(root);
    let keys_dir = match std::env::var("SENPI_RPC_KEY_ROOT") {
        Ok(v) => {
            let v = v.trim().to_string();
            if v.is_empty() {
                return Err(
                    "adapter 'omo-rpc': SENPI_RPC_KEY_ROOT is set but empty — name the runtime's \
                     agent dir or unset it (the keys dir is then <shards-root>/../keys)"
                        .into(),
                );
            }
            // the runtime's own convention: the env names the AGENT dir, and
            // key records live under <agent-dir>/rpc/keys
            PathBuf::from(shellexpand(&v)).join("rpc").join("keys")
        }
        Err(_) => {
            // the canonical layout: shards and keys are siblings under one
            // rpc/ dir — <agent-dir>/rpc/{shards,keys}
            shards_root.join("..").join("keys")
        }
    };
    let token = match parts.get(1) {
        Some(t) => {
            let t = t.trim().to_string();
            if t.is_empty() {
                return Err(
                    "adapter 'omo-rpc': empty session token — omit the '|' for the session-seat \
                     path"
                        .into(),
                );
            }
            Some(t)
        }
        None => None,
    };
    Ok(Box::new(OmoRpc {
        shards_root,
        keys_dir,
        token,
    }))
}

impl HarnessAdapter for OmoRpc {
    fn kind(&self) -> &'static str {
        "omo-rpc"
    }

    fn describe(&self) -> String {
        match &self.token {
            Some(tok) => {
                format!(
                    "omo rpc shards {} → session '{}'",
                    self.shards_root.display(),
                    tok
                )
            }
            None => format!(
                "omo rpc shards {} → session seats by id",
                self.shards_root.display()
            ),
        }
    }

    /// The runtime's live sessions: the live shard set. A meta whose socket
    /// exists is a live session; one without it is dead and never attested.
    /// The id reported is the owner id's first 8 chars (the ear's own
    /// session-token normalization — the form a seat is addressed by).
    /// No activity is reported, so `last_activity_ms` is `None` and the
    /// ear's own silence clock is the fallback — "unknown" must not be
    /// written as a timestamp.
    fn attest<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AttestedSession>, String>> + Send + 'a>> {
        Box::pin(async move {
            let live = self.live_shards()?;
            Ok(live
                .iter()
                .map(|s| AttestedSession {
                    id: token8(&s.owner),
                    last_activity_ms: None,
                    title: None,
                })
                .collect())
        })
    }

    /// Delivery to one session id — full owner id or 8-char token, either
    /// resolves the same shard. A session the runtime no longer has
    /// dead-letters — a wake never manufactures a session.
    fn deliver_to<'a>(
        &'a self,
        session_id: &'a str,
        event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let id = session_id.trim();
            if id.is_empty() {
                let reason =
                    "adapter 'omo-rpc': deliver_to called with an empty session id".to_string();
                dead_letter(dead, "omo-rpc", frame, &reason).await;
                eprintln!("chorux-ear: omo-rpc: {reason}");
                return;
            }
            match self.resolve_session(id) {
                Ok(shard) => self.deliver_resolved(event, frame, dead, &shard).await,
                Err(reason) => {
                    dead_letter(dead, "omo-rpc", frame, &reason).await;
                    eprintln!(
                        "chorux-ear: omo-rpc: cannot resolve session '{id}' (dead-lettered to {}): {reason}",
                        dead.display()
                    );
                }
            }
        })
    }

    /// The shard set IS the session set: an id with no live shard has no
    /// session behind it, and a delivery the runtime accepted proves one
    /// stands. `Err` here IS an answer ("this runtime has no such session",
    /// a refused proof, a timeout), which is what makes its failures count
    /// toward the seat's bounded retirement.
    fn proves_liveness(&self) -> bool {
        true
    }

    fn proves_session_retirement(&self) -> bool {
        true
    }

    /// The liveness probe (docs/09/14, the elder-liveness amendment): deliver
    /// one wake to one session id and report the runtime's own answer.
    /// `Err` never dead-letters — a dead elder is an expected, quiet skip, and
    /// one DLQ line per room line would be noise, not a signal.
    fn probe_session<'a>(
        &'a self,
        session_id: &'a str,
        frame: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            let id = session_id.trim();
            if id.is_empty() {
                return Err("adapter 'omo-rpc': empty session id".into());
            }
            let shard = self.resolve_session(id)?;
            match self
                .admit(&shard.socket, &frame_delivery_id(frame), frame)
                .await
            {
                Ok(kind) => {
                    eprintln!(
                        "chorux-ear: omo-rpc: probe admitted to session {} (kind: {kind})",
                        shard.owner
                    );
                    Ok(())
                }
                Err(reason) => Err(reason),
            }
        })
    }

    /// The by-token path: one wake, the configured token's shard. Without a
    /// token the wake cannot be resolved to a session — dead-letter loud,
    /// never a guessed one.
    fn deliver<'a>(
        &'a self,
        event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let token = match &self.token {
                Some(t) => t.clone(),
                None => {
                    let reason = "adapter 'omo-rpc': no session token configured — the by-token \
                                  path needs '<shards-root>|<session-token>'; use deliver_to for \
                                  a session seat"
                        .to_string();
                    dead_letter(dead, "omo-rpc", frame, &reason).await;
                    eprintln!("chorux-ear: omo-rpc: {reason}");
                    return;
                }
            };
            match self.resolve_session(&token) {
                Ok(shard) => self.deliver_resolved(event, frame, dead, &shard).await,
                Err(reason) => {
                    dead_letter(dead, "omo-rpc", frame, &reason).await;
                    eprintln!(
                        "chorux-ear: omo-rpc: cannot resolve session '{token}' (dead-lettered to {}): {reason}",
                        dead.display()
                    );
                }
            }
        })
    }
}

impl OmoRpc {
    /// The live shard set: every `p-<key>.meta.json` whose socket stands.
    /// `i-` metas are interactive threads, not the ear's target, and are
    /// skipped. A shards root that cannot be read, or a meta that cannot be
    /// parsed, refuses loud — a registry the adapter cannot read is a fact
    /// to report, never one to guess around.
    fn live_shards(&self) -> Result<Vec<Shard>, String> {
        let entries = std::fs::read_dir(&self.shards_root).map_err(|e| {
            format!(
                "cannot read the omo shards root {} ({e}) — cannot attest what cannot be read",
                self.shards_root.display()
            )
        })?;
        let mut out = Vec::new();
        let mut valid_metas = 0usize;
        let mut first_corrupt: Option<String> = None;
        for entry in entries {
            let entry = match entry {
                Ok(e) => e,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => {
                    return Err(format!(
                        "cannot list {}: {e} — the registry is unreadable, refusing to guess",
                        self.shards_root.display()
                    ));
                }
            };
            let name = entry.file_name().to_string_lossy().to_string();
            if !name.starts_with("p-") || !name.ends_with(".meta.json") {
                continue; // i-shards (interactive threads) and foreign files
            }
            let path = entry.path();
            let raw = match std::fs::read_to_string(&path) {
                Ok(s) => s,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    // Shard disappeared concurrently between read_dir and open.
                    continue;
                }
                Err(e) => {
                    let msg = format!(
                        "cannot read shard meta {}: {e} — the registry is unreadable, refusing to guess",
                        path.display()
                    );
                    eprintln!("chorux-ear: omo-rpc: {msg}");
                    first_corrupt.get_or_insert(msg);
                    continue;
                }
            };
            let meta: Value = match serde_json::from_str(&raw) {
                Ok(v) => v,
                Err(e) => {
                    let msg = format!(
                        "corrupt shard meta {} ({e}) — the registry is unreadable, refusing to guess",
                        path.display()
                    );
                    eprintln!("chorux-ear: omo-rpc: {msg}");
                    first_corrupt.get_or_insert(msg);
                    continue;
                }
            };
            let Some(owner) = meta
                .get("owner_session_id")
                .and_then(|v| v.as_str())
                .map(str::to_string)
            else {
                let msg = format!(
                    "shard meta {} carries no owner_session_id — refusing to guess its session",
                    path.display()
                );
                eprintln!("chorux-ear: omo-rpc: {msg}");
                first_corrupt.get_or_insert(msg);
                continue;
            };
            valid_metas += 1;
            if meta.get("kind").and_then(|v| v.as_str()) != Some("p") {
                continue; // the basename said p, the record did not: not ours
            }
            // the socket the runtime named, or the meta's own sibling
            let socket = match meta.get("socket").and_then(|v| v.as_str()) {
                Some(s) => PathBuf::from(s),
                None => {
                    let stem = name.trim_end_matches(".meta.json");
                    self.shards_root.join(format!("{stem}.sock"))
                }
            };
            if !socket.exists() {
                continue; // meta-without-socket = dead session
            }
            out.push(Shard { socket, owner });
        }
        // Tolerate an isolated corrupt/mid-write `.meta.json` when other valid
        // shards exist on the host, while still refusing loud if NO valid metas
        // could be parsed (prevents silently returning Ok([]) on a broken dir).
        if valid_metas == 0 {
            if let Some(err) = first_corrupt {
                return Err(err);
            }
        }
        Ok(out)
    }

    /// Resolve one session reference to its live shard. A full owner id
    /// matches exactly; an 8-char token matches the owner id's first 8
    /// (case-insensitive — the gate's own comparison). The address of a
    /// full owner id is also its hash: a live socket stands on its own even
    /// without a readable meta. Ambiguity and absence both refuse loud.
    fn resolve_session(&self, session_ref: &str) -> Result<Shard, String> {
        let live = self.live_shards()?;
        if let Some(s) = live
            .iter()
            .find(|s| s.owner.eq_ignore_ascii_case(session_ref))
        {
            return Ok(s.clone());
        }
        let prefixed: Vec<&Shard> = live
            .iter()
            .filter(|s| token8(&s.owner).eq_ignore_ascii_case(session_ref))
            .collect();
        match prefixed.len() {
            1 => return Ok(prefixed[0].clone()),
            n if n > 1 => {
                let owners: Vec<String> =
                    prefixed.iter().map(|s| s.owner.clone()).collect();
                return Err(format!(
                    "session token '{session_ref}' is ambiguous — {} live sessions share it ({}) — \
                     address one exactly by its full session id",
                    owners.len(),
                    owners.join(", ")
                ));
            }
            _ => {}
        }
        // The addressing law: the socket of a full owner id IS its hash. A
        // session whose meta is gone but whose socket stands is still
        // addressable; one whose socket is gone is gone.
        if session_ref.contains('-') {
            let socket = self
                .shards_root
                .join(format!("p-{}.sock", shard_key(session_ref)));
            if socket.exists() {
                return Ok(Shard {
                    socket,
                    owner: session_ref.to_string(),
                });
            }
        }
        Err(format!(
            "no live shard for session '{session_ref}' under {} — the session is gone (a wake \
             never manufactures a session)",
            self.shards_root.display()
        ))
    }

    /// Deliver one wake to one resolved shard: one connection, the two-way
    /// proof, one admitted frame, drop.
    async fn deliver_resolved(&self, event: &Value, frame: &str, dead: &Path, shard: &Shard) {
        let delivery_id = delivery_id(event, frame);
        match self.admit(&shard.socket, &delivery_id, frame).await {
            Ok(kind) => {
                if kind == "already_admitted" {
                    eprintln!(
                        "chorux-ear: omo-rpc: delivery {delivery_id} was already admitted to \
                         session {} — idempotent, nothing re-delivered",
                        shard.owner
                    );
                } else {
                    eprintln!(
                        "chorux-ear: omo-rpc: frame admitted to session {} via {} (kind: {kind})",
                        shard.owner,
                        shard.socket.display()
                    );
                }
            }
            Err(reason) => {
                dead_letter(dead, "omo-rpc", frame, &reason).await;
                eprintln!(
                    "chorux-ear: omo-rpc: deliver to session {} failed (dead-lettered to {}): {}",
                    shard.owner,
                    dead.display(),
                    reason
                );
            }
        }
    }

    /// The full exchange against one shard socket. Every step that can
    /// refuse carries a reason the dead-letter keeps verbatim.
    async fn admit(&self, socket: &Path, delivery_id: &str, text: &str) -> Result<String, String> {
        let mut stream = tokio::time::timeout(
            Duration::from_secs(CONNECT_TIMEOUT_SECS),
            UnixStream::connect(socket),
        )
        .await
        .map_err(|_| format!("connect timeout to {}", socket.display()))?
        .map_err(|e| format!("connect to {}: {e}", socket.display()))?;
        let mut lines = LineReader::default();

        // 1 — the protocol probe carries the client nonce (observe: a read
        // must not attach the runtime's host)
        let nonce = fresh_nonce_hex()?;
        let probe_id = "chorux-ear-proto";
        write_line(
            &mut stream,
            &serde_json::json!({
                "type": "get_protocol_info",
                "id": probe_id,
                "observe": true,
                "auth": { "client_nonce": nonce },
            }),
        )
        .await?;
        let probe = response_for(
            &mut stream,
            &mut lines,
            probe_id,
            Duration::from_secs(HANDSHAKE_TIMEOUT_SECS),
        )
        .await?;
        let auth = probe
            .get("data")
            .and_then(|d| d.get("auth"))
            .ok_or_else(|| {
                format!(
                    "the runtime at {} answered get_protocol_info without an auth challenge — \
                     a runtime that cannot be proven cannot be delivered to",
                    socket.display()
                )
            })?;
        let launch_id = string_field(auth, "launch_id")
            .ok_or("the auth challenge carries no launch_id")?;
        let server_nonce = hex_field(auth, "server_nonce")
            .ok_or("the auth challenge carries no 64-hex server_nonce")?;
        let server_proof = hex_field(auth, "server_proof")
            .ok_or("the auth challenge carries no 64-hex server_proof")?;

        // 2 — the launch key record, from the ear's own keys dir (never a
        // path the server named)
        let key = read_key_record(&self.keys_dir, &launch_id, socket).await?;

        // 3 — the host proves it holds the key: the same check the runtime's
        // own client makes before it trusts an endpoint
        let expect = rpc_proof(&key, "server", &[&launch_id, &nonce, &server_nonce]);
        if !hex_eq(&expect, &server_proof) {
            return Err(format!(
                "host_identity_unproven: the shard at {} did not prove its launch key — \
                 refusing to deliver",
                socket.display()
            ));
        }

        // 4 — the ear answers the challenge with the same key
        let auth_id = "rpc-authenticate";
        let client_proof = rpc_proof(&key, "client", &[&launch_id, &server_nonce, &nonce]);
        write_line(
            &mut stream,
            &serde_json::json!({
                "id": auth_id,
                "type": "authenticate",
                "client_proof": client_proof,
            }),
        )
        .await?;
        response_for(
            &mut stream,
            &mut lines,
            auth_id,
            Duration::from_secs(HANDSHAKE_TIMEOUT_SECS),
        )
        .await?;

        // 5 — the wake itself: the quoted frame, delivered as a steer that
        // joins a running turn or starts one on an idle session
        let admit_id = "chorux-ear-admit";
        write_line(
            &mut stream,
            &serde_json::json!({
                "type": "admit_external_message",
                "id": admit_id,
                "deliveryId": delivery_id,
                "text": text,
                "deliverAs": "steer",
                "whenIdle": "start",
                "sender": { "kind": "command_line", "user": "chorux-ear" },
            }),
        )
        .await?;
        let answer = response_for(
            &mut stream,
            &mut lines,
            admit_id,
            Duration::from_secs(IO_TIMEOUT_SECS),
        )
        .await?;
        let kind = answer
            .get("data")
            .and_then(|d| d.get("kind"))
            .and_then(|k| k.as_str())
            .unwrap_or("(no kind)")
            .to_string();
        Ok(kind)
    }
}

// ---------------------------------------------------------------------------
// the wire: line framing, response matching, the proofs
// ---------------------------------------------------------------------------

/// A line-buffered JSONL reader over one stream. Carries partial reads
/// across calls — one OS read may deliver a response and the start of the
/// next record at once.
#[derive(Default)]
struct LineReader {
    buf: Vec<u8>,
    start: usize,
}

impl LineReader {
    /// One JSON value per line; a line that is not JSON is skipped (the
    /// runtime's own reader does the same). The whole wait is bounded by
    /// `budget`.
    async fn next_json(
        &mut self,
        stream: &mut UnixStream,
        budget: Duration,
    ) -> Result<Value, String> {
        let deadline = Instant::now() + budget;
        loop {
            if let Some(nl) = self.buf[self.start..].iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.buf[self.start..self.start + nl].to_vec();
                self.start += nl + 1;
                if self.start == self.buf.len() {
                    self.buf.clear();
                    self.start = 0;
                } else if self.start > 4096 {
                    self.buf.drain(..self.start);
                    self.start = 0;
                }
                let text = String::from_utf8_lossy(&line).trim().to_string();
                if text.is_empty() {
                    continue;
                }
                if let Ok(v) = serde_json::from_str(&text) {
                    return Ok(v);
                }
                continue;
            }
            let remain = deadline
                .checked_duration_since(Instant::now())
                .ok_or_else(|| "read timeout waiting for a JSON line".to_string())?;
            let mut chunk = [0u8; 4096];
            let n = tokio::time::timeout(remain, stream.read(&mut chunk))
                .await
                .map_err(|_| "read timeout waiting for a JSON line".to_string())?
                .map_err(|e| format!("read: {e}"))?;
            if n == 0 {
                return Err("the runtime closed the connection mid-exchange".into());
            }
            self.buf.extend_from_slice(&chunk[..n]);
            if self.buf.len() - self.start > MAX_LINE_BYTES {
                return Err(format!(
                    "a wire line exceeded {MAX_LINE_BYTES} bytes — refusing to buffer it"
                ));
            }
        }
    }
}

/// The response to one request id. Records that are not that response
/// (broadcasts, other ids) are skipped; the wait is bounded by `budget`.
async fn response_for(
    stream: &mut UnixStream,
    lines: &mut LineReader,
    want_id: &str,
    budget: Duration,
) -> Result<Value, String> {
    let deadline = Instant::now() + budget;
    loop {
        let remain = deadline
            .checked_duration_since(Instant::now())
            .ok_or_else(|| format!("no answer to '{want_id}' within {budget:?}"))?;
        let v = lines.next_json(stream, remain).await?;
        let is_response = v.get("type").and_then(|t| t.as_str()) == Some("response");
        let id = v.get("id").and_then(|i| i.as_str());
        if !is_response || id != Some(want_id) {
            continue;
        }
        if v.get("success").and_then(|s| s.as_bool()) == Some(true) {
            return Ok(v);
        }
        let command = v.get("command").and_then(|c| c.as_str()).unwrap_or("?");
        let error = v.get("error").and_then(|e| e.as_str()).unwrap_or("(no error text)");
        let code = v.get("errorCode").and_then(|e| e.as_str()).unwrap_or("(no code)");
        return Err(format!(
            "the runtime refused '{command}' ({want_id}): {error} [{code}]"
        ));
    }
}

async fn write_line(stream: &mut UnixStream, v: &Value) -> Result<(), String> {
    let mut line = serde_json::to_string(v).map_err(|e| format!("serialize: {e}"))?;
    line.push('\n');
    tokio::time::timeout(Duration::from_secs(IO_TIMEOUT_SECS), stream.write_all(line.as_bytes()))
        .await
        .map_err(|_| "write timeout".to_string())?
        .map_err(|e| format!("write: {e}"))?;
    Ok(())
}

/// The runtime's proof: HMAC-SHA256 over "senpi-rpc-<label>" and the parts,
/// one "\n" between every element.
fn rpc_proof(key: &[u8], label: &str, parts: &[&str]) -> String {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC-SHA256 accepts any key length");
    mac.update(format!("senpi-rpc-{label}").as_bytes());
    for p in parts {
        mac.update(b"\n");
        mac.update(p.as_bytes());
    }
    hex_encode(mac.finalize().into_bytes().as_slice())
}

/// The shard-naming law: `sha256("p:" + owner_session_id)` hex, first 16.
fn shard_key(owner: &str) -> String {
    let digest = Sha256::digest(format!("p:{owner}").as_bytes());
    hex_encode(digest.as_slice())[..16].to_string()
}

/// The seat token: the owner id's first 8 chars, lowercased — the ear's own
/// session-token normalization, the form a seat is addressed by.
fn token8(owner: &str) -> String {
    owner.chars().take(8).collect::<String>().to_lowercase()
}

/// The delivery id: the room event's own id when the envelope carries one;
/// otherwise a stable composite of the event identity and the frame. The
/// same event delivered twice (a retry after a dead-letter) admits once; a
/// coalesced batch — a different frame — is its own delivery.
fn delivery_id(event: &Value, frame: &str) -> String {
    if let Some(id) = event.get("id").and_then(|v| v.as_str()) {
        if !id.is_empty() {
            return format!("chorux-ear:room:{id}");
        }
    }
    let handle = event.get("handle").map(|v| v.to_string()).unwrap_or_default();
    let at = event.get("at").map(|v| v.to_string()).unwrap_or_default();
    let mut h = Sha256::new();
    h.update(handle.as_bytes());
    h.update([0u8]);
    h.update(at.as_bytes());
    h.update([0u8]);
    h.update(frame.as_bytes());
    format!("chorux-ear:{}", hex_encode(h.finalize().as_slice()))
}

/// The probe's delivery id: the probe carries no event, so the frame alone
/// is the identity — stable across the probe's own retries.
fn frame_delivery_id(frame: &str) -> String {
    format!(
        "chorux-ear:{}",
        hex_encode(Sha256::digest(frame.as_bytes()).as_slice())
    )
}

fn fresh_nonce_hex() -> Result<String, String> {
    let mut buf = [0u8; 32];
    getrandom::fill(&mut buf).map_err(|e| format!("system randomness: {e}"))?;
    Ok(hex_encode(&buf))
}

/// The launch key record — the runtime's own shape, checked the way its own
/// client checks it: version 1, the launch id it is named by, a 64-hex key,
/// mode 0600 in a 0700 dir. The record's `endpoint` names the shard it
/// belongs to; a record for another endpoint is refused, never used.
async fn read_key_record(keys_dir: &Path, launch_id: &str, socket: &Path) -> Result<Vec<u8>, String> {
    if launch_id.len() != LAUNCH_ID_LEN
        || !launch_id
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f' | b'-'))
    {
        return Err(format!(
            "the auth challenge names a launch id '{launch_id}' outside the runtime's uuid shape — \
             refusing"
        ));
    }
    if !keys_dir.is_dir() {
        return Err(format!(
            "no keys dir at {} — set SENPI_RPC_KEY_ROOT to the runtime's agent dir (key records \
             live under <agent-dir>/rpc/keys)",
            keys_dir.display()
        ));
    }
    dir_mode_is(keys_dir, 0o700)?;
    let path = keys_dir.join(launch_id);
    if !path.is_file() {
        return Err(format!(
            "no key record for launch {launch_id} at {}: set SENPI_RPC_KEY_ROOT to the runtime's \
             agent dir (key records live under <agent-dir>/rpc/keys)",
            path.display()
        ));
    }
    file_mode_is(&path, 0o600)?;
    let raw = tokio::fs::read_to_string(&path).await.map_err(|e| {
        format!("cannot read the key record {}: {e}", path.display())
    })?;
    let record: Value =
        serde_json::from_str(&raw).map_err(|e| format!("key record {} is not JSON: {e}", path.display()))?;
    if record.get("version").and_then(|v| v.as_u64()) != Some(1) {
        return Err(format!("key record {} is not version 1 — refusing", path.display()));
    }
    if record.get("launch_id").and_then(|v| v.as_str()) != Some(launch_id) {
        return Err(format!(
            "key record {} names a different launch id than the challenge — refusing",
            path.display()
        ));
    }
    let key_hex = record
        .get("key")
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("key record {} carries no key", path.display()))?;
    if !is_hex64(key_hex) {
        return Err(format!(
            "key record {} carries a key outside the 64-hex shape — refusing",
            path.display()
        ));
    }
    if let Some(endpoint) = record.get("endpoint").and_then(|v| v.as_str()) {
        if Path::new(endpoint).file_name() != socket.file_name() {
            return Err(format!(
                "key record {} names endpoint {endpoint} — not the shard {} — refusing a \
                 foreign record",
                path.display(),
                socket.display()
            ));
        }
    }
    hex_decode(key_hex)
        .ok_or_else(|| format!("key record {} carries an undecodable key", path.display()))
}

// -- the small shared helpers ----------------------------------------------

fn string_field(v: &Value, field: &str) -> Option<String> {
    v.get(field).and_then(|f| f.as_str()).map(|s| s.to_string())
}

fn hex_field(v: &Value, field: &str) -> Option<String> {
    let s = string_field(v, field)?;
    if is_hex64(&s) {
        Some(s)
    } else {
        None
    }
}

fn is_hex64(s: &str) -> bool {
    s.len() == PROOF_HEX_LEN
        && s.bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len() / 2)
        .map(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).ok())
        .collect()
}

/// Hex digest comparison, constant-time in the digest bytes: the proof is a
/// secret-derived value, so the comparison may not leak it by timing. The
/// lengths are public shape (both 64 for a valid proof), not secret material.
fn hex_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

/// The runtime's key-root law, the part the ear can check without guessing
/// ownership: a private keys dir is 0700, a key record 0600. A wrong mode is
/// a tamper signal, refused with the fix named.
fn dir_mode_is(path: &Path, want: u32) -> Result<(), String> {
    mode_is(path, want, "the keys dir")
}
fn file_mode_is(path: &Path, want: u32) -> Result<(), String> {
    mode_is(path, want, "the key record")
}
fn mode_is(path: &Path, want: u32, what: &str) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let md = std::fs::metadata(path).map_err(|e| format!("{what} {}: {e}", path.display()))?;
    let mode = md.permissions().mode() & 0o7777;
    if mode != want {
        return Err(format!(
            "{what} {} is mode 0{mode:o}, want 0{want:o} — the runtime's key-root law (run: \
             chmod {want:o} {})",
            path.display(),
            path.display()
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// tests — every test is self-documenting: the name says what law it pins
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use tokio::net::UnixListener;

    // SENPI_RPC_KEY_ROOT is process-global state: tests that touch it
    // serialize behind one lock (the same discipline opencode_serve's
    // password tests keep).
    use crate::testnet::ENV_LOCK;

    // -- build(): the config contract --------------------------------------

    #[test]
    fn build_parses_valid_spec() {
        // the by-token path: shards root and 8-char token, split on '|'
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("SENPI_RPC_KEY_ROOT");
        let a = build("/tmp/agent/rpc/shards|01a1b2c3").unwrap();
        assert_eq!(a.kind(), "omo-rpc");
        assert!(a.describe().contains("/tmp/agent/rpc/shards"));
        assert!(a.describe().contains("01a1b2c3"));
    }

    #[test]
    fn build_accepts_the_session_seat_spec_without_a_token() {
        // docs/14: a host declares an adapter and an endpoint — never a
        // session. "<shards-root>" is the session-seat path: delivery is by
        // session id.
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("SENPI_RPC_KEY_ROOT");
        let a = build("/tmp/agent/rpc/shards").expect("the no-token spec must build");
        assert_eq!(a.kind(), "omo-rpc");
        assert!(
            a.describe().contains("session seats by id"),
            "describe: {}",
            a.describe()
        );
    }

    #[test]
    fn build_refuses_a_third_part() {
        // build() reads SENPI_RPC_KEY_ROOT, which is process-global state: an
        // unlocked call raced the env test beside it and got the ENV refusal
        // ("set but empty") instead of the shape refusal asserted here —
        // measured live on 2026-12-04 at 6 red runs in 60 at 64 threads. The
        // lock is the fix; the env is pinned so the assertion cannot be
        // decided by a sibling at all.
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("SENPI_RPC_KEY_ROOT");
        // more than one '|' is a spec we cannot read: fail loud, name both shapes
        let err = build("/tmp/x|a|b").err().expect("must refuse");
        assert!(err.contains("expected"), "err: {err}");
    }

    #[test]
    fn build_refuses_empty_parts() {
        // same process-global env as build_refuses_a_third_part — see there
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("SENPI_RPC_KEY_ROOT");
        // pipe present but empty side: fail loud
        let err = build("|tok").err().expect("empty root must refuse");
        assert!(err.contains("empty shards root"), "err: {err}");
        let err = build("/tmp/x|").err().expect("empty token must refuse");
        assert!(err.contains("empty session token"), "err: {err}");
    }

    #[test]
    fn build_honours_senpi_rpc_key_root_and_refuses_it_empty() {
        // the runtime's own env override names the agent dir; empty is a
        // config error, never silently treated as unset
        let _env = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("SENPI_RPC_KEY_ROOT", "/tmp/other-agent");
        let built = build("/tmp/agent/rpc/shards").expect("must build with the env set");
        assert!(built.describe().contains("/tmp/agent/rpc/shards"));
        std::env::set_var("SENPI_RPC_KEY_ROOT", "");
        let err = build("/tmp/agent/rpc/shards")
            .err()
            .expect("empty env must refuse");
        assert!(err.contains("SENPI_RPC_KEY_ROOT"), "err: {err}");
        std::env::remove_var("SENPI_RPC_KEY_ROOT");
    }

    // -- the wire laws: hash, proofs, delivery id ---------------------------

    #[test]
    fn shard_key_matches_the_runtime_hash_law() {
        // the naming law verified against the live runtime; the vector is
        // computed with the runtime's own sha256 over a synthetic owner id
        assert_eq!(
            shard_key("01aaaaaa-0000-4000-8000-000000000001"),
            "447ef8f2aa4a35b5"
        );
    }

    #[test]
    fn rpc_proofs_match_the_runtime_client_vectors() {
        // vectors computed with the runtime's own implementation
        // (createHmac("sha256") over the same joined parts), synthetic inputs
        let key = [0xde, 0xad, 0xbe, 0xef].repeat(4);
        let launch = "12345678-1234-4abc-9def-123456abcdef";
        let client_nonce = "a".repeat(64);
        let server_nonce = "b".repeat(64);
        assert_eq!(
            rpc_proof(&key, "server", &[launch, &client_nonce, &server_nonce]),
            "cb93d6963e95777900b5df8532423d4758559d97ca25822959532f2258d61872"
        );
        assert_eq!(
            rpc_proof(&key, "client", &[launch, &server_nonce, &client_nonce]),
            "8e9dbce85d2ed9ecd4d99a3b499cb9d869689443341c2c0070f44c6fb23a7369"
        );
    }

    #[test]
    fn hex_helpers_round_trip_and_hex_eq_compares_constantly() {
        let bytes = [0x00, 0x0f, 0xff, 0xa5];
        let hex = hex_encode(&bytes);
        assert_eq!(hex, "000fffa5");
        assert_eq!(hex_decode(&hex).unwrap(), bytes.to_vec());
        assert!(hex_eq(&hex, &hex));
        assert!(!hex_eq(&hex, "000fffa6"));
        assert!(!hex_eq(&hex, "000fffa5aa"));
        assert!(hex_eq("", ""));
        assert_eq!(hex_decode("0g"), None);
    }

    #[test]
    fn delivery_id_is_stable_per_event_and_distinct_per_frame() {
        // the idempotence key: same event + frame → same delivery id; a
        // coalesced batch (different frame) is its own delivery
        let event = json!({"handle": "vip", "at": "2026-11-19T00:00:00Z", "text": "ping"});
        let a = delivery_id(&event, "room line from vip: ping");
        let b = delivery_id(&event, "room line from vip: ping");
        assert_eq!(a, b);
        let c = delivery_id(&event, "room line from vip: ping\nroom line from vip: pong");
        assert_ne!(a, c);
        // the room's own event id, when the envelope carries one, wins
        let with_id = json!({"id": "4242", "handle": "vip", "text": "ping"});
        assert_eq!(delivery_id(&with_id, "f"), "chorux-ear:room:4242");
    }

    // -- the fixtures: a fake runtime, its registry, its keys ---------------

    struct Fixture {
        root: PathBuf,
        shards: PathBuf,
        keys: PathBuf,
    }

    fn fixture(tag: &str) -> Fixture {
        // the shards/keys dirs hold Unix SOCKETS: 108-byte sun_path, no
        // escaping. Under a CI workspace $TMPDIR is the whole checkout and
        // this path reached 145 bytes, reddening seven tests with a bind
        // failure that had nothing to do with omo-rpc (see ear/src/testnet.rs).
        let root = crate::testnet::short_temp_dir(&format!("omo-rpc-{tag}"));
        let shards = root.join("shards");
        let keys = root.join("keys");
        std::fs::create_dir_all(&shards).unwrap();
        std::fs::create_dir_all(&keys).unwrap();
        set_mode(&keys, 0o700);
        Fixture { root, shards, keys }
    }

    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    /// One meta beside its (possibly absent) socket — the registry row.
    fn write_meta(f: &Fixture, owner: &str) {
        let key = shard_key(owner);
        let socket = f.shards.join(format!("p-{key}.sock"));
        std::fs::write(
            f.shards.join(format!("p-{key}.meta.json")),
            json!({
                "socket": socket.display().to_string(),
                "kind": "p",
                "root": f.shards.display().to_string(),
                "owner_session_id": owner,
            })
            .to_string(),
        )
        .unwrap();
    }

    /// One launch key record, the runtime's own shape and mode.
    fn write_key_record(f: &Fixture, launch_id: &str, key_hex: &str, socket: &Path) {
        let path = f.keys.join(launch_id);
        std::fs::write(
            &path,
            json!({
                "version": 1,
                "launch_id": launch_id,
                "key": key_hex,
                "endpoint": socket.display().to_string(),
            })
            .to_string(),
        )
        .unwrap();
        set_mode(&path, 0o600);
    }

    /// The key the stub signs with — 64 hex, fixed per test.
    fn stub_key_hex() -> String {
        "11".repeat(32)
    }

    #[derive(Clone, Copy)]
    enum AdmitAnswer {
        Ok(&'static str),
        Refused(&'static str),
    }

    /// A stub shard: one UnixListener speaking the runtime's JSONL protocol.
    /// Signs its challenge with `sign_key_hex`, verifies the ear's client
    /// proof against `record_key_hex` (equal on the honest host, different
    /// when the test wants an unprovable host), and answers the admission
    /// per `answer`. Records every record it receives.
    async fn stub_shard(
        socket: PathBuf,
        launch_id: &str,
        record_key_hex: &str,
        sign_key_hex: &str,
        answer: AdmitAnswer,
    ) -> Arc<Mutex<Vec<Value>>> {
        let listener = UnixListener::bind(&socket).expect("stub bind");
        let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
        let record_key = hex_decode(record_key_hex).unwrap();
        let sign_key = hex_decode(sign_key_hex).unwrap();
        let launch_id = launch_id.to_string();
        let seen_task = seen.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                // one delivery = one connection: probe, proof, admit
                let mut buf: Vec<u8> = Vec::new();
                let mut start = 0usize;
                let mut client_nonce = String::new();
                let server_nonce = "f".repeat(64);
                'conn: loop {
                    let line = loop {
                        if let Some(nl) = buf[start..].iter().position(|&b| b == b'\n') {
                            let l = String::from_utf8_lossy(&buf[start..start + nl]).trim().to_string();
                            start += nl + 1;
                            break l;
                        }
                        let mut chunk = [0u8; 4096];
                        match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut chunk))
                            .await
                        {
                            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break 'conn,
                            Ok(Ok(n)) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    if line.is_empty() {
                        continue;
                    }
                    let Ok(record) = serde_json::from_str::<Value>(&line) else {
                        continue;
                    };
                    seen_task.lock().unwrap().push(record.clone());
                    let rid = record.get("id").cloned().unwrap_or(Value::Null);
                    match record.get("type").and_then(|t| t.as_str()) {
                        Some("get_protocol_info") => {
                            client_nonce = record
                                .pointer("/auth/client_nonce")
                                .and_then(|v| v.as_str())
                                .unwrap_or_default()
                                .to_string();
                            let proof = rpc_proof(
                                &sign_key,
                                "server",
                                &[&launch_id, &client_nonce, &server_nonce],
                            );
                            let reply = json!({
                                "id": rid,
                                "type": "response",
                                "command": "get_protocol_info",
                                "success": true,
                                "data": {
                                    "protocolVersion": 1,
                                    "serverVersion": "stub",
                                    "capabilities": ["multi_session"],
                                    "auth": {
                                        "launch_id": launch_id,
                                        "server_nonce": server_nonce,
                                        "server_proof": proof,
                                    },
                                },
                            });
                            write_stub_line(&mut stream, &reply).await;
                        }
                        Some("authenticate") => {
                            // the oracle: the ear's proof must match the
                            // record key the honest host holds
                            let got = record.get("client_proof").and_then(|v| v.as_str()).unwrap_or("");
                            let expect = rpc_proof(
                                &record_key,
                                "client",
                                &[&launch_id, &server_nonce, &client_nonce],
                            );
                            let reply = if got == expect {
                                json!({
                                    "id": rid,
                                    "type": "response",
                                    "command": "authenticate",
                                    "success": true,
                                })
                            } else {
                                json!({
                                    "id": rid,
                                    "type": "response",
                                    "command": "authenticate",
                                    "success": false,
                                    "error": "auth_failed",
                                    "errorCode": "auth_failed",
                                })
                            };
                            write_stub_line(&mut stream, &reply).await;
                        }
                        Some("admit_external_message") => {
                            let reply = match answer {
                                AdmitAnswer::Ok(kind) => json!({
                                    "id": rid,
                                    "type": "response",
                                    "command": "admit_external_message",
                                    "success": true,
                                    "data": {"kind": kind, "turnId": "7"},
                                }),
                                AdmitAnswer::Refused(code) => json!({
                                    "id": rid,
                                    "type": "response",
                                    "command": "admit_external_message",
                                    "success": false,
                                    "error": code,
                                    "errorCode": code,
                                }),
                            };
                            write_stub_line(&mut stream, &reply).await;
                            break 'conn;
                        }
                        _ => {}
                    }
                }
            }
        });
        seen
    }

    async fn write_stub_line(stream: &mut UnixStream, v: &Value) {
        let mut line = v.to_string();
        line.push('\n');
        let _ = stream.write_all(line.as_bytes()).await;
    }

    /// A dead-letter path unique per test, with its directory removed at the end.
    fn dlq_path(name: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        let d = std::env::temp_dir().join(format!("ear-test-omo-dlq-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let dead = d.join("dead.jsonl");
        (d, dead)
    }

    const LAUNCH: &str = "12345678-1234-4abc-9def-123456abcdef";
    const LAUNCH_B: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
    const OWNER_A: &str = "01aaaaaa-0000-4000-8000-000000000001";
    const OWNER_B: &str = "01bbbbbb-0000-4000-8000-000000000002";

    fn adapter_at(f: &Fixture) -> OmoRpc {
        OmoRpc {
            shards_root: f.shards.clone(),
            keys_dir: f.keys.clone(),
            token: None,
        }
    }

    fn socket_of(f: &Fixture, owner: &str) -> PathBuf {
        f.shards.join(format!("p-{}.sock", shard_key(owner)))
    }

    // -- the session-seat surface (docs/14) against the stub runtime -------

    #[tokio::test]
    async fn delivery_lands_on_the_right_session() {
        // two live sessions, two sockets: a token wake reaches exactly its
        // own shard, and the full handshake carries it (the stub verifies
        // the client proof — a wrong proof would dead-letter here)
        let f = fixture("right-session");
        let sock_a = socket_of(&f, OWNER_A);
        let sock_b = socket_of(&f, OWNER_B);
        let seen_a = stub_shard(
            sock_a.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        let seen_b = stub_shard(
            sock_b.clone(),
            LAUNCH_B,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        write_meta(&f, OWNER_A);
        write_meta(&f, OWNER_B);
        write_key_record(&f, LAUNCH, &stub_key_hex(), &sock_a);
        write_key_record(&f, LAUNCH_B, &stub_key_hex(), &sock_b);

        let (dir, dead) = dlq_path("right-session");
        let event = json!({"handle": "vip/01aaaaaa", "text": "ping @policorp/01aaaaaa"});
        adapter_at(&f)
            .deliver_to(
                "01aaaaaa",
                &event,
                "room line from vip/01aaaaaa: ping @policorp/01aaaaaa",
                &dead,
            )
            .await;
        assert!(!dead.exists(), "a successful delivery must not dead-letter");
        let a = seen_a.lock().unwrap().clone();
        assert_eq!(a.len(), 3, "probe, proof, admit: {a:?}");
        let admit = a
            .iter()
            .find(|r| r.get("type").and_then(|t| t.as_str()) == Some("admit_external_message"))
            .expect("the admission was sent");
        assert_eq!(
            admit.get("text").and_then(|t| t.as_str()),
            Some("room line from vip/01aaaaaa: ping @policorp/01aaaaaa")
        );
        assert_eq!(
            admit.get("deliverAs").and_then(|t| t.as_str()),
            Some("steer")
        );
        assert_eq!(
            admit.get("whenIdle").and_then(|t| t.as_str()),
            Some("start")
        );
        assert_eq!(
            admit.pointer("/sender/kind").and_then(|t| t.as_str()),
            Some("command_line")
        );
        assert!(
            admit.get("deliveryId").and_then(|d| d.as_str()).is_some(),
            "the delivery id rides for idempotence"
        );
        assert!(
            seen_b.lock().unwrap().is_empty(),
            "the sibling session was never touched"
        );
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn deliver_to_resolves_a_full_owner_id_by_its_hash() {
        // the addressing law: the socket of a full owner id IS its hash —
        // a live socket with no meta at all still receives
        let f = fixture("hash-address");
        let sock = socket_of(&f, OWNER_A);
        let seen = stub_shard(
            sock.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        write_key_record(&f, LAUNCH, &stub_key_hex(), &sock);

        let (dir, dead) = dlq_path("hash-address");
        let event = json!({"handle": "vip", "text": "ping"});
        adapter_at(&f)
            .deliver_to(OWNER_A, &event, "room line from vip: ping", &dead)
            .await;
        assert!(!dead.exists(), "must not dead-letter");
        assert_eq!(seen.lock().unwrap().len(), 3, "the full exchange ran");
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    /// Card c7a37cc7's acceptance edges in one: the ORIGINAL socket file is
    /// deleted (session churn), the session re-joins under a NEW launch on
    /// the same address — and the next wake lands with ZERO registry edits,
    /// because delivery resolves the LIVE session at delivery time, never a
    /// socket path pinned at config time. The old launch's key record went
    /// with the socket: the handshake must ride the NEW record the re-joined
    /// runtime wrote. The registry the adapter reads stays honest across the
    /// whole churn — the deleted-socket moment is a dead session, never
    /// attested, never silently carried.
    #[tokio::test]
    async fn a_session_seat_delivers_across_socket_deletion_and_a_new_launch() {
        let f = fixture("churn");
        let sock = socket_of(&f, OWNER_A);
        let first = stub_shard(
            sock.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        write_meta(&f, OWNER_A);
        write_key_record(&f, LAUNCH, &stub_key_hex(), &sock);
        let (dir, dead) = dlq_path("churn");
        let adapter = adapter_at(&f);

        // the pre-churn wake lands on the original socket
        let event = json!({"handle": "vip/01aaaaaa", "text": "ping @policorp/01aaaaaa"});
        adapter
            .deliver_to(
                "01aaaaaa",
                &event,
                "room line from vip/01aaaaaa: ping @policorp/01aaaaaa",
                &dead,
            )
            .await;
        assert!(!dead.exists(), "the pre-churn delivery landed");
        let sessions = adapter.attest().await.expect("attest must succeed");
        assert_eq!(sessions.len(), 1, "one live session pre-churn: {sessions:?}");

        // CHURN: the original socket file is deleted and the old launch's
        // key record goes with it; the session re-joins — a new listener on
        // the same address, a new launch id, a new key record. Nothing about
        // the ADAPTER (the seat's own spec) changes: zero registry edits.
        std::fs::remove_file(&sock).expect("the original socket is deleted");
        std::fs::remove_file(f.keys.join(LAUNCH)).expect("the old launch key goes with it");
        let sessions = adapter.attest().await.expect("attest must succeed");
        assert_eq!(
            sessions.len(),
            0,
            "a deleted socket is a dead session — never attested: {sessions:?}"
        );
        let second = stub_shard(
            sock.clone(),
            LAUNCH_B,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        write_key_record(&f, LAUNCH_B, &stub_key_hex(), &sock);
        let sessions = adapter.attest().await.expect("attest must succeed");
        assert_eq!(sessions.len(), 1, "the re-joined session is live again: {sessions:?}");

        // the post-churn wake resolves the LIVE session at delivery time
        adapter
            .deliver_to(
                "01aaaaaa",
                &event,
                "room line from vip/01aaaaaa: ping @policorp/01aaaaaa",
                &dead,
            )
            .await;
        assert!(
            !dead.exists(),
            "zero registry edits, the wake still lands — resolution is by session, never a pinned socket"
        );
        let new_seen = second.lock().unwrap().clone();
        assert_eq!(
            new_seen.len(),
            3,
            "the re-joined session's shard carried the full exchange: {new_seen:?}"
        );
        assert!(
            new_seen
                .iter()
                .any(|r| r.get("type").and_then(|t| t.as_str()) == Some("admit_external_message")),
            "the admission reached the NEW launch: {new_seen:?}"
        );
        assert_eq!(
            first.lock().unwrap().len(),
            3,
            "the dead socket's listener was never re-reached"
        );
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn attest_lists_live_shards_as_tokens_and_skips_dead_ones() {
        // attest is the live shard set: metas whose socket stands, reported
        // as the 8-char tokens a seat is addressed by; a meta without its
        // socket is a dead session and never attested
        let f = fixture("attest");
        let sock_a = socket_of(&f, OWNER_A);
        let seen = stub_shard(
            sock_a.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        let _ = seen; // a live listener, so the socket file is real
        write_meta(&f, OWNER_A);
        write_meta(&f, OWNER_B); // meta without its socket: dead
        let sessions = adapter_at(&f)
            .attest()
            .await
            .expect("attest must succeed");
        assert_eq!(sessions.len(), 1, "sessions: {sessions:?}");
        assert_eq!(sessions[0].id, "01aaaaaa");
        assert_eq!(
            sessions[0].last_activity_ms, None,
            "unknown activity stays unknown — never Some(0)"
        );
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn attest_refuses_loud_when_the_registry_is_unreadable() {
        // a registry the adapter cannot read is a fact to report, never one
        // to guess around: reading it as "no sessions" would release every
        // seat on the host, silently
        let f = fixture("attest-corrupt");
        let path = f.shards.join("p-deadbeefdeadbeef.meta.json");
        std::fs::write(&path, "NOT JSON").unwrap();
        let err = adapter_at(&f)
            .attest()
            .await
            .expect_err("a corrupt meta must refuse");
        assert!(err.contains("corrupt shard meta"), "err: {err}");
        assert!(err.contains(path.file_name().unwrap().to_string_lossy().as_ref()), "names the file: {err}");
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn deliver_to_a_gone_session_dead_letters_loud() {
        // docs/14: a wake never manufactures a session. No live shard for
        // the token → the exact payload dead-letters with the reason
        let f = fixture("gone");
        write_meta(&f, OWNER_B); // dead: meta without socket
        let (dir, dead) = dlq_path("gone");
        let event = json!({"handle": "vip/01aaaaaa", "text": "ping"});
        adapter_at(&f)
            .deliver_to("01aaaaaa", &event, "room line from vip: ping", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead)
            .expect("a gone session must dead-letter, never drop quietly");
        assert!(dlq.contains("no live shard"), "the reason is carried: {dlq}");
        assert!(dlq.contains("never manufactures"), "the law is named: {dlq}");
        assert!(dlq.contains("room line from vip: ping"), "the payload is preserved: {dlq}");
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn deliver_to_an_ambiguous_token_refuses_loud() {
        // two live sessions share one token: a guess would be a silent
        // misroute, so the wake dead-letters naming both
        let f = fixture("ambiguous");
        let owners = [
            "01abcdef-0000-0000-0000-000000000001",
            "01abcdef-0000-0000-0000-000000000002",
        ];
        for owner in owners {
            std::fs::write(socket_of(&f, owner), b"").unwrap(); // stands: a plain file
            write_meta(&f, owner);
        }
        let (dir, dead) = dlq_path("ambiguous");
        let event = json!({"handle": "vip", "text": "ping"});
        adapter_at(&f)
            .deliver_to("01abcdef", &event, "room line from vip: ping", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).expect("an ambiguous token must dead-letter");
        assert!(dlq.contains("ambiguous"), "the verdict is carried: {dlq}");
        assert!(
            dlq.contains("000000000001") && dlq.contains("000000000002"),
            "both candidates are named: {dlq}"
        );
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn refusal_a_missing_key_record_dead_letters_loud() {
        // the runtime is alive but the ear cannot find its key record: the
        // delivery refuses loud with the fix (set SENPI_RPC_KEY_ROOT), never
        // delivers unauthenticated
        let f = fixture("no-key");
        let sock = socket_of(&f, OWNER_A);
        let seen = stub_shard(
            sock.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        write_meta(&f, OWNER_A);
        // deliberately NO key record
        let (dir, dead) = dlq_path("no-key");
        let event = json!({"handle": "vip", "text": "ping"});
        adapter_at(&f)
            .deliver_to("01aaaaaa", &event, "room line from vip: ping", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).expect("a missing key record must dead-letter");
        assert!(dlq.contains("no key record"), "the reason is carried: {dlq}");
        assert!(
            dlq.contains("SENPI_RPC_KEY_ROOT"),
            "the fix is named: {dlq}"
        );
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "the probe ran, nothing further may: {:?}",
            seen.lock().unwrap()
        );
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn refusal_a_foreign_key_record_dead_letters_loud() {
        // a record that names another endpoint is not this shard's key —
        // refusing beats silently using the wrong key
        let f = fixture("foreign-record");
        let sock = socket_of(&f, OWNER_A);
        let seen = stub_shard(
            sock.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        write_meta(&f, OWNER_A);
        write_key_record(&f, LAUNCH, &stub_key_hex(), &socket_of(&f, OWNER_B));
        let (dir, dead) = dlq_path("foreign-record");
        let event = json!({"handle": "vip", "text": "ping"});
        adapter_at(&f)
            .deliver_to("01aaaaaa", &event, "room line from vip: ping", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).expect("a foreign record must dead-letter");
        assert!(dlq.contains("not the shard"), "the reason is carried: {dlq}");
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "nothing beyond the probe may happen"
        );
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn refusal_an_unproven_host_dead_letters_loud() {
        // the shard cannot prove the key the record holds: no delivery, and
        // the ear never sends its own proof to an unproven host
        let f = fixture("unproven");
        let sock = socket_of(&f, OWNER_A);
        let seen = stub_shard(
            sock.clone(),
            LAUNCH,
            &stub_key_hex(),
            &"22".repeat(32), // signs with a DIFFERENT key than the record
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        write_meta(&f, OWNER_A);
        write_key_record(&f, LAUNCH, &stub_key_hex(), &sock);
        let (dir, dead) = dlq_path("unproven");
        let event = json!({"handle": "vip", "text": "ping"});
        adapter_at(&f)
            .deliver_to("01aaaaaa", &event, "room line from vip: ping", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).expect("an unproven host must dead-letter");
        assert!(dlq.contains("host_identity_unproven"), "carried: {dlq}");
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1, "only the probe left: {seen:?}");
        assert!(
            !seen
                .iter()
                .any(|r| r.get("type").and_then(|t| t.as_str()) == Some("authenticate")),
            "the ear never proves itself to a host that did not prove itself: {seen:?}"
        );
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn a_refused_admission_dead_letters_with_the_error_code() {
        // the runtime answers success:false: the code rides into the
        // dead-letter, verbatim
        let f = fixture("refused");
        let sock = socket_of(&f, OWNER_A);
        let _seen = stub_shard(
            sock.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Refused("sender_not_allowed"),
        )
        .await;
        write_meta(&f, OWNER_A);
        write_key_record(&f, LAUNCH, &stub_key_hex(), &sock);
        let (dir, dead) = dlq_path("refused");
        let event = json!({"handle": "vip", "text": "ping"});
        adapter_at(&f)
            .deliver_to("01aaaaaa", &event, "room line from vip: ping", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).expect("a refused admission must dead-letter");
        assert!(dlq.contains("sender_not_allowed"), "the code is carried: {dlq}");
        assert!(dlq.contains("room line from vip: ping"), "the payload is preserved: {dlq}");
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn already_admitted_is_an_idempotent_success() {
        // the runtime's own idempotence: a repeated deliveryId answers
        // already_admitted, which is a SUCCESS — no dead-letter
        let f = fixture("idempotent");
        let sock = socket_of(&f, OWNER_A);
        let _seen = stub_shard(
            sock.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("already_admitted"),
        )
        .await;
        write_meta(&f, OWNER_A);
        write_key_record(&f, LAUNCH, &stub_key_hex(), &sock);
        let (dir, dead) = dlq_path("idempotent");
        let event = json!({"handle": "vip", "text": "ping"});
        adapter_at(&f)
            .deliver_to("01aaaaaa", &event, "room line from vip: ping", &dead)
            .await;
        assert!(
            !dead.exists(),
            "already_admitted is a success, never a dead-letter"
        );
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn a_retry_of_the_same_event_reuses_the_delivery_id() {
        // a retry after a drop resumes the SAME delivery: the runtime's
        // ledger answers already_admitted and the wake is not duplicated
        let f = fixture("retry");
        let sock = socket_of(&f, OWNER_A);
        let seen = stub_shard(
            sock.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        write_meta(&f, OWNER_A);
        write_key_record(&f, LAUNCH, &stub_key_hex(), &sock);
        let (dir, dead) = dlq_path("retry");
        let event = json!({"handle": "vip", "at": "2026-11-19T00:00:00Z", "text": "ping"});
        let a = adapter_at(&f);
        a.deliver_to("01aaaaaa", &event, "room line from vip: ping", &dead)
            .await;
        a.deliver_to("01aaaaaa", &event, "room line from vip: ping", &dead)
            .await;
        assert!(!dead.exists(), "both deliveries succeeded");
        let records = seen.lock().unwrap().clone();
        let ids: Vec<String> = records
            .iter()
            .filter(|r| r.get("type").and_then(|t| t.as_str()) == Some("admit_external_message"))
            .filter_map(|r| r.get("deliveryId").and_then(|d| d.as_str()).map(String::from))
            .collect();
        assert_eq!(ids.len(), 2, "two admissions were attempted: {records:?}");
        assert_eq!(ids[0], ids[1], "the same event keys one delivery id");
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn deliver_without_a_token_dead_letters_loud() {
        // the by-token path needs a token; without one the wake is not
        // silently dropped — it dead-letters and names the reason
        let f = fixture("no-token");
        let (dir, dead) = dlq_path("no-token");
        let event = json!({"handle": "vip", "text": "ping"});
        adapter_at(&f)
            .deliver(&event, "room line from vip: ping", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).expect("must dead-letter");
        assert!(dlq.contains("no session token configured"), "dlq: {dlq}");
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn the_by_token_path_delivers_through_the_registered_token() {
        // the thin tier: one seat, one configured token, its shard
        let f = fixture("by-token");
        let sock = socket_of(&f, OWNER_A);
        let seen = stub_shard(
            sock.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        write_meta(&f, OWNER_A);
        write_key_record(&f, LAUNCH, &stub_key_hex(), &sock);
        let a = OmoRpc {
            shards_root: f.shards.clone(),
            keys_dir: f.keys.clone(),
            token: Some("01aaaaaa".to_string()),
        };
        let (dir, dead) = dlq_path("by-token");
        let event = json!({"handle": "vip", "text": "ping"});
        a.deliver(&event, "room line from vip: ping", &dead).await;
        assert!(!dead.exists(), "the by-token path must deliver");
        assert_eq!(seen.lock().unwrap().len(), 3, "the full exchange ran");
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn a_wrong_mode_key_record_refuses_loud() {
        // the runtime's key-root law: the record is 0600 — a record the
        // whole world can read is a tamper signal, not a key to use
        let f = fixture("mode");
        let sock = socket_of(&f, OWNER_A);
        let _seen = stub_shard(
            sock.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        write_meta(&f, OWNER_A);
        write_key_record(&f, LAUNCH, &stub_key_hex(), &sock);
        set_mode(&f.keys.join(LAUNCH), 0o644);
        let (dir, dead) = dlq_path("mode");
        let event = json!({"handle": "vip", "text": "ping"});
        adapter_at(&f)
            .deliver_to("01aaaaaa", &event, "room line from vip: ping", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).expect("a wrong mode must dead-letter");
        assert!(dlq.contains("chmod 600"), "the fix is named: {dlq}");
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    // -- the liveness probe (docs/09/14, the elder-liveness amendment) -----

    #[tokio::test]
    async fn probe_session_lands_on_a_live_session_without_a_dead_letter() {
        // the elder-liveness path: the full authenticated exchange lands the
        // frame, and the runtime's acceptance is the proof of life. No DLQ.
        let f = fixture("probe-ok");
        let sock = socket_of(&f, OWNER_A);
        let seen = stub_shard(
            sock.clone(),
            LAUNCH,
            &stub_key_hex(),
            &stub_key_hex(),
            AdmitAnswer::Ok("admitted"),
        )
        .await;
        write_meta(&f, OWNER_A);
        write_key_record(&f, LAUNCH, &stub_key_hex(), &sock);
        let (dir, dead) = dlq_path("probe-ok");
        adapter_at(&f)
            .probe_session("01aaaaaa", "room line from pilot: @vip ping")
            .await
            .expect("a live session must answer Ok");
        assert!(!dead.exists(), "a landed probe is evidence, not a refusal");
        assert_eq!(seen.lock().unwrap().len(), 3, "the full exchange ran");
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn probe_session_reports_a_gone_session_and_never_dead_letters() {
        // a gone session is a quiet dead-elder skip: the probe's Err is the
        // record, and one DLQ line per room line would be noise
        let f = fixture("probe-gone");
        write_meta(&f, OWNER_B); // dead: meta without socket
        let (dir, dead) = dlq_path("probe-gone");
        let err = adapter_at(&f)
            .probe_session("01aaaaaa", "room line from pilot: @vip ping")
            .await
            .expect_err("a gone session must report dead");
        assert!(err.contains("no live shard"), "err: {err}");
        assert!(
            !dead.exists(),
            "the probe's answer is the record — no dead-letter for a dead elder"
        );
        std::fs::remove_dir_all(&dir).ok();
        std::fs::remove_dir_all(&f.root).ok();
    }

    #[tokio::test]
    async fn attest_tolerates_one_corrupt_meta_alongside_healthy_shard() {
        let f = fixture("corrupt-plus-healthy");
        write_meta(&f, OWNER_A);
        let sock_path = f.shards.join(format!("p-{}.sock", shard_key(OWNER_A)));
        let _sock = UnixListener::bind(&sock_path).unwrap();
        // Write one corrupt sibling meta beside the healthy shard
        std::fs::write(f.shards.join("p-corrupt000000000.meta.json"), "{not valid json").unwrap();

        let live = adapter_at(&f)
            .attest()
            .await
            .expect("one corrupt sibling meta must not take down healthy shards");
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].id, token8(OWNER_A));
        std::fs::remove_dir_all(&f.root).ok();
    }
}
