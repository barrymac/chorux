//! pi-engine — the omo/senpi runtime's own wake API: the TUI control socket.
//!
//! Wire shape, measured from the runtime's shipped client code
//! (`dist/modes/rpc/tui-socket.js`, `socket-transport.js`,
//! `rpc-monitor-observer.js`):
//!   - connect `<agentDir>/rpc/tui/t-<16hex>.sock`
//!   - the TUI control socket authenticates EVERY connection: send the raw
//!     32-byte secret from `<socket>.secret` first (the server times out in
//!     2s and destroys the connection on mismatch; any bytes after the
//!     secret are frames)
//!   - framing is newline-delimited JSON; a wake is
//!     `{"type":"prompt","message":…,"id":…}` and the answer is
//!     `{"type":"response","id":…,"success":true|false,"error"?}`
//!   - one frame per wake, one response, then this adapter drops the
//!     connection — a wake is not a seat.
//!
//! Adapter law: never drop a wake quietly — every refusal dead-letters the
//! exact payload to <state>/dead.jsonl, loud.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use super::{dead_letter, expand_arg, AttestedSession, HarnessAdapter};

const SECRET_BYTES: usize = 32;
const CONNECT_TIMEOUT_SECS: u64 = 5;
const IO_TIMEOUT_SECS: u64 = 10;
const MAX_LINE_BYTES: usize = 1024 * 1024;

pub struct PiEngine {
    socket: PathBuf,
}

pub fn build(arg: &str) -> Result<Box<dyn HarnessAdapter>, String> {
    Ok(Box::new(PiEngine {
        socket: expand_arg(arg, "pi-engine")?,
    }))
}

fn next_id() -> String {
    static SEQ: AtomicU64 = AtomicU64::new(1);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    format!("chorux-ear-{}-{n}", std::process::id())
}

impl HarnessAdapter for PiEngine {
    fn kind(&self) -> &'static str {
        "pi-engine"
    }
    fn describe(&self) -> String {
        if self.socket.is_dir() {
            format!("pi-engine dir {}", self.socket.display())
        } else {
            format!("pi-engine socket {}", self.socket.display())
        }
    }
    /// The engine's live sessions — the whole truth a session seat rests on.
    ///
    /// pi-engine is the omo/senpi runtime's own wake API, and the runtime
    /// lists its sessions over the same control socket: the frame is
    /// `{"type":"list_sessions"}` and the answer carries `data.sessions`
    /// (measured from the runtime's shipped client, `rpc-client.js`, which
    /// reads `getData(response).sessions`). Each row keys its identity as
    /// `sessionId`. No last-activity field is reported, so `last_activity_ms`
    /// is `None` and the ear's own silence clock is the fallback — the trait
    /// is explicit that "unknown" must not be written as a timestamp.
    fn attest<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AttestedSession>, String>> + Send + 'a>> {
        Box::pin(async move { self.attest_inner().await })
    }

    fn deliver_to<'a>(
        &'a self,
        session_id: &'a str,
        _event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            match self.deliver_to_inner(session_id, frame).await {
                Ok(target) => {
                    eprintln!(
                        "chorux-ear: pi-engine: prompt for session '{session_id}' accepted by {}",
                        target.display()
                    );
                }
                Err(reason) => {
                    eprintln!(
                        "chorux-ear: pi-engine deliver_to('{session_id}') failed via {} (dead-lettering to {}): {}",
                        self.socket.display(),
                        dead.display(),
                        reason
                    );
                    dead_letter(dead, &self.describe(), frame, &reason).await;
                }
            }
        })
    }

    fn deliver<'a>(
        &'a self,
        _event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            match self.deliver_inner(frame).await {
                Ok(()) => {
                    eprintln!("chorux-ear: pi-engine: prompt accepted by {}", self.socket.display());
                }
                Err(reason) => {
                    // the failing poke names its injector too — the journal
                    // answers "who received the alarm" for the misses as well
                    // (card 8e2f5a67)
                    eprintln!(
                        "chorux-ear: pi-engine deliver failed via {} (dead-lettering to {}): {}",
                        self.socket.display(),
                        dead.display(),
                        reason
                    );
                    dead_letter(dead, &self.describe(), frame, &reason).await;
                }
            }
        })
    }
}

impl PiEngine {
    fn candidate_sockets(&self) -> Result<Vec<PathBuf>, String> {
        if !self.socket.is_dir() {
            return Ok(vec![self.socket.clone()]);
        }
        let entries = std::fs::read_dir(&self.socket)
            .map_err(|e| format!("cannot read pi-engine dir {}: {e}", self.socket.display()))?;
        let mut sockets: Vec<PathBuf> = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if name.starts_with("t-") && name.ends_with(".sock") {
                let secret = PathBuf::from(format!("{}.secret", path.display()));
                if secret.is_file() {
                    sockets.push(path);
                }
            }
        }
        sockets.sort();
        Ok(sockets)
    }

    async fn attest_inner(&self) -> Result<Vec<AttestedSession>, String> {
        if !self.socket.is_dir() {
            return Self::attest_socket(&self.socket).await;
        }
        let sockets = self.candidate_sockets()?;
        if sockets.is_empty() {
            return Ok(Vec::new());
        }
        let futs = sockets.iter().map(|sock| Self::attest_socket(sock));
        let results = futures_util::future::join_all(futs).await;
        let mut all: Vec<AttestedSession> = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut succeeded = 0usize;
        let mut last_err: Option<String> = None;
        for res in results {
            match res {
                Ok(sessions) => {
                    succeeded += 1;
                    for s in sessions {
                        if seen.insert(s.id.clone()) {
                            all.push(s);
                        }
                    }
                }
                Err(e) => {
                    last_err = Some(e);
                }
            }
        }
        // Fail loud: if sockets existed in the dir and EVERY ONE failed, return
        // Err rather than empty Ok(vec![]) (which would release all seats!).
        if succeeded == 0 {
            return Err(format!(
                "all {} pi-engine socket(s) in {} failed to attest (last: {})",
                sockets.len(),
                self.socket.display(),
                last_err.unwrap_or_else(|| "unknown error".into())
            ));
        }
        Ok(all)
    }

    async fn deliver_to_inner(&self, session_id: &str, message: &str) -> Result<PathBuf, String> {
        if !self.socket.is_dir() {
            Self::deliver_socket(&self.socket, message).await?;
            return Ok(self.socket.clone());
        }
        let sockets = self.candidate_sockets()?;
        for sock in &sockets {
            if let Ok(sessions) = Self::attest_socket(sock).await {
                if sessions.iter().any(|s| s.id == session_id) {
                    Self::deliver_socket(sock, message).await?;
                    return Ok(sock.clone());
                }
            }
        }
        Err(format!(
            "no live pi-engine socket in {} attests session '{session_id}' (checked {} socket(s))",
            self.socket.display(),
            sockets.len()
        ))
    }

    async fn deliver_inner(&self, message: &str) -> Result<(), String> {
        if !self.socket.is_dir() {
            return Self::deliver_socket(&self.socket, message).await;
        }
        let sockets = self.candidate_sockets()?;
        let mut last_err = format!("no live pi-engine sockets in {}", self.socket.display());
        for sock in sockets {
            match Self::deliver_socket(&sock, message).await {
                Ok(()) => return Ok(()),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    async fn attest_socket(socket: &Path) -> Result<Vec<AttestedSession>, String> {
        let secret_path = PathBuf::from(format!("{}.secret", socket.display()));
        let secret = tokio::fs::read(&secret_path)
            .await
            .map_err(|e| format!("cannot read socket secret {}: {e}", secret_path.display()))?;
        if secret.len() != SECRET_BYTES {
            return Err(format!(
                "socket secret {} is {} bytes, want {SECRET_BYTES} — refusing to guess auth",
                secret_path.display(),
                secret.len()
            ));
        }

        let mut stream = tokio::time::timeout(
            std::time::Duration::from_secs(CONNECT_TIMEOUT_SECS),
            UnixStream::connect(socket),
        )
        .await
        .map_err(|_| format!("connect timeout to {}", socket.display()))?
        .map_err(|e| format!("connect to {}: {e}", socket.display()))?;

        let write_timeout = Duration::from_secs(IO_TIMEOUT_SECS);
        tokio::time::timeout(write_timeout, stream.write_all(&secret))
            .await
            .map_err(|_| "handshake write timeout".to_string())?
            .map_err(|e| format!("handshake write: {e}"))?;

        let id = next_id();
        let line = format!(
            "{}\n",
            serde_json::to_string(&serde_json::json!({"type": "list_sessions", "id": id}))
                .map_err(|e| format!("encode frame: {e}"))?
        );
        tokio::time::timeout(write_timeout, stream.write_all(line.as_bytes()))
            .await
            .map_err(|_| "frame write timeout".to_string())?
            .map_err(|e| format!("frame write: {e}"))?;

        let deadline = Instant::now() + Duration::from_secs(IO_TIMEOUT_SECS);
        let mut buf: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let remain = deadline
                .checked_duration_since(Instant::now())
                .ok_or_else(|| "response timeout — the engine never answered".to_string())?;
            let n = tokio::time::timeout(remain, stream.read(&mut chunk))
                .await
                .map_err(|_| "response timeout — the engine never answered".to_string())?
                .map_err(|e| format!("read: {e}"))?;
            if n == 0 {
                return Err("connection closed before a response".into());
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.len() > MAX_LINE_BYTES {
                return Err(format!(
                    "pi-engine line exceeded {MAX_LINE_BYTES} bytes — refusing to buffer"
                ));
            }
            while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                let line_bytes: Vec<u8> = buf.drain(..=pos).collect();
                let line_str = String::from_utf8_lossy(&line_bytes[..line_bytes.len() - 1])
                    .trim()
                    .to_string();
                if line_str.is_empty() {
                    continue;
                }
                let Ok(v) = serde_json::from_str::<Value>(&line_str) else {
                    continue;
                };
                if v.get("type").and_then(|t| t.as_str()) != Some("response") {
                    continue;
                }
                if v.get("id").and_then(|i| i.as_str()) != Some(id.as_str()) {
                    continue;
                }
                if v.get("success").and_then(|s| s.as_bool()) != Some(true) {
                    return Err(format!(
                        "engine refused list_sessions: {}",
                        v.get("error").and_then(|e| e.as_str()).unwrap_or("unknown error")
                    ));
                }
                // A success answer that carries no list is NOT "no sessions":
                // reading it that way would silently release every seat on the
                // host, which is the one thing the trait forbids.
                let rows = v
                    .pointer("/data/sessions")
                    .and_then(|s| s.as_array())
                    .ok_or_else(|| {
                        "list_sessions answered without data.sessions — refusing to read that as no sessions"
                            .to_string()
                    })?;
                return Ok(rows
                    .iter()
                    .filter_map(|row| {
                        Some(AttestedSession {
                            id: row.get("sessionId")?.as_str()?.to_string(),
                            last_activity_ms: None,
                            title: None,
                        })
                    })
                    .collect());
            }
        }
    }

    async fn deliver_socket(socket: &Path, message: &str) -> Result<(), String> {
        let secret_path = PathBuf::from(format!("{}.secret", socket.display()));
        let secret = tokio::fs::read(&secret_path)
            .await
            .map_err(|e| format!("cannot read socket secret {}: {e}", secret_path.display()))?;
        if secret.len() != SECRET_BYTES {
            return Err(format!(
                "socket secret {} is {} bytes, want {SECRET_BYTES} — refusing to guess auth",
                secret_path.display(),
                secret.len()
            ));
        }

        let mut stream = tokio::time::timeout(
            std::time::Duration::from_secs(CONNECT_TIMEOUT_SECS),
            UnixStream::connect(socket),
        )
        .await
        .map_err(|_| format!("connect timeout to {}", socket.display()))?
        .map_err(|e| format!("connect to {}: {e}", socket.display()))?;

        let write_timeout = Duration::from_secs(IO_TIMEOUT_SECS);
        tokio::time::timeout(write_timeout, stream.write_all(&secret))
            .await
            .map_err(|_| "handshake write timeout".to_string())?
            .map_err(|e| format!("handshake write: {e}"))?;

        let id = next_id();
        let line = format!(
            "{}\n",
            serde_json::to_string(&serde_json::json!({
                "type": "prompt",
                "message": message,
                "id": id,
                // the engine's own refusal names this field: a prompt against a
                // running turn is refused `session_busy ... names no
                // streamingBehavior` (measured live);
                // steer = queue at the next tool boundary, never interrupt
                "streamingBehavior": "steer",
            }))
            .map_err(|e| format!("encode frame: {e}"))?
        );
        tokio::time::timeout(write_timeout, stream.write_all(line.as_bytes()))
            .await
            .map_err(|_| "frame write timeout".to_string())?
            .map_err(|e| format!("frame write: {e}"))?;

        let deadline = Instant::now() + Duration::from_secs(IO_TIMEOUT_SECS);
        let mut buf: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let remain = deadline
                .checked_duration_since(Instant::now())
                .ok_or_else(|| "response timeout — the engine never answered".to_string())?;
            let n = tokio::time::timeout(remain, stream.read(&mut chunk))
                .await
                .map_err(|_| "response timeout — the engine never answered".to_string())?
                .map_err(|e| format!("read: {e}"))?;
            if n == 0 {
                return Err("connection closed before a response".into());
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.len() > MAX_LINE_BYTES {
                return Err(format!(
                    "pi-engine line exceeded {MAX_LINE_BYTES} bytes — refusing to buffer"
                ));
            }
            while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                let line_bytes: Vec<u8> = buf.drain(..=pos).collect();
                let line_str = String::from_utf8_lossy(&line_bytes[..line_bytes.len() - 1]).trim().to_string();
                if line_str.is_empty() {
                    continue;
                }
                let Ok(v) = serde_json::from_str::<Value>(&line_str) else {
                    continue;
                };
                if v.get("type").and_then(|t| t.as_str()) != Some("response") {
                    continue;
                }
                if v.get("id").and_then(|i| i.as_str()) != Some(id.as_str()) {
                    continue;
                }
                return if v.get("success").and_then(|s| s.as_bool()) == Some(true) {
                    Ok(())
                } else {
                    Err(format!(
                        "engine refused: {}",
                        v.get("error").and_then(|e| e.as_str()).unwrap_or("unknown error")
                    ))
                };
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::net::UnixListener;

    fn temp_socket(name: &str) -> PathBuf {
        // a Unix SOCKET: 108-byte sun_path, and $TMPDIR is the whole CI
        // checkout there (see ear/src/testnet.rs)
        let dir = crate::testnet::short_temp_dir(&format!("pi-engine-{name}"));
        dir.join("t-0123456789abcdef.sock")
    }

    #[tokio::test]
    async fn attest_lists_the_engines_sessions() {
        let socket = temp_socket("attest");
        let secret_file = PathBuf::from(format!("{}.secret", socket.display()));
        std::fs::write(&secret_file, vec![9u8; SECRET_BYTES]).unwrap();

        let listener = UnixListener::bind(&socket).unwrap();
        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut got = vec![0u8; SECRET_BYTES];
            conn.read_exact(&mut got).await.unwrap();
            let mut line = Vec::new();
            let mut b = [0u8; 1];
            loop {
                conn.read_exact(&mut b).await.unwrap();
                if b[0] == b'\n' { break; }
                line.push(b[0]);
            }
            let frame: Value = serde_json::from_slice(&line).unwrap();
            let reply = json!({
                "type": "response",
                "id": frame["id"].as_str().unwrap(),
                "success": true,
                "data": {"sessions": [{"sessionId": "ses-one"}, {"sessionId": "ses-two", "name": "x"}]},
            });
            conn.write_all(format!("{}\n", reply).to_string().as_bytes()).await.unwrap();
            frame
        });

        let adapter = build(socket.to_str().unwrap()).unwrap();
        let sessions = adapter.attest().await.expect("the engine answered a session list");
        let frame = server.await.unwrap();
        assert_eq!(frame["type"], "list_sessions", "attest asks the session-list question");
        assert_eq!(sessions.len(), 2);
        assert_eq!(sessions[0].id, "ses-one");
        assert_eq!(sessions[1].id, "ses-two");
        // the harness reports no last activity: unknown, never the epoch
        assert_eq!(sessions[0].last_activity_ms, None);

        let _ = std::fs::remove_file(&secret_file);
        let _ = std::fs::remove_file(&socket);
    }

    #[tokio::test]
    async fn attest_refuses_an_answer_without_a_session_list() {
        let socket = temp_socket("attestnolist");
        let secret_file = PathBuf::from(format!("{}.secret", socket.display()));
        std::fs::write(&secret_file, vec![9u8; SECRET_BYTES]).unwrap();

        let listener = UnixListener::bind(&socket).unwrap();
        tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut got = vec![0u8; SECRET_BYTES];
            conn.read_exact(&mut got).await.unwrap();
            let mut line = Vec::new();
            let mut b = [0u8; 1];
            loop {
                conn.read_exact(&mut b).await.unwrap();
                if b[0] == b'\n' { break; }
                line.push(b[0]);
            }
            let frame: Value = serde_json::from_slice(&line).unwrap();
            let reply = json!({"type": "response", "id": frame["id"].as_str().unwrap(), "success": true});
            conn.write_all(format!("{}\n", reply).to_string().as_bytes()).await.unwrap();
        });

        let adapter = build(socket.to_str().unwrap()).unwrap();
        let err = adapter.attest().await.expect_err("a listless answer must refuse");
        assert!(err.contains("refusing to read that as no sessions"), "err: {err}");

        let _ = std::fs::remove_file(&secret_file);
        let _ = std::fs::remove_file(&socket);
    }

    #[test]
    fn build_parses_path_and_refuses_empty() {
        assert_eq!(build("/tmp/t.sock").unwrap().kind(), "pi-engine");
        let err = build("").err().expect("empty arg must refuse");
        assert!(err.contains("empty"), "err: {err}");
    }

    #[tokio::test]
    async fn full_wire_against_mock_engine() {
        let socket = temp_socket("wire");
        let secret_file = PathBuf::from(format!("{}.secret", socket.display()));
        let secret: Vec<u8> = (0..SECRET_BYTES).map(|i| i as u8).collect();
        std::fs::write(&secret_file, &secret).unwrap();

        let listener = UnixListener::bind(&socket).unwrap();
        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut got = vec![0u8; SECRET_BYTES];
            conn.read_exact(&mut got).await.unwrap();
            assert_eq!(got, secret, "the 32-byte secret must arrive first, raw");

            let mut line = Vec::new();
            let mut b = [0u8; 1];
            loop {
                conn.read_exact(&mut b).await.unwrap();
                if b[0] == b'\n' { break; }
                line.push(b[0]);
            }
            let frame: Value = serde_json::from_slice(&line).unwrap();
            let reply = json!({
                "type": "response",
                "id": frame["id"].as_str().unwrap(),
                "success": true,
            });
            conn.write_all(format!("{}\n", reply).to_string().as_bytes()).await.unwrap();
            (frame, got)
        });

        let adapter = build(socket.to_str().unwrap()).unwrap();
        let dead = socket.parent().unwrap().join("dead.jsonl");
        let event = json!({"handle": "pilot", "text": "ping @omo"});
        adapter.deliver(&event, "room line from pilot: ping @omo", &dead).await;

        let (frame, _) = server.await.unwrap();
        assert_eq!(frame["type"], "prompt");
        assert_eq!(frame["streamingBehavior"], "steer");
        assert_eq!(frame["message"], "room line from pilot: ping @omo");
        assert!(frame["id"].as_str().unwrap().starts_with("chorux-ear-"));
        assert!(!dead.exists(), "a delivered wake never dead-letters");

        let _ = std::fs::remove_file(&secret_file);
        let _ = std::fs::remove_file(&socket);
    }

    #[tokio::test]
    async fn engine_refusal_dead_letters_the_exact_payload() {
        let socket = temp_socket("refused");
        let secret_file = PathBuf::from(format!("{}.secret", socket.display()));
        std::fs::write(&secret_file, vec![7u8; SECRET_BYTES]).unwrap();

        let listener = UnixListener::bind(&socket).unwrap();
        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut got = vec![0u8; SECRET_BYTES];
            conn.read_exact(&mut got).await.unwrap();
            let mut line = Vec::new();
            let mut b = [0u8; 1];
            loop {
                conn.read_exact(&mut b).await.unwrap();
                if b[0] == b'\n' { break; }
                line.push(b[0]);
            }
            let frame: Value = serde_json::from_slice(&line).unwrap();
            let reply = json!({"type": "response", "id": frame["id"].as_str().unwrap(), "success": false, "error": "session_busy"});
            conn.write_all(format!("{}\n", reply).to_string().as_bytes()).await.unwrap();
        });

        let adapter = build(socket.to_str().unwrap()).unwrap();
        let dead = socket.parent().unwrap().join("dead.jsonl");
        adapter
            .deliver(&json!({"handle": "pilot", "text": "ping"}), "room line from pilot: ping", &dead)
            .await;

        server.await.unwrap();
        let dead_line = std::fs::read_to_string(&dead).unwrap();
        assert!(dead_line.contains("engine refused"), "dead.jsonl: {dead_line}");
        assert!(dead_line.contains("room line from pilot: ping"), "the exact payload is preserved: {dead_line}");

        let _ = std::fs::remove_file(&secret_file);
        let _ = std::fs::remove_file(&socket);
        let _ = std::fs::remove_file(&dead);
    }

    #[tokio::test]
    async fn wrong_secret_length_refuses_before_connecting() {
        let socket = temp_socket("badsecret");
        let secret_file = PathBuf::from(format!("{}.secret", socket.display()));
        std::fs::write(&secret_file, vec![1u8; 5]).unwrap();

        let adapter = build(socket.to_str().unwrap()).unwrap();
        let dead = socket.parent().unwrap().join("dead.jsonl");
        adapter
            .deliver(&json!({"handle": "pilot", "text": "x"}), "room line from pilot: x", &dead)
            .await;

        let dead_line = std::fs::read_to_string(&dead).unwrap();
        assert!(dead_line.contains("want 32"), "dead.jsonl: {dead_line}");

        let _ = std::fs::remove_file(&secret_file);
        let _ = std::fs::remove_file(&dead);
    }

    /// The live leg: run with a real TUI socket via
    /// `SENPI_TEST_PI_ENGINE_SOCKET=<sock> cargo test -p chorux-ear pi_engine -- --ignored`.
    /// Uses `get_protocol_info` (an observe-class method) — it proves wire,
    /// auth and framing without waking anything.
    #[tokio::test]
    #[ignore]
    async fn live_socket_answers_get_protocol_info() {
        let socket = match std::env::var("SENPI_TEST_PI_ENGINE_SOCKET") {
            Ok(s) => PathBuf::from(s),
            Err(_) => return,
        };
        let secret_path = PathBuf::from(format!("{}.secret", socket.display()));
        let secret = tokio::fs::read(&secret_path).await.unwrap();
        assert_eq!(secret.len(), SECRET_BYTES);
        let mut stream = UnixStream::connect(&socket).await.unwrap();
        stream.write_all(&secret).await.unwrap();
        let id = "chorux-ear-selftest";
        stream
            .write_all(format!("{}\n", json!({"type": "get_protocol_info", "id": id})).to_string().as_bytes())
            .await
            .unwrap();
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let first_line = loop {
            let n = tokio::time::timeout(std::time::Duration::from_secs(5), stream.read(&mut chunk))
                .await
                .expect("the engine answered within 5s")
                .unwrap();
            assert!(n > 0, "connection closed before a response");
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                break String::from_utf8_lossy(&buf[..pos]).to_string();
            }
        };
        let v: Value = serde_json::from_str(&first_line).unwrap();
        assert_eq!(v["id"], "chorux-ear-selftest", "raw first line: {first_line}");
        assert_eq!(v["success"], true, "raw first line: {first_line}");
    }

    #[tokio::test]
    async fn dir_mode_attests_and_routes_deliver_to_owning_socket() {
        // sockets live here: short root, see ear/src/testnet.rs
        let dir = crate::testnet::short_temp_dir("pi-engine-dir");
        let sock_a = dir.join("t-1111111111111111.sock");
        let sock_b = dir.join("t-2222222222222222.sock");
        std::fs::write(format!("{}.secret", sock_a.display()), vec![3u8; SECRET_BYTES]).unwrap();
        std::fs::write(format!("{}.secret", sock_b.display()), vec![4u8; SECRET_BYTES]).unwrap();

        async fn serve_one(listener: UnixListener, sid: &'static str) -> Vec<String> {
            let mut got_types = Vec::new();
            for _ in 0..3 {
                let Ok(Ok((mut conn, _))) = tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    listener.accept(),
                )
                .await
                else {
                    break;
                };
                let mut sec = vec![0u8; SECRET_BYTES];
                conn.read_exact(&mut sec).await.unwrap();
                let mut line = Vec::new();
                let mut b = [0u8; 1];
                loop {
                    conn.read_exact(&mut b).await.unwrap();
                    if b[0] == b'\n' {
                        break;
                    }
                    line.push(b[0]);
                }
                let frame: Value = serde_json::from_slice(&line).unwrap();
                let kind = frame["type"].as_str().unwrap_or("").to_string();
                let id = frame["id"].as_str().unwrap_or("").to_string();
                got_types.push(kind.clone());
                let reply = if kind == "list_sessions" {
                    json!({"type": "response", "id": id, "success": true, "data": {"sessions": [{"sessionId": sid}]}})
                } else {
                    json!({"type": "response", "id": id, "success": true})
                };
                conn.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
            }
            got_types
        }

        let la = UnixListener::bind(&sock_a).unwrap();
        let lb = UnixListener::bind(&sock_b).unwrap();
        let sa = tokio::spawn(serve_one(la, "ses-alpha"));
        let sb = tokio::spawn(serve_one(lb, "ses-beta"));

        let adapter = PiEngine { socket: dir.clone() };
        let sessions = adapter.attest().await.unwrap();
        let ids: Vec<String> = sessions.into_iter().map(|s| s.id).collect();
        assert!(ids.contains(&"ses-alpha".to_string()));
        assert!(ids.contains(&"ses-beta".to_string()));

        let dead = dir.join("dead.jsonl");
        let ev = json!({"handle": "peer", "text": "ping"});
        adapter.deliver_to("ses-beta", &ev, "wake beta", &dead).await;
        assert!(!dead.exists(), "deliver_to must succeed without dead-lettering");

        let types_a = sa.await.unwrap();
        let types_b = sb.await.unwrap();
        assert!(!types_a.contains(&"prompt".to_string()));
        assert!(types_b.contains(&"prompt".to_string()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn dir_mode_attest_returns_err_when_all_sockets_fail() {
        let dir = crate::testnet::short_temp_dir("pi-engine-all-fail");
        let dead_sock = dir.join("t-dead000000000001.sock");
        // Create a stale socket file with valid secret (nobody listening -> connect fails)
        std::fs::write(&dead_sock, b"").unwrap();
        std::fs::write(
            PathBuf::from(format!("{}.secret", dead_sock.display())),
            vec![7u8; SECRET_BYTES],
        )
        .unwrap();

        let adapter = PiEngine { socket: dir.clone() };
        let err = adapter
            .attest()
            .await
            .expect_err("dir-mode must return Err when all sockets fail, never empty Ok([])");
        assert!(err.contains("failed to attest"), "err: {err}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
