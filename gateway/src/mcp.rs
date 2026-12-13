//! mcp.rs — the daemon half: one stock MCP streamable-HTTP client per
//! (gateway session, universe): initialize once, session-id echoed on every
//! POST, notifications/initialized, id-matched replies from SSE-framed or raw
//! bodies, one re-hello when the daemon forgot the session — never a fatal loop.
//!
//! The client is the whole claim story: the seats a gateway session joins are
//! held by THIS connection in THAT daemon (L19). The gateway owns the routing
//! (which connection serves which universe); it never owns the claim.

use std::time::Duration;

use serde_json::{json, Value};

pub const MCP_PROTOCOL_VERSION: &str = "2025-06-18";

pub struct McpClient {
    universe: String,
    base: String,
    http: reqwest::Client,
    session: Option<String>,
    next_id: u64,
}

/// What one POST came back with: the HTTP status (404 = the daemon no longer
/// knows the session) and, when the reply matched the request id, the
/// JSON-RPC response object.
struct PostOutcome {
    status: u16,
    reply: Option<Value>,
}

fn format_rpc_error(err: &Value) -> String {
    let msg = err
        .get("message")
        .and_then(|m| m.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| err.to_string());
    match err.get("code").and_then(|c| c.as_i64()) {
        Some(code) => format!("JSON-RPC error {code}: {msg}"),
        None => format!("JSON-RPC error: {msg}"),
    }
}

impl McpClient {
    pub fn new(universe: &str, base: &str, http: reqwest::Client) -> McpClient {
        McpClient {
            universe: universe.to_string(),
            base: base.trim_end_matches('/').to_string(),
            http,
            session: None,
            next_id: 0,
        }
    }

    pub fn is_ready(&self) -> bool {
        self.session.is_some()
    }

    fn bump(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    async fn post(&mut self, payload: &Value) -> Result<PostOutcome, String> {
        let mut req = self
            .http
            .post(format!("{}/mcp", self.base))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .timeout(Duration::from_secs(30))
            .body(serde_json::to_string(payload).map_err(|e| format!("encode: {e}"))?);
        if let Some(sid) = &self.session {
            req = req.header("mcp-session-id", sid);
        }
        let res = req.send().await.map_err(|e| format!("post: {e}"))?;
        let status = res.status().as_u16();
        // Only adopt/update the session header on 2xx responses — never let a
        // 4xx/5xx error clobber or fabricate a live session id.
        if (200..300).contains(&status) {
            if let Some(sid) = res.headers().get("mcp-session-id") {
                if let Ok(s) = sid.to_str() {
                    if !s.is_empty() {
                        self.session = Some(s.to_string());
                    }
                }
            }
        }
        let raw = res.text().await.map_err(|e| format!("body: {e}"))?;
        Ok(PostOutcome {
            status,
            reply: find_id_result(&raw, payload),
        })
    }

    /// The handshake: initialize (mints the daemon session), then
    /// notifications/initialized. Fail-loud on JSON-RPC errors or notification
    /// failures.
    pub async fn hello(&mut self) -> Result<(), String> {
        let t0 = std::time::Instant::now();
        self.session = None;
        let init = json!({
            "jsonrpc": "2.0", "id": self.bump(), "method": "initialize",
            "params": {
                "protocolVersion": MCP_PROTOCOL_VERSION, "capabilities": {},
                "clientInfo": { "name": format!("chorux-gateway:{}", self.universe), "version": env!("CHORUX_BUILD_VERSION") }
            }
        });
        let out = match self.post(&init).await {
            Ok(o) => o,
            Err(e) => {
                self.log_connect("fail", t0, &format!("initialize:{e}"));
                return Err(e);
            }
        };
        if !(200..300).contains(&out.status) {
            self.session = None;
            let msg = format!(
                "initialize to universe '{}' refused (HTTP {})",
                self.universe, out.status
            );
            self.log_connect("fail", t0, &msg);
            return Err(msg);
        }
        let Some(reply) = out.reply else {
            self.session = None;
            let msg = format!(
                "initialize to universe '{}' failed (no id-matched response, HTTP {})",
                self.universe, out.status
            );
            self.log_connect("fail", t0, &msg);
            return Err(msg);
        };
        if let Some(err) = reply.get("error") {
            self.session = None;
            let msg = format!(
                "initialize to universe '{}' returned {}",
                self.universe,
                format_rpc_error(err)
            );
            self.log_connect("fail", t0, &msg);
            return Err(msg);
        }
        let note = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
        match self.post(&note).await {
            Ok(o) if (200..300).contains(&o.status) => {}
            Ok(o) => {
                self.session = None;
                let msg = format!(
                    "notifications/initialized to universe '{}' refused (HTTP {})",
                    self.universe, o.status
                );
                self.log_connect("fail", t0, &msg);
                return Err(msg);
            }
            Err(e) => {
                self.session = None;
                let msg = format!("notifications/initialized to universe '{}' failed: {e}", self.universe);
                self.log_connect("fail", t0, &msg);
                return Err(msg);
            }
        }
        self.log_connect("ok", t0, "initialize");
        Ok(())
    }

    pub async fn replay_joins(&mut self, joins: &[Value]) -> Result<(), String> {
        for args in joins {
            let group = args.get("group").and_then(|v| v.as_str()).unwrap_or("");
            let req = json!({
                "jsonrpc": "2.0", "id": self.bump(), "method": "tools/call",
                "params": { "name": "join", "arguments": args }
            });
            let t0 = std::time::Instant::now();
            match self.post(&req).await {
                Ok(o) if (200..300).contains(&o.status) => {
                    let Some(reply) = o.reply else {
                        let msg = format!("auto-rejoin:{group} failed (no id-matched response)");
                        self.log_connect("fail", t0, &msg);
                        return Err(msg);
                    };
                    if let Some(err) = reply.get("error") {
                        let msg = format!("auto-rejoin:{group} {}", format_rpc_error(err));
                        self.log_connect("fail", t0, &msg);
                        return Err(msg);
                    }
                    let is_error = reply
                        .pointer("/result/isError")
                        .and_then(|b| b.as_bool())
                        .unwrap_or(false);
                    if is_error {
                        let text = reply
                            .pointer("/result/content/0/text")
                            .and_then(|t| t.as_str())
                            .unwrap_or("join refused");
                        let msg = format!("auto-rejoin:{group} refused: {text}");
                        self.log_connect("fail", t0, &msg);
                        return Err(msg);
                    }
                    self.log_connect("ok", t0, &format!("auto-rejoin:{group}"));
                }
                Ok(o) => {
                    let msg = format!("auto-rejoin:{group} HTTP {}", o.status);
                    self.log_connect("fail", t0, &msg);
                    return Err(msg);
                }
                Err(e) => {
                    let msg = format!("auto-rejoin:{group}:{e}");
                    self.log_connect("fail", t0, &msg);
                    return Err(msg);
                }
            }
        }
        Ok(())
    }

    pub async fn call_with_rejoin(
        &mut self,
        name: &str,
        args: &Value,
        replay_joins: &[Value],
    ) -> Result<Value, String> {
        let req = json!({
            "jsonrpc": "2.0", "id": self.bump(), "method": "tools/call",
            "params": { "name": name, "arguments": args }
        });
        let mut out = self.post(&req).await?;
        if out.status == 404 && self.session.is_some() {
            self.hello().await?;
            if name != "join" && !replay_joins.is_empty() {
                self.replay_joins(replay_joins).await?;
            }
            out = self.post(&req).await?;
        }
        let r = out
            .reply
            .ok_or_else(|| format!("{name} failed (no id-matched response, HTTP {})", out.status))?;
        if let Some(err) = r.get("error") {
            return Err(format!("{name} failed ({})", format_rpc_error(err)));
        }
        if !(200..300).contains(&out.status) {
            return Err(format!("{name} failed (HTTP {})", out.status));
        }
        let text = r
            .pointer("/result/content/0/text")
            .and_then(|t| t.as_str())
            .ok_or_else(|| format!("{name} failed (no result content[0].text)"))?;
        let is_error = r
            .pointer("/result/isError")
            .and_then(|b| b.as_bool())
            .unwrap_or(false);
        if is_error {
            return Err(text.to_string());
        }
        // the daemon's result object, verbatim — content array and all
        Ok(r.pointer("/result")
            .cloned()
            .unwrap_or_else(|| json!({})))
    }

    /// Session end: DELETE the daemon session — every seat this connection
    /// claimed releases (docs/02: Left is seat release; L19).
    pub async fn close(&mut self) -> Result<(), String> {
        let Some(sid) = self.session.clone() else {
            return Ok(());
        };
        let res = self
            .http
            .delete(format!("{}/mcp", self.base))
            .header("accept", "application/json, text/event-stream")
            .header("mcp-session-id", sid)
            .timeout(Duration::from_secs(15))
            .send()
            .await
            .map_err(|e| format!("delete: {e}"))?;
        self.session = None;
        if res.status().is_success() {
            Ok(())
        } else {
            Err(format!("delete refused: HTTP {}", res.status()))
        }
    }

    fn log_connect(&self, outcome: &str, t0: std::time::Instant, detail: &str) {
        eprintln!(
            "{}",
            json!({
                "event": "chorux.connect",
                "component": "chorux-gateway",
                "target": format!("chorux-core/{}", self.universe),
                "kind": "mcp",
                "outcome": outcome,
                "latency_ms": t0.elapsed().as_millis() as u64,
                "detail": detail,
            })
        );
    }
}

/// SSE-framed (multi-line or single-line `data:` blocks, CRLF or LF) or raw
/// JSON; the id-matched frame is the reply, everything else ignored.
fn find_id_result(raw: &str, payload: &Value) -> Option<Value> {
    let id = payload.get("id")?.as_u64()?;
    if raw.trim_start().starts_with('{') {
        if let Ok(v) = serde_json::from_str::<Value>(raw) {
            if v.get("id").and_then(|x| x.as_u64()) == Some(id) {
                return Some(v);
            }
        }
        return None;
    }
    let normalized = raw.replace("\r\n", "\n");
    for block in normalized.split("\n\n") {
        let data_lines: Vec<&str> = block
            .lines()
            .filter_map(|l| l.strip_prefix("data:").map(|s| s.strip_prefix(' ').unwrap_or(s)))
            .collect();
        if data_lines.is_empty() {
            continue;
        }
        let joined = data_lines.join("\n");
        if let Ok(v) = serde_json::from_str::<Value>(&joined) {
            if v.get("id").and_then(|x| x.as_u64()) == Some(id) {
                return Some(v);
            }
            continue;
        }
        // Fallback for non-standard blocks carrying multiple single-line JSON payloads
        for line in data_lines {
            if let Ok(v) = serde_json::from_str::<Value>(line.trim()) {
                if v.get("id").and_then(|x| x.as_u64()) == Some(id) {
                    return Some(v);
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_id_matched_frame_in_sse() {
        let raw = "event:message\ndata:{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\ndata:{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{}}\n\n";
        let p = json!({"id": 2});
        assert!(find_id_result(raw, &p).is_some());
        let p3 = json!({"id": 3});
        assert!(find_id_result(raw, &p3).is_none());
    }

    #[test]
    fn finds_multiline_crlf_sse_block() {
        let raw = "event: message\r\ndata: {\"jsonrpc\":\"2.0\",\r\ndata: \"id\": 5,\r\ndata: \"result\": {\"ok\": true}}\r\n\r\n";
        let p = json!({"id": 5});
        let found = find_id_result(raw, &p).expect("multiline SSE JSON must match");
        assert_eq!(found["result"]["ok"], true);
    }

    #[test]
    fn notification_without_id_yields_none() {
        let raw = "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n\n";
        let p = json!({"id": 8});
        assert!(find_id_result(raw, &p).is_none());
    }
}
