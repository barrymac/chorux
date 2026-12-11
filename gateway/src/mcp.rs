//! mcp.rs — the daemon half: one stock MCP streamable-HTTP client per
//! (gateway session, universe), bridge/src/mcp.rs's proven shape (initialize
//! once, session-id echoed on every POST, notifications/initialized,
//! id-matched replies from SSE-framed or raw bodies, one re-hello when the
//! daemon forgot the session — never a fatal loop).
//!
//! The client is the whole claim story: the seats a gateway session joins are
//! held by THIS connection in THAT daemon (L19). The gateway owns the routing
//! (which connection serves which universe); it never owns the claim.

use std::time::Duration;

use serde_json::{json, Value};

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
        if let Some(sid) = res.headers().get("mcp-session-id") {
            if let Ok(s) = sid.to_str() {
                self.session = Some(s.to_string());
            }
        }
        let status = res.status().as_u16();
        let raw = res.text().await.map_err(|e| format!("body: {e}"))?;
        Ok(PostOutcome {
            status,
            reply: find_id_result(&raw, payload),
        })
    }

    /// The handshake: initialize (mints the daemon session), then
    /// notifications/initialized. A session lost is re-helloed, never fatal.
    pub async fn hello(&mut self) -> Result<(), String> {
        let t0 = std::time::Instant::now();
        self.session = None;
        let init = json!({
            "jsonrpc": "2.0", "id": self.bump(), "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26", "capabilities": {},
                "clientInfo": { "name": format!("chorux-gateway:{}", self.universe), "version": env!("CHORUX_BUILD_VERSION") }
            }
        });
        let out = match self.post(&init).await {
            Ok(o) => o,
            Err(e) => {
                eprintln!(
                    "{}",
                    json!({
                        "event": "chorux.connect",
                        "component": "chorux-gateway",
                        "target": format!("chorux-core/{}", self.universe),
                        "kind": "mcp",
                        "outcome": "fail",
                        "latency_ms": t0.elapsed().as_millis() as u64,
                        "detail": format!("initialize:{e}"),
                    })
                );
                return Err(e);
            }
        };
        if out.reply.is_none() {
            let msg = format!(
                "initialize to universe '{}' failed (no id-matched response, HTTP {})",
                self.universe, out.status
            );
            eprintln!(
                "{}",
                json!({
                    "event": "chorux.connect",
                    "component": "chorux-gateway",
                    "target": format!("chorux-core/{}", self.universe),
                    "kind": "mcp",
                    "outcome": "fail",
                    "latency_ms": t0.elapsed().as_millis() as u64,
                    "detail": msg,
                })
            );
            return Err(msg);
        }
        let note = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
        let _ = self.post(&note).await;
        eprintln!(
            "{}",
            json!({
                "event": "chorux.connect",
                "component": "chorux-gateway",
                "target": format!("chorux-core/{}", self.universe),
                "kind": "mcp",
                "outcome": "ok",
                "latency_ms": t0.elapsed().as_millis() as u64,
                "detail": "initialize",
            })
        );
        Ok(())
    }

    pub async fn replay_joins(&mut self, joins: &[Value]) {
        for args in joins {
            let req = json!({
                "jsonrpc": "2.0", "id": self.bump(), "method": "tools/call",
                "params": { "name": "join", "arguments": args }
            });
            let t0 = std::time::Instant::now();
            match self.post(&req).await {
                Ok(o) if o.status >= 200 && o.status < 300 => {
                    eprintln!(
                        "{}",
                        json!({
                            "event": "chorux.connect",
                            "component": "chorux-gateway",
                            "target": format!("chorux-core/{}", self.universe),
                            "kind": "mcp",
                            "outcome": "ok",
                            "latency_ms": t0.elapsed().as_millis() as u64,
                            "detail": format!("auto-rejoin:{}", args.get("group").and_then(|v| v.as_str()).unwrap_or("")),
                        })
                    );
                }
                Ok(o) => {
                    eprintln!(
                        "{}",
                        json!({
                            "event": "chorux.connect",
                            "component": "chorux-gateway",
                            "target": format!("chorux-core/{}", self.universe),
                            "kind": "mcp",
                            "outcome": "fail",
                            "latency_ms": t0.elapsed().as_millis() as u64,
                            "detail": format!("auto-rejoin HTTP {}", o.status),
                        })
                    );
                }
                Err(e) => {
                    eprintln!(
                        "{}",
                        json!({
                            "event": "chorux.connect",
                            "component": "chorux-gateway",
                            "target": format!("chorux-core/{}", self.universe),
                            "kind": "mcp",
                            "outcome": "fail",
                            "latency_ms": t0.elapsed().as_millis() as u64,
                            "detail": format!("auto-rejoin:{e}"),
                        })
                    );
                }
            }
        }
    }

    pub async fn call(&mut self, name: &str, args: &Value) -> Result<Value, String> {
        self.call_with_rejoin(name, args, &[]).await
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
                self.replay_joins(replay_joins).await;
            }
            out = self.post(&req).await?;
        }
        let r = out
            .reply
            .ok_or_else(|| format!("{name} failed (no id-matched response, HTTP {})", out.status))?;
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
}

/// bridge-verbatim in shape: SSE-framed (data: blocks per response) or raw
/// JSON; the id-matched frame is the reply, everything else ignored.
fn find_id_result(raw: &str, payload: &Value) -> Option<Value> {
    let id = payload.get("id")?.as_u64()?;
    let candidates: Vec<&str> = if raw.trim_start().starts_with('{') {
        vec![raw]
    } else {
        raw.lines()
            .filter(|l| l.starts_with("data:"))
            .map(|l| l.trim_start_matches("data:").trim())
            .collect()
    };
    for cand in candidates {
        if let Ok(v) = serde_json::from_str::<Value>(cand) {
            if v.get("id").and_then(|x| x.as_u64()) == Some(id) {
                return Some(v);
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
    fn notification_without_id_yields_none() {
        let raw = "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n\n";
        let p = json!({"id": 8});
        assert!(find_id_result(raw, &p).is_none());
    }
}
