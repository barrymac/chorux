use std::collections::HashMap;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

pub const HEARTBEAT_PREFIX: &str = "chorux:directory:plane:";
pub const MANUAL_HASH_KEY: &str = "chorux:directory:manual";
pub const SESSION_PREFIX: &str = "chorux:gateway:session:";
pub const SESSION_TTL_SECS: u64 = 604_800;

fn log_redis_connect(target: &str, outcome: &str, latency_ms: u128, detail: &str) {
    eprintln!(
        "{}",
        serde_json::json!({
            "event": "chorux.connect",
            "component": "chorux-gateway",
            "target": target,
            "kind": "redis",
            "outcome": outcome,
            "latency_ms": latency_ms as u64,
            "detail": detail,
        })
    );
}

#[derive(Debug, Clone)]
pub struct PlaneRecord {
    pub plane: String,
    pub base: String,
    pub version: Option<String>,
    pub rooms: Option<u64>,
    pub occupants: Option<u64>,
    pub source: String,
    pub updated_at: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RedisDir {
    pub host: String,
    pub port: u16,
    pub password: Option<String>,
    pub db: u32,
}

impl RedisDir {
    pub fn parse(url: &str) -> Result<Self, String> {
        let rest = url
            .trim()
            .strip_prefix("redis://")
            .ok_or_else(|| format!("redis url '{url}' must start with redis://"))?;
        let (auth_host, db_str) = match rest.split_once('/') {
            Some((a, d)) => (a, Some(d)),
            None => (rest, None),
        };
        let (password, host_port) = match auth_host.rsplit_once('@') {
            Some((auth, hp)) => {
                let pw = match auth.split_once(':') {
                    Some((_, p)) => p,
                    None => auth,
                };
                (if pw.is_empty() { None } else { Some(pw.to_string()) }, hp)
            }
            None => (None, auth_host),
        };
        let (host, port) = match host_port.rsplit_once(':') {
            Some((h, p)) => {
                let port = p
                    .parse::<u16>()
                    .map_err(|_| format!("redis url has invalid port '{p}'"))?;
                (h.to_string(), port)
            }
            None => (host_port.to_string(), 6379),
        };
        if host.is_empty() {
            return Err("redis url host is empty".into());
        }
        let db = match db_str {
            Some(s) if !s.is_empty() => s
                .parse::<u32>()
                .map_err(|_| format!("redis url has invalid db '{s}'"))?,
            _ => 0,
        };
        Ok(RedisDir {
            host,
            port,
            password,
            db,
        })
    }

    async fn connect(&self) -> Result<RespConn, String> {
        let t0 = std::time::Instant::now();
        let addr = format!("{}:{}", self.host, self.port);
        let stream = match tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(&addr)).await {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                let msg = format!("redis connect to {addr} failed: {e}");
                log_redis_connect(&addr, "fail", t0.elapsed().as_millis(), &msg);
                return Err(msg);
            }
            Err(_) => {
                let msg = format!("redis connect to {addr} timed out");
                log_redis_connect(&addr, "fail", t0.elapsed().as_millis(), &msg);
                return Err(msg);
            }
        };
        let mut conn = RespConn::new(stream);
        if let Some(ref pw) = self.password {
            match conn.cmd(&["AUTH", pw]).await? {
                RespVal::Simple(_) => {}
                RespVal::Error(e) => {
                    let msg = format!("redis AUTH refused: {e}");
                    log_redis_connect(&addr, "fail", t0.elapsed().as_millis(), &msg);
                    return Err(msg);
                }
                other => return Err(format!("redis AUTH unexpected reply: {other:?}")),
            }
        }
        if self.db != 0 {
            let db_s = self.db.to_string();
            match conn.cmd(&["SELECT", &db_s]).await? {
                RespVal::Simple(_) => {}
                RespVal::Error(e) => {
                    let msg = format!("redis SELECT {} refused: {e}", self.db);
                    log_redis_connect(&addr, "fail", t0.elapsed().as_millis(), &msg);
                    return Err(msg);
                }
                other => return Err(format!("redis SELECT unexpected reply: {other:?}")),
            }
        }
        Ok(conn)
    }

    pub async fn get_session(&self, sid: &str) -> Result<Option<String>, String> {
        let t0 = std::time::Instant::now();
        let key = format!("{SESSION_PREFIX}{sid}");
        let mut conn = self.connect().await?;
        let val = match conn.cmd(&["GET", &key]).await? {
            RespVal::Bulk(v) => v,
            RespVal::Error(e) => return Err(format!("redis GET session error: {e}")),
            other => return Err(format!("redis GET session unexpected: {other:?}")),
        };
        if val.is_some() {
            let ttl_s = SESSION_TTL_SECS.to_string();
            let _ = conn.cmd(&["EXPIRE", &key, &ttl_s]).await;
            log_redis_connect(
                &format!("{}:{}", self.host, self.port),
                "ok",
                t0.elapsed().as_millis(),
                &format!("session-hydrate:{sid}"),
            );
        }
        Ok(val)
    }

    pub async fn put_session(&self, sid: &str, payload: &str) -> Result<(), String> {
        let t0 = std::time::Instant::now();
        let key = format!("{SESSION_PREFIX}{sid}");
        let ttl_s = SESSION_TTL_SECS.to_string();
        let mut conn = self.connect().await?;
        match conn.cmd(&["SET", &key, payload, "EX", &ttl_s]).await? {
            RespVal::Simple(_) => {
                log_redis_connect(
                    &format!("{}:{}", self.host, self.port),
                    "ok",
                    t0.elapsed().as_millis(),
                    &format!("session-save:{sid}"),
                );
                Ok(())
            }
            RespVal::Error(e) => Err(format!("redis SET session error: {e}")),
            other => Err(format!("redis SET session unexpected: {other:?}")),
        }
    }

    pub async fn delete_session(&self, sid: &str) -> Result<(), String> {
        let key = format!("{SESSION_PREFIX}{sid}");
        let mut conn = self.connect().await?;
        match conn.cmd(&["DEL", &key]).await? {
            RespVal::Int(_) => Ok(()),
            RespVal::Error(e) => Err(format!("redis DEL session error: {e}")),
            other => Err(format!("redis DEL session unexpected: {other:?}")),
        }
    }

    pub async fn ping(&self) -> Result<(), String> {
        let mut conn = self.connect().await?;
        match conn.cmd(&["PING"]).await? {
            RespVal::Simple(_) => Ok(()),
            RespVal::Error(e) => Err(format!("redis PING error: {e}")),
            other => Err(format!("redis PING unexpected: {other:?}")),
        }
    }

    pub async fn upsert_manual(&self, plane: &str, base: &str) -> Result<(), String> {
        let mut conn = self.connect().await?;
        match conn.cmd(&["HSET", MANUAL_HASH_KEY, plane, base]).await? {
            RespVal::Int(_) | RespVal::Simple(_) => Ok(()),
            RespVal::Error(e) => Err(format!("redis HSET error: {e}")),
            other => Err(format!("redis HSET unexpected: {other:?}")),
        }
    }

    pub async fn delete_manual(&self, plane: &str) -> Result<bool, String> {
        let mut conn = self.connect().await?;
        match conn.cmd(&["HDEL", MANUAL_HASH_KEY, plane]).await? {
            RespVal::Int(n) => Ok(n > 0),
            RespVal::Error(e) => Err(format!("redis HDEL error: {e}")),
            other => Err(format!("redis HDEL unexpected: {other:?}")),
        }
    }

    pub async fn list_planes(&self) -> Result<HashMap<String, PlaneRecord>, String> {
        let mut conn = self.connect().await?;
        let mut out: HashMap<String, PlaneRecord> = HashMap::new();

        if let RespVal::Array(items) = conn.cmd(&["HGETALL", MANUAL_HASH_KEY]).await? {
            let mut it = items.into_iter();
            while let (Some(k), Some(v)) = (it.next(), it.next()) {
                if let (Some(plane), Some(base)) = (k.into_string(), v.into_string()) {
                    let base = base.trim().trim_end_matches('/').to_string();
                    if !plane.is_empty() && (base.starts_with("http://") || base.starts_with("https://")) {
                        out.insert(
                            plane.clone(),
                            PlaneRecord {
                                plane,
                                base,
                                version: None,
                                rooms: None,
                                occupants: None,
                                source: "redis-manual".into(),
                                updated_at: None,
                            },
                        );
                    }
                }
            }
        }

        let pattern = format!("{HEARTBEAT_PREFIX}*");
        if let RespVal::Array(keys) = conn.cmd(&["KEYS", &pattern]).await? {
            let key_strs: Vec<String> = keys.into_iter().filter_map(|v| v.into_string()).collect();
            if !key_strs.is_empty() {
                let mut args: Vec<&str> = Vec::with_capacity(key_strs.len() + 1);
                args.push("MGET");
                for k in &key_strs {
                    args.push(k.as_str());
                }
                if let RespVal::Array(vals) = conn.cmd(&args).await? {
                    for val in vals {
                        let Some(raw) = val.into_string() else { continue };
                        let Ok(v) = serde_json::from_str::<Value>(&raw) else { continue };
                        let Some(plane) = v.get("plane").and_then(|x| x.as_str()) else { continue };
                        let Some(base) = v.get("base").and_then(|x| x.as_str()) else { continue };
                        let base = base.trim().trim_end_matches('/');
                        if !base.starts_with("http://") && !base.starts_with("https://") {
                            continue;
                        }
                        out.insert(
                            plane.to_string(),
                            PlaneRecord {
                                plane: plane.to_string(),
                                base: base.to_string(),
                                version: v.get("version").and_then(|x| x.as_str()).map(str::to_string),
                                rooms: v.get("rooms").and_then(|x| x.as_u64()),
                                occupants: v.get("occupants").and_then(|x| x.as_u64()),
                                source: "redis-heartbeat".into(),
                                updated_at: v.get("updatedAt").and_then(|x| x.as_str()).map(str::to_string),
                            },
                        );
                    }
                }
            }
        }

        Ok(out)
    }
}

#[derive(Debug)]
enum RespVal {
    Simple(String),
    Error(String),
    Int(i64),
    Bulk(Option<String>),
    Array(Vec<RespVal>),
}

impl RespVal {
    fn into_string(self) -> Option<String> {
        match self {
            RespVal::Bulk(s) => s,
            RespVal::Simple(s) => Some(s),
            _ => None,
        }
    }
}

struct RespConn {
    reader: BufReader<TcpStream>,
}

impl RespConn {
    fn new(stream: TcpStream) -> Self {
        RespConn {
            reader: BufReader::new(stream),
        }
    }

    async fn cmd(&mut self, args: &[&str]) -> Result<RespVal, String> {
        let mut buf = Vec::new();
        buf.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for a in args {
            buf.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            buf.extend_from_slice(a.as_bytes());
            buf.extend_from_slice(b"\r\n");
        }
        tokio::time::timeout(Duration::from_secs(3), self.reader.get_mut().write_all(&buf))
            .await
            .map_err(|_| "redis write timed out".to_string())?
            .map_err(|e| format!("redis write failed: {e}"))?;
        tokio::time::timeout(Duration::from_secs(3), self.read_val())
            .await
            .map_err(|_| "redis read timed out".to_string())?
    }

    fn read_val<'a>(
        &'a mut self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<RespVal, String>> + Send + 'a>>
    {
        Box::pin(async move {
            let line = self.read_line().await?;
            let mut chars = line.chars();
            let prefix = chars.next().ok_or_else(|| "empty RESP line".to_string())?;
            let rest = chars.as_str();
            match prefix {
                '+' => Ok(RespVal::Simple(rest.to_string())),
                '-' => Ok(RespVal::Error(rest.to_string())),
                ':' => {
                    let n = rest
                        .parse::<i64>()
                        .map_err(|e| format!("invalid RESP int '{rest}': {e}"))?;
                    Ok(RespVal::Int(n))
                }
                '$' => {
                    let len = rest
                        .parse::<i64>()
                        .map_err(|e| format!("invalid RESP bulk len '{rest}': {e}"))?;
                    if len < 0 {
                        return Ok(RespVal::Bulk(None));
                    }
                    let mut data = vec![0u8; len as usize];
                    self.reader
                        .read_exact(&mut data)
                        .await
                        .map_err(|e| format!("redis bulk read failed: {e}"))?;
                    let mut crlf = [0u8; 2];
                    self.reader
                        .read_exact(&mut crlf)
                        .await
                        .map_err(|e| format!("redis crlf read failed: {e}"))?;
                    Ok(RespVal::Bulk(Some(String::from_utf8_lossy(&data).into_owned())))
                }
                '*' => {
                    let count = rest
                        .parse::<i64>()
                        .map_err(|e| format!("invalid RESP array len '{rest}': {e}"))?;
                    if count < 0 {
                        return Ok(RespVal::Array(Vec::new()));
                    }
                    let mut items = Vec::with_capacity(count as usize);
                    for _ in 0..count {
                        items.push(self.read_val().await?);
                    }
                    Ok(RespVal::Array(items))
                }
                other => Err(format!("unexpected RESP prefix '{other}'")),
            }
        })
    }

    async fn read_line(&mut self) -> Result<String, String> {
        let mut s = String::new();
        let n = self
            .reader
            .read_line(&mut s)
            .await
            .map_err(|e| format!("redis read_line failed: {e}"))?;
        if n == 0 {
            return Err("redis EOF".into());
        }
        Ok(s.trim_end_matches(['\r', '\n']).to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_redis_urls() {
        let r = RedisDir::parse("redis://:s3cr3t@redis-host:6380/10").unwrap();
        assert_eq!(r.host, "redis-host");
        assert_eq!(r.port, 6380);
        assert_eq!(r.password.as_deref(), Some("s3cr3t"));
        assert_eq!(r.db, 10);

        let r2 = RedisDir::parse("redis://localhost").unwrap();
        assert_eq!(r2.host, "localhost");
        assert_eq!(r2.port, 6379);
        assert_eq!(r2.password, None);
        assert_eq!(r2.db, 0);

        assert!(RedisDir::parse("http://localhost:6379").is_err());
    }
}
