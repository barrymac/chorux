use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

pub const HEARTBEAT_PREFIX: &str = "chorux:directory:plane:";
pub const MANUAL_HASH_KEY: &str = "chorux:directory:manual";
pub const SESSION_PREFIX: &str = "chorux:gateway:session:";
pub const SESSION_TTL_SECS: u64 = 604_800;
const SESSION_META_FIELD: &str = "__meta__";

const MAX_IDLE_CONNS: usize = 8;
const MAX_RESP_LINE_BYTES: usize = 64 * 1024;
const MAX_RESP_BULK_BYTES: usize = 4 * 1024 * 1024;
const MAX_RESP_ARRAY_LEN: usize = 65_536;
const MAX_RESP_DEPTH: usize = 8;
const MAX_SCAN_ITERATIONS: usize = 1_000;
const MGET_CHUNK_SIZE: usize = 200;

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

#[derive(Clone)]
pub struct RedisDir {
    pub host: String,
    pub port: u16,
    pub password: Option<String>,
    pub db: u32,
    pool: Arc<tokio::sync::Mutex<Vec<RespConn>>>,
}

impl fmt::Debug for RedisDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisDir")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("has_password", &self.password.is_some())
            .field("db", &self.db)
            .finish()
    }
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
        let (host, port) = if let Some(after_open) = host_port.strip_prefix('[') {
            let Some((h, tail)) = after_open.split_once(']') else {
                return Err(format!("redis url has unclosed IPv6 host '{host_port}'"));
            };
            let port = if tail.is_empty() {
                6379
            } else if let Some(p) = tail.strip_prefix(':') {
                p.parse::<u16>()
                    .map_err(|_| format!("redis url has invalid port '{p}'"))?
            } else {
                return Err(format!("redis url has invalid IPv6 host/port '{host_port}'"));
            };
            (h.to_string(), port)
        } else {
            match host_port.rsplit_once(':') {
                Some((h, p)) => {
                    let port = p
                        .parse::<u16>()
                        .map_err(|_| format!("redis url has invalid port '{p}'"))?;
                    (h.to_string(), port)
                }
                None => (host_port.to_string(), 6379),
            }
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
            pool: Arc::new(tokio::sync::Mutex::new(Vec::new())),
        })
    }

    pub fn socket_addr(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    async fn connect(&self) -> Result<RespConn, String> {
        let t0 = std::time::Instant::now();
        let addr = self.socket_addr();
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
        let _ = stream.set_nodelay(true);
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

    async fn checkout(&self) -> Result<(RespConn, bool), String> {
        if let Some(conn) = self.pool.lock().await.pop() {
            return Ok((conn, true));
        }
        Ok((self.connect().await?, false))
    }

    async fn checkin(&self, conn: RespConn) {
        let mut pool = self.pool.lock().await;
        if pool.len() < MAX_IDLE_CONNS {
            pool.push(conn);
        }
    }

    /// Execute a Redis operation against a pooled connection; if a reused
    /// connection fails (stale peer close / broken pipe), drop it and retry
    /// once on a fresh connection.
    async fn run_pooled<T, F, Fut>(&self, op: F) -> Result<T, String>
    where
        F: Fn(RespConn) -> Fut,
        Fut: std::future::Future<Output = Result<(RespConn, T), String>>,
    {
        let (conn, reused) = self.checkout().await?;
        match op(conn).await {
            Ok((conn, val)) => {
                self.checkin(conn).await;
                Ok(val)
            }
            Err(first_err) if reused => {
                // Reused connection went stale (broken pipe / EOF) — reconnect once.
                let fresh = self.connect().await?;
                let (conn, val) = op(fresh).await.map_err(|e| {
                    format!("{e} (after stale-conn retry; first error: {first_err})")
                })?;
                self.checkin(conn).await;
                Ok(val)
            }
            Err(e) => Err(e),
        }
    }

    /// Mark a gateway session as existing in Redis using a Hash so concurrent
    /// seat writes across HA replicas never overwrite each other.
    pub async fn create_session(&self, sid: &str) -> Result<(), String> {
        let t0 = std::time::Instant::now();
        let key = format!("{SESSION_PREFIX}{sid}");
        let ttl_s = SESSION_TTL_SECS.to_string();
        let addr = self.socket_addr();
        self.run_pooled(|mut conn| {
            let key = key.clone();
            let ttl_s = ttl_s.clone();
            async move {
                match conn.cmd(&["HSET", &key, SESSION_META_FIELD, "{}"]).await? {
                    RespVal::Int(_) | RespVal::Simple(_) => {}
                    RespVal::Error(e) => return Err(format!("redis HSET session meta error: {e}")),
                    other => return Err(format!("redis HSET session meta unexpected: {other:?}")),
                }
                match conn.cmd(&["EXPIRE", &key, &ttl_s]).await? {
                    RespVal::Int(_) | RespVal::Simple(_) => Ok((conn, ())),
                    RespVal::Error(e) => Err(format!("redis EXPIRE session error: {e}")),
                    other => Err(format!("redis EXPIRE session unexpected: {other:?}")),
                }
            }
        })
        .await?;
        log_redis_connect(&addr, "ok", t0.elapsed().as_millis(), &format!("session-create:{sid}"));
        Ok(())
    }

    /// Upsert one seat field in the session's Redis Hash (HSET) + refresh TTL.
    pub async fn put_session_seat(&self, sid: &str, field: &str, seat_json: &str) -> Result<(), String> {
        let t0 = std::time::Instant::now();
        let key = format!("{SESSION_PREFIX}{sid}");
        let ttl_s = SESSION_TTL_SECS.to_string();
        let addr = self.socket_addr();
        self.run_pooled(|mut conn| {
            let key = key.clone();
            let field = field.to_string();
            let seat_json = seat_json.to_string();
            let ttl_s = ttl_s.clone();
            async move {
                match conn.cmd(&["HSET", &key, &field, &seat_json]).await? {
                    RespVal::Int(_) | RespVal::Simple(_) => {}
                    RespVal::Error(e) => return Err(format!("redis HSET session seat error: {e}")),
                    other => return Err(format!("redis HSET session seat unexpected: {other:?}")),
                }
                match conn.cmd(&["EXPIRE", &key, &ttl_s]).await? {
                    RespVal::Int(_) | RespVal::Simple(_) => Ok((conn, ())),
                    RespVal::Error(e) => Err(format!("redis EXPIRE session error: {e}")),
                    other => Err(format!("redis EXPIRE session unexpected: {other:?}")),
                }
            }
        })
        .await?;
        log_redis_connect(&addr, "ok", t0.elapsed().as_millis(), &format!("session-seat:{sid}"));
        Ok(())
    }

    /// Hydrate a session's saved seats from its Redis Hash (`HGETALL`).
    /// Returns `Ok(None)` when the key does not exist; `Ok(Some(seat_jsons))`
    /// when the session exists (empty vec if initialized with no joins yet).
    /// Transparently handles legacy JSON-array string keys (`WRONGTYPE`) during
    /// rolling upgrades.
    pub async fn get_session_seats(&self, sid: &str) -> Result<Option<Vec<String>>, String> {
        let t0 = std::time::Instant::now();
        let key = format!("{SESSION_PREFIX}{sid}");
        let ttl_s = SESSION_TTL_SECS.to_string();
        let addr = self.socket_addr();
        let res = self
            .run_pooled(|mut conn| {
                let key = key.clone();
                let ttl_s = ttl_s.clone();
                async move {
                    match conn.cmd(&["HGETALL", &key]).await? {
                        RespVal::Array(items) => {
                            if items.is_empty() {
                                return Ok((conn, None));
                            }
                            let mut seats = Vec::new();
                            let mut it = items.into_iter();
                            while let (Some(k), Some(v)) = (it.next(), it.next()) {
                                let Some(field) = k.into_string() else { continue };
                                if field == SESSION_META_FIELD {
                                    continue;
                                }
                                if let Some(val) = v.into_string() {
                                    seats.push(val);
                                }
                            }
                            if let Err(e) = conn.cmd(&["EXPIRE", &key, &ttl_s]).await {
                                eprintln!("chorux-gateway: redis EXPIRE refresh failed for {key}: {e}");
                            }
                            Ok((conn, Some(seats)))
                        }
                        RespVal::Error(e) if e.contains("WRONGTYPE") => {
                            // Legacy pre-Hash session string key: read JSON array cleanly.
                            match conn.cmd(&["GET", &key]).await? {
                                RespVal::Bulk(Some(raw)) => {
                                    let seats = match serde_json::from_str::<Value>(&raw) {
                                        Ok(Value::Array(arr)) => {
                                            arr.into_iter().map(|v| v.to_string()).collect()
                                        }
                                        _ => Vec::new(),
                                    };
                                    if let Err(ex) = conn.cmd(&["EXPIRE", &key, &ttl_s]).await {
                                        eprintln!("chorux-gateway: redis EXPIRE refresh failed for legacy {key}: {ex}");
                                    }
                                    Ok((conn, Some(seats)))
                                }
                                RespVal::Bulk(None) => Ok((conn, None)),
                                RespVal::Error(ge) => Err(format!("redis GET legacy session error: {ge}")),
                                other => Err(format!("redis GET legacy session unexpected: {other:?}")),
                            }
                        }
                        RespVal::Error(e) => Err(format!("redis HGETALL session error: {e}")),
                        other => Err(format!("redis HGETALL session unexpected: {other:?}")),
                    }
                }
            })
            .await?;
        if res.is_some() {
            log_redis_connect(&addr, "ok", t0.elapsed().as_millis(), &format!("session-hydrate:{sid}"));
        }
        Ok(res)
    }

    pub async fn delete_session(&self, sid: &str) -> Result<bool, String> {
        let key = format!("{SESSION_PREFIX}{sid}");
        self.run_pooled(|mut conn| {
            let key = key.clone();
            async move {
                match conn.cmd(&["DEL", &key]).await? {
                    RespVal::Int(n) => Ok((conn, n > 0)),
                    RespVal::Error(e) => Err(format!("redis DEL session error: {e}")),
                    other => Err(format!("redis DEL session unexpected: {other:?}")),
                }
            }
        })
        .await
    }

    pub async fn ping(&self) -> Result<(), String> {
        self.run_pooled(|mut conn| async move {
            match conn.cmd(&["PING"]).await? {
                RespVal::Simple(_) => Ok((conn, ())),
                RespVal::Error(e) => Err(format!("redis PING error: {e}")),
                other => Err(format!("redis PING unexpected: {other:?}")),
            }
        })
        .await
    }

    pub async fn upsert_manual(&self, plane: &str, base: &str) -> Result<(), String> {
        self.run_pooled(|mut conn| {
            let plane = plane.to_string();
            let base = base.to_string();
            async move {
                match conn.cmd(&["HSET", MANUAL_HASH_KEY, &plane, &base]).await? {
                    RespVal::Int(_) | RespVal::Simple(_) => Ok((conn, ())),
                    RespVal::Error(e) => Err(format!("redis HSET error: {e}")),
                    other => Err(format!("redis HSET unexpected: {other:?}")),
                }
            }
        })
        .await
    }

    pub async fn delete_manual(&self, plane: &str) -> Result<bool, String> {
        self.run_pooled(|mut conn| {
            let plane = plane.to_string();
            async move {
                match conn.cmd(&["HDEL", MANUAL_HASH_KEY, &plane]).await? {
                    RespVal::Int(n) => Ok((conn, n > 0)),
                    RespVal::Error(e) => Err(format!("redis HDEL error: {e}")),
                    other => Err(format!("redis HDEL unexpected: {other:?}")),
                }
            }
        })
        .await
    }

    pub async fn list_planes(&self) -> Result<HashMap<String, PlaneRecord>, String> {
        self.run_pooled(|mut conn| async move {
            let mut out: HashMap<String, PlaneRecord> = HashMap::new();

            match conn.cmd(&["HGETALL", MANUAL_HASH_KEY]).await? {
                RespVal::Array(items) => {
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
                            } else {
                                eprintln!(
                                    "chorux-gateway: skipping invalid manual plane entry in Redis ('{plane}' -> '{base}')"
                                );
                            }
                        }
                    }
                }
                RespVal::Error(e) => return Err(format!("redis HGETALL manual planes error: {e}")),
                other => return Err(format!("redis HGETALL manual planes unexpected: {other:?}")),
            }

            // Non-blocking SCAN replaces O(N) blocking KEYS *
            let pattern = format!("{HEARTBEAT_PREFIX}*");
            let mut cursor = "0".to_string();
            let mut seen_keys = HashSet::new();
            let mut key_strs = Vec::new();
            let mut iters = 0usize;
            loop {
                iters += 1;
                if iters > MAX_SCAN_ITERATIONS {
                    return Err("redis SCAN exceeded max iterations".into());
                }
                match conn
                    .cmd(&["SCAN", &cursor, "MATCH", &pattern, "COUNT", "200"])
                    .await?
                {
                    RespVal::Array(mut pair) if pair.len() == 2 => {
                        let batch = pair.pop().unwrap();
                        let next_cursor = pair
                            .pop()
                            .and_then(RespVal::into_string)
                            .ok_or_else(|| "redis SCAN missing cursor".to_string())?;
                        if let RespVal::Array(keys) = batch {
                            for k in keys.into_iter().filter_map(RespVal::into_string) {
                                if seen_keys.insert(k.clone()) {
                                    key_strs.push(k);
                                }
                            }
                        }
                        if next_cursor == "0" {
                            break;
                        }
                        cursor = next_cursor;
                    }
                    RespVal::Error(e) => return Err(format!("redis SCAN error: {e}")),
                    other => return Err(format!("redis SCAN unexpected: {other:?}")),
                }
            }

            for chunk in key_strs.chunks(MGET_CHUNK_SIZE) {
                let mut args: Vec<&str> = Vec::with_capacity(chunk.len() + 1);
                args.push("MGET");
                for k in chunk {
                    args.push(k.as_str());
                }
                match conn.cmd(&args).await? {
                    RespVal::Array(vals) => {
                        for (idx, val) in vals.into_iter().enumerate() {
                            let key_label = chunk.get(idx).map(String::as_str).unwrap_or("?");
                            let Some(raw) = val.into_string() else { continue };
                            let v = match serde_json::from_str::<Value>(&raw) {
                                Ok(v) => v,
                                Err(e) => {
                                    eprintln!("chorux-gateway: skipping corrupt Redis heartbeat '{key_label}': {e}");
                                    continue;
                                }
                            };
                            let Some(plane) = v.get("plane").and_then(|x| x.as_str()) else {
                                eprintln!("chorux-gateway: skipping Redis heartbeat '{key_label}' missing 'plane'");
                                continue;
                            };
                            let Some(base) = v.get("base").and_then(|x| x.as_str()) else {
                                eprintln!("chorux-gateway: skipping Redis heartbeat '{key_label}' missing 'base'");
                                continue;
                            };
                            let base = base.trim().trim_end_matches('/');
                            if !base.starts_with("http://") && !base.starts_with("https://") {
                                eprintln!(
                                    "chorux-gateway: skipping Redis heartbeat '{key_label}' with illegal base '{base}'"
                                );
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
                    RespVal::Error(e) => return Err(format!("redis MGET error: {e}")),
                    other => return Err(format!("redis MGET unexpected: {other:?}")),
                }
            }

            Ok((conn, out))
        })
        .await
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
        tokio::time::timeout(Duration::from_secs(3), self.read_val(0))
            .await
            .map_err(|_| "redis read timed out".to_string())?
    }

    fn read_val<'a>(
        &'a mut self,
        depth: usize,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<RespVal, String>> + Send + 'a>>
    {
        Box::pin(async move {
            if depth > MAX_RESP_DEPTH {
                return Err(format!("RESP nesting exceeds max depth {MAX_RESP_DEPTH}"));
            }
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
                    let ulen = len as usize;
                    if ulen > MAX_RESP_BULK_BYTES {
                        return Err(format!(
                            "RESP bulk length {ulen} exceeds max {MAX_RESP_BULK_BYTES}"
                        ));
                    }
                    let mut data = vec![0u8; ulen];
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
                    let ucount = count as usize;
                    if ucount > MAX_RESP_ARRAY_LEN {
                        return Err(format!(
                            "RESP array length {ucount} exceeds max {MAX_RESP_ARRAY_LEN}"
                        ));
                    }
                    let mut items = Vec::with_capacity(ucount.min(1024));
                    for _ in 0..ucount {
                        items.push(self.read_val(depth + 1).await?);
                    }
                    Ok(RespVal::Array(items))
                }
                other => Err(format!("unexpected RESP prefix '{other}'")),
            }
        })
    }

    async fn read_line(&mut self) -> Result<String, String> {
        let mut buf = Vec::with_capacity(64);
        loop {
            let avail = self
                .reader
                .fill_buf()
                .await
                .map_err(|e| format!("redis read_line failed: {e}"))?;
            if avail.is_empty() {
                if buf.is_empty() {
                    return Err("redis EOF".into());
                }
                break;
            }
            if let Some(pos) = avail.iter().position(|&b| b == b'\n') {
                if buf.len() + pos + 1 > MAX_RESP_LINE_BYTES {
                    return Err(format!("RESP line exceeds max {MAX_RESP_LINE_BYTES} bytes"));
                }
                buf.extend_from_slice(&avail[..=pos]);
                self.reader.consume(pos + 1);
                break;
            } else {
                let len = avail.len();
                if buf.len() + len > MAX_RESP_LINE_BYTES {
                    return Err(format!("RESP line exceeds max {MAX_RESP_LINE_BYTES} bytes"));
                }
                buf.extend_from_slice(avail);
                self.reader.consume(len);
            }
        }
        let s = String::from_utf8_lossy(&buf);
        Ok(s.trim_end_matches(['\r', '\n']).to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Mutex as StdMutex;
    use tokio::net::TcpListener;

    #[derive(Default)]
    struct MockRedisState {
        hashes: HashMap<String, HashMap<String, String>>,
        strings: HashMap<String, String>,
        commands: Vec<Vec<String>>,
        require_password: Option<String>,
        expected_db: u32,
    }

    struct MockRedis {
        addr: String,
        port: u16,
        state: Arc<StdMutex<MockRedisState>>,
        connections: Arc<AtomicUsize>,
        drop_after_next_reply: Arc<AtomicBool>,
        handle: tokio::task::JoinHandle<()>,
    }

    impl Drop for MockRedis {
        fn drop(&mut self) {
            self.handle.abort();
        }
    }

    async fn read_resp_cmd(reader: &mut BufReader<TcpStream>) -> Option<Vec<String>> {
        let mut line = String::new();
        if reader.read_line(&mut line).await.ok()? == 0 {
            return None;
        }
        let n: usize = line.trim().strip_prefix('*')?.parse().ok()?;
        let mut args = Vec::with_capacity(n);
        for _ in 0..n {
            line.clear();
            if reader.read_line(&mut line).await.ok()? == 0 {
                return None;
            }
            let len: usize = line.trim().strip_prefix('$')?.parse().ok()?;
            let mut buf = vec![0u8; len];
            reader.read_exact(&mut buf).await.ok()?;
            let mut crlf = [0u8; 2];
            reader.read_exact(&mut crlf).await.ok()?;
            args.push(String::from_utf8_lossy(&buf).into_owned());
        }
        Some(args)
    }

    fn resp_bulk(s: &str) -> String {
        format!("${}\r\n{}\r\n", s.len(), s)
    }

    async fn spawn_mock_redis(password: Option<&str>, db: u32) -> MockRedis {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(StdMutex::new(MockRedisState {
            require_password: password.map(str::to_string),
            expected_db: db,
            ..Default::default()
        }));
        let connections = Arc::new(AtomicUsize::new(0));
        let drop_after_next_reply = Arc::new(AtomicBool::new(false));
        let st_bg = state.clone();
        let conns_bg = connections.clone();
        let drop_bg = drop_after_next_reply.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { return };
                conns_bg.fetch_add(1, Ordering::SeqCst);
                let st = st_bg.clone();
                let drop_flag = drop_bg.clone();
                tokio::spawn(async move {
                    let mut reader = BufReader::new(stream);
                    let mut authed = st.lock().unwrap().require_password.is_none();
                    while let Some(args) = read_resp_cmd(&mut reader).await {
                        let cmd = args.first().map(|s| s.to_ascii_uppercase()).unwrap_or_default();
                        let reply = {
                            let mut g = st.lock().unwrap();
                            g.commands.push(args.clone());
                            match cmd.as_str() {
                                "AUTH" => {
                                    if g.require_password.as_deref() == args.get(1).map(String::as_str) {
                                        authed = true;
                                        "+OK\r\n".to_string()
                                    } else {
                                        "-ERR invalid password\r\n".to_string()
                                    }
                                }
                                _ if !authed => "-NOAUTH Authentication required\r\n".to_string(),
                                "SELECT" => {
                                    let req_db: u32 = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(99);
                                    if req_db == g.expected_db {
                                        "+OK\r\n".to_string()
                                    } else {
                                        "-ERR invalid DB index\r\n".to_string()
                                    }
                                }
                                "PING" => "+PONG\r\n".to_string(),
                                "HSET" => {
                                    let k = args[1].clone();
                                    let f = args[2].clone();
                                    let v = args[3].clone();
                                    let entry = g.hashes.entry(k).or_default();
                                    let is_new = entry.insert(f, v).is_none();
                                    format!(":{}\r\n", if is_new { 1 } else { 0 })
                                }
                                "HDEL" => {
                                    let removed = g
                                        .hashes
                                        .get_mut(&args[1])
                                        .and_then(|m| m.remove(&args[2]))
                                        .is_some();
                                    format!(":{}\r\n", if removed { 1 } else { 0 })
                                }
                                "HGETALL" => {
                                    let key = &args[1];
                                    if g.strings.contains_key(key) {
                                        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_string()
                                    } else if let Some(m) = g.hashes.get(key) {
                                        let mut out = format!("*{}\r\n", m.len() * 2);
                                        for (f, v) in m {
                                            out.push_str(&resp_bulk(f));
                                            out.push_str(&resp_bulk(v));
                                        }
                                        out
                                    } else {
                                        "*0\r\n".to_string()
                                    }
                                }
                                "GET" => match g.strings.get(&args[1]) {
                                    Some(v) => resp_bulk(v),
                                    None => "$-1\r\n".to_string(),
                                },
                                "EXPIRE" => ":1\r\n".to_string(),
                                "DEL" => {
                                    let r1 = g.hashes.remove(&args[1]).is_some();
                                    let r2 = g.strings.remove(&args[1]).is_some();
                                    format!(":{}\r\n", if r1 || r2 { 1 } else { 0 })
                                }
                                "SCAN" => {
                                    // Paginate string keys in 2 pages (cursor "0" -> "42" -> "0")
                                    let cur = args.get(1).map(String::as_str).unwrap_or("0");
                                    let pat = args.get(3).map(String::as_str).unwrap_or("*");
                                    let prefix = pat.trim_end_matches('*');
                                    let mut matching: Vec<String> = g
                                        .strings
                                        .keys()
                                        .filter(|k| k.starts_with(prefix))
                                        .cloned()
                                        .collect();
                                    matching.sort();
                                    let mid = matching.len() / 2;
                                    let (next_cur, slice) = if cur == "0" && mid > 0 {
                                        ("42", &matching[..mid])
                                    } else if cur == "42" {
                                        ("0", &matching[mid..])
                                    } else {
                                        ("0", &matching[..])
                                    };
                                    let mut out = format!("*2\r\n{}*{}\r\n", resp_bulk(next_cur), slice.len());
                                    for k in slice {
                                        out.push_str(&resp_bulk(k));
                                    }
                                    out
                                }
                                "MGET" => {
                                    let mut out = format!("*{}\r\n", args.len() - 1);
                                    for k in &args[1..] {
                                        match g.strings.get(k) {
                                            Some(v) => out.push_str(&resp_bulk(v)),
                                            None => out.push_str("$-1\r\n"),
                                        }
                                    }
                                    out
                                }
                                other => format!("-ERR unknown command '{other}'\r\n"),
                            }
                        };
                        if reader.get_mut().write_all(reply.as_bytes()).await.is_err() {
                            break;
                        }
                        if drop_flag.swap(false, Ordering::SeqCst) {
                            break;
                        }
                    }
                });
            }
        });
        MockRedis {
            addr: format!("127.0.0.1:{port}"),
            port,
            state,
            connections,
            drop_after_next_reply,
            handle,
        }
    }

    #[test]
    fn parse_redis_urls() {
        let r = RedisDir::parse("redis://:s3cr3t@redis-host:6380/10").unwrap();
        assert_eq!(r.host, "redis-host");
        assert_eq!(r.port, 6380);
        assert_eq!(r.password.as_deref(), Some("s3cr3t"));
        assert_eq!(r.db, 10);
        assert_eq!(r.socket_addr(), "redis-host:6380");

        let r2 = RedisDir::parse("redis://localhost").unwrap();
        assert_eq!(r2.host, "localhost");
        assert_eq!(r2.port, 6379);
        assert_eq!(r2.password, None);
        assert_eq!(r2.db, 0);

        let r6 = RedisDir::parse("redis://:pw@[::1]:6381/3").unwrap();
        assert_eq!(r6.host, "::1");
        assert_eq!(r6.port, 6381);
        assert_eq!(r6.password.as_deref(), Some("pw"));
        assert_eq!(r6.db, 3);
        assert_eq!(r6.socket_addr(), "[::1]:6381");

        let r6_default = RedisDir::parse("redis://[::1]").unwrap();
        assert_eq!(r6_default.host, "::1");
        assert_eq!(r6_default.port, 6379);
        assert_eq!(r6_default.socket_addr(), "[::1]:6379");

        assert!(RedisDir::parse("redis://[::1").is_err());
        assert!(RedisDir::parse("http://localhost:6379").is_err());
    }

    #[tokio::test]
    async fn mock_resp_pool_reuse_auth_select_and_stale_reconnect() {
        let mock = spawn_mock_redis(Some("secret-pw"), 3).await;
        let dir = RedisDir::parse(&format!("redis://:secret-pw@{}/3", mock.addr)).unwrap();

        dir.ping().await.unwrap();
        dir.ping().await.unwrap();
        dir.ping().await.unwrap();
        assert_eq!(
            mock.connections.load(Ordering::SeqCst),
            1,
            "pooled Redis connection must be reused across commands"
        );

        // Force server to close the pooled socket after replying; next command
        // hits EOF on the stale socket and must transparently reconnect once.
        mock.drop_after_next_reply.store(true, Ordering::SeqCst);
        dir.ping().await.unwrap();
        // Give the server task a beat to drop the TCP stream.
        tokio::time::sleep(Duration::from_millis(20)).await;
        dir.ping().await.unwrap();
        assert_eq!(
            mock.connections.load(Ordering::SeqCst),
            2,
            "stale pooled socket must trigger exactly one clean reconnect"
        );
    }

    #[tokio::test]
    async fn mock_resp_hash_sessions_and_legacy_fallback() {
        let mock = spawn_mock_redis(None, 0).await;
        let dir = RedisDir::parse(&format!("redis://127.0.0.1:{}", mock.port)).unwrap();

        assert!(dir.get_session_seats("missing").await.unwrap().is_none());

        dir.create_session("s1").await.unwrap();
        let empty = dir.get_session_seats("s1").await.unwrap().expect("session exists");
        assert!(empty.is_empty());

        // Two replicas independently write different seat fields via HSET without clobbering.
        dir.put_session_seat("s1", "[\"alpha\",\"g1\",\"a\"]", r#"{"universe":"alpha","group":"g1","handle":"a","arguments":{}}"#)
            .await
            .unwrap();
        dir.put_session_seat("s1", "[\"beta\",\"g2\",\"b\"]", r#"{"universe":"beta","group":"g2","handle":"b","arguments":{}}"#)
            .await
            .unwrap();
        let seats = dir.get_session_seats("s1").await.unwrap().expect("session exists");
        assert_eq!(seats.len(), 2, "both Hash seat fields must survive: {seats:?}");

        assert!(dir.delete_session("s1").await.unwrap());
        assert!(!dir.delete_session("s1").await.unwrap());
        assert!(dir.get_session_seats("s1").await.unwrap().is_none());

        // Legacy string key (WRONGTYPE on HGETALL) falls back cleanly to GET.
        mock.state.lock().unwrap().strings.insert(
            format!("{SESSION_PREFIX}legacy"),
            r#"[{"universe":"alpha","group":"g","handle":"h","arguments":{"group":"g","handle":"h"}}]"#.into(),
        );
        let legacy = dir.get_session_seats("legacy").await.unwrap().expect("legacy session hydrated");
        assert_eq!(legacy.len(), 1);
    }

    #[tokio::test]
    async fn mock_resp_list_planes_uses_scan_not_keys_and_skips_corrupt() {
        let mock = spawn_mock_redis(None, 0).await;
        {
            let mut g = mock.state.lock().unwrap();
            g.hashes
                .entry(MANUAL_HASH_KEY.to_string())
                .or_default()
                .insert("manual-p".into(), "http://127.0.0.1:9001/".into());
            g.strings.insert(
                format!("{HEARTBEAT_PREFIX}p1"),
                r#"{"plane":"hb-1","base":"http://127.0.0.1:9002","version":"1.0.17","rooms":2}"#.into(),
            );
            g.strings.insert(
                format!("{HEARTBEAT_PREFIX}p2"),
                r#"{"plane":"hb-2","base":"http://127.0.0.1:9003"}"#.into(),
            );
            g.strings.insert(
                format!("{HEARTBEAT_PREFIX}bad"),
                "{not-valid-json".into(),
            );
        }
        let dir = RedisDir::parse(&format!("redis://{}", mock.addr)).unwrap();
        let planes = dir.list_planes().await.unwrap();
        assert_eq!(planes.len(), 3, "got: {planes:?}");
        assert_eq!(planes["manual-p"].base, "http://127.0.0.1:9001");
        assert_eq!(planes["hb-1"].rooms, Some(2));
        assert_eq!(planes["hb-2"].base, "http://127.0.0.1:9003");

        let cmds = mock.state.lock().unwrap().commands.clone();
        assert!(
            cmds.iter().any(|c| c.first().map(String::as_str) == Some("SCAN")),
            "list_planes must use SCAN"
        );
        assert!(
            !cmds.iter().any(|c| c.first().map(String::as_str) == Some("KEYS")),
            "list_planes must NEVER run blocking KEYS *"
        );
    }

    #[tokio::test]
    async fn mock_resp_rejects_oversized_bulk_and_array_before_alloc() {
        for payload in ["$999999999\r\n", "*999999999\r\n"] {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let payload_s = payload.to_string();
            let srv = tokio::spawn(async move {
                if let Ok((mut stream, _)) = listener.accept().await {
                    let mut buf = [0u8; 64];
                    let _ = stream.read(&mut buf).await;
                    let _ = stream.write_all(payload_s.as_bytes()).await;
                }
            });
            let dir = RedisDir::parse(&format!("redis://127.0.0.1:{port}")).unwrap();
            let err = dir.ping().await.unwrap_err();
            assert!(
                err.contains("exceeds max"),
                "oversized RESP '{payload}' must refuse before alloc, got: {err}"
            );
            srv.abort();
        }
    }
}
