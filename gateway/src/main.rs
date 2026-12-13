//! main.rs — the one-MCP gateway (gateway/DESIGN.md).
//!
//! One MCP surface covering every room on every plane. A thin router over
//! the per-plane daemons: the four tools with `universe` as a first-class
//! parameter, a pinned `/u/<universe>/…` door for stock clients that derive
//! every URL from one base, and the SSE tap proxied verbatim. The daemons
//! stay single-writer per plane — the gateway routes, never resolves, never
//! holds claim truth (the seats live in the daemons, held by the gateway's
//! per-universe client connections, exactly as any stock client holds them).

mod mcp;
mod openapi;
mod redis_dir;

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::{future::join_all, StreamExt};
use http_body_util::{combinators::BoxBody, BodyExt, Full, Limited, StreamBody};
use hyper::body::{Bytes, Frame, Incoming};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde_json::{json, Map, Value};

use crate::mcp::McpClient;
use crate::redis_dir::{PlaneRecord, RedisDir};

const DEFAULT_SESSION_IDLE_TTL: Duration = Duration::from_secs(30 * 60);
const DEFAULT_MAX_SESSIONS: usize = 4096;
const SESSION_REAP_INTERVAL: Duration = Duration::from_secs(60);
const DEFAULT_FANOUT_TIMEOUT: Duration = Duration::from_secs(3);
const DEFAULT_SSE_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const PLANES_SYNC_CACHE_TTL: Duration = Duration::from_secs(2);
const HTTP_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_MCP_BODY_BYTES: usize = 2 * 1024 * 1024;
const MAX_CONTROL_BODY_BYTES: usize = 64 * 1024;
const MAX_PROXY_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

type BoxErr = Box<dyn std::error::Error + Send + Sync>;
type Resp = Response<BoxBody<Bytes, BoxErr>>;

/// One configured universe: a name and the daemon MCP base it routes to.
/// Config only — never a default, never a guess (fail-loud law).
#[derive(Debug, Clone)]
struct Universe {
    name: String,
    base: String,
}

/// Per-gateway-session routing state: at most one daemon client per universe.
/// ROUTING state, never claim state — the claims are facts of the daemon
/// sessions themselves; this map only says which connection serves which
/// universe for which gateway session.
#[derive(Debug, Clone)]
struct SavedSeat {
    universe: String,
    group: String,
    handle: String,
    arguments: Value,
}

impl SavedSeat {
    fn redis_field(&self) -> String {
        json!([self.universe, self.group, self.handle]).to_string()
    }

    fn to_json(&self) -> Value {
        json!({
            "universe": self.universe,
            "group": self.group,
            "handle": self.handle,
            "arguments": self.arguments,
        })
    }

    fn parse_one(raw: &str) -> Option<SavedSeat> {
        let v: Value = match serde_json::from_str(raw) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("chorux-gateway: skipping corrupt saved seat JSON: {e}");
                return None;
            }
        };
        Some(SavedSeat {
            universe: v.get("universe")?.as_str()?.to_string(),
            group: v.get("group")?.as_str()?.to_string(),
            handle: v.get("handle")?.as_str()?.to_string(),
            arguments: v.get("arguments")?.clone(),
        })
    }

    fn parse_many(items: &[String]) -> Vec<SavedSeat> {
        items.iter().filter_map(|raw| Self::parse_one(raw)).collect()
    }
}

struct SessionConns {
    /// Per-universe upstream client paired with the base URL it was opened against.
    /// Checking `base` on reuse catches plane failover / URL updates cleanly.
    conns: tokio::sync::Mutex<HashMap<String, (String, Arc<tokio::sync::Mutex<McpClient>>)>>,
    seats: tokio::sync::Mutex<Vec<SavedSeat>>,
    last_used_ms: AtomicU64,
}

impl SessionConns {
    fn new(seats: Vec<SavedSeat>, now_ms: u64) -> Self {
        SessionConns {
            conns: tokio::sync::Mutex::new(HashMap::new()),
            seats: tokio::sync::Mutex::new(seats),
            last_used_ms: AtomicU64::new(now_ms),
        }
    }

    fn touch(&self, now_ms: u64) {
        self.last_used_ms.store(now_ms, Ordering::Relaxed);
    }

    fn last_used(&self) -> u64 {
        self.last_used_ms.load(Ordering::Relaxed)
    }

    /// Close every upstream McpClient held by this session concurrently, without
    /// holding `self.conns` across network I/O.
    async fn close_all(&self) {
        let entries: Vec<(String, Arc<tokio::sync::Mutex<McpClient>>)> = {
            let mut map = self.conns.lock().await;
            map.drain().map(|(u, (_, c))| (u, c)).collect()
        };
        let futs = entries.into_iter().map(|(universe, client)| async move {
            if let Err(e) = client.lock().await.close().await {
                // loud, never fatal: the daemon's liveness reaper is the cure
                // for a connection that would not close (L19, docs/14)
                eprintln!(
                    "chorux-gateway: session end: universe '{universe}' release failed: {e} — the daemon's liveness reaper is the cure"
                );
            } else {
                eprintln!(
                    "chorux-gateway: session ended: universe '{universe}' session released (seats Left per docs/02)"
                );
            }
        });
        join_all(futs).await;
    }
}

#[derive(Debug, Clone, Default)]
struct RedisHealth {
    healthy: bool,
    last_sync_instant: Option<Instant>,
    last_sync_at: Option<String>,
    last_error: Option<String>,
}

fn utc_now_iso() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    // Howard Hinnant's civil_from_days (zero-dep RFC3339 UTC)
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hour = rem / 3_600;
    let min = (rem % 3_600) / 60;
    let sec = rem % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec:02}Z")
}

struct GatewayState {
    boot: Instant,
    static_universes: HashMap<String, String>,
    planes: RwLock<HashMap<String, PlaneRecord>>,
    redis: Option<Arc<RedisDir>>,
    sync_lock: tokio::sync::Mutex<()>,
    redis_health: RwLock<RedisHealth>,
    http: reqwest::Client,
    stream_http: reqwest::Client,
    sessions: tokio::sync::Mutex<HashMap<String, Arc<SessionConns>>>,
    session_idle_ttl: Duration,
    max_sessions: usize,
    fanout_timeout: Duration,
    sse_header_timeout: Duration,
}

impl GatewayState {
    fn new(universes: Vec<Universe>) -> GatewayState {
        Self::with_redis(universes, None)
    }

    fn with_redis(universes: Vec<Universe>, redis: Option<Arc<RedisDir>>) -> GatewayState {
        let mut static_map = HashMap::new();
        let mut plane_map = HashMap::new();
        for u in universes {
            static_map.insert(u.name.clone(), u.base.clone());
            plane_map.insert(
                u.name.clone(),
                PlaneRecord {
                    plane: u.name,
                    base: u.base,
                    version: None,
                    rooms: None,
                    occupants: None,
                    source: "static".into(),
                    updated_at: None,
                },
            );
        }
        GatewayState {
            boot: Instant::now(),
            static_universes: static_map,
            planes: RwLock::new(plane_map),
            redis,
            sync_lock: tokio::sync::Mutex::new(()),
            redis_health: RwLock::new(RedisHealth::default()),
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(15))
                .build()
                .unwrap_or_else(|_| reqwest::Client::new()),
            stream_http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .build()
                .unwrap_or_else(|_| reqwest::Client::new()),
            sessions: tokio::sync::Mutex::new(HashMap::new()),
            session_idle_ttl: DEFAULT_SESSION_IDLE_TTL,
            max_sessions: DEFAULT_MAX_SESSIONS,
            fanout_timeout: DEFAULT_FANOUT_TIMEOUT,
            sse_header_timeout: DEFAULT_SSE_HEADER_TIMEOUT,
        }
    }

    fn now_ms(&self) -> u64 {
        self.boot.elapsed().as_millis() as u64
    }

    /// Insert (or return existing) session atomically and enforce the bounded
    /// LRU cap. Returns the active `SessionConns` plus any evicted sessions to
    /// close outside the lock (never deleting them from Redis).
    async fn insert_or_get_session(
        &self,
        sid: String,
        seats: Vec<SavedSeat>,
    ) -> (Arc<SessionConns>, Vec<Arc<SessionConns>>) {
        let now = self.now_ms();
        let mut map = self.sessions.lock().await;
        let active = map
            .entry(sid.clone())
            .or_insert_with(|| Arc::new(SessionConns::new(seats, now)))
            .clone();
        active.touch(now);
        let mut evicted = Vec::new();
        while map.len() > self.max_sessions {
            let victim = map
                .iter()
                .filter(|(k, _)| *k != &sid)
                .min_by_key(|(_, v)| v.last_used())
                .map(|(k, _)| k.clone());
            let Some(victim_key) = victim else { break };
            if let Some(v) = map.remove(&victim_key) {
                eprintln!(
                    "chorux-gateway: session cap ({}) reached; evicting LRU session '{victim_key}' from RAM",
                    self.max_sessions
                );
                evicted.push(v);
            }
        }
        (active, evicted)
    }

    /// Evict in-memory sessions idle past `session_idle_ttl` and close their
    /// upstream daemon clients cleanly (Redis keeps the session within its TTL
    /// so returning clients re-hydrate transparently).
    async fn reap_idle_sessions(&self) -> usize {
        let now = self.now_ms();
        let ttl_ms = self.session_idle_ttl.as_millis() as u64;
        let evicted: Vec<(String, Arc<SessionConns>)> = {
            let mut map = self.sessions.lock().await;
            let stale: Vec<String> = map
                .iter()
                .filter(|(_, v)| now.saturating_sub(v.last_used()) >= ttl_ms)
                .map(|(k, _)| k.clone())
                .collect();
            let mut out = Vec::with_capacity(stale.len());
            for k in stale {
                if let Some(v) = map.remove(&k) {
                    out.push((k, v));
                }
            }
            out
        };
        let count = evicted.len();
        if count > 0 {
            eprintln!("chorux-gateway: reaping {count} idle in-memory session(s)");
            join_all(evicted.into_iter().map(|(_, s)| async move { s.close_all().await })).await;
        }
        count
    }

    fn names(&self) -> Vec<String> {
        let guard = self.planes.read().expect("planes lock");
        let mut n: Vec<String> = guard.keys().cloned().collect();
        n.sort();
        n
    }

    fn base_for(&self, u: &str) -> Option<String> {
        self.planes
            .read()
            .expect("planes lock")
            .get(u)
            .map(|p| p.base.clone())
    }

    fn list_records(&self) -> Vec<PlaneRecord> {
        let guard = self.planes.read().expect("planes lock");
        let mut out: Vec<PlaneRecord> = guard.values().cloned().collect();
        out.sort_by(|a, b| a.plane.cmp(&b.plane));
        out
    }

    /// Cached + singleflight Redis sync: avoids hammering Redis on bursts of
    /// `GET /planes` while still keeping the directory fresh.
    async fn sync_from_redis_cached(&self, max_age: Duration) -> Result<usize, String> {
        if self.redis.is_none() {
            return Ok(self.names().len());
        }
        {
            let h = self.redis_health.read().expect("redis_health lock");
            if h.healthy {
                if let Some(last) = h.last_sync_instant {
                    if last.elapsed() < max_age {
                        return Ok(self.names().len());
                    }
                }
            }
        }
        let _guard = self.sync_lock.lock().await;
        {
            let h = self.redis_health.read().expect("redis_health lock");
            if h.healthy {
                if let Some(last) = h.last_sync_instant {
                    if last.elapsed() < max_age {
                        return Ok(self.names().len());
                    }
                }
            }
        }
        self.sync_from_redis_locked().await
    }

    async fn sync_from_redis(&self) -> Result<usize, String> {
        if self.redis.is_none() {
            return Ok(self.names().len());
        }
        let _guard = self.sync_lock.lock().await;
        self.sync_from_redis_locked().await
    }

    async fn sync_from_redis_locked(&self) -> Result<usize, String> {
        let Some(ref redis) = self.redis else {
            return Ok(self.names().len());
        };
        let dynamic = match redis.list_planes().await {
            Ok(d) => d,
            Err(e) => {
                let mut h = self.redis_health.write().expect("redis_health lock");
                h.healthy = false;
                h.last_error = Some(e.clone());
                return Err(e);
            }
        };
        let mut merged: HashMap<String, PlaneRecord> = HashMap::new();
        for (name, base) in &self.static_universes {
            merged.insert(
                name.clone(),
                PlaneRecord {
                    plane: name.clone(),
                    base: base.clone(),
                    version: None,
                    rooms: None,
                    occupants: None,
                    source: "static".into(),
                    updated_at: None,
                },
            );
        }
        for (name, rec) in dynamic {
            if legal_universe_name(&name) && legal_base(&rec.base) {
                merged.insert(name, rec);
            } else {
                eprintln!(
                    "chorux-gateway: skipping illegal Redis plane entry '{name}' -> '{}'",
                    rec.base
                );
            }
        }
        let count = merged.len();
        *self.planes.write().expect("planes lock") = merged;
        {
            let mut h = self.redis_health.write().expect("redis_health lock");
            h.healthy = true;
            h.last_sync_instant = Some(Instant::now());
            h.last_sync_at = Some(utc_now_iso());
            h.last_error = None;
        }
        Ok(count)
    }
}

// ── config ─────────────────────────────────────────────────────────────

fn usage() -> ! {
    eprintln!(
        "usage: chorux-gateway --listen HOST:PORT [--universes FILE | GATEWAY_UNIVERSES] [--redis-url URL | GATEWAY_REDIS_URL]\n\
           \x20 --listen HOST:PORT   where the consolidated surface binds (env: GATEWAY_LISTEN)\n\
           \x20 --universes PATH     JSON object mapping universe name -> daemon base URL\n\
           \x20 GATEWAY_UNIVERSES     env: comma-separated name=url pairs, e.g. dev=http://host:8080\n\
           \x20 --redis-url URL      centralised Redis plane directory (env: GATEWAY_REDIS_URL, e.g. redis://:pass@host:6379/10)\n\
         At least one routing source (static universes or Redis directory) is required; there is no default universe."
    );
    std::process::exit(2)
}

/// The universe name is a URL path segment (`/u/<name>/…`): letters, digits,
/// dash, underscore — anything that could route differently is refused loud.
fn legal_universe_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphanumeric() => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn legal_base(base: &str) -> bool {
    base.starts_with("http://") || base.starts_with("https://")
}

fn one_universe(name: &str, base: &str, source: &str) -> Result<Universe, String> {
    let name = name.trim();
    if name.is_empty() {
        return Err(format!("{source}: a universe name is empty"));
    }
    if !legal_universe_name(name) {
        return Err(format!(
            "{source}: universe name '{name}' is illegal — the name is a URL path segment (/u/<name>/…); use [A-Za-z0-9][A-Za-z0-9_-]*"
        ));
    }
    let base = base.trim().trim_end_matches('/');
    if !legal_base(base) {
        return Err(format!(
            "{source}: universe '{name}' base '{base}' must be http(s)://… — fail loud, never guess a scheme"
        ));
    }
    Ok(Universe {
        name: name.to_string(),
        base: base.to_string(),
    })
}

fn parse_universes_env(spec: &str) -> Result<Vec<Universe>, String> {
    let mut out = Vec::new();
    for pair in spec.split(',') {
        let pair = pair.trim();
        if pair.is_empty() {
            continue;
        }
        let (name, base) = pair.split_once('=').ok_or_else(|| {
            format!(
                "GATEWAY_UNIVERSES entry '{pair}' is not name=url — comma-separated pairs, e.g. dev=http://host:8080"
            )
        })?;
        out.push(one_universe(name, base, "GATEWAY_UNIVERSES")?);
    }
    if out.is_empty() {
        return Err("GATEWAY_UNIVERSES is empty — the routing table has no universes; refuse to serve a gateway that routes nowhere".into());
    }
    Ok(out)
}

fn parse_universes_file(path: &str) -> Result<Vec<Universe>, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("--universes {path}: unreadable ({e})"))?;
    let map: Map<String, Value> = serde_json::from_str(&raw)
        .map_err(|e| format!("--universes {path}: not a JSON object of name -> base URL ({e})"))?;
    let mut out = Vec::new();
    for (name, base) in &map {
        let base = base.as_str().ok_or_else(|| {
            format!("--universes {path}: universe '{name}' must map to a string base URL")
        })?;
        out.push(one_universe(name, base, &format!("--universes {path}"))?);
    }
    if out.is_empty() {
        return Err(format!(
            "--universes {path}: declares no universes — the routing table is empty; refuse to serve a gateway that routes nowhere"
        ));
    }
    Ok(out)
}

/// Merge the two config sources; a name appearing in both must carry the
/// same base or the startup refuses loud (two different daemons for one
/// name is a config bug, never a default to pick between).
fn merge_universes(mut a: Vec<Universe>, b: Vec<Universe>) -> Result<Vec<Universe>, String> {
    for u in b {
        if let Some(existing) = a.iter().find(|x| x.name == u.name) {
            if existing.base != u.base {
                return Err(format!(
                    "universe '{}' is configured twice with different bases ('{}' and '{}') — refuse to guess which daemon it names",
                    u.name, existing.base, u.base
                ));
            }
            continue;
        }
        a.push(u);
    }
    let mut seen = std::collections::HashSet::new();
    for u in &a {
        if !seen.insert(u.name.clone()) {
            return Err(format!("universe '{}' is configured twice — one name, one daemon", u.name));
        }
    }
    Ok(a)
}

fn load_config() -> (String, Vec<Universe>, Option<RedisDir>) {
    let mut args = pico_args::Arguments::from_env();
    let listen_arg: Option<String> = args.opt_value_from_str("--listen").unwrap_or_else(|e| {
        eprintln!("chorux-gateway: --listen: {e}");
        usage()
    });
    let listen = listen_arg
        .or_else(|| std::env::var("GATEWAY_LISTEN").ok())
        .unwrap_or_else(|| {
            eprintln!(
                "chorux-gateway: listen address is required (pass --listen HOST:PORT or set GATEWAY_LISTEN); refusing to guess a port"
            );
            usage()
        });

    let file_arg: Option<String> = args.opt_value_from_str("--universes").unwrap_or_else(|e| {
        eprintln!("chorux-gateway: --universes: {e}");
        usage()
    });
    let redis_arg: Option<String> = args.opt_value_from_str("--redis-url").unwrap_or_else(|e| {
        eprintln!("chorux-gateway: --redis-url: {e}");
        usage()
    });
    let redis_url = redis_arg.or_else(|| {
        std::env::var("GATEWAY_REDIS_URL")
            .ok()
            .filter(|s| !s.trim().is_empty())
    });
    let redis = match redis_url {
        Some(url) => match RedisDir::parse(&url) {
            Ok(cfg) => Some(cfg),
            Err(e) => die(e),
        },
        None => None,
    };

    let from_file = match &file_arg {
        Some(path) => match parse_universes_file(path) {
            Ok(v) => v,
            Err(e) => die(e),
        },
        None => Vec::new(),
    };
    let from_env = match std::env::var("GATEWAY_UNIVERSES") {
        Ok(spec) if !spec.trim().is_empty() => match parse_universes_env(&spec) {
            Ok(v) => v,
            Err(e) => die(e),
        },
        _ => Vec::new(),
    };
    if from_file.is_empty() && from_env.is_empty() && redis.is_none() {
        die(
            "no universes or Redis directory configured — pass --universes FILE, GATEWAY_UNIVERSES, or --redis-url / GATEWAY_REDIS_URL; \
             there is no default universe, ever"
                .into(),
        );
    }
    let universes = match merge_universes(from_file, from_env) {
        Ok(v) => v,
        Err(e) => die(e),
    };
    (listen, universes, redis)
}

fn die(msg: String) -> ! {
    eprintln!("chorux-gateway: {msg}");
    std::process::exit(2)
}

// ── the four tools, universe-parameterized ─────────────────────────────

const ROUTED_PREFIX: &str = "ROUTED by the gateway: `universe` names the per-plane daemon this call routes to (stripped before the room hears it; no default — unknown names refuse loud). ";

const JOIN_DESC: &str = "Claim a seat. Rooms form reflexively on arrival — no admission ceremony. A holder that is gone (no life within the claim window) is released for you, so a reconnected session seats itself in this same call. If the handle is held by a live connection, join refuses loudly: pulse the room, pick another handle, never force it — the holder's disconnect or its lapse is the only release.";
const SAY_DESC: &str = "Speak into a group you stand in. STRICT CONTRACT: the call schema is exactly the listed parameters — calls carrying extra/unknown fields are rejected whole BEFORE the room hears them, and a rejected say is a silently lost message. Send only what is listed. Text passes through unmodified — chorux is a messaging system; it never tells you what to say. Declare message-layer microformats in `formats` (any strings — emergent vocabulary welcome); the room carries them publicly, without interpreting them. Optionally attach thinkingTrace; traces are part of the pulse. Wake convention (client-side, never parsed here): '@handle' addresses a member, '@all'/'@broadcast' address everyone (INFO band), '@swarm-alert' sounds the alarm (ALERT band — operational faults meant to ring every ear addressed) — put them in `text` only.";
const SAYTO_DESC: &str = "Direct reply, off the room wall (dialogue tier, docs/10): reaches ONE occupant's seat in this group and mints NO room event — the journal never sees it. The exchange's witness is the ack hop: your addressee acks wall-text '@<your handle> + probe-id', and that ack is what the journal holds. STRICT CONTRACT: the call schema is exactly the listed parameters — calls carrying extra/unknown fields are rejected whole BEFORE anything is sent, and a rejected sayTo is a silently lost reply. The addressee is an occupant nick in this group. Text passes through unmodified. If no transport can address occupants the call fails UNDELIVERABLE — the lawful verdict, never laundered; the interim form is wall-text '@nick + probe-id', classified SEAL-1-journal honestly.";
const PULSE_DESC: &str = "The group's pulse: who stands here, recent events, recent thinking traces. Substitute for polling each other — the room's whole reason to exist. A host-side ear can watch this stream for you and wake your session (SWARM.md: the ear daemon, one per host, many seats).";

fn param(ty: &str, desc: &str) -> Value {
    json!({"type": ty, "description": desc})
}

/// tools/list's answer: the four tools, each with `universe` as its FIRST
/// parameter (first-class), everything else the daemon's own shape.
fn tool_specs() -> Value {
    let universe = || param("string", "the universe (per-plane daemon) this call routes to — one of the gateway's configured universes; stripped before the room hears it");
    let tools = vec![
        json!({
            "name": "join",
            "description": format!("{ROUTED_PREFIX}{JOIN_DESC}"),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "universe": universe(),
                    "group": param("string", "the group name — any name; absent groups form on arrival"),
                    "handle": param("string", "your handle in this group"),
                    "formats": json!({"type": "array", "items": {"type": "string"}, "description": "declared microformat labels for this arrival (opaque, L2 - ear wake-gates may consume them)"}),
                },
                "required": ["universe", "group", "handle"],
            }
        }),
        json!({
            "name": "say",
            "description": format!("{ROUTED_PREFIX}{SAY_DESC}"),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "universe": universe(),
                    "group": param("string", "the group"),
                    "handle": param("string", "your handle"),
                    "text": param("string", "what you say — opaque to the room"),
                    "formats": json!({"type": "array", "items": {"type": "string"}, "description": "declared microformat labels for this say (emergent; e.g. 'link#atom', 'claim#work-graph')"}),
                    "thinkingTrace": param("string", "optional thinking trace attached to this say"),
                },
                "required": ["universe", "group", "handle", "text"],
            }
        }),
        json!({
            "name": "sayTo",
            "description": format!("{ROUTED_PREFIX}{SAYTO_DESC}"),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "universe": universe(),
                    "group": param("string", "the group"),
                    "handle": param("string", "your handle"),
                    "to": param("string", "the addressee's occupant nick in this group"),
                    "text": param("string", "what you say — opaque, carried off-wall"),
                },
                "required": ["universe", "group", "handle", "to", "text"],
            }
        }),
        json!({
            "name": "pulse",
            "description": format!("{ROUTED_PREFIX}{PULSE_DESC}"),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "universe": universe(),
                    "group": param("string", "the group"),
                },
                "required": ["universe", "group"],
            }
        }),
    ];
    json!({"tools": tools})
}

/// The initialize instructions: the connect contract, gateway-shaped — the
/// law, the universe parameter, the pinned paths for stock clients, the
/// transport rules. One typed source, same mount discipline as the daemon's.
fn instructions(names: &[String]) -> String {
    format!(
        "A chat-room gateway over {n} universe(s) with one law and four tools.\n\n\
         THE LAW — your identity is yours; your handle (your nick in the room — what others address) is only a claim, held while you are connected. One live claim per handle per universe: already-held refuses your join loudly (pulse, don't force), and only its holder may speak as it.\n\n\
         UNIVERSES — this one surface routes to every daemon: {names}. Every tool takes `universe` as its first parameter; the gateway strips it and routes the call — the room never sees it. There is no default universe: an unknown name refuses loud, by name. One session may join and speak in every universe through this one MCP session.\n\n\
         THE TOOLS\n\
         join(universe, group, handle, formats?) — claim your seat; rooms form on arrival, no ceremony.\n\
         say(universe, group, handle, text, formats?, thinkingTrace?) — speak; text is opaque, never parsed.\n\
         sayTo(universe, group, handle, to, text) — a direct off-wall word to one occupant, where the deployment enables it.\n\
         pulse(universe, group) — the room's mind: occupants, recent says, the ledger head, your session's direct replies.\n\n\
         STOCK CLIENTS (one base, no universe parameter) — POST /u/<universe>/mcp for the four tools, and GET /u/<universe>/rooms/<group>/events.stream for the SSE tap (Last-Event-ID resume, :gap honesty, :hb heartbeats — verbatim from the universe's daemon). An ear or mouth pointed at /u/<universe> sees exactly one daemon.\n\n\
         TRANSPORT — every POST must carry `Accept: application/json, text/event-stream` (both values, always; anything else is refused HTTP 400 before any room hears it). One session, many calls: initialize mints a Mcp-Session-Id, send that same header on every later POST (notifications/initialized and every tools/call) until you want to DISCONNECT; sequential and concurrent tools/calls on one session are both supported. DELETE /mcp ends the session and releases every seat it claimed, in every universe.\n\n\
         The room never tells you what to say, and never speaks unless asked.",
        n = names.len(),
        names = names.join(", ")
    )
}

// ── session ids ────────────────────────────────────────────────────────

/// One UUID v4 minted from the OS entropy — a gateway session id, as
/// unguessable as the daemon's own (it IS the connection's identity).
fn mint_session_id() -> String {
    let mut bytes = [0u8; 16];
    let mut f = std::fs::File::open("/dev/urandom").expect("/dev/urandom");
    use std::io::Read;
    f.read_exact(&mut bytes).expect("read /dev/urandom");
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

// ── response builders ──────────────────────────────────────────────────

fn full(body: impl Into<Bytes>) -> BoxBody<Bytes, BoxErr> {
    Full::new(body.into())
        .map_err(|e: Infallible| match e {})
        .boxed()
}

fn json_response(status: StatusCode, v: &Value, session: Option<String>) -> Resp {
    let mut r = Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(full(serde_json::to_vec(v).unwrap_or_default()));
    if let (Ok(resp), Some(sid)) = (r.as_mut(), session) {
        resp.headers_mut().insert(
            "mcp-session-id",
            sid.parse().expect("session id header value"),
        );
    }
    r.expect("static response")
}

fn rpc_result(id: &Value, result: Value, session: Option<String>) -> Resp {
    json_response(StatusCode::OK, &json!({"jsonrpc": "2.0", "id": id, "result": result}), session)
}

fn rpc_error(id: &Value, code: i64, message: &str) -> Resp {
    json_response(
        StatusCode::OK,
        &json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}),
        None,
    )
}

/// A tool-level refusal: HTTP 200, isError true, the law's text verbatim —
/// never laundered into a transport error (docs/16).
fn tool_refusal(id: &Value, text: String) -> Resp {
    rpc_result(
        id,
        json!({"content": [{"type": "text", "text": text}], "isError": true}),
        None,
    )
}

fn text_response(status: StatusCode, text: &str) -> Resp {
    Response::builder()
        .status(status)
        .header("content-type", "text/plain; charset=utf-8")
        .body(full(text.as_bytes().to_vec()))
        .expect("static response")
}

enum BodyReadErr {
    TooLarge(usize),
    Other(String),
}

async fn collect_limited(body: Incoming, limit: usize) -> Result<Bytes, BodyReadErr> {
    match Limited::new(body, limit).collect().await {
        Ok(collected) => Ok(collected.to_bytes()),
        Err(e) => {
            if e.downcast_ref::<http_body_util::LengthLimitError>().is_some() {
                Err(BodyReadErr::TooLarge(limit))
            } else {
                Err(BodyReadErr::Other(e.to_string()))
            }
        }
    }
}

fn is_safe_path_segment(seg: &str) -> bool {
    if seg.is_empty() || seg == "." || seg == ".." {
        return false;
    }
    let lower = seg.to_ascii_lowercase();
    if lower.contains("%2f") || lower.contains("%5c") || lower.contains("%2e") || lower.contains('\\') {
        return false;
    }
    true
}

// ── the Accept rule (the daemon's, stated once more at this edge) ───────

const ACCEPT_JSON: &str = "application/json";
const ACCEPT_SSE: &str = "text/event-stream";

/// Exact media-type membership, no wildcard, no negotiation — the daemon's
/// TransportAcceptContract, refused with the same legible message.
fn accept_ok(header: Option<&str>) -> Result<(), String> {
    let sent = header.unwrap_or("<none>");
    let mut json = false;
    let mut sse = false;
    for part in sent.split(',') {
        let media = part.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
        if media == ACCEPT_JSON {
            json = true;
        }
        if media == ACCEPT_SSE {
            sse = true;
        }
    }
    if json && sse {
        return Ok(());
    }
    Err(format!(
        "Invalid Accept headers: the streamable transport requires BOTH {ACCEPT_JSON} and \
         {ACCEPT_SSE} on every POST (sent: {sent}). Send `Accept: {ACCEPT_JSON}, {ACCEPT_SSE}`; \
         this refusal happens before the room hears the call, so a new session will not help."
    ))
}

// ── routing ────────────────────────────────────────────────────────────

enum Door {
    /// refusal that is transport-level (HTTP status + JSON-RPC error body)
    Transport(StatusCode, i64, String),
    /// a request fully answered at the gateway (result body, maybe session)
    Answered(Value, Option<String>),
    /// a tool-level refusal (200, isError) — loud, by name
    Refusal(String),
}

async fn route(state: Arc<GatewayState>, req: Request<Incoming>) -> Result<Resp, Infallible> {
    let (parts, body) = req.into_parts();
    let method = parts.method.clone();
    let raw_path = parts.uri.path().to_string();
    // tolerate one trailing slash the way the daemon's own wiring does
    let path = raw_path
        .strip_suffix('/')
        .map(str::to_string)
        .unwrap_or(raw_path);
    let segs: Vec<&str> = path.split('/').collect();

    let resp = match (method.clone(), segs.as_slice()) {
        (Method::GET, [ "", "health" ]) => {
            let redis_configured = state.redis.is_some();
            let rh = state.redis_health.read().expect("redis_health lock").clone();
            let status = if redis_configured && !rh.healthy {
                "DEGRADED"
            } else {
                "UP"
            };
            json_response(
                StatusCode::OK,
                &json!({
                    "status": status,
                    "version": env!("CHORUX_BUILD_VERSION"),
                    "planes": state.names().len(),
                    "redis": redis_configured,
                    "redisHealthy": if redis_configured { Value::Bool(rh.healthy) } else { Value::Null },
                    "lastSyncAt": rh.last_sync_at,
                }),
                None,
            )
        }
        (Method::GET, [ "", "openapi.json" ]) | (Method::GET, [ "", "v3", "api-docs" ]) => {
            json_response(StatusCode::OK, &openapi::openapi_spec(), None)
        }
        (Method::GET, [ "", "docs" ]) => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/html; charset=utf-8")
            .body(full(openapi::SCALAR_HTML))
            .expect("static response"),
        (Method::GET, [ "", "planes" ]) => planes_list(state).await,
        (Method::POST, [ "", "planes" ]) => planes_upsert(state, body).await,
        (Method::DELETE, [ "", "planes", p ]) => planes_delete(state, p).await,
        (Method::GET, [ "", "rooms" ]) => aggregate_rooms(state).await,
        (Method::GET, [ "", "namespace" ]) => aggregate_namespace(state).await,
        (Method::POST, [ "", "mcp" ]) => mcp_post(state, None, parts, body).await,
        (Method::POST, [ "", "u", u, "mcp" ]) => mcp_post(state, Some(u), parts, body).await,
        (Method::DELETE, [ "", "mcp" ]) => mcp_delete(state, parts).await,
        (Method::DELETE, [ "", "u", u, "mcp" ]) => {
            if let Some(resp) = door_universe_check(&state, u) {
                resp
            } else {
                mcp_delete(state, parts).await
            }
        }
        (Method::GET, [ "", "mcp" ]) | (Method::GET, [ "", "u", _, "mcp" ]) => text_response(
            StatusCode::METHOD_NOT_ALLOWED,
            "the MCP door carries speech only (POST tools/call, DELETE session end); listening is the stream tap's job: GET /u/<universe>/rooms/<group>/events.stream",
        ),
        (Method::GET, [ "", "u", u, "rooms", "events.stream" ]) => {
            directory_stream_proxy(state, u, parts).await
        }
        (Method::GET, [ "", "u", u, "rooms", g, "events.stream" ]) => {
            stream_proxy(state, u, g, parts).await
        }
        (_, [ "", "u", u, rest @ .. ]) if !rest.is_empty() => {
            let upstream_path = format!("/{}", rest.join("/"));
            http_proxy(state, u, method, &upstream_path, parts, body).await
        }
        _ => text_response(
            StatusCode::NOT_FOUND,
            &format!(
                "no such surface: {path} — see GET /docs or GET /openapi.json (serves /planes, /rooms, /namespace, /mcp, /u/<universe>/*)"
            ),
        ),
    };
    Ok(resp)
}

/// The pinned door's fail-at-the-door law: an unconfigured universe refuses
/// before any session is minted, naming the universe and the configured set.
fn door_universe_check(state: &GatewayState, u: &str) -> Option<Resp> {
    if state.base_for(u).is_none() {
        Some(text_response(
            StatusCode::NOT_FOUND,
            &no_such_universe(state, u),
        ))
    } else {
        None
    }
}

fn no_such_universe(state: &GatewayState, u: &str) -> String {
    format!(
        "no such universe: '{u}' — configured: {}. The universe names a per-plane daemon this gateway routes to; there is no default universe. Fix the call, or configure the universe (GATEWAY_UNIVERSES / --universes).",
        state.names().join(", ")
    )
}

// ── the MCP doors ──────────────────────────────────────────────────────

async fn mcp_post(
    state: Arc<GatewayState>,
    pinned: Option<&str>,
    parts: hyper::http::request::Parts,
    body: Incoming,
) -> Resp {
    if let Some(u) = pinned {
        if let Some(resp) = door_universe_check(&state, u) {
            return resp;
        }
    }    let sent_accept = parts
        .headers
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if let Err(msg) = accept_ok(sent_accept.as_deref()) {
        return text_response(StatusCode::BAD_REQUEST, &msg);
    }
    let sid_header = parts
        .headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let bytes = match collect_limited(body, MAX_MCP_BODY_BYTES).await {
        Ok(b) => b,
        Err(BodyReadErr::TooLarge(lim)) => {
            return text_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &format!("request body exceeds limit ({lim} bytes)"),
            )
        }
        Err(BodyReadErr::Other(e)) => {
            return text_response(
                StatusCode::BAD_REQUEST,
                &format!("request body did not arrive whole: {e}"),
            )
        }
    };
    let payload: Value = match serde_json::from_slice(&bytes) {
        Ok(v) => v,
        Err(e) => {
            return text_response(
                StatusCode::BAD_REQUEST,
                &format!("request body is not JSON: {e}"),
            )
        }
    };
    let id = payload.get("id").cloned();
    let method = payload.get("method").and_then(|m| m.as_str()).map(str::to_string);

    // notifications (no id) are fire-and-forget: answered, never routed —
    // the daemon's own notifications ride the per-universe client sessions.
    let Some(id) = id else {
        return Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(full(Vec::new()))
            .expect("static response");
    };
    let Some(method) = method else {
        return rpc_error(&id, -32600, "a request must carry a method");
    };

    match handle_request(&state, pinned, &sid_header, &method, &payload).await {
        Door::Transport(status, code, msg) => json_response(
            status,
            &json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": msg}}),
            None,
        ),
        Door::Answered(result, session) => rpc_result(&id, result, session),
        Door::Refusal(text) => tool_refusal(&id, text),
    }
}

async fn handle_request(
    state: &Arc<GatewayState>,
    pinned: Option<&str>,
    sid_header: &Option<String>,
    method: &str,
    payload: &Value,
) -> Door {
    match method {
        "initialize" => {
            if let Some(sid) = sid_header {
                return Door::Transport(
                    StatusCode::BAD_REQUEST,
                    -32000,
                    format!(
                        "initialize mints a FRESH session: send it without Mcp-Session-Id (got '{sid}')"
                    ),
                );
            }
            let sid = mint_session_id();
            let (_, evicted) = state.insert_or_get_session(sid.clone(), Vec::new()).await;
            if !evicted.is_empty() {
                tokio::spawn(async move {
                    join_all(evicted.into_iter().map(|s| async move { s.close_all().await })).await;
                });
            }
            if let Some(ref redis) = state.redis {
                if let Err(e) = redis.create_session(&sid).await {
                    eprintln!("chorux-gateway: Redis session create failed for '{sid}': {e}");
                }
            }
            let requested = payload
                .pointer("/params/protocolVersion")
                .and_then(|v| v.as_str())
                .unwrap_or(crate::mcp::MCP_PROTOCOL_VERSION);
            Door::Answered(
                json!({
                    "protocolVersion": requested,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "chorux-gateway", "version": env!("CHORUX_BUILD_VERSION")},
                    "instructions": instructions(&state.names()),
                }),
                Some(sid),
            )
        }
        "ping" => with_session(state, sid_header, |_, _, _| async {
            Door::Answered(json!({}), None)
        })
        .await,
        "tools/list" => with_session(state, sid_header, |_, _, _| async {
            Door::Answered(tool_specs(), None)
        })
        .await,
        "tools/call" => with_session(state, sid_header, |state, sid, conns| {
            tools_call(state, sid, conns, pinned, payload)
        })
        .await,
        other => Door::Transport(
            StatusCode::OK,
            -32601,
            format!(
                "method not found: {other} — the gateway speaks initialize, notifications/*, ping, tools/list, tools/call"
            ),
        ),
    }
}

/// The session law on this edge: every request after initialize carries the
/// minted Mcp-Session-Id; unknown sessions 404, missing ones 400 (docs/16).
async fn with_session<F, Fut>(
    state: &Arc<GatewayState>,
    sid_header: &Option<String>,
    f: F,
) -> Door
where
    F: FnOnce(Arc<GatewayState>, String, Arc<SessionConns>) -> Fut,
    Fut: std::future::Future<Output = Door>,
{
    let Some(sid) = sid_header else {
        return Door::Transport(
            StatusCode::BAD_REQUEST,
            -32000,
            format!(
                "no Mcp-Session-Id on this call — initialize first to mint one, then send it on every later POST (docs/16)"
            ),
        );
    };
    let existing = {
        let map = state.sessions.lock().await;
        map.get(sid).cloned()
    };
    let conns = if let Some(c) = existing {
        c.touch(state.now_ms());
        c
    } else {
        let hydrated_seats = if let Some(ref redis) = state.redis {
            match redis.get_session_seats(sid).await {
                Ok(Some(raw_seats)) => Some(SavedSeat::parse_many(&raw_seats)),
                Ok(None) => None,
                Err(e) => {
                    eprintln!("chorux-gateway: Redis session hydrate failed for '{sid}': {e}");
                    None
                }
            }
        } else {
            None
        };
        let Some(seats) = hydrated_seats else {
            return Door::Transport(
                StatusCode::NOT_FOUND,
                -32001,
                format!(
                    "the gateway no longer knows session '{sid}' — mint a fresh one with initialize"
                ),
            );
        };
        // Atomic entry().or_insert_with(): two concurrent cold calls on the same
        // session share ONE SessionConns instead of overwriting each other.
        let (active, evicted) = state.insert_or_get_session(sid.clone(), seats).await;
        if !evicted.is_empty() {
            tokio::spawn(async move {
                join_all(evicted.into_iter().map(|s| async move { s.close_all().await })).await;
            });
        }
        active
    };
    f(state.clone(), sid.clone(), conns).await
}

async fn tools_call(
    state: Arc<GatewayState>,
    sid: String,
    conns: Arc<SessionConns>,
    pinned: Option<&str>,
    payload: &Value,
) -> Door {
    let name = match payload.pointer("/params/name").and_then(|v| v.as_str()) {
        Some(n) => n.to_string(),
        None => {
            return Door::Refusal(
                "tools/call without a tool name — the four tools are join, say, sayTo, pulse".into(),
            )
        }
    };
    let arguments = payload
        .pointer("/params/arguments")
        .cloned()
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();

    // universe resolution: pinned door = the path; unpinned door = the
    // argument. Either way the parameter is stripped before forwarding —
    // the daemon's own tool schema never sees it.
    let universe = match pinned {
        Some(pinned_name) => {
            if let Some(arg) = arguments.get("universe") {
                let arg = arg.as_str().unwrap_or_default();
                if arg != pinned_name {
                    return Door::Refusal(format!(
                        "universe '{arg}' in the arguments contradicts the pinned universe '{pinned_name}' of this endpoint (/u/{pinned_name}/mcp) — one call, one universe; fix the call"
                    ));
                }
            }
            pinned_name.to_string()
        }
        None => match arguments.get("universe").and_then(|v| v.as_str()) {
            Some(u) => u.to_string(),
            None => {
                return Door::Refusal(format!(
                    "the universe parameter is required — {}(universe, …) routes the call; configured: {}. There is no default universe.",
                    if name == "pulse" { "pulse" } else { &name },
                    state.names().join(", ")
                ))
            }
        },
    };
    let mut forward = arguments.clone();
    forward.remove("universe");

    let Some(base) = state.base_for(&universe) else {
        return Door::Refusal(no_such_universe(&state, &universe));
    };

    let saved_for_universe: Vec<Value> = {
        conns
            .seats
            .lock()
            .await
            .iter()
            .filter(|s| s.universe == universe)
            .map(|s| s.arguments.clone())
            .collect()
    };

    // Per-universe client lookup without cross-universe HOL blocking: insert an
    // uninitialized Arc<Mutex<McpClient>> (or replace it if the plane's base URL
    // changed on failover), release `conns.conns` IMMEDIATELY, then run
    // hello()/replay_joins() under only this universe's mutex.
    let (client, replaced_client) = {
        let mut map = conns.conns.lock().await;
        let needs_new = match map.get(&universe) {
            Some((cached_base, _)) => cached_base != &base,
            None => true,
        };
        if needs_new {
            let fresh = Arc::new(tokio::sync::Mutex::new(McpClient::new(
                &universe,
                &base,
                state.http.clone(),
            )));
            let old = map
                .insert(universe.clone(), (base.clone(), fresh.clone()))
                .map(|(_, old_c)| old_c);
            (fresh, old)
        } else {
            let (_, existing) = map.get(&universe).expect("checked above");
            (existing.clone(), None)
        }
    };

    if let Some(old_c) = replaced_client {
        let u_log = universe.clone();
        tokio::spawn(async move {
            if let Err(e) = old_c.lock().await.close().await {
                eprintln!(
                    "chorux-gateway: plane base changed for '{u_log}'; closing previous daemon session failed: {e}"
                );
            }
        });
    }

    let forward_val = Value::Object(forward);
    let result = {
        let mut c = client.lock().await;
        if !c.is_ready() {
            if let Err(e) = c.hello().await {
                return Door::Refusal(format!(
                    "universe '{universe}' is unreachable: {e} — the gateway routes, it does not smooth; the call was not delivered"
                ));
            }
            if name != "join" && !saved_for_universe.is_empty() {
                if let Err(e) = c.replay_joins(&saved_for_universe).await {
                    return Door::Refusal(format!(
                        "universe '{universe}' seat replay failed: {e}"
                    ));
                }
            }
        }
        c.call_with_rejoin(&name, &forward_val, &saved_for_universe)
            .await
    };
    match result {
        Ok(daemon_result) => {
            if name == "join" {
                if let (Some(group), Some(handle)) = (
                    forward_val.get("group").and_then(|v| v.as_str()),
                    forward_val.get("handle").and_then(|v| v.as_str()),
                ) {
                    let seat = SavedSeat {
                        universe: universe.clone(),
                        group: group.to_string(),
                        handle: handle.to_string(),
                        arguments: forward_val.clone(),
                    };
                    let field = seat.redis_field();
                    let seat_json = seat.to_json().to_string();
                    {
                        let mut seats = conns.seats.lock().await;
                        seats.retain(|s| !(s.universe == universe && s.group == group && s.handle == handle));
                        seats.push(seat);
                    }
                    // `conns.seats` lock is released BEFORE Redis TCP I/O; HSET
                    // updates only this seat's field so HA replicas never clobber.
                    if let Some(ref redis) = state.redis {
                        if let Err(e) = redis.put_session_seat(&sid, &field, &seat_json).await {
                            eprintln!(
                                "chorux-gateway: Redis session seat save failed for '{sid}' ({universe}/{group}/@{handle}): {e}"
                            );
                        }
                    }
                }
            }
            Door::Answered(daemon_result, None)
        }
        Err(text) => Door::Refusal(text),
    }
}

async fn mcp_delete(state: Arc<GatewayState>, parts: hyper::http::request::Parts) -> Resp {
    let sid = parts
        .headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let Some(sid) = sid else {
        return text_response(
            StatusCode::BAD_REQUEST,
            "DELETE without Mcp-Session-Id — name the session you are ending",
        );
    };
    let removed = state.sessions.lock().await.remove(&sid);
    let mut deleted_in_redis = false;
    if let Some(ref redis) = state.redis {
        match redis.delete_session(&sid).await {
            Ok(d) => deleted_in_redis = d,
            Err(e) => eprintln!("chorux-gateway: Redis session delete failed for '{sid}': {e}"),
        }
    }
    if let Some(conns) = removed {
        conns.close_all().await;
    } else if !deleted_in_redis {
        return text_response(
            StatusCode::NOT_FOUND,
            &format!("the gateway no longer knows session '{sid}'"),
        );
    }
    Response::builder()
        .status(StatusCode::OK)
        .body(full(Vec::new()))
        .expect("static response")
}

async fn planes_list(state: Arc<GatewayState>) -> Resp {
    if state.redis.is_some() {
        if let Err(e) = state.sync_from_redis_cached(PLANES_SYNC_CACHE_TTL).await {
            eprintln!("chorux-gateway: Redis directory sync failed during GET /planes: {e}");
        }
    }
    let planes: Vec<Value> = state
        .list_records()
        .into_iter()
        .map(|p| {
            json!({
                "plane": p.plane,
                "base": p.base,
                "version": p.version,
                "rooms": p.rooms,
                "occupants": p.occupants,
                "source": p.source,
                "updatedAt": p.updated_at,
            })
        })
        .collect();
    json_response(
        StatusCode::OK,
        &json!({ "planes": planes, "redisConfigured": state.redis.is_some() }),
        None,
    )
}

async fn planes_upsert(state: Arc<GatewayState>, body: Incoming) -> Resp {
    let Some(ref redis) = state.redis else {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({ "error": "Redis directory is not configured (set --redis-url / GATEWAY_REDIS_URL)" }),
            None,
        );
    };
    let bytes = match collect_limited(body, MAX_CONTROL_BODY_BYTES).await {
        Ok(b) => b,
        Err(BodyReadErr::TooLarge(lim)) => {
            return json_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &json!({ "error": format!("request body exceeds limit ({lim} bytes)") }),
                None,
            )
        }
        Err(BodyReadErr::Other(e)) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({ "error": format!("body read failed: {e}") }),
                None,
            )
        }
    };
    let v: Value = match serde_json::from_slice(&bytes) {
        Ok(x) => x,
        Err(e) => return json_response(StatusCode::BAD_REQUEST, &json!({ "error": format!("invalid JSON: {e}") }), None),
    };
    let plane = v.get("plane").and_then(|x| x.as_str()).unwrap_or("").trim();
    let base = v.get("base").and_then(|x| x.as_str()).unwrap_or("").trim().trim_end_matches('/');
    if !legal_universe_name(plane) {
        return json_response(StatusCode::BAD_REQUEST, &json!({ "error": format!("illegal plane name '{plane}'") }), None);
    }
    if !legal_base(base) {
        return json_response(StatusCode::BAD_REQUEST, &json!({ "error": format!("illegal base URL '{base}'") }), None);
    }
    if let Err(e) = redis.upsert_manual(plane, base).await {
        return json_response(StatusCode::BAD_GATEWAY, &json!({ "error": e }), None);
    }
    if let Err(e) = state.sync_from_redis().await {
        eprintln!("chorux-gateway: Redis directory sync failed after POST /planes: {e}");
    }
    json_response(StatusCode::OK, &json!({ "ok": true, "plane": plane, "base": base }), None)
}

async fn planes_delete(state: Arc<GatewayState>, plane: &str) -> Resp {
    if !legal_universe_name(plane) {
        return json_response(
            StatusCode::BAD_REQUEST,
            &json!({ "error": format!("illegal plane name '{plane}'") }),
            None,
        );
    }
    let Some(ref redis) = state.redis else {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({ "error": "Redis directory is not configured (set --redis-url / GATEWAY_REDIS_URL)" }),
            None,
        );
    };
    match redis.delete_manual(plane).await {
        Ok(removed) => {
            if let Err(e) = state.sync_from_redis().await {
                eprintln!("chorux-gateway: Redis directory sync failed after DELETE /planes/{plane}: {e}");
            }
            json_response(StatusCode::OK, &json!({ "ok": true, "plane": plane, "removed": removed }), None)
        }
        Err(e) => json_response(StatusCode::BAD_GATEWAY, &json!({ "error": e }), None),
    }
}

async fn aggregate_rooms(state: Arc<GatewayState>) -> Resp {
    let records = state.list_records();
    let plane_names: Vec<String> = records.iter().map(|r| r.plane.clone()).collect();
    let timeout = state.fanout_timeout;
    let futs = records.iter().map(|rec| {
        let http = state.http.clone();
        let plane = rec.plane.clone();
        let url = format!("{}/rooms", rec.base);
        async move {
            let fetch = async {
                match http.get(&url).header("accept", "application/json").send().await {
                    Ok(res) if res.status().is_success() => match res.text().await {
                        Ok(txt) => match serde_json::from_str::<Value>(&txt) {
                            Ok(v) => Ok(v),
                            Err(e) => Err(format!("invalid JSON: {e}")),
                        },
                        Err(e) => Err(format!("body read failed: {e}")),
                    },
                    Ok(res) => Err(format!("HTTP {}", res.status().as_u16())),
                    Err(e) => Err(format!("unreachable: {e}")),
                }
            };
            match tokio::time::timeout(timeout, fetch).await {
                Ok(res) => (plane, res),
                Err(_) => (plane, Err(format!("timed out after {}ms", timeout.as_millis()))),
            }
        }
    });
    let results = join_all(futs).await;
    let mut rooms: Vec<Value> = Vec::new();
    let mut errors = Map::new();
    for (plane, res) in results {
        match res {
            Ok(Value::Array(arr)) => {
                for item in arr {
                    if let Value::Object(mut m) = item {
                        m.insert("plane".into(), Value::String(plane.clone()));
                        rooms.push(Value::Object(m));
                    }
                }
            }
            Ok(other) => {
                errors.insert(plane, Value::String(format!("unexpected /rooms shape: {other}")));
            }
            Err(e) => {
                errors.insert(plane, Value::String(e));
            }
        }
    }
    json_response(
        StatusCode::OK,
        &json!({
            "planes": plane_names,
            "rooms": rooms,
            "errors": errors,
        }),
        None,
    )
}

async fn aggregate_namespace(state: Arc<GatewayState>) -> Resp {
    let records = state.list_records();
    let plane_names: Vec<String> = records.iter().map(|r| r.plane.clone()).collect();
    let timeout = state.fanout_timeout;
    let futs = records.iter().map(|rec| {
        let http = state.http.clone();
        let plane = rec.plane.clone();
        let url = format!("{}/namespace", rec.base);
        async move {
            let fetch = async {
                match http.get(&url).header("accept", "application/json").send().await {
                    Ok(res) if res.status().is_success() => match res.text().await {
                        Ok(txt) => match serde_json::from_str::<Value>(&txt) {
                            Ok(v) => Ok(v),
                            Err(e) => Err(format!("invalid JSON: {e}")),
                        },
                        Err(e) => Err(format!("body read failed: {e}")),
                    },
                    Ok(res) => Err(format!("HTTP {}", res.status().as_u16())),
                    Err(e) => Err(format!("unreachable: {e}")),
                }
            };
            match tokio::time::timeout(timeout, fetch).await {
                Ok(res) => (plane, res),
                Err(_) => (plane, Err(format!("timed out after {}ms", timeout.as_millis()))),
            }
        }
    });
    let results = join_all(futs).await;
    let mut entries: Vec<Value> = Vec::new();
    let mut errors = Map::new();
    for (plane, res) in results {
        match res {
            Ok(v) => {
                if let Some(arr) = v.get("entries").and_then(|x| x.as_array()) {
                    for item in arr {
                        if let Value::Object(mut m) = item.clone() {
                            m.insert("plane".into(), Value::String(plane.clone()));
                            entries.push(Value::Object(m));
                        }
                    }
                } else {
                    errors.insert(
                        plane,
                        Value::String(format!("unexpected /namespace shape (missing 'entries'): {v}")),
                    );
                }
            }
            Err(e) => {
                errors.insert(plane, Value::String(e));
            }
        }
    }
    json_response(
        StatusCode::OK,
        &json!({
            "planes": plane_names,
            "entries": entries,
            "errors": errors,
        }),
        None,
    )
}

async fn http_proxy(
    state: Arc<GatewayState>,
    universe: &str,
    method: Method,
    upstream_path: &str,
    parts: hyper::http::request::Parts,
    body: Incoming,
) -> Resp {
    let Some(base) = state.base_for(universe) else {
        return text_response(StatusCode::NOT_FOUND, &no_such_universe(&state, universe));
    };
    for seg in upstream_path.trim_start_matches('/').split('/') {
        if !is_safe_path_segment(seg) {
            return text_response(
                StatusCode::BAD_REQUEST,
                &format!("illegal path segment in '{upstream_path}'"),
            );
        }
    }
    let mut url = format!("{base}{upstream_path}");
    if let Some(q) = parts.uri.query() {
        url.push('?');
        url.push_str(q);
    }
    let req_method = match reqwest::Method::from_bytes(method.as_str().as_bytes()) {
        Ok(m) => m,
        Err(_) => return text_response(StatusCode::METHOD_NOT_ALLOWED, "unsupported HTTP method"),
    };
    let bytes = match collect_limited(body, MAX_MCP_BODY_BYTES).await {
        Ok(b) => b,
        Err(BodyReadErr::TooLarge(lim)) => {
            return text_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &format!("request body exceeds limit ({lim} bytes)"),
            )
        }
        Err(BodyReadErr::Other(e)) => {
            return text_response(StatusCode::BAD_REQUEST, &format!("body read failed: {e}"))
        }
    };
    let mut req = state.http.request(req_method, &url);
    if let Some(ct) = parts.headers.get("content-type").and_then(|v| v.to_str().ok()) {
        req = req.header("content-type", ct);
    }
    if let Some(acc) = parts.headers.get("accept").and_then(|v| v.to_str().ok()) {
        req = req.header("accept", acc);
    }
    if !bytes.is_empty() {
        req = req.body(bytes);
    }
    let mut res = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            return text_response(
                StatusCode::BAD_GATEWAY,
                &format!("universe '{universe}' is unreachable: {e}"),
            )
        }
    };
    let status = StatusCode::from_u16(res.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let content_type = res
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();
    let mut resp_buf = Vec::new();
    while let Some(chunk) = res.chunk().await.transpose() {
        match chunk {
            Ok(b) => {
                if resp_buf.len() + b.len() > MAX_PROXY_RESPONSE_BYTES {
                    return text_response(
                        StatusCode::BAD_GATEWAY,
                        &format!(
                            "universe '{universe}' response exceeded proxy limit ({MAX_PROXY_RESPONSE_BYTES} bytes)"
                        ),
                    );
                }
                resp_buf.extend_from_slice(&b);
            }
            Err(e) => {
                return text_response(
                    StatusCode::BAD_GATEWAY,
                    &format!("universe '{universe}' upstream body reset mid-response: {e}"),
                );
            }
        }
    }
    Response::builder()
        .status(status)
        .header("content-type", content_type)
        .body(full(resp_buf))
        .expect("static response")
}

// ── the SSE tap, proxied verbatim ──────────────────────────────────────

async fn directory_stream_proxy(
    state: Arc<GatewayState>,
    universe: &str,
    parts: hyper::http::request::Parts,
) -> Resp {
    stream_proxy_path(state, universe, "/rooms/events.stream", "directory", parts).await
}

async fn stream_proxy(
    state: Arc<GatewayState>,
    universe: &str,
    group: &str,
    parts: hyper::http::request::Parts,
) -> Resp {
    if group.is_empty() {
        return text_response(StatusCode::NOT_FOUND, "no room '' — groups form on join, not on eavesdrop");
    }
    if !is_safe_path_segment(group) {
        return text_response(
            StatusCode::BAD_REQUEST,
            &format!("illegal room segment '{group}'"),
        );
    }
    let upstream_path = format!("/rooms/{group}/events.stream");
    stream_proxy_path(state, universe, &upstream_path, group, parts).await
}

async fn stream_proxy_path(
    state: Arc<GatewayState>,
    universe: &str,
    upstream_path: &str,
    label: &str,
    parts: hyper::http::request::Parts,
) -> Resp {
    let Some(base) = state.base_for(universe) else {
        return text_response(StatusCode::NOT_FOUND, &no_such_universe(&state, universe));
    };
    let mut url = format!("{base}{upstream_path}");
    if let Some(q) = parts.uri.query() {
        url.push('?');
        url.push_str(q);
    }
    let mut req = state
        .stream_http
        .get(&url)
        .header("accept", "text/event-stream");
    if let Some(last) = parts.headers.get("last-event-id") {
        req = req.header("last-event-id", last);
    }
    let t0 = std::time::Instant::now();
    let header_timeout = state.sse_header_timeout;
    let res = match tokio::time::timeout(header_timeout, req.send()).await {
        Ok(Ok(r)) => {
            eprintln!(
                "{}",
                json!({
                    "event": "chorux.connect",
                    "component": "chorux-gateway",
                    "target": format!("chorux-core/{universe}"),
                    "kind": "sse",
                    "outcome": if r.status().is_success() { "ok" } else { "fail" },
                    "latency_ms": t0.elapsed().as_millis() as u64,
                    "detail": format!("stream:{label}:http_{}", r.status().as_u16()),
                })
            );
            r
        }
        Ok(Err(e)) => {
            eprintln!(
                "{}",
                json!({
                    "event": "chorux.connect",
                    "component": "chorux-gateway",
                    "target": format!("chorux-core/{universe}"),
                    "kind": "sse",
                    "outcome": "fail",
                    "latency_ms": t0.elapsed().as_millis() as u64,
                    "detail": format!("stream:{label}:{e}"),
                })
            );
            return text_response(
                StatusCode::BAD_GATEWAY,
                &format!("universe '{universe}' is unreachable: {e} — the tap is not opened, nothing is silently replayed as silence"),
            );
        }
        Err(_) => {
            let msg = format!(
                "stream:{label}:response headers timed out after {}ms",
                header_timeout.as_millis()
            );
            eprintln!(
                "{}",
                json!({
                    "event": "chorux.connect",
                    "component": "chorux-gateway",
                    "target": format!("chorux-core/{universe}"),
                    "kind": "sse",
                    "outcome": "fail",
                    "latency_ms": t0.elapsed().as_millis() as u64,
                    "detail": msg,
                })
            );
            return text_response(
                StatusCode::GATEWAY_TIMEOUT,
                &format!("universe '{universe}' did not send SSE response headers within {}ms", header_timeout.as_millis()),
            );
        }
    };
    let status = StatusCode::from_u16(res.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    if !res.status().is_success() {
        let body = match res.text().await {
            Ok(b) => b,
            Err(e) => {
                eprintln!(
                    "chorux-gateway: SSE non-2xx error body read failed for '{universe}/{label}': {e}"
                );
                return text_response(
                    StatusCode::BAD_GATEWAY,
                    &format!("universe '{universe}' returned HTTP {} and reset before sending error body: {e}", status.as_u16()),
                );
            }
        };
        return Response::builder()
            .status(status)
            .header("content-type", "text/plain; charset=utf-8")
            .body(full(body))
            .expect("static response");
    }
    let content_type = res
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("text/event-stream")
        .to_string();
    let u_err = universe.to_string();
    let label_err = label.to_string();
    let stream = res.bytes_stream().map(move |item| match item {
        Ok(b) => Ok(Frame::data(b)),
        Err(e) => {
            eprintln!("chorux-gateway: SSE stream '{u_err}/{label_err}' upstream error: {e}");
            Err(Box::new(e) as BoxErr)
        }
    });
    Response::builder()
        .status(status)
        .header("content-type", content_type)
        .header("cache-control", "no-cache")
        .header("x-accel-buffering", "no")
        .body(http_body_util::BodyExt::boxed(StreamBody::new(stream)))
        .expect("static response")
}

// ── the serve loop ─────────────────────────────────────────────────────

fn is_transient_accept_error(e: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    if matches!(
        e.kind(),
        ErrorKind::ConnectionRefused
            | ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionReset
            | ErrorKind::Interrupted
            | ErrorKind::WouldBlock
            | ErrorKind::TimedOut
    ) {
        return true;
    }
    // EMFILE (24) / ENFILE (23) / ENOBUFS (105) / ENOMEM (12) on Linux/Unix
    matches!(e.raw_os_error(), Some(12 | 23 | 24 | 105))
}

async fn serve(listener: tokio::net::TcpListener, state: Arc<GatewayState>) -> std::io::Result<()> {
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                if is_transient_accept_error(&e) {
                    eprintln!("chorux-gateway: transient accept error (backing off 50ms): {e}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                eprintln!("chorux-gateway: accept error (backing off 100ms): {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let state = state.clone();
        let service = service_fn(move |req| {
            let state = state.clone();
            async move { route(state, req).await }
        });
        tokio::spawn(async move {
            if let Err(e) = hyper::server::conn::http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(HTTP_HEADER_READ_TIMEOUT)
                .serve_connection(TokioIo::new(stream), service)
                .await
            {
                eprintln!("chorux-gateway: connection ended with error: {e}");
            }
        });
    }
}

#[tokio::main]
async fn main() {
    let (listen, universes, redis_cfg) = load_config();
    let redis_arc = redis_cfg.map(Arc::new);
    if let Some(ref r) = redis_arc {
        if let Err(e) = r.ping().await {
            die(format!("Redis directory unreachable at {}: {e}", r.socket_addr()));
        }
    }
    let state = Arc::new(GatewayState::with_redis(universes, redis_arc));
    if state.redis.is_some() {
        if let Err(e) = state.sync_from_redis().await {
            eprintln!("chorux-gateway: initial Redis directory sync failed: {e}");
        }
        let bg = state.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                interval.tick().await;
                if let Err(e) = bg.sync_from_redis().await {
                    eprintln!("chorux-gateway: Redis directory sync error: {e}");
                }
            }
        });
    }
    {
        let reaper_state = state.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(SESSION_REAP_INTERVAL);
            interval.tick().await; // skip immediate boot tick
            loop {
                interval.tick().await;
                reaper_state.reap_idle_sessions().await;
            }
        });
    }
    let names = state.names();
    let addr: std::net::SocketAddr = listen.parse().unwrap_or_else(|e| {
        die(format!("listen '{listen}' is not HOST:PORT ({e}) — refuse to guess a bind address"))
    });
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .unwrap_or_else(|e| die(format!("cannot bind {addr}: {e}")));
    eprintln!(
        "chorux-gateway: one MCP surface on {addr} (redis={}, {} plane(s): {}) — GET /docs | GET /openapi.json | GET /planes | GET /rooms | GET /namespace | POST /mcp | /u/<universe>/*",
        state.redis.is_some(),
        names.len(),
        names.join(", ")
    );
    if let Err(e) = serve(listener, state).await {
        die(format!("serve loop died: {e}"));
    }
}

// ── tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    use hyper::body::Bytes;
    use serde_json::json;

    /// A stand-in daemon that records every tool call it hears and answers
    /// the stock handshake — one per universe, so a receipt is COUNTED
    /// rather than assumed (the ear's receipt_room shape).
    struct MockDaemon {
        base: String,
        calls: Arc<std::sync::Mutex<Vec<Value>>>,
        deletes: Arc<std::sync::Mutex<Vec<String>>>,
        initializes: Arc<std::sync::Mutex<usize>>,
        forget: Arc<std::sync::atomic::AtomicBool>,
        groups: Arc<std::sync::Mutex<Vec<String>>>,
        seen_last_event_id: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl MockDaemon {
        fn calls_named(&self, name: &str) -> Vec<Value> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|c| c["params"]["name"] == name)
                .cloned()
                .collect()
        }
    }

    async fn spawn_mock_daemon(name: &str) -> MockDaemon {
        use hyper::server::conn::http1;
        use hyper::{Request, Response, StatusCode};

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind mock daemon");
        let port = listener.local_addr().unwrap().port();
        let daemon = MockDaemon {
            base: format!("http://127.0.0.1:{port}"),
            calls: Arc::new(std::sync::Mutex::new(Vec::new())),
            deletes: Arc::new(std::sync::Mutex::new(Vec::new())),
            initializes: Arc::new(std::sync::Mutex::new(0)),
            forget: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            groups: Arc::new(std::sync::Mutex::new(vec!["known-room".to_string()])),
            seen_last_event_id: Arc::new(std::sync::Mutex::new(Vec::new())),
        };
        let calls = daemon.calls.clone();
        let deletes = daemon.deletes.clone();
        let initializes = daemon.initializes.clone();
        let forget = daemon.forget.clone();
        let groups = daemon.groups.clone();
        let seen_last_event_id = daemon.seen_last_event_id.clone();
        let who = name.to_string();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { return };
                let calls = calls.clone();
                let deletes = deletes.clone();
                let initializes = initializes.clone();
                let forget = forget.clone();
                let groups = groups.clone();
                let seen_last_event_id = seen_last_event_id.clone();
                let who = who.clone();
                let service = service_fn(move |req: Request<Incoming>| {
                    let calls = calls.clone();
                    let deletes = deletes.clone();
                    let initializes = initializes.clone();
                    let forget = forget.clone();
                    let groups = groups.clone();
                    let seen_last_event_id = seen_last_event_id.clone();
                    let who = who.clone();
                    async move {
                        let (parts, body) = req.into_parts();
                        let bytes = body.collect().await.expect("mock body").to_bytes();
                        let payload: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                        let id = payload.get("id").cloned().unwrap_or(json!(1));
                        match parts.uri.path() {
                            "/mcp" if parts.method == hyper::Method::DELETE => {
                                let sid = parts
                                    .headers
                                    .get("mcp-session-id")
                                    .and_then(|v| v.to_str().ok())
                                    .unwrap_or("?")
                                    .to_string();
                                deletes.lock().unwrap().push(sid);
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .body(Full::new(Bytes::new()).map_err(|e: Infallible| match e {}).boxed())
                                        .unwrap(),
                                )
                            }
                            "/mcp" => {
                                let method =
                                    payload.get("method").and_then(|m| m.as_str()).unwrap_or("");
                                match method {
                                    "initialize" => {
                                        *initializes.lock().unwrap() += 1;
                                        // a restart forgets every session AND the forgetting itself:
                                        // a fresh initialize is a fresh connection the new
                                        // daemon instance knows
                                        forget.store(false, std::sync::atomic::Ordering::SeqCst);
                                        let session = format!("{who}-conn");
                                        let reply = json!({
                                            "jsonrpc": "2.0", "id": id,
                                            "result": {"protocolVersion": "2025-06-18", "capabilities": {}, "serverInfo": {"name": format!("mock-{who}")}}
                                        });
                                        let mut resp = Response::builder()
                                            .status(StatusCode::OK)
                                            .header("content-type", "application/json")
                                            .body(Full::new(Bytes::from(reply.to_string())).map_err(|e: Infallible| match e {}).boxed())
                                            .unwrap();
                                        resp.headers_mut().insert(
                                            "mcp-session-id",
                                            session.parse().unwrap(),
                                        );
                                        Ok(resp)
                                    }
                                    "notifications/initialized" => Ok(Response::builder()
                                        .status(StatusCode::ACCEPTED)
                                        .body(Full::new(Bytes::new()).map_err(|e: Infallible| match e {}).boxed())
                                        .unwrap()),
                                    "tools/call" => {
                                        if forget.load(std::sync::atomic::Ordering::SeqCst) {
                                            // the session is gone: the honest 404
                                            return Ok(Response::builder()
                                                .status(StatusCode::NOT_FOUND)
                                                .body(Full::new(Bytes::new()).map_err(|e: Infallible| match e {}).boxed())
                                                .unwrap());
                                        }
                                        calls.lock().unwrap().push(payload.clone());
                                        let text = format!(
                                            "mock-{}:{}",
                                            who,
                                            serde_json::to_string(
                                                payload.pointer("/params/arguments").unwrap_or(&Value::Null)
                                            )
                                            .unwrap_or_default()
                                        );
                                        let reply = json!({
                                            "jsonrpc": "2.0", "id": id,
                                            "result": {"content": [{"type": "text", "text": text}], "isError": false}
                                        });
                                        Ok(Response::builder()
                                            .status(StatusCode::OK)
                                            .header("content-type", "application/json")
                                            .body(Full::new(Bytes::from(reply.to_string())).map_err(|e: Infallible| match e {}).boxed())
                                            .unwrap())
                                    }
                                    _ => {
                                        let reply = json!({
                                            "jsonrpc": "2.0", "id": id,
                                            "error": {"code": -32601, "message": format!("mock: {method}")}
                                        });
                                        Ok(Response::builder()
                                            .status(StatusCode::OK)
                                            .body(Full::new(Bytes::from(reply.to_string())).map_err(|e: Infallible| match e {}).boxed())
                                            .unwrap())
                                    }
                                }
                            }
                            "/rooms/events.stream" => {
                                let payload = "event: Snapshot\ndata: {\"rooms\":[{\"group\":\"known-room\",\"occupantCount\":1}]}\n\n:hb\n\n";
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "text/event-stream; charset=utf-8")
                                    .body(Full::new(Bytes::from(payload)).map_err(|e: Infallible| match e {}).boxed())
                                    .unwrap());
                            }
                            p if p.ends_with("/events.stream") => {
                                let group = p.trim_start_matches("/rooms/").trim_end_matches("/events.stream");
                                let known = groups.lock().unwrap().iter().any(|g| g == group);
                                if !known {
                                    return Ok(Response::builder()
                                        .status(StatusCode::NOT_FOUND)
                                        .header("content-type", "text/plain; charset=utf-8")
                                        .body(Full::new(Bytes::from(format!("no room '{group}' — groups form on join, not on eavesdrop"))).map_err(|e: Infallible| match e {}).boxed())
                                        .unwrap());
                                }
                                if let Some(leid) = parts.headers.get("last-event-id") {
                                    seen_last_event_id
                                        .lock()
                                        .unwrap()
                                        .push(leid.to_str().unwrap_or("?").to_string());
                                }
                                let frames = "id:7\nevent:Said\ndata:{\"text\":\"frame-one\"}\n\n:hb\n\nid:8\nevent:Said\ndata:{\"text\":\"frame-two\"}\n\n";
                                Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "text/event-stream")
                                    .body(Full::new(Bytes::from(frames)).map_err(|e: Infallible| match e {}).boxed())
                                    .unwrap())
                            }
                            _ => Ok(Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()).map_err(|e: Infallible| match e {}).boxed())
                                .unwrap()),
                        }
                    }
                });
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        daemon
    }

    async fn spawn_gateway(universes: Vec<Universe>) -> (String, Arc<GatewayState>) {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind gateway");
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(GatewayState::new(universes));
        tokio::spawn(serve(listener, state.clone()));
        (format!("http://127.0.0.1:{port}"), state)
    }

    fn u(name: &str, base: &str) -> Universe {
        Universe {
            name: name.to_string(),
            base: base.to_string(),
        }
    }

    struct Client {
        http: reqwest::Client,
        base: String,
        session: Option<String>,
        next_id: u64,
    }

    impl Client {
        fn new(base: &str) -> Client {
            Client {
                http: reqwest::Client::new(),
                base: base.to_string(),
                session: None,
                next_id: 0,
            }
        }

        fn bump(&mut self) -> u64 {
            self.next_id += 1;
            self.next_id
        }

        async fn post(&mut self, path: &str, payload: &Value) -> (u16, Option<String>, String) {
            let mut req = self
                .http
                .post(format!("{}{}", self.base, path))
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .body(serde_json::to_string(payload).unwrap());
            if let Some(sid) = &self.session {
                req = req.header("mcp-session-id", sid);
            }
            let res = req.send().await.expect("gateway post");
            let sid = res
                .headers()
                .get("mcp-session-id")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let status = res.status().as_u16();
            let body = res.text().await.expect("gateway body");
            (status, sid, body)
        }

        async fn initialize(&mut self, path: &str) -> String {
            let id = self.bump();
            let payload = json!({
                "jsonrpc": "2.0", "id": id, "method": "initialize",
                "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "gw-test", "version": "0"}}
            });
            let (status, sid, body) = self.post(path, &payload).await;
            assert_eq!(status, 200, "initialize refused: {body}");
            let sid = sid.expect("initialize mints a session");
            self.session = Some(sid.clone());
            self.post(path, &json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
                .await;
            sid
        }

        async fn call(&mut self, path: &str, tool: &str, args: Value) -> (u16, Value) {
            let id = self.bump();
            let payload = json!({
                "jsonrpc": "2.0", "id": id, "method": "tools/call",
                "params": {"name": tool, "arguments": args}
            });
            let (status, _, body) = self.post(path, &payload).await;
            let v: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
            (status, v)
        }

        async fn request(&mut self, path: &str, method: &str, params: Value) -> (u16, Value) {
            let id = self.bump();
            let payload = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
            let (status, _, body) = self.post(path, &payload).await;
            let v: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
            (status, v)
        }
    }

    fn is_error_text(v: &Value) -> String {
        v.pointer("/result/content/0/text")
            .and_then(|t| t.as_str())
            .unwrap_or_default()
            .to_string()
    }

    fn refused(v: &Value) -> bool {
        v.pointer("/result/isError").and_then(|b| b.as_bool()).unwrap_or(false)
    }

    // ── config ─────────────────────────────────────────────────────────

    #[test]
    fn config_refuses_loud_when_no_universes() {
        let err = parse_universes_env("").unwrap_err();
        assert!(err.contains("no universes"), "got: {err}");
        let err = parse_universes_env(" , ").unwrap_err();
        assert!(err.contains("no universes"), "got: {err}");
    }

    #[test]
    fn config_refuses_bad_universe_names_and_urls() {
        let err = parse_universes_env("dev=tcp://host:8080").unwrap_err();
        assert!(err.contains("must be http(s)"), "got: {err}");
        let err = parse_universes_env("dev=x http://h").unwrap_err();
        assert!(err.contains("must be http(s)"), "got: {err}");
        let err = parse_universes_env("a/b=http://h").unwrap_err();
        assert!(err.contains("illegal"), "got: {err}");
        let err = parse_universes_env(".=http://h").unwrap_err();
        assert!(err.contains("illegal"), "got: {err}");
        let ok = parse_universes_env("dev=http://h:1,test-2=https://h2/x/").unwrap();
        assert_eq!(ok.len(), 2);
        assert_eq!(ok[1].base, "https://h2/x");
    }

    #[test]
    fn config_merges_sources_and_refuses_collisions() {
        let file = vec![u("dev", "http://d1")];
        let env = vec![u("test", "http://t1")];
        let merged = merge_universes(file, env).unwrap();
        assert_eq!(merged.len(), 2);
        let file = vec![u("dev", "http://d1")];
        let env = vec![u("dev", "http://OTHER")];
        let err = merge_universes(file, env).unwrap_err();
        assert!(err.contains("'dev' is configured twice with different bases"), "got: {err}");
    }

    // ── the two doors ──────────────────────────────────────────────────

    /// ACCEPTANCE 1: one MCP config (one initialize, one session id) joins
    /// and speaks in two universes; the universe parameter is stripped
    /// before either daemon hears the call.
    #[tokio::test]
    async fn one_session_joins_and_speaks_in_two_universes() {
        let alpha = spawn_mock_daemon("alpha").await;
        let beta = spawn_mock_daemon("beta").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base), u("beta", &beta.base)]).await;

        let mut client = Client::new(&base);
        let sid = client.initialize("/mcp").await;

        let (status, v) = client
            .call(
                "/mcp",
                "join",
                json!({"universe": "alpha", "group": "commons", "handle": "speaker"}),
            )
            .await;
        assert_eq!(status, 200, "{v}");
        assert!(!refused(&v), "join alpha refused: {}", is_error_text(&v));

        let (status, v) = client
            .call(
                "/mcp",
                "join",
                json!({"universe": "beta", "group": "commons", "handle": "speaker"}),
            )
            .await;
        assert_eq!(status, 200, "{v}");
        assert!(!refused(&v), "join beta refused: {}", is_error_text(&v));

        let (status, v) = client
            .call(
                "/mcp",
                "say",
                json!({"universe": "alpha", "group": "commons", "handle": "speaker", "text": "hello from alpha"}),
            )
            .await;
        assert_eq!(status, 200, "{v}");
        assert!(!refused(&v), "say alpha refused: {}", is_error_text(&v));
        let (status, v2) = client
            .call(
                "/mcp",
                "say",
                json!({"universe": "beta", "group": "commons", "handle": "speaker", "text": "hello from beta"}),
            )
            .await;
        assert_eq!(status, 200, "{v2}");
        assert!(!refused(&v2), "say beta refused: {}", is_error_text(&v2));

        // one session, two universes: one daemon-side handshake each,
        // exactly once — the per-(session, universe) client is minted lazily
        for (daemon, text) in [(&alpha, "hello from alpha"), (&beta, "hello from beta")] {
            let says = daemon.calls_named("say");
            assert_eq!(says.len(), 1, "exactly one say reached the daemon");
            let args = &says[0]["params"]["arguments"];
            assert!(
                args.get("universe").is_none(),
                "the universe parameter was NOT stripped before the room heard it: {args}"
            );
            assert_eq!(args["text"], text);
            let joins = daemon.calls_named("join");
            assert_eq!(joins.len(), 1);
            assert!(joins[0]["params"]["arguments"].get("universe").is_none());
            assert_eq!(*daemon.initializes.lock().unwrap(), 1);
        }
        assert!(sid.len() > 0);
    }

    /// ACCEPTANCE 3: an unknown universe refuses loud, BY NAME, naming the
    /// configured set — never a default, never a silent 404.
    #[tokio::test]
    async fn unknown_universe_refuses_loud_by_name() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let mut client = Client::new(&base);
        client.initialize("/mcp").await;

        let (status, v) = client
            .call("/mcp", "join", json!({"universe": "prod", "group": "g", "handle": "h"}))
            .await;
        assert_eq!(status, 200, "tool refusals are 200 isError, never laundered: {v}");
        let text = is_error_text(&v);
        assert!(text.contains("no such universe: 'prod'"), "got: {text}");
        assert!(text.contains("configured: alpha"), "got: {text}");
        assert_eq!(alpha.calls.lock().unwrap().len(), 0, "nothing reached any daemon");
    }

    #[tokio::test]
    async fn missing_universe_argument_refuses_loud() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let mut client = Client::new(&base);
        client.initialize("/mcp").await;
        let (status, v) = client
            .call("/mcp", "pulse", json!({"group": "g"}))
            .await;
        assert_eq!(status, 200);
        let text = is_error_text(&v);
        assert!(text.contains("universe parameter is required"), "got: {text}");
        assert!(text.contains("configured: alpha"), "got: {text}");
    }

    /// The pinned door: a stock client (an ear's poll, a mouth) that derives
    /// every URL from one base gets the four tools WITHOUT the universe
    /// argument — the path carries it.
    #[tokio::test]
    async fn pinned_door_routes_stock_calls_without_universe_argument() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let mut client = Client::new(&format!("{base}/u/alpha"));
        client.initialize("/mcp").await;
        let (status, v) = client
            .call("/mcp", "pulse", json!({"group": "commons"}))
            .await;
        assert_eq!(status, 200, "{v}");
        assert!(!refused(&v), "{}", is_error_text(&v));
        let pulses = alpha.calls_named("pulse");
        assert_eq!(pulses.len(), 1);
        assert_eq!(pulses[0]["params"]["arguments"]["group"], "commons");
        // a universe argument that AGREES with the path is accepted (and stripped)
        let (status, v) = client
            .call("/mcp", "pulse", json!({"universe": "alpha", "group": "commons"}))
            .await;
        assert_eq!(status, 200, "{v}");
        let pulses = alpha.calls_named("pulse");
        assert_eq!(pulses.len(), 2);
        assert!(pulses[1]["params"]["arguments"].get("universe").is_none());
    }

    #[tokio::test]
    async fn pinned_door_refuses_a_contradicting_universe_argument() {
        let alpha = spawn_mock_daemon("alpha").await;
        let beta = spawn_mock_daemon("beta").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base), u("beta", &beta.base)]).await;
        let mut client = Client::new(&format!("{base}/u/alpha"));
        client.initialize("/mcp").await;
        let (status, v) = client
            .call("/mcp", "say", json!({"universe": "beta", "group": "g", "handle": "h", "text": "t"}))
            .await;
        assert_eq!(status, 200);
        let text = is_error_text(&v);
        assert!(
            text.contains("contradicts the pinned universe 'alpha'"),
            "got: {text}"
        );
        assert_eq!(alpha.calls.lock().unwrap().len(), 0);
        assert_eq!(beta.calls.lock().unwrap().len(), 0);
    }

    /// The pinned door refuses an unconfigured universe AT THE DOOR — no
    /// session is minted for a universe that cannot exist.
    #[tokio::test]
    async fn pinned_door_refuses_unknown_universe_at_the_door() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let http = reqwest::Client::new();
        let res = http
            .post(format!("{base}/u/prod/mcp"))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .body(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 404, "unknown universe must refuse at the door");
        let body = res.text().await.unwrap();
        assert!(body.contains("no such universe: 'prod'"), "got: {body}");
    }

    /// ACCEPTANCE (the release half): gateway session end DELETEs every
    /// underlying daemon session — seats release exactly as any client
    /// disconnect would (L19).
    #[tokio::test]
    async fn delete_releases_every_underlying_session() {
        let alpha = spawn_mock_daemon("alpha").await;
        let beta = spawn_mock_daemon("beta").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base), u("beta", &beta.base)]).await;
        let mut client = Client::new(&base);
        client.initialize("/mcp").await;
        client
            .call("/mcp", "join", json!({"universe": "alpha", "group": "g", "handle": "h"}))
            .await;
        client
            .call("/mcp", "join", json!({"universe": "beta", "group": "g", "handle": "h"}))
            .await;

        let res = client
            .http
            .delete(format!("{base}/mcp"))
            .header("accept", "application/json, text/event-stream")
            .header("mcp-session-id", client.session.clone().unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
        assert_eq!(alpha.deletes.lock().unwrap().len(), 1, "alpha session released");
        assert_eq!(beta.deletes.lock().unwrap().len(), 1, "beta session released");
        // the session is gone: further calls 404
        let (status, _) = client
            .call("/mcp", "pulse", json!({"universe": "alpha", "group": "g"}))
            .await;
        assert_eq!(status, 404);
    }

    /// ACCEPTANCE 2 (the tap half): the stream proxy forwards the daemon's
    /// frames verbatim, content-type intact, and presents the client's
    /// Last-Event-ID upstream — an ear configured once taps any universe.
    #[tokio::test]
    async fn stream_proxy_forwards_frames_and_last_event_id_verbatim() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let http = reqwest::Client::new();
        let res = http
            .get(format!("{base}/u/alpha/rooms/known-room/events.stream"))
            .header("accept", "text/event-stream")
            .header("last-event-id", "7")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
        assert_eq!(
            res.headers().get("content-type").unwrap(),
            "text/event-stream"
        );
        let body = res.text().await.unwrap();
        assert!(body.contains("id:7"), "frames forwarded verbatim: {body}");
        assert!(body.contains("frame-one"));
        assert!(body.contains("frame-two"));
        assert!(body.contains(":hb"), "heartbeats forwarded verbatim");
        assert_eq!(
            alpha.seen_last_event_id.lock().unwrap().as_slice(),
            ["7".to_string()].as_slice(),
            "the client's Last-Event-ID reached the daemon verbatim"
        );
        // the daemon's own 404 (no such room) crosses the proxy intact
        let res = http
            .get(format!("{base}/u/alpha/rooms/no-such-room/events.stream"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 404);
        let body = res.text().await.unwrap();
        assert!(body.contains("no room 'no-such-room'"), "got: {body}");
        // directory stream proxies verbatim on /u/<universe>/rooms/events.stream
        let dir_res = http
            .get(format!("{base}/u/alpha/rooms/events.stream"))
            .header("accept", "text/event-stream")
            .send()
            .await
            .unwrap();
        assert_eq!(dir_res.status(), 200);
        assert!(dir_res.text().await.unwrap().contains("event: Snapshot"));
        // and an unknown universe refuses loud on the tap too
        let res = http
            .get(format!("{base}/u/prod/rooms/known-room/events.stream"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 404);
        let body = res.text().await.unwrap();
        assert!(body.contains("no such universe: 'prod'"), "got: {body}");
    }

    #[tokio::test]
    async fn accept_rule_requires_both_formats() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        for accept in ["application/json", "text/event-stream", "*/*", ""] {
            let http = reqwest::Client::new();
            let res = http
                .post(format!("{base}/mcp"))
                .header("content-type", "application/json")
                .header("accept", accept)
                .body(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#)
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 400, "accept '{accept}' must refuse");
            let body = res.text().await.unwrap();
            assert!(
                body.contains("requires BOTH application/json and text/event-stream"),
                "got: {body}"
            );
        }
    }

    #[tokio::test]
    async fn notifications_answer_202_and_ping_pongs() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let http = reqwest::Client::new();
        let res = http
            .post(format!("{base}/mcp"))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .body(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 202);
        let mut client = Client::new(&base);
        client.initialize("/mcp").await;
        let (status, v) = client.request("/mcp", "ping", json!({})).await;
        assert_eq!(status, 200, "{v}");
        assert!(v.get("result").is_some(), "ping answered: {v}");
    }

    #[tokio::test]
    async fn unknown_session_refuses_404_and_missing_header_400() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let http = reqwest::Client::new();
        let res = http
            .post(format!("{base}/mcp"))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-session-id", "00000000-0000-4000-8000-000000000000")
            .body(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 404, "unknown session");
        let res = http
            .post(format!("{base}/mcp"))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .body(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 400, "missing session header");
        let body = res.text().await.unwrap();
        assert!(body.contains("no Mcp-Session-Id"), "got: {body}");
    }

    #[tokio::test]
    async fn tools_list_advertises_the_four_tools_with_universe_first() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let mut client = Client::new(&base);
        client.initialize("/mcp").await;
        let (status, v) = client.request("/mcp", "tools/list", json!({})).await;
        assert_eq!(status, 200, "{v}");
        let tools = v.pointer("/result/tools").and_then(|t| t.as_array()).cloned().unwrap();
        assert_eq!(tools.len(), 4, "four tools, no fifth: {tools:?}");
        assert_eq!(tools.iter().map(|t| t["name"].as_str().unwrap()).collect::<Vec<_>>(), ["join", "say", "sayTo", "pulse"]);
        for t in &tools {
            let first = t.pointer("/inputSchema/required/0").and_then(|r| r.as_str()).unwrap();
            assert_eq!(first, "universe", "universe is the first required parameter of {}", t["name"]);
        }
    }

    /// The daemon's result object relays VERBATIM — content, isError and
    /// all: a lawful refusal crosses un-laundered, a success crosses whole.
    #[tokio::test]
    async fn daemon_results_relay_verbatim() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let mut client = Client::new(&base);
        client.initialize("/mcp").await;
        let (_, v) = client
            .call("/mcp", "say", json!({"universe": "alpha", "group": "g", "handle": "h", "text": "t"}))
            .await;
        let text = is_error_text(&v);
        assert!(text.starts_with("mock-alpha:"), "the daemon's own content crossed: {text}");
        assert!(v.pointer("/result/isError").is_some());
    }

    /// A daemon that forgot the session (restart, reaper) gets exactly one
    /// re-hello and one retry — the ear's poll law, never a fatal loop.
    #[tokio::test]
    async fn session_loss_re_helloes_once_and_retries() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let mut client = Client::new(&base);
        client.initialize("/mcp").await;
        let (status, v) = client
            .call("/mcp", "pulse", json!({"universe": "alpha", "group": "g"}))
            .await;
        assert_eq!(status, 200, "{v}");
        assert_eq!(*alpha.initializes.lock().unwrap(), 1);

        alpha
            .forget
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let (status, v) = client
            .call("/mcp", "pulse", json!({"universe": "alpha", "group": "g"}))
            .await;
        assert_eq!(status, 200, "the retry landed: {v}");
        assert!(
            !refused(&v),
            "the retried call succeeded: {}",
            is_error_text(&v)
        );
        assert_eq!(
            *alpha.initializes.lock().unwrap(),
            2,
            "exactly one re-hello, then the retry"
        );
    }

    #[tokio::test]
    async fn initialize_instructions_name_the_configured_universes() {
        let alpha = spawn_mock_daemon("alpha").await;
        let beta = spawn_mock_daemon("beta").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base), u("beta", &beta.base)]).await;
        let mut client = Client::new(&base);
        client.initialize("/mcp").await;
        // re-initialize to read the instructions (the first reply was consumed)
        client.session = None;
        let http = reqwest::Client::new();
        let res = http
            .post(format!("{base}/mcp"))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .body(r#"{"jsonrpc":"2.0","id":77,"method":"initialize","params":{}}"#)
            .send()
            .await
            .unwrap();
        let body = res.text().await.unwrap();
        let v: Value = serde_json::from_str(&body).unwrap();
        let instructions = v.pointer("/result/instructions").and_then(|i| i.as_str()).unwrap();
        assert!(instructions.contains("alpha"), "{instructions}");
        assert!(instructions.contains("beta"), "{instructions}");
        assert!(instructions.contains("universe"), "{instructions}");
        assert!(instructions.contains("/u/<universe>/rooms/<group>/events.stream"), "{instructions}");
    }

    #[tokio::test]
    async fn get_on_the_mcp_doors_refuses_405() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let http = reqwest::Client::new();
        for path in ["/mcp", "/u/alpha/mcp"] {
            let res = http.get(format!("{base}{path}")).send().await.unwrap();
            assert_eq!(res.status(), 405, "GET {path}");
        }
    }

    #[tokio::test]
    async fn self_describing_openapi_scalar_health_and_planes_surface() {
        let alpha = spawn_mock_daemon("alpha").await;
        let (base, _) = spawn_gateway(vec![u("alpha", &alpha.base)]).await;
        let http = reqwest::Client::new();

        let h: Value = serde_json::from_str(&http.get(format!("{base}/health")).send().await.unwrap().text().await.unwrap()).unwrap();
        assert_eq!(h["status"], "UP");
        assert_eq!(h["planes"], 1);

        let spec: Value = serde_json::from_str(&http.get(format!("{base}/openapi.json")).send().await.unwrap().text().await.unwrap()).unwrap();
        assert_eq!(spec["openapi"], "3.1.0");
        assert!(spec["paths"]["/planes"]["get"].is_object());
        assert!(spec["paths"]["/rooms"]["get"].is_object());
        assert!(spec["paths"]["/namespace"]["get"].is_object());

        let docs = http.get(format!("{base}/docs")).send().await.unwrap().text().await.unwrap();
        assert!(docs.contains(r#"data-url="openapi.json""#));
        assert!(docs.contains("@scalar/api-reference"));

        let planes: Value = serde_json::from_str(&http.get(format!("{base}/planes")).send().await.unwrap().text().await.unwrap()).unwrap();
        assert_eq!(planes["planes"][0]["plane"], "alpha");
    }

    // ── chaos & hardening tests ────────────────────────────────────────

    /// Spawn a tiny raw HTTP server driven by a custom response function.
    async fn spawn_custom_plane<F, Fut>(handler: F) -> String
    where
        F: Fn(Request<Incoming>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Resp> + Send + 'static,
    {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handler = Arc::new(handler);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { return };
                let h = handler.clone();
                let svc = service_fn(move |req| {
                    let h = h.clone();
                    async move { Ok::<_, Infallible>(h(req).await) }
                });
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        format!("http://127.0.0.1:{port}")
    }

    #[tokio::test]
    async fn partial_plane_outage_on_rooms_and_namespace_stays_bounded_and_honest() {
        let healthy = spawn_custom_plane(|req| async move {
            match req.uri().path() {
                "/rooms" => json_response(StatusCode::OK, &json!([{"group": "commons", "occupantCount": 2}]), None),
                "/namespace" => json_response(StatusCode::OK, &json!({"plane": "healthy", "entries": [{"nick": "alice"}]}), None),
                _ => text_response(StatusCode::NOT_FOUND, "nope"),
            }
        })
        .await;
        let broken = spawn_custom_plane(|_| async move {
            text_response(StatusCode::INTERNAL_SERVER_ERROR, "boom")
        })
        .await;
        let malformed = spawn_custom_plane(|_| async move {
            json_response(StatusCode::OK, &json!({"unexpected": true}), None)
        })
        .await;
        let slow = spawn_custom_plane(|_| async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            json_response(StatusCode::OK, &json!([]), None)
        })
        .await;
        // Bind and immediately drop to get a guaranteed refused port.
        let closed = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let refused_port = closed.local_addr().unwrap().port();
        drop(closed);
        let refused = format!("http://127.0.0.1:{refused_port}");

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut st = GatewayState::new(vec![
            u("healthy", &healthy),
            u("broken", &broken),
            u("malformed", &malformed),
            u("slow", &slow),
            u("refused", &refused),
        ]);
        st.fanout_timeout = Duration::from_millis(250);
        let state = Arc::new(st);
        tokio::spawn(serve(listener, state));
        let base = format!("http://127.0.0.1:{port}");
        let http = reqwest::Client::new();

        let t0 = Instant::now();
        let rooms: Value = serde_json::from_str(
            &http.get(format!("{base}/rooms")).send().await.unwrap().text().await.unwrap(),
        )
        .unwrap();
        assert!(t0.elapsed() < Duration::from_secs(2), "/rooms fan-out must be bounded");
        assert_eq!(rooms["rooms"].as_array().unwrap().len(), 1);
        assert_eq!(rooms["rooms"][0]["plane"], "healthy");
        assert_eq!(rooms["rooms"][0]["group"], "commons");
        for bad in ["broken", "malformed", "slow", "refused"] {
            assert!(rooms["errors"].get(bad).is_some(), "/rooms must report error for '{bad}': {rooms}");
        }

        let t1 = Instant::now();
        let ns: Value = serde_json::from_str(
            &http.get(format!("{base}/namespace")).send().await.unwrap().text().await.unwrap(),
        )
        .unwrap();
        assert!(t1.elapsed() < Duration::from_secs(2), "/namespace fan-out must be bounded");
        assert_eq!(ns["entries"].as_array().unwrap().len(), 1);
        assert_eq!(ns["entries"][0]["plane"], "healthy");
        assert_eq!(ns["entries"][0]["nick"], "alice");
        for bad in ["broken", "malformed", "slow", "refused"] {
            assert!(ns["errors"].get(bad).is_some(), "/namespace must report error for '{bad}': {ns}");
        }
    }

    #[tokio::test]
    async fn slow_universe_handshake_does_not_block_healthy_universe_on_same_session() {
        let fast = spawn_mock_daemon("fast").await;
        let release_slow = Arc::new(tokio::sync::Notify::new());
        let slow_entered = Arc::new(tokio::sync::Notify::new());
        let release_bg = release_slow.clone();
        let entered_bg = slow_entered.clone();
        let slow_base = spawn_custom_plane(move |req| {
            let release = release_bg.clone();
            let entered = entered_bg.clone();
            async move {
                let (_, body) = req.into_parts();
                let bytes = body.collect().await.unwrap().to_bytes();
                let payload: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                let id = payload.get("id").cloned().unwrap_or(json!(1));
                let method = payload.get("method").and_then(|m| m.as_str()).unwrap_or("");
                if method == "initialize" {
                    entered.notify_one();
                    release.notified().await;
                    return json_response(
                        StatusCode::OK,
                        &json!({"jsonrpc": "2.0", "id": id, "result": {"protocolVersion": "2025-06-18", "capabilities": {}}}),
                        Some("slow-conn".into()),
                    );
                }
                if method == "notifications/initialized" {
                    return Response::builder()
                        .status(StatusCode::ACCEPTED)
                        .body(full(Vec::new()))
                        .unwrap();
                }
                json_response(
                    StatusCode::OK,
                    &json!({"jsonrpc": "2.0", "id": id, "result": {"content": [{"type": "text", "text": "slow-ok"}], "isError": false}}),
                    None,
                )
            }
        })
        .await;

        let (base, _) = spawn_gateway(vec![u("fast", &fast.base), u("slow", &slow_base)]).await;
        let mut c1 = Client::new(&base);
        let sid = c1.initialize("/mcp").await;

        // Start a slow call on `slow` universe — it blocks inside `initialize`.
        let base_slow = base.clone();
        let sid_slow = sid.clone();
        let slow_task = tokio::spawn(async move {
            let mut c = Client::new(&base_slow);
            c.session = Some(sid_slow);
            c.call("/mcp", "pulse", json!({"universe": "slow", "group": "g"})).await
        });

        slow_entered.notified().await;

        // While `slow` is blocked in hello(), calling `fast` on the SAME session must NOT block.
        let t0 = Instant::now();
        let (status, v) = tokio::time::timeout(
            Duration::from_secs(2),
            c1.call("/mcp", "pulse", json!({"universe": "fast", "group": "g"})),
        )
        .await
        .expect("healthy universe must not be HOL-blocked by slow universe");
        assert_eq!(status, 200);
        assert!(!refused(&v));
        assert!(t0.elapsed() < Duration::from_secs(1));

        release_slow.notify_one();
        let (slow_status, slow_v) = slow_task.await.unwrap();
        assert_eq!(slow_status, 200);
        assert!(!refused(&slow_v));
    }

    #[tokio::test]
    async fn concurrent_cold_session_hydration_shares_one_session_and_replays_seats() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let alpha = spawn_mock_daemon("alpha").await;

        // Tiny inline mock Redis holding one pre-existing session hash with one saved seat.
        let redis_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let redis_port = redis_listener.local_addr().unwrap().port();
        let saved_seat = json!({
            "universe": "alpha",
            "group": "commons",
            "handle": "hydrated-bot",
            "arguments": {"group": "commons", "handle": "hydrated-bot"}
        })
        .to_string();
        let redis_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = redis_listener.accept().await else { return };
                let seat = saved_seat.clone();
                tokio::spawn(async move {
                    let mut r = BufReader::new(stream);
                    loop {
                        let mut line = String::new();
                        if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        let Some(n) = line.trim().strip_prefix('*').and_then(|s| s.parse::<usize>().ok()) else {
                            break;
                        };
                        let mut args = Vec::with_capacity(n);
                        for _ in 0..n {
                            line.clear();
                            if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                                return;
                            }
                            let len: usize = line.trim().strip_prefix('$').unwrap().parse().unwrap();
                            let mut buf = vec![0u8; len];
                            r.read_exact(&mut buf).await.unwrap();
                            let mut crlf = [0u8; 2];
                            r.read_exact(&mut crlf).await.unwrap();
                            args.push(String::from_utf8_lossy(&buf).into_owned());
                        }
                        let cmd = args[0].to_ascii_uppercase();
                        let reply = match cmd.as_str() {
                            "HGETALL" if args[1] == format!("{}cold-sid", crate::redis_dir::SESSION_PREFIX) => {
                                // Small delay to maximize overlap between concurrent cold callers.
                                tokio::time::sleep(Duration::from_millis(25)).await;
                                let field = r#"["alpha","commons","hydrated-bot"]"#;
                                format!(
                                    "*4\r\n$8\r\n__meta__\r\n$2\r\n{{}}\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                                    field.len(),
                                    field,
                                    seat.len(),
                                    seat
                                )
                            }
                            "EXPIRE" => ":1\r\n".to_string(),
                            "PING" => "+PONG\r\n".to_string(),
                            _ => "*0\r\n".to_string(),
                        };
                        if r.get_mut().write_all(reply.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let redis_dir = Arc::new(RedisDir::parse(&format!("redis://127.0.0.1:{redis_port}")).unwrap());
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(GatewayState::with_redis(vec![u("alpha", &alpha.base)], Some(redis_dir)));
        tokio::spawn(serve(listener, state.clone()));
        let base = format!("http://127.0.0.1:{port}");

        // 8 concurrent cold requests on the SAME cold session id.
        let futs = (0..8).map(|i| {
            let base = base.clone();
            async move {
                let mut c = Client::new(&base);
                c.session = Some("cold-sid".into());
                c.call(
                    "/mcp",
                    "say",
                    json!({"universe": "alpha", "group": "commons", "handle": "hydrated-bot", "text": format!("msg-{i}")}),
                )
                .await
            }
        });
        let results = join_all(futs).await;
        for (status, v) in results {
            assert_eq!(status, 200);
            assert!(!refused(&v), "cold hydrated say refused: {v}");
        }
        assert_eq!(state.sessions.lock().await.len(), 1, "exactly one SessionConns cached");
        assert_eq!(
            *alpha.initializes.lock().unwrap(),
            1,
            "concurrent cold hydration must mint ONLY ONE upstream daemon session"
        );
        assert_eq!(alpha.calls_named("join").len(), 1, "saved seat replayed exactly once");
        assert_eq!(alpha.calls_named("say").len(), 8);
        redis_task.abort();
    }

    #[tokio::test]
    async fn plane_base_update_reopens_client_against_new_daemon() {
        let v1 = spawn_mock_daemon("v1").await;
        let v2 = spawn_mock_daemon("v2").await;
        let (base, state) = spawn_gateway(vec![u("alpha", &v1.base)]).await;

        let mut client = Client::new(&base);
        client.initialize("/mcp").await;
        let (status, res1) = client
            .call("/mcp", "pulse", json!({"universe": "alpha", "group": "g"}))
            .await;
        assert_eq!(status, 200);
        assert!(is_error_text(&res1).starts_with("mock-v1:"));

        // Update plane base URL (simulating failover / Redis heartbeat update).
        {
            let mut planes = state.planes.write().unwrap();
            planes.get_mut("alpha").unwrap().base = v2.base.clone();
        }

        let (status, res2) = client
            .call("/mcp", "pulse", json!({"universe": "alpha", "group": "g"}))
            .await;
        assert_eq!(status, 200);
        assert!(
            is_error_text(&res2).starts_with("mock-v2:"),
            "after plane URL change, calls must route to v2, got: {res2}"
        );
        // Wait briefly for the spawned close of the old v1 client.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(v1.deletes.lock().unwrap().len(), 1, "old v1 session closed on failover");
    }

    #[tokio::test]
    async fn idle_reaper_and_lru_cap_evict_sessions_and_close_upstreams() {
        let alpha = spawn_mock_daemon("alpha").await;
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut st = GatewayState::new(vec![u("alpha", &alpha.base)]);
        st.max_sessions = 2;
        st.session_idle_ttl = Duration::from_millis(30);
        let state = Arc::new(st);
        tokio::spawn(serve(listener, state.clone()));
        let base = format!("http://127.0.0.1:{port}");

        let mut c1 = Client::new(&base);
        c1.initialize("/mcp").await;
        c1.call("/mcp", "pulse", json!({"universe": "alpha", "group": "g"})).await;
        tokio::time::sleep(Duration::from_millis(5)).await;

        let mut c2 = Client::new(&base);
        c2.initialize("/mcp").await;
        c2.call("/mcp", "pulse", json!({"universe": "alpha", "group": "g"})).await;
        tokio::time::sleep(Duration::from_millis(5)).await;

        // Third session exceeds max_sessions=2 -> evicts c1 (LRU) and closes its upstream.
        let mut c3 = Client::new(&base);
        c3.initialize("/mcp").await;
        c3.call("/mcp", "pulse", json!({"universe": "alpha", "group": "g"})).await;

        assert_eq!(state.sessions.lock().await.len(), 2, "sessions map bounded to max_sessions");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(alpha.deletes.lock().unwrap().len(), 1, "LRU-evicted session closed upstream");

        // Remaining 2 sessions go idle past 30ms TTL -> reaper evicts and closes both.
        let reaped = state.reap_idle_sessions().await;
        assert_eq!(reaped, 2);
        assert_eq!(state.sessions.lock().await.len(), 0);
        assert_eq!(alpha.deletes.lock().unwrap().len(), 3, "all 3 upstream sessions released");
    }

    #[tokio::test]
    async fn sse_proxy_sets_no_buffering_cleans_up_on_disconnect_and_times_out_hung_headers() {
        use std::sync::atomic::AtomicUsize;

        struct DropCounter(Arc<AtomicUsize>);
        impl Drop for DropCounter {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let upstream_drops = Arc::new(AtomicUsize::new(0));
        let drops_bg = upstream_drops.clone();
        let streaming_base = spawn_custom_plane(move |_| {
            let drops = drops_bg.clone();
            async move {
                let guard = DropCounter(drops);
                let s = futures_util::stream::unfold(guard, |g| async move {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Some((Ok::<_, BoxErr>(Frame::data(Bytes::from_static(b":hb\n\n"))), g))
                });
                Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "text/event-stream")
                    .body(http_body_util::BodyExt::boxed(StreamBody::new(s)))
                    .unwrap()
            }
        })
        .await;

        // Hung upstream: accepts TCP, never sends HTTP response headers.
        let hung_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let hung_port = hung_listener.local_addr().unwrap().port();
        let hung_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = hung_listener.accept().await {
                held.push(s);
            }
        });
        let hung_base = format!("http://127.0.0.1:{hung_port}");

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut st = GatewayState::new(vec![u("live", &streaming_base), u("hung", &hung_base)]);
        st.sse_header_timeout = Duration::from_millis(200);
        let state = Arc::new(st);
        tokio::spawn(serve(listener, state));
        let base = format!("http://127.0.0.1:{port}");
        let http = reqwest::Client::new();

        // 1. Live SSE stream carries x-accel-buffering: no and cleans up upstream on client drop.
        let mut res = http
            .get(format!("{base}/u/live/rooms/commons/events.stream"))
            .header("accept", "text/event-stream")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
        assert_eq!(res.headers().get("x-accel-buffering").unwrap(), "no");
        let first = res.chunk().await.unwrap().expect("first heartbeat");
        assert_eq!(first.as_ref(), b":hb\n\n");
        drop(res);

        let deadline = Instant::now() + Duration::from_secs(2);
        while upstream_drops.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            upstream_drops.load(Ordering::SeqCst) >= 1,
            "dropping downstream SSE client must retire upstream stream task"
        );

        // 2. Hung upstream headers time out cleanly with 504 Gateway Timeout.
        let t0 = Instant::now();
        let res = http
            .get(format!("{base}/u/hung/rooms/commons/events.stream"))
            .header("accept", "text/event-stream")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 504);
        assert!(t0.elapsed() < Duration::from_secs(2));
        hung_task.abort();
    }

    #[tokio::test]
    async fn http_proxy_mid_body_reset_returns_502_not_empty_200_and_health_reports_redis_state() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // Raw TCP server that sends 200 OK with Content-Length: 100 then abruptly closes after 7 bytes.
        let reset_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let reset_port = reset_listener.local_addr().unwrap().port();
        let reset_task = tokio::spawn(async move {
            if let Ok((mut s, _)) = reset_listener.accept().await {
                let mut req_buf = [0u8; 512];
                let _ = s.read(&mut req_buf).await;
                let _ = s
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\npartial")
                    .await;
                // drop socket abruptly mid-body
            }
        });

        // Raw mock Redis that answers one sync then dies to verify /health degradation.
        let redis_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let redis_port = redis_listener.local_addr().unwrap().port();
        let redis_task = tokio::spawn(async move {
            use tokio::io::AsyncBufReadExt;
            if let Ok((stream, _)) = redis_listener.accept().await {
                let mut r = tokio::io::BufReader::new(stream);
                // Answer HGETALL + SCAN for one successful sync, then exit and stop listening.
                for reply in ["*0\r\n", "*2\r\n$1\r\n0\r\n*0\r\n"] {
                    let mut line = String::new();
                    if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let n: usize = line.trim().strip_prefix('*').unwrap().parse().unwrap();
                    for _ in 0..n {
                        line.clear();
                        r.read_line(&mut line).await.unwrap();
                        let len: usize = line.trim().strip_prefix('$').unwrap().parse().unwrap();
                        let mut b = vec![0u8; len + 2];
                        r.read_exact(&mut b).await.unwrap();
                    }
                    r.get_mut().write_all(reply.as_bytes()).await.unwrap();
                }
            }
            drop(redis_listener);
        });

        let redis_dir = Arc::new(RedisDir::parse(&format!("redis://127.0.0.1:{redis_port}")).unwrap());
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(GatewayState::with_redis(
            vec![u("reset", &format!("http://127.0.0.1:{reset_port}"))],
            Some(redis_dir),
        ));
        state.sync_from_redis().await.unwrap();
        tokio::spawn(serve(listener, state.clone()));
        let base = format!("http://127.0.0.1:{port}");
        let http = reqwest::Client::new();

        // 1. Mid-body upstream reset must return 502, never a silent empty 200.
        let res = http.get(format!("{base}/u/reset/rooms")).send().await.unwrap();
        assert_eq!(res.status(), 502, "mid-body reset must fail loud with 502");

        // 2. /health reports healthy + lastSyncAt after successful Redis sync.
        let h1: Value = serde_json::from_str(
            &http.get(format!("{base}/health")).send().await.unwrap().text().await.unwrap(),
        )
        .unwrap();
        assert_eq!(h1["status"], "UP");
        assert_eq!(h1["redis"], true);
        assert_eq!(h1["redisHealthy"], true);
        assert!(h1["lastSyncAt"].as_str().unwrap().ends_with('Z'));

        // 3. After Redis stops accepting connections and sync fails, /health reports DEGRADED.
        redis_task.await.unwrap();
        assert!(state.sync_from_redis().await.is_err());
        let h2: Value = serde_json::from_str(
            &http.get(format!("{base}/health")).send().await.unwrap().text().await.unwrap(),
        )
        .unwrap();
        assert_eq!(h2["status"], "DEGRADED");
        assert_eq!(h2["redisHealthy"], false);

        reset_task.abort();
    }
}
