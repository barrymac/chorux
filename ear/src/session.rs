//! session.rs — the claim, carried by the ear (docs/14).
//!
//! The ear opens ONE upstream MCP connection per session per universe and
//! holds that connection's `Mcp-Session-Id` beside the seat record. A
//! session's handle-bearing calls ride the connection that holds its claim,
//! so say-as-held is true per session rather than per harness process, a
//! harness restart drops nothing (the claim never lived on the harness's
//! connection), and release is deterministic (L19: closing that one
//! connection releases the session's seats in every room of that universe).
//!
//! The mouth reads the tool name and the `handle` argument only — syntax,
//! never `text` (L2). This module is the decision half of that: which session
//! a call belongs to, whether a harness stands behind it, and which
//! connection carries it.
//!
//! Registration is never invented here. A seat is recorded only for a `join`
//! the session ITSELF sent through the mouth, and only once a harness attests
//! that the session exists — docs/14: *a seat without a session behind it is
//! a ghost*, and *the ear never seats on anyone's behalf*.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, Notify};

use crate::adapters::HarnessAdapter;
use crate::seats::{Registry, Reconcile, SeatName, SeatRef, Step, Transition};

/// Bound on every `adapter.attest()` / `adapter.session_exists()` RPC called
/// from `Claims` (matches `liveness::CONSULT_TIMEOUT`).
const ATTEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Short-TTL positive attestation cache window (2–5s) eliminating per-message
/// full-host attestation storms under large swarms.
const ATTEST_CACHE_TTL: Duration = Duration::from_secs(3);

/// Minimum interval between successful multi-room `reseat_session` executions
/// for the same `(upstream, session)` so simultaneous SSE drops across rooms
/// R1..RN collapse into ONE upstream session reopen + multi-room re-join.
const RESEAT_DEBOUNCE_MS: u64 = 2_000;

/// Maximum entries retained in positive/negative caches before pruning expired
/// entries.
const CACHE_PRUNE_THRESHOLD: usize = 512;

/// Wall-clock milliseconds — the same unit `seats.rs` decays in. A clock
/// before the epoch is reported as 0 rather than panicking: the ear must not
/// die over a clock, and 0 is a loud silence, not a plausible time.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The bounded retirement window (docs/14: *the seat's retirement*).
///
/// A seat whose liveness probes fail is a dead elder — an EXPECTED, quiet skip
/// while the window stands. But a TOTALLY deleted session fails every probe
/// forever, so the quiet window alone re-arms eternally and concludes nothing.
/// Two numbers make it a conclusion: the failures must be CONSECUTIVE (any
/// landed probe clears them) and span at least `span`. Both are the caller's
/// — stated at start like every other ear policy, never buried here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retirement {
    pub failures: usize,
    pub span: Duration,
}

impl Retirement {
    /// Refuses loud: fewer than two failures cannot span anything, and a zero
    /// span would retire on the first retry inside one quiet window.
    pub fn new(failures: usize, span: Duration) -> Result<Self, String> {
        if failures < 2 {
            return Err(format!(
                "retirement window: {failures} failed probe(s) cannot accumulate — want at least 2"
            ));
        }
        if span.is_zero() {
            return Err(
                "retirement window: a zero span retires on retries inside one quiet window — want a real duration"
                    .into(),
            );
        }
        Ok(Retirement { failures, span })
    }
}

/// One failed probe as the ear observed it: when it happened, and the
/// adapter's verdict VERBATIM — an HTTP status, a refused connection, a
/// timeout. The ear records the adapter's own words and never parses them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeFailure {
    pub at_ms: u64,
    pub verdict: String,
}

/// The closure evidence a retirement carries: which probes, when, and what
/// each inject answered. This is what the ear's state dir keeps, beside the
/// watermarks, so the terminal state is auditable and never silent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetirementEvidence {
    pub session: String,
    pub window: Retirement,
    pub probes: Vec<ProbeFailure>,
}

impl RetirementEvidence {
    /// The window the failures actually spanned (first to last probe).
    pub fn spanned_ms(&self) -> u64 {
        let first = self.probes.first().map(|p| p.at_ms).unwrap_or(0);
        let last = self.probes.last().map(|p| p.at_ms).unwrap_or(0);
        last.saturating_sub(first)
    }
}

/// What the ear knows about one probed session: its quiet window and the
/// consecutive failures since the last landing.
struct ProbeState {
    quiet_until_ms: u64,
    failures: Vec<ProbeFailure>,
}

/// The storm guard for claim-less elders (docs/09, docs/14) and the bounded
/// window that turns a guard into a conclusion.
///
/// A bare-nick wake is still ATTEMPTED at an elder — the inject IS the
/// liveness probe — so a dead elder would otherwise cost one failed inject per
/// room line that names it. One failed probe quiets that session for
/// `backoff`; a landed probe (the session is alive, its turn starts, its
/// harness re-claims as its own reflex) clears the entry at once. Keyed per
/// session, not per seat: the inject is one call to one session, however many
/// rooms that session stands in.
///
/// Failures accumulate. When `retirement` is met — consecutive failures
/// spanning the window — the entry is CONSUMED and the evidence returned: the
/// session is totally gone and the caller retires its seats. A returning
/// session starts from zero, exactly like a session never seen.
pub struct ElderProbes {
    backoff_ms: u64,
    retirement: Retirement,
    state: Mutex<HashMap<String, ProbeState>>,
}

impl ElderProbes {
    pub fn new(backoff: Duration, retirement: Retirement) -> Self {
        ElderProbes {
            backoff_ms: backoff.as_millis() as u64,
            retirement,
            state: Mutex::new(HashMap::new()),
        }
    }

    /// The window a failed probe buys its session (stated at start, like every
    /// other ear policy).
    pub fn backoff(&self) -> Duration {
        Duration::from_millis(self.backoff_ms)
    }

    /// May this session be probed at `now_ms`? False while a failed probe's
    /// window is still open. A session never probed is always probeable.
    pub fn may_probe(&self, session: &str, now_ms: u64) -> bool {
        let state = self.state.lock().expect("elder probes poison");
        state
            .get(session)
            .is_none_or(|s| now_ms >= s.quiet_until_ms)
    }

    /// The inject failed: no session answers behind this id. Quiet it for the
    /// window so the next lines cost nothing, and — only when `counts` — record
    /// the failure. Returns the closure evidence exactly once, when the bounded
    /// window is met; the caller then retires the seat. `None` on every earlier
    /// failure, and always when the refusal is not an answer (`counts = false`:
    /// an adapter that cannot prove liveness has told us nothing about death).
    pub fn probe_failed(
        &self,
        session: &str,
        now_ms: u64,
        verdict: &str,
        counts: bool,
    ) -> Option<RetirementEvidence> {
        let mut state = self.state.lock().expect("elder probes poison");
        let entry = state.entry(session.to_string()).or_insert_with(|| ProbeState {
            quiet_until_ms: 0,
            failures: Vec::new(),
        });
        entry.quiet_until_ms = now_ms.saturating_add(self.backoff_ms);
        if !counts {
            return None;
        }
        entry.failures.push(ProbeFailure {
            at_ms: now_ms,
            verdict: verdict.to_string(),
        });
        let first = entry.failures.first().map(|f| f.at_ms).unwrap_or(now_ms);
        let spanned = now_ms.saturating_sub(first);
        if entry.failures.len() >= self.retirement.failures
            && spanned >= self.retirement.span.as_millis() as u64
        {
            let probes = std::mem::take(&mut entry.failures);
            state.remove(session);
            return Some(RetirementEvidence {
                session: session.to_string(),
                window: self.retirement,
                probes,
            });
        }
        None
    }

    /// The inject landed: the session is alive. Its harness re-claims on the
    /// turn this wake starts, so the claim gate takes over — and the failures
    /// since the last landing are cleared (they were not consecutive).
    pub fn probe_landed(&self, session: &str) {
        self.state
            .lock()
            .expect("elder probes poison")
            .remove(session);
    }
}

/// One upstream MCP connection held for one session in one universe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionConn {
    /// the universe, as the mouth names it: its upstream base URL
    pub upstream: String,
    /// the harness session id this connection carries — the claim's owner
    pub session: String,
    /// the room's name for this connection (`Mcp-Session-Id`)
    pub mcp_session_id: String,
    pub opened_at_ms: u64,
}

/// What a harness answered when asked for its live sessions. `Err` is kept
/// verbatim: "I cannot attest" and "I have no such session" are different
/// facts and the caller must be able to tell them apart.
#[derive(Debug)]
pub enum Attestation {
    Attested(String),
    NoHarness,
    NoneCanAttest(Vec<String>),
}

/// The claim machinery: the seat registry, the held connections, and the
/// host's harnesses (the only things that may testify for a session).
/// A dormant elder (or claim-less idle) session remembered on this host in
/// central Redis `/namespace`, kept out of live room occupant lists so hundreds
/// of PVC elders never bloat rooms or open extra SSE taps, yet remain wakeable
/// on a single explicit `@nick` mention from any tapped room.
#[derive(Debug, Clone)]
pub struct LocalElder {
    pub nick: String,
    pub session: String,
    pub harness: String,
}

pub struct Claims {
    registry: Mutex<Registry>,
    conns: Mutex<HashMap<(String, String), SessionConn>>,
    /// Per-`(upstream, session)` single-flight async locks serializing
    /// `conn_for`/`open`/`evict`/`reassert`/`reopen_and_reassert`/`reseat_session`/`close`.
    conn_locks: Mutex<HashMap<(String, String), Arc<AsyncMutex<()>>>>,
    /// Per-`(upstream, session)` timestamp of last successful `reseat_session`
    /// for multi-room storm debouncing.
    last_reseat_ms: Mutex<HashMap<(String, String), u64>>,
    /// Positive attestation cache: `session_id -> (attested_at, adapter_describe)`.
    attest_cache: Mutex<HashMap<String, (Instant, String)>>,
    /// Single-flight gate for full-host `attest()` refreshes so concurrent
    /// calls share one adapter sweep instead of fanning out O(N) RPCs.
    attest_lock: AsyncMutex<()>,
    /// Positive cache TTL (default 3s).
    attest_cache_ttl: Duration,
    /// Wakes `run_exchange_taps` immediately when seats are added/hydrated/removed
    /// (eliminates the 60s `SWEEP_EVERY` blind window on new joins and boot hydration).
    taps_notify: Arc<Notify>,
    adapters: Vec<Arc<dyn HarnessAdapter>>,
    client: reqwest::Client,
    /// The (universe, session) pairs this daemon run has already attempted
    /// to re-seat at boot — the re-seat is idempotent per run.
    resealed: Mutex<HashSet<(String, String)>>,
    /// The pairs whose "waiting for its harness" receipt has been emitted —
    /// once per run, never once per pass.
    waited: Mutex<HashSet<(String, String)>>,
    /// Local-host dormant elders indexed by `(universe, nick_lowercase)`.
    elders: Mutex<HashMap<(String, String), LocalElder>>,
    /// Negative cache `(universe, token_lowercase) -> checked_at_ms` so repeated
    /// mentions of remote/non-existent nicks do not hammer `/namespace/{nick}`.
    elder_misses: Mutex<HashMap<(String, String), u64>>,
    /// Per-universe home-room/handle overrides from `--universe port=url|room|handle`.
    home_routes: Mutex<HashMap<String, (String, String)>>,
}

impl std::fmt::Debug for Claims {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Claims")
            .field("adapters", &self.adapters.len())
            .finish_non_exhaustive()
    }
}

pub struct ReseatOutcome {
    pub lines: Vec<String>,
    pub all_ok: bool,
}

impl Claims {
    pub fn new(
        registry: Registry,
        adapters: Vec<Arc<dyn HarnessAdapter>>,
        client: reqwest::Client,
    ) -> Claims {
        Claims {
            registry: Mutex::new(registry),
            conns: Mutex::new(HashMap::new()),
            conn_locks: Mutex::new(HashMap::new()),
            last_reseat_ms: Mutex::new(HashMap::new()),
            attest_cache: Mutex::new(HashMap::new()),
            attest_lock: AsyncMutex::new(()),
            attest_cache_ttl: ATTEST_CACHE_TTL,
            taps_notify: Arc::new(Notify::new()),
            adapters,
            client,
            resealed: Mutex::new(HashSet::new()),
            waited: Mutex::new(HashSet::new()),
            elders: Mutex::new(HashMap::new()),
            elder_misses: Mutex::new(HashMap::new()),
            home_routes: Mutex::new(HashMap::new()),
        }
    }

    pub fn taps_notify(&self) -> Arc<Notify> {
        self.taps_notify.clone()
    }

    #[cfg(test)]
    pub fn invalidate_attest_cache(&self) {
        self.attest_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    fn session_lock(&self, upstream: &str, session: &str) -> Arc<AsyncMutex<()>> {
        let key = (upstream.to_string(), session.to_string());
        let mut locks = self.conn_locks.lock().unwrap_or_else(|e| e.into_inner());
        locks
            .entry(key)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    fn evict_elder_for_session(&self, upstream: Option<&str>, session: &str) {
        let mut elders = self.elders.lock().unwrap_or_else(|e| e.into_inner());
        elders.retain(|(u, _), e| {
            if let Some(target_u) = upstream {
                !(u == target_u && e.session == session)
            } else {
                e.session != session
            }
        });
    }

    async fn delete_mcp_session(&self, upstream: &str, mcp_session_id: &str, context: &str) {
        match self
            .client
            .delete(format!("{upstream}/mcp"))
            .header("mcp-session-id", mcp_session_id)
            .send()
            .await
        {
            Ok(r) if r.status().is_success() || r.status().as_u16() == 404 => {}
            Ok(r) => eprintln!(
                "chorux-ear: {context}: DELETE /mcp on {upstream} answered HTTP {}",
                r.status().as_u16()
            ),
            Err(e) => eprintln!(
                "chorux-ear: {context}: DELETE /mcp on {upstream} unreachable ({e})"
            ),
        }
    }

    /// Graceful shutdown helper: best-effort `DELETE /mcp` on every held
    /// `SessionConn` concurrently under a bounded timeout so seats release
    /// cleanly on `SIGTERM` instead of lingering until server reap.
    pub async fn close_all_conns(&self, timeout: Duration) {
        let drained: Vec<SessionConn> = {
            let mut map = self.conns.lock().unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, v)| v).collect()
        };
        if drained.is_empty() {
            return;
        }
        let count = drained.len();
        let futs = drained.into_iter().map(|conn| async move {
            self.delete_mcp_session(
                &conn.upstream,
                &conn.mcp_session_id,
                &format!("shutdown close '{}'", conn.session),
            )
            .await;
        });
        let _ = tokio::time::timeout(timeout, futures_util::future::join_all(futs)).await;
        eprintln!("chorux-ear: shutdown closed {count} upstream MCP claim connection(s)");
    }

    /// Register an explicit per-universe `(home_room, home_handle)` route parsed
    /// from `--universe <port>=<url>|<room>|<handle>` or `--home-seat <url>|<room>|<handle>`.
    /// Overrides global `CHORUX_HOME_ROOM` / `CHORUX_HANDLE` for that universe so one ear daemon
    /// can hold distinct handles across multiple planes.
    pub fn register_home_route(&self, universe: &str, room: String, handle: String) {
        self.home_routes
            .lock()
            .expect("home_routes poison")
            .insert(universe.trim_end_matches('/').to_string(), (room, handle));
    }

    pub fn has_home_routes(&self) -> bool {
        !self.home_routes.lock().expect("home_routes poison").is_empty()
    }

    /// Concrete universes to hydrate, reconcile, and auto-seat for a given mouth
    /// `upstream`. When `upstream` is a multi-universe gateway root with explicit
    /// `/u/<name>` home routes registered via `--home-seat`, return those concrete
    /// plane URLs (sorted) instead of polling `/namespace` on the gateway root.
    /// Otherwise return `[upstream]` unchanged.
    pub fn reconcile_universes_for(&self, upstream: &str) -> Vec<String> {
        let base = upstream.trim_end_matches('/');
        let prefix = format!("{base}/u/");
        let mut routed: Vec<String> = self
            .home_routes
            .lock()
            .expect("home_routes poison")
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        if routed.is_empty() {
            vec![base.to_string()]
        } else {
            routed.sort();
            routed
        }
    }

    #[allow(dead_code)] // tests read the registry directly; release closes over it
    pub fn registry(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().expect("registry poison")
    }

    /// The harness that attests this session, asked of every harness on the
    /// host. The answer is the attesting ADAPTER'S OWN IDENTITY (`describe()`
    /// — unique per instance: a socket path, a serve base, a fifo path), never
    /// its kind: two adapters of one kind (two sockets, two serves) each keep
    /// their own seats, and a seat's wake is routed to exactly the adapter
    /// that attested it — never "the first adapter of the kind" (card
    /// 8e2f5a67, the one-injector-wins class). `NoHarness` is the loud verdict
    /// docs/14 wants (a session with no harness behind it cannot be seated
    /// through an ear); `NoneCanAttest` names the harnesses that refused to
    /// answer, because "the host cannot attest at all" is a different fault
    /// from "that session is not mine".
    pub async fn attesting_harness(&self, session: &str) -> Attestation {
        // Fast path: serve from the short-TTL positive cache so high-rate
        // `say`/`sayTo` calls never trigger per-message attestation storms.
        if !self.attest_cache_ttl.is_zero() {
            let now = Instant::now();
            if let Some((attested_at, desc)) = self
                .attest_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(session)
                .cloned()
            {
                if now.saturating_duration_since(attested_at) < self.attest_cache_ttl {
                    return Attestation::Attested(desc);
                }
            }
        }
        // Single-flight refresh: concurrent misses share one adapter sweep.
        let _refresh_guard = self.attest_lock.lock().await;
        if !self.attest_cache_ttl.is_zero() {
            let now = Instant::now();
            if let Some((attested_at, desc)) = self
                .attest_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(session)
                .cloned()
            {
                if now.saturating_duration_since(attested_at) < self.attest_cache_ttl {
                    return Attestation::Attested(desc);
                }
            }
        }
        let t0 = Instant::now();
        let mut errors = Vec::new();
        let mut attested_desc: Option<String> = None;
        for adapter in &self.adapters {
            let desc = adapter.describe();
            match tokio::time::timeout(ATTEST_TIMEOUT, adapter.attest()).await {
                Ok(Ok(live)) => {
                    let now = Instant::now();
                    {
                        let mut cache = self.attest_cache.lock().unwrap_or_else(|e| e.into_inner());
                        if cache.len() > CACHE_PRUNE_THRESHOLD {
                            let ttl = self.attest_cache_ttl;
                            cache.retain(|_, (ts, _)| now.saturating_duration_since(*ts) < ttl);
                        }
                        for s in &live {
                            if !s.id.is_empty() {
                                cache.insert(s.id.clone(), (now, desc.clone()));
                            }
                        }
                    }
                    if live.iter().any(|s| s.id == session) {
                        log_connect(&desc, "harness", "ok", t0.elapsed().as_millis(), &format!("attest:{session}"));
                        attested_desc = Some(desc);
                        break;
                    }
                    // Bounded session lists (e.g. OpenCode v2 /api/session pagination)
                    // can omit older live sessions on busy pods. Check O(1) directly
                    // before declaring NoHarness.
                    match tokio::time::timeout(ATTEST_TIMEOUT, adapter.session_exists(session)).await {
                        Ok(Some(Ok(true))) => {
                            let now = Instant::now();
                            self.attest_cache
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .insert(session.to_string(), (now, desc.clone()));
                            log_connect(
                                &desc,
                                "harness",
                                "ok",
                                t0.elapsed().as_millis(),
                                &format!("session_exists:{session}"),
                            );
                            attested_desc = Some(desc);
                            break;
                        }
                        Ok(Some(Ok(false))) | Ok(None) => {}
                        Ok(Some(Err(e))) => {
                            log_connect(
                                &desc,
                                "harness",
                                "fail",
                                t0.elapsed().as_millis(),
                                &format!("session_exists:{e}"),
                            );
                            errors.push(format!("{}: session_exists: {e}", adapter.kind()));
                        }
                        Err(_) => {
                            let msg = format!(
                                "session_exists timed out after {}s",
                                ATTEST_TIMEOUT.as_secs()
                            );
                            log_connect(&desc, "harness", "fail", t0.elapsed().as_millis(), &msg);
                            errors.push(format!("{}: {msg}", adapter.kind()));
                        }
                    }
                }
                Ok(Err(e)) => {
                    log_connect(&desc, "harness", "fail", t0.elapsed().as_millis(), &format!("attest:{e}"));
                    errors.push(format!("{}: {e}", adapter.kind()));
                }
                Err(_) => {
                    let msg = format!("attest timed out after {}s", ATTEST_TIMEOUT.as_secs());
                    log_connect(&desc, "harness", "fail", t0.elapsed().as_millis(), &msg);
                    errors.push(format!("{}: {msg}", adapter.kind()));
                }
            }
        }
        if let Some(desc) = attested_desc {
            return Attestation::Attested(desc);
        }
        if !errors.is_empty() {
            Attestation::NoneCanAttest(errors)
        } else {
            Attestation::NoHarness
        }
    }

    /// Single-flight eviction guarded by double-checking the failed `Mcp-Session-Id`:
    /// if a sibling task already replaced the cached connection with a newer SID,
    /// returns `false` and leaves the fresh connection intact.
    pub async fn evict_conn_if(
        &self,
        upstream: &str,
        session: &str,
        failed_sid: &str,
    ) -> bool {
        let lock = self.session_lock(upstream, session);
        let _guard = lock.lock().await;
        let key = (upstream.to_string(), session.to_string());
        let removed = {
            let mut map = self.conns.lock().unwrap_or_else(|e| e.into_inner());
            match map.get(&key) {
                Some(held) if held.mcp_session_id == failed_sid => map.remove(&key),
                _ => None,
            }
        };
        if let Some(old) = removed {
            self.delete_mcp_session(
                upstream,
                &old.mcp_session_id,
                &format!("evict stale claim '{session}'"),
            )
            .await;
            true
        } else {
            false
        }
    }

    /// Re-open a fresh upstream connection for `(upstream, session)` and
    /// re-assert every non-retired seat that session currently holds in
    /// `upstream` (active, idle, or elder). Serialized per `(upstream, session)`:
    /// if `failed_sid` is provided and a sibling task already replaced the
    /// cached connection with a newer SID, reuses that fresh connection without
    /// churning another upstream session.
    pub async fn reopen_and_reassert(
        &self,
        upstream: &str,
        session: &str,
        failed_sid: Option<&str>,
        now_ms: u64,
    ) -> Result<(SessionConn, Vec<String>), String> {
        let lock = self.session_lock(upstream, session);
        let _guard = lock.lock().await;
        let key = (upstream.to_string(), session.to_string());
        if let Some(bad_sid) = failed_sid {
            if let Some(held) = self.conns.lock().unwrap_or_else(|e| e.into_inner()).get(&key).cloned() {
                if held.mcp_session_id != bad_sid {
                    return Ok((held, Vec::new()));
                }
            }
        }
        let seated: Vec<(String, String, String)> = {
            let reg = self.registry.lock().expect("registry poison");
            reg.seats_for(session)
                .into_iter()
                .filter(|s| s.universe == upstream)
                .map(|s| (s.room.clone(), s.wire_handle(), s.harness.clone()))
                .collect()
        };
        let old = self
            .conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        if let Some(old_conn) = old {
            self.delete_mcp_session(
                upstream,
                &old_conn.mcp_session_id,
                &format!("reopen claim '{session}'"),
            )
            .await;
        }
        let conn = self.open_unlocked(upstream, session).await?;
        self.conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, conn.clone());
        let mut reasserted = Vec::new();
        for (room, wire_handle, harness) in &seated {
            let body = join_body_with_harness(room, wire_handle, session, Some(harness));
            match self
                .client
                .post(format!("{upstream}/mcp"))
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("mcp-session-id", &conn.mcp_session_id)
                .body(body)
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    let text = resp.text().await.unwrap_or_default();
                    if let Some(err) = mcp_join_error(&text) {
                        eprintln!(
                            "chorux-ear: mouth heal: reassert '{wire_handle}' in '{room}' on {upstream} returned tool error: {err}"
                        );
                    } else {
                        reasserted.push(room.clone());
                    }
                }
                Ok(resp) => eprintln!(
                    "chorux-ear: mouth heal: reassert '{wire_handle}' in '{room}' on {upstream} returned HTTP {}",
                    resp.status().as_u16()
                ),
                Err(e) => eprintln!(
                    "chorux-ear: mouth heal: reassert '{wire_handle}' in '{room}' on {upstream} failed: {e}"
                ),
            }
        }
        let _ = self.life(session, now_ms);
        self.evict_elder_for_session(Some(upstream), session);
        Ok((conn, reasserted))
    }

    /// The connection that holds this session's claim in this universe: the
    /// one already held, or a fresh one (`initialize`, then the room's
    /// `Mcp-Session-Id` kept verbatim). Serialized per `(upstream, session)`
    /// so concurrent callers share ONE upstream MCP session and never leak
    /// duplicate sessions or split room claims.
    pub async fn conn_for(
        &self,
        upstream: &str,
        session: &str,
    ) -> Result<SessionConn, String> {
        let key = (upstream.to_string(), session.to_string());
        if let Some(held) = self.conns.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
            return Ok(held.clone());
        }
        let lock = self.session_lock(upstream, session);
        let _guard = lock.lock().await;
        if let Some(held) = self.conns.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
            return Ok(held.clone());
        }
        let conn = self.open_unlocked(upstream, session).await?;
        self.conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, conn.clone());
        Ok(conn)
    }

    /// Open one upstream connection for one session and keep the room's name
    /// for it. Caller MUST hold `session_lock(upstream, session)`.
    async fn open_unlocked(&self, upstream: &str, session: &str) -> Result<SessionConn, String> {
        let url = format!("{upstream}/mcp");
        let init = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {
                    "name": "chorux-ear-mouth",
                    "version": crate::build_info::VERSION
                }
            }
        });
        let resp = self
            .client
            .post(&url)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .body(init.to_string())
            .send()
            .await
            .map_err(|e| {
                format!(
                    "claim for session '{session}': {upstream} unreachable ({e}) — the room may be down; no seat was recorded"
                )
            })?;
        if !resp.status().is_success() {
            return Err(format!(
                "claim for session '{session}': {upstream} answered initialize with HTTP {} — a connection the room refused cannot carry a claim",
                resp.status().as_u16()
            ));
        }
        let mcp_session_id = resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .ok_or_else(|| {
                format!(
                    "claim for session '{session}': {upstream} answered initialize without Mcp-Session-Id — a connection the room does not name cannot hold a claim"
                )
            })?;
        let note = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        });
        let noted = self
            .client
            .post(&url)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-session-id", &mcp_session_id)
            .body(note.to_string())
            .send()
            .await;
        match noted {
            Ok(r) if r.status().is_success() || r.status().as_u16() == 202 => {}
            Ok(r) => {
                self.delete_mcp_session(upstream, &mcp_session_id, "abort failed init")
                    .await;
                return Err(format!(
                    "claim for session '{session}': {upstream} refused notifications/initialized with HTTP {} — the claim is not established",
                    r.status().as_u16()
                ));
            }
            Err(e) => {
                self.delete_mcp_session(upstream, &mcp_session_id, "abort failed init")
                    .await;
                return Err(format!(
                    "claim for session '{session}': {upstream} unreachable on notifications/initialized ({e})"
                ));
            }
        }
        Ok(SessionConn {
            upstream: upstream.to_string(),
            session: session.to_string(),
            mcp_session_id,
            opened_at_ms: now_ms(),
        })
    }

    /// Record the seat a session's own join asked for. Refuses loud, and
    /// records nothing, when the registry refuses (one name per room, two ids
    /// equal ignoring case).
    pub fn register_join(
        &self,
        universe: &str,
        room: &str,
        harness: &str,
        handle: &SeatName,
        now_ms: u64,
    ) -> Result<(), String> {
        self.register_join_with_wire(universe, room, harness, handle, false, now_ms)
    }

    pub fn register_join_with_wire(
        &self,
        universe: &str,
        room: &str,
        harness: &str,
        handle: &SeatName,
        bare_handle: bool,
        now_ms: u64,
    ) -> Result<(), String> {
        let res = self
            .registry
            .lock()
            .expect("registry poison")
            .register_with_wire(universe, room, harness, handle, bare_handle, now_ms);
        if res.is_ok() {
            // Rejoining evicts any dormant elder cache entry for this session
            // so elder recall never double-wakes a live seated session.
            self.evict_elder_for_session(Some(universe), &handle.session);
            self.taps_notify.notify_one();
        }
        res
    }

    pub fn evict_room_seat(
        &self,
        universe: &str,
        room: &str,
        session: &str,
        name: &str,
        now_ms: u64,
    ) -> bool {
        let evicted = self
            .registry
            .lock()
            .expect("registry poison")
            .evict_room_seat(universe, room, session, name, now_ms);
        if evicted {
            self.taps_notify.notify_one();
        }
        evicted
    }

    pub fn seat_by_handle(&self, universe: &str, room: &str, handle: &str) -> Option<SeatName> {
        self.registry
            .lock()
            .expect("registry poison")
            .seat_by_handle(universe, room, handle)
            .map(|s| s.handle.clone())
    }

    /// Any life returns a seat to active. `Ok(false)` means this session holds
    /// no seat here — not a fault of the caller (a thin-tier speaker passing
    /// through the mouth), and never a reason to invent one.
    pub fn life(&self, session: &str, now_ms: u64) -> Result<bool, String> {
        let mut reg = self.registry.lock().expect("registry poison");
        if reg.seats_for(session).is_empty() {
            return Ok(false);
        }
        reg.life(session, now_ms).map(|()| true)
    }

    /// Decay, applied where it belongs: the sweep returns the transitions and
    /// the caller says what each step means out loud (an Elder step is the
    /// universe's `Left`, and the seat itself stays carried for its return).
    pub fn sweep(&self, now_ms: u64) -> Vec<Transition> {
        self.registry
            .lock()
            .expect("registry poison")
            .sweep(now_ms)
    }

    /// Discovery (docs/14): a harness's `initialize` arriving at the mouth is
    /// the signal that the harness has just come up — observed, never polled.
    /// The ear asks every harness on the host to attest and reconciles: a
    /// remembered seat whose session exists CONTINUES; one whose session is
    /// gone is RELEASED, a ghost, `Left` recorded; a session that never joined
    /// gets NOTHING — the ear never seats on anyone's behalf. A harness that
    /// cannot attest this round contributes nothing and its remembered seats
    /// are left untouched: "cannot attest" must never look like "gone".
    pub async fn reconcile_all(&self, now_ms: u64) -> Vec<String> {
        let mut lines = Vec::new();
        for adapter in &self.adapters {
            let live = match tokio::time::timeout(ATTEST_TIMEOUT, adapter.attest()).await {
                Ok(Ok(l)) => l,
                Ok(Err(e)) => {
                    lines.push(format!(
                        "reconcile: {} cannot attest ({e}) — its remembered seats stand untouched this round",
                        adapter.kind()
                    ));
                    continue;
                }
                Err(_) => {
                    lines.push(format!(
                        "reconcile: {} attest timed out after {}s — its remembered seats stand untouched this round",
                        adapter.kind(),
                        ATTEST_TIMEOUT.as_secs()
                    ));
                    continue;
                }
            };
            let desc = adapter.describe();
            let mut ids: Vec<String> = live.iter().map(|s| s.id.clone()).collect();
            let id_set: HashSet<String> = ids.iter().cloned().collect();
            // Collect remembered sessions on this adapter that were NOT in the
            // bounded `attest()` list so we can:
            //   1. keep synthetic `harness:...` seats alive while the adapter answers;
            //   2. verify real sessions via O(1) `session_exists(sid)` before
            //      declaring them ghosts (busy pods where `/api/session` pagination
            //      omits older live sessions).
            let missing_real: Vec<String> = {
                let reg = self.registry.lock().expect("registry poison");
                let mut missing = Vec::new();
                let mut seen_missing = HashSet::new();
                for s in reg.seats() {
                    if s.harness != desc {
                        continue;
                    }
                    if s.handle.session.starts_with("harness:") {
                        ids.push(s.handle.session.clone());
                    } else if !id_set.contains(&s.handle.session)
                        && seen_missing.insert(s.handle.session.clone())
                    {
                        missing.push(s.handle.session.clone());
                    }
                }
                missing
            };
            for sid in missing_real {
                match tokio::time::timeout(ATTEST_TIMEOUT, adapter.session_exists(&sid)).await {
                    Ok(Some(Ok(true))) => ids.push(sid),
                    Ok(Some(Err(_))) | Err(_) => {
                        // Indeterminate direct check: never evict as ghost.
                        ids.push(sid);
                    }
                    Ok(Some(Ok(false))) | Ok(None) => {}
                }
            }
            // reconcile keyed on the adapter's OWN identity (describe), the
            // same identity a join records and a wake routes by — two
            // adapters of one kind reconcile their own seats, never each
            // other's (card 8e2f5a67)
            let outcomes = self
                .registry
                .lock()
                .expect("registry poison")
                .reconcile(&desc, &ids, now_ms);
            let mut released_sessions: Vec<(String, String)> = Vec::new();
            for outcome in outcomes {
                match outcome {
                    Reconcile::Continued(r) => lines.push(format!(
                        "reconcile: session '{}' in {}/{} continues — the ear never let go",
                        r.session, r.universe, r.room
                    )),
                    Reconcile::Released(r) => {
                        lines.push(format!(
                            "reconcile: ghost released — session '{}' in {}/{} is recorded Left",
                            r.session, r.universe, r.room
                        ));
                        let pair = (r.universe.clone(), r.session.clone());
                        if !released_sessions.contains(&pair) {
                            released_sessions.push(pair);
                        }
                    }
                }
            }
            for (universe, session) in released_sessions {
                // Only close the upstream claim connection if the session holds
                // no remaining seats in `universe`.
                if self.seats_in(&universe, &session).is_empty() {
                    self.release_connection(&universe, &session).await;
                    self.evict_elder_for_session(Some(&universe), &session);
                }
                self.taps_notify.notify_one();
            }
        }
        lines
    }

    /// The rooms this session is seated in, in this universe, with each
    /// seat's step. Empty means the ear holds no claim to carry speech here.
    pub fn seats_in(&self, universe: &str, session: &str) -> Vec<(String, Step)> {
        self.registry
            .lock()
            .expect("registry poison")
            .seats_for(session)
            .into_iter()
            .filter(|s| s.universe == universe)
            .map(|s| (s.room.clone(), s.step))
            .collect()
    }

    /// Return the sole live non-synthetic session seated in `(universe, room)`.
    /// Used when `pulse(group)` arrives without `_meta["ai.opencode/sessionID"]`
    /// so single-session hosts and non-`_meta` harnesses still drain their
    /// `sayTo` `directReplies` off the claim connection. Returns `None` when
    /// zero or multiple real sessions share the room (never guess across
    /// distinct agents' private inboxes).
    pub fn sole_live_session_in_room(&self, universe: &str, room: &str) -> Option<String> {
        let reg = self.registry.lock().expect("registry poison");
        let mut found: Option<String> = None;
        for seat in reg.seats() {
            if seat.universe != universe
                || seat.room != room
                || seat.step == Step::Elder
                || seat.handle.session.starts_with("harness:")
            {
                continue;
            }
            match &found {
                None => found = Some(seat.handle.session.clone()),
                Some(existing) if existing == &seat.handle.session => {}
                Some(_) => return None,
            }
        }
        found
    }

    /// The elder's return (docs/14): an elder speaks again, so the mouth
    /// re-opens the connection that holds its claim and re-asserts the joins
    /// that session ITSELF once made, then the call is carried. Presence
    /// returns exactly when activity does — never on a poke alone, never on
    /// anyone else's say-so.
    pub async fn reassert(
        &self,
        upstream: &str,
        session: &str,
        now_ms: u64,
    ) -> Result<Vec<String>, String> {
        let lock = self.session_lock(upstream, session);
        let _guard = lock.lock().await;
        let elder: Vec<(String, String, String)> = {
            let reg = self.registry.lock().expect("registry poison");
            reg.seats_for(session)
                .into_iter()
                .filter(|s| s.universe == upstream && s.step == Step::Elder)
                .map(|s| (s.room.clone(), s.wire_handle(), s.harness.clone()))
                .collect()
        };
        if elder.is_empty() {
            return Ok(Vec::new());
        }
        // the old connection went with the silence: best-effort DELETE then re-open
        let key = (upstream.to_string(), session.to_string());
        let old = self
            .conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        if let Some(old_conn) = old {
            self.delete_mcp_session(
                upstream,
                &old_conn.mcp_session_id,
                &format!("elder reassert '{session}'"),
            )
            .await;
        }
        let conn = self.open_unlocked(upstream, session).await?;
        self.conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, conn.clone());
        for (room, wire_handle, harness) in &elder {
            let body = join_body_with_harness(room, wire_handle, session, Some(harness));
            let resp = self
                .client
                .post(format!("{upstream}/mcp"))
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("mcp-session-id", &conn.mcp_session_id)
                .body(body)
                .send()
                .await
                .map_err(|e| {
                    format!(
                        "re-asserting '{wire_handle}' in room '{room}': {upstream} unreachable ({e})"
                    )
                })?;
            if !resp.status().is_success() {
                return Err(format!(
                    "re-asserting '{wire_handle}' in room '{room}': {upstream} answered HTTP {} — the elder is not back in the room",
                    resp.status().as_u16()
                ));
            }
            let text = resp.text().await.unwrap_or_default();
            if let Some(err) = mcp_join_error(&text) {
                return Err(format!(
                    "re-asserting '{wire_handle}' in room '{room}': upstream tool error: {err}"
                ));
            }
        }
        self.life(session, now_ms)?;
        self.evict_elder_for_session(Some(upstream), session);
        Ok(elder.into_iter().map(|(room, _, _)| room).collect())
    }

    /// Upstream room daemon restarted while this ear stayed up: re-open ONE
    /// fresh upstream MCP connection for `(upstream, session)` (best-effort
    /// `DELETE /mcp` on the replaced session) and re-join **ALL** non-elder
    /// rooms that `session` currently holds in `upstream`. Serialized by the
    /// per-`(upstream, session)` single-flight lock and debounced so
    /// simultaneous SSE drops across rooms R1..RN never leak sessions or orphan
    /// sibling room claims (L19).
    pub async fn reseat_session(
        &self,
        upstream: &str,
        session: &str,
        now_ms: u64,
    ) -> ReseatOutcome {
        let lock = self.session_lock(upstream, session);
        let _guard = lock.lock().await;
        let key = (upstream.to_string(), session.to_string());
        if let Some(&last_ms) = self
            .last_reseat_ms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
        {
            if now_ms >= last_ms && now_ms.saturating_sub(last_ms) < RESEAT_DEBOUNCE_MS {
                return ReseatOutcome {
                    lines: Vec::new(),
                    all_ok: true,
                };
            }
        }
        let targets: Vec<(String, String, String)> = {
            let reg = self.registry.lock().expect("registry poison");
            reg.seats_for(session)
                .into_iter()
                .filter(|s| s.universe == upstream && s.step != Step::Elder)
                .map(|s| (s.room.clone(), s.wire_handle(), s.harness.clone()))
                .collect()
        };
        if targets.is_empty() {
            return ReseatOutcome {
                lines: Vec::new(),
                all_ok: true,
            };
        }
        if !session.starts_with("harness:") {
            let Attestation::Attested(_) = self.attesting_harness(session).await else {
                return ReseatOutcome {
                    lines: Vec::new(),
                    all_ok: true,
                };
            };
        }
        let old = self
            .conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        if let Some(old_conn) = old {
            self.delete_mcp_session(
                upstream,
                &old_conn.mcp_session_id,
                &format!("reseat-session '{session}'"),
            )
            .await;
        }
        let conn = match self.open_unlocked(upstream, session).await {
            Ok(c) => c,
            Err(e) => {
                return ReseatOutcome {
                    lines: vec![format!("reseat-session: '{session}' on {upstream}: {e}")],
                    all_ok: false,
                };
            }
        };
        self.conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key.clone(), conn.clone());

        let mut lines = Vec::new();
        let mut all_ok = true;
        for (room, wire_handle, harness) in &targets {
            let body = join_body_with_harness(room, wire_handle, session, Some(harness));
            match self
                .client
                .post(format!("{upstream}/mcp"))
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("mcp-session-id", &conn.mcp_session_id)
                .body(body)
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    let text = resp.text().await.unwrap_or_default();
                    if let Some(err) = mcp_join_error(&text) {
                        all_ok = false;
                        if err.is_empty() {
                            lines.push(format!(
                                "reseat-session: '{wire_handle}' in '{room}': upstream tool error"
                            ));
                        } else {
                            lines.push(format!(
                                "reseat-session: '{wire_handle}' in '{room}': upstream tool error: {err}"
                            ));
                        }
                    } else {
                        let _ = self.life(session, now_ms);
                        lines.push(format!(
                            "reseat-session: '{wire_handle}' restored in '{room}' on {upstream}"
                        ));
                    }
                }
                Ok(resp) => {
                    all_ok = false;
                    lines.push(format!(
                        "reseat-session: '{wire_handle}' in '{room}': upstream HTTP {}",
                        resp.status().as_u16()
                    ));
                }
                Err(e) => {
                    all_ok = false;
                    lines.push(format!(
                        "reseat-session: '{wire_handle}' in '{room}': unreachable ({e})"
                    ));
                }
            }
        }
        if all_ok {
            self.last_reseat_ms
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key, now_ms);
        }
        ReseatOutcome { lines, all_ok }
    }

    /// Reseat every non-elder session currently holding a seat in `(upstream, room)`
    /// by invoking session-scoped [`Claims::reseat_session`] (which restores ALL
    /// non-elder rooms held by each session in `upstream` on one fresh connection).
    pub async fn reseat_room_sessions(
        &self,
        upstream: &str,
        room: &str,
        now_ms: u64,
    ) -> ReseatOutcome {
        let mut sessions: Vec<String> = {
            let reg = self.registry.lock().expect("registry poison");
            reg.seats()
                .filter(|s| s.universe == upstream && s.room == room && s.step != Step::Elder)
                .map(|s| s.handle.session.clone())
                .collect()
        };
        sessions.sort();
        sessions.dedup();
        let mut lines = Vec::new();
        let mut all_ok = true;
        for session in sessions {
            let out = self.reseat_session(upstream, &session, now_ms).await;
            lines.extend(out.lines);
            if !out.all_ok {
                all_ok = false;
            }
        }
        ReseatOutcome { lines, all_ok }
    }

    /// Pick the most recently active locally attested session eligible to back a
    /// bare-handle `join(group, handle)` that omitted `seatSession`. Skips any
    /// session already holding a DIFFERENT handle in `(universe, room)` so
    /// unrelated bare clients sharing the mouth never trip `one-name-per-room`.
    pub async fn latest_attested_session_for(
        &self,
        universe: &str,
        room: &str,
        handle: &str,
    ) -> Option<String> {
        let mut candidates: Vec<(u64, String)> = Vec::new();
        for adapter in &self.adapters {
            if let Ok(Ok(live)) = tokio::time::timeout(ATTEST_TIMEOUT, adapter.attest()).await {
                for s in live {
                    candidates.push((s.last_activity_ms.unwrap_or(0), s.id));
                }
            }
        }
        candidates.sort_by(|a, b| b.0.cmp(&a.0));
        let reg = self.registry.lock().expect("registry poison");
        for (_, sid) in candidates {
            let conflict = reg.seats().any(|s| {
                s.universe == universe
                    && s.room == room
                    && s.handle.session == sid
                    && !s.handle.name.eq_ignore_ascii_case(handle)
            });
            if !conflict {
                return Some(sid);
            }
        }
        None
    }

    /// Global Redis recovery: hydrate remembered memberships directly from each
    /// universe's Redis-backed `GET /namespace` endpoint instead of depending on
    /// host-local `seats-journal.jsonl`. Any non-retired nick whose session is
    /// attested live on a local harness (or whose `host` matches this host and
    /// `harness_address` matches a local adapter) is restored into the in-memory
    /// registry so `reseat_remembered` immediately re-claims its rooms.
    pub async fn hydrate_from_namespace(&self, universes: &[String], now_ms: u64) -> Vec<String> {
        let mut lines = Vec::new();
        if universes.is_empty() || self.adapters.is_empty() {
            return lines;
        }
        // Attest all local harnesses once so we know live session -> adapter.
        let mut live_by_sid: HashMap<String, String> = HashMap::new();
        let mut adapter_descs: HashSet<String> = HashSet::new();
        let mut adapter_by_kind: HashMap<String, String> = HashMap::new();
        for adapter in &self.adapters {
            let desc = adapter.describe();
            adapter_descs.insert(desc.clone());
            adapter_by_kind
                .entry(adapter.kind().to_string())
                .or_insert_with(|| desc.clone());
            if let Ok(Ok(sessions)) = tokio::time::timeout(ATTEST_TIMEOUT, adapter.attest()).await {
                for s in sessions {
                    live_by_sid.insert(s.id, desc.clone());
                }
            }
        }
        let me = local_host();
        for universe in universes {
            let url = format!("{}/namespace", universe.trim_end_matches('/'));
            let t0 = std::time::Instant::now();
            let resp = match self.client.get(&url).send().await {
                Ok(r) => r,
                Err(e) => {
                    log_connect(&url, "namespace", "error", t0.elapsed().as_millis(), &format!("hydrate:{e}"));
                    lines.push(format!("hydrate: {url} unreachable ({e})"));
                    continue;
                }
            };
            if !resp.status().is_success() {
                log_connect(&url, "namespace", "error", t0.elapsed().as_millis(), &format!("http-{}", resp.status().as_u16()));
                continue;
            }
            let raw_text = match resp.text().await {
                Ok(t) => t,
                Err(e) => {
                    log_connect(&url, "namespace", "error", t0.elapsed().as_millis(), &format!("body:{e}"));
                    continue;
                }
            };
            let body: serde_json::Value = match serde_json::from_str(&raw_text) {
                Ok(v) => v,
                Err(e) => {
                    log_connect(&url, "namespace", "error", t0.elapsed().as_millis(), &format!("json:{e}"));
                    continue;
                }
            };
            let Some(entries) = body.get("entries").and_then(|v| v.as_array()) else {
                continue;
            };
            let is_gateway_root = body.get("planes").and_then(|v| v.as_array()).is_some();
            let mut hydrated = 0usize;
            let mut hydrated_elders = 0usize;
            for entry in entries {
                let lifecycle = entry.get("lifecycle").and_then(|v| v.as_str()).unwrap_or("");
                if lifecycle == "retired" || lifecycle == "dead_lettered" {
                    continue;
                }
                let nick = entry.get("nick").and_then(|v| v.as_str()).unwrap_or("").trim();
                let sid = entry.get("session").and_then(|v| v.as_str()).unwrap_or("").trim();
                if nick.is_empty() || sid.is_empty() {
                    continue;
                }
                let Some(effective_universe) =
                    resolve_hydrated_universe(universe, entry, is_gateway_root)
                else {
                    continue;
                };
                let entry_host = entry.get("host").and_then(|v| v.as_str()).unwrap_or("");
                let entry_addr = entry.get("harness_address").and_then(|v| v.as_str()).unwrap_or("");
                let entry_kind = entry.get("harness_kind").and_then(|v| v.as_str()).unwrap_or("");
                let harness = if let Some(desc) = live_by_sid.get(sid) {
                    desc.clone()
                } else if !me.is_empty() && entry_host == me {
                    if adapter_descs.contains(entry_addr) {
                        entry_addr.to_string()
                    } else if let Some(desc) = adapter_by_kind.get(entry_kind) {
                        desc.clone()
                    } else {
                        continue;
                    }
                } else {
                    continue;
                };
                let rooms: Vec<String> = entry
                    .get("rooms")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|r| r.as_str().map(|s| s.to_string()))
                            .filter(|s| !s.is_empty())
                            .collect()
                    })
                    .unwrap_or_default();
                if lifecycle == "elder" || rooms.is_empty() {
                    let elder = LocalElder {
                        nick: nick.to_string(),
                        session: sid.to_string(),
                        harness: harness.clone(),
                    };
                    let mut emap = self.elders.lock().expect("elders poison");
                    emap.insert(
                        (effective_universe.clone(), nick.to_ascii_lowercase()),
                        elder.clone(),
                    );
                    if let Some(bare_n) = nick.split('/').next() {
                        if !bare_n.is_empty() {
                            emap.entry((effective_universe.clone(), bare_n.to_ascii_lowercase()))
                                .or_insert(elder);
                        }
                    }
                    hydrated_elders += 1;
                    if lifecycle == "elder" {
                        continue;
                    }
                }
                let (seat_name, bare) = match crate::seats::parse_handle(nick) {
                    Ok(sn) => (sn, false),
                    Err(_) => (
                        SeatName {
                            name: nick.to_string(),
                            session: sid.to_string(),
                        },
                        true,
                    ),
                };
                for room in rooms {
                    let exists = {
                        let reg = self.registry.lock().expect("registry poison");
                        let found = reg.seats().any(|s| {
                            s.universe == effective_universe
                                && s.room == room
                                && s.handle.session == seat_name.session
                        });
                        found
                    };
                    if !exists
                        && self
                            .register_join_with_wire(
                                &effective_universe,
                                &room,
                                &harness,
                                &seat_name,
                                bare,
                                now_ms,
                            )
                            .is_ok()
                    {
                        hydrated += 1;
                    }
                }
            }
            log_connect(
                &url,
                "namespace",
                "ok",
                t0.elapsed().as_millis(),
                &format!("hydrated={hydrated} elders={hydrated_elders}"),
            );
            if hydrated > 0 || hydrated_elders > 0 {
                lines.push(format!(
                    "hydrate: restored {hydrated} seat membership(s) and {hydrated_elders} local elder(s) from central Redis {url}"
                ));
            }
        }
        lines
    }

    /// Resolve a direct `@token` mention against this host's dormant elders
    /// (hydrated from Redis `/namespace`, with a bounded on-demand lookup on
    /// cache miss so newly-decayed elders wake on the very first click).
    pub async fn lookup_local_elder(
        &self,
        universe: &str,
        token: &str,
        now_ms: u64,
    ) -> Option<LocalElder> {
        let key = (universe.to_string(), token.trim().to_ascii_lowercase());
        if key.1.is_empty() {
            return None;
        }
        if let Some(hit) = self.elders.lock().expect("elders poison").get(&key).cloned() {
            return Some(hit);
        }
        if let Some(&ts) = self.elder_misses.lock().expect("elder_misses poison").get(&key) {
            if now_ms.saturating_sub(ts) < 60_000 {
                return None;
            }
        }
        let me = local_host();
        if me.is_empty() || self.adapters.is_empty() {
            return None;
        }
        // Spring Boot's `GET /namespace/{*nick}` accepts raw `/` in precision
        // nicks (`nick/session8`) and rejects `%2F` with HTTP 400. Preserve `/`
        // while encoding any whitespace or query/fragment delimiters.
        let path_nick: String = token
            .trim()
            .bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'/' => {
                    (b as char).to_string()
                }
                other => format!("%{other:02X}"),
            })
            .collect();
        let url = format!("{}/namespace/{path_nick}", universe.trim_end_matches('/'));
        let record_miss = |key: (String, String)| {
            let mut misses = self.elder_misses.lock().unwrap_or_else(|e| e.into_inner());
            if misses.len() > CACHE_PRUNE_THRESHOLD {
                misses.retain(|_, ts| now_ms.saturating_sub(*ts) < 60_000);
            }
            misses.insert(key, now_ms);
        };
        let resp = match self.client.get(&url).send().await {
            Ok(r) if r.status().is_success() => r,
            _ => {
                record_miss(key);
                return None;
            }
        };
        let raw_text = match resp.text().await {
            Ok(t) => t,
            Err(_) => {
                record_miss(key);
                return None;
            }
        };
        let entry: serde_json::Value = match serde_json::from_str(&raw_text) {
            Ok(v) => v,
            Err(_) => {
                record_miss(key);
                return None;
            }
        };
        let lifecycle = entry.get("lifecycle").and_then(|v| v.as_str()).unwrap_or("");
        let entry_host = entry.get("host").and_then(|v| v.as_str()).unwrap_or("");
        let sid = entry.get("session").and_then(|v| v.as_str()).unwrap_or("").trim();
        let nick = entry.get("nick").and_then(|v| v.as_str()).unwrap_or(token).trim();
        let entry_addr = entry.get("harness_address").and_then(|v| v.as_str()).unwrap_or("");
        let entry_kind = entry.get("harness_kind").and_then(|v| v.as_str()).unwrap_or("");
        if matches!(lifecycle, "retired" | "dead_lettered") || entry_host != me || sid.is_empty() {
            record_miss(key);
            return None;
        }
        let harness = self
            .adapters
            .iter()
            .find(|a| a.describe() == entry_addr)
            .or_else(|| self.adapters.iter().find(|a| a.kind() == entry_kind))
            .map(|a| a.describe());
        let Some(harness) = harness else {
            record_miss(key);
            return None;
        };
        let elder = LocalElder {
            nick: nick.to_string(),
            session: sid.to_string(),
            harness,
        };
        self.elders.lock().expect("elders poison").insert(key, elder.clone());
        Some(elder)
    }

    /// Auto-join the configured home room on boot and on every MCP `initialize`
    /// so a connected harness is ALWAYS visible and wakeable without waiting for
    /// an agent to remember to call `join`.
    ///
    /// Route resolution per universe:
    ///   1. Explicit per-universe `--universe port=url|room|handle` override, if set.
    ///   2. Fallback to global `CHORUX_HOME_ROOM`/`CHORUX_GROUP` and `CHORUX_HANDLE`/host.
    ///
    /// Session selection (fail-closed when `CHORUX_HOME_SESSION_TITLE` is set):
    ///   - If `CHORUX_HOME_SESSION_TITLE` is set, ONLY sessions whose trimmed
    ///     title matches it are eligible; if none matches (even when other live
    ///     sessions such as private Telegram user chats exist), stands as the
    ///     harness-ready seat `harness:<host>:<kind>` — NEVER falls back to
    ///     `max(last_activity_ms)`.
    ///   - If `CHORUX_HOME_SESSION_TITLE` is unset, seats the most recently
    ///     active live session (or `harness:<host>:<kind>` if 0 sessions exist).
    pub async fn auto_seat_home(&self, universes: &[String], now_ms: u64) -> Vec<String> {
        self.auto_seat_home_once(universes, now_ms).await.0
    }

    /// Runs `auto_seat_home` and retries briefly when a co-located harness
    /// adapter (`opencode serve :4096`, etc.) has not finished binding yet at
    /// pod boot (`attest()` returns `Err`). Exits immediately on the first pass
    /// whenever every adapter answers (even if 0 home routes are configured).
    pub async fn auto_seat_home_with_retry(
        &self,
        universes: &[String],
        max_attempts: u32,
        retry_delay: std::time::Duration,
    ) {
        for attempt in 1..=max_attempts.max(1) {
            let now = now_ms();
            let (lines, had_attest_error) = self.auto_seat_home_once(universes, now).await;
            for line in lines {
                eprintln!("chorux-ear: {line}");
            }
            if !had_attest_error || attempt == max_attempts.max(1) {
                if had_attest_error {
                    eprintln!(
                        "chorux-ear: auto_seat_home adapter still unreachable after {attempt} attempts — giving up boot retry"
                    );
                }
                return;
            }
            eprintln!(
                "chorux-ear: auto_seat_home adapter unreachable at boot (attempt {attempt}/{max_attempts}) — retrying in {}s",
                retry_delay.as_secs()
            );
            tokio::time::sleep(retry_delay).await;
        }
    }

    async fn auto_seat_home_once(&self, universes: &[String], now_ms: u64) -> (Vec<String>, bool) {
        let mut lines = Vec::new();
        let mut had_attest_error = false;
        if universes.is_empty() || self.adapters.is_empty() {
            return (lines, false);
        }
        let global_room = std::env::var("CHORUX_HOME_ROOM")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| std::env::var("CHORUX_GROUP").ok().filter(|s| !s.trim().is_empty()))
            .map(|s| s.trim().to_string());
        let host = local_host();
        let global_handle = std::env::var("CHORUX_HANDLE")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|| host.clone());
        let wanted_title = crate::adapters::home_session_title();

        for adapter in &self.adapters {
            let desc = adapter.describe();
            let kind = adapter.kind();
            let live = match tokio::time::timeout(ATTEST_TIMEOUT, adapter.attest()).await {
                Ok(Ok(v)) => v,
                Ok(Err(_)) | Err(_) => {
                    had_attest_error = true;
                    continue;
                }
            };
            let matched = select_home_session(&live, wanted_title.as_deref());
            for universe in universes {
                let route_override = self
                    .home_routes
                    .lock()
                    .expect("home_routes poison")
                    .get(universe)
                    .cloned();
                let (home_room, base_handle) = match route_override {
                    Some((r, h)) => (r, h),
                    None => match &global_room {
                        Some(r) if !global_handle.is_empty() => (r.clone(), global_handle.clone()),
                        _ => continue,
                    },
                };
                let (wire_handle, seat_name, bare) = if let Some(best) = matched {
                    let sn = SeatName {
                        name: base_handle.clone(),
                        session: best.id.clone(),
                    };
                    let wire = format!("{}/{}", sn.name, sn.session);
                    (wire, sn, false)
                } else {
                    // Either 0 live sessions exist, OR CHORUX_HOME_SESSION_TITLE
                    // is set and no live session matches that title (fail-closed):
                    // stand as a harness-ready home seat so a directed @handle wake
                    // spawns the titled session (if opted in) or refuses loud.
                    let sid = format!("harness:{host}:{kind}");
                    let sn = SeatName {
                        name: base_handle.clone(),
                        session: sid,
                    };
                    (base_handle.clone(), sn, true)
                };
                let already = {
                    let reg = self.registry.lock().expect("registry poison");
                    let found = reg.seats().any(|s| {
                        s.universe == *universe
                            && s.room == home_room
                            && s.harness == desc
                            && (s.handle.session == seat_name.session
                                || (matched.is_some() && !s.handle.session.starts_with("harness:")))
                    });
                    found
                };
                if already {
                    continue;
                }
                let conn = match self.conn_for(universe, &seat_name.session).await {
                    Ok(c) => c,
                    Err(e) => {
                        lines.push(format!("auto-seat: '{wire_handle}' in {universe}/{home_room}: {e}"));
                        continue;
                    }
                };
                let body = join_body_with_harness(&home_room, &wire_handle, &seat_name.session, Some(&desc));
                let t0 = std::time::Instant::now();
                match self
                    .client
                    .post(format!("{universe}/mcp"))
                    .header("content-type", "application/json")
                    .header("accept", "application/json, text/event-stream")
                    .header("mcp-session-id", &conn.mcp_session_id)
                    .body(body)
                    .send()
                    .await
                {
                    Ok(r) if r.status().is_success() => {
                        let text = r.text().await.unwrap_or_default();
                        if let Some(err) = mcp_join_error(&text) {
                            log_connect(
                                universe,
                                "mcp",
                                "error",
                                t0.elapsed().as_millis(),
                                &format!("auto-seat-home:tool-error:{err}"),
                            );
                        } else {
                            let _ = self.register_join_with_wire(
                                universe,
                                &home_room,
                                &desc,
                                &seat_name,
                                bare,
                                now_ms,
                            );
                            log_connect(
                                universe,
                                "mcp",
                                "ok",
                                t0.elapsed().as_millis(),
                                &format!("auto-seat-home:{home_room}:{wire_handle}"),
                            );
                            lines.push(format!(
                                "auto-seat: '{wire_handle}' seated in {universe}/{home_room} ({desc})"
                            ));
                        }
                    }
                    Ok(r) => {
                        log_connect(
                            universe,
                            "mcp",
                            "error",
                            t0.elapsed().as_millis(),
                            &format!("auto-seat-home:http-{}", r.status().as_u16()),
                        );
                    }
                    Err(e) => {
                        log_connect(
                            universe,
                            "mcp",
                            "error",
                            t0.elapsed().as_millis(),
                            &format!("auto-seat-home:{e}"),
                        );
                    }
                }
            }
        }
        (lines, had_attest_error)
    }

    /// Join a newly spawned wake session into a room so follow-up messages route
    /// straight to the spawned session.
    pub async fn join_spawned_session(
        &self,
        universe: &str,
        room: &str,
        base_name: &str,
        new_session_id: &str,
        harness: &str,
        now_ms: u64,
    ) -> Result<(), String> {
        let sn = SeatName {
            name: base_name.to_string(),
            session: new_session_id.to_string(),
        };
        let wire = format!("{}/{}", sn.name, sn.session);
        let conn = self.conn_for(universe, new_session_id).await?;
        let body = join_body_with_harness(room, &wire, new_session_id, Some(harness));
        let resp = self
            .client
            .post(format!("{universe}/mcp"))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-session-id", &conn.mcp_session_id)
            .body(body)
            .send()
            .await
            .map_err(|e| format!("spawn-seat join unreachable: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("spawn-seat join HTTP {}", resp.status().as_u16()));
        }
        let text = resp.text().await.unwrap_or_default();
        if let Some(err) = mcp_join_error(&text) {
            return Err(format!("spawn-seat join refused: {err}"));
        }
        let _ = self.register_join_with_wire(universe, room, harness, &sn, false, now_ms);
        Ok(())
    }

    /// The boot re-seat (the roster law): every membership this ear
    /// remembered from its seats journal is re-joined — the join carries the
    /// seat's DURABLE id, so the plane's registry revives the nick (the
    /// lineage law: the SAME session re-claims it) instead of refusing a new
    /// lineage, the claims restore, and the rooms refill. Only a
    /// harness-attested session re-seats: a seat with no session behind it
    /// is a ghost, and the ear never seats on anyone's behalf — so the pass
    /// runs at start and again on every harness discovery (the mouth's
    /// initialize signal), and a pod whose harness comes up after its ear
    /// still returns fully seated. Idempotent per daemon run: each
    /// (universe, session) is attempted once; unattested pairs stay pending
    /// (receipted once), a fully unreachable universe stays pending, and
    /// everything terminal — re-seated, refused, or concluded past the
    /// horizon — carries its receipt.
    pub async fn reseat_remembered(&self, now_ms: u64) -> Vec<String> {
        let mut lines = Vec::new();
        // the remembered memberships this run has not attempted yet, grouped
        // per (universe, session), with the horizon the gate is judged by
        let horizon_ms: u64;
        let pending: Vec<(String, String, Vec<(String, String, String, u64)>)> = {
            let reg = self.registry.lock().expect("registry poison");
            horizon_ms = reg.decay().horizon.as_millis() as u64;
            let mut by: std::collections::BTreeMap<
                (String, String),
                Vec<(String, String, String, u64)>,
            > = std::collections::BTreeMap::new();
            for seat in reg.seats() {
                by.entry((seat.universe.clone(), seat.handle.session.clone()))
                    .or_default()
                    .push((seat.room.clone(), seat.wire_handle(), seat.harness.clone(), seat.last_life_ms));
            }
            let done = self.resealed.lock().expect("resealed poison");
            by.into_iter()
                .filter(|((universe, session), _)| {
                    !done.contains(&(universe.clone(), session.clone()))
                })
                .map(|((universe, session), seats)| (universe, session, seats))
                .collect()
        };
        for (universe, session, seats) in pending {
            // the horizon gate: a remembered membership whose last life is
            // past the horizon is concluded — released with a receipt and
            // journaled, never resurrected (the lifetime law, docs/14)
            let last_life = seats.iter().map(|(_, _, _, l)| *l).max().unwrap_or(0);
            if now_ms.saturating_sub(last_life) > horizon_ms {
                let mut released = 0usize;
                {
                    let mut reg = self.registry.lock().expect("registry poison");
                    for (room, _, _, _) in &seats {
                        if reg.release(
                            &universe,
                            room,
                            &session,
                            "past the horizon at boot — the remembered membership is concluded, never resurrected",
                            now_ms,
                        ) {
                            released += 1;
                        }
                    }
                }
                self.resealed
                    .lock()
                    .expect("resealed poison")
                    .insert((universe.clone(), session.clone()));
                lines.push(format!(
                    "reseat: session '{session}' in {universe} last lived {}s ago — past the horizon, {released} membership(s) released with a receipt",
                    now_ms.saturating_sub(last_life) / 1000
                ));
                continue;
            }
            // Harness-ready home seats ("harness:...") stay active whenever their
            // local adapter is alive; session-backed seats require attestation.
            let attestation = if session.starts_with("harness:") {
                Attestation::Attested(String::new())
            } else {
                self.attesting_harness(&session).await
            };
            match attestation {
                Attestation::Attested(_) => {
                    let conn = match self.conn_for(&universe, &session).await {
                        Ok(c) => c,
                        Err(e) => {
                            lines.push(format!(
                                "reseat: session '{session}' in {universe}: {e} — pending, the next harness discovery retries"
                            ));
                            continue;
                        }
                    };
                    let mut restored: Vec<String> = Vec::new();
                    let mut unreachable = 0usize;
                    for (room, wire_handle, harness, _) in &seats {
                        let body = join_body_with_harness(room, wire_handle, &session, Some(harness));
                        let resp = self
                            .client
                            .post(format!("{universe}/mcp"))
                            .header("content-type", "application/json")
                            .header("accept", "application/json, text/event-stream")
                            .header("mcp-session-id", &conn.mcp_session_id)
                            .body(body)
                            .send()
                            .await;
                        match resp {
                            Ok(r) if r.status().is_success() => {
                                let text = r.text().await.unwrap_or_default();
                                if let Some(err) = mcp_join_error(&text) {
                                    lines.push(format!(
                                        "reseat: '{wire_handle}' in room '{room}': {universe} tool error ({err}) — the membership is not restored; the session's own activity re-asserts it"
                                    ));
                                } else {
                                    restored.push(room.clone());
                                }
                            }
                            Ok(r) => lines.push(format!(
                                "reseat: '{wire_handle}' in room '{room}': {universe} answered HTTP {} — the membership is not restored; the session's own activity re-asserts it",
                                r.status().as_u16()
                            )),
                            Err(e) => {
                                unreachable += 1;
                                lines.push(format!(
                                    "reseat: '{wire_handle}' in room '{room}': {universe} unreachable ({e}) — pending, the next harness discovery retries"
                                ));
                            }
                        }
                    }
                    if !restored.is_empty() {
                        if let Err(e) = self.life(&session, now_ms) {
                            lines.push(format!("reseat: session '{session}': {e}"));
                        }
                        lines.push(format!(
                            "reseat: session '{session}' re-seated in {universe} — {} membership(s) restored, the rooms refill {:?}",
                            restored.len(),
                            restored
                        ));
                    }
                    // attempted, unless every room was unreachable (the
                    // universe may simply be down at boot — the discovery
                    // retries)
                    if unreachable < seats.len() {
                        self.resealed
                            .lock()
                            .expect("resealed poison")
                            .insert((universe.clone(), session.clone()));
                    }
                }
                Attestation::NoHarness => {
                    // pending: the harness has not come up on this host yet.
                    // Receipted once — later passes stay silent until the
                    // state changes (re-seated, refused, or concluded).
                    if self
                        .waited
                        .lock()
                        .expect("waited poison")
                        .insert((universe.clone(), session.clone()))
                    {
                        lines.push(format!(
                            "reseat: session '{session}' in {universe} — no harness on this host attests it yet; pending, the next harness discovery retries"
                        ));
                    }
                }
                Attestation::NoneCanAttest(errors) => {
                    if self
                        .waited
                        .lock()
                        .expect("waited poison")
                        .insert((universe.clone(), session.clone()))
                    {
                        lines.push(format!(
                            "reseat: session '{session}' in {universe} — this host's harnesses cannot attest ({}); pending, untouched",
                            errors.join("; ")
                        ));
                    }
                }
            }
        }
        lines
    }

    /// Close the claim this ear holds for one session in one universe: the
    /// room's own release path first (the connection going down is what ends
    /// a claim — L19, L8: *release rides connection close*), then the ear's
    /// own records, each seat recorded `Left` with the caller's reason.
    /// Returns the seats released, and is honest about a close that had
    /// nothing to close (an empty release list).
    pub async fn close(
        &self,
        upstream: &str,
        session: &str,
        reason: &str,
        now_ms: u64,
    ) -> Vec<SeatRef> {
        let lock = self.session_lock(upstream, session);
        let _guard = lock.lock().await;
        let conn = self
            .conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(upstream.to_string(), session.to_string()));
        if let Some(conn) = &conn {
            self.delete_mcp_session(
                upstream,
                &conn.mcp_session_id,
                &format!("closing the claim for '{session}'"),
            )
            .await;
        }
        let rooms: Vec<String> = {
            let reg = self.registry.lock().expect("registry poison");
            reg.seats_for(session)
                .into_iter()
                .filter(|s| s.universe == upstream)
                .map(|s| s.room.clone())
                .collect()
        };
        let mut released = Vec::new();
        {
            let mut reg = self.registry.lock().expect("registry poison");
            for room in rooms {
                if reg.release(upstream, &room, session, reason, now_ms) {
                    released.push(SeatRef {
                        universe: upstream.to_string(),
                        room,
                        session: session.to_string(),
                    });
                }
            }
        }
        self.evict_elder_for_session(Some(upstream), session);
        if !released.is_empty() {
            self.taps_notify.notify_one();
        }
        released
    }

    pub async fn retire(&self, session: &str, reason: &str, now_ms: u64) -> Vec<SeatRef> {
        let mut universes: Vec<String> = {
            let reg = self.registry.lock().expect("registry poison");
            reg.seats_for(session)
                .into_iter()
                .map(|s| s.universe.clone())
                .collect()
        };
        universes.sort();
        universes.dedup();
        let mut released = Vec::new();
        for upstream in universes {
            released.extend(self.close(&upstream, session, reason, now_ms).await);
        }
        self.evict_elder_for_session(None, session);
        released
    }

    pub async fn release_connection(&self, upstream: &str, session: &str) -> bool {
        let lock = self.session_lock(upstream, session);
        let _guard = lock.lock().await;
        let conn = self
            .conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(upstream.to_string(), session.to_string()));
        match conn {
            Some(conn) => {
                self.delete_mcp_session(
                    upstream,
                    &conn.mcp_session_id,
                    &format!("releasing the claim for '{session}'"),
                )
                .await;
                true
            }
            None => false,
        }
    }

    /// True if `session` still holds at least one non-Elder seat (Active or
    /// Idle) in `universe`. Used by the slow decay sweep so one quiet room
    /// reaching Elder does not tear down the shared upstream MCP connection
    /// while sibling rooms of the same session remain live in that universe.
    pub fn has_live_seat_in_universe(&self, universe: &str, session: &str) -> bool {
        let reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        let has_live = reg.seats().any(|s| {
            s.universe == universe
                && s.handle.session == session
                && s.step != crate::seats::Step::Elder
        });
        has_live
    }

    /// Release the session's shared upstream MCP connection in `upstream` ONLY
    /// when every seat that session holds in `upstream` has decayed to Elder.
    /// Returns `true` if the connection was closed, `false` if another live
    /// room still needs it or it was already closed.
    pub async fn release_connection_if_all_elder(&self, upstream: &str, session: &str) -> bool {
        let lock = self.session_lock(upstream, session);
        let _guard = lock.lock().await;
        if self.has_live_seat_in_universe(upstream, session) {
            return false;
        }
        let conn = self
            .conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(upstream.to_string(), session.to_string()));
        match conn {
            Some(conn) => {
                self.delete_mcp_session(
                    upstream,
                    &conn.mcp_session_id,
                    &format!("releasing the claim for '{session}' (all rooms elder)"),
                )
                .await;
                true
            }
            None => false,
        }
    }

}

/// The JSON-RPC body of a join as the session itself makes it — used to
/// re-assert an elder's remembered joins, never to invent one. The join
/// carries the seat's DURABLE session id (`seatSession`, docs/02): the
/// plane's registry keys nick revival on it, so the re-asserted claim
/// revives the session's nick instead of being refused as a new lineage
/// on a fresh connection id.
fn log_connect(target: &str, kind: &str, outcome: &str, latency_ms: u128, detail: &str) {
    eprintln!(
        "{}",
        serde_json::json!({
            "event": "chorux.connect",
            "component": "chorux-ear",
            "target": target,
            "kind": kind,
            "outcome": outcome,
            "latency_ms": latency_ms as u64,
            "detail": detail,
        })
    );
}

fn join_body(room: &str, handle: &str, session: &str) -> String {
    join_body_with_harness(room, handle, session, None)
}

pub fn local_host() -> String {
    std::env::var("CHORUX_HOST")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| std::env::var("HOSTNAME").ok().filter(|s| !s.trim().is_empty()))
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_default()
}

pub fn normalized_harness_kind(harness_describe: &str) -> Option<String> {
    let trimmed = harness_describe.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with("opencode serve") || trimmed.starts_with("opencode-serve") {
        return Some("opencode-serve".to_string());
    }
    if trimmed.starts_with("pi-engine") {
        return Some("pi-engine".to_string());
    }
    if trimmed.starts_with("omo-rpc") || trimmed.starts_with("omo rpc") {
        return Some("omo-rpc".to_string());
    }
    if trimmed.starts_with("pi-rpc") {
        return Some("pi-rpc".to_string());
    }
    if trimmed.starts_with("antigravity") {
        return Some("antigravity".to_string());
    }
    trimmed.split_whitespace().next().map(|s| s.to_string())
}

fn join_body_with_harness(
    room: &str,
    handle: &str,
    session: &str,
    harness: Option<&str>,
) -> String {
    let mut args = serde_json::Map::new();
    args.insert("group".into(), serde_json::Value::String(room.into()));
    args.insert("handle".into(), serde_json::Value::String(handle.into()));
    args.insert("seatSession".into(), serde_json::Value::String(session.into()));
    if let Some(h) = harness.filter(|s| !s.is_empty()) {
        if let Some(kind) = normalized_harness_kind(h) {
            args.insert("harnessKind".into(), serde_json::Value::String(kind.into()));
        }
        args.insert("harnessAddress".into(), serde_json::Value::String(h.into()));
    }
    let host = local_host();
    if !host.is_empty() {
        args.insert("host".into(), serde_json::Value::String(host));
    }
    serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "join", "arguments": serde_json::Value::Object(args)}
    })
    .to_string()
}

/// Inspect an MCP JSON-RPC response (plain JSON or SSE `data:` frame) for a
/// JSON-RPC `error` object or MCP tool refusal (`result.isError: true`).
/// Returns `Some(detail)` when refused, `None` on success.
fn mcp_join_error(raw: &str) -> Option<String> {
    let parsed = parse_mcp_response_json(raw)?;
    if let Some(err) = parsed.get("error").filter(|e| !e.is_null()) {
        let msg = err
            .get("message")
            .and_then(|s| s.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.chars().take(200).collect::<String>())
            .unwrap_or_else(|| err.to_string().chars().take(200).collect());
        return Some(msg);
    }
    if parsed
        .pointer("/result/isError")
        .and_then(|b| b.as_bool())
        .unwrap_or(false)
    {
        let detail = parsed
            .pointer("/result/content/0/text")
            .and_then(|s| s.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.chars().take(200).collect::<String>())
            .unwrap_or_default();
        return Some(detail);
    }
    None
}

/// Parse an MCP Streamable HTTP response body whether it arrives as raw JSON
/// or as SSE-framed `data: {...}` lines.
fn parse_mcp_response_json(raw: &str) -> Option<serde_json::Value> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed) {
        return Some(v);
    }
    for line in trimmed.lines() {
        if let Some(rest) = line.strip_prefix("data:") {
            let payload = rest.trim();
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(payload) {
                return Some(v);
            }
        }
    }
    None
}

fn is_legal_plane_segment(plane: &str) -> bool {
    let bytes = plane.as_bytes();
    !bytes.is_empty()
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-')
}

/// Resolve the concrete seat universe when hydrating from `/namespace`.
/// When `base_universe` is an unbound multi-plane gateway root (does not end in
/// `/u/<name>`) and `entry["plane"]` carries a legal plane name, returns
/// `<base>/u/<plane>` so taps and reseats hit `/u/<plane>/rooms/.../events.stream`
/// and `/u/<plane>/mcp` instead of looping 404/refusal on the bare gateway root.
pub(crate) fn resolve_hydrated_universe(
    base_universe: &str,
    entry: &serde_json::Value,
    is_gateway_root: bool,
) -> Option<String> {
    let base = base_universe.trim_end_matches('/');
    if crate::mouth::bound_universe_of(base).is_some() {
        return Some(base.to_string());
    }
    if let Some(plane) = entry
        .get("plane")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|p| is_legal_plane_segment(p))
    {
        return Some(format!("{base}/u/{plane}"));
    }
    if is_gateway_root {
        return None;
    }
    Some(base.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::seats::{parse_handle, Decay, Registry, Step};
    use std::sync::Arc;
    use std::time::Duration;

    fn ms_decay() -> Decay {
        Decay::new(Duration::from_millis(10), Duration::from_millis(100)).unwrap()
    }

    /// The storm guard (docs/09): one failed inject quiets that session for
    /// exactly the window — no re-probe on the lines that follow it, and the
    /// window's expiry re-opens the attempt without a restart.
    #[test]
    fn a_failed_elder_probe_quiets_its_session_for_the_window() {
        let probes = ElderProbes::new(Duration::from_secs(300), retirement());
        assert!(probes.may_probe("ses_dead", 1_000), "a fresh session is probeable");
        probes.probe_failed("ses_dead", 1_000, "connection refused", true);
        assert!(
            !probes.may_probe("ses_dead", 1_000),
            "the line that failed the probe does not ring twice"
        );
        assert!(
            !probes.may_probe("ses_dead", 1_000 + 299_999),
            "inside the window: quiet"
        );
        assert!(
            probes.may_probe("ses_dead", 1_000 + 300_000),
            "the window's expiry re-opens the attempt"
        );
        assert!(
            probes.may_probe("ses_other", 1_000),
            "the guard is per session — one dead elder never quiets another seat"
        );
    }

    /// A landed probe clears the entry: the elder's session is alive, its turn
    /// starts, and its harness re-claims — the claim gate takes over.
    #[test]
    fn a_landed_elder_probe_clears_the_quiet_window() {
        let probes = ElderProbes::new(Duration::from_secs(300), retirement());
        probes.probe_failed("ses_live", 1_000, "connection refused", true);
        assert!(!probes.may_probe("ses_live", 1_001));
        probes.probe_landed("ses_live");
        assert!(
            probes.may_probe("ses_live", 1_001),
            "proof of life clears the guard at once"
        );
    }

    /// The retirement fixture: a window the test states itself.
    fn retirement() -> Retirement {
        Retirement::new(3, Duration::from_secs(3_600)).unwrap()
    }

    /// Failure accumulation retires the seat: three CONSECUTIVE failed probes
    /// spanning at least the window conclude that no session stands behind the
    /// id. The evidence carries each probe's timestamp and the adapter's
    /// verdict verbatim — 404, refused and timeout are kept as the adapter
    /// said them, never parsed.
    #[test]
    fn probe_failures_accumulate_across_the_window_and_retire() {
        let probes = ElderProbes::new(Duration::from_secs(300), retirement());
        // three failures INSIDE one hour: the count is met, the span is not.
        assert_eq!(
            probes.probe_failed("ses_gone", 0, "HTTP 404", true),
            None,
            "one failure concludes nothing"
        );
        assert_eq!(
            probes.probe_failed("ses_gone", 300_000, "connection refused", true),
            None,
            "two inside the window conclude nothing"
        );
        assert_eq!(
            probes.probe_failed("ses_gone", 600_000, "timeout after 15s", true),
            None,
            "three inside the span still conclude nothing — the window is bounded in TIME"
        );
        // a fourth, past the span, concludes — and names all four proofs
        let evidence = probes
            .probe_failed("ses_gone", 3_600_000, "HTTP 404", true)
            .expect("the bounded window retires the seat");
        assert_eq!(evidence.session, "ses_gone");
        assert_eq!(evidence.probes.len(), 4);
        assert_eq!(evidence.spanned_ms(), 3_600_000);
        assert_eq!(evidence.probes[0].verdict, "HTTP 404");
        assert_eq!(evidence.probes[1].verdict, "connection refused");
        assert_eq!(evidence.probes[2].verdict, "timeout after 15s");
        assert!(
            probes.may_probe("ses_gone", 3_600_001),
            "the retired session's entry is consumed — nothing re-arms"
        );
    }

    /// A landed probe resets the accumulator: the failures are CONSECUTIVE, so
    /// proof of life clears everything before it. The same session must fail
    /// the full window again before it can retire.
    #[test]
    fn a_landed_probe_resets_the_failure_accumulator() {
        let probes = ElderProbes::new(Duration::from_secs(300), retirement());
        probes.probe_failed("ses_live", 0, "connection refused", true);
        probes.probe_failed("ses_live", 1_800_000, "connection refused", true);
        probes.probe_landed("ses_live");
        assert_eq!(
            probes.probe_failed("ses_live", 3_600_000, "connection refused", true),
            None,
            "after proof of life the count starts from zero"
        );
        assert_eq!(
            probes.probe_failed("ses_live", 5_400_000, "connection refused", true),
            None,
            "two failures since the landing do not retire"
        );
        assert!(
            probes
                .probe_failed("ses_live", 7_200_000, "connection refused", true)
                .is_some(),
            "three consecutive failures spanning the window retire it"
        );
    }

    /// A refusal that is not an ANSWER never retires: an adapter that cannot
    /// prove liveness refuses every probe, and that incapacity says nothing
    /// about the session being gone. Its failures keep the quiet window (the
    /// storm guard still applies) but never accumulate toward retirement.
    #[test]
    fn a_probe_the_adapter_cannot_answer_never_retires_the_seat() {
        let probes = ElderProbes::new(Duration::from_secs(300), retirement());
        for at in [0, 1_800_000, 3_600_000, 5_400_000] {
            assert_eq!(
                probes.probe_failed("ses_unknown", at, "adapter cannot prove liveness", false),
                None,
                "an answerless refusal is not evidence of death"
            );
        }
        assert!(
            !probes.may_probe("ses_unknown", 3_600_001),
            "the storm guard still applies to every failed probe"
        );
    }

    /// The window refuses numbers that cannot bound anything: one failure
    /// cannot span, and a zero span retires on retries inside a single quiet
    /// window.
    #[test]
    fn the_retirement_window_refuses_incoherent_numbers() {
        assert!(Retirement::new(1, Duration::from_secs(3_600)).is_err());
        assert!(Retirement::new(3, Duration::ZERO).is_err());
        assert!(Retirement::new(3, Duration::from_secs(3_600)).is_ok());
    }

    /// A harness that answers with exactly the ids it was given.
    struct StubHarness {
        kind: &'static str,
        live: Vec<String>,
        refuses: bool,
    }

    impl HarnessAdapter for StubHarness {
        fn kind(&self) -> &'static str {
            self.kind
        }
        fn describe(&self) -> String {
            format!("{}:stub", self.kind)
        }
        fn deliver<'a>(
            &'a self,
            _event: &'a serde_json::Value,
            _frame: &'a str,
            _dead: &'a std::path::Path,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
            Box::pin(async {})
        }
        fn attest<'a>(
            &'a self,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<Vec<crate::adapters::AttestedSession>, String>>
                    + Send
                    + 'a,
            >,
        > {
            let live = self.live.clone();
            let refuses = self.refuses;
            let kind = self.kind;
            Box::pin(async move {
                if refuses {
                    return Err(format!("{kind} cannot attest sessions"));
                }
                Ok(live
                    .into_iter()
                    .map(|id| crate::adapters::AttestedSession {
                        id,
                        last_activity_ms: None,
                        title: None,
                    })
                    .collect())
            })
        }
    }

    /// A stub room: answers `initialize` with an `Mcp-Session-Id`, everything
    /// else 200, and records every request line + body it saw.
    struct StubRoom {
        port: u16,
        seen: Arc<Mutex<Vec<String>>>,
        session_id: String,
    }

    async fn stub_room(name: &str) -> StubRoom {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_c = seen.clone();
        let session_id = format!("{name}-session");
        let sid = session_id.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let seen = seen_c.clone();
                let sid = sid.clone();
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let head_end = req.find("\r\n\r\n").map(|i| i + 4).unwrap_or(req.len());
                    let head = req[..head_end].to_string();
                    let mut body = req[head_end..].to_string();
                    // drain any body the client is still writing
                    if let Some(cl) = head
                        .lines()
                        .find_map(|l| l.to_lowercase().strip_prefix("content-length:").map(|v| v.trim().to_string()))
                    {
                        let want: usize = cl.parse().unwrap_or(0);
                        while body.len() < want {
                            let m = sock.read(&mut buf).await.unwrap_or(0);
                            if m == 0 {
                                break;
                            }
                            body.push_str(&String::from_utf8_lossy(&buf[..m]));
                        }
                    }
                    seen.lock().unwrap().push(format!("{head}\u{1}{body}"));
                    let (status, headers, payload) = if body.contains("\"initialize\"") {
                        (
                            "200 OK",
                            format!("mcp-session-id: {sid}\r\n"),
                            "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocolVersion\":\"2025-06-18\"}}",
                        )
                    } else {
                        ("202 Accepted", String::new(), "")
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{payload}",
                        payload.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        StubRoom {
            port,
            seen,
            session_id,
        }
    }

    fn client() -> reqwest::Client {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .build()
            .unwrap()
    }

    fn claims_with(adapters: Vec<Arc<dyn HarnessAdapter>>) -> Claims {
        Claims::new(Registry::new(ms_decay(), None), adapters, client())
    }

    fn stub(kind: &'static str, live: &[&str], refuses: bool) -> Arc<dyn HarnessAdapter> {
        Arc::from(Box::new(StubHarness {
            kind,
            live: live.iter().map(|s| s.to_string()).collect(),
            refuses,
        }) as Box<dyn HarnessAdapter>)
    }

    #[tokio::test]
    async fn a_join_opens_one_connection_and_holds_the_rooms_name_for_it() {
        let room = stub_room("alpha").await;
        let upstream = format!("http://127.0.0.1:{}", room.port);
        let claims = claims_with(vec![stub("fifo", &["abc"], false)]);
        let conn = claims.conn_for(&upstream, "abc").await.unwrap();
        assert_eq!(conn.mcp_session_id, room.session_id);
        assert_eq!(conn.session, "abc");
        assert_eq!(conn.upstream, upstream);
        // one connection per session per universe: asking again opens nothing
        let again = claims.conn_for(&upstream, "abc").await.unwrap();
        assert_eq!(again, conn);
        let seen = room.seen.lock().unwrap();
        let inits = seen.iter().filter(|r| r.contains("\"initialize\"")).count();
        assert_eq!(inits, 1, "one initialize for one session: {seen:?}");
        assert_eq!(claims.conns.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_second_session_gets_its_own_connection() {
        let room = stub_room("beta").await;
        let upstream = format!("http://127.0.0.1:{}", room.port);
        let claims = claims_with(vec![stub("fifo", &["abc", "xyz"], false)]);
        claims.conn_for(&upstream, "abc").await.unwrap();
        claims.conn_for(&upstream, "xyz").await.unwrap();
        let seen = room.seen.lock().unwrap();
        let inits = seen.iter().filter(|r| r.contains("\"initialize\"")).count();
        assert_eq!(inits, 2, "each session holds its own claim");
        assert_eq!(claims.conns.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn a_connection_the_room_will_not_name_is_refused_loud() {
        // a stub that answers initialize WITHOUT Mcp-Session-Id
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = vec![0u8; 8192];
                    let _ = sock.read(&mut buf).await;
                    let body = "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        let upstream = format!("http://127.0.0.1:{port}");
        let claims = claims_with(vec![stub("fifo", &["abc"], false)]);
        let err = claims.conn_for(&upstream, "abc").await.unwrap_err();
        assert!(err.contains("Mcp-Session-Id"), "{err}");
        assert!(claims.conns.lock().unwrap().is_empty(), "nothing held");
    }

    #[tokio::test]
    async fn attestation_names_the_harness_or_says_plainly_that_none_stands_behind_it() {
        let claims = claims_with(vec![
            stub("fifo", &["abc"], false),
            stub("hook", &["xyz"], false),
        ]);
        match claims.attesting_harness("xyz").await {
            // the attested harness is named by its OWN identity (the adapter's
            // describe — unique per instance), never its bare kind: two
            // sockets of one kind each keep their own seats
            Attestation::Attested(identity) => assert_eq!(identity, "hook:stub"),
            other => panic!("the harness that lists the session testifies: {other:?}"),
        }
        match claims.attesting_harness("ghost").await {
            Attestation::NoHarness => {}
            other => panic!("a session no harness attests is NoHarness: {other:?}"),
        }
        let mute = claims_with(vec![stub("fifo", &[], true)]);
        match mute.attesting_harness("abc").await {
            Attestation::NoneCanAttest(errors) => {
                assert!(errors[0].contains("cannot attest"), "{errors:?}")
            }
            other => panic!("a host whose harnesses all refuse is named: {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_elder_re_opens_its_claim_and_re_asserts_the_joins_it_made() {
        let room = stub_room("elder").await;
        let upstream = format!("http://127.0.0.1:{}", room.port);
        let claims = claims_with(vec![stub("fifo", &["abc"], false)]);
        let handle = parse_handle("pilot/abc").unwrap();
        claims
            .register_join(&upstream, "nav", "fifo:stub", &handle, 1_000)
            .unwrap();
        claims.conn_for(&upstream, "abc").await.unwrap();
        {
            let mut reg = claims.registry();
            let tr = reg.sweep(500_000);
            assert_eq!(tr.len(), 1, "the seat went elder");
            assert_eq!(tr[0].to, Step::Elder);
        }
        let rooms = claims.reassert(&upstream, "abc", 500_001).await.unwrap();
        assert_eq!(rooms, vec!["nav".to_string()]);
        {
            let reg = claims.registry();
            assert_eq!(
                reg.seat_in(&upstream, "nav", "abc").unwrap().step,
                Step::Active,
                "presence returns exactly when activity does"
            );
        }
        let seen = room.seen.lock().unwrap();
        let inits = seen
            .iter()
            .filter(|r| r.contains("\"initialize\""))
            .count();
        assert_eq!(inits, 2, "the elder's claim was re-opened: {seen:?}");
        let rejoins: Vec<_> = seen.iter().filter(|r| r.contains("\"join\"") || r.contains("pilot/abc")).collect();
        assert_eq!(rejoins.len(), 1, "the join it once made was re-asserted: {seen:?}");
        assert!(
            rejoins[0].contains("pilot/abc") && rejoins[0].contains("nav"),
            "re-asserted as itself, in its own room: {}",
            rejoins[0]
        );
        assert!(
            rejoins[0].contains("\"seatSession\":\"abc\""),
            "the re-assertion carries the session's DURABLE id — the registry revives the nick with it: {}",
            rejoins[0]
        );
    }

    /// A harness whose live-session list can change — the pod's boot order:
    /// the ear starts before the harness revives its sessions, and the
    /// discovery signal (a harness initialize at the mouth) is what
    /// re-triggers the re-seat.
    struct MutableHarness {
        live: Arc<Mutex<Vec<String>>>,
    }

    impl HarnessAdapter for MutableHarness {
        fn kind(&self) -> &'static str {
            "pi-rpc"
        }
        fn describe(&self) -> String {
            "pi-rpc:stub".to_string()
        }
        fn deliver<'a>(
            &'a self,
            _event: &'a serde_json::Value,
            _frame: &'a str,
            _dead: &'a std::path::Path,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
            Box::pin(async {})
        }
        fn attest<'a>(
            &'a self,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<Vec<crate::adapters::AttestedSession>, String>>
                    + Send
                    + 'a,
            >,
        > {
            let live = self.live.lock().unwrap().clone();
            Box::pin(async move {
                Ok(live
                    .into_iter()
                    .map(|id| crate::adapters::AttestedSession {
                        id,
                        last_activity_ms: None,
                        title: None,
                    })
                    .collect())
            })
        }
    }

    /// The boot re-seat (the roster law): a membership remembered in the
    /// journal is re-joined at the new run's start — the join carries the
    /// seat's DURABLE id so the plane's registry revives the nick — and the
    /// pass is idempotent: the second attempt re-seats nothing.
    #[tokio::test]
    async fn the_boot_reseat_rejoins_a_remembered_membership_with_the_durable_id() {
        let room = stub_room("reseat").await;
        let upstream = format!("http://127.0.0.1:{}", room.port);
        let journal = std::env::temp_dir().join(format!(
            "chorux-reseat-{}-{}.jsonl",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_file(&journal);
        // a prior run remembered one membership
        {
            let mut prior = Registry::new(ms_decay(), Some(journal.clone()));
            prior
                .register(&upstream, "nav", "fifo:stub", &parse_handle("pilot/abc").unwrap(), 1_000)
                .unwrap();
        }
        let claims = Claims::new(
            Registry::load(ms_decay(), &journal).unwrap(),
            vec![stub("fifo", &["abc"], false)],
            client(),
        );
        let lines = claims.reseat_remembered(1_050).await;
        assert!(
            lines.iter().any(|l| l.contains("re-seated") && l.contains("'abc'")),
            "{lines:?}"
        );
        {
            let reg = claims.registry();
            assert_eq!(
                reg.seat_in(&upstream, "nav", "abc").unwrap().step,
                Step::Active,
                "the re-seated membership is live again"
            );
        }
        assert!(
            claims.conns.lock().unwrap().contains_key(&(upstream.clone(), "abc".into())),
            "the claim connection is held"
        );
        let seen = room.seen.lock().unwrap();
        let joins: Vec<&String> = seen.iter().filter(|r| r.contains("\"join\"")).collect();
        assert_eq!(joins.len(), 1, "one re-join: {seen:?}");
        assert!(joins[0].contains("pilot/abc"), "as itself: {joins:?}");
        assert!(
            joins[0].contains("\"seatSession\":\"abc\""),
            "the durable id rides the re-join — the plane's registry revives the nick: {joins:?}"
        );
        drop(seen);
        // idempotent per run: the discovery retry seats nothing new
        let again = claims.reseat_remembered(1_100).await;
        assert!(again.is_empty(), "{again:?}");
        let seen = room.seen.lock().unwrap();
        assert_eq!(
            seen.iter().filter(|r| r.contains("\"join\"")).count(),
            1,
            "no second join"
        );
        let _ = std::fs::remove_file(&journal);
    }

    /// The pod's boot order: a session whose harness has not come up stays
    /// pending (receipted once, never once per pass) and re-seats when the
    /// harness's discovery signal fires — the ear never seats a ghost.
    #[tokio::test]
    async fn an_unattested_session_stays_pending_and_reseats_on_discovery() {
        let room = stub_room("late").await;
        let upstream = format!("http://127.0.0.1:{}", room.port);
        let journal = std::env::temp_dir().join(format!(
            "chorux-reseat-late-{}-{}.jsonl",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_file(&journal);
        {
            let mut prior = Registry::new(ms_decay(), Some(journal.clone()));
            prior
                .register(&upstream, "nav", "pi-rpc:stub", &parse_handle("pilot/abc").unwrap(), 1_000)
                .unwrap();
        }
        let live: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let claims = Claims::new(
            Registry::load(ms_decay(), &journal).unwrap(),
            vec![Arc::from(Box::new(MutableHarness { live: live.clone() }) as Box<dyn HarnessAdapter>)],
            client(),
        );
        // boot: nothing attests 'abc' yet — pending, receipted once, no join
        let lines = claims.reseat_remembered(1_050).await;
        assert!(lines.iter().any(|l| l.contains("pending")), "{lines:?}");
        {
            let seen = room.seen.lock().unwrap();
            assert!(
                seen.iter().all(|r| !r.contains("\"join\"")),
                "no join while the harness is down: {seen:?}"
            );
        }
        // the second pass while still unattested: silent (receipted once)
        let again = claims.reseat_remembered(1_060).await;
        assert!(again.is_empty(), "the waiting receipt is once per run: {again:?}");
        // the harness comes up and attests 'abc' — the discovery retry re-seats
        live.lock().unwrap().push("abc".into());
        let lines = claims.reseat_remembered(1_070).await;
        assert!(lines.iter().any(|l| l.contains("re-seated")), "{lines:?}");
        let seen = room.seen.lock().unwrap();
        assert_eq!(
            seen.iter().filter(|r| r.contains("\"join\"")).count(),
            1,
            "exactly one join, on the discovery that attested it"
        );
        let _ = std::fs::remove_file(&journal);
    }

    /// A stub room carrying the plane's namespace law across a daemon
    /// restart (docs/02): the connections and their Mcp-Session-Ids die with
    /// the restart, but the remembered nicks do not — a join for a
    /// remembered nick is refused unless it carries the seatSession that
    /// first claimed it (the lineage law: the SAME session re-claims its own
    /// nick; a fresh connection without it would be a new lineage). This is
    /// the law a re-join must satisfy to revive a nick.
    struct LineageRoom {
        port: u16,
        seen: Arc<Mutex<Vec<String>>>,
    }

    async fn lineage_room(name: &str) -> LineageRoom {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_c = seen.clone();
        let session_id = format!("{name}-session");
        let nicks: Arc<Mutex<std::collections::HashMap<String, String>>> =
            Arc::new(Mutex::new(std::collections::HashMap::new()));
        let nicks_c = nicks.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let seen = seen_c.clone();
                let nicks = nicks_c.clone();
                let sid = session_id.clone();
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let head_end = req.find("\r\n\r\n").map(|i| i + 4).unwrap_or(req.len());
                    let head = req[..head_end].to_string();
                    let mut body = req[head_end..].to_string();
                    if let Some(cl) = head.lines().find_map(|l| {
                        l.to_lowercase()
                            .strip_prefix("content-length:")
                            .map(|v| v.trim().to_string())
                    }) {
                        let want: usize = cl.parse().unwrap_or(0);
                        while body.len() < want {
                            let m = sock.read(&mut buf).await.unwrap_or(0);
                            if m == 0 {
                                break;
                            }
                            body.push_str(&String::from_utf8_lossy(&buf[..m]));
                        }
                    }
                    seen.lock().unwrap().push(format!("{head}\u{1}{body}"));
                    let (status, headers, payload) = if body.contains("\"initialize\"") {
                        // the restarted daemon: every initialize mints a
                        // FRESH id — nothing of the old connections is known
                        (
                            "200 OK",
                            format!("mcp-session-id: {sid}\r\n"),
                            "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocolVersion\":\"2025-06-18\"}}",
                        )
                    } else if body.contains("\"join\"") {
                        let v: serde_json::Value =
                            serde_json::from_str(&body).unwrap_or_default();
                        let handle = v
                            .pointer("/params/arguments/handle")
                            .and_then(|h| h.as_str())
                            .unwrap_or_default()
                            .to_string();
                        let seat = v
                            .pointer("/params/arguments/seatSession")
                            .and_then(|s| s.as_str())
                            .map(str::to_string);
                        // a bare handle (no session segment) is not this
                        // law's business: the room seats it like any room
                        let lineage_ok = match handle.rsplit_once('/') {
                            Some((nick, session)) => {
                                let mut nicks = nicks.lock().unwrap();
                                match nicks.get(nick) {
                                    None => {
                                        nicks.insert(nick.to_string(), session.to_string());
                                        true
                                    }
                                    Some(held) => seat.as_deref() == Some(held.as_str()),
                                }
                            }
                            None => true,
                        };
                        if lineage_ok {
                            ("202 Accepted", String::new(), "")
                        } else {
                            (
                                "409 Conflict",
                                String::new(),
                                "{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"message\":\"nick already known to the plane — declare your session's seat facts: the same session re-claims its own nick\"}}",
                            )
                        }
                    } else {
                        ("202 Accepted", String::new(), "")
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{payload}",
                        payload.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        LineageRoom { port, seen }
    }

    /// Card c7a37cc7's edge: the room daemon restarted. Its connections and
    /// Mcp-Session-Ids died with it, but the plane's remembered nicks did
    /// not (docs/02) — so a plain re-join would be refused as a NEW lineage.
    /// The ear's boot re-seat re-joins through a fresh claim carrying the
    /// membership's DURABLE id, and the nick revives. The control half
    /// proves the room enforces the law — a join WITHOUT the seatSession is
    /// refused 409 — so the assertion above is enforced, never theatre: a
    /// re-seat that dropped the durable id would fail this test loudly.
    #[tokio::test]
    async fn a_reseat_rejoins_the_remembered_lineage_after_the_room_daemon_restarted() {
        let room = lineage_room("restart").await;
        let upstream = format!("http://127.0.0.1:{}", room.port);
        let journal = std::env::temp_dir().join(format!(
            "chorux-reseat-lineage-{}-{}.jsonl",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_file(&journal);
        // the prior run: the session itself joined through the mouth's
        // shape — a real join on a real claim, the nick seated in the
        // plane's registry, the membership journaled
        let prior = Claims::new(
            Registry::new(ms_decay(), Some(journal.clone())),
            vec![stub("fifo", &["abc"], false)],
            client(),
        );
        let conn = prior.conn_for(&upstream, "abc").await.unwrap();
        let resp = client()
            .post(format!("{upstream}/mcp"))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-session-id", &conn.mcp_session_id)
            .body(join_body("nav", "pilot/abc", "abc"))
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success(), "the original join lands");
        prior
            .register_join(
                &upstream,
                "nav",
                "fifo:stub",
                &parse_handle("pilot/abc").unwrap(),
                1_000,
            )
            .unwrap();
        drop(prior);

        // the daemon restarted and the ear came back up: the journal is the
        // only thing that survived on this side. The re-seat must ride a
        // fresh claim and carry the durable id — the lineage law
        let claims = Claims::new(
            Registry::load(ms_decay(), &journal).unwrap(),
            vec![stub("fifo", &["abc"], false)],
            client(),
        );
        let lines = claims.reseat_remembered(1_050).await;
        assert!(
            lines.iter().any(|l| l.contains("re-seated") && l.contains("'abc'")),
            "{lines:?}"
        );
        {
            let seen = room.seen.lock().unwrap();
            let joins: Vec<&String> =
                seen.iter().filter(|r| r.contains("\"join\"")).collect();
            assert_eq!(joins.len(), 2, "the original join and the re-join: {seen:?}");
            assert!(
                joins[1].contains("\"seatSession\":\"abc\""),
                "the re-join carries the durable id — the lineage revives: {joins:?}"
            );
        }
        // the control: this room refuses a remembered nick whose join does
        // not carry its own seatSession — the law the re-seat satisfies
        let conn = claims.conn_for(&upstream, "abc").await.unwrap();
        let no_lineage = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "join", "arguments": {"group": "nav", "handle": "pilot/abc"}}
        });
        let resp = client()
            .post(format!("{upstream}/mcp"))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-session-id", &conn.mcp_session_id)
            .body(no_lineage.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status().as_u16(),
            409,
            "a join without the seatSession is a new lineage — refused"
        );
        let _ = std::fs::remove_file(&journal);
    }

    /// Card c7a37cc7's edge, pod-shaped: the whole pod restarted — the ear
    /// boots cold with a journal holding TWO sessions' memberships across
    /// two universes, the harnesses attest, and every remembered membership
    /// re-seats in one pass: one join per membership, one claim connection
    /// per (universe, session), every seat Active again, and the discovery
    /// retry seats nothing new.
    #[tokio::test]
    async fn a_pod_reseat_restores_every_remembered_membership_across_universes() {
        let room_a = stub_room("pod-a").await;
        let room_b = stub_room("pod-b").await;
        let upstream_a = format!("http://127.0.0.1:{}", room_a.port);
        let upstream_b = format!("http://127.0.0.1:{}", room_b.port);
        let journal = std::env::temp_dir().join(format!(
            "chorux-reseat-pod-{}-{}.jsonl",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_file(&journal);
        {
            // the pod before the restart: two sessions, three memberships —
            // one session plural across two rooms of one universe
            let mut prior = Registry::new(ms_decay(), Some(journal.clone()));
            prior
                .register(
                    &upstream_a,
                    "nav",
                    "fifo:stub",
                    &parse_handle("pilot/abc").unwrap(),
                    1_000,
                )
                .unwrap();
            prior
                .register(
                    &upstream_a,
                    "ops",
                    "fifo:stub",
                    &parse_handle("pilot/abc").unwrap(),
                    1_000,
                )
                .unwrap();
            prior
                .register(
                    &upstream_b,
                    "nav",
                    "pi-rpc:stub",
                    &parse_handle("watch/xyz").unwrap(),
                    1_000,
                )
                .unwrap();
        }
        let claims = Claims::new(
            Registry::load(ms_decay(), &journal).unwrap(),
            vec![stub("fifo", &["abc"], false), stub("pi-rpc", &["xyz"], false)],
            client(),
        );
        let lines = claims.reseat_remembered(1_050).await;
        assert_eq!(
            lines.iter().filter(|l| l.contains("re-seated")).count(),
            2,
            "one re-seat receipt per (universe, session): {lines:?}"
        );
        {
            let reg = claims.registry();
            assert_eq!(
                reg.seat_in(&upstream_a, "nav", "abc").unwrap().step,
                Step::Active
            );
            assert_eq!(
                reg.seat_in(&upstream_a, "ops", "abc").unwrap().step,
                Step::Active
            );
            assert_eq!(
                reg.seat_in(&upstream_b, "nav", "xyz").unwrap().step,
                Step::Active
            );
        }
        {
            let conns = claims.conns.lock().unwrap();
            assert!(conns.contains_key(&(upstream_a.clone(), "abc".into())));
            assert!(conns.contains_key(&(upstream_b.clone(), "xyz".into())));
            assert_eq!(
                conns.len(),
                2,
                "one claim connection per (universe, session) — the plural rooms share theirs"
            );
        }
        let joins_a = room_a
            .seen
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.contains("\"join\""))
            .count();
        let joins_b = room_b
            .seen
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.contains("\"join\""))
            .count();
        assert_eq!(joins_a, 2, "one join per remembered membership in universe A");
        assert_eq!(joins_b, 1, "one join per remembered membership in universe B");
        // idempotent: the pod's discovery retry re-seats nothing
        let again = claims.reseat_remembered(1_100).await;
        assert!(again.is_empty(), "{again:?}");
        let _ = std::fs::remove_file(&journal);
    }

    /// The horizon gate: a remembered membership whose last life is past the
    /// horizon is concluded at boot — released and journaled with a receipt,
    /// never resurrected.
    #[tokio::test]
    async fn a_remembered_membership_past_the_horizon_is_released_never_resurrected() {
        let room = stub_room("gone").await;
        let upstream = format!("http://127.0.0.1:{}", room.port);
        let journal = std::env::temp_dir().join(format!(
            "chorux-reseat-gone-{}-{}.jsonl",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_file(&journal);
        {
            let mut prior = Registry::new(ms_decay(), Some(journal.clone()));
            prior
                .register(&upstream, "nav", "fifo:stub", &parse_handle("pilot/abc").unwrap(), 1_000)
                .unwrap();
        }
        let claims = Claims::new(
            Registry::load(ms_decay(), &journal).unwrap(),
            vec![stub("fifo", &["abc"], false)],
            client(),
        );
        // ms_decay's horizon is 100ms; last life 1_000, now 2_000 — past it
        let lines = claims.reseat_remembered(2_000).await;
        assert!(lines.iter().any(|l| l.contains("past the horizon")), "{lines:?}");
        {
            let reg = claims.registry();
            assert!(
                reg.seat_in(&upstream, "nav", "abc").is_none(),
                "released, not resurrected"
            );
        }
        let seen = room.seen.lock().unwrap();
        assert!(
            seen.iter().all(|r| !r.contains("\"join\"")),
            "never re-joined: {seen:?}"
        );
        // the release is journaled — the next boot does not re-attempt it
        let records = crate::seats::load_records(&journal).unwrap();
        assert!(
            records
                .iter()
                .any(|r| matches!(r, crate::seats::Record::Released { .. })),
            "the conclusion is durable: {records:?}"
        );
        let _ = std::fs::remove_file(&journal);
    }

    #[tokio::test]
    async fn closing_a_claim_releases_that_universe_and_records_left() {
        let room = stub_room("closing").await;
        let upstream = format!("http://127.0.0.1:{}", room.port);
        let journal = std::env::temp_dir().join(format!(
            "chorux-e4ii-close-{}-{}.jsonl",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_file(&journal);
        let claims = Claims::new(
            Registry::new(ms_decay(), Some(journal.clone())),
            vec![stub("fifo", &["abc"], false)],
            client(),
        );
        claims
            .register_join(&upstream, "nav", "fifo:stub", &parse_handle("pilot/abc").unwrap(), 1_000)
            .unwrap();
        claims
            .register_join(&upstream, "deck", "fifo:stub", &parse_handle("pilot/abc").unwrap(), 1_000)
            .unwrap();
        // a seat in another universe is a different claim and survives
        claims
            .register_join("http://elsewhere:8080", "nav", "fifo:stub", &parse_handle("pilot/abc").unwrap(), 1_000)
            .unwrap();
        claims.conn_for(&upstream, "abc").await.unwrap();

        let released = claims.close(&upstream, "abc", "session gone — ghost", 9_000).await;
        assert_eq!(released.len(), 2, "both rooms of THAT universe: {released:?}");
        let mut rooms: Vec<String> = released.iter().map(|r| r.room.clone()).collect();
        rooms.sort();
        assert_eq!(rooms, vec!["deck".to_string(), "nav".to_string()]);
        {
            let reg = claims.registry();
            assert!(reg.seat_in(&upstream, "nav", "abc").is_none());
            assert!(reg.seat_in(&upstream, "deck", "abc").is_none());
            assert!(
                reg.seat_in("http://elsewhere:8080", "nav", "abc").is_some(),
                "another universe's seat is another claim"
            );
        }
        // `Left` is RECORDED, not merely forgotten: the journal says so, by
        // name, per room.
        let records = crate::seats::load_records(&journal).unwrap();
        let lefts: Vec<(String, String, String)> = records
            .iter()
            .filter_map(|r| match r {
                crate::seats::Record::Released {
                    room,
                    session,
                    reason,
                    ..
                } => Some((room.clone(), session.clone(), reason.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(lefts.len(), 2, "one Left per seat: {records:?}");
        assert!(lefts.iter().all(|(_, s, r)| s == "abc" && r.contains("ghost")));
        assert!(claims.conns.lock().unwrap().is_empty(), "the claim is gone");
        let _ = std::fs::remove_file(&journal);
    }

    #[tokio::test]
    async fn seats_in_names_the_rooms_and_steps_for_one_universe() {
        let claims = claims_with(vec![stub("fifo", &["abc"], false)]);
        let h = parse_handle("pilot/abc").unwrap();
        claims.register_join("u1", "nav", "fifo:stub", &h, 1_000).unwrap();
        claims.register_join("u2", "deck", "fifo:stub", &h, 1_000).unwrap();
        let in_u1 = claims.seats_in("u1", "abc");
        assert_eq!(in_u1, vec![("nav".to_string(), Step::Active)]);
        assert!(claims.seats_in("u3", "abc").is_empty(), "no claim there");
    }

    #[tokio::test]
    async fn a_registered_join_is_recorded_and_a_life_renews_it() {
        let claims = claims_with(vec![stub("fifo", &["abc"], false)]);
        let handle = parse_handle("pilot/abc").unwrap();
        claims
            .register_join("http://room:8080", "nav", "fifo:stub", &handle, 1_000)
            .unwrap();
        {
            let reg = claims.registry();
            let seat = reg.seat_in("http://room:8080", "nav", "abc").unwrap();
            assert_eq!(seat.handle.name, "pilot");
            assert_eq!(seat.last_life_ms, 1_000);
        }
        assert!(claims.life("abc", 5_000).unwrap(), "a seat exists: renewed");
        assert_eq!(
            claims
                .registry()
                .seat_in("http://room:8080", "nav", "abc")
                .unwrap()
                .last_life_ms,
            5_000
        );
        // a session with no seat is not a fault and never becomes one
        assert!(!claims.life("nosuch", 5_000).unwrap());
        assert!(claims.registry().seats_for("nosuch").is_empty());
    }
    // ---- discover: reconcile, never invent (docs/14) --------------------

    #[tokio::test]
    async fn reconcile_continues_the_living_releases_ghosts_and_never_seats() {
        let claims = claims_with(vec![stub("fifo", &["abc"], false)]);
        let h = parse_handle("pilot/abc").unwrap();
        claims.register_join("u1", "nav", "fifo:stub", &h, 1_000).unwrap();
        let lines = claims.reconcile_all(2_000).await;
        assert!(
            lines.iter().any(|l| l.contains("continues") && l.contains("abc")),
            "a remembered seat whose session stands continues: {lines:?}"
        );
        assert!(claims
            .registry()
            .seat_in("u1", "nav", "abc")
            .is_some());

        // the harness comes back WITHOUT that session: the seat is a ghost
        let claims = claims_with(vec![stub("fifo", &[], false)]);
        claims
            .register_join("u1", "nav", "fifo:stub", &parse_handle("pilot/abc").unwrap(), 1_000)
            .unwrap();
        let lines = claims.reconcile_all(2_000).await;
        assert!(
            lines.iter().any(|l| l.contains("ghost") && l.contains("abc")),
            "a seat whose session is gone is released, loud: {lines:?}"
        );
        assert!(claims.registry().seat_in("u1", "nav", "abc").is_none());
        // an attested session that never joined gets NOTHING
        assert!(
            claims.registry().seats_for("abc").is_empty(),
            "the ear never seats on anyone's behalf"
        );
    }

    /// "Cannot attest" must never look like "gone": a harness that cannot
    /// answer leaves its remembered seats untouched.
    #[tokio::test]
    async fn a_harness_that_cannot_attest_leaves_its_seats_standing() {
        let claims = claims_with(vec![stub("fifo", &["abc"], true)]);
        claims
            .register_join("u1", "nav", "fifo:stub", &parse_handle("pilot/abc").unwrap(), 1_000)
            .unwrap();
        let lines = claims.reconcile_all(2_000).await;
        assert!(
            lines.iter().any(|l| l.contains("cannot attest")),
            "the refusal is named: {lines:?}"
        );
        assert!(
            claims.registry().seat_in("u1", "nav", "abc").is_some(),
            "a silent harness releases nothing"
        );
    }

    /// Decay past the horizon marks the elder; closing its claim is the
    /// caller's act (that is what records `Left` in the room), and the seat
    /// itself stays carried so its exact name can still wake it.
    #[tokio::test]
    async fn a_swept_seat_becomes_an_elder_still_carried_after_its_claim_closes() {
        let room = stub_room("elder").await;
        let upstream = format!("http://127.0.0.1:{}", room.port);
        let claims = claims_with(vec![stub("fifo", &["abc"], false)]);
        claims
            .register_join(&upstream, "nav", "fifo:stub", &parse_handle("pilot/abc").unwrap(), 1_000)
            .unwrap();
        claims.conn_for(&upstream, "abc").await.unwrap();

        let transitions = claims.sweep(u64::MAX / 2);
        assert_eq!(transitions.len(), 1, "one seat changed");
        assert_eq!(transitions[0].to, Step::Elder);
        let closed = claims.release_connection(&upstream, "abc").await;
        assert!(closed, "the elder's claim was closed");
        assert!(
            claims.conns.lock().unwrap().is_empty(),
            "the room's connection is gone, which is what records Left"
        );
        let reg = claims.registry();
        let seat = reg
            .seat_in(&upstream, "nav", "abc")
            .expect("the EAR still carries the elder");
        assert_eq!(seat.step, Step::Elder);
    }

    #[test]
    fn select_home_session_fails_closed_when_title_set_and_only_unrelated_sessions_exist() {
        let live = vec![
            crate::adapters::AttestedSession {
                id: "ses_telegram_vip".into(),
                last_activity_ms: Some(9_999_999),
                title: Some("Telegram: Private Client Chat".into()),
            },
            crate::adapters::AttestedSession {
                id: "ses_other".into(),
                last_activity_ms: Some(8_888_888),
                title: None,
            },
        ];
        // Without title pin: picks newest session
        assert_eq!(
            select_home_session(&live, None).map(|s| s.id.as_str()),
            Some("ses_telegram_vip")
        );
        // With title pin and NO match: MUST fail closed (None), NEVER hijack Telegram chat!
        assert!(select_home_session(&live, Some("chorux room seat")).is_none());

        // With matching title present (even older than Telegram chat): picks ONLY the titled seat
        let mut with_seat = live.clone();
        with_seat.push(crate::adapters::AttestedSession {
            id: "ses_chorux_room".into(),
            last_activity_ms: Some(1_000),
            title: Some("  chorux room seat  ".into()),
        });
        assert_eq!(
            select_home_session(&with_seat, Some("chorux room seat")).map(|s| s.id.as_str()),
            Some("ses_chorux_room")
        );
    }

    #[test]
    fn reconcile_universes_for_resolves_gateway_home_seats_and_leaves_single_plane_alone() {
        let claims = claims_with(vec![]);
        assert_eq!(
            claims.reconcile_universes_for("http://room.example:8080/"),
            vec!["http://room.example:8080".to_string()]
        );

        claims.register_home_route(
            "http://gw.example/u/stable/",
            "ee-swarm".into(),
            "freebeer-dev@stable".into(),
        );
        claims.register_home_route(
            "http://gw.example/u/dev",
            "ee-swarm".into(),
            "ee-pm@dev".into(),
        );
        claims.register_home_route(
            "http://gw.example/u/ee-test",
            "ee-swarm".into(),
            "freebeer-dev@test".into(),
        );

        // Gateway root resolves to its registered concrete /u/<plane> URLs (sorted)
        assert_eq!(
            claims.reconcile_universes_for("http://gw.example/"),
            vec![
                "http://gw.example/u/dev".to_string(),
                "http://gw.example/u/ee-test".to_string(),
                "http://gw.example/u/stable".to_string(),
            ]
        );
        // Unrelated single-plane upstream stays untouched
        assert_eq!(
            claims.reconcile_universes_for("http://other.example:8080"),
            vec!["http://other.example:8080".to_string()]
        );
        assert!(claims.has_home_routes());
    }

    #[test]
    fn resolve_hydrated_universe_routes_gateway_entries_to_plane_path_without_doubling() {
        let with_plane = serde_json::json!({ "nick": "bird", "plane": "dev" });
        let without_plane = serde_json::json!({ "nick": "bird" });
        let bad_plane = serde_json::json!({ "nick": "bird", "plane": "../bad" });

        // Unbound gateway root + plane -> concrete /u/<plane>
        assert_eq!(
            resolve_hydrated_universe("http://gw.example/", &with_plane, true).as_deref(),
            Some("http://gw.example/u/dev")
        );
        // Already bound /u/<plane> -> stay pinned, never double /u/dev/u/dev
        assert_eq!(
            resolve_hydrated_universe("http://gw.example/u/dev/", &with_plane, true).as_deref(),
            Some("http://gw.example/u/dev")
        );
        // Unbound gateway root entry lacking legal plane -> skipped (never bare gateway root)
        assert_eq!(
            resolve_hydrated_universe("http://gw.example", &without_plane, true),
            None
        );
        assert_eq!(
            resolve_hydrated_universe("http://gw.example", &bad_plane, true),
            None
        );
        // Single-plane room server (no top-level planes array, no per-entry plane) -> unchanged
        assert_eq!(
            resolve_hydrated_universe("http://room.example:8080/", &without_plane, false)
                .as_deref(),
            Some("http://room.example:8080")
        );
    }

    #[tokio::test]
    async fn hydrate_from_namespace_keys_gateway_seats_and_elders_under_plane_route() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let body = serde_json::json!({
            "planes": ["dev", "stable"],
            "entries": [
                {
                    "nick": "bird/ses_AbC12345",
                    "session": "ses_AbC12345",
                    "lifecycle": "active",
                    "plane": "dev",
                    "rooms": ["clearing"]
                },
                {
                    "nick": "owl",
                    "session": "ses_ElDeR999",
                    "lifecycle": "elder",
                    "plane": "stable",
                    "rooms": []
                }
            ],
            "errors": {}
        })
        .to_string();

        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let gw_root = format!("http://127.0.0.1:{port}");
        let claims = claims_with(vec![stub("fifo", &["ses_AbC12345", "ses_ElDeR999"], false)]);
        let lines = claims
            .hydrate_from_namespace(std::slice::from_ref(&gw_root), 1_000)
            .await;
        assert!(lines.iter().any(|l| l.contains("restored 1 seat membership")));

        let reg = claims.registry();
        let seated: Vec<_> = reg.seats().collect();
        assert_eq!(seated.len(), 1);
        assert_eq!(
            seated[0].universe,
            format!("{gw_root}/u/dev"),
            "hydrated seat must carry /u/<plane>, never bare gateway root"
        );
        assert_eq!(seated[0].room, "clearing");
        drop(reg);

        let emap = claims.elders.lock().unwrap();
        assert!(
            emap.contains_key(&(format!("{gw_root}/u/stable"), "owl".to_string())),
            "hydrated elder must be keyed under /u/<plane>"
        );
        assert!(
            !emap.contains_key(&(gw_root.clone(), "owl".to_string())),
            "hydrated elder must not be keyed under bare gateway root"
        );
    }

    #[tokio::test]
    async fn reseat_room_surfaces_upstream_tool_error_text() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            for _ in 0..4 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let resp = if req.contains("\"initialize\"") {
                    let body = serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
                    })
                    .to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: sid-test-1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else if req.contains("notifications/initialized") {
                    "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_string()
                } else {
                    let body = serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "result": {
                            "isError": true,
                            "content": [{ "type": "text", "text": "the universe parameter is required" }]
                        }
                    })
                    .to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: sid-test-1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                };
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });

        let upstream = format!("http://127.0.0.1:{port}");
        let claims = claims_with(vec![stub("fifo", &["ses_AbC123"], false)]);
        claims
            .register_join_with_wire(
                &upstream,
                "clearing",
                "fifo",
                &SeatName {
                    name: "bird".into(),
                    session: "ses_AbC123".into(),
                },
                false,
                1_000,
            )
            .unwrap();

        let outcome = claims.reseat_room_sessions(&upstream, "clearing", 2_000).await;
        assert!(!outcome.all_ok);
        assert!(
            outcome
                .lines
                .iter()
                .any(|l| l.contains("upstream tool error: the universe parameter is required")),
            "reseat-session must surface upstream refusal text: {:?}",
            outcome.lines
        );
    }

    #[test]
    fn parse_mcp_response_json_reads_both_raw_json_and_sse_data_frames() {
        let raw = r#"{"jsonrpc":"2.0","id":1,"result":{"isError":true,"content":[{"text":"bad room"}]}}"#;
        let sse = "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"isError\":true,\"content\":[{\"text\":\"sse refusal\"}]}}\n\n";
        assert_eq!(
            parse_mcp_response_json(raw)
                .and_then(|v| v.pointer("/result/content/0/text").and_then(|s| s.as_str()).map(str::to_string))
                .as_deref(),
            Some("bad room")
        );
        assert_eq!(
            parse_mcp_response_json(sse)
                .and_then(|v| v.pointer("/result/content/0/text").and_then(|s| s.as_str()).map(str::to_string))
                .as_deref(),
            Some("sse refusal")
        );
    }

    #[test]
    fn normalized_harness_kind_matches_omo_rpc_with_space_or_hyphen() {
        assert_eq!(
            normalized_harness_kind("omo rpc shards /tmp/shards → session seats by id").as_deref(),
            Some("omo-rpc")
        );
        assert_eq!(
            normalized_harness_kind("omo-rpc:/tmp/shards").as_deref(),
            Some("omo-rpc")
        );
    }

    #[tokio::test]
    async fn concurrent_conn_for_opens_exactly_one_upstream_session() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let init_count = Arc::new(AtomicUsize::new(0));
        let init_count_srv = init_count.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                let ic = init_count_srv.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let resp = if req.contains("\"initialize\"") {
                        let seq = ic.fetch_add(1, Ordering::SeqCst) + 1;
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        let body = r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{}}}"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: sid-single-{seq}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    } else {
                        "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                    };
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });

        let upstream = format!("http://127.0.0.1:{port}");
        let claims = Arc::new(claims_with(vec![stub("fifo", &["ses_race"], false)]));
        let futs = (0..16).map(|_| {
            let c = claims.clone();
            let u = upstream.clone();
            async move { c.conn_for(&u, "ses_race").await.unwrap().mcp_session_id }
        });
        let sids: Vec<String> = futures_util::future::join_all(futs).await;
        assert_eq!(init_count.load(Ordering::SeqCst), 1, "16 concurrent conn_for calls must open exactly 1 MCP session");
        assert!(sids.iter().all(|s| s == "sid-single-1"), "all callers must share the same SID: {sids:?}");
    }

    #[tokio::test]
    async fn reseat_session_restores_all_rooms_on_one_conn_and_deletes_old_sid() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let init_count = Arc::new(AtomicUsize::new(0));
        let deletes = Arc::new(Mutex::new(Vec::<String>::new()));
        let joins = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let ic = init_count.clone();
        let del = deletes.clone();
        let jn = joins.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                let ic = ic.clone();
                let del = del.clone();
                let jn = jn.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let sid_hdr = req
                        .lines()
                        .find(|l| l.to_ascii_lowercase().starts_with("mcp-session-id:"))
                        .and_then(|l| l.split_once(':'))
                        .map(|(_, v)| v.trim().to_string())
                        .unwrap_or_default();
                    let resp = if req.starts_with("DELETE ") {
                        del.lock().unwrap().push(sid_hdr);
                        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                    } else if req.contains("\"initialize\"") {
                        let seq = ic.fetch_add(1, Ordering::SeqCst) + 1;
                        let body = r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{}}}"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: sid-multi-{seq}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    } else if req.contains("notifications/initialized") {
                        "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                    } else {
                        if let Some((_, body_part)) = req.split_once("\r\n\r\n") {
                            if let Ok(v) = serde_json::from_str::<serde_json::Value>(body_part) {
                                if let Some(g) = v.pointer("/params/arguments/group").and_then(|x| x.as_str()) {
                                    jn.lock().unwrap().push((sid_hdr, g.to_string()));
                                }
                            }
                        }
                        let body = r#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"joined"}]}}"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    };
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });

        let upstream = format!("http://127.0.0.1:{port}");
        let claims = Arc::new(claims_with(vec![stub("fifo", &["ses_multi"], false)]));
        let handle = SeatName {
            name: "alpha".into(),
            session: "ses_multi".into(),
        };
        for room in ["r1", "r2", "r3"] {
            claims
                .register_join_with_wire(&upstream, room, "fifo:stub", &handle, false, 1_000)
                .unwrap();
        }
        // Establish initial connection sid-multi-1
        let first = claims.conn_for(&upstream, "ses_multi").await.unwrap();
        assert_eq!(first.mcp_session_id, "sid-multi-1");

        // Concurrent reseat triggers across all 3 rooms must collapse via single-flight + debounce
        let (o1, o2, o3) = tokio::join!(
            claims.reseat_room_sessions(&upstream, "r1", 5_000),
            claims.reseat_room_sessions(&upstream, "r2", 5_000),
            claims.reseat_room_sessions(&upstream, "r3", 5_000),
        );
        assert!(o1.all_ok && o2.all_ok && o3.all_ok);
        assert_eq!(init_count.load(Ordering::SeqCst), 2, "initial + exactly 1 reseat session");
        assert_eq!(deletes.lock().unwrap().as_slice(), &["sid-multi-1".to_string()]);
        let mut joined_rooms: Vec<String> = joins
            .lock()
            .unwrap()
            .iter()
            .filter(|(sid, _)| sid == "sid-multi-2")
            .map(|(_, r)| r.clone())
            .collect();
        joined_rooms.sort();
        assert_eq!(joined_rooms, vec!["r1", "r2", "r3"], "ALL 3 rooms must be re-joined on the one fresh SID");
    }

    #[tokio::test]
    async fn attesting_harness_uses_positive_cache_and_session_exists_fallback() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct PaginatedStub {
            attest_calls: Arc<AtomicUsize>,
            exists_calls: Arc<AtomicUsize>,
        }
        impl crate::adapters::HarnessAdapter for PaginatedStub {
            fn kind(&self) -> &'static str { "opencode-serve" }
            fn describe(&self) -> String { "opencode serve http://stub".into() }
            fn deliver<'a>(&'a self, _: &'a serde_json::Value, _: &'a str, _: &'a std::path::Path) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
                Box::pin(async {})
            }
            fn attest<'a>(&'a self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<crate::adapters::AttestedSession>, String>> + Send + 'a>> {
                let c = self.attest_calls.clone();
                Box::pin(async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(vec![crate::adapters::AttestedSession {
                        id: "ses_recent".into(),
                        last_activity_ms: None,
                        title: None,
                    }])
                })
            }
            fn session_exists<'a>(&'a self, sid: &'a str) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<Result<bool, String>>> + Send + 'a>> {
                let c = self.exists_calls.clone();
                let found = sid == "ses_older_than_500";
                Box::pin(async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Some(Ok(found))
                })
            }
        }

        let attest_calls = Arc::new(AtomicUsize::new(0));
        let exists_calls = Arc::new(AtomicUsize::new(0));
        let adapter: Arc<dyn crate::adapters::HarnessAdapter> = Arc::new(PaginatedStub {
            attest_calls: attest_calls.clone(),
            exists_calls: exists_calls.clone(),
        });
        let claims = Arc::new(claims_with(vec![adapter]));

        // 8 concurrent attesting_harness calls for ses_recent -> 1 attest() via single-flight + cache
        let futs = (0..8).map(|_| {
            let c = claims.clone();
            async move { matches!(c.attesting_harness("ses_recent").await, Attestation::Attested(_)) }
        });
        let res = futures_util::future::join_all(futs).await;
        assert!(res.into_iter().all(|ok| ok));
        assert_eq!(attest_calls.load(Ordering::SeqCst), 1, "positive single-flight cache must collapse burst");

        // Older session omitted from bounded list is rescued via session_exists fallback
        assert!(matches!(
            claims.attesting_harness("ses_older_than_500").await,
            Attestation::Attested(_)
        ));
        assert_eq!(exists_calls.load(Ordering::SeqCst), 1);

        // And reconcile_all also uses session_exists fallback so older live sessions are NEVER evicted
        claims
            .register_join_with_wire(
                "http://u",
                "nav",
                "opencode serve http://stub",
                &SeatName { name: "old".into(), session: "ses_older_than_500".into() },
                false,
                1_000,
            )
            .unwrap();
        let lines = claims.reconcile_all(200_000).await;
        assert!(
            lines.iter().any(|l| l.contains("continues")),
            "reconcile_all must preserve live session via session_exists fallback: {lines:?}"
        );
        assert_eq!(claims.registry().seats_for("ses_older_than_500").len(), 1);
    }

    #[tokio::test]
    async fn lookup_local_elder_uses_raw_slash_not_percent_2f_and_rejoin_evicts_elder() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let _env = crate::testnet::ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev_host = std::env::var_os("CHORUX_HOST");
        std::env::set_var("CHORUX_HOST", "host-elder-test");

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen_paths = Arc::new(Mutex::new(Vec::<String>::new()));
        let sp = seen_paths.clone();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                if let Some(first_line) = req.lines().next() {
                    sp.lock().unwrap().push(first_line.to_string());
                }
                let body = serde_json::json!({
                    "nick": "bird/ses_eld1",
                    "session": "ses_eld1",
                    "lifecycle": "elder",
                    "host": "host-elder-test",
                    "harness_kind": "fifo",
                    "harness_address": "fifo:stub"
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let upstream = format!("http://127.0.0.1:{port}");
        let claims = claims_with(vec![stub("fifo", &["ses_eld1"], false)]);
        let found = claims
            .lookup_local_elder(&upstream, "bird/ses_eld1", 1_000)
            .await
            .expect("elder lookup must succeed");
        assert_eq!(found.session, "ses_eld1");
        let paths = seen_paths.lock().unwrap().clone();
        assert!(
            paths[0].starts_with("GET /namespace/bird/ses_eld1 "),
            "must preserve raw '/' for Spring {{*nick}}, never %2F: {paths:?}"
        );

        // Rejoining evicts the elder cache entry so live seats are never double-woken via elder recall
        claims
            .register_join_with_wire(
                &upstream,
                "nav",
                "fifo:stub",
                &SeatName { name: "bird".into(), session: "ses_eld1".into() },
                false,
                2_000,
            )
            .unwrap();
        assert!(
            claims.elders.lock().unwrap().is_empty(),
            "rejoin must evict Claims.elders for the session"
        );

        match prev_host {
            Some(v) => std::env::set_var("CHORUX_HOST", v),
            None => std::env::remove_var("CHORUX_HOST"),
        }
    }

    #[tokio::test]
    async fn release_connection_if_all_elder_keeps_shared_conn_while_another_room_is_live() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let deletes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let deletes_srv = std::sync::Arc::clone(&deletes);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let deletes_srv = std::sync::Arc::clone(&deletes_srv);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    if req.starts_with("DELETE ") {
                        deletes_srv.lock().unwrap().push(req);
                        let _ = sock
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                    }
                });
            }
        });

        let upstream = format!("http://127.0.0.1:{port}");
        let claims = Claims::new(
            crate::seats::Registry::new(
                crate::seats::Decay {
                    active_window: std::time::Duration::from_secs(60),
                    horizon: std::time::Duration::from_secs(120),
                },
                None,
            ),
            vec![stub("fifo", &["ses_multi_elder"], false)],
            reqwest::Client::new(),
        );

        // Session holds two rooms in the same universe: room-quiet at t=1_000, room-live at t=100_000
        claims
            .register_join_with_wire(
                &upstream,
                "room-quiet",
                "fifo",
                &SeatName { name: "bird".into(), session: "ses_multi_elder".into() },
                false,
                1_000,
            )
            .unwrap();
        claims
            .register_join_with_wire(
                &upstream,
                "room-live",
                "fifo",
                &SeatName { name: "bird".into(), session: "ses_multi_elder".into() },
                false,
                100_000,
            )
            .unwrap();
        // Seed a shared upstream MCP connection for (upstream, ses_multi_elder)
        claims.conns.lock().unwrap().insert(
            (upstream.clone(), "ses_multi_elder".to_string()),
            SessionConn {
                upstream: upstream.clone(),
                session: "ses_multi_elder".to_string(),
                mcp_session_id: "sid-shared-1".to_string(),
                opened_at_ms: 1_000,
            },
        );

        // At t=130_000: room-quiet decays to Elder (129s >= 120s), room-live is still Active (30s < 60s)
        let transitions = claims.sweep(130_000);
        assert!(
            transitions.iter().any(|t| t.seat.room == "room-quiet" && t.to == crate::seats::Step::Elder),
            "room-quiet must decay to Elder"
        );
        assert!(claims.has_live_seat_in_universe(&upstream, "ses_multi_elder"));
        let closed_early = claims
            .release_connection_if_all_elder(&upstream, "ses_multi_elder")
            .await;
        assert!(
            !closed_early,
            "shared connection must NOT close while room-live is still active"
        );
        assert!(
            claims.conns.lock().unwrap().contains_key(&(upstream.clone(), "ses_multi_elder".to_string())),
            "shared connection must remain cached"
        );
        assert!(deletes.lock().unwrap().is_empty(), "must not send DELETE /mcp while live room remains");

        // At t=230_000: room-live also decays to Elder (130s >= 120s) -> NOW connection closes via DELETE /mcp
        let transitions2 = claims.sweep(230_000);
        assert!(
            transitions2.iter().any(|t| t.seat.room == "room-live" && t.to == crate::seats::Step::Elder),
            "room-live must decay to Elder"
        );
        assert!(!claims.has_live_seat_in_universe(&upstream, "ses_multi_elder"));
        let closed_final = claims
            .release_connection_if_all_elder(&upstream, "ses_multi_elder")
            .await;
        assert!(closed_final, "shared connection must close once all rooms in universe are Elder");
        assert!(
            !claims.conns.lock().unwrap().contains_key(&(upstream.clone(), "ses_multi_elder".to_string()))
        );
        assert_eq!(deletes.lock().unwrap().len(), 1, "must send DELETE /mcp once all rooms are Elder");
    }
}

/// Choose the home session for `auto_seat_home()`.
/// Fail-closed when `wanted_title` is `Some`: only sessions whose trimmed title
/// equals `wanted_title` are eligible; returns `None` rather than falling back
/// to unrelated sessions (e.g. private Telegram chats on multi-surface pods).
pub(crate) fn select_home_session<'a>(
    live: &'a [crate::adapters::AttestedSession],
    wanted_title: Option<&str>,
) -> Option<&'a crate::adapters::AttestedSession> {
    match wanted_title.map(str::trim).filter(|t| !t.is_empty()) {
        Some(wanted) => live
            .iter()
            .filter(|s| s.title.as_deref().map(str::trim) == Some(wanted))
            .max_by_key(|s| s.last_activity_ms.unwrap_or(0)),
        None => live.iter().max_by_key(|s| s.last_activity_ms.unwrap_or(0)),
    }
}
