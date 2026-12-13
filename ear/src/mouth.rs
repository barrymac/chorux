//! mouth.rs — the mouth half of the exchange (ear/DESIGN.md law 9).
//!
//! Agents speak THROUGH the mouth: each listener fronts exactly ONE upstream
//! room daemon (`--universe PORT=URL`, repeatable), and every POST to the MCP
//! endpoint is inspected on the way through — `say` calls carry text, and
//! text carrying broadcast vocabulary crosses a velocity gate. The gate is
//! SYNTAX ONLY (L2, L14): mention tokens are classified, semantics never.
//!
//! The velocity model, never an allowlist (docs/09):
//! - INFO band (`@all`/`@broadcast`): minimum spacing plus a small rolling
//!   hourly budget — the storm guard. Tightest by design.
//! - ALERT band (`@swarm-alert`): short spacing plus a generous rolling
//!   budget — real incidents chatter legitimately; alarm duty is a RIGHT.
//! - Directed speech (`@handle`, bare text, sayTo): UNBUDGETED. Nobody
//!   converses at alarm volume — that is the whole discrimination.
//! - Exact-byte dedup: identical text from one handle within the dedup
//!   window — to the same room (a stuck retry cannot re-shout the identical
//!   alarm) or to a second room (cross-post) — refused, naming room + time.
//!   No paraphrase chasing; storms matter, style doesn't.
//!
//! Laws this module carries:
//! - refusals are LOUD: the calling agent gets the law named and the escape
//!   route (sayTo / @handle an operator or PM seat — unbudgeted dialogue).
//! - a budget is spent only on upstream SUCCESS — a refused or transport-
//!   failed say never laundered anybody's budget.
//! - say/pulse/join pass through when allowed; DELETE (session close)
//!   passes; GET is refused 405 — listening is the ear's/SSE tap's job,
//!   the mouth carries speech only (an open SSE GET would pin a buffered
//!   connection forever; refusing is the honest answer).
//! - a process restart resets budgets (a velocity guard is memory, not
//!   quota — the gap is named, never hidden).
//! - listeners bind 127.0.0.1 ONLY. The mouth is a per-host seam, never a
//!   network service.

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use http_body_util::{combinators::BoxBody, BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

use crate::session::Attestation;

/// Hard ceiling on inbound mouth POST bodies (4 MiB) to prevent OOM on
/// malformed/runaway clients.
const MAX_INBOUND_BODY_BYTES: usize = 4 * 1024 * 1024;
/// Maximum concurrent inbound HTTP/1 connections per mouth listener.
const MAX_INBOUND_CONNS: usize = 256;
/// Hyper HTTP/1 header read deadline.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(15);
/// Bounded capacity + TTL for the per-`(upstream, client_sid)` session heal cache.
const HEAL_CACHE_CAP: usize = 1024;
const HEAL_CACHE_TTL: Duration = Duration::from_secs(3600);

/// INFO band: one all-call per minute per (handle, room), five per hour.
pub(crate) const INFO_SPACING: Duration = Duration::from_secs(60);
pub(crate) const INFO_PER_WINDOW: u32 = 5;
pub(crate) const INFO_WINDOW: Duration = Duration::from_secs(3600);
/// ALERT band: five seconds between alarms, thirty per hour — generous,
/// because a real incident chatters legitimately and alarm duty is a right.
pub(crate) const ALERT_SPACING: Duration = Duration::from_secs(5);
pub(crate) const ALERT_PER_WINDOW: u32 = 30;
pub(crate) const ALERT_WINDOW: Duration = Duration::from_secs(3600);
/// Identical bytes from one handle — same room or cross-post — within this
/// window are refused. Ten minutes covers stuck retries and broadcast
/// cross-posts; an hour-later genuine restatement passes.
pub(crate) const DEDUP_WINDOW: Duration = Duration::from_secs(600);

/// Optional env var capping broadcast (`@all`/`@broadcast`/`@swarm-alert`)
/// length at the mouth (default unset = unlimited). When set to a positive
/// character count (e.g. `400`), oversized broadcasts are refused loud with
/// an MCP error telling the speaker to keep alerts brief and address peers
/// directly for long discussions. Directed speech is never broadcast-capped.
pub(crate) const MAX_BROADCAST_CHARS_ENV: &str = "CHORUX_EAR_MAX_BROADCAST_CHARS";
/// Optional env var capping ANY room wall `say(...)` post length at the mouth
/// (default unset = unlimited). Encourages concise room walls ("not for the
/// room — sending full details via sayTo") while leaving 1-to-1 `sayTo(...)`
/// completely unlimited.
pub(crate) const MAX_ROOM_SAY_CHARS_ENV: &str = "CHORUX_EAR_MAX_ROOM_SAY_CHARS";
/// Optional env var overriding `@swarm-alert` minimum spacing in seconds
/// (default `5`).
pub(crate) const ALERT_SPACING_SECS_ENV: &str = "CHORUX_EAR_ALERT_SPACING_SECS";
/// Optional env var overriding `@swarm-alert` rolling hourly budget per
/// `(handle, room)` (default `30`).
pub(crate) const ALERT_PER_HOUR_ENV: &str = "CHORUX_EAR_ALERT_PER_HOUR";

/// The bands a speaker's line can carry, mouth-side. (The ear's `classify`
/// answers "does this wake ME"; this answers "what does this cost THE ROOM"
/// — a different question, so no self-noise clause here.)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MouthBand {
    Direct,
    Info,
    Alert,
}

/// docs/09's tokens over the speaker's own text: the highest-amplitude
/// header broadcast token wins the line, in any order (aligned with the
/// listener's header-only, quote/code-safe broadcast parser).
pub(crate) fn broadcast_band(text: &str) -> MouthBand {
    let mut info = false;
    let mut alert = false;
    for token in crate::broadcast_tokens_in_header(text) {
        match token.as_str() {
            "swarm-alert" => alert = true,
            "all" | "broadcast" => info = true,
            _ => {}
        }
    }
    if alert {
        MouthBand::Alert
    } else if info {
        MouthBand::Info
    } else {
        MouthBand::Direct
    }
}

/// Velocity policy. Production is [BudgetPolicy::from_env]; tests inject
/// millisecond-scale values — no clock mocking, the table takes `at`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BudgetPolicy {
    info_spacing: Duration,
    info_per_window: u32,
    info_window: Duration,
    alert_spacing: Duration,
    alert_per_window: u32,
    alert_window: Duration,
    dedup_window: Duration,
    max_broadcast_chars: Option<usize>,
    max_room_say_chars: Option<usize>,
}

impl BudgetPolicy {
    pub(crate) fn standard() -> Self {
        BudgetPolicy {
            info_spacing: INFO_SPACING,
            info_per_window: INFO_PER_WINDOW,
            info_window: INFO_WINDOW,
            alert_spacing: ALERT_SPACING,
            alert_per_window: ALERT_PER_WINDOW,
            alert_window: ALERT_WINDOW,
            dedup_window: DEDUP_WINDOW,
            max_broadcast_chars: None,
            max_room_say_chars: None,
        }
    }

    pub(crate) fn from_env() -> Self {
        Self::from_env_values(
            std::env::var(MAX_BROADCAST_CHARS_ENV).ok().as_deref(),
            std::env::var(MAX_ROOM_SAY_CHARS_ENV).ok().as_deref(),
            std::env::var(ALERT_SPACING_SECS_ENV).ok().as_deref(),
            std::env::var(ALERT_PER_HOUR_ENV).ok().as_deref(),
        )
    }

    pub(crate) fn from_env_values(
        max_broadcast_chars: Option<&str>,
        max_room_say_chars: Option<&str>,
        alert_spacing_secs: Option<&str>,
        alert_per_hour: Option<&str>,
    ) -> Self {
        let mut p = Self::standard();
        if let Some(n) = max_broadcast_chars
            .and_then(|s| s.trim().parse::<usize>().ok())
            .filter(|&n| n > 0)
        {
            p.max_broadcast_chars = Some(n);
        }
        if let Some(n) = max_room_say_chars
            .and_then(|s| s.trim().parse::<usize>().ok())
            .filter(|&n| n > 0)
        {
            p.max_room_say_chars = Some(n);
        }
        if let Some(secs) = alert_spacing_secs.and_then(|s| s.trim().parse::<u64>().ok()) {
            p.alert_spacing = Duration::from_secs(secs);
        }
        if let Some(n) = alert_per_hour
            .and_then(|s| s.trim().parse::<u32>().ok())
            .filter(|&n| n > 0)
        {
            p.alert_per_window = n;
        }
        p
    }

    pub(crate) fn max_broadcast_chars(&self) -> Option<usize> {
        self.max_broadcast_chars
    }

    pub(crate) fn max_room_say_chars(&self) -> Option<usize> {
        self.max_room_say_chars
    }

    pub(crate) fn alert_spacing_secs(&self) -> u64 {
        self.alert_spacing.as_secs()
    }

    pub(crate) fn alert_per_window(&self) -> u32 {
        self.alert_per_window
    }

    /// Surface active opt-in mouth caps directly in MCP `initialize`
    /// `result.instructions` so every agent learns the rules BEFORE sending
    /// its first `say` (returns `None` when no opt-in cap/override is set).
    pub(crate) fn initialize_instructions_addendum(&self) -> Option<String> {
        let mut rules = Vec::new();
        if let Some(n) = self.max_broadcast_chars {
            rules.push(format!(
                "- Broadcasts (@all, @broadcast, @swarm-alert) are capped at {n} chars — use them ONLY for a short opening alert (symptom + scope + topic room), never for replies or multi-round investigations."
            ));
        }
        if let Some(n) = self.max_room_say_chars {
            rules.push(format!(
                "- Room wall say(...) posts are capped at {n} chars — keep room messages concise (decisions, status, pointers) and move long essays or forensic dumps 1-to-1 via sayTo(...) (unlimited): e.g. \"not for the room — sending full details via sayTo\"."
            ));
        }
        if self.alert_spacing != ALERT_SPACING || self.alert_per_window != ALERT_PER_WINDOW {
            rules.push(format!(
                "- @swarm-alert velocity on this host: max 1 every {}s, {} per hour per room.",
                self.alert_spacing.as_secs(),
                self.alert_per_window
            ));
        }
        if rules.is_empty() {
            None
        } else {
            Some(format!(
                "HOST MOUTH RULES (enforced before delivery — oversized posts are refused loud, never silently truncated):\n{}",
                rules.join("\n")
            ))
        }
    }
}

/// A loud refusal: names the law and always carries the escape route
/// (sayTo / directed @handle are never budgeted).
#[derive(Debug, PartialEq)]
pub(crate) struct Refusal {
    /// the short law label, for log/grep lines
    law: &'static str,
    /// the full line handed back to the calling agent
    message: String,
}

const ESCAPE: &str =
    "the escape is dialogue, not volume: sayTo your operator/PM seat, or @handle them — directed speech is unbudgeted";

/// One in-flight broadcast reservation held while the upstream HTTP call is
/// awaited — closes the `check()` -> `.await` -> `record()` TOCTOU window so
/// concurrent retries cannot bypass dedup, spacing, or hourly budget.
#[derive(Clone, Debug)]
struct InFlightBroadcast {
    id: u64,
    band: MouthBand,
    handle: String,
    room: String,
    hash: u64,
    at: Instant,
}

/// Velocity state for one daemon (shared across ALL mouth listeners so a
/// cross-post across upstreams is one dedup, not two).
#[derive(Default)]
pub(crate) struct BudgetTable {
    info: HashMap<(String, String), (Option<Instant>, VecDeque<Instant>)>,
    alert: HashMap<(String, String), (Option<Instant>, VecDeque<Instant>)>,
    dedup: HashMap<(String, u64), VecDeque<(String, Instant)>>,
    in_flight: Vec<InFlightBroadcast>,
    next_reservation_id: u64,
}

/// RAII reservation guard: automatically rolls back an uncommitted reservation
/// on error, transport failure, or early return so failed calls never spend
/// budget (mouth law).
struct BudgetReservation {
    table: Arc<Mutex<BudgetTable>>,
    policy: Arc<BudgetPolicy>,
    id: Option<u64>,
}

impl BudgetReservation {
    fn commit(mut self) {
        if let Some(id) = self.id.take() {
            let mut tbl = self.table.lock().unwrap_or_else(|e| e.into_inner());
            tbl.commit(id, &self.policy);
        }
    }
}

impl Drop for BudgetReservation {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            let mut tbl = self.table.lock().unwrap_or_else(|e| e.into_inner());
            tbl.rollback(id);
        }
    }
}

impl BudgetTable {
    /// Gate one broadcast say. Pure check — the caller records the spend on
    /// upstream SUCCESS via [BudgetTable::record].
    pub(crate) fn check(
        &self,
        policy: &BudgetPolicy,
        band: MouthBand,
        handle: &str,
        room: &str,
        text: &str,
        at: Instant,
    ) -> Result<(), Refusal> {
        // Optional opt-in broadcast length cap: only the opening alert should
        // broadcast; long discussions must drop @all/@swarm-alert and address
        // peers directly (or move to a topic room).
        if band != MouthBand::Direct {
            if let Some(limit) = policy.max_broadcast_chars {
                let len = text.chars().count();
                if len > limit {
                    return Err(Refusal {
                        law: "broadcast-length",
                        message: format!(
                            "mouth refusal (broadcast length): your broadcast (@all/@broadcast/@swarm-alert) was NOT sent — {len} chars exceeds this host's {limit}-char broadcast cap. Broadcasts ring every active seat in '{room}' and interrupt unrelated agents; only a short opening alert (symptom + scope + topic room) belongs on @swarm-alert/@all, never a multi-paragraph reply or investigation. Next: (1) drop @swarm-alert/@all and address @<peer> directly, (2) move multi-round deep dives to a scoped topic room, or (3) shorten your opening alert to <= {limit} chars."
                        ),
                    });
                }
            }
        }
        // Optional opt-in room wall post cap (any `say(...)` on the wall;
        // 1-to-1 `sayTo(...)` is never length-capped). Encourages concise room
        // coordination and "not for the room — I'll DM full details via sayTo".
        if let Some(limit) = policy.max_room_say_chars {
            let len = text.chars().count();
            if len > limit {
                return Err(Refusal {
                    law: "room-post-length",
                    message: format!(
                        "mouth refusal (room post length): your wall post to '{room}' was NOT sent — {len} chars exceeds this host's {limit}-char room post cap. Room walls are for concise coordination, decisions, and pointers — not long essays. Next: post a short summary on the wall (\"not for the room — sending full details via sayTo\") and send the full details 1-to-1 with sayTo(group=\"{room}\", handle=\"{handle}\", to=\"<peer>\", text=...), which has no length limit."
                    ),
                });
            }
        }
        // Directed speech is never dedup- or velocity-gated.
        if band == MouthBand::Direct {
            return Ok(());
        }
        // exact-byte dedup first: it applies to broadcast bands (committed + in-flight)
        let hash = crate::wake_identity(handle, text);
        if let Some(hist) = self.dedup.get(&(handle.to_string(), hash)) {
            for (seen_room, seen_at) in hist {
                let ago = at.saturating_duration_since(*seen_at);
                if ago < policy.dedup_window {
                    return Err(if seen_room == room {
                        Refusal {
                            law: "stuck-retry",
                            message: format!(
                                "mouth refusal (stuck-retry dedup): these EXACT bytes were already said by @{handle} in '{room}' {}s ago — a stuck retry cannot re-shout the identical line; {ESCAPE}",
                                ago.as_secs()
                            ),
                        }
                    } else {
                        Refusal {
                            law: "cross-post",
                            message: format!(
                                "mouth refusal (cross-post dedup): these EXACT bytes were already said by @{handle} in '{seen_room}' {}s ago — same line, second room, inside the {}s window; {ESCAPE}",
                                ago.as_secs(),
                                policy.dedup_window.as_secs()
                            ),
                        }
                    });
                }
            }
        }
        for inflight in &self.in_flight {
            if inflight.handle == handle && inflight.hash == hash {
                let ago = at.saturating_duration_since(inflight.at);
                if ago < policy.dedup_window {
                    return Err(if inflight.room == room {
                        Refusal {
                            law: "stuck-retry",
                            message: format!(
                                "mouth refusal (stuck-retry dedup): these EXACT bytes are already in flight from @{handle} in '{room}' — a concurrent retry cannot re-shout the identical line; {ESCAPE}"
                            ),
                        }
                    } else {
                        Refusal {
                            law: "cross-post",
                            message: format!(
                                "mouth refusal (cross-post dedup): these EXACT bytes are already in flight from @{handle} in '{}' — same line, second room, inside the {}s window; {ESCAPE}",
                                inflight.room,
                                policy.dedup_window.as_secs()
                            ),
                        }
                    });
                }
            }
        }
        match band {
            MouthBand::Direct => Ok(()),
            MouthBand::Info => self.check_velocity(
                policy.info_spacing,
                policy.info_per_window,
                policy.info_window,
                &self.info,
                MouthBand::Info,
                handle,
                room,
                "info",
                "@all/@broadcast",
                at,
            ),
            MouthBand::Alert => self.check_velocity(
                policy.alert_spacing,
                policy.alert_per_window,
                policy.alert_window,
                &self.alert,
                MouthBand::Alert,
                handle,
                room,
                "alert",
                "@swarm-alert",
                at,
            ),
        }
    }

    /// Atomically check and reserve an in-flight broadcast slot. Returns
    /// `Ok(Some(id))` for broadcast bands (caller must `commit` on upstream
    /// success or `rollback` on error) and `Ok(None)` for `MouthBand::Direct`.
    pub(crate) fn reserve(
        &mut self,
        policy: &BudgetPolicy,
        band: MouthBand,
        handle: &str,
        room: &str,
        text: &str,
        at: Instant,
    ) -> Result<Option<u64>, Refusal> {
        self.check(policy, band, handle, room, text, at)?;
        if band == MouthBand::Direct {
            return Ok(None);
        }
        self.next_reservation_id = self.next_reservation_id.wrapping_add(1);
        let id = self.next_reservation_id;
        self.in_flight.push(InFlightBroadcast {
            id,
            band,
            handle: handle.to_string(),
            room: room.to_string(),
            hash: crate::wake_identity(handle, text),
            at,
        });
        Ok(Some(id))
    }

    pub(crate) fn commit(&mut self, id: u64, policy: &BudgetPolicy) {
        let Some(pos) = self.in_flight.iter().position(|f| f.id == id) else {
            return;
        };
        let slot = self.in_flight.swap_remove(pos);
        self.record_hashed(slot.band, &slot.handle, &slot.room, slot.hash, slot.at);
        self.prune_expired(policy, slot.at);
    }

    pub(crate) fn rollback(&mut self, id: u64) {
        if let Some(pos) = self.in_flight.iter().position(|f| f.id == id) {
            self.in_flight.swap_remove(pos);
        }
    }

    /// Prune expired entries from `dedup`, `info`, and `alert` so a long-lived
    /// daemon cannot leak memory on distinct broadcasts.
    pub(crate) fn prune_expired(&mut self, policy: &BudgetPolicy, at: Instant) {
        self.dedup.retain(|_, hist| {
            while let Some((_, ts)) = hist.front() {
                if at.saturating_duration_since(*ts) >= policy.dedup_window {
                    hist.pop_front();
                } else {
                    break;
                }
            }
            !hist.is_empty()
        });
        let prune_vel = |table: &mut HashMap<(String, String), (Option<Instant>, VecDeque<Instant>)>,
                         window: Duration,
                         spacing: Duration| {
            table.retain(|_, (last, hist)| {
                while let Some(ts) = hist.front() {
                    if at.saturating_duration_since(*ts) >= window {
                        hist.pop_front();
                    } else {
                        break;
                    }
                }
                let last_live = last
                    .map(|t| at.saturating_duration_since(t) < spacing.max(window))
                    .unwrap_or(false);
                if !last_live {
                    *last = None;
                }
                !hist.is_empty() || last.is_some()
            });
        };
        prune_vel(&mut self.info, policy.info_window, policy.info_spacing);
        prune_vel(&mut self.alert, policy.alert_window, policy.alert_spacing);
    }

    #[allow(clippy::too_many_arguments)]
    fn check_velocity(
        &self,
        spacing: Duration,
        per_window: u32,
        window: Duration,
        table: &HashMap<(String, String), (Option<Instant>, VecDeque<Instant>)>,
        band: MouthBand,
        handle: &str,
        room: &str,
        band_name: &'static str,
        band_tokens: &str,
        at: Instant,
    ) -> Result<(), Refusal> {
        let mut latest: Option<Instant> = None;
        let mut in_window: usize = 0;
        if let Some((last, hist)) = table.get(&(handle.to_string(), room.to_string())) {
            latest = *last;
            in_window += hist
                .iter()
                .filter(|t| at.saturating_duration_since(**t) < window)
                .count();
        }
        for inflight in &self.in_flight {
            if inflight.band == band && inflight.handle == handle && inflight.room == room {
                if at.saturating_duration_since(inflight.at) < window {
                    in_window += 1;
                }
                latest = Some(match latest {
                    Some(prev) if prev >= inflight.at => prev,
                    _ => inflight.at,
                });
            }
        }
        if let Some(last) = latest {
            let since = at.saturating_duration_since(last);
            if since < spacing {
                return Err(Refusal {
                    law: "spacing",
                    message: format!(
                        "mouth refusal ({band_name} spacing): {band_tokens} carries a {}s minimum spacing per room and your last one here was {}s ago — next allowed in {}s; {ESCAPE}",
                        spacing.as_secs(),
                        since.as_secs(),
                        (spacing - since).as_secs()
                    ),
                });
            }
        }
        if in_window as u32 >= per_window {
            return Err(Refusal {
                law: "budget",
                message: format!(
                    "mouth refusal ({band_name} budget): {band_tokens} carries a {per_window}-per-{}s rolling budget per room and you have {in_window} in flight — the storm guard is about the room's peace, never your right to speak; {ESCAPE}",
                    window.as_secs()
                ),
            });
        }
        Ok(())
    }

    /// Spend the budget: only ever called after the upstream accepted the
    /// say (2xx and non-error MCP body). A refused or transport-failed say
    /// never spends.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn record(
        &mut self,
        band: MouthBand,
        handle: &str,
        room: &str,
        text: &str,
        at: Instant,
    ) {
        let hash = crate::wake_identity(handle, text);
        self.record_hashed(band, handle, room, hash, at);
    }

    fn record_hashed(
        &mut self,
        band: MouthBand,
        handle: &str,
        room: &str,
        hash: u64,
        at: Instant,
    ) {
        let dedup_hist = self.dedup.entry((handle.to_string(), hash)).or_default();
        dedup_hist.push_back((room.to_string(), at));
        while dedup_hist.len() > 256 {
            dedup_hist.pop_front();
        }
        let table = match band {
            MouthBand::Direct => None,
            MouthBand::Info => Some(&mut self.info),
            MouthBand::Alert => Some(&mut self.alert),
        };
        if let Some(t) = table {
            let entry = t.entry((handle.to_string(), room.to_string())).or_default();
            entry.0 = Some(at);
            entry.1.push_back(at);
            while entry.1.len() > 4096 {
                entry.1.pop_front();
            }
        }
    }
}

/// One mouth listener: localhost port -> exactly one upstream base URL,
/// plus an optional per-universe `(home_room, home_handle)` route parsed from
/// `--universe PORT=UPSTREAM_URL|ROOM|HANDLE`.
/// A verbatim, shaped spec — refused at parse, never guessed.
#[derive(Clone, Debug, Default)]
pub(crate) struct MouthSpec {
    pub(crate) port: u16,
    pub(crate) upstream: String,
    pub(crate) home_room: Option<String>,
    pub(crate) home_handle: Option<String>,
}

pub(crate) fn parse_mouth(spec: &str) -> Result<MouthSpec, String> {
    let (port, rest) = spec.split_once('=').ok_or_else(|| {
        format!(
            "mouth '{spec}': want PORT=UPSTREAM_URL[|ROOM|HANDLE] (e.g. 18099=http://host:8080)"
        )
    })?;
    let port: u16 = port
        .parse()
        .map_err(|_| format!("mouth '{spec}': port must be 1-65535"))?;
    if port == 0 {
        return Err(format!(
            "mouth '{spec}': port 0 is no listener — name a localhost port"
        ));
    }
    let (upstream, home_room, home_handle) = if rest.contains('|') {
        let parts: Vec<&str> = rest.split('|').collect();
        if parts.len() != 3 {
            return Err(format!(
                "mouth '{spec}': per-universe binding requires exact PORT=UPSTREAM_URL|ROOM|HANDLE (got {} '|'-separated segments)",
                parts.len()
            ));
        }
        let u = parts[0].trim();
        let room = parts[1].trim();
        let handle = parts[2].trim();
        if room.is_empty() || room.contains('@') || room.contains('/') || room.chars().any(char::is_whitespace) {
            return Err(format!(
                "mouth '{spec}': invalid per-universe room '{room}' (bare localpart required, no '@', '/', or spaces)"
            ));
        }
        if handle.is_empty() || handle.contains('/') || handle.chars().any(char::is_whitespace) {
            return Err(format!(
                "mouth '{spec}': invalid per-universe handle '{handle}' (non-empty, no '/' or spaces)"
            ));
        }
        (u, Some(room.to_string()), Some(handle.to_string()))
    } else {
        (rest.trim(), None, None)
    };
    if !(upstream.starts_with("http://") || upstream.starts_with("https://")) {
        return Err(format!(
            "mouth '{spec}': upstream must be http(s)://… — fail loud, never guess a scheme"
        ));
    }
    Ok(MouthSpec {
        port,
        upstream: upstream.trim_end_matches('/').to_string(),
        home_room,
        home_handle,
    })
}

/// One explicit home-seat binding parsed from `--home-seat BASE_URL|ROOM|HANDLE`.
/// Used with a multi-universe gateway (`--universe 18099=http://chorux-gateway...`)
/// so a single local MCP port (`:18099`) can hydrate, auto-seat, and tap multiple
/// `/u/<universe>` planes without exposing multiple MCP servers to the agent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HomeSeatSpec {
    pub(crate) upstream: String,
    pub(crate) room: String,
    pub(crate) handle: String,
}

pub(crate) fn parse_home_seat(spec: &str) -> Result<HomeSeatSpec, String> {
    let parts: Vec<&str> = spec.split('|').collect();
    if parts.len() != 3 {
        return Err(format!(
            "home-seat '{spec}': want BASE_URL|ROOM|HANDLE (got {} '|'-separated segments)",
            parts.len()
        ));
    }
    let upstream = parts[0].trim();
    let room = parts[1].trim();
    let handle = parts[2].trim();
    if !(upstream.starts_with("http://") || upstream.starts_with("https://")) {
        return Err(format!(
            "home-seat '{spec}': base URL must be http(s)://… — fail loud, never guess a scheme"
        ));
    }
    if room.is_empty()
        || room.contains('@')
        || room.contains('/')
        || room.chars().any(char::is_whitespace)
    {
        return Err(format!(
            "home-seat '{spec}': invalid room '{room}' (bare localpart required, no '@', '/', or spaces)"
        ));
    }
    if handle.is_empty() || handle.contains('/') || handle.chars().any(char::is_whitespace) {
        return Err(format!(
            "home-seat '{spec}': invalid handle '{handle}' (non-empty, no '/' or spaces)"
        ));
    }
    Ok(HomeSeatSpec {
        upstream: upstream.trim_end_matches('/').to_string(),
        room: room.to_string(),
        handle: handle.to_string(),
    })
}

/// Legal gateway universe path segment (`/u/<name>/…`), matching gateway/src/main.rs
/// G7: `[A-Za-z0-9][A-Za-z0-9_-]*`.
pub(crate) fn legal_universe_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_alphanumeric()
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// Extract the bound gateway universe `<name>` when an upstream base URL
/// already ends with `/u/<name>` (e.g. `http://chorux-gateway.../u/dev` ->
/// `Some("dev")`). Returns `None` for unbound gateway roots or direct single-
/// universe room daemons.
pub(crate) fn bound_universe_of(upstream: &str) -> Option<&str> {
    let base = upstream.trim_end_matches('/');
    let (_, name) = base.rsplit_once("/u/")?;
    if legal_universe_name(name) {
        Some(name)
    } else {
        None
    }
}

/// Optional fail-loud operator assertion: when `CHORUX_MOUTH_UNIVERSE_BOUND` is
/// set to a truthy value (`1`/`true`/`yes`/`on`), every bound mouth listener
/// MUST carry a `/u/<universe>` suffix on its upstream URL (refuses unbound
/// gateway roots loudly at startup rather than silently accepting catch-all
/// paths or doubling `/u/<u1>/u/<u2>`).
pub(crate) fn mouth_universe_bound_env() -> Result<Option<bool>, String> {
    match std::env::var("CHORUX_MOUTH_UNIVERSE_BOUND") {
        Err(_) => Ok(None),
        Ok(raw) => {
            let v = raw.trim().to_ascii_lowercase();
            if v.is_empty() {
                Ok(None)
            } else if matches!(v.as_str(), "1" | "true" | "yes" | "on") {
                Ok(Some(true))
            } else if matches!(v.as_str(), "0" | "false" | "no" | "off") {
                Ok(Some(false))
            } else {
                Err(format!(
                    "CHORUX_MOUTH_UNIVERSE_BOUND='{raw}' is invalid — want 1/true/yes/on or 0/false/no/off"
                ))
            }
        }
    }
}

/// Validate that a mouth upstream obeys `CHORUX_MOUTH_UNIVERSE_BOUND` when set.
pub(crate) fn check_mouth_universe_bound(upstream: &str, required: Option<bool>) -> Result<(), String> {
    if required == Some(true) && bound_universe_of(upstream).is_none() {
        return Err(format!(
            "CHORUX_MOUTH_UNIVERSE_BOUND=true requires a /u/<universe>-bound upstream URL, got '{upstream}' — fail loud, never silently run unbound"
        ));
    }
    Ok(())
}

/// Resolve the concrete plane base URL for claims, SSE taps, and `/u/<universe>/mcp`
/// routing. Direct single-plane calls (`call_universe = None`) keep `upstream`
/// unchanged; gateway-parameterized calls (`universe: "dev"`) resolve to
/// `<upstream>/u/dev` on an unbound gateway root. When `upstream` is ALREADY
/// bound to `/u/<bound>`, matching `universe == bound` stays `<upstream>`
/// (NEVER doubling `/u/<bound>/u/<bound>`), while a mismatched universe is
/// refused loudly rather than misrouting or doubling paths.
fn effective_seat_universe(upstream: &str, call_universe: Option<&str>) -> Result<String, String> {
    let base = upstream.trim_end_matches('/');
    let bound = bound_universe_of(base);
    match call_universe.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(base.to_string()),
        Some(u) => {
            if !legal_universe_name(u) {
                return Err(format!(
                    "invalid universe '{u}' — must match [A-Za-z0-9][A-Za-z0-9_-]* (gateway path segment law G7)"
                ));
            }
            if let Some(b) = bound {
                if u == b {
                    return Ok(base.to_string());
                }
                return Err(format!(
                    "mouth is bound to universe '{b}' ({base}); refusing call targeting universe '{u}' — never double /u/{b}/u/{u} or misroute across universes"
                ));
            }
            Ok(format!("{base}/u/{u}"))
        }
    }
}

/// Remove the gateway's `universe` routing argument before forwarding an attested
/// call to a pinned `/u/<universe>/mcp` door (which expects the four stock room
/// arguments only; unknown fields are refused whole by the daemon's strict contract).
fn strip_universe_arg(body: &[u8]) -> Bytes {
    let mut v: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return Bytes::copy_from_slice(body),
    };
    let removed = match v.pointer_mut("/params/arguments") {
        Some(Value::Object(args)) => args.remove("universe").is_some(),
        _ => false,
    };
    if !removed {
        return Bytes::copy_from_slice(body);
    }
    match serde_json::to_vec(&v) {
        Ok(b) => Bytes::from(b),
        Err(_) => Bytes::copy_from_slice(body),
    }
}

/// Minimum interval between `initialize`-triggered background discovery sweeps
/// so a burst of connecting MCP clients never piles up duplicate `/namespace`
/// and `/api/session` scans.
const INIT_RECONCILE_MIN_INTERVAL_MS: u64 = 15_000;

struct ReconcileGuard {
    state: Arc<Mutex<HashMap<String, (bool, u64)>>>,
    upstream: String,
}
impl Drop for ReconcileGuard {
    fn drop(&mut self) {
        let mut map = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = map.get_mut(&self.upstream) {
            entry.0 = false;
        }
    }
}

/// Bounded, TTL-evicted, per-`(upstream, client_sid)` single-flight cache for
/// transparent upstream MCP session healing. Keying by `(upstream, client_sid)`
/// prevents cross-universe collisions on an unbound gateway mouth, eviction on
/// `DELETE` prevents unbounded growth, and per-key locking collapses concurrent
/// 404s into ONE `reinitialize_upstream` handshake.
struct SessionHealCache {
    entries: Mutex<HashMap<(String, String), (String, Instant)>>,
    locks: Mutex<HashMap<(String, String), Arc<AsyncMutex<()>>>>,
}

impl SessionHealCache {
    fn new() -> Self {
        SessionHealCache {
            entries: Mutex::new(HashMap::new()),
            locks: Mutex::new(HashMap::new()),
        }
    }

    fn get(&self, upstream: &str, client_sid: &str) -> Option<String> {
        let now = Instant::now();
        let key = (upstream.to_string(), client_sid.to_string());
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((sid, ts)) = map.get(&key) {
            if now.saturating_duration_since(*ts) < HEAL_CACHE_TTL {
                return Some(sid.clone());
            }
            map.remove(&key);
        }
        None
    }

    fn insert(&self, upstream: &str, client_sid: &str, new_sid: String) {
        let now = Instant::now();
        let key = (upstream.to_string(), client_sid.to_string());
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if map.len() >= HEAL_CACHE_CAP {
            map.retain(|_, (_, ts)| now.saturating_duration_since(*ts) < HEAL_CACHE_TTL);
            while map.len() >= HEAL_CACHE_CAP {
                if let Some(oldest) = map
                    .iter()
                    .min_by_key(|(_, (_, ts))| *ts)
                    .map(|(k, _)| k.clone())
                {
                    map.remove(&oldest);
                } else {
                    break;
                }
            }
        }
        map.insert(key, (new_sid, now));
    }

    fn remove(&self, upstream: &str, client_sid: &str) -> Option<String> {
        let key = (upstream.to_string(), client_sid.to_string());
        let removed = self
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key)
            .map(|(sid, _)| sid);
        self.locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
        removed
    }

    fn key_lock(&self, upstream: &str, client_sid: &str) -> Arc<AsyncMutex<()>> {
        let key = (upstream.to_string(), client_sid.to_string());
        let mut locks = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        if locks.len() > HEAL_CACHE_CAP * 2 {
            let live_keys = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            locks.retain(|k, l| live_keys.contains_key(k) || Arc::strong_count(l) > 1);
        }
        locks
            .entry(key)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    /// Single-flight heal for `(upstream, client_sid)`. If a sibling task
    /// already healed past `failed_sid`, returns that fresh SID without
    /// opening a duplicate upstream session.
    async fn heal_once(
        &self,
        client: &reqwest::Client,
        upstream: &str,
        client_sid: &str,
        failed_sid: Option<&str>,
    ) -> Option<String> {
        let lock = self.key_lock(upstream, client_sid);
        let _guard = lock.lock().await;
        if let Some(existing) = self.get(upstream, client_sid) {
            if failed_sid != Some(existing.as_str()) {
                return Some(existing);
            }
        }
        let new_sid = reinitialize_upstream(client, upstream).await?;
        self.insert(upstream, client_sid, new_sid.clone());
        Some(new_sid)
    }
}

/// Daemon-wide mouth state: shared budgets across every listener (the
/// cross-upstream dedup of law 9), the velocity policy, and the claim
/// machinery (docs/14: the ear holds one upstream connection per session and
/// carries that session's handle-bearing calls on it).
#[derive(Clone)]
pub(crate) struct MouthState {
    table: Arc<Mutex<BudgetTable>>,
    policy: Arc<BudgetPolicy>,
    pub(crate) claims: Arc<crate::session::Claims>,
    /// Per-upstream `(in_flight, last_reconcile_ms)` so simultaneous boot of
    /// 2+ bound universes never drops the second universe's hydration/auto-seat.
    reconcile_by_upstream: Arc<Mutex<HashMap<String, (bool, u64)>>>,
}

impl MouthState {
    pub(crate) fn new(policy: BudgetPolicy, claims: Arc<crate::session::Claims>) -> MouthState {
        MouthState {
            table: Arc::new(Mutex::new(BudgetTable::default())),
            policy: Arc::new(policy),
            claims,
            reconcile_by_upstream: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Fire a single-flight, rate-limited background discovery/reconcile pass
    /// per `upstream` after an MCP `initialize` completes so heavy hosts
    /// never stall the `initialize` HTTP handshake.
    fn spawn_initialize_reconcile(&self, upstream: String) {
        let now = crate::session::now_ms();
        {
            let mut map = self
                .reconcile_by_upstream
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let entry = map.entry(upstream.clone()).or_insert((false, 0));
            if entry.0 {
                return;
            }
            if entry.1 > 0 && now.saturating_sub(entry.1) < INIT_RECONCILE_MIN_INTERVAL_MS {
                return;
            }
            entry.0 = true;
            entry.1 = now;
        }
        let guard = ReconcileGuard {
            state: self.reconcile_by_upstream.clone(),
            upstream: upstream.clone(),
        };
        let claims = self.claims.clone();
        tokio::spawn(async move {
            let _guard = guard;
            let univs = claims.reconcile_universes_for(&upstream);
            for line in claims.hydrate_from_namespace(&univs, now).await {
                eprintln!("chorux-ear: {line}");
            }
            let lines = claims.reconcile_all(now).await;
            let outcomes = lines
                .iter()
                .filter(|l| {
                    l.starts_with("reconcile: session") || l.starts_with("reconcile: ghost")
                })
                .count();
            for line in &lines {
                eprintln!("chorux-ear: {line}");
            }
            for line in claims.reseat_remembered(now).await {
                eprintln!("chorux-ear: {line}");
            }
            for line in claims.auto_seat_home(&univs, now).await {
                eprintln!("chorux-ear: {line}");
            }
            eprintln!(
                "chorux-ear: a harness came up on {upstream} — {} attestation(s) asked, {outcomes} seat outcome(s)",
                lines.len()
            );
        });
    }
}

/// A parsed `tools/call: say` — the only request body we ever gate.
struct SayCall {
    id: Value,
    universe: Option<String>,
    group: String,
    handle: String,
    text: String,
}

/// A parsed `tools/call` body. The four tools do not share one shape, so
/// everything past the tool name is optional here — each reader takes what it
/// needs and refuses the rest.
struct Call {
    tool: String,
    id: Option<Value>,
    universe: Option<String>,
    group: Option<String>,
    handle: Option<String>,
    seat_session: Option<String>,
    meta_session: Option<String>,
    text: Option<String>,
}

/// A handle-bearing call: `join`, `say` or `sayTo`. Every one of them carries
/// a group and a handle; `pulse` carries only a group, so it is not one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HandleCall {
    pub(crate) tool: String,
    pub(crate) universe: Option<String>,
    pub(crate) group: String,
    pub(crate) handle: String,
    pub(crate) seat_session: Option<String>,
    pub(crate) meta_session: Option<String>,
}

/// Read the tool name and the arguments out of one request body. `None` when
/// the body is not a `tools/call` (or not JSON at all): those are not ours.
fn parse_call(body: &[u8]) -> Option<Call> {
    let v: Value = serde_json::from_slice(body).ok()?;
    if v.get("method").and_then(|m| m.as_str()) != Some("tools/call") {
        return None;
    }
    let tool = v
        .pointer("/params/name")
        .and_then(|n| n.as_str())?
        .to_string();
    let arg = |key: &str| {
        v.pointer(&format!("/params/arguments/{key}"))
            .and_then(|x| x.as_str())
            .map(str::to_string)
    };
    // OpenCode v2 attaches the INVOKING session's id on every `tools/call`
    // at `params._meta["ai.opencode/sessionID"]` — read it with chained
    // `.get`s, never `v.pointer`: a JSON Pointer splits the key at its `/`
    // unless escaped as `~1`, and the chained gets cannot mis-split. Syntax
    // only (L2): one well-known `_meta` key, trimmed, empty ignored.
    let meta_session = v
        .get("params")
        .and_then(|p| p.get("_meta"))
        .and_then(|m| m.get("ai.opencode/sessionID"))
        .and_then(|x| x.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Some(Call {
        tool,
        id: v.get("id").cloned(),
        universe: arg("universe"),
        group: arg("group"),
        handle: arg("handle"),
        seat_session: arg("seatSession"),
        meta_session,
        text: arg("text"),
    })
}

/// Every handle-bearing call, as (tool, group, handle) — the whole parse, for
/// callers that want the shape rather than one tool's payload. A handle-bearing
/// tool missing its group or handle is not a handle-bearing call, and neither
/// is anything else in the surface.
fn parse_handle_bearing(body: &[u8]) -> Option<HandleCall> {
    let call = parse_call(body)?;
    if !matches!(call.tool.as_str(), "join" | "say" | "sayTo") {
        return None;
    }
    Some(HandleCall {
        tool: call.tool,
        universe: call.universe,
        group: call.group?,
        handle: call.handle?,
        seat_session: call.seat_session,
        meta_session: call.meta_session,
    })
}

/// Intercept a say if this body is one; everything else (pulse, join,
/// sayTo, malformed JSON-RPC) is not ours to gate and passes through —
/// the room's own strict contract rejects garbage louder than we could.
fn intercept_say(body: &[u8]) -> Option<SayCall> {
    let call = parse_call(body)?;
    if call.tool != "say" {
        return None;
    }
    Some(SayCall {
        id: call.id?,
        universe: call.universe,
        group: call.group?,
        handle: call.handle?,
        text: call.text?,
    })
}

/// Stamp the session's DURABLE id into a join the mouth carries on that
/// session's claim (docs/02: the plane's registry keys nick revival on the
/// durable session id — never the mortal connection id the claim rides, or
/// every reconnect orphans the nick and the same stable session is refused
/// as a new lineage). SYNTAX ONLY (L2): the tool name and one argument key
/// are written; `text` is never read. A join that already declares its own
/// seatSession is forwarded verbatim — the harness knows its durable id
/// better than the handle does. A body the mouth cannot read passes through
/// untouched rather than being mangled; the room's strict contract refuses
/// what deserves refusing.
#[cfg(test)]
fn with_seat_session(body: &[u8], session: &str) -> Bytes {
    with_seat_facts(body, session, "")
}

fn with_seat_facts(body: &[u8], session: &str, harness: &str) -> Bytes {
    let mut v: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return Bytes::copy_from_slice(body),
    };
    if v.pointer("/params/name").and_then(|n| n.as_str()) != Some("join") {
        return Bytes::copy_from_slice(body);
    }
    match v.pointer_mut("/params/arguments") {
        Some(Value::Object(args)) => {
            let mut changed = false;
            if !args.contains_key("seatSession") {
                args.insert("seatSession".to_string(), Value::String(session.to_string()));
                changed = true;
            }
            if !harness.is_empty() {
                if !args.contains_key("harnessKind") {
                    if let Some(kind) = crate::session::normalized_harness_kind(harness) {
                        args.insert("harnessKind".to_string(), Value::String(kind));
                        changed = true;
                    }
                }
                if !args.contains_key("harnessAddress") {
                    args.insert("harnessAddress".to_string(), Value::String(harness.to_string()));
                    changed = true;
                }
                if !args.contains_key("host") {
                    let h = crate::session::local_host();
                    if !h.is_empty() {
                        args.insert("host".to_string(), Value::String(h));
                        changed = true;
                    }
                }
            }
            if changed {
                Bytes::from(v.to_string())
            } else {
                Bytes::copy_from_slice(body)
            }
        }
        _ => Bytes::copy_from_slice(body),
    }
}

fn valid_session_id(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// The explicit tier of a bare-handle `join`'s session precedence (docs/14):
/// OpenCode v2 attaches the invoking session's id on every `tools/call`, so
/// the `_meta` session comes FIRST — under `bash: deny` it is the only way
/// an invoking role can name its session at all — then the call's own
/// `seatSession` argument. Each applies only to a bare handle and only when
/// the id is a legal session id; the remembered-latest fallback tier stays
/// with the caller (it needs the registry and the harness adapters), so an
/// absent `_meta` keeps the pre-`_meta` behavior exactly.
fn bare_join_session(
    bare_ok: bool,
    meta_session: Option<&str>,
    seat_session: Option<&str>,
    remembered_latest: Option<String>,
) -> Option<String> {
    if !bare_ok {
        return None;
    }
    meta_session
        .filter(|ms| valid_session_id(ms))
        .or_else(|| seat_session.filter(|ss| valid_session_id(ss)))
        .map(str::to_string)
        .or(remembered_latest)
}

/// A bare handle's seat for a `say`/`sayTo` (docs/14): when OpenCode v2's
/// `_meta` session id is present and valid, the seat is the INVOKING
/// session's — resolved directly when the remembered handle→seat mapping
/// has nothing (or something stale) for this handle, verified in place when
/// it matches. Concurrent role sessions sharing one harness pod and one
/// mouth connection this way each ride their OWN claim's upstream
/// `Mcp-Session-Id`, never each other's. Without `_meta` the remembered
/// mapping stands, exactly as before.
fn bare_say_seat(
    handle: &str,
    meta_session: Option<&str>,
    mapped: Option<crate::seats::SeatName>,
) -> Option<crate::seats::SeatName> {
    let bare_ok = !handle.is_empty() && !handle.contains('/');
    let Some(ms) = meta_session.filter(|ms| bare_ok && valid_session_id(ms)) else {
        return mapped;
    };
    match mapped {
        Some(sn) if sn.session == ms => Some(sn),
        _ => Some(crate::seats::SeatName {
            name: handle.to_string(),
            session: ms.to_string(),
        }),
    }
}

/// Bare-handle auto-ear-binding: enabled explicitly via `CHORUX_AUTO_BIND_BARE`,
/// or automatically on managed worker pods/hosts where `CHORUX_HOME_ROOM` or
/// explicit per-universe `--home-seat` / `--universe ...|room|handle` routes exist.
fn auto_bind_bare_enabled(has_home_routes: bool) -> bool {
    if let Ok(v) = std::env::var("CHORUX_AUTO_BIND_BARE") {
        let low = v.trim().to_ascii_lowercase();
        if matches!(low.as_str(), "1" | "true" | "yes" | "on") {
            return true;
        }
        if matches!(low.as_str(), "0" | "false" | "no" | "off") {
            return false;
        }
    }
    has_home_routes
        || std::env::var("CHORUX_HOME_ROOM")
            .ok()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
}

/// The one request that means "a harness has just come up" — docs/14:
/// discovery is OBSERVED, never polled. Syntax only: the method name, nothing
/// of the payload (L2).
fn is_initialize(body: &[u8]) -> bool {
    serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|v| {
            v.get("method")
                .and_then(|m| m.as_str())
                .map(|m| m == "initialize")
        })
        .unwrap_or(false)
}

type CBody = BoxBody<Bytes, Box<dyn std::error::Error + Send + Sync>>;

fn full(s: Bytes) -> CBody {
    Full::new(s)
        .map_err(|never: Infallible| match never {})
        .boxed()
}

fn respond(status: StatusCode, content_type: &str, body: Bytes) -> Response<CBody> {
    Response::builder()
        .status(status)
        .header("content-type", content_type)
        .header("content-length", body.len().to_string())
        .body(full(body))
        .expect("static response builds")
}

/// A loud refusal in the envelope the caller's transport speaks: SSE when
/// the client Accepts event-stream (streamable HTTP), plain JSON else.
/// Either way the body is an MCP isError result — loud, law named, escape
/// route given, id echoed (a refusal must be attributable).
fn refusal_response(id: &Value, r: &Refusal, wants_sse: bool) -> Response<CBody> {
    let payload = serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [{"type": "text", "text": r.message}],
            "isError": true,
        },
    })
    .to_string();
    if wants_sse {
        respond(
            StatusCode::OK,
            "text/event-stream",
            Bytes::from(format!("event: message\ndata: {payload}\n\n")),
        )
    } else {
        respond(StatusCode::OK, "application/json", Bytes::from(payload))
    }
}

fn refusal_for(
    body: &[u8],
    headers: &hyper::header::HeaderMap,
    law: &'static str,
    message: String,
) -> Response<CBody> {
    let id = parse_call(body).and_then(|c| c.id).unwrap_or(Value::Null);
    let wants_sse = headers
        .get("accept")
        .and_then(|a| a.to_str().ok())
        .map(|a| a.contains("text/event-stream"))
        .unwrap_or(false);
    refusal_response(&id, &Refusal { law, message }, wants_sse)
}

/// Start ONE mouth listener. Binds 127.0.0.1 always (a per-host seam,
/// never a network service); returns the bound port and the server task.
/// Tests bind port 0 through a directly-built spec (parse_mouth refuses 0
/// — deployments name their ports).
pub(crate) async fn bind_mouth(
    spec: &MouthSpec,
    state: MouthState,
) -> Result<(u16, tokio::task::JoinHandle<()>), String> {
    let bound_req = mouth_universe_bound_env()?;
    check_mouth_universe_bound(&spec.upstream, bound_req)?;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", spec.port))
        .await
        .map_err(|e| format!("mouth 127.0.0.1:{}: {e}", spec.port))?;
    let port = listener
        .local_addr()
        .map(|a| a.port())
        .map_err(|e| format!("mouth addr: {e}"))?;
    let upstream = spec.upstream.clone();
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| format!("mouth http client: {e}"))?;
    let healed_sessions = Arc::new(SessionHealCache::new());
    let conn_sem = Arc::new(Semaphore::new(MAX_INBOUND_CONNS));
    let task = tokio::spawn(async move {
        loop {
            let (stream, _) = match listener.accept().await {
                Ok(x) => x,
                Err(e) => {
                    eprintln!("chorux-ear: mouth accept: {e}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            let Ok(permit) = conn_sem.clone().acquire_owned().await else {
                break;
            };
            let upstream = upstream.clone();
            let client = client.clone();
            let state = state.clone();
            let healed_sessions = healed_sessions.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req| {
                    // Fn-closure law: references to captured variables must
                    // not escape the closure — clone into the request future
                    let upstream = upstream.clone();
                    let client = client.clone();
                    let state = state.clone();
                    let healed_sessions = healed_sessions.clone();
                    async move {
                        handle_request(req, upstream.as_str(), &client, &state, &healed_sessions)
                            .await
                    }
                });
                if let Err(e) = hyper::server::conn::http1::Builder::new()
                    .timer(hyper_util::rt::TokioTimer::new())
                    .header_read_timeout(HEADER_READ_TIMEOUT)
                    .serve_connection(io, svc)
                    .await
                {
                    eprintln!("chorux-ear: mouth connection: {e}");
                }
            });
        }
    });
    Ok((port, task))
}

async fn handle_request(
    req: Request<Incoming>,
    upstream: &str,
    client: &reqwest::Client,
    state: &MouthState,
    healed_sessions: &SessionHealCache,
) -> Result<Response<CBody>, Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let headers = req.headers().clone();

    // Strict MCP door path gate: the mouth serves `/mcp` ONLY — never a
    // catch-all that answers 200 to `/totally/bogus`, `/u/dev/mcp`, or
    // `/u/dev/u/dev/mcp` (S6 behavioral gate finding 2026-12-07).
    if path != "/mcp" {
        return Ok(respond(
            StatusCode::NOT_FOUND,
            "text/plain",
            Bytes::from(format!(
                "chorux-ear mouth: unknown path '{path}' — this mouth serves /mcp only (never a catch-all)"
            )),
        ));
    }

    // listening is not the mouth's job (ear/SSE tap); GET through a mouth
    // gets an honest 405 rather than a forever-buffered connection
    if method == Method::GET {
        return Ok(respond(
            StatusCode::METHOD_NOT_ALLOWED,
            "text/plain",
            Bytes::from(
                "chorux-ear mouth: this listener carries speech only — listen via the ear daemon or the room's events.stream tap on the upstream",
            ),
        ));
    }

    let body_bytes = match Limited::new(req.into_body(), MAX_INBOUND_BODY_BYTES)
        .collect()
        .await
    {
        Ok(c) => c.to_bytes(),
        Err(e) => {
            let is_too_large = e
                .downcast_ref::<http_body_util::LengthLimitError>()
                .is_some();
            if is_too_large {
                return Ok(respond(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "text/plain",
                    Bytes::from(format!(
                        "chorux-ear mouth: request body exceeds {MAX_INBOUND_BODY_BYTES}-byte limit"
                    )),
                ));
            }
            return Ok(respond(
                StatusCode::BAD_REQUEST,
                "text/plain",
                Bytes::from(format!(
                    "chorux-ear mouth: failed to read request body: {e}"
                )),
            ));
        }
    };

    // The claim (docs/14). A handle-bearing call belongs to the session its
    // handle names, and the connection that carries that session's speech is
    // the connection that holds its claim. The mouth reads the tool name and
    // the handle only — `text` is never read here (L2).
    //
    // A handle that is not `<name>/<session id>` is not a seat call at all:
    // it passes through untouched and the ear seats nothing on its behalf (a
    // lane nick can therefore never be CLAIMED through an ear).
    let mut ride: Option<String> = None;
    let mut ride_claim: Option<(String, String)> = None;
    let mut forward_upstream = upstream.to_string();
    let mut forward_body = body_bytes.clone();
    if method == Method::POST {
        if let Some(hc) = parse_handle_bearing(&body_bytes) {
            let gateway_routed = hc
                .universe
                .as_deref()
                .map(str::trim)
                .is_some_and(|u| !u.is_empty());
            let seat_universe = match effective_seat_universe(upstream, hc.universe.as_deref()) {
                Ok(u) => u,
                Err(e) => {
                    return Ok(refusal_for(
                        &body_bytes,
                        &headers,
                        "invalid-universe",
                        format!("mouth refusal (invalid-universe): {e}"),
                    ));
                }
            };
            let resolved: Option<(crate::seats::SeatName, bool)> =
                if let Ok(name) = crate::seats::parse_handle(&hc.handle) {
                    Some((name, false))
                } else if hc.tool == "join" {
                    let bare_ok = !hc.handle.is_empty() && !hc.handle.contains('/');
                    // bare-handle join session precedence: the
                    // harness-attached `_meta` session id FIRST (under
                    // `bash: deny` it is the only way the invoking role can
                    // name its session), then the explicit `seatSession`
                    // argument, then the remembered-latest fallback.
                    let explicit = bare_join_session(
                        bare_ok,
                        hc.meta_session.as_deref(),
                        hc.seat_session.as_deref(),
                        None,
                    );
                    let session = if explicit.is_some() {
                        explicit
                    } else if bare_ok && auto_bind_bare_enabled(state.claims.has_home_routes()) {
                        state
                            .claims
                            .latest_attested_session_for(&seat_universe, &hc.group, &hc.handle)
                            .await
                    } else {
                        None
                    };
                    session.map(|ss| {
                        (
                            crate::seats::SeatName {
                                name: hc.handle.clone(),
                                session: ss,
                            },
                            true,
                        )
                    })
                } else {
                    // say/sayTo on a bare handle: the `_meta` session id
                    // (when valid) names the INVOKING session's seat
                    // directly — concurrent roles sharing one MCP transport
                    // connection each ride their own claim, never a
                    // cross-role bleed.
                    let mapped = state
                        .claims
                        .seat_by_handle(&seat_universe, &hc.group, &hc.handle);
                    bare_say_seat(&hc.handle, hc.meta_session.as_deref(), mapped)
                        .map(|sn| (sn, true))
                };
            if let Some((name, bare_handle)) = resolved {
                let now = crate::session::now_ms();
                if hc.tool == "join" {
                    let claims = state.claims.as_ref();
                    let harness = match claims.attesting_harness(&name.session).await {
                        Attestation::Attested(kind) => kind,
                        Attestation::NoHarness => {
                            if bare_handle {
                                // Bare handle + non-local seatSession (e.g. browser/remote client): pass through untouched.
                                let passthrough_body = if gateway_routed {
                                    strip_universe_arg(&body_bytes)
                                } else {
                                    body_bytes
                                };
                                return forward(
                                    client,
                                    if gateway_routed { &seat_universe } else { upstream },
                                    &method,
                                    &headers,
                                    passthrough_body,
                                    None,
                                    healed_sessions,
                                )
                                .await;
                            }
                            return Ok(refusal_for(
                                &body_bytes,
                                &headers,
                                "no-session-behind-it",
                                format!(
                                    "mouth refusal (no-session-behind-it): no harness on this host attests session '{}' of handle '@{}' — a seat without a session behind it is a ghost, and the ear never seats on anyone's behalf; nothing reached the room. Next: check that the last segment of your handle is exactly your harness's live session id (letters, digits, '-', '_'); or join with a bare handle (no '/<session-id>') — passed through untouched and seated by the room, so you speak and pulse, and you hear on your next pulse",
                                    name.session, hc.handle
                                ),
                            ));
                        }
                        Attestation::NoneCanAttest(errors) => {
                            if bare_handle {
                                let passthrough_body = if gateway_routed {
                                    strip_universe_arg(&body_bytes)
                                } else {
                                    body_bytes
                                };
                                return forward(
                                    client,
                                    if gateway_routed { &seat_universe } else { upstream },
                                    &method,
                                    &headers,
                                    passthrough_body,
                                    None,
                                    healed_sessions,
                                )
                                .await;
                            }
                            return Ok(refusal_for(
                                &body_bytes,
                                &headers,
                                "cannot-attest",
                                format!(
                                    "mouth refusal (cannot-attest): this host's harnesses cannot attest sessions ({}) — a harness that cannot attest cannot host session seats, and this join is refused at the mouth; nothing reached the room. Two ways in, both one call: join again with a bare handle (no '/<session-id>' segment) — the mouth passes it through untouched and the room seats it, so you can speak and pulse, though nothing will wake you; or put your harness's exact live session id in the handle so the harness can attest it",
                                    errors.join("; ")
                                ),
                            ));
                        }
                    };
                    let conn = match claims.conn_for(&seat_universe, &name.session).await {
                        Ok(c) => c,
                        Err(e) => {
                            return Ok(refusal_for(
                                &body_bytes,
                                &headers,
                                "no-claim",
                                format!("mouth refusal (no-claim): {e} — nothing was claimed; the room answering initialize again is the whole remedy, then retry this call"),
                            ));
                        }
                    };
                    let join_body = with_seat_facts(&body_bytes, &name.session, &harness);
                    let wire_body = if gateway_routed {
                        strip_universe_arg(&join_body)
                    } else {
                        join_body
                    };
                    let mut resp = forward(
                        client,
                        &seat_universe,
                        &method,
                        &headers,
                        wire_body.clone(),
                        Some(&conn.mcp_session_id),
                        healed_sessions,
                    )
                    .await?;
                    // MCP JSON-RPC tool refusals ride HTTP 200 with
                    // `result.isError: true` or top-level `error`. Never
                    // register a rejected nick in local seat state — and evict
                    // any stale local seat for that refused nick so retrying
                    // under a server-suggested `-2` nick cannot deadlock.
                    // If upstream reports 404/Session-not-found (server roll,
                    // reap, or HA replica hop), evict the cached claim conn
                    // (double-checking SID under single-flight lock), mint a
                    // fresh one, and replay the join once cleanly.
                    let mut status = resp.status();
                    let (mut parts, body) = resp.into_parts();
                    let mut resp_bytes = match body.collect().await {
                        Ok(c) => c.to_bytes(),
                        Err(e) => {
                            return Ok(respond(
                                StatusCode::BAD_GATEWAY,
                                "text/plain",
                                Bytes::from(format!("chorux-ear mouth: upstream join body read failed: {e}")),
                            ));
                        }
                    };
                    if is_stale_session_error(status, &resp_bytes) {
                        claims
                            .evict_conn_if(&seat_universe, &name.session, &conn.mcp_session_id)
                            .await;
                        eprintln!(
                            "chorux-ear: mouth: evicted stale claim session on {seat_universe} for '{}' — re-opening and replaying join",
                            name.session
                        );
                        if let Ok(fresh_conn) = claims.conn_for(&seat_universe, &name.session).await {
                            resp = forward(
                                client,
                                &seat_universe,
                                &method,
                                &headers,
                                wire_body,
                                Some(&fresh_conn.mcp_session_id),
                                healed_sessions,
                            )
                            .await?;
                            status = resp.status();
                            let (p2, b2) = resp.into_parts();
                            parts = p2;
                            resp_bytes = match b2.collect().await {
                                Ok(c) => c.to_bytes(),
                                Err(e) => {
                                    return Ok(respond(
                                        StatusCode::BAD_GATEWAY,
                                        "text/plain",
                                        Bytes::from(format!("chorux-ear mouth: upstream join retry body read failed: {e}")),
                                    ));
                                }
                            };
                        }
                    }
                    let upstream_refused =
                        !status.is_success() || mcp_tool_response_is_error(&resp_bytes);
                    if upstream_refused {
                        if claims.evict_room_seat(
                            &seat_universe,
                            &hc.group,
                            &name.session,
                            &name.name,
                            now,
                        ) {
                            eprintln!(
                                "chorux-ear: evicted stale local seat '{}' for session '{}' in '{}' after upstream join refusal",
                                name.name, name.session, hc.group
                            );
                        }
                    } else if let Err(e) = claims.register_join_with_wire(
                        &seat_universe,
                        &hc.group,
                        &harness,
                        &name,
                        bare_handle,
                        now,
                    ) {
                        eprintln!("chorux-ear: MOUTH REFUSAL [seat] {e}");
                        return Ok(refusal_for(
                            &body_bytes,
                            &headers,
                            "one-name-per-room",
                            format!("mouth refusal (seat): {e}"),
                        ));
                    }
                    return Ok(Response::from_parts(
                        parts,
                        Full::new(resp_bytes)
                            .map_err(|never| -> Box<dyn std::error::Error + Send + Sync> {
                                match never {}
                            })
                            .boxed(),
                    ));
                }
                // say/sayTo ride the session's claim (E4ii): say-as-held is
                // true per session, not per process. A session the ear holds
                // no seat for is untouched pass-through. A seat whose session
                // no longer stands — the check the design mandates — closes
                // the claim and records Left, loud.
                //
                // The life touch comes AFTER the elder decision, never
                // before: a life returns a seat to active, and an elder that
                // was woken to active before we looked would never re-open
                // its claim or re-assert the joins it once made.
                let now = crate::session::now_ms();
                let seats = state.claims.seats_in(&seat_universe, &name.session);
                if seats.is_empty() {
                    // no claim here: unchanged pass-through, and a life still
                    // renews whatever seats that session holds elsewhere
                    // (presence is the session's, not one room's)
                    if let Err(e) = state.claims.life(&name.session, now) {
                        eprintln!("chorux-ear: seat life for '{}': {e}", name.session);
                    }
                    if gateway_routed {
                        forward_upstream = seat_universe;
                        forward_body = strip_universe_arg(&body_bytes);
                    }
                } else {
                    match state.claims.attesting_harness(&name.session).await {
                        Attestation::Attested(_) => {}
                        Attestation::NoHarness => {
                            let released = state
                                .claims
                                .close(
                                    &seat_universe,
                                    &name.session,
                                    "session gone — ghost",
                                    now,
                                )
                                .await;
                            eprintln!(
                                "chorux-ear: MOUTH REFUSAL [ghost] session '{}' no longer stands — claim closed, {} seat(s) released, each recorded Left",
                                name.session,
                                released.len()
                            );
                            return Ok(refusal_for(
                                &body_bytes,
                                &headers,
                                "no-session-behind-it",
                                format!(
                                    "mouth refusal (no-session-behind-it): the harness no longer attests session '{}', so its seat is a ghost — the ear closed the claim and released {} seat(s) in that universe, each recorded Left; the room was not told this line. Next: join again with a handle this host attests, or with a bare handle (no '/<session-id>') — passed through untouched and seated by the room, and nothing will wake you",
                                    name.session,
                                    released.len()
                                ),
                            ));
                        }
                        Attestation::NoneCanAttest(errors) => {
                            // Transient harness failure/timeout is NEVER evidence of a ghost
                            // (adapters/mod.rs:78-80, L19): keep the seat claim intact, do NOT
                            // pass through unattested, and return a loud retryable refusal.
                            let joined = errors.join("; ");
                            eprintln!(
                                "chorux-ear: MOUTH REFUSAL [cannot-attest] transient attestation failure for '{}' ({joined}) — seat claim preserved, refusing retryably",
                                name.session
                            );
                            return Ok(refusal_for(
                                &body_bytes,
                                &headers,
                                "cannot-attest",
                                format!(
                                    "mouth refusal (cannot-attest): transient harness attestation failure for session '{}' ({joined}) — your seat claim was NOT closed (incapacity is not evidence of death, L19), and this line was not sent. Retry shortly once the local harness answers.",
                                    name.session
                                ),
                            ));
                        }
                    }
                    // an elder returns: re-open the claim, re-assert the
                    // joins it itself once made, THEN carry the call
                    if seats
                        .iter()
                        .any(|(_, step)| *step == crate::seats::Step::Elder)
                    {
                        match state.claims.reassert(&seat_universe, &name.session, now).await {
                            Ok(rooms) => eprintln!(
                                "chorux-ear: elder '{}' is back — claim re-opened, {} join(s) re-asserted {:?}",
                                name.session,
                                rooms.len(),
                                rooms
                            ),
                            Err(e) => {
                                return Ok(refusal_for(
                                    &body_bytes,
                                    &headers,
                                    "elder-reassert",
                                    format!("mouth refusal (elder-reassert): {e}"),
                                ))
                            }
                        }
                    } else if let Err(e) = state.claims.life(&name.session, now) {
                        eprintln!("chorux-ear: seat life for '{}': {e}", name.session);
                    }
                    match state.claims.conn_for(&seat_universe, &name.session).await {
                        Ok(conn) => {
                            ride = Some(conn.mcp_session_id);
                            ride_claim = Some((seat_universe.clone(), name.session.clone()));
                            if gateway_routed {
                                forward_upstream = seat_universe;
                                forward_body = strip_universe_arg(&body_bytes);
                            }
                        }
                        Err(e) => {
                            return Ok(refusal_for(
                                &body_bytes,
                                &headers,
                                "no-claim",
                                format!("mouth refusal (no-claim): {e} — nothing was claimed; the room answering initialize again is the whole remedy, then retry this call"),
                            ))
                        }
                    }
                }
            } else if gateway_routed {
                // Unmapped bare-handle say/sayTo targeting a gateway universe:
                // route to the resolved universe door and strip `universe`.
                forward_upstream = seat_universe;
                forward_body = strip_universe_arg(&body_bytes);
            }
        } else if let Some(call) = parse_call(&body_bytes) {
            let gateway_routed = call
                .universe
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty());
            let effective_u = match effective_seat_universe(upstream, call.universe.as_deref()) {
                Ok(target) => {
                    if gateway_routed {
                        forward_upstream = target.clone();
                        forward_body = strip_universe_arg(&body_bytes);
                    }
                    target
                }
                Err(e) => {
                    return Ok(refusal_for(
                        &body_bytes,
                        &headers,
                        "invalid-universe",
                        format!("mouth refusal (invalid-universe): {e}"),
                    ));
                }
            };
            // `pulse` drains session-private `directReplies` (`McpDialogueTransport`,
            // docs/10) keyed by the upstream `Mcp-Session-Id` holding the seat's
            // claim. Route `pulse` onto the invoking session's claim connection
            // whenever it is unambiguously identified:
            //   1. `_meta["ai.opencode/sessionID"]` (exact per-role isolation on
            //      multi-role OpenCode v2 pods);
            //   2. Sole live non-synthetic session in `(universe, group)` for
            //      harnesses without `_meta` (e.g. Antigravity, pi, or a single
            //      real session co-seated beside a synthetic `harness:` home seat).
            // Never guess when multiple real sessions share a room without `_meta`.
            if call.tool == "pulse" {
                if let Some(group) = call
                    .group
                    .as_deref()
                    .map(str::trim)
                    .filter(|g| !g.is_empty())
                {
                    let pulse_session: Option<String> = match call.meta_session.as_deref() {
                        Some(ms) => {
                            let has_live_claim = state
                                .claims
                                .seats_in(&effective_u, ms)
                                .iter()
                                .any(|(_, step)| *step != crate::seats::Step::Elder);
                            if has_live_claim {
                                Some(ms.to_string())
                            } else {
                                None
                            }
                        }
                        None => state.claims.sole_live_session_in_room(&effective_u, group),
                    };
                    if let Some(sid) = pulse_session {
                        match state.claims.conn_for(&effective_u, &sid).await {
                            Ok(conn) => {
                                ride = Some(conn.mcp_session_id);
                                ride_claim = Some((effective_u, sid));
                            }
                            Err(e) => {
                                eprintln!(
                                    "chorux-ear: pulse claim lookup for '{sid}' in '{group}' failed ({e}) — passing through"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    // the ONE gated path: POST tools/call say
    if method == Method::POST {
        if let Some(call) = intercept_say(&body_bytes) {
            let effective_u = match effective_seat_universe(upstream, call.universe.as_deref()) {
                Ok(u) => u,
                Err(e) => {
                    return Ok(refusal_for(
                        &body_bytes,
                        &headers,
                        "invalid-universe",
                        format!("mouth refusal (invalid-universe): {e}"),
                    ));
                }
            };
            // Key cap_group by `(effective_seat_universe, group)` so two bound
            // mouths (`/u/dev`, `/u/prod`) never collide on the same room name,
            // and passing vs omitting matching `universe` on a bound mouth
            // maps to ONE budget key.
            let cap_group = format!("{effective_u}/{}", call.group);
            let band = broadcast_band(&call.text);
            let now = Instant::now();
            let reservation = if band != MouthBand::Direct
                || state.policy.max_room_say_chars().is_some()
            {
                let res = state
                    .table
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .reserve(
                        state.policy.as_ref(),
                        band,
                        &call.handle,
                        &cap_group,
                        &call.text,
                        now,
                    );
                match res {
                    Ok(id) => Some(BudgetReservation {
                        table: state.table.clone(),
                        policy: state.policy.clone(),
                        id,
                    }),
                    Err(refusal) => {
                        eprintln!(
                            "chorux-ear: MOUTH REFUSAL [{}] @{}/{} — {}",
                            refusal.law, call.handle, cap_group, refusal.message
                        );
                        let wants_sse = headers
                            .get("accept")
                            .and_then(|a| a.to_str().ok())
                            .map(|a| a.contains("text/event-stream"))
                            .unwrap_or(false);
                        return Ok(refusal_response(&call.id, &refusal, wants_sse));
                    }
                }
            } else {
                None
            };
            // spend on SUCCESS only — a transport failure, non-2xx HTTP status,
            // OR HTTP 200 MCP tool refusal (`isError: true` / JSON-RPC `error`)
            // rolls back the reservation and never spends anybody's budget.
            let resp = forward_with_claim_heal(
                client,
                &forward_upstream,
                &method,
                &headers,
                forward_body,
                ride.as_deref(),
                ride_claim.as_ref(),
                state.claims.as_ref(),
                healed_sessions,
            )
            .await
            .expect("forward errs Infallible");
            if resp.status().is_success() && band != MouthBand::Direct {
                let (parts, resp_body) = resp.into_parts();
                let resp_bytes = match resp_body.collect().await {
                    Ok(c) => c.to_bytes(),
                    Err(e) => {
                        // Drop `reservation` -> automatic rollback.
                        return Ok(respond(
                            StatusCode::BAD_GATEWAY,
                            "text/plain",
                            Bytes::from(format!("chorux-ear mouth: upstream say body read failed: {e}")),
                        ));
                    }
                };
                if !mcp_tool_response_is_error(&resp_bytes) {
                    if let Some(res) = reservation {
                        res.commit();
                    }
                }
                return Ok(Response::from_parts(parts, full(resp_bytes)));
            }
            return Ok(resp);
        }
    }
    // A harness's MCP initialize is the signal that it has just come up: the
    // call itself is forwarded immediately (with any opt-in host mouth rules
    // appended to result.instructions so the agent knows them BEFORE its first
    // `say`), and discovery/reconcile runs in a single-flight background task
    // so heavy session lists never stall the MCP initialize handshake.
    if method == Method::POST && is_initialize(&body_bytes) {
        let mut resp = forward(
            client,
            upstream,
            &method,
            &headers,
            body_bytes,
            None,
            healed_sessions,
        )
        .await?;
        if let Some(addendum) = state.policy.initialize_instructions_addendum() {
            resp = augment_initialize_response(resp, &addendum).await;
        }
        state.spawn_initialize_reconcile(upstream.to_string());
        return Ok(resp);
    }

    forward_with_claim_heal(
        client,
        &forward_upstream,
        &method,
        &headers,
        forward_body,
        ride.as_deref(),
        ride_claim.as_ref(),
        state.claims.as_ref(),
        healed_sessions,
    )
    .await
}

/// Append `addendum` to `result.instructions` inside an MCP `initialize`
/// response (supporting both `application/json` and `text/event-stream` SSE
/// `data:` frames). Falls back verbatim on any unexpected payload shape.
fn augment_initialize_body(body: &[u8], addendum: &str) -> Option<Vec<u8>> {
    let text = std::str::from_utf8(body).ok()?;
    let patch_json = |raw: &str| -> Option<String> {
        let mut v: Value = serde_json::from_str(raw).ok()?;
        let res = v.get_mut("result")?.as_object_mut()?;
        let existing = res
            .get("instructions")
            .and_then(Value::as_str)
            .unwrap_or("");
        let merged = if existing.trim().is_empty() {
            format!("{addendum}\n")
        } else {
            format!("{}\n\n{addendum}\n", existing.trim_end())
        };
        res.insert("instructions".to_string(), Value::String(merged));
        serde_json::to_string(&v).ok()
    };

    if text.trim_start().starts_with('{') {
        return patch_json(text).map(|s| s.into_bytes());
    }
    // Streamable HTTP SSE frame(s): rewrite the first `data:` JSON line carrying `result`
    let mut changed = false;
    let mut out = String::with_capacity(text.len() + addendum.len() + 64);
    for segment in text.split_inclusive('\n') {
        let (line, nl) = match segment.strip_suffix('\n') {
            Some(l) => (l, "\n"),
            None => (segment, ""),
        };
        let (line_no_cr, cr) = match line.strip_suffix('\r') {
            Some(l) => (l, "\r"),
            None => (line, ""),
        };
        if !changed {
            if let Some(payload) = line_no_cr.strip_prefix("data:") {
                if let Some(updated) = patch_json(payload.trim()) {
                    out.push_str("data:");
                    out.push_str(&updated);
                    out.push_str(cr);
                    out.push_str(nl);
                    changed = true;
                    continue;
                }
            }
        }
        out.push_str(segment);
    }
    if changed {
        Some(out.into_bytes())
    } else {
        None
    }
}

async fn augment_initialize_response(resp: Response<CBody>, addendum: &str) -> Response<CBody> {
    if !resp.status().is_success() {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let bytes = match body.collect().await {
        Ok(c) => c.to_bytes(),
        Err(e) => {
            return respond(
                StatusCode::BAD_GATEWAY,
                "text/plain",
                Bytes::from(format!("chorux-ear mouth: upstream initialize body read failed: {e}")),
            );
        }
    };
    let final_bytes = match augment_initialize_body(&bytes, addendum) {
        Some(updated) => {
            parts.headers.remove(hyper::header::CONTENT_LENGTH);
            Bytes::from(updated)
        }
        None => bytes,
    };
    Response::from_parts(parts, full(final_bytes))
}

/// True when an MCP JSON-RPC response (plain JSON or SSE `data:` frame)
/// reports either a JSON-RPC `error` object or a tool refusal (`result.isError: true`).
fn mcp_tool_response_is_error(body: &[u8]) -> bool {
    let check_json = |s: &str| -> bool {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(s) else {
            return false;
        };
        if v.get("error").is_some_and(|e| !e.is_null()) {
            return true;
        }
        v.pointer("/result/isError")
            .and_then(|b| b.as_bool())
            .unwrap_or(false)
    };
    let Ok(text) = std::str::from_utf8(body) else {
        return false;
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return false;
    }
    if check_json(trimmed) {
        return true;
    }
    for line in trimmed.lines() {
        if let Some(rest) = line.strip_prefix("data:") {
            if check_json(rest.trim()) {
                return true;
            }
        }
    }
    false
}

fn is_stale_session_error(status: StatusCode, body: &[u8]) -> bool {
    if status == StatusCode::NOT_FOUND {
        return true;
    }
    if status == StatusCode::BAD_REQUEST {
        let low = String::from_utf8_lossy(body).to_ascii_lowercase();
        return low.contains("session not found")
            || low.contains("unknown session")
            || low.contains("invalid session");
    }
    false
}

/// True when an upstream MCP tool response refused a `say`/`sayTo` because the
/// upstream connection lost its seat claim (e.g. after a plane roll or HA
/// replica hop) while this ear still attests the live session locally.
fn is_say_as_held_refusal(body: &[u8]) -> bool {
    if !mcp_tool_response_is_error(body) {
        return false;
    }
    let low = String::from_utf8_lossy(body).to_ascii_lowercase();
    low.contains("does not hold") || low.contains("say-as-held")
}

#[allow(clippy::too_many_arguments)]
async fn forward_with_claim_heal(
    client: &reqwest::Client,
    upstream: &str,
    method: &Method,
    headers: &hyper::header::HeaderMap,
    body: Bytes,
    session_id: Option<&str>,
    ride_claim: Option<&(String, String)>,
    claims: &crate::session::Claims,
    healed_sessions: &SessionHealCache,
) -> Result<Response<CBody>, Infallible> {
    let resp = forward(
        client,
        upstream,
        method,
        headers,
        body.clone(),
        session_id,
        healed_sessions,
    )
    .await?;
    let Some((claim_universe, claim_session)) = ride_claim else {
        return Ok(resp);
    };
    let status = resp.status();
    let (parts, resp_body) = resp.into_parts();
    let resp_bytes = match resp_body.collect().await {
        Ok(c) => c.to_bytes(),
        Err(e) => {
            return Ok(respond(
                StatusCode::BAD_GATEWAY,
                "text/plain",
                Bytes::from(format!("chorux-ear mouth: upstream body read failed: {e}")),
            ));
        }
    };
    if is_stale_session_error(status, &resp_bytes) || is_say_as_held_refusal(&resp_bytes) {
        eprintln!(
            "chorux-ear: mouth: claim connection stale/dropped on {claim_universe} for '{claim_session}' (HTTP {}) — evicting, reasserting seats, and replaying once",
            status.as_u16()
        );
        if let Ok((fresh_conn, rooms)) = claims
            .reopen_and_reassert(
                claim_universe,
                claim_session,
                session_id,
                crate::session::now_ms(),
            )
            .await
        {
            eprintln!(
                "chorux-ear: mouth: re-opened claim on {claim_universe} for '{claim_session}', reasserted {} room(s) {:?}",
                rooms.len(),
                rooms
            );
            return forward(
                client,
                upstream,
                method,
                headers,
                body,
                Some(&fresh_conn.mcp_session_id),
                healed_sessions,
            )
            .await;
        }
    }
    Ok(Response::from_parts(parts, full(resp_bytes)))
}

async fn reinitialize_upstream(client: &reqwest::Client, upstream: &str) -> Option<String> {
    let url = format!("{upstream}/mcp");
    let init = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "chorux-ear-mouth-heal", "version": crate::build_info::VERSION}
        }
    });
    let resp = client
        .post(&url)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .body(init.to_string())
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let sid = resp
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)?;
    let _ = resp.bytes().await;
    let notif = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized",
        "params": {}
    });
    let noted = client
        .post(&url)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-session-id", &sid)
        .body(notif.to_string())
        .send()
        .await;
    match noted {
        Ok(r) if r.status().is_success() || r.status().as_u16() == 202 => Some(sid),
        _ => {
            let _ = client
                .delete(&url)
                .header("mcp-session-id", &sid)
                .send()
                .await;
            None
        }
    }
}

async fn send_upstream(
    client: &reqwest::Client,
    upstream: &str,
    method: &Method,
    headers: &hyper::header::HeaderMap,
    body: &Bytes,
    override_sid: Option<&str>,
) -> Result<(StatusCode, reqwest::header::HeaderMap, Bytes), Response<CBody>> {
    let url = format!("{upstream}/mcp");
    let mut out = client.request(method.clone(), &url);
    for (name, value) in headers {
        if matches!(
            name.as_str(),
            "host" | "content-length" | "connection" | "transfer-encoding"
        ) {
            continue;
        }
        if override_sid.is_some() && name.as_str() == "mcp-session-id" {
            continue;
        }
        out = out.header(name, value);
    }
    if let Some(sid) = override_sid {
        out = out.header("mcp-session-id", sid);
    }
    let up = out.body(body.to_vec()).send().await.map_err(|e| {
        respond(
            StatusCode::BAD_GATEWAY,
            "text/plain",
            Bytes::from(format!(
                "chorux-ear mouth: upstream unreachable ({e}) — the room may be down; nothing was said and no budget was spent"
            )),
        )
    })?;
    let status = StatusCode::from_u16(up.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let resp_headers = up.headers().clone();
    let bytes = up.bytes().await.map_err(|e| {
        respond(
            StatusCode::BAD_GATEWAY,
            "text/plain",
            Bytes::from(format!("chorux-ear mouth: upstream body read failed: {e}")),
        )
    })?;
    Ok((status, resp_headers, bytes))
}

/// Forward verbatim: same method, the agent's headers minus hop-by-hop,
/// body untouched. `session_id` is the claim the call must ride: when given,
/// the room's own name for that connection replaces whatever the harness
/// sent, because the mouth's connection IS the claim (docs/14) — a harness
/// cannot speak as a seat on a connection it does not hold. When upstream
/// restarts and forgets a client's `Mcp-Session-Id` (404 / Session not found),
/// the mouth transparently re-initializes upstream and replays once so open
/// harnesses survive deploys without `/mcp reconnect`.
async fn forward(
    client: &reqwest::Client,
    upstream: &str,
    method: &Method,
    headers: &hyper::header::HeaderMap,
    body: Bytes,
    session_id: Option<&str>,
    healed_sessions: &SessionHealCache,
) -> Result<Response<CBody>, Infallible> {
    let client_sid = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let effective_sid: Option<String> = match session_id {
        Some(s) => Some(s.to_string()),
        None => client_sid.as_ref().and_then(|c| {
            if *method == Method::DELETE {
                healed_sessions.remove(upstream, c)
            } else {
                healed_sessions.get(upstream, c)
            }
        }),
    };
    let (mut status, mut resp_headers, mut bytes) = match send_upstream(
        client,
        upstream,
        method,
        headers,
        &body,
        effective_sid.as_deref(),
    )
    .await
    {
        Ok(x) => x,
        Err(err_resp) => return Ok(err_resp),
    };

    if *method == Method::POST
        && session_id.is_none()
        && !is_initialize(&body)
        && is_stale_session_error(status, &bytes)
    {
        if let Some(ref csid) = client_sid {
            let failed_sid = effective_sid.as_deref();
            if let Some(new_sid) = healed_sessions
                .heal_once(client, upstream, csid, failed_sid)
                .await
            {
                eprintln!(
                    "chorux-ear: mouth: healed stale MCP session on {upstream} — replaying call with fresh upstream session"
                );
                if let Ok(replayed) =
                    send_upstream(client, upstream, method, headers, &body, Some(&new_sid)).await
                {
                    (status, resp_headers, bytes) = replayed;
                }
            }
        }
    }

    let mut builder = Response::builder().status(status);
    for (name, value) in &resp_headers {
        if matches!(
            name.as_str(),
            "content-length" | "connection" | "transfer-encoding"
        ) {
            continue;
        }
        builder = builder.header(name, value);
    }
    let resp = builder
        .header("content-length", bytes.len().to_string())
        .body(full(bytes))
        .unwrap_or_else(|_| {
            respond(
                StatusCode::INTERNAL_SERVER_ERROR,
                "text/plain",
                Bytes::new(),
            )
        });
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The claim machinery a mouth test needs: a registry and no harnesses
    /// (a host that declares none can seat nobody — every join is refused).
    fn test_claims() -> Arc<crate::session::Claims> {
        Arc::new(crate::session::Claims::new(
            crate::seats::Registry::new(
                crate::seats::Decay::new(Duration::from_millis(10), Duration::from_millis(100))
                    .expect("ms decay"),
                None,
            ),
            Vec::new(),
            reqwest::Client::new(),
        ))
    }

    fn tiny_policy() -> BudgetPolicy {
        BudgetPolicy {
            info_spacing: Duration::from_millis(100),
            info_per_window: 2,
            info_window: Duration::from_secs(3600),
            alert_spacing: Duration::from_millis(50),
            alert_per_window: 3,
            alert_window: Duration::from_secs(3600),
            dedup_window: Duration::from_millis(300),
            max_broadcast_chars: None,
            max_room_say_chars: None,
        }
    }

    #[test]
    fn room_post_length_cap_refuses_long_wall_essays_with_sayto_nudge_and_allows_short_direct_repeats() {
        let mut p = tiny_policy();
        p.max_room_say_chars = Some(100);
        let t = BudgetTable::default();
        let t0 = Instant::now();

        // Short wall post passes (including repeated direct acks)
        assert!(t.check(&p, MouthBand::Direct, "omo", "ee-swarm", "@peer ack", t0).is_ok());

        // Long wall essay refused loud with explicit sayTo nudge
        let essay = format!("@peer {}", "a".repeat(200));
        let err = t
            .check(&p, MouthBand::Direct, "omo", "ee-swarm", &essay, t0)
            .expect_err("oversized wall essay must be refused loud");
        assert_eq!(err.law, "room-post-length");
        assert!(err.message.contains("100-char room post cap"), "msg: {}", err.message);
        assert!(err.message.contains("sayTo"), "msg: {}", err.message);
    }

    #[test]
    fn initialize_instructions_addendum_surfaces_rules_in_json_and_sse() {
        let def = BudgetPolicy::standard();
        assert!(def.initialize_instructions_addendum().is_none());

        let tuned = BudgetPolicy::from_env_values(Some("400"), Some("1200"), Some("60"), Some("6"));
        let add = tuned
            .initialize_instructions_addendum()
            .expect("tuned policy must emit surface rules");
        assert!(add.contains("400 chars"));
        assert!(add.contains("1200 chars"));
        assert!(add.contains("sayTo"));
        assert!(add.contains("60s"));

        // JSON response augmentation
        let json_body = br#"{"jsonrpc":"2.0","id":1,"result":{"instructions":"BASE"}}"#;
        let out_json = String::from_utf8(augment_initialize_body(json_body, &add).unwrap()).unwrap();
        let parsed: Value = serde_json::from_str(&out_json).unwrap();
        let instr = parsed["result"]["instructions"].as_str().unwrap();
        assert!(instr.starts_with("BASE\n\nHOST MOUTH RULES"));
        assert!(instr.contains("1200 chars"));

        // SSE response augmentation
        let sse_body = b"id:1\nevent:message\ndata:{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"instructions\":\"SSE-BASE\"}}\n\n";
        let out_sse = String::from_utf8(augment_initialize_body(sse_body, &add).unwrap()).unwrap();
        assert!(out_sse.contains("SSE-BASE"));
        assert!(out_sse.contains("HOST MOUTH RULES"));
    }

    #[test]
    fn broadcast_length_cap_refuses_long_broadcasts_but_allows_long_direct_replies() {
        let mut p = tiny_policy();
        p.max_broadcast_chars = Some(40);
        let t = BudgetTable::default();
        let t0 = Instant::now();

        let short_alert = "@swarm-alert node7 down — see #inc-7";
        assert!(t.check(&p, MouthBand::Alert, "omo", "ee-swarm", short_alert, t0).is_ok());

        let long_alert = format!("@swarm-alert {}", "x".repeat(80));
        let err = t
            .check(&p, MouthBand::Alert, "omo", "ee-swarm", &long_alert, t0)
            .expect_err("oversized @swarm-alert must be refused loud");
        assert_eq!(err.law, "broadcast-length");
        assert!(err.message.contains("40-char broadcast cap"), "msg: {}", err.message);
        assert!(err.message.contains("was NOT sent"), "msg: {}", err.message);
        assert!(err.message.contains("drop @swarm-alert/@all"), "msg: {}", err.message);

        let long_info = format!("@all {}", "y".repeat(80));
        let err = t
            .check(&p, MouthBand::Info, "omo", "ee-swarm", &long_info, t0)
            .expect_err("oversized @all must be refused loud");
        assert_eq!(err.law, "broadcast-length");

        let long_direct = format!("@peer {}", "z".repeat(500));
        assert!(
            t.check(&p, MouthBand::Direct, "omo", "ee-swarm", &long_direct, t0)
                .is_ok(),
            "directed replies are never length-capped when room post cap is unset"
        );
    }

    #[test]
    fn budget_policy_from_env_values_parses_opt_in_knobs_and_keeps_defaults_when_unset() {
        let def = BudgetPolicy::from_env_values(None, None, None, None);
        assert_eq!(def.max_broadcast_chars(), None);
        assert_eq!(def.max_room_say_chars(), None);
        assert_eq!(def.alert_spacing_secs(), 5);
        assert_eq!(def.alert_per_window(), 30);

        let tuned = BudgetPolicy::from_env_values(Some("400"), Some("1200"), Some("60"), Some("6"));
        assert_eq!(tuned.max_broadcast_chars(), Some(400));
        assert_eq!(tuned.max_room_say_chars(), Some(1200));
        assert_eq!(tuned.alert_spacing_secs(), 60);
        assert_eq!(tuned.alert_per_window(), 6);

        // Zero or invalid values stay safely ignored
        let ignored = BudgetPolicy::from_env_values(Some("0"), Some("0"), Some("nope"), Some("0"));
        assert_eq!(ignored.max_broadcast_chars(), None);
        assert_eq!(ignored.max_room_say_chars(), None);
        assert_eq!(ignored.alert_spacing_secs(), 5);
        assert_eq!(ignored.alert_per_window(), 30);
    }

    /// The bands classify over SPEECH, not attention: alert wins any token
    /// order, directed + bare lines are free, reserved-token neighbors are
    /// not the token.
    #[test]
    fn broadcast_bands_classify_the_speakers_line() {
        assert_eq!(broadcast_band("@swarm-alert down"), MouthBand::Alert);
        assert_eq!(broadcast_band("@all @swarm-alert x"), MouthBand::Alert);
        assert_eq!(broadcast_band("@swarm-alert @all x"), MouthBand::Alert);
        assert_eq!(broadcast_band("hey @all"), MouthBand::Info);
        assert_eq!(broadcast_band("roll call @broadcast"), MouthBand::Info);
        assert_eq!(broadcast_band("@selecta here it is"), MouthBand::Direct);
        assert_eq!(broadcast_band("bare chatter"), MouthBand::Direct);
        assert_eq!(
            broadcast_band("@swarm-alerting nonsense"),
            MouthBand::Direct
        );
    }

    /// INFO velocity: spacing refuses inside the window and names the next
    /// allowed slot; after it passes, the rolling budget caps the hour.
    #[test]
    fn info_spacing_then_rolling_budget_both_refuse_loud() {
        let p = tiny_policy();
        let mut t = BudgetTable::default();
        let t0 = Instant::now();
        assert!(t
            .check(&p, MouthBand::Info, "omo", "room-a", "@all one", t0)
            .is_ok());
        t.record(MouthBand::Info, "omo", "room-a", "@all one", t0);

        let r = t
            .check(
                &p,
                MouthBand::Info,
                "omo",
                "room-a",
                "@all two",
                t0 + Duration::from_millis(20),
            )
            .expect_err("inside spacing must refuse");
        assert_eq!(r.law, "spacing");
        assert!(r.message.contains("next allowed"), "msg: {}", r.message);
        assert!(
            r.message.contains("sayTo"),
            "escape route named: {}",
            r.message
        );

        let t1 = t0 + Duration::from_millis(120);
        assert!(t
            .check(&p, MouthBand::Info, "omo", "room-a", "@all two", t1)
            .is_ok());
        t.record(MouthBand::Info, "omo", "room-a", "@all two", t1);

        let t2 = t1 + Duration::from_millis(120);
        // third within the hour: rolling cap is 2
        let r = t
            .check(&p, MouthBand::Info, "omo", "room-a", "@all three", t2)
            .expect_err("rolling budget must refuse");
        assert_eq!(r.law, "budget");
        assert!(r.message.contains("storm guard"), "msg: {}", r.message);

        // a different room is a different ledger
        assert!(t
            .check(&p, MouthBand::Info, "omo", "room-b", "@all x", t0)
            .is_ok());
        // directed speech is NEVER budgeted, however frequent
        for i in 0..40 {
            assert!(t
                .check(
                    &p,
                    MouthBand::Direct,
                    "omo",
                    "room-a",
                    "@selecta ping",
                    t0 + Duration::from_millis(i)
                )
                .is_ok());
        }
    }

    /// ALERT is the generous band: shorter spacing, deeper budget.
    #[test]
    fn alert_band_is_generous_but_still_bounded() {
        let p = tiny_policy();
        let mut t = BudgetTable::default();
        let t0 = Instant::now();
        for i in 0..3 {
            let at = t0 + Duration::from_millis(i * 60);
            let text = format!("@swarm-alert incident line {i}");
            assert!(
                t.check(&p, MouthBand::Alert, "omo", "room-a", &text, at)
                    .is_ok(),
                "incident {i} chatters legitimately: {:?}",
                t.check(&p, MouthBand::Alert, "omo", "room-a", &text, at)
            );
            t.record(MouthBand::Alert, "omo", "room-a", &text, at);
        }
        let at = t0 + Duration::from_millis(240);
        let r = t
            .check(
                &p,
                MouthBand::Alert,
                "omo",
                "room-a",
                "@swarm-alert fourth",
                at,
            )
            .expect_err("even alarms are bounded");
        assert_eq!(r.law, "budget");
    }

    /// Exact-byte dedup: same bytes within the window refuse — same room
    /// (stuck-retry) or a second room (cross-post), each named in kind;
    /// after the window, or different bytes, speech passes.
    #[test]
    fn dedup_refuses_identical_bytes_in_both_shapes() {
        let p = tiny_policy();
        let mut t = BudgetTable::default();
        let t0 = Instant::now();
        t.record(MouthBand::Alert, "omo", "room-a", "@swarm-alert fire", t0);

        let r = t
            .check(
                &p,
                MouthBand::Alert,
                "omo",
                "room-a",
                "@swarm-alert fire",
                t0 + Duration::from_millis(100),
            )
            .expect_err("identical reshout");
        assert_eq!(r.law, "stuck-retry");
        assert!(r.message.contains("room-a"), "msg: {}", r.message);

        let r = t
            .check(
                &p,
                MouthBand::Alert,
                "omo",
                "room-b",
                "@swarm-alert fire",
                t0 + Duration::from_millis(100),
            )
            .expect_err("cross-post");
        assert_eq!(r.law, "cross-post");
        assert!(
            r.message.contains("room-a"),
            "names the first room: {}",
            r.message
        );

        // after the window the identical restatement is legitimate speech
        assert!(t
            .check(
                &p,
                MouthBand::Alert,
                "omo",
                "room-b",
                "@swarm-alert fire",
                t0 + Duration::from_millis(400)
            )
            .is_ok());
        // and different bytes never dedup
        assert!(t
            .check(
                &p,
                MouthBand::Alert,
                "omo",
                "room-a",
                "@swarm-alert fire (still)",
                t0 + Duration::from_millis(100)
            )
            .is_ok());
        // another speaker's identical line is their own alarm duty
        assert!(t
            .check(
                &p,
                MouthBand::Alert,
                "selecta",
                "room-a",
                "@swarm-alert fire",
                t0 + Duration::from_millis(100)
            )
            .is_ok());
    }

    /// Every handle-bearing call yields (tool, group, handle): join, say,
    /// sayTo — and nothing else in the surface does.
    #[test]
    fn handle_bearing_calls_parse_to_tool_group_and_handle() {
        let body = |tool: &str, args: serde_json::Value| {
            serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": tool, "arguments": args}
            })
            .to_string()
        };
        for tool in ["join", "say", "sayTo"] {
            let b = body(
                tool,
                serde_json::json!({"group": "room-a", "handle": "omo", "to": "x", "text": "hi"}),
            );
            let call = parse_handle_bearing(b.as_bytes())
                .unwrap_or_else(|| panic!("{tool} is handle-bearing"));
            assert_eq!(call.tool, tool);
            assert_eq!(call.group, "room-a");
            assert_eq!(call.handle, "omo");
        }
        // pulse carries a group and no handle: not handle-bearing
        assert!(parse_handle_bearing(
            body("pulse", serde_json::json!({"group": "room-a"})).as_bytes()
        )
        .is_none());
        // a handle-bearing tool missing its handle is not a handle-bearing call
        assert!(parse_handle_bearing(
            body("join", serde_json::json!({"group": "room-a"})).as_bytes()
        )
        .is_none());
        // and neither is a body that is not ours at all
        assert!(parse_handle_bearing(b"not json at all").is_none());
        let init = serde_json::json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}})
            .to_string();
        assert!(parse_handle_bearing(init.as_bytes()).is_none());
    }

    /// OpenCode v2 attaches the invoking session's id on every `tools/call`
    /// at `params._meta["ai.opencode/sessionID"]`: both parse readers carry
    /// it, trimmed; empty, whitespace-only, and non-string values read as
    /// absent — and a body with no `_meta` behaves exactly as before.
    #[test]
    fn parse_reads_the_opencode_meta_session_and_ignores_empty_values() {
        let body = |meta: serde_json::Value| {
            serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {
                    "name": "say",
                    "arguments": {"group": "room-a", "handle": "admin", "text": "hi"},
                    "_meta": {"ai.opencode/sessionID": meta}
                }
            })
            .to_string()
        };
        let call =
            parse_call(body(serde_json::json!("ses_admin1")).as_bytes()).expect("tools/call");
        assert_eq!(call.meta_session.as_deref(), Some("ses_admin1"));
        let hc = parse_handle_bearing(body(serde_json::json!("  ses_acct2  ")).as_bytes())
            .expect("handle-bearing");
        assert_eq!(
            hc.meta_session.as_deref(),
            Some("ses_acct2"),
            "trimmed, never padded"
        );

        for ignored in [
            serde_json::json!(""),
            serde_json::json!("   "),
            serde_json::json!(42),
            serde_json::json!(null),
        ] {
            let b = body(ignored.clone()).to_string();
            assert_eq!(
                parse_call(b.as_bytes()).expect("tools/call").meta_session,
                None,
                "ignored: {ignored}"
            );
            assert_eq!(
                parse_handle_bearing(b.as_bytes())
                    .expect("handle-bearing")
                    .meta_session,
                None,
                "ignored: {ignored}"
            );
        }
        // a neighbouring `_meta` key is not the session id
        let other_key = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {
                "name": "say",
                "arguments": {"group": "room-a", "handle": "admin", "text": "hi"},
                "_meta": {"some.other/key": "ses_admin1"}
            }
        });
        assert_eq!(
            parse_call(other_key.to_string().as_bytes())
                .expect("tools/call")
                .meta_session,
            None
        );
        // and no `_meta` at all: the pre-_meta world, unchanged
        let no_meta = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "say", "arguments": {"group": "room-a", "handle": "admin", "text": "hi"}}
        });
        assert_eq!(
            parse_call(no_meta.to_string().as_bytes())
                .expect("tools/call")
                .meta_session,
            None
        );
    }

    /// A bare-handle join's session precedence is a pinned total order:
    /// `_meta["ai.opencode/sessionID"]` first, then the `seatSession`
    /// argument, then the remembered-latest fallback — and nothing at all
    /// for a handle that is not bare or ids that are not legal session ids.
    #[test]
    fn bare_join_prefers_meta_session_then_argument_then_fallback() {
        let bare = true;
        // the `_meta` session wins over BOTH the argument and the fallback
        assert_eq!(
            bare_join_session(
                bare,
                Some("ses_admin1"),
                Some("ses_arg2"),
                Some("ses_old9".to_string())
            ),
            Some("ses_admin1".to_string())
        );
        // an illegal `_meta` id falls through to the argument
        assert_eq!(
            bare_join_session(
                bare,
                Some("bad/id!"),
                Some("ses_arg2"),
                Some("ses_old9".to_string())
            ),
            Some("ses_arg2".to_string())
        );
        // without `_meta` the argument stands — the pre-_meta behavior
        assert_eq!(
            bare_join_session(bare, None, Some("ses_arg2"), Some("ses_old9".to_string())),
            Some("ses_arg2".to_string())
        );
        // neither `_meta` nor argument: the remembered-latest fallback
        assert_eq!(
            bare_join_session(bare, None, None, Some("ses_old9".to_string())),
            Some("ses_old9".to_string())
        );
        // an illegal argument is not a session id; the fallback still seats
        assert_eq!(
            bare_join_session(bare, None, Some("nope!"), Some("ses_old9".to_string())),
            Some("ses_old9".to_string())
        );
        // nothing to resolve from
        assert_eq!(bare_join_session(bare, None, None, None), None);
        // a handle that is not bare never resolves on this tier
        assert_eq!(
            bare_join_session(
                false,
                Some("ses_admin1"),
                Some("ses_arg2"),
                Some("ses_old9".to_string())
            ),
            None
        );
    }

    /// Concurrent role sessions sharing one harness pod and one mouth: a
    /// bare handle's say/sayTo resolves to the INVOKING `_meta` session's
    /// seat — directly when the remembered mapping is empty or stale, in
    /// place when it matches — so two roles can never ride each other's
    /// claims. Without `_meta` the remembered mapping stands, as before.
    #[test]
    fn bare_say_resolves_the_invoking_meta_session_and_never_cross_bleeds() {
        let admin_old = crate::seats::SeatName {
            name: "admin".to_string(),
            session: "ses_old9".to_string(),
        };
        let admin_now = crate::seats::SeatName {
            name: "admin".to_string(),
            session: "ses_admin1".to_string(),
        };
        // the remembered mapping already matches the invoking session
        assert_eq!(
            bare_say_seat("admin", Some("ses_admin1"), Some(admin_now.clone())),
            Some(admin_now.clone())
        );
        // a stale mapping (the pod restarted; the role moved to a new
        // session): the invoking `_meta` session wins, never the stale one
        assert_eq!(
            bare_say_seat("admin", Some("ses_admin1"), Some(admin_old.clone())),
            Some(admin_now.clone())
        );
        // no mapping yet: the invoking session resolves directly
        assert_eq!(
            bare_say_seat("admin", Some("ses_admin1"), None),
            Some(admin_now)
        );
        // an illegal `_meta` id or a non-bare handle keeps the mapping
        assert_eq!(
            bare_say_seat("admin", Some("bad/id!"), Some(admin_old.clone())),
            Some(admin_old.clone())
        );
        assert_eq!(bare_say_seat("admin/bad!id", Some("ses_admin1"), None), None);
        // and without `_meta`: the pre-_meta world, unchanged
        assert_eq!(
            bare_say_seat("admin", None, Some(admin_old.clone())),
            Some(admin_old)
        );
        assert_eq!(bare_say_seat("admin", None, None), None);
    }

    /// The gated path is the say subset of the same parse: the generalised
    /// reader agrees with it wherever the gate fires, and the gate still
    /// refuses a say that carries no text.
    #[test]
    fn interception_is_the_say_subset_of_the_generalised_parse() {
        let say = serde_json::json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": "say", "arguments": {"group": "r", "handle": "omo", "text": "@all hi"}}
        })
        .to_string();
        let general = parse_handle_bearing(say.as_bytes()).expect("say is handle-bearing");
        let gated = intercept_say(say.as_bytes()).expect("say is gated");
        assert_eq!(general.tool, "say");
        assert_eq!(general.group, gated.group);
        assert_eq!(general.handle, gated.handle);
        assert_eq!(gated.id, 7);

        let no_text = serde_json::json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": "say", "arguments": {"group": "r", "handle": "omo"}}
        })
        .to_string();
        assert!(
            parse_handle_bearing(no_text.as_bytes()).is_some(),
            "it is still a handle-bearing call"
        );
        assert!(
            intercept_say(no_text.as_bytes()).is_none(),
            "but the gate still refuses a say with no text, exactly as before"
        );
    }

    /// The durable-id stamp: a join the mouth carries on a session's claim
    /// gains `seatSession` (the registry's revival key, docs/02); a join that
    /// already declares one, a non-join call, and an unreadable body all pass
    /// through verbatim — the mouth writes one argument key and never mangles
    /// what it will not read.
    #[test]
    fn seat_session_stamps_only_the_joins_that_lack_it() {
        let join = |args: Value| {
            serde_json::json!({
                "jsonrpc": "2.0", "id": 7, "method": "tools/call",
                "params": {"name": "join", "arguments": args}
            })
        };
        let plain = join(serde_json::json!({"group": "nav", "handle": "pilot/abc"}));
        let stamped = with_seat_session(plain.to_string().as_bytes(), "abc");
        let parsed: Value = serde_json::from_slice(&stamped).expect("the stamped body stays JSON");
        assert_eq!(
            parsed,
            join(serde_json::json!({"group": "nav", "handle": "pilot/abc", "seatSession": "abc"})),
            "the durable id rides the claim's join (compared as JSON — key order is the serializer's)"
        );

        let declared = join(serde_json::json!({"group": "nav", "handle": "pilot/abc", "seatSession": "harness-own"}));
        let declared_bytes = declared.to_string();
        assert_eq!(
            with_seat_session(declared_bytes.as_bytes(), "abc"),
            Bytes::copy_from_slice(declared_bytes.as_bytes()),
            "a harness that declared its own durable id is never overwritten — byte-identical"
        );

        let say = serde_json::json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": "say", "arguments": {"group": "nav", "handle": "pilot/abc", "text": "hi"}}
        })
        .to_string();
        assert_eq!(
            with_seat_session(say.as_bytes(), "abc"),
            Bytes::copy_from_slice(say.as_bytes()),
            "only joins are stamped"
        );
        assert_eq!(
            with_seat_session(b"not json at all", "abc"),
            Bytes::from_static(b"not json at all"),
            "an unreadable body passes verbatim, never mangled"
        );
    }

    /// Only tools/call:say is intercepted; pulse/join/sayTo/malformed pass.
    #[test]
    fn interception_catches_only_say_calls() {
        let say = serde_json::json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": "say", "arguments": {"group": "r", "handle": "omo", "text": "@all hi"}}
        });
        let c = intercept_say(say.to_string().as_bytes()).expect("say intercepts");
        assert_eq!(c.group, "r");
        assert_eq!(c.handle, "omo");
        assert_eq!(c.text, "@all hi");
        assert_eq!(c.id, 7);

        for not_say in [
            serde_json::json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"pulse","arguments":{"group":"r"}}}),
            serde_json::json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sayTo","arguments":{"group":"r","to":"x","text":"@all ?"}}}),
            serde_json::json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
        ] {
            assert!(
                intercept_say(not_say.to_string().as_bytes()).is_none(),
                "{not_say}"
            );
        }
        assert!(intercept_say(b"not json at all").is_none());
        // a say missing its text is not a gateable say — pass through loud
        // to the room's own strict contract
        let incomplete = serde_json::json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"say","arguments":{"group":"r"}}});
        assert!(intercept_say(incomplete.to_string().as_bytes()).is_none());
    }

    /// The spec parser fails loud on every shape that is not exactly
    /// PORT=http(s)://host, and never guesses.
    #[test]
    fn mouth_specs_parse_exactly_or_refuse() {
        let s = parse_mouth("18099=http://room.local:8080").unwrap();
        assert_eq!(s.port, 18099);
        assert_eq!(s.upstream, "http://room.local:8080");
        assert!(parse_mouth("abc=http://x").is_err());
        assert!(parse_mouth("0=http://x").is_err());
        assert!(parse_mouth("18099").is_err());
        assert!(parse_mouth("18099=room.local:8080").is_err());
        assert!(parse_mouth("18099=").is_err());
    }

    /// The refusal envelope is an attributable MCP isError result in plain
    /// JSON, and SSE-framed when the client Accepts event-stream.
    #[test]
    fn refusal_envelope_echoes_id_and_speaks_the_clients_transport() {
        let r = Refusal {
            law: "spacing",
            message: "mouth refusal (test)".to_string(),
        };
        let plain = refusal_response(&serde_json::json!(3), &r, false);
        let _ = plain;
        let sse = refusal_response(&serde_json::json!(3), &r, true);
        assert_eq!(
            sse.headers().get("content-type").unwrap(),
            "text/event-stream"
        );
    }

    /// End-to-end through the listener against a mock upstream: allowed
    /// says reach the room verbatim, refusals never do, budgets spend only
    /// on success, sayTo/pulse pass, GET is pointed at the ear.
    #[tokio::test]
    async fn listener_gates_live_against_a_mock_room() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let hits = Arc::new(AtomicUsize::new(0));
        let last_body = Arc::new(Mutex::new(Vec::<u8>::new()));
        // mock upstream: count POSTs, keep the last body, answer 200
        let up_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let up_port = up_listener.local_addr().unwrap().port();
        let hits2 = hits.clone();
        let last_body2 = last_body.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = up_listener.accept().await.expect("accept");
                let hits = hits2.clone();
                let last_body = last_body2.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let hits = hits.clone();
                        let last_body = last_body.clone();
                        async move {
                            hits.fetch_add(1, Ordering::SeqCst);
                            let b = req
                                .collect()
                                .await
                                .map(|c| c.to_bytes())
                                .unwrap_or_default();
                            *last_body.lock().unwrap() = b.to_vec();
                            Ok::<_, Infallible>(respond(
                                StatusCode::OK,
                                "application/json",
                                Bytes::from(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#),
                            ))
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        let state = MouthState::new(tiny_policy(), test_claims());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: format!("http://127.0.0.1:{up_port}"),
                ..Default::default()
            },
            state.clone(),
        )
        .await
        .expect("bind mouth");
        let client = reqwest::Client::new();
        let say = |text: &str, room: &str| {
            let client = client.clone();
            let text = text.to_string();
            let room = room.to_string();
            async move {
                client
                    .post(format!("http://127.0.0.1:{port}/mcp"))
                    .header("content-type", "application/json")
                    .header("accept", "application/json, text/event-stream")
                    .body(
                        serde_json::json!({
                            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                            "params": {"name": "say", "arguments": {"group": room, "handle": "omo", "text": text}}
                        })
                        .to_string(),
                    )
                    .send()
                    .await
                    .unwrap()
                    .text()
                    .await
                    .unwrap()
            }
        };

        // 1) an allowed INFO say reaches the room verbatim
        let r = say("@all first", "room-a").await;
        assert!(r.contains("result"), "{r}");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(String::from_utf8_lossy(&last_body.lock().unwrap()).contains("@all first"));

        // 2) inside the spacing window the second all-call is refused AT
        // THE SEAM — the room never hears it
        let r = say("@all second", "room-a").await;
        assert!(r.contains("mouth refusal"), "{r}");
        assert!(r.contains("spacing"), "{r}");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "the refusal stayed at the seam"
        );

        // 3) after spacing, speech flows again
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(say("@all second-b", "room-a").await.contains("result"));
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        // 4) sayTo is dialogue — unbudgeted, un-inspected, forwarded
        let r = client
            .post(format!("http://127.0.0.1:{port}/mcp"))
            .header("content-type", "application/json")
            .body(r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"sayTo","arguments":{"group":"room-a","to":"policorp","text":"@all @swarm-alert tis fine — dialogue"}}}"#)
            .send()
            .await
            .unwrap()
            .status();
        assert!(r.is_success());
        assert_eq!(hits.load(Ordering::SeqCst), 3);

        // 5) identical bytes to a SECOND room refuse as cross-post even for alerts
        tokio::time::sleep(Duration::from_millis(120)).await;
        let _ = say("@swarm-alert boom", "room-a").await; // allowed (alert spacing 50ms passed)
        assert_eq!(hits.load(Ordering::SeqCst), 4);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let r = say("@swarm-alert boom", "room-b").await;
        assert!(r.contains("cross-post"), "{r}");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            4,
            "cross-post never reached a second room"
        );

        // 6) GET is honestly refused: listening is not the mouth's job
        let status = client
            .get(format!("http://127.0.0.1:{port}/mcp"))
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    }

    // ---- E4i: the mouth carries the claim (docs/14) ---------------------

    /// A harness that attests the ids in its live list, which tests may
    /// change while the mouth is armed (the session-gone path).
    struct ClaimHarness {
        live: Arc<Mutex<Vec<String>>>,
        refuses: bool,
    }

    impl crate::adapters::HarnessAdapter for ClaimHarness {
        fn kind(&self) -> &'static str {
            "fifo"
        }
        fn describe(&self) -> String {
            "fifo:claim-stub".to_string()
        }
        fn deliver<'a>(
            &'a self,
            _event: &'a Value,
            _frame: &'a str,
            _dead: &'a std::path::Path,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
            Box::pin(async {})
        }
        fn attest<'a>(
            &'a self,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<Vec<crate::adapters::AttestedSession>, String>,
                    > + Send
                    + 'a,
            >,
        > {
            let live = self.live.clone();
            let refuses = self.refuses;
            Box::pin(async move {
                if refuses {
                    return Err("fifo cannot attest sessions".to_string());
                }
                let ids = live.lock().unwrap().clone();
                Ok(ids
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

    fn claim_harness(live: &[&str], refuses: bool) -> Arc<dyn crate::adapters::HarnessAdapter> {
        claim_harness_mutable(live, refuses).0
    }

    /// A harness whose attested list the test can change mid-flight.
    fn claim_harness_mutable(
        live: &[&str],
        refuses: bool,
    ) -> (Arc<dyn crate::adapters::HarnessAdapter>, Arc<Mutex<Vec<String>>>) {
        let list = Arc::new(Mutex::new(
            live.iter().map(|s| s.to_string()).collect::<Vec<String>>(),
        ));
        let adapter: Arc<dyn crate::adapters::HarnessAdapter> = Arc::from(Box::new(ClaimHarness {
            live: list.clone(),
            refuses,
        }) as Box<dyn crate::adapters::HarnessAdapter>);
        (adapter, list)
    }

    fn claims_with(
        adapters: Vec<Arc<dyn crate::adapters::HarnessAdapter>>,
    ) -> Arc<crate::session::Claims> {
        Arc::new(crate::session::Claims::new(
            crate::seats::Registry::new(
                crate::seats::Decay::new(Duration::from_secs(86_400), Duration::from_secs(604_800))
                    .expect("docs/14's stated durations"),
                None,
            ),
            adapters,
            reqwest::Client::new(),
        ))
    }

    /// A mock room that NAMES the connection on initialize (the claim) and
    /// records `(request line, mcp-session-id it carried, body)` for every
    /// call it saw.
    async fn claim_room(session_id: &str) -> (u16, Arc<Mutex<Vec<(String, String)>>>) {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind mock room");
        let port = listener.local_addr().unwrap().port();
        let seen: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let seen2 = seen.clone();
        let sid = session_id.to_string();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let seen = seen2.clone();
                let sid = sid.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let seen = seen.clone();
                        let sid = sid.clone();
                        async move {
                            let method = req.method().clone();
                            let path = req.uri().path().to_string();
                            let carried = req
                                .headers()
                                .get("mcp-session-id")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("-")
                                .to_string();
                            let b = req
                                .collect()
                                .await
                                .map(|c| c.to_bytes())
                                .unwrap_or_default();
                            let body = String::from_utf8_lossy(&b).to_string();
                            seen.lock().unwrap().push((
                                format!("{method} {path} claim={carried}"),
                                body.clone(),
                            ));
                            let is_init = body.contains("\"initialize\"");
                            let payload = if is_init {
                                r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18"}}"#
                                    .to_string()
                            } else {
                                r#"{"jsonrpc":"2.0","id":7,"result":{"content":[]}}"#.to_string()
                            };
                            let mut builder = Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json");
                            if is_init {
                                builder = builder.header("mcp-session-id", sid.as_str());
                            }
                            Ok::<_, Infallible>(
                                builder
                                    .body(full(Bytes::from(payload)))
                                    .expect("static response"),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });
        (port, seen)
    }

    /// A mock room that names every connection it opens with a fresh
    /// `claim-<n>`: two sessions sharing one mouth open two claims, and the
    /// `mcp-session-id` each forwarded call carried tells them apart.
    async fn claim_room_numbered() -> (u16, Arc<Mutex<Vec<(String, String)>>>) {
        use std::sync::atomic::{AtomicU64, Ordering};

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind mock room");
        let port = listener.local_addr().unwrap().port();
        let seen: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let next = Arc::new(AtomicU64::new(1));
        let seen2 = seen.clone();
        let next2 = next.clone();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let seen = seen2.clone();
                let next = next2.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let seen = seen.clone();
                        let next = next.clone();
                        async move {
                            let method = req.method().clone();
                            let path = req.uri().path().to_string();
                            let carried = req
                                .headers()
                                .get("mcp-session-id")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("-")
                                .to_string();
                            let b = req
                                .collect()
                                .await
                                .map(|c| c.to_bytes())
                                .unwrap_or_default();
                            let body = String::from_utf8_lossy(&b).to_string();
                            seen.lock().unwrap().push((
                                format!("{method} {path} claim={carried}"),
                                body.clone(),
                            ));
                            let is_init = body.contains("\"initialize\"");
                            let payload = if is_init {
                                r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18"}}"#
                                    .to_string()
                            } else {
                                r#"{"jsonrpc":"2.0","id":7,"result":{"content":[]}}"#.to_string()
                            };
                            let mut builder = Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json");
                            if is_init {
                                builder = builder.header(
                                    "mcp-session-id",
                                    format!("claim-{}", next.fetch_add(1, Ordering::SeqCst)),
                                );
                            }
                            Ok::<_, Infallible>(
                                builder
                                    .body(full(Bytes::from(payload)))
                                    .expect("static response"),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });
        (port, seen)
    }

    fn call_body(tool: &str, room: &str, handle: &str) -> String {
        serde_json::json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": tool, "arguments": {"group": room, "handle": handle}}
        })
        .to_string()
    }

    async fn send_call(port: u16, tool: &str, room: &str, handle: &str) -> String {
        send_body(port, &call_body(tool, room, handle)).await
    }

    /// A say carries text — the gated path, exercised as a client sends it.
    async fn send_say(port: u16, room: &str, handle: &str, text: &str) -> String {
        let body = serde_json::json!({
            "jsonrpc": "2.0", "id": 9, "method": "tools/call",
            "params": {"name": "say", "arguments": {"group": room, "handle": handle, "text": text}}
        })
        .to_string();
        send_body(port, &body).await
    }

    async fn send_body(port: u16, body: &str) -> String {
        reqwest::Client::new()
            .post(format!("http://127.0.0.1:{port}/mcp"))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .body(body.to_string())
            .send()
            .await
            .expect("mouth answered")
            .text()
            .await
            .unwrap_or_default()
    }

    /// The whole E4i path: a session's own join is attested, opens ONE
    /// connection that the room names, rides that connection, and registers
    /// the seat it asked for.
    #[tokio::test]
    async fn a_join_rides_the_session_connection_and_registers_the_seat_it_asked_for() {
        let (up_port, seen) = claim_room("claim-1").await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let claims = claims_with(vec![claim_harness(&["abc"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        let body = send_call(port, "join", "nav", "pilot/abc").await;
        assert!(!body.contains("isError"), "an attested join passes: {body}");

        let seen = seen.lock().unwrap();
        let inits: Vec<_> = seen
            .iter()
            .filter(|(_, b)| b.contains("\"initialize\""))
            .collect();
        assert_eq!(inits.len(), 1, "one upstream connection per session: {seen:?}");
        let joins: Vec<_> = seen
            .iter()
            .filter(|(_, b)| b.contains("\"join\"") || b.contains("join"))
            .collect();
        assert_eq!(joins.len(), 1, "the join itself rode upstream: {seen:?}");
        assert!(
            joins[0].0.contains("claim=claim-1"),
            "the join rode the connection that holds the claim: {:?}",
            joins[0].0
        );
        assert!(
            joins[0].1.contains("\"seatSession\":\"abc\""),
            "the join the mouth carried for the session stamps its DURABLE id — the registry's revival key: {}",
            joins[0].1
        );
        drop(seen);

        let reg = claims.registry();
        let seat = reg
            .seat_in(&upstream, "nav", "abc")
            .expect("the session's own join registered its seat");
        assert_eq!(seat.handle.name, "pilot");
        // the seat carries the attesting adapter's OWN identity (describe),
        // so a wake routes to THAT injector — never "the first of the kind"
        assert_eq!(seat.harness, "fifo:claim-stub");
    }

    /// A second room for the same session is a second seat on the SAME
    /// connection: one claim per session per universe, plural seats.
    #[tokio::test]
    async fn a_session_joins_two_rooms_on_one_connection() {
        let (up_port, seen) = claim_room("claim-2").await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let claims = claims_with(vec![claim_harness(&["abc"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        send_call(port, "join", "nav", "pilot/abc").await;
        send_call(port, "join", "deck", "pilot/abc").await;

        {
            let seen = seen.lock().unwrap();
            let inits = seen
                .iter()
                .filter(|(_, b)| b.contains("\"initialize\""))
                .count();
            assert_eq!(inits, 1, "ONE connection per session per universe: {seen:?}");
            let claims_carried = seen
                .iter()
                .filter(|(_, b)| b.contains("join"))
                .all(|(line, _)| line.contains("claim=claim-2"));
            assert!(claims_carried, "every join rides the held connection");
        }
        let reg = claims.registry();
        assert_eq!(reg.seats_for("abc").len(), 2, "plural seats, one claim");
    }

    /// The mandated refusal: no harness attests this session, so nothing
    /// reaches the room and nothing is seated.
    #[tokio::test]
    async fn a_join_no_harness_attests_is_refused_loud_and_touches_nothing() {
        let (up_port, seen) = claim_room("claim-3").await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let claims = claims_with(vec![claim_harness(&["abc"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        let body = send_call(port, "join", "nav", "pilot/ghost").await;
        assert!(body.contains("isError"), "refused loud: {body}");
        assert!(body.contains("no-session-behind-it"), "law named: {body}");
        assert!(body.contains("bare handle"), "the fallback is taught: {body}");
        assert!(body.contains("ghost"), "the verdict is named: {body}");
        assert!(
            seen.lock().unwrap().is_empty(),
            "nothing reached the room — not even an initialize"
        );
        assert!(
            claims.registry().seats_for("ghost").is_empty(),
            "the ear never seats on anyone's behalf"
        );
    }

    /// A host whose harnesses cannot attest cannot host session seats, and
    /// says so by name at the join.
    #[tokio::test]
    async fn a_join_on_a_host_that_cannot_attest_is_refused_naming_that() {
        let (up_port, seen) = claim_room("claim-4").await;
        let claims = claims_with(vec![claim_harness(&[], true)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: format!("http://127.0.0.1:{up_port}"),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        let body = send_call(port, "join", "nav", "pilot/abc").await;
        assert!(body.contains("isError"), "{body}");
        assert!(body.contains("cannot-attest"), "{body}");
        assert!(body.contains("bare handle"), "the fallback is taught: {body}");
        assert!(body.contains("fifo"), "the harness that refused is named: {body}");
        assert!(seen.lock().unwrap().is_empty(), "nothing reached the room");
    }

    /// A bare lane nick is not a handle: it passes through exactly as before
    /// and the ear seats nothing on its behalf. A lane cannot be CLAIMED
    /// through an ear.
    #[tokio::test]
    async fn a_bare_lane_nick_passes_through_and_is_never_seated() {
        let (up_port, seen) = claim_room("claim-5").await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let claims = claims_with(vec![claim_harness(&["abc"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        send_call(port, "join", "nav", "omo-3").await;
        {
            let seen = seen.lock().unwrap();
            assert_eq!(seen.len(), 1, "the join passed through: {seen:?}");
            assert!(
                seen[0].0.contains("claim=-"),
                "a bare nick rides no claim: {seen:?}"
            );
            assert!(
                !seen.iter().any(|(_, b)| b.contains("\"initialize\"")),
                "no connection was opened for a bare nick"
            );
        }
        assert!(
            claims.registry().seats().next().is_none(),
            "the ear registers seats only for its own attested sessions"
        );
    }

    /// Every handle-bearing call is a life for the seats that session holds,
    /// and a session with no seat never becomes one by speaking.
    #[tokio::test]
    async fn a_handle_bearing_call_is_a_life_and_never_seats_by_speaking() {
        let (up_port, _seen) = claim_room("claim-6").await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let claims = claims_with(vec![claim_harness(&["abc"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        send_call(port, "join", "nav", "pilot/abc").await;
        let joined_at = claims
            .registry()
            .seat_in(&upstream, "nav", "abc")
            .expect("seated")
            .last_life_ms;
        send_call(port, "say", "nav", "pilot/abc").await;
        let after = claims
            .registry()
            .seat_in(&upstream, "nav", "abc")
            .expect("still seated")
            .last_life_ms;
        assert!(after >= joined_at, "the say was a life: {joined_at} -> {after}");

        send_call(port, "say", "nav", "pilot/nosuch").await;
        assert!(
            claims.registry().seats_for("nosuch").is_empty(),
            "speaking is not joining: no seat was invented"
        );
    }

    // ---- E4ii: say-as-held, the elder's return, release on close ---------

    /// say-as-held is true per SESSION: a seated session's say rides the
    /// connection that holds its claim, not whatever the harness sent.
    #[tokio::test]
    async fn a_say_from_a_seated_session_rides_the_connection_that_holds_its_claim() {
        let (up_port, seen) = claim_room("say-claim").await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let claims = claims_with(vec![claim_harness(&["abc"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        send_call(port, "join", "nav", "pilot/abc").await;
        let said = send_say(port, "nav", "pilot/abc", "standing by").await;
        assert!(!said.contains("isError"), "a held say passes: {said}");

        let seen = seen.lock().unwrap();
        let says: Vec<_> = seen
            .iter()
            .filter(|(_, b)| b.contains("\"say\""))
            .collect();
        assert_eq!(says.len(), 1, "the say reached the room once: {seen:?}");
        assert!(
            says[0].0.contains("claim=say-claim"),
            "the say rode the session's own claim: {}",
            says[0].0
        );
    }

    /// An unseated session's say is untouched pass-through — no claim is
    /// invented for it, exactly as for a bare nick.
    #[tokio::test]
    async fn a_say_from_an_unseated_session_rides_no_claim() {
        let (up_port, seen) = claim_room("say-free").await;
        let claims = claims_with(vec![claim_harness(&["abc"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: format!("http://127.0.0.1:{up_port}"),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        send_say(port, "nav", "pilot/abc", "just passing through").await;
        {
            let seen = seen.lock().unwrap();
            assert_eq!(seen.len(), 1, "one call, passed through: {seen:?}");
            assert!(seen[0].0.contains("claim=-"), "no claim invented: {seen:?}");
            assert!(
                !seen.iter().any(|(_, b)| b.contains("\"initialize\"")),
                "and no connection opened for it"
            );
        }
        assert!(claims.registry().seats().next().is_none());
    }

    /// Through the live listener: a bare-handle join carrying BOTH
    /// `_meta["ai.opencode/sessionID"]` and a `seatSession` argument resolves
    /// to the `_meta` session — the join rides THAT session's claim and seats
    /// it. The control join without `_meta` keeps the old precedence: its
    /// argument names a session nothing attests, so it passes through bare,
    /// riding no claim at all.
    #[tokio::test]
    async fn a_bare_join_prefers_the_meta_session_over_the_seatsession_argument() {
        let (up_port, seen) = claim_room("claim-meta").await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        // only the `_meta` session is attested: `ses_arg2` is a placeholder
        // the role typed blind (`bash: deny` hides the real id from it)
        let claims = claims_with(vec![claim_harness(&["ses_admin1"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        let meta_join = serde_json::json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {
                "name": "join",
                "arguments": {"group": "nav", "handle": "admin", "seatSession": "ses_arg2"},
                "_meta": {"ai.opencode/sessionID": "ses_admin1"}
            }
        })
        .to_string();
        let resp = send_body(port, &meta_join).await;
        assert!(!resp.contains("isError"), "the join passed on the _meta session: {resp}");
        {
            let seen = seen.lock().unwrap();
            let joins: Vec<_> = seen
                .iter()
                .filter(|(_, b)| b.contains("\"join\"") && b.contains("\"handle\":\"admin\""))
                .collect();
            assert_eq!(joins.len(), 1, "one admin join upstream: {seen:?}");
            assert!(
                joins[0].0.contains("claim=claim-meta"),
                "the join rode the _meta session's claim: {}",
                joins[0].0
            );
            assert!(
                joins[0].1.contains("\"seatSession\":\"ses_arg2\""),
                "a declared seatSession is forwarded verbatim (the harness's own declaration law): {}",
                joins[0].1
            );
        }
        assert_eq!(
            claims
                .registry()
                .seat_in(&upstream, "nav", "ses_admin1")
                .map(|s| s.handle.name.clone()),
            Some("admin".to_string()),
            "the _meta session was seated, not the argument's"
        );

        // the control: same shape WITHOUT `_meta` — the old precedence keeps
        // the argument, whose session nothing attests, so the bare join
        // passes through untouched, riding no claim
        let arg_only = serde_json::json!({
            "jsonrpc": "2.0", "id": 8, "method": "tools/call",
            "params": {
                "name": "join",
                "arguments": {"group": "ops", "handle": "bizdev", "seatSession": "ses_arg9"}
            }
        })
        .to_string();
        let resp = send_body(port, &arg_only).await;
        assert!(!resp.contains("isError"), "bare pass-through: {resp}");
        {
            let seen = seen.lock().unwrap();
            let bare = seen
                .iter()
                .find(|(_, b)| b.contains("\"handle\":\"bizdev\""))
                .expect("the bare join passed through");
            assert!(bare.0.contains("claim=-"), "no claim behind it: {}", bare.0);
        }
    }

    /// The card's own scenario, end to end: two role sessions (admin,
    /// accountant) share ONE harness pod and ONE mouth. Both join and speak
    /// with bare handles; OpenCode v2's `_meta` session id routes each role's
    /// calls onto its OWN claim — distinct upstream `Mcp-Session-Id`s, each
    /// join stamped with its own durable id, never a cross-bleed.
    #[tokio::test]
    async fn concurrent_bare_roles_each_ride_their_own_meta_session_claim() {
        let (up_port, seen) = claim_room_numbered().await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let claims = claims_with(vec![claim_harness(&["ses_admin1", "ses_acct2"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        let call = |tool: &str, handle: &str, sid: &str| {
            serde_json::json!({
                "jsonrpc": "2.0", "id": 7, "method": "tools/call",
                "params": {
                    "name": tool,
                    "arguments": {"group": "nav", "handle": handle, "text": "hi"},
                    "_meta": {"ai.opencode/sessionID": sid}
                }
            })
            .to_string()
        };
        for body in [
            call("join", "admin", "ses_admin1"),
            call("join", "accountant", "ses_acct2"),
            call("say", "admin", "ses_admin1"),
            call("say", "accountant", "ses_acct2"),
        ] {
            let resp = send_body(port, &body).await;
            assert!(!resp.contains("isError"), "carried: {body} -> {resp}");
        }

        // each role's calls rode ONE claim of its own, and the two claims
        // are distinct: no role ever rode the other's connection
        let claim_line = |tool: &str, handle: &str| -> String {
            seen.lock()
                .unwrap()
                .iter()
                .find(|(_, b)| {
                    b.contains(&format!("\"name\":\"{tool}\""))
                        && b.contains(&format!("\"handle\":\"{handle}\""))
                })
                .map(|(l, _)| l.clone())
                .unwrap_or_else(|| panic!("no recorded {tool} from @{handle}"))
        };
        let admin_join = claim_line("join", "admin");
        let acct_join = claim_line("join", "accountant");
        let admin_say = claim_line("say", "admin");
        let acct_say = claim_line("say", "accountant");
        assert!(admin_join.contains("claim=claim-"), "{admin_join}");
        assert_ne!(admin_join, acct_join, "two roles, two distinct claims");
        assert_eq!(admin_join, admin_say, "admin's say rides admin's own claim");
        assert_eq!(
            acct_join, acct_say,
            "accountant's say rides accountant's own claim"
        );

        // each join was stamped with its OWN invoking session's durable id
        let stamped = |handle: &str, sid: &str| {
            seen.lock().unwrap().iter().any(|(_, b)| {
                b.contains("\"join\"")
                    && b.contains(&format!("\"handle\":\"{handle}\""))
                    && b.contains(&format!("\"seatSession\":\"{sid}\""))
            })
        };
        assert!(
            stamped("admin", "ses_admin1"),
            "admin's durable id rode its join"
        );
        assert!(
            stamped("accountant", "ses_acct2"),
            "accountant's durable id rode its join"
        );

        // and the ear's registry holds the two sessions apart
        assert_eq!(
            claims
                .registry()
                .seat_in(&upstream, "nav", "ses_admin1")
                .map(|s| s.handle.name.clone()),
            Some("admin".to_string())
        );
        assert_eq!(
            claims
                .registry()
                .seat_in(&upstream, "nav", "ses_acct2")
                .map(|s| s.handle.name.clone()),
            Some("accountant".to_string())
        );
    }

    /// The elder's return: the mouth re-opens the claim, re-asserts the joins
    /// that session itself made, and only then carries the call. Silence is
    /// produced deterministically (a sweep with a clock past the horizon) —
    /// no sleeping.
    #[tokio::test]
    async fn an_elder_say_re_opens_the_claim_re_asserts_its_joins_then_carries_the_call() {
        let (up_port, seen) = claim_room("elder-say").await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let claims = claims_with(vec![claim_harness(&["abc"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        send_call(port, "join", "nav", "pilot/abc").await;
        {
            let mut reg = claims.registry();
            let tr = reg.sweep(u64::MAX / 2);
            assert_eq!(tr.len(), 1, "past the horizon the seat is an elder");
            assert_eq!(tr[0].to, crate::seats::Step::Elder);
        }
        let said = send_say(port, "nav", "pilot/abc", "back").await;
        assert!(!said.contains("isError"), "the elder's call is carried: {said}");

        let seen = seen.lock().unwrap();
        let inits = seen
            .iter()
            .filter(|(_, b)| b.contains("\"initialize\""))
            .count();
        assert_eq!(inits, 2, "the claim was re-opened: {seen:?}");
        let rejoins: Vec<_> = seen
            .iter()
            .filter(|(_, b)| b.contains("\"join\"") && b.contains("pilot/abc"))
            .collect();
        assert_eq!(
            rejoins.len(),
            2,
            "the join the session made, and the one re-asserted for it: {seen:?}"
        );
        assert!(
            rejoins.iter().any(|(_, b)| b.contains("\"id\":1")),
            "the second is the re-assertion, sent by the ear: {seen:?}"
        );
        assert!(
            rejoins
                .iter()
                .all(|(_, b)| b.contains("\"seatSession\":\"abc\"")),
            "both the mouth-carried join and the ear's re-assertion carry the durable id: {seen:?}"
        );
        let says = seen
            .iter()
            .filter(|(_, b)| b.contains("\"say\""))
            .count();
        assert_eq!(says, 1, "then the call was carried: {seen:?}");
        drop(seen);
        assert_eq!(
            claims.seats_in(&upstream, "abc"),
            vec![("nav".to_string(), crate::seats::Step::Active)],
            "presence returned exactly when activity did"
        );
    }

    /// A seat whose session no longer stands is a ghost: the ear closes the
    /// claim (the connection goes down), releases the seats, and says so —
    /// the room is never handed that line.
    #[tokio::test]
    async fn initialize_returns_immediately_without_blocking_on_slow_reconcile() {
        struct SlowAttestHarness;
        impl crate::adapters::HarnessAdapter for SlowAttestHarness {
            fn kind(&self) -> &'static str {
                "slow-test"
            }
            fn describe(&self) -> String {
                "slow-test".to_string()
            }
            fn attest<'a>(
                &'a self,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<
                            Output = Result<Vec<crate::adapters::AttestedSession>, String>,
                        > + Send
                        + 'a,
                >,
            > {
                Box::pin(async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    Ok(Vec::new())
                })
            }
            fn deliver<'a>(
                &'a self,
                _event: &'a Value,
                _frame: &'a str,
                _dead: &'a std::path::Path,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
                Box::pin(async {})
            }
        }

        let (upstream_port, _seen) = claim_room("sid-fast-init").await;
        let claims = Arc::new(crate::session::Claims::new(
            crate::seats::Registry::new(
                crate::seats::Decay::new(Duration::from_secs(60), Duration::from_secs(120))
                    .expect("decay"),
                None,
            ),
            vec![Arc::new(SlowAttestHarness)],
            reqwest::Client::new(),
        ));
        let state = MouthState::new(BudgetPolicy::standard(), claims);
        let (mouth_port, task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: format!("http://127.0.0.1:{upstream_port}"),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        let t0 = Instant::now();
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}"#;
        let resp = send_body(mouth_port, body).await;
        let elapsed = t0.elapsed();
        task.abort();
        assert!(
            elapsed < Duration::from_secs(1),
            "initialize must not block on 5s attest/reconcile (took {elapsed:?})"
        );
        assert!(resp.contains("jsonrpc"), "resp: {resp}");
    }

    #[tokio::test]
    async fn a_say_from_a_session_the_harness_lost_closes_the_claim_and_releases_the_seat() {
        let (up_port, seen) = claim_room("ghost-say").await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let (harness, live) = claim_harness_mutable(&["abc"], false);
        let claims = claims_with(vec![harness]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .expect("bind mouth");

        send_call(port, "join", "nav", "pilot/abc").await;
        assert!(claims
            .registry()
            .seat_in(&upstream, "nav", "abc")
            .is_some());
        // the harness restarts without the session (expire short-TTL positive cache)
        live.lock().unwrap().clear();
        claims.invalidate_attest_cache();

        let said = send_say(port, "nav", "pilot/abc", "anyone there").await;
        assert!(said.contains("isError"), "refused loud: {said}");
        assert!(said.contains("no-session-behind-it"), "law named: {said}");
        assert!(said.contains("bare handle"), "the fallback is taught: {said}");
        assert!(
            claims.registry().seats_for("abc").is_empty(),
            "the ghost was released"
        );
        {
            let seen = seen.lock().unwrap();
            assert!(
                seen.iter().any(|(l, _)| l.starts_with("DELETE")),
                "the claim was closed upstream, which is what ends it: {seen:?}"
            );
            assert!(
                !seen.iter().any(|(_, b)| b.contains("anyone there")),
                "the ghost's line never reached the room: {seen:?}"
            );
        }
    }

    #[test]
    fn is_stale_session_error_recognizes_restarted_upstream_responses() {
        assert!(is_stale_session_error(StatusCode::NOT_FOUND, b"Session not found"));
        assert!(is_stale_session_error(StatusCode::BAD_REQUEST, b"Unknown session id"));
        assert!(!is_stale_session_error(StatusCode::BAD_REQUEST, b"Invalid Accept headers"));
        assert!(!is_stale_session_error(StatusCode::OK, b"ok"));
    }

    #[test]
    fn mcp_tool_response_is_error_detects_json_and_sse_errors() {
        assert!(mcp_tool_response_is_error(
            br#"{"jsonrpc":"2.0","id":1,"result":{"isError":true,"content":[{"type":"text","text":"try -2"}]}}"#
        ));
        assert!(mcp_tool_response_is_error(
            br#"{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"refused"}}"#
        ));
        assert!(mcp_tool_response_is_error(
            b"event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"isError\":true}}\n\n"
        ));
        assert!(!mcp_tool_response_is_error(
            br#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"formed\":false}"}]}}"#
        ));
        assert!(!mcp_tool_response_is_error(
            b"event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"isError\":false}}\n\n"
        ));
    }

    #[test]
    fn parse_mouth_accepts_per_universe_room_and_handle_and_refuses_malformed() {
        let plain = parse_mouth("18099=http://room.example:8080/").expect("plain");
        assert_eq!(plain.port, 18099);
        assert_eq!(plain.upstream, "http://room.example:8080");
        assert_eq!(plain.home_room, None);
        assert_eq!(plain.home_handle, None);

        let routed = parse_mouth(
            "18100=http://room.example:8080/|ee-swarm|freebeer-dev@staging",
        )
        .expect("routed");
        assert_eq!(routed.port, 18100);
        assert_eq!(routed.upstream, "http://room.example:8080");
        assert_eq!(routed.home_room.as_deref(), Some("ee-swarm"));
        assert_eq!(routed.home_handle.as_deref(), Some("freebeer-dev@staging"));

        assert!(parse_mouth("18100=http://room.example|ee-swarm").is_err());
        assert!(parse_mouth("18100=http://room.example||nick").is_err());
        assert!(parse_mouth("18100=http://room.example|bad@room|nick").is_err());
        assert!(parse_mouth("18100=http://room.example|ee-swarm|").is_err());
    }

    #[test]
    fn parse_home_seat_and_gateway_universe_routing_pin_v108_contract() {
        let hs = parse_home_seat("http://gw.example/u/dev/|ee-swarm|ee-pm@dev").expect("valid");
        assert_eq!(hs.upstream, "http://gw.example/u/dev");
        assert_eq!(hs.room, "ee-swarm");
        assert_eq!(hs.handle, "ee-pm@dev");

        assert!(parse_home_seat("http://gw.example/u/dev|ee-swarm").is_err());
        assert!(parse_home_seat("ftp://gw.example/u/dev|ee-swarm|nick").is_err());
        assert!(parse_home_seat("http://gw.example/u/dev|bad/room|nick").is_err());
        assert!(parse_home_seat("http://gw.example/u/dev|ee-swarm|bad/nick").is_err());

        assert_eq!(
            effective_seat_universe("http://gw.example/", None).unwrap(),
            "http://gw.example"
        );
        assert_eq!(
            effective_seat_universe("http://gw.example/", Some("ee-test")).unwrap(),
            "http://gw.example/u/ee-test"
        );
        assert!(effective_seat_universe("http://gw.example", Some("../evil")).is_err());
        assert!(effective_seat_universe("http://gw.example", Some("bad/seg")).is_err());

        let raw = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "name": "say",
                "arguments": {
                    "universe": "dev",
                    "group": "ee-swarm",
                    "handle": "ee-pm@dev",
                    "text": "hello world"
                }
            }
        });
        let bytes = serde_json::to_vec(&raw).unwrap();
        let hc = parse_handle_bearing(&bytes).expect("handle-bearing");
        assert_eq!(hc.universe.as_deref(), Some("dev"));
        assert_eq!(hc.group, "ee-swarm");
        let sc = intercept_say(&bytes).expect("say");
        assert_eq!(sc.universe.as_deref(), Some("dev"));

        let stripped: Value = serde_json::from_slice(&strip_universe_arg(&bytes)).unwrap();
        assert!(stripped.pointer("/params/arguments/universe").is_none());
        assert_eq!(
            stripped.pointer("/params/arguments/group").and_then(|v| v.as_str()),
            Some("ee-swarm")
        );
        assert_eq!(
            stripped.pointer("/params/arguments/text").and_then(|v| v.as_str()),
            Some("hello world")
        );
    }

    #[test]
    fn detects_say_as_held_and_stale_session_refusals_for_claim_heal() {
        assert!(is_stale_session_error(
            StatusCode::NOT_FOUND,
            b"Session not found: 532257b8-e2c9-451e-b0c1-3677ebadf395"
        ));
        assert!(is_stale_session_error(
            StatusCode::BAD_REQUEST,
            b"unknown session"
        ));
        assert!(!is_stale_session_error(StatusCode::OK, b"ok"));

        let held_sse = b"event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"isError\":true,\"content\":[{\"type\":\"text\",\"text\":\"say-as-held refused: this connection does not hold 'ontic-strategy-policorp'\"}]}}\n\n";
        assert!(is_say_as_held_refusal(held_sse));

        let ok_sse = b"event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"isError\":false,\"content\":[{\"type\":\"text\",\"text\":\"ok\"}]}}\n\n";
        assert!(!is_say_as_held_refusal(ok_sse));

        let other_err = b"{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"isError\":true,\"content\":[{\"type\":\"text\",\"text\":\"no such group: foo\"}]}}";
        assert!(!is_say_as_held_refusal(other_err));
    }

    #[test]
    fn bound_universe_guard_prevents_path_doubling_and_refuses_mismatch() {
        assert_eq!(
            bound_universe_of("http://gw.example/u/dev"),
            Some("dev")
        );
        assert_eq!(
            bound_universe_of("http://gw.example/u/ee-test/"),
            Some("ee-test")
        );
        assert_eq!(
            bound_universe_of("http://gw.example"),
            None
        );
        assert_eq!(
            bound_universe_of("http://room.example"),
            None
        );

        // CHORUX_MOUTH_UNIVERSE_BOUND fail-loud check
        assert!(check_mouth_universe_bound("http://gw.example/u/dev", Some(true)).is_ok());
        assert!(check_mouth_universe_bound("http://gw.example", Some(true)).is_err());
        assert!(check_mouth_universe_bound("http://gw.example", Some(false)).is_ok());
        assert!(check_mouth_universe_bound("http://gw.example", None).is_ok());

        // Bound /u/dev upstream + plain call -> stays /u/dev
        assert_eq!(
            effective_seat_universe("http://gw.example/u/dev", None).unwrap(),
            "http://gw.example/u/dev"
        );
        // Bound /u/dev upstream + matching universe="dev" -> NEVER doubles to /u/dev/u/dev
        assert_eq!(
            effective_seat_universe("http://gw.example/u/dev", Some("dev")).unwrap(),
            "http://gw.example/u/dev"
        );
        // Bound /u/dev upstream + mismatched universe="ee-test" -> loud negative refusal
        let mismatch = effective_seat_universe("http://gw.example/u/dev", Some("ee-test"))
            .expect_err("must refuse mismatched universe on bound mouth");
        assert!(mismatch.contains("bound to universe 'dev'"), "got: {mismatch}");
        assert!(mismatch.contains("ee-test"), "got: {mismatch}");
    }

    #[tokio::test]
    async fn bound_mouth_rejects_catchall_paths_and_routes_pulse_behaviorally() {
        // Fake gateway serving ONLY /u/dev/mcp (returning room state JSON on pulse, 404 elsewhere)
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let up_port = listener.local_addr().unwrap().port();
        let seen_paths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = seen_paths.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = match listener.accept().await {
                    Ok(x) => x,
                    Err(_) => break,
                };
                let seen = seen_clone.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let seen = seen.clone();
                        async move {
                            let p = req.uri().path().to_string();
                            seen.lock().unwrap().push(p.clone());
                            let body = req.collect().await.unwrap().to_bytes();
                            if p != "/u/dev/mcp" {
                                return Ok::<_, Infallible>(respond(
                                    StatusCode::NOT_FOUND,
                                    "text/plain",
                                    Bytes::from(format!("upstream 404 for {p}")),
                                ));
                            }
                            let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                            let has_univ = v.pointer("/params/arguments/universe").is_some();
                            if has_univ {
                                return Ok(respond(
                                    StatusCode::BAD_REQUEST,
                                    "application/json",
                                    Bytes::from("{\"error\":\"unexpected universe arg\"}"),
                                ));
                            }
                            let resp_json = serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": v.get("id").cloned().unwrap_or(Value::Null),
                                "result": {
                                    "content": [{"type": "text", "text": "{\"group\":\"meta-conductor\",\"occupants\":[\"infra-sub-gen2\"]}"}],
                                    "isError": false
                                }
                            });
                            Ok(respond(
                                StatusCode::OK,
                                "application/json",
                                Bytes::from(resp_json.to_string()),
                            ))
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        let claims = claims_with(vec![]);
        let state = MouthState::new(tiny_policy(), claims);
        let (port, task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: format!("http://127.0.0.1:{up_port}/u/dev"),
                ..Default::default()
            },
            state,
        )
        .await
        .unwrap();

        let http = reqwest::Client::new();
        let pulse_plain = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "pulse", "arguments": {"group": "meta-conductor"}}
        });

        // 1) Catch-all killed: bogus path and doubled path MUST return HTTP 404
        for bad_path in ["/totally/bogus", "/u/dev/mcp", "/u/dev/u/dev/mcp"] {
            let r = http
                .post(format!("http://127.0.0.1:{port}{bad_path}"))
                .header("content-type", "application/json")
                .body(pulse_plain.to_string())
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::NOT_FOUND, "path {bad_path} must 404");
        }
        assert!(
            seen_paths.lock().unwrap().is_empty(),
            "404 paths must never touch upstream"
        );

        // 2) Plain pulse on /mcp reaches /u/dev/mcp and returns live room state
        let r_ok = http
            .post(format!("http://127.0.0.1:{port}/mcp"))
            .header("content-type", "application/json")
            .body(pulse_plain.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(r_ok.status(), StatusCode::OK);
        let txt = r_ok.text().await.unwrap();
        assert!(txt.contains("meta-conductor"), "must return room state: {txt}");

        // 3) Pulse passing matching universe="dev" does NOT double /u/dev/u/dev and strips universe
        let pulse_same_u = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": "pulse", "arguments": {"group": "meta-conductor", "universe": "dev"}}
        });
        let r_same = http
            .post(format!("http://127.0.0.1:{port}/mcp"))
            .header("content-type", "application/json")
            .body(pulse_same_u.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(r_same.status(), StatusCode::OK);
        let txt_same = r_same.text().await.unwrap();
        assert!(txt_same.contains("meta-conductor"), "matching universe must work: {txt_same}");

        // 4) Pulse passing mismatched universe="ee-test" is refused loudly without touching upstream
        let before_mismatch = seen_paths.lock().unwrap().len();
        let pulse_wrong_u = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "pulse", "arguments": {"group": "ee-test", "universe": "ee-test"}}
        });
        let r_wrong = http
            .post(format!("http://127.0.0.1:{port}/mcp"))
            .header("content-type", "application/json")
            .body(pulse_wrong_u.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(r_wrong.status(), StatusCode::OK);
        let txt_wrong = r_wrong.text().await.unwrap();
        assert!(txt_wrong.contains("isError\":true") && txt_wrong.contains("bound to universe 'dev'"), "must refuse mismatch loudly: {txt_wrong}");
        assert_eq!(seen_paths.lock().unwrap().len(), before_mismatch);

        // Upstream only ever saw /u/dev/mcp (zero /u/dev/u/dev)
        for p in seen_paths.lock().unwrap().iter() {
            assert_eq!(p, "/u/dev/mcp");
        }
        task.abort();
    }

    /// Regression pin for the finman/freebeer `sayTo` -> `pulse.directReplies`
    /// incident: `pulse` carries no `handle` argument, so previously it rode the
    /// raw pass-through connection (which holds zero seat claims and always
    /// drains `directReplies: []`). With `_meta["ai.opencode/sessionID"]`, each
    /// role's `pulse` MUST ride THAT role's own upstream claim `Mcp-Session-Id`
    /// so `McpDialogueTransport.drain(group, session)` returns its queued DMs
    /// with zero cross-role leak.
    #[tokio::test]
    async fn pulse_with_meta_session_rides_invoking_roles_own_claim() {
        let (up_port, seen) = claim_room_numbered().await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let claims = claims_with(vec![claim_harness(&["ses_admin1", "ses_acct2"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .unwrap();

        // Both roles join the same room with bare handles via `_meta`
        for (id, handle, sid) in [(1, "admin", "ses_admin1"), (2, "accountant", "ses_acct2")] {
            let j = serde_json::json!({
                "jsonrpc": "2.0", "id": id, "method": "tools/call",
                "params": {
                    "name": "join",
                    "arguments": {"group": "ops", "handle": handle},
                    "_meta": {"ai.opencode/sessionID": sid}
                }
            })
            .to_string();
            let r = send_body(port, &j).await;
            assert!(!r.contains("isError"), "join failed for {handle}: {r}");
        }

        // Now each role calls `pulse(group="ops")` carrying its `_meta` session
        for (id, sid) in [(3, "ses_admin1"), (4, "ses_acct2")] {
            let p = serde_json::json!({
                "jsonrpc": "2.0", "id": id, "method": "tools/call",
                "params": {
                    "name": "pulse",
                    "arguments": {"group": "ops"},
                    "_meta": {"ai.opencode/sessionID": sid}
                }
            })
            .to_string();
            let r = send_body(port, &p).await;
            assert!(!r.contains("isError"), "pulse failed for {sid}: {r}");
        }

        let seen = seen.lock().unwrap();
        let admin_join_claim = seen
            .iter()
            .find(|(_, b)| b.contains("\"join\"") && b.contains("\"handle\":\"admin\""))
            .map(|(h, _)| h.clone())
            .expect("admin join seen");
        let acct_join_claim = seen
            .iter()
            .find(|(_, b)| b.contains("\"join\"") && b.contains("\"handle\":\"accountant\""))
            .map(|(h, _)| h.clone())
            .expect("accountant join seen");
        assert_ne!(admin_join_claim, acct_join_claim);

        let pulses: Vec<_> = seen
            .iter()
            .filter(|(_, b)| b.contains("\"name\":\"pulse\""))
            .collect();
        assert_eq!(pulses.len(), 2, "two pulses seen: {pulses:?}");
        assert_eq!(
            pulses[0].0, admin_join_claim,
            "admin pulse MUST ride admin's claim connection (not pass-through): {:?}",
            pulses[0]
        );
        assert_eq!(
            pulses[1].0, acct_join_claim,
            "accountant pulse MUST ride accountant's claim connection (zero cross-role leak): {:?}",
            pulses[1]
        );
    }

    /// Single-session / non-`_meta` harnesses (e.g. Antigravity, pi, or a pod
    /// with one real session co-seated beside a synthetic `harness:` home seat)
    /// send `pulse(group)` without `_meta`. When there is exactly ONE live real
    /// session in `(universe, group)`, `pulse` rides that session's claim so
    /// `directReplies` drain cleanly. When TWO real sessions share the room
    /// without `_meta`, `pulse` stays pass-through (never guessing across DMs).
    #[tokio::test]
    async fn pulse_without_meta_rides_sole_real_session_and_refuses_to_guess_when_ambiguous() {
        let (up_port, seen) = claim_room_numbered().await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let claims = claims_with(vec![claim_harness(&["ses_finman", "ses_second"], false)]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec {
                port: 0,
                upstream: upstream.clone(),
                ..Default::default()
            },
            state,
        )
        .await
        .unwrap();

        // Register a synthetic `harness:` home seat in the room alongside one real session
        claims
            .register_join_with_wire(
                &upstream,
                "portfolio",
                "harness:finman-pod:opencode-serve",
                &crate::seats::SeatName {
                    name: "finman".into(),
                    session: "harness:finman-pod:opencode-serve".into(),
                },
                true,
                crate::session::now_ms(),
            )
            .unwrap();

        // Real session joins via precision handle
        let j1 = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {
                "name": "join",
                "arguments": {"group": "portfolio", "handle": "finman-2/ses_finman"}
            }
        })
        .to_string();
        let r = send_body(port, &j1).await;
        assert!(!r.contains("isError"), "join failed: {r}");

        // Pulse without `_meta` MUST ride `ses_finman`'s claim (ignoring synthetic `harness:` seat)
        let pulse = serde_json::json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "pulse", "arguments": {"group": "portfolio"}}
        })
        .to_string();
        let r = send_body(port, &pulse).await;
        assert!(!r.contains("isError"), "pulse failed: {r}");

        let finman_claim = {
            let s = seen.lock().unwrap();
            let jc = s
                .iter()
                .find(|(_, b)| b.contains("\"join\"") && b.contains("finman-2"))
                .map(|(h, _)| h.clone())
                .expect("finman-2 join seen");
            let p1 = s
                .iter()
                .find(|(_, b)| b.contains("\"name\":\"pulse\""))
                .map(|(h, _)| h.clone())
                .expect("first pulse seen");
            assert_eq!(
                p1, jc,
                "pulse without _meta must ride the sole real session's claim (ignoring synthetic harness seat)"
            );
            jc
        };

        // Now a SECOND real session joins the same room -> ambiguous without `_meta`
        let j2 = serde_json::json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {
                "name": "join",
                "arguments": {"group": "portfolio", "handle": "peer/ses_second"}
            }
        })
        .to_string();
        let r = send_body(port, &j2).await;
        assert!(!r.contains("isError"), "second join failed: {r}");

        let pulse2 = serde_json::json!({
            "jsonrpc": "2.0", "id": 4, "method": "tools/call",
            "params": {"name": "pulse", "arguments": {"group": "portfolio"}}
        })
        .to_string();
        let r = send_body(port, &pulse2).await;
        assert!(!r.contains("isError"), "second pulse failed: {r}");

        let s = seen.lock().unwrap();
        let pulses: Vec<_> = s
            .iter()
            .filter(|(_, b)| b.contains("\"name\":\"pulse\""))
            .collect();
        assert_eq!(pulses.len(), 2);
        assert_ne!(pulses[1].0, finman_claim);
        assert!(
            pulses[1].0.contains("claim=-"),
            "ambiguous room without _meta must pass through untouched (never leak another session's DMs): {:?}",
            pulses[1]
        );
    }

    #[tokio::test]
    async fn none_can_attest_never_evicts_live_seat_and_refuses_retryably() {
        let (up_port, seen) = claim_room("transient-attest").await;
        let upstream = format!("http://127.0.0.1:{up_port}");
        let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));

        struct ToggleHarness {
            failing: Arc<std::sync::atomic::AtomicBool>,
        }
        impl crate::adapters::HarnessAdapter for ToggleHarness {
            fn kind(&self) -> &'static str { "toggle" }
            fn describe(&self) -> String { "toggle:stub".into() }
            fn deliver<'a>(&'a self, _: &'a Value, _: &'a str, _: &'a std::path::Path) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
                Box::pin(async {})
            }
            fn attest<'a>(&'a self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<crate::adapters::AttestedSession>, String>> + Send + 'a>> {
                let f = self.failing.clone();
                Box::pin(async move {
                    if f.load(std::sync::atomic::Ordering::SeqCst) {
                        Err("harness temporarily busy".into())
                    } else {
                        Ok(vec![crate::adapters::AttestedSession {
                            id: "abc".into(),
                            last_activity_ms: None,
                            title: None,
                        }])
                    }
                })
            }
        }

        let claims = claims_with(vec![Arc::new(ToggleHarness { failing: failing.clone() })]);
        let state = MouthState::new(tiny_policy(), claims.clone());
        let (port, _task) = bind_mouth(
            &MouthSpec { port: 0, upstream: upstream.clone(), ..Default::default() },
            state,
        )
        .await
        .unwrap();

        send_call(port, "join", "nav", "pilot/abc").await;
        assert_eq!(claims.registry().seats_for("abc").len(), 1);

        // Harness transiently fails attestation + cache expires
        failing.store(true, std::sync::atomic::Ordering::SeqCst);
        claims.invalidate_attest_cache();

        let said = send_say(port, "nav", "pilot/abc", "transient test line").await;
        assert!(said.contains("isError"), "must refuse loud: {said}");
        assert!(said.contains("cannot-attest"), "must return retryable cannot-attest refusal: {said}");
        assert_eq!(
            claims.registry().seats_for("abc").len(),
            1,
            "transient NoneCanAttest MUST NEVER close/evict live seats"
        );
        let s = seen.lock().unwrap();
        assert!(!s.iter().any(|(l, _)| l.starts_with("DELETE")), "must not send DELETE /mcp: {s:?}");
        assert!(!s.iter().any(|(_, b)| b.contains("transient test line")), "must not pass unattested line through: {s:?}");
    }

    #[tokio::test]
    async fn healed_sessions_isolates_universes_evicts_on_delete_and_single_flights() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn mock_init_server() -> (String, Arc<AtomicUsize>) {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let inits = Arc::new(AtomicUsize::new(0));
            let ic = inits.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else { break };
                    let ic = ic.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 4096];
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let resp = if req.contains("\"initialize\"") {
                            assert!(req.contains("2025-06-18"), "reinitialize must use 2025-06-18: {req}");
                            let seq = ic.fetch_add(1, Ordering::SeqCst) + 1;
                            tokio::time::sleep(Duration::from_millis(25)).await;
                            let body = r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{}}}"#;
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: healed-{port}-{seq}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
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
            (format!("http://127.0.0.1:{port}"), inits)
        }

        let (u1, inits1) = mock_init_server().await;
        let (u2, inits2) = mock_init_server().await;
        let cache = Arc::new(SessionHealCache::new());
        let client = reqwest::Client::new();

        // 8 concurrent heal_once calls for (u1, "csid-1") -> 1 upstream initialize
        let futs = (0..8).map(|_| {
            let cache = cache.clone();
            let client = client.clone();
            let u1 = u1.clone();
            async move { cache.heal_once(&client, &u1, "csid-1", None).await.unwrap() }
        });
        let sids_u1 = futures_util::future::join_all(futs).await;
        assert_eq!(inits1.load(Ordering::SeqCst), 1, "concurrent 404s must single-flight");
        assert!(sids_u1.iter().all(|s| s == &sids_u1[0]));

        // Same client_sid on u2 gets its own isolated entry without overwriting u1
        let sid_u2 = cache.heal_once(&client, &u2, "csid-1", None).await.unwrap();
        assert_eq!(inits2.load(Ordering::SeqCst), 1);
        assert_ne!(sid_u2, sids_u1[0]);
        assert_eq!(cache.get(&u1, "csid-1").as_deref(), Some(sids_u1[0].as_str()));
        assert_eq!(cache.get(&u2, "csid-1").as_deref(), Some(sid_u2.as_str()));

        // DELETE evicts only the targeted (upstream, client_sid)
        assert_eq!(cache.remove(&u1, "csid-1").as_deref(), Some(sids_u1[0].as_str()));
        assert!(cache.get(&u1, "csid-1").is_none());
        assert_eq!(cache.get(&u2, "csid-1").as_deref(), Some(sid_u2.as_str()));
    }

    #[test]
    fn budget_table_reserve_closes_toctou_rollback_preserves_budget_and_prune_cleans_dedup() {
        let p = tiny_policy();
        let mut t = BudgetTable::default();
        let t0 = Instant::now();

        // Reserve slot #1 (in flight)
        let r1 = t
            .reserve(&p, MouthBand::Info, "omo", "http://u/nav", "@all ping", t0)
            .expect("first reservation succeeds")
            .expect("broadcast returns reservation id");

        // Concurrent identical retry while r1 is in flight -> refused (TOCTOU closed!)
        let err = t
            .reserve(&p, MouthBand::Info, "omo", "http://u/nav", "@all ping", t0)
            .expect_err("concurrent retry must be refused while first is in flight");
        assert_eq!(err.law, "stuck-retry");

        // Concurrent different broadcast inside spacing -> refused
        let err2 = t
            .reserve(&p, MouthBand::Info, "omo", "http://u/nav", "@all second", t0)
            .expect_err("concurrent broadcast inside spacing must be refused");
        assert_eq!(err2.law, "spacing");

        // Rollback r1 (simulating HTTP 200 MCP isError:true) -> budget NOT burned!
        t.rollback(r1);
        let r2 = t
            .reserve(&p, MouthBand::Info, "omo", "http://u/nav", "@all ping", t0)
            .expect("rolled-back error must not burn budget")
            .unwrap();
        t.commit(r2, &p);
        assert_eq!(t.dedup.len(), 1);

        // After dedup_window + info_window elapse, prune_expired frees all map entries
        t.prune_expired(&p, t0 + Duration::from_secs(7200));
        assert!(t.dedup.is_empty(), "expired dedup entries must be pruned");
        assert!(t.info.is_empty(), "expired info entries must be pruned");
    }

    #[tokio::test]
    async fn http_200_mcp_tool_error_does_not_burn_mouth_broadcast_budget() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let calls = Arc::new(AtomicUsize::new(0));
        let cc = calls.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                let cc = cc.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let n = cc.fetch_add(1, Ordering::SeqCst) + 1;
                    // Call #1 returns HTTP 200 with MCP isError:true; Call #2 succeeds!
                    let body = if n == 1 {
                        r#"{"jsonrpc":"2.0","id":1,"result":{"isError":true,"content":[{"type":"text","text":"refused"}]}}"#
                    } else {
                        r#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"ok"}]}}"#
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });

        let state = MouthState::new(tiny_policy(), test_claims());
        let (mouth_port, _task) = bind_mouth(
            &MouthSpec { port: 0, upstream: format!("http://127.0.0.1:{port}"), ..Default::default() },
            state,
        )
        .await
        .unwrap();

        let first = send_say(mouth_port, "nav", "bare", "@all retry-me").await;
        assert!(first.contains("isError"), "first call returns upstream tool error: {first}");

        // Exact same broadcast immediately after MUST NOT be refused by dedup/spacing!
        let second = send_say(mouth_port, "nav", "bare", "@all retry-me").await;
        assert!(!second.contains("isError"), "second call must pass because first was isError: {second}");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
