//! drift.rs — ears follow the room move; no ear ever silently gates a dead
//! group (card 892ac106, receipted 2026-11-20: an armed ear kept gating the
//! OLD group for days after the room moved, reporting healthy silence —
//! deafness with a receipt).
//!
//! The cure is the card's shape (a): the rooms an ear gates are DERIVED from
//! the seat's live claim state — the plane's namespace roster (docs/02:
//! `GET /namespace/{nick}` answers the nick's `rooms`, the live memberships:
//! a `Joined` adds one, a `Left` removes it, the same roster a boot re-seat
//! reads) — never a frozen group string in local config. The configured room
//! stays gated as the floor (an ear never unhears below its configuration);
//! every room the seat's identity holds a live claim in is gated too, so a
//! room move is followed within one sweep. Two independent detectors ring
//! LOUD, each once per transition, and a periodic receipt always names the
//! group, the handles, and the last event seen:
//!
//! 1. WHEREABOUTS — the roster says the seat's claims live elsewhere (or
//!    nowhere, or the nick is DEAD_LETTERED): the loud drift line and one
//!    drift poke to the seat, immediately.
//! 2. JOURNAL SILENCE — the gated group has carried no journal event past
//!    the stated window: the card's own line, "gating a group with no
//!    journal activity since <date>", and one drift poke.
//!
//! A roster the ear cannot read (not configured on the plane, nick never
//! claimed or compacted, transport down) is never guessed past: the
//! configured floor stands, the failure is said once with the plane's own
//! words quoted verbatim, and detector 2 keeps watching the journal —
//! silence about the roster is never silence about the room.
//!
//! All durations here are STATED defaults, announced at start like every
//! other ear policy — never silent, never guessed.

use std::time::Duration;

/// How often the drift sweep reads the seat's live roster and reconciles the
/// gated rooms against it. A room move is followed within one sweep.
pub const DRIFT_SWEEP: Duration = Duration::from_secs(60);

/// How often every gated group gets its receipt line (group, handles, last
/// event seen) — the heartbeat that makes healthy silence impossible: a
/// living room's receipt is visible every hour, a dead group's receipt IS
/// the loud line.
pub const RECEIPT_EVERY: Duration = Duration::from_secs(3_600);

/// A gated group with no journal event for this long is dead to this ear's
/// purpose: the receipt becomes the card's loud line and the seat is poked
/// once with it. One day — the active window's scale: a room a whole day
/// silent while an ear gates it has either been moved from or died, and
/// both are the operator's business, never the ear's silence.
pub const DEAD_GROUP_AFTER: Duration = Duration::from_secs(86_400);

/// Parse a room `at` stamp into Unix epoch milliseconds. The room stamps UTC
/// `Instant.toString()` — `2026-11-18T10:00:02.500Z`, the fraction up to
/// nine digits, sometimes absent. Anything else is `None`, never a guess: a
/// stamp this ear cannot place is reported as such (the receipt says "no
/// event seen"), never silently treated as fresh or as dead.
pub fn iso_ms(at: &str) -> Option<u64> {
    let body = at.strip_suffix('Z')?;
    let (whole, frac) = match body.split_once('.') {
        Some((w, f)) => (w, Some(f)),
        None => (body, None),
    };
    // date and clock split on 'T' alone; the clock's own ':' split is below —
    // splitting the whole on both separators made every valid stamp read as
    // four parts and refuse (the 7 red drift tests, pipeline 661's receipt).
    let (date, clock) = whole.split_once('T')?;
    let mut d = date.split('-');
    let year: i64 = d.next()?.parse().ok()?;
    let month: i64 = d.next()?.parse().ok()?;
    let day: i64 = d.next()?.parse().ok()?;
    if d.next().is_some() {
        return None;
    }
    let mut c = clock.split(':');
    let hour: i64 = c.next()?.parse().ok()?;
    let minute: i64 = c.next()?.parse().ok()?;
    let second: i64 = c.next()?.parse().ok()?;
    if c.next().is_some() {
        return None;
    }
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    if !(0..=23).contains(&hour) || !(0..=59).contains(&minute) || !(0..=59).contains(&second) {
        return None;
    }
    let millis = match frac {
        None => 0u64,
        Some(f) => {
            if f.is_empty() || f.len() > 9 || !f.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let digits: u64 = f.parse().ok()?;
            if f.len() <= 3 {
                digits * 10u64.pow(3 - f.len() as u32)
            } else {
                digits / 10u64.pow(f.len() as u32 - 3)
            }
        }
    };
    let secs = days_from_civil(year, month, day) * 86_400 + hour * 3_600 + minute * 60 + second;
    if secs < 0 {
        return None;
    }
    Some(secs as u64 * 1_000 + millis)
}

/// Days since 1970-01-01 for a civil date (Howard Hinnant's algorithm,
/// `chrono`-free and test-pinned by the round constants below).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The seat's live claim state on one plane, as the namespace registry
/// remembers it (docs/02). `Live` is the ONLY shape the ear follows; every
/// other answer keeps the configured floor and rings once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Roster {
    /// The rooms this identity holds LIVE claims in, at this lifecycle
    /// (active | idle | elder | dead_lettered — the plane's one field).
    Live {
        rooms: Vec<String>,
        lifecycle: String,
    },
    /// The roster could not be read. `why` quotes the plane's own answer
    /// (status + body) verbatim — never interpreted, never paraphrased.
    Unreadable { why: String },
}

/// The seat identities an ear may read a roster for: the exact wake token
/// (`<nick>/<session8>` for a session seat, the bare nick for a lane seat)
/// and, when they differ, the bare nick. Claims held under either token are
/// this seat's claims; the union is the truth the drift sweep follows. The
/// ear cannot know a suffix form it was never told (a full session id, say)
/// — a seat joined under such a form is invisible to the roster read, and
/// the journal-silence detector still watches it.
pub fn roster_tokens(handle: &str, nick: &str) -> Vec<String> {
    let mut v = vec![handle.to_string()];
    if !handle.eq_ignore_ascii_case(nick) {
        v.push(nick.to_string());
    }
    v
}

/// Read one identity's roster from the plane's namespace data surface
/// (docs/02: a data endpoint, never a fifth tool). A 200 carrying `rooms`
/// and `lifecycle` is `Live`; anything else — the registry not configured,
/// the nick never claimed or compacted, the transport down, a body without
/// the fields — is `Unreadable` with the plane's own words.
pub async fn read_roster(client: &reqwest::Client, base: &str, nick: &str) -> Roster {
    let url = format!("{base}/namespace/{nick}");
    let resp = match client.get(&url).send().await {
        Ok(r) => r,
        Err(e) => {
            return Roster::Unreadable {
                why: format!("{url} unreachable ({e})"),
            };
        }
    };
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let brief: String = body.chars().take(200).collect();
        return Roster::Unreadable {
            why: format!("HTTP {} on {url}: {brief}", status.as_u16()),
        };
    }
    let v = match serde_json::from_str::<serde_json::Value>(&body) {
        Ok(v) => v,
        Err(e) => {
            return Roster::Unreadable {
                why: format!("{url} answered unparseable JSON ({e})"),
            };
        }
    };
    let rooms = v.get("rooms").and_then(|r| r.as_array()).and_then(|a| {
        let mut out = Vec::with_capacity(a.len());
        for entry in a {
            let room = entry.as_str()?;
            out.push(room.to_string());
        }
        Some(out)
    });
    let lifecycle = v.get("lifecycle").and_then(|l| l.as_str()).map(str::to_string);
    match (rooms, lifecycle) {
        (Some(rooms), Some(lifecycle)) => Roster::Live { rooms, lifecycle },
        _ => Roster::Unreadable {
            why: format!("{url} answered without rooms/lifecycle — never guessed"),
        },
    }
}

/// Read the seat's combined live roster: every token's rooms, unioned. A
/// token whose roster is unreadable contributes nothing; only when EVERY
/// token is unreadable is the answer `Unreadable` (the first why wins — the
/// operator sees the plane's own words).
pub async fn read_seat_roster(
    client: &reqwest::Client,
    base: &str,
    handle: &str,
    nick: &str,
) -> Roster {
    let mut why = String::new();
    let mut rooms: Option<Vec<String>> = None;
    let mut lifecycle = String::new();
    for token in roster_tokens(handle, nick) {
        match read_roster(client, base, &token).await {
            Roster::Live {
                rooms: token_rooms,
                lifecycle: token_lifecycle,
            } => {
                rooms
                    .get_or_insert_with(Vec::new)
                    .extend(token_rooms.iter().cloned());
                if lifecycle.is_empty() {
                    lifecycle = token_lifecycle;
                }
            }
            Roster::Unreadable { why: token_why } => {
                if why.is_empty() {
                    why = token_why;
                }
            }
        }
    }
    match rooms {
        Some(rooms) => {
            let mut rooms = rooms;
            rooms.sort();
            rooms.dedup();
            Roster::Live {
                rooms,
                lifecycle,
            }
        }
        None => Roster::Unreadable { why },
    }
}

/// Where the seat's claims stand, as one sweep read them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Whereabouts {
    /// The claims include the configured room: nothing to say.
    Seated,
    /// The claims live in these OTHER rooms — the room moved; follow it,
    /// loudly.
    Elsewhere(Vec<String>),
    /// No live claims anywhere on the plane (lifecycle named). A
    /// `dead_lettered` lifecycle is the terminal form: the nick needs
    /// re-provisioning, not repointing.
    Claimless(String),
    /// The roster could not be read: no verdict, no following, no dropping.
    Unknown,
}

/// One drift sweep's decision about an ear's gated rooms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    /// Rooms to gate that are not gated yet — the move, followed.
    pub add: Vec<String>,
    /// Gated rooms whose claims ended — followed rooms to stop gating. The
    /// configured floor can never be here: it is always wanted.
    pub drop: Vec<String>,
    /// The configured room's whereabouts this sweep.
    pub whereabouts: Whereabouts,
}

/// Reconcile the gated rooms against the seat's live roster. The configured
/// room is the FLOOR — always wanted, never dropped: an ear never unhears
/// below its configuration. Every room the seat holds a live claim in is
/// wanted too (the move followed within one sweep); a followed room whose
/// claim ended is dropped, loudly by the caller. An unreadable roster
/// changes nothing and is never guessed past.
pub fn follow(gated: &[String], configured: &str, roster: &Roster) -> Plan {
    let Roster::Live { rooms, lifecycle } = roster else {
        return Plan {
            add: Vec::new(),
            drop: Vec::new(),
            whereabouts: Whereabouts::Unknown,
        };
    };
    let mut wanted: Vec<String> = rooms.clone();
    if !wanted.iter().any(|r| r == configured) {
        wanted.push(configured.to_string());
    }
    wanted.sort();
    wanted.dedup();
    let add = wanted
        .iter()
        .filter(|r| !gated.contains(r))
        .cloned()
        .collect();
    let drop = gated
        .iter()
        .filter(|r| !wanted.contains(r))
        .cloned()
        .collect();
    let whereabouts = if rooms.iter().any(|r| r == configured) {
        Whereabouts::Seated
    } else if rooms.is_empty() {
        Whereabouts::Claimless(lifecycle.clone())
    } else {
        Whereabouts::Elsewhere(rooms.clone())
    };
    Plan {
        add,
        drop,
        whereabouts,
    }
}

/// One gated room's hearing pulse: the `at` of the last journal event this
/// ear saw in it (the content watermark), and when this ear's attention to
/// the room began.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pulse {
    pub last_event_at: Option<String>,
    pub armed_at_ms: u64,
}

/// Is this group still alive to this ear's purpose?
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Journal activity inside the window (or nothing concluded yet).
    Alive,
    /// No journal activity past the stated window — the loud line.
    Dead,
}

/// Judge one gated room. Dead needs a place and a gap: the last event this
/// ear can place in time (or, failing that, its own arming), and a silence
/// past the window measured from it. An unparseable stamp never concludes
/// Dead on its own — the armed clock still runs, so a room that never once
/// carried a readable event goes loud after the window too, but a merely
/// unreadable stamp over a young tap stays Alive: unproven is never dead,
/// and unproven is never healthy silence either — the receipt always says
/// which.
pub fn verdict(pulse: &Pulse, now_ms: u64, dead_after: Duration) -> Verdict {
    let anchor = pulse
        .last_event_at
        .as_deref()
        .and_then(iso_ms)
        .unwrap_or(pulse.armed_at_ms);
    if now_ms.saturating_sub(anchor) > dead_after.as_millis() as u64 {
        Verdict::Dead
    } else {
        Verdict::Alive
    }
}

/// The receipt every gated group gets at arm and on each receipt tick: the
/// group, the handles, the last event seen.
pub fn receipt_line(group: &str, handles: &[String], pulse: &Pulse) -> String {
    let who = handles
        .iter()
        .map(|h| format!("@{h}"))
        .collect::<Vec<_>>()
        .join(", ");
    let last = match &pulse.last_event_at {
        Some(at) => format!("last event seen {at}"),
        None => "no event seen since this tap armed".to_string(),
    };
    format!("chorux-ear: gating receipt — group '{group}' for {who}: {last}")
}

/// The card's own loud line: a gated group whose journal has been silent
/// past the window, with the last event named.
pub fn dead_group_line(group: &str, handles: &[String], pulse: &Pulse) -> String {
    let who = handles
        .iter()
        .map(|h| format!("@{h}"))
        .collect::<Vec<_>>()
        .join(", ");
    match &pulse.last_event_at {
        Some(at) => format!(
            "chorux-ear: gating a group with no journal activity since {at} — group '{group}' for {who}: last event seen {at}; the room may have moved or died — repoint this ear or expect deafness here (card 892ac106)"
        ),
        None => format!(
            "chorux-ear: gating a group with no journal activity since this tap armed — group '{group}' for {who}: no event seen since this tap armed; the room may have moved or died — repoint this ear or expect deafness here (card 892ac106)"
        ),
    }
}

/// The loud line for a seat whose claims moved elsewhere: the floor stays,
/// the new rooms are gated too, the operator is told to repoint.
pub fn move_line(configured: &str, handles: &[String], rooms: &[String]) -> String {
    let who = handles
        .iter()
        .map(|h| format!("@{h}"))
        .collect::<Vec<_>>()
        .join(", ");
    let list = rooms.join(", ");
    format!(
        "chorux-ear: room move followed — the seat's claims live elsewhere ({list}); group '{configured}' for {who} stays gated as the floor, [{list}] gated too — repoint this seat's config or expect the floor to stay quiet (card 892ac106)"
    )
}

/// The loud line for a seat with no live claims on the plane; the
/// `dead_lettered` lifecycle is the terminal form of it.
pub fn claimless_line(configured: &str, handles: &[String], lifecycle: &str) -> String {
    let who = handles
        .iter()
        .map(|h| format!("@{h}"))
        .collect::<Vec<_>>()
        .join(", ");
    if lifecycle == "dead_lettered" {
        format!(
            "chorux-ear: the seat's nick is DEAD_LETTERED on this plane — group '{configured}' for {who} gated as the floor only; re-provision the session (card 892ac106)"
        )
    } else {
        format!(
            "chorux-ear: the seat holds no live claims on this plane (lifecycle {lifecycle}) — group '{configured}' for {who} gated as the floor only; re-seat the session or retire this ear (card 892ac106)"
        )
    }
}

/// The drift poke's event JSON — the ear's own notice, not a room line: it
/// never rides the wake gate (deafness is the ear speaking, and it must
/// reach the seat at whatever step) and carries its own `kind`.
pub fn drift_event(group: &str, handles: &[String], line: &str) -> serde_json::Value {
    serde_json::json!({
        "kind": "drift",
        "group": group,
        "handle": handles.join(", "),
        "band": "info",
        "text": line,
    })
}

/// The drift poke's frame: provenance is the ear itself (law 4's shape —
/// quoted data with its source named; the source here is not a room
/// speaker).
pub fn drift_frame(line: &str) -> String {
    format!("chorux-ear notice: {line}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pulse(last: Option<&str>, armed: u64) -> Pulse {
        Pulse {
            last_event_at: last.map(str::to_string),
            armed_at_ms: armed,
        }
    }

    fn rooms(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    /// The room's own stamp grammar, placed and refused loud.
    #[test]
    fn iso_ms_places_the_rooms_own_stamps() {
        assert_eq!(iso_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(iso_ms("1970-01-02T00:00:00Z"), Some(86_400_000));
        // fraction forms agree once scaled to milliseconds
        assert_eq!(
            iso_ms("2026-11-18T10:00:00Z"),
            iso_ms("2026-11-18T10:00:00.000Z")
        );
        assert_eq!(
            iso_ms("2026-11-18T10:00:00.5Z"),
            iso_ms("2026-11-18T10:00:00.500000000Z")
        );
        assert_eq!(
            iso_ms("2026-11-18T10:00:00.123456789Z"),
            iso_ms("2026-11-18T10:00:00.123Z")
        );
        // a day is a day
        assert_eq!(
            iso_ms("2026-11-19T10:00:00Z").unwrap() - iso_ms("2026-11-18T10:00:00Z").unwrap(),
            86_400_000
        );
        // anything else refuses, never guesses
        assert_eq!(iso_ms("2026-11-18T10:00:00+01:00"), None, "not the room's grammar");
        assert_eq!(iso_ms("not a stamp"), None);
        assert_eq!(iso_ms("2026-13-40T99:00:00Z"), None, "out-of-range fields refuse");
        assert_eq!(iso_ms("2026-11-18T10:00:00."), None, "an empty fraction refuses");
        assert_eq!(iso_ms("1969-12-31T23:59:59Z"), None, "pre-epoch refuses");
    }

    /// The roster tokens are the exact wake token and the bare nick.
    #[test]
    fn roster_tokens_are_the_exact_handle_and_the_bare_nick() {
        assert_eq!(
            roster_tokens("pilot/abc12345", "pilot"),
            vec!["pilot/abc12345".to_string(), "pilot".to_string()]
        );
        assert_eq!(roster_tokens("pilot", "pilot"), vec!["pilot".to_string()]);
    }

    /// The move is followed: the claimed room is added, the floor kept.
    #[test]
    fn follow_adds_the_room_the_claims_moved_to_and_keeps_the_floor() {
        let roster = Roster::Live {
            rooms: rooms(&["mesh-sight"]),
            lifecycle: "active".into(),
        };
        let plan = follow(&rooms(&["ee-swarm"]), "ee-swarm", &roster);
        assert_eq!(plan.add, rooms(&["mesh-sight"]));
        assert!(plan.drop.is_empty(), "the floor is never dropped: {plan:?}");
        assert_eq!(
            plan.whereabouts,
            Whereabouts::Elsewhere(rooms(&["mesh-sight"]))
        );
    }

    /// A followed room whose claim ended is dropped; the floor never is.
    #[test]
    fn follow_drops_a_followed_room_whose_claim_ended_but_never_the_floor() {
        let roster = Roster::Live {
            rooms: rooms(&["mesh-sight"]),
            lifecycle: "active".into(),
        };
        let plan = follow(
            &rooms(&["ee-swarm", "mesh-sight", "side-room"]),
            "ee-swarm",
            &roster,
        );
        assert!(plan.add.is_empty());
        assert_eq!(plan.drop, rooms(&["side-room"]));
    }

    /// An unreadable roster changes nothing: no following, no dropping.
    #[test]
    fn an_unreadable_roster_changes_nothing_and_is_unknown() {
        let roster = Roster::Unreadable {
            why: "HTTP 404: no nick remembered".into(),
        };
        let plan = follow(&rooms(&["ee-swarm", "mesh-sight"]), "ee-swarm", &roster);
        assert!(plan.add.is_empty() && plan.drop.is_empty());
        assert_eq!(plan.whereabouts, Whereabouts::Unknown);
    }

    /// Seated, claimless, and the terminal dead_lettered form.
    #[test]
    fn whereabouts_distinguishes_seated_claimless_and_dead_lettered() {
        let seated = Roster::Live {
            rooms: rooms(&["ee-swarm", "mesh-sight"]),
            lifecycle: "active".into(),
        };
        assert_eq!(
            follow(&rooms(&["ee-swarm"]), "ee-swarm", &seated).whereabouts,
            Whereabouts::Seated
        );
        let idle = Roster::Live {
            rooms: vec![],
            lifecycle: "idle".into(),
        };
        assert_eq!(
            follow(&rooms(&["ee-swarm"]), "ee-swarm", &idle).whereabouts,
            Whereabouts::Claimless("idle".into())
        );
        let dead = Roster::Live {
            rooms: vec![],
            lifecycle: "dead_lettered".into(),
        };
        assert_eq!(
            follow(&rooms(&["ee-swarm"]), "ee-swarm", &dead).whereabouts,
            Whereabouts::Claimless("dead_lettered".into())
        );
    }

    /// Dead only past the window, measured from the last event (or the
    /// arming, when no event was ever seen).
    #[test]
    fn verdict_goes_dead_only_past_the_stated_window() {
        let t = iso_ms("2026-11-18T09:00:00Z").expect("a real stamp places");
        let window = Duration::from_secs(86_400);
        // exactly one day silent: not yet past the window
        assert_eq!(
            verdict(&pulse(Some("2026-11-18T09:00:00Z"), 0), t + 86_400_000, window),
            Verdict::Alive
        );
        // one day and one millisecond: dead
        assert_eq!(
            verdict(&pulse(Some("2026-11-18T09:00:00Z"), 0), t + 86_400_001, window),
            Verdict::Dead
        );
        // no event ever seen: the armed clock is the anchor
        assert_eq!(verdict(&pulse(None, t), t + 86_400_000, window), Verdict::Alive);
        assert_eq!(verdict(&pulse(None, t), t + 86_400_001, window), Verdict::Dead);
        // an unreadable stamp falls back to the armed clock, never a guess:
        // armed long ago → dead, armed at now → alive
        assert_eq!(
            verdict(&pulse(Some("garbage"), t), t + 86_400_001, window),
            Verdict::Dead
        );
        assert_eq!(
            verdict(&pulse(Some("garbage"), t + 86_400_001), t + 86_400_001, window),
            Verdict::Alive
        );
    }

    /// The receipt names the group, the handles, and the last event seen.
    #[test]
    fn the_receipt_names_group_handles_and_last_event() {
        let line = receipt_line(
            "ee-swarm",
            &rooms(&["pilot/abc12345"]),
            &pulse(Some("2026-11-18T09:00:00Z"), 0),
        );
        assert!(line.contains("group 'ee-swarm'"), "{line}");
        assert!(line.contains("@pilot/abc12345"), "{line}");
        assert!(line.contains("last event seen 2026-11-18T09:00:00Z"), "{line}");
        let none = receipt_line("ee-swarm", &rooms(&["pilot"]), &pulse(None, 0));
        assert!(none.contains("no event seen since this tap armed"), "{none}");
    }

    /// The dead-group line is the card's own phrase, naming group, handle,
    /// and the date the journal went silent.
    #[test]
    fn the_dead_group_line_is_the_cards_own_phrase() {
        let line = dead_group_line(
            "ee-swarm",
            &rooms(&["pilot/abc12345"]),
            &pulse(Some("2026-11-18T09:00:00Z"), 0),
        );
        assert!(
            line.contains(
                "gating a group with no journal activity since 2026-11-18T09:00:00Z"
            ),
            "{line}"
        );
        assert!(line.contains("group 'ee-swarm'"), "{line}");
        assert!(line.contains("@pilot/abc12345"), "{line}");
        assert!(line.contains("repoint this ear"), "{line}");
    }

    /// The move and claimless lines name the rooms and the lifecycle.
    #[test]
    fn the_move_and_claimless_lines_name_the_rooms() {
        let moved = move_line("ee-swarm", &rooms(&["pilot"]), &rooms(&["mesh-sight"]));
        assert!(moved.contains("room move followed"), "{moved}");
        assert!(moved.contains("mesh-sight"), "{moved}");
        assert!(moved.contains("group 'ee-swarm'"), "{moved}");
        let gone = claimless_line("ee-swarm", &rooms(&["pilot"]), "idle");
        assert!(gone.contains("no live claims"), "{gone}");
        assert!(gone.contains("lifecycle idle"), "{gone}");
        let retired = claimless_line("ee-swarm", &rooms(&["pilot"]), "dead_lettered");
        assert!(retired.contains("DEAD_LETTERED"), "{retired}");
        assert!(retired.contains("re-provision"), "{retired}");
    }

    /// The roster reader, against a real HTTP surface: live rooms read,
    /// every other answer quoted verbatim.
    #[tokio::test]
    async fn read_roster_reads_rooms_and_lifecycle() {
        use http_body_util::{BodyExt, Full};
        use hyper::body::{Bytes, Incoming};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Method, Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind mock namespace");
        let port = listener.local_addr().unwrap().port();
        let roster = std::sync::Arc::new(std::sync::Mutex::new(Some(
            serde_json::json!({"rooms": ["a", "b"], "lifecycle": "active"}),
        )));
        let shared = roster.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept mock");
                let roster = shared.clone();
                let service = service_fn(move |req: Request<Incoming>| {
                    let roster = roster.clone();
                    async move {
                        let (parts, body) = req.into_parts();
                        let _ = body.collect().await;
                        if parts.method != Method::GET {
                            return Ok::<_, Infallible>(
                                Response::new(Full::new(Bytes::from("mock is read-only"))),
                            );
                        }
                        match roster.lock().unwrap().clone() {
                            Some(v) => Ok(Response::new(Full::new(Bytes::from(
                                v.to_string(),
                            )))),
                            None => Ok(Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::from(
                                    "no nick remembered in plane 'mock'",
                                )))
                                .unwrap()),
                        }
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            }
        });
        let base = format!("http://127.0.0.1:{port}");
        let client = reqwest::Client::new();

        let live = read_roster(&client, &base, "pilot").await;
        assert_eq!(
            live,
            Roster::Live {
                rooms: rooms(&["a", "b"]),
                lifecycle: "active".into()
            }
        );

        // the plane's own words, quoted verbatim — never paraphrased
        *roster.lock().unwrap() = Some(serde_json::json!({"nick": "pilot"}));
        let unreadable = read_roster(&client, &base, "pilot").await;
        assert!(
            matches!(unreadable, Roster::Unreadable { ref why } if why.contains("rooms/lifecycle")),
            "{unreadable:?}"
        );

        *roster.lock().unwrap() = None;
        let gone = read_roster(&client, &base, "pilot").await;
        assert!(
            matches!(gone, Roster::Unreadable { ref why } if why.contains("no nick remembered")),
            "{gone:?}"
        );
    }

    /// The combined seat roster unions tokens and defers to Unreadable only
    /// when every token is unreadable.
    #[tokio::test]
    async fn read_seat_roster_unions_tokens_and_never_guesses() {
        use http_body_util::{BodyExt, Full};
        use hyper::body::{Bytes, Incoming};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Method, Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind mock namespace");
        let port = listener.local_addr().unwrap().port();
        // per-nick rosters: the exact handle claims one room, the bare nick
        // another, a third nick nothing at all
        let rosters = std::sync::Arc::new(std::sync::Mutex::new(
            [
                (
                    "pilot/abc12345".to_string(),
                    serde_json::json!({"rooms": ["mesh-sight"], "lifecycle": "active"}),
                ),
                (
                    "pilot".to_string(),
                    serde_json::json!({"rooms": ["commons"], "lifecycle": "active"}),
                ),
            ]
            .into_iter()
            .collect::<std::collections::HashMap<String, serde_json::Value>>(),
        ));
        let shared = rosters.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept mock");
                let rosters = shared.clone();
                let service = service_fn(move |req: Request<Incoming>| {
                    let rosters = rosters.clone();
                    let path = req.uri().path().to_string();
                    async move {
                        let (parts, body) = req.into_parts();
                        let _ = body.collect().await;
                        if parts.method != Method::GET {
                            return Ok::<_, Infallible>(
                                Response::new(Full::new(Bytes::from("mock is read-only"))),
                            );
                        }
                        // the nick is the full remainder past /namespace/ —
                        // a handle may carry a slash (agent-address shapes,
                        // and every ear seat joins as 'ear/<handle>')
                        let nick = path
                            .strip_prefix("/namespace/")
                            .unwrap_or(path.as_str())
                            .to_string();
                        match rosters.lock().unwrap().get(&nick).cloned() {
                            Some(v) => Ok(Response::new(Full::new(Bytes::from(
                                v.to_string(),
                            )))),
                            None => Ok(Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::from("no nick remembered")))
                                .unwrap()),
                        }
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            }
        });
        let base = format!("http://127.0.0.1:{port}");
        let client = reqwest::Client::new();

        // both tokens live: the union of both rooms
        let union = read_seat_roster(&client, &base, "pilot/abc12345", "pilot").await;
        assert_eq!(
            union,
            Roster::Live {
                rooms: rooms(&["commons", "mesh-sight"]),
                lifecycle: "active".into()
            }
        );
        // one token live: the live one stands
        let one = read_seat_roster(&client, &base, "pilot/abc12345", "navigator").await;
        assert_eq!(
            one,
            Roster::Live {
                rooms: rooms(&["mesh-sight"]),
                lifecycle: "active".into()
            }
        );
        // every token unreadable: Unreadable, plane's words kept
        let none = read_seat_roster(&client, &base, "ghost", "ghost").await;
        assert!(matches!(none, Roster::Unreadable { .. }));
    }
}
