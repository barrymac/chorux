//! seats.rs — the session-seat registry (docs/14-session-seats.md).
//!
//! Pure logic: parse, decay, hearing, register/life/sweep/reconcile, and the
//! append-only journal. No network, no wiring, no gate, no mouth.
//!
//! Identity is the handle ending in the full session id verbatim (operator
//! ruling): `<name>/<session id>`, name free vocabulary (L13), the last
//! segment the harness session id. Seats are PLURAL across rooms: one session
//! may hold a seat in every room of a universe (docs/14: "the session's seats
//! in every room of that universe"), so the registry keys a seat by
//! `(universe, room, session)`. Nothing here invents a seat — only `register`
//! (the join) creates one; `reconcile` never does.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// A parsed handle. `name` is free vocabulary; `session` is the harness
/// session id verbatim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeatName {
    pub name: String,
    pub session: String,
}

/// Parse `<name>/<session id>`, splitting at the LAST slash. Refuses loud:
/// no slash, an empty side, or a session id outside `[A-Za-z0-9_-]`
/// (docs/09's mention grammar) — a seat that cannot be addressed exactly is
/// no seat.
pub fn parse_handle(handle: &str) -> Result<SeatName, String> {
    let (name, session) = handle.rsplit_once('/').ok_or_else(|| {
        format!("handle '{handle}' is not <name>/<session id>: no slash")
    })?;
    if name.is_empty() {
        return Err(format!("handle '{handle}' has an empty name side"));
    }
    if session.is_empty() {
        return Err(format!("handle '{handle}' has an empty session id side"));
    }
    if !session
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(format!(
            "session id '{session}' in handle '{handle}' is outside [A-Za-z0-9_-] — a seat that cannot be addressed exactly is no seat"
        ));
    }
    Ok(SeatName {
        name: name.to_string(),
        session: session.to_string(),
    })
}

/// The three steps and no more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Active,
    Idle,
    Elder,
}

/// The two durations, both inputs. The defaults (one day active, seven days
/// horizon) are stated by the caller and are deliberately NOT buried here.
#[derive(Debug, Clone, Copy)]
pub struct Decay {
    pub active_window: Duration,
    pub horizon: Duration,
}

impl Decay {
    /// Refuses loud when the active window is longer than the horizon.
    pub fn new(active_window: Duration, horizon: Duration) -> Result<Self, String> {
        if active_window > horizon {
            return Err(format!(
                "active window {active_window:?} is longer than horizon {horizon:?}"
            ));
        }
        Ok(Decay {
            active_window,
            horizon,
        })
    }

    /// Step from silence: under the active window → Active; under the
    /// horizon → Idle; else Elder.
    pub fn step(&self, silence: Duration) -> Step {
        if silence < self.active_window {
            Step::Active
        } else if silence < self.horizon {
            Step::Idle
        } else {
            Step::Elder
        }
    }
}

/// What a seat hears at its step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hears {
    pub name: bool,
    pub roll_calls: bool,
    pub alarms: bool,
}

/// Active = name + roll calls + alarms; Idle = name + roll calls;
/// Elder = name only.
pub fn hears(step: Step) -> Hears {
    match step {
        Step::Active => Hears {
            name: true,
            roll_calls: true,
            alarms: true,
        },
        Step::Idle => Hears {
            name: true,
            roll_calls: true,
            alarms: false,
        },
        Step::Elder => Hears {
            name: true,
            roll_calls: false,
            alarms: false,
        },
    }
}

/// Identifies exactly one seat: a session's seat in one room of one universe.
/// A session may hold several (plural seats, docs/14).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeatRef {
    pub universe: String,
    pub room: String,
    pub session: String,
}

impl SeatRef {
    fn of(seat: &Seat) -> Self {
        SeatRef {
            universe: seat.universe.clone(),
            room: seat.room.clone(),
            session: seat.handle.session.clone(),
        }
    }
}

/// A remembered seat. The ear carries it; the session behind it is the bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seat {
    pub universe: String,
    pub room: String,
    pub handle: SeatName,
    pub harness: String,
    pub joined_at_ms: u64,
    pub last_life_ms: u64,
    pub step: Step,
    pub bare_handle: bool,
}

impl Seat {
    pub fn wire_handle(&self) -> String {
        if self.bare_handle {
            self.handle.name.clone()
        } else {
            format!("{}/{}", self.handle.name, self.handle.session)
        }
    }

    /// Precision mention tokens that uniquely address this seat even when it
    /// joined with a bare handle (`bare_handle == true`): the full canonical
    /// `<nick>/<session>` form plus the 8-char `<nick>/<short_sid>` prefix.
    /// Returns an empty list for synthetic `harness:...` placeholder seats.
    pub fn precision_aliases(&self) -> Vec<String> {
        let sid = self.handle.session.trim();
        if sid.is_empty() || sid.starts_with("harness:") {
            return Vec::new();
        }
        let mut aliases = vec![format!("{}/{}", self.handle.name, sid)];
        let short: String = sid.chars().take(8).collect();
        if !short.is_empty() && short.len() < sid.len() {
            aliases.push(format!("{}/{}", self.handle.name, short));
        }
        aliases
    }
}

/// A decay transition returned by `sweep`. A step to Elder is the caller's
/// signal to record `Left`; the seat itself stays carried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transition {
    pub seat: SeatRef,
    pub from: Step,
    pub to: Step,
}

/// A reconcile outcome: `Continued` (the session exists) or `Released` (the
/// session is gone — a ghost).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reconcile {
    Continued(SeatRef),
    Released(SeatRef),
}

/// One append-only journal line. Reloading the file replays these in order
/// and reproduces the registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Record {
    Registered {
        universe: String,
        room: String,
        name: String,
        session: String,
        harness: String,
        at_ms: u64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        bare_handle: bool,
    },
    /// A life is session-wide: it returns every seat that session holds.
    Life {
        session: String,
        at_ms: u64,
    },
    /// Released names the exact seat (universe, room, session) — a session
    /// holding several seats releases them one at a time.
    Released {
        universe: String,
        room: String,
        session: String,
        at_ms: u64,
        reason: String,
    },
}

type SeatKey = (String, String, String); // (universe, room, session)

/// The registry. Only `register` creates a seat.
#[derive(Debug)]
pub struct Registry {
    decay: Decay,
    seats: BTreeMap<SeatKey, Seat>,
    journal: Option<PathBuf>,
    ghost_grace: Duration,
    missing_since_ms: BTreeMap<SeatKey, u64>,
}

impl Registry {
    pub fn new(decay: Decay, journal: Option<PathBuf>) -> Self {
        Registry {
            decay,
            seats: BTreeMap::new(),
            journal,
            ghost_grace: Duration::ZERO,
            missing_since_ms: BTreeMap::new(),
        }
    }

    pub fn with_ghost_grace(mut self, grace: Duration) -> Self {
        self.ghost_grace = grace;
        self
    }

    pub fn seat_by_handle(&self, universe: &str, room: &str, handle: &str) -> Option<&Seat> {
        self.seats.values().find(|s| {
            s.universe == universe
                && s.room == room
                && (s.handle.name == handle || s.wire_handle() == handle)
        })
    }

    pub fn decay(&self) -> &Decay {
        &self.decay
    }

    /// The first seat this session holds (deterministic by universe/room
    /// order). Use [`Registry::seat_in`] to name one room exactly.
    pub fn seat(&self, session: &str) -> Option<&Seat> {
        self.seats.values().find(|s| s.handle.session == session)
    }

    /// The seat a session holds in one room of one universe.
    pub fn seat_in(&self, universe: &str, room: &str, session: &str) -> Option<&Seat> {
        self.seats
            .get(&(universe.to_string(), room.to_string(), session.to_string()))
    }

    /// Every seat a session holds — one per room it joined.
    pub fn seats_for(&self, session: &str) -> Vec<&Seat> {
        self.seats
            .values()
            .filter(|s| s.handle.session == session)
            .collect()
    }

    pub fn seats(&self) -> impl Iterator<Item = &Seat> {
        self.seats.values()
    }

    /// The join IS the registration. A session may hold a seat in many rooms
    /// (plural seats, docs/14); a second registration in the SAME room with a
    /// DIFFERENT name is refused loud (a seat in one room has one name). Two
    /// live ids equal ignoring case are refused as ambiguous. Creates a seat
    /// only here.
    pub fn register(
        &mut self,
        universe: &str,
        room: &str,
        harness: &str,
        handle: &SeatName,
        now_ms: u64,
    ) -> Result<(), String> {
        self.register_with_wire(universe, room, harness, handle, false, now_ms)
    }

    pub fn register_with_wire(
        &mut self,
        universe: &str,
        room: &str,
        harness: &str,
        handle: &SeatName,
        bare_handle: bool,
        now_ms: u64,
    ) -> Result<(), String> {
        let key: SeatKey = (
            universe.to_string(),
            room.to_string(),
            handle.session.clone(),
        );
        let existing_name = self.seats.get(&key).map(|e| e.handle.name.clone());
        if let Some(existing_name) = existing_name {
            if existing_name != handle.name {
                return Err(format!(
                    "session '{}' already holds the name '{}' in room '{room}' — a seat in one room has one name; rename is not a registration. Next: speak as '{existing_name}', or end this session's seat (its connection end releases it) and join under the new name",
                    handle.session, existing_name
                ));
            }
            // the same session rejoining the same seat is a life
            return self.life(&handle.session, now_ms);
        }
        // A live id equal ignoring case to a DIFFERENT live id is ambiguous:
        // gates compare case-insensitively, so the two cannot be told apart.
        let ambiguous = self
            .seats
            .values()
            .find(|s| {
                s.step != Step::Elder
                    && s.handle.session != handle.session
                    && s.handle.session.eq_ignore_ascii_case(&handle.session)
            })
            .map(|s| s.handle.session.clone());
        if let Some(other_session) = ambiguous {
            return Err(format!(
                "session ids '{other_session}' and '{}' are equal ignoring case — two live ids on one host are ambiguous, refused",
                handle.session
            ));
        }
        let seat = Seat {
            universe: universe.to_string(),
            room: room.to_string(),
            handle: handle.clone(),
            harness: harness.to_string(),
            joined_at_ms: now_ms,
            last_life_ms: now_ms,
            step: Step::Active,
            bare_handle,
        };
        self.seats.insert(key.clone(), seat);
        self.missing_since_ms.remove(&key);
        self.journal(&Record::Registered {
            universe: universe.to_string(),
            room: room.to_string(),
            name: handle.name.clone(),
            session: handle.session.clone(),
            harness: harness.to_string(),
            at_ms: now_ms,
            bare_handle,
        });
        Ok(())
    }

    /// Evict a single stale seat for `(universe, room, session)` when the
    /// upstream room server refused a `join` under `name` (e.g., namespace
    /// recorded `name` as `session: unknown` and suggested `name-2`). Prevents
    /// a mouth-vs-namespace deadlock where the server refuses `name` while the
    /// local mouth refuses `name-2` ("already holds name").
    pub fn evict_room_seat(
        &mut self,
        universe: &str,
        room: &str,
        session: &str,
        name: &str,
        now_ms: u64,
    ) -> bool {
        let key: SeatKey = (universe.to_string(), room.to_string(), session.to_string());
        let matches = self
            .seats
            .get(&key)
            .map(|s| s.handle.name == name)
            .unwrap_or(false);
        if !matches {
            return false;
        }
        self.seats.remove(&key);
        self.missing_since_ms.remove(&key);
        self.journal(&Record::Released {
            universe: universe.to_string(),
            room: room.to_string(),
            session: session.to_string(),
            at_ms: now_ms,
            reason: format!("upstream refused join for '{name}'"),
        });
        true
    }

    /// Any life returns EVERY seat the session holds to Active and refreshes
    /// their clock (presence is the session's, not one room's). A life with no
    /// seat is refused: the ear never seats on anyone's behalf.
    pub fn life(&mut self, session: &str, now_ms: u64) -> Result<(), String> {
        let mut found = false;
        for seat in self.seats.values_mut() {
            if seat.handle.session == session {
                seat.last_life_ms = now_ms;
                seat.step = Step::Active;
                found = true;
            }
        }
        if !found {
            return Err(format!(
                "life for session '{session}': no seat — the ear never seats on anyone's behalf"
            ));
        }
        self.journal(&Record::Life {
            session: session.to_string(),
            at_ms: now_ms,
        });
        Ok(())
    }

    /// Apply decay; return only the transitions that changed.
    pub fn sweep(&mut self, now_ms: u64) -> Vec<Transition> {
        let decay = self.decay;
        let mut out = Vec::new();
        for seat in self.seats.values_mut() {
            let silence = Duration::from_millis(now_ms.saturating_sub(seat.last_life_ms));
            let to = decay.step(silence);
            if to != seat.step {
                out.push(Transition {
                    seat: SeatRef::of(seat),
                    from: seat.step,
                    to,
                });
                seat.step = to;
            }
        }
        out
    }

    /// Reconcile against the harness's attested live ids: every remembered
    /// seat whose session exists continues; one whose session is gone is
    /// released (a ghost); an attested session that never joined gets NOTHING.
    /// A session holding several seats is reconciled per seat. This NEVER
    /// creates a seat.
    pub fn reconcile(&mut self, harness: &str, attested: &[String], now_ms: u64) -> Vec<Reconcile> {
        let mut out = Vec::new();
        let remembered: Vec<SeatKey> = self
            .seats
            .iter()
            .filter(|(_, s)| s.harness == harness)
            .map(|(k, _)| k.clone())
            .collect();
        for key in remembered {
            let (universe, room, session) = key.clone();
            if attested.iter().any(|a| a == &session) {
                self.missing_since_ms.remove(&key);
                out.push(Reconcile::Continued(SeatRef {
                    universe,
                    room,
                    session,
                }));
            } else {
                let grace_ms = self.ghost_grace.as_millis() as u64;
                if grace_ms > 0 {
                    let first = *self.missing_since_ms.entry(key.clone()).or_insert(now_ms);
                    if now_ms.saturating_sub(first) < grace_ms {
                        out.push(Reconcile::Continued(SeatRef {
                            universe,
                            room,
                            session,
                        }));
                        continue;
                    }
                }
                self.missing_since_ms.remove(&key);
                self.seats.remove(&key);
                self.journal(&Record::Released {
                    universe: universe.clone(),
                    room: room.clone(),
                    session: session.clone(),
                    at_ms: now_ms,
                    reason: "session gone — ghost".to_string(),
                });
                out.push(Reconcile::Released(SeatRef {
                    universe,
                    room,
                    session,
                }));
            }
        }
        out
    }

    /// Release one seat explicitly — the ear's own decision, not decay's
    /// (docs/14: *release rides connection close*). Journals `Released` with
    /// the caller's reason. Returns whether a seat was there to release.
    pub fn release(
        &mut self,
        universe: &str,
        room: &str,
        session: &str,
        reason: &str,
        now_ms: u64,
    ) -> bool {
        let key: SeatKey = (
            universe.to_string(),
            room.to_string(),
            session.to_string(),
        );
        let existed = self.seats.remove(&key).is_some();
        self.missing_since_ms.remove(&key);
        if existed {
            self.journal(&Record::Released {
                universe: universe.to_string(),
                room: room.to_string(),
                session: session.to_string(),
                at_ms: now_ms,
                reason: reason.to_string(),
            });
        }
        existed
    }

    fn journal(&self, rec: &Record) {
        if let Some(path) = &self.journal {
            if let Err(e) = append_record(path, rec) {
                eprintln!("chorux-ear: seats journal: {e}");
            }
        }
    }

    /// Rebuild from an append-only journal. A corrupt line is a loud refusal
    /// naming the line and its bytes, never skipped.
    pub fn load(decay: Decay, path: &Path) -> Result<Registry, String> {
        let records = load_records(path)?;
        let mut reg = Registry::new(decay, Some(path.to_path_buf()));
        for rec in records {
            match rec {
                Record::Registered {
                    universe,
                    room,
                    name,
                    session,
                    harness,
                    at_ms,
                    bare_handle,
                } => {
                    reg.seats.insert(
                        (universe.clone(), room.clone(), session.clone()),
                        Seat {
                            universe,
                            room,
                            handle: SeatName {
                                name,
                                session: session.clone(),
                            },
                            harness,
                            joined_at_ms: at_ms,
                            last_life_ms: at_ms,
                            step: Step::Active,
                            bare_handle,
                        },
                    );
                }
                Record::Life { session, at_ms } => {
                    for seat in reg.seats.values_mut() {
                        if seat.handle.session == session {
                            seat.last_life_ms = at_ms;
                            seat.step = Step::Active;
                        }
                    }
                }
                Record::Released {
                    universe,
                    room,
                    session,
                    ..
                } => {
                    reg.seats.remove(&(universe, room, session));
                }
            }
        }
        Ok(reg)
    }
}

/// Append one JSON line. Append-only: never rewrites, never truncates.
pub fn append_record(path: &Path, rec: &Record) -> Result<(), String> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("journal dir {}: {e}", parent.display()))?;
        }
    }
    let mut line = serde_json::to_string(rec).map_err(|e| format!("journal serialize: {e}"))?;
    line.push('\n');
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| format!("journal open {}: {e}", path.display()))?;
    file.write_all(line.as_bytes())
        .map_err(|e| format!("journal write {}: {e}", path.display()))?;
    Ok(())
}

/// Read and parse every non-empty line. A missing file is an empty journal; a
/// corrupt line is a loud refusal naming the line, never skipped.
pub fn load_records(path: &Path) -> Result<Vec<Record>, String> {
    let raw = match std::fs::read_to_string(path) {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(format!("journal read {}: {e}", path.display())),
    };
    let mut out = Vec::new();
    for (i, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let rec: Record = serde_json::from_str(trimmed).map_err(|e| {
            format!(
                "journal {}: corrupt line {}: {e}: {trimmed}",
                path.display(),
                i + 1
            )
        })?;
        out.push(rec);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!("chorux-seats-{}-{tag}.jsonl", std::process::id()))
    }

    /// Millisecond-scale so the fixture and the sweep clock agree: `sweep(now)`
    /// and `last_life_ms` are both milliseconds.
    fn decay() -> Decay {
        Decay::new(Duration::from_millis(10), Duration::from_millis(100)).unwrap()
    }

    fn seatref(u: &str, r: &str, s: &str) -> SeatRef {
        SeatRef {
            universe: u.to_string(),
            room: r.to_string(),
            session: s.to_string(),
        }
    }

    // parse: handle -> (name, session id), split at the LAST slash; refuse
    // no slash, an empty side, or a session id outside [A-Za-z0-9_-].
    #[test]
    fn parse_splits_at_last_slash_and_refuses_loud() {
        let p = parse_handle("omo/team/abc-1").unwrap();
        assert_eq!(p.name, "omo/team");
        assert_eq!(p.session, "abc-1");

        assert!(parse_handle("noslash").is_err());
        assert!(parse_handle("/abc").is_err());
        assert!(parse_handle("a/").is_err());
        assert!(parse_handle("a/b.c").is_err());
        assert!(parse_handle("a/b c").is_err());
        assert!(parse_handle("a/b/c").is_ok()); // last segment wins
    }

    // Step from silence, both durations inputs, active > horizon refused.
    #[test]
    fn decay_steps_and_refuses_active_longer_than_horizon() {
        let d = decay();
        assert_eq!(d.step(Duration::from_millis(0)), Step::Active);
        assert_eq!(d.step(Duration::from_millis(9)), Step::Active);
        assert_eq!(d.step(Duration::from_millis(10)), Step::Idle);
        assert_eq!(d.step(Duration::from_millis(99)), Step::Idle);
        assert_eq!(d.step(Duration::from_millis(100)), Step::Elder);

        assert!(Decay::new(Duration::from_millis(100), Duration::from_millis(10)).is_err());
    }

    // hears(step)
    #[test]
    fn hears_follows_the_step() {
        let a = hears(Step::Active);
        assert!(a.name && a.roll_calls && a.alarms);
        let i = hears(Step::Idle);
        assert!(i.name && i.roll_calls && !i.alarms);
        let e = hears(Step::Elder);
        assert!(e.name && !e.roll_calls && !e.alarms);
    }

    // register / life (returns to Active) / sweep transitions / reconcile
    // (continue-or-release, never creates). Millisecond clock, millisecond
    // decay — the two agree.
    #[test]
    fn register_life_sweep_and_reconcile() {
        let mut reg = Registry::new(decay(), None);
        reg.register("u", "r", "h1", &parse_handle("pilot/abc").unwrap(), 0)
            .unwrap();
        reg.register("u", "r", "h2", &parse_handle("nav/def").unwrap(), 0)
            .unwrap();
        assert_eq!(reg.seat("abc").unwrap().step, Step::Active);

        let tr = reg.sweep(50); // 50ms silence: past active(10), under horizon(100)
        assert_eq!(tr.len(), 2);
        assert!(tr.iter().all(|t| t.to == Step::Idle));
        assert!(tr.iter().any(|t| t.seat == seatref("u", "r", "abc")));

        let tr = reg.sweep(200); // past horizon
        assert!(tr
            .iter()
            .any(|t| t.seat.session == "abc" && t.to == Step::Elder));

        reg.life("abc", 300).unwrap(); // any life returns to Active
        assert_eq!(reg.seat("abc").unwrap().step, Step::Active);
        assert_eq!(reg.seat("abc").unwrap().last_life_ms, 300);

        // h2 attested def -> continues
        let out = reg.reconcile("h2", &["def".to_string()], 300);
        assert_eq!(out, vec![Reconcile::Continued(seatref("u", "r", "def"))]);
        // h1 attests nothing -> abc is a ghost, released
        let out = reg.reconcile("h1", &[], 300);
        assert_eq!(out, vec![Reconcile::Released(seatref("u", "r", "abc"))]);
        assert!(reg.seat("abc").is_none());
        // an attested session that never joined gets NOTHING
        let out = reg.reconcile("h3", &["never-joined".to_string()], 300);
        assert!(out.is_empty());
        assert!(reg.seat("never-joined").is_none());
    }

    // Seats are PLURAL across rooms: one session holds a seat in two rooms
    // and BOTH exist (docs/14); a second registration in the SAME room with a
    // different name is refused loud, never a silent drop.
    #[test]
    fn a_session_holds_plural_seats_and_a_room_name_conflict_refuses() {
        let mut reg = Registry::new(decay(), None);
        reg.register("u", "room1", "h", &parse_handle("pilot/abc").unwrap(), 1)
            .unwrap();
        reg.register("u", "room2", "h", &parse_handle("nav/abc").unwrap(), 2)
            .unwrap();

        assert_eq!(reg.seats_for("abc").len(), 2, "both rooms' seats exist");
        assert_eq!(reg.seat_in("u", "room1", "abc").unwrap().handle.name, "pilot");
        assert_eq!(reg.seat_in("u", "room2", "abc").unwrap().handle.name, "nav");

        // same session, same room, a DIFFERENT name -> refused loud
        let err = reg
            .register("u", "room1", "h", &parse_handle("other/abc").unwrap(), 3)
            .unwrap_err();
        assert!(err.contains("one name"), "{err}");
        assert_eq!(reg.seat_in("u", "room1", "abc").unwrap().handle.name, "pilot");

        // a life is session-wide: both seats return to Active together
        reg.sweep(200);
        assert_eq!(reg.seat_in("u", "room1", "abc").unwrap().step, Step::Elder);
        reg.life("abc", 300).unwrap();
        assert_eq!(reg.seat_in("u", "room1", "abc").unwrap().step, Step::Active);
        assert_eq!(reg.seat_in("u", "room2", "abc").unwrap().step, Step::Active);
    }

    // Two live ids equal ignoring case = refused as ambiguous.
    #[test]
    fn two_live_ids_equal_ignoring_case_are_refused_ambiguous() {
        let mut reg = Registry::new(decay(), None);
        reg.register("u", "r", "h", &parse_handle("a/AbC").unwrap(), 1)
            .unwrap();
        let err = reg
            .register("u", "r", "h", &parse_handle("b/abc").unwrap(), 2)
            .unwrap_err();
        assert!(err.contains("ambiguous"), "loud ambiguity refusal: {err}");
    }

    // A life with no seat is refused: the ear never seats on anyone's behalf.
    #[test]
    fn life_without_a_seat_is_refused() {
        let mut reg = Registry::new(decay(), None);
        let err = reg.life("nobody", 1).unwrap_err();
        assert!(err.contains("no seat"), "{err}");
        assert!(reg.seat("nobody").is_none());
    }

    // journal: append-only JSONL; reload reproduces the registry.
    #[test]
    fn journal_round_trips_and_reproduces_the_registry() {
        let path = temp_path("roundtrip");
        let _ = std::fs::remove_file(&path);
        {
            let mut reg = Registry::new(decay(), Some(path.clone()));
            reg.register("u", "r", "h1", &parse_handle("pilot/abc-123").unwrap(), 1000)
                .unwrap();
            reg.register("u", "r2", "h1", &parse_handle("nav/abc-123").unwrap(), 1000)
                .unwrap();
            reg.life("abc-123", 2000).unwrap();
        }
        let reloaded = Registry::load(decay(), &path).unwrap();
        let seat = reloaded
            .seat_in("u", "r", "abc-123")
            .expect("seat reproduced from journal");
        assert_eq!(seat.handle.name, "pilot");
        assert_eq!(seat.harness, "h1");
        assert_eq!(seat.last_life_ms, 2000);
        assert_eq!(seat.step, Step::Active);
        assert_eq!(reloaded.seats_for("abc-123").len(), 2, "both rooms replayed");
        let _ = std::fs::remove_file(&path);
    }

    // journal: a corrupt line is a loud refusal naming the line, never
    // skipped.
    #[test]
    fn corrupt_journal_line_is_a_loud_refusal_naming_the_line() {
        let path = temp_path("corrupt");
        std::fs::write(
            &path,
            "{\"kind\":\"life\",\"session\":\"a\",\"at_ms\":1}\nNOT JSON\n",
        )
        .unwrap();
        let err = Registry::load(decay(), &path).unwrap_err();
        assert!(err.contains("line 2"), "names the line: {err}");
        assert!(err.contains("NOT JSON"), "names the bytes: {err}");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn reconcile_respects_ghost_grace_window_across_short_restart() {
        let mut reg = Registry::new(decay(), None).with_ghost_grace(Duration::from_secs(60));
        let h = SeatName {
            name: "chorux-lead-2".into(),
            session: "ses-tui-1".into(),
        };
        reg.register_with_wire("u", "mesh-sight", "pi-engine", &h, true, 1_000)
            .unwrap();
        assert_eq!(reg.seat_by_handle("u", "mesh-sight", "chorux-lead-2").unwrap().wire_handle(), "chorux-lead-2");
        // Missing for 10s (harness restart): kept alive within 60s grace
        let r1 = reg.reconcile("pi-engine", &[], 10_000);
        assert!(matches!(r1.as_slice(), [Reconcile::Continued(_)]));
        let r2 = reg.reconcile("pi-engine", &[], 20_000);
        assert!(matches!(r2.as_slice(), [Reconcile::Continued(_)]));
        // Reappears -> grace clock resets
        let r3 = reg.reconcile("pi-engine", &["ses-tui-1".into()], 25_000);
        assert!(matches!(r3.as_slice(), [Reconcile::Continued(_)]));
        // Absent continuously past 60s -> released as ghost
        let r4 = reg.reconcile("pi-engine", &[], 30_000);
        assert!(matches!(r4.as_slice(), [Reconcile::Continued(_)]));
        let r5 = reg.reconcile("pi-engine", &[], 90_000);
        assert!(matches!(r5.as_slice(), [Reconcile::Released(_)]));
        assert!(reg.seat_in("u", "mesh-sight", "ses-tui-1").is_none());
    }

    #[test]
    fn evict_room_seat_clears_refused_nick_and_allows_retry_under_new_name() {
        let path = temp_path("evict-refused-nick");
        let _ = std::fs::remove_file(&path);
        let old = SeatName {
            name: "ops-agent".into(),
            session: "ses_abc".into(),
        };
        let suggested = SeatName {
            name: "ops-agent-2".into(),
            session: "ses_abc".into(),
        };
        {
            let mut reg = Registry::new(decay(), Some(path.clone()));
            reg.register_with_wire("u", "opt-room", "opencode2", &old, true, 1_000)
                .unwrap();
            // Attempting a different name while old is still held is refused
            assert!(reg
                .register_with_wire("u", "opt-room", "opencode2", &suggested, true, 1_500)
                .is_err());
            // Upstream refuses `ops-agent` -> evict clears stale mapping
            assert!(reg.evict_room_seat("u", "opt-room", "ses_abc", "ops-agent", 2_000));
            assert!(!reg.evict_room_seat("u", "opt-room", "ses_abc", "ops-agent", 2_001));
            // Retry under server-suggested `ops-agent-2` now succeeds cleanly
            reg.register_with_wire("u", "opt-room", "opencode2", &suggested, true, 2_500)
                .unwrap();
        }
        let reloaded = Registry::load(decay(), &path).unwrap();
        let seat = reloaded
            .seat_in("u", "opt-room", "ses_abc")
            .expect("new seat survives journal replay");
        assert_eq!(seat.handle.name, "ops-agent-2");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn precision_aliases_include_full_and_short_sid_even_for_bare_handle_seats() {
        let bare = Seat {
            universe: "http://room.example".into(),
            room: "clearing".into(),
            handle: SeatName {
                name: "bird".into(),
                session: "ses_AbC123456789XyZ".into(),
            },
            harness: "opencode-serve:http://127.0.0.1:4096".into(),
            joined_at_ms: 1_000,
            last_life_ms: 1_000,
            step: Step::Active,
            bare_handle: true,
        };
        assert_eq!(bare.wire_handle(), "bird");
        assert_eq!(
            bare.precision_aliases(),
            vec![
                "bird/ses_AbC123456789XyZ".to_string(),
                "bird/ses_AbC1".to_string(),
            ]
        );

        let placeholder = Seat {
            handle: SeatName {
                name: "bird".into(),
                session: "harness:host-a:opencode-serve".into(),
            },
            ..bare
        };
        assert!(
            placeholder.precision_aliases().is_empty(),
            "synthetic harness placeholder seats carry no precision session aliases"
        );
    }
}
