//! gate.rs — the step-aware, budgeted wake gate (docs/14 "Life and decay" +
//! "The listener's budget").
//!
//! Each wake decision consults the seat's step in the seat registry:
//!
//! | step   | hears                              |
//! |--------|------------------------------------|
//! | Active | its name, roll calls, alarms       |
//! | Idle   | its name, roll calls               |
//! | Elder  | its name only                      |
//!
//! "Its name" has two forms (docs/09, the operator-ratified identity policy):
//! the bare nick is IDENTITY routing and reaches a live claim — the session
//! that holds the claim for that nick; the exact `<nick>/<session id>` is the
//! PRECISION form and pins one session at every step, elders included.
//! `seats::hears(step)` is the single source of that table. The step derives
//! from silence since last life (the registry's sweep), so the gate asks the
//! registry rather than carrying its own clock.
//!
//! The claim is the guard for SPEAKING — only its holder speaks as the nick —
//! so `admits` narrows the bare nick to a live claim. A seat that holds no
//! claim (an elder) is not thereby unreachable: [`identity_probe`] says the
//! bare nick is still ATTEMPTED, the attempt is delivered through the seat's
//! inject, and that inject's own answer is the liveness probe (docs/09, the
//! elder-liveness amendment). A dead elder costs one attempt per backoff
//! window (docs/09: the storm guard), never one per room line.
//!
//! A line the step admits then passes the wake budget (`budget.rs`), keyed per
//! (speaker, seat): over budget the line is HELD (it is already spooled — the
//! journal is never gated), and it rides the next permitted wake as ONE batch,
//! in arrival order, never dropped and never refused.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::budget::{Budget, Budgets, Pair, Verdict};
use crate::seats::{self, Decay, Registry, SeatName, Step};
use crate::Band;

/// Which of the three hearing kinds a line carries. A line may carry several
/// (e.g. an alarm that also names the seat); the flags are kept separate so
/// the step's `hears` table decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Address {
    /// A direct `@handle` (this seat's exact token, the precision form).
    pub named: bool,
    /// The bare `@nick` — identity routing to the nick's live claim. Distinct
    /// from `named`: this form stops at the horizon (an elder holds no claim).
    pub identity: bool,
    /// `@all` / `@broadcast` — a roll call.
    pub roll_call: bool,
    /// `@swarm-alert` — an alarm.
    pub alarm: bool,
    /// First-class topic subscription match (`--sub <topic>` against opaque event `formats`).
    pub topic: bool,
}

/// Is `from` this seat's own speech?
///
/// The exact-token law (docs/09, card b716fd0e D2): a seat is spoken as its
/// PRECISION form `<nick>/<session id>` or as its bare nick, and as nothing
/// else. A prefix neighbour is a different seat — `omo-3` speaking is not
/// `omo` speaking — so the comparison is whole-string, never a prefix, never
/// a substring. A session seat matches both its forms; a lane seat matches
/// only the nick it was configured with.
pub fn speaks_as(from: &str, handle: &str, nick: &str) -> bool {
    let from = from.trim();
    !from.is_empty()
        && (from.eq_ignore_ascii_case(nick) || from.eq_ignore_ascii_case(handle))
}

pub fn normalize_topic(raw: &str) -> Option<String> {
    let low = raw.trim().to_lowercase();
    let stripped = low
        .strip_prefix("topic#")
        .or_else(|| low.strip_prefix("sub#"))
        .unwrap_or(&low)
        .trim();
    if stripped.is_empty() {
        None
    } else {
        Some(stripped.to_string())
    }
}

pub fn extract_event_formats(event: &serde_json::Value) -> Vec<String> {
    event
        .get("formats")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

pub fn matches_topic(event_formats: &[String], subscribed: &[String]) -> bool {
    if event_formats.is_empty() || subscribed.is_empty() {
        return false;
    }
    let subs: Vec<String> = subscribed.iter().filter_map(|s| normalize_topic(s)).collect();
    if subs.is_empty() {
        return false;
    }
    event_formats
        .iter()
        .filter_map(|f| normalize_topic(f))
        .any(|f| subs.iter().any(|s| s == &f))
}

/// Read the hearing flags out of a line. `None` when the line addresses no
/// seat (or is the speaker's own line — self-skip, docs/09). Quote
/// non-amplification is inherited from `mention_tokens_outside_quotes`.
pub fn address(text: &str, handle: &str, nick: &str, also: &[String], from: &str) -> Option<Address> {
    address_with_topics(text, &[], handle, nick, also, &[], from)
}

pub fn address_with_topics(
    text: &str,
    formats: &[String],
    handle: &str,
    nick: &str,
    also: &[String],
    topics: &[String],
    from: &str,
) -> Option<Address> {
    if speaks_as(from, handle, nick) {
        return None;
    }
    let mut a = Address {
        named: false,
        identity: false,
        roll_call: false,
        alarm: false,
        topic: matches_topic(formats, topics),
    };
    for token in crate::broadcast_tokens_in_header(text) {
        match token.as_str() {
            "swarm-alert" => a.alarm = true,
            "all" | "broadcast" => a.roll_call = true,
            _ => {}
        }
    }
    for token in crate::mention_tokens_outside_quotes(text) {
        match token.as_str() {
            "swarm-alert" | "all" | "broadcast" => {}
            _ => {
                if token.eq_ignore_ascii_case(handle)
                    || also
                        .iter()
                        .any(|t| token.eq_ignore_ascii_case(t.trim_start_matches('@')))
                {
                    a.named = true;
                }
                if token.eq_ignore_ascii_case(nick) {
                    a.identity = true;
                }
            }
        }
    }
    if a.named || a.identity || a.roll_call || a.alarm || a.topic {
        Some(a)
    } else {
        None
    }
}

/// Does this step still hold a live claim? Active and Idle are seated; an
/// elder was released in the room (`Left`), so its nick is unclaimed until
/// its session speaks again.
pub fn holds_claim(step: Step) -> bool {
    step != Step::Elder
}

/// Does a seat at `step` hear a line carrying `a` on the claim's authority?
/// `seats::hears` answers for the step; the bare nick is narrowed by the
/// claim — identity routing reaches a live claim only, never an elder. The
/// exact token is unaffected by the step beyond `hears` itself.
///
/// An elder's bare nick is not refused here, it is UNPROVEN: [`identity_probe`]
/// names the delivery attempt the caller must make through the seat's inject.
pub fn admits(step: Step, a: Address) -> bool {
    let h = seats::hears(step);
    let named = a.named || (a.identity && holds_claim(step));
    (named && h.name) || ((a.roll_call || a.topic) && h.roll_calls) || (a.alarm && h.alarms)
}

/// Does the bare nick still ATTEMPT a seat that holds no live claim?
///
/// True exactly for a line whose only name form is the bare nick, at a step
/// that hears its name and has no claim (an elder). The caller injects the
/// frame and treats the inject's answer as the liveness probe (docs/09: the
/// everyday form must reach a LIVE session even after its claim was released;
/// the claim's death is not the session's death). A line carrying the exact
/// token as well is admitted by `admits` and must not be probed twice.
pub fn identity_probe(step: Step, a: Address) -> bool {
    a.identity && !a.named && !holds_claim(step) && seats::hears(step).name
}

/// The gate's verdict for one line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// The step does not hear this line: nothing is spooled or poked.
    Skip,
    /// Over budget: the line is HELD for its (speaker, seat) pair. Already
    /// spooled; it rides the next permitted wake. `queued` counts the hold.
    Held { queued: usize },
    /// The line rides now, together with everything this pair held — arrival
    /// order, oldest first, this line last.
    Deliver { lines: Vec<String>, band: Band },
}

/// One seat's gate: the seat registry (for the step) and the wake budget.
pub struct Gate {
    universe: String,
    room: String,
    session: String,
    decay: Decay,
    registry: Registry,
    budgets: Budgets,
}

impl Gate {
    /// Build the gate for one seat. The seat is registered as Active at
    /// `now_ms`; its step advances by `sweep`/`life` (silence since last
    /// life). Population today is the configured seat — join-registration is
    /// the next leaf, not this one.
    pub fn new(
        decay: Decay,
        budget: Budget,
        universe: &str,
        room: &str,
        session: &str,
        now_ms: u64,
    ) -> Result<Self, String> {
        let mut registry = Registry::new(decay, None);
        registry.register(
            universe,
            room,
            "configured",
            &SeatName {
                name: session.to_string(),
                session: session.to_string(),
            },
            now_ms,
        )?;
        Ok(Gate {
            universe: universe.to_string(),
            room: room.to_string(),
            session: session.to_string(),
            decay,
            registry,
            budgets: Budgets::new(budget),
        })
    }

    pub fn decay(&self) -> &Decay {
        &self.decay
    }

    /// The seat's step now, after applying decay (silence since last life).
    pub fn step(&mut self, now_ms: u64) -> Step {
        self.registry.sweep(now_ms);
        self.registry
            .seat_in(&self.universe, &self.room, &self.session)
            .map(|s| s.step)
            .unwrap_or(Step::Active)
    }

    /// Any observed life returns the seat to Active and refreshes its clock.
    pub fn life(&mut self, now_ms: u64) {
        let _ = self.registry.life(&self.session, now_ms);
    }

    /// Decide one line for this seat.
    pub fn decide(&mut self, now_ms: u64, from: &str, a: Address, frame: String) -> Decision {
        let step = self.step(now_ms);
        if !admits(step, a) {
            return Decision::Skip;
        }
        let band = if a.alarm { Band::Alert } else { Band::Info };
        let pure_broadcast =
            (a.roll_call || a.alarm) && !a.named && !a.identity && !a.topic;
        let verdict = if pure_broadcast {
            let scope = if a.alarm {
                format!("__alarm__:{}/{}", self.universe, self.room)
            } else {
                format!("__roll_call__:{}/{}", self.universe, self.room)
            };
            self.budgets.permit_broadcast(
                now_ms,
                Pair::new(scope, self.session.clone()),
                crate::budget::BROADCAST_COOLDOWN_MS,
                frame,
            )
        } else {
            self.budgets
                .permit(now_ms, Pair::new(from, self.session.clone()), frame)
        };
        match verdict {
            Verdict::Held { queued } => Decision::Held { queued },
            Verdict::Permitted { lines } => Decision::Deliver { lines, band },
        }
    }
}

/// Unix milliseconds — the one clock the gate and the budget share.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    const NONE_ALSO: &[String] = &[];

    fn addr_named() -> Address {
        Address {
            named: true,
            identity: false,
            roll_call: false,
            alarm: false,
            topic: false,
        }
    }
    fn addr_identity() -> Address {
        Address {
            named: false,
            identity: true,
            roll_call: false,
            alarm: false,
            topic: false,
        }
    }
    fn addr_roll() -> Address {
        Address {
            named: false,
            identity: false,
            roll_call: true,
            alarm: false,
            topic: false,
        }
    }
    fn addr_alarm() -> Address {
        Address {
            named: false,
            identity: false,
            roll_call: false,
            alarm: true,
            topic: false,
        }
    }

    /// Two days active, seven days horizon, message-scale for tests.
    fn decay() -> Decay {
        Decay::new(Duration::from_secs(2 * 86_400), Duration::from_secs(7 * 86_400)).unwrap()
    }

    fn gate(burst: u32, refill: u32) -> Gate {
        Gate::new(
            decay(),
            Budget {
                burst,
                refill_per_day: refill,
            },
            "u",
            "r",
            "seat",
            0,
        )
        .unwrap()
    }

    fn named(from: &str) -> Address {
        let _ = from;
        addr_named()
    }

    /// `address` reads the three kinds, and self-skip/quote law holds.
    #[test]
    fn address_reads_name_roll_and_alarm() {
        let also: Vec<String> = vec!["@team".to_string()];
        let a = address("@me @all @swarm-alert", "me", "nope", &also, "pilot").unwrap();
        assert!(a.named && a.roll_call && a.alarm);
        let a = address("hello @all", "me", "nope", NONE_ALSO, "pilot").unwrap();
        assert!(!a.named && a.roll_call && !a.alarm);
        let a = address("for @team", "me", "nope", &also, "pilot").unwrap();
        assert!(a.named);
        assert!(address("no mentions here", "me", "nope", NONE_ALSO, "pilot").is_none());
        assert!(
            address("@me", "me", "nope", NONE_ALSO, "me").is_none(),
            "self-skip"
        );
        assert!(
            address("> @me quoted", "me", "nope", NONE_ALSO, "pilot").is_none(),
            "quote non-amplification"
        );
        // Body-prose broadcast tokens and inline/fenced code spans never wake as broadcasts
        assert!(
            address(
                "@other — refusing sync.\n3. @all IS ON THIS LINE.\nAND ON THE ADDRESSING: @all and @swarm-alert are documented.",
                "me",
                "nope",
                NONE_ALSO,
                "pilot"
            )
            .is_none(),
            "broadcast tokens in body paragraphs must not wake unrelated seats"
        );
        assert!(
            address("please stop using `@all` or `@me` in code", "me", "nope", NONE_ALSO, "pilot")
                .is_none(),
            "inline backtick code spans must not wake"
        );
        assert!(
            address("```\n@all\n@me\n```", "me", "nope", NONE_ALSO, "pilot").is_none(),
            "fenced code blocks must not wake"
        );
        // Header-prefix broadcast still works with em-dash body separator
        let a = address("@other @all — DO NOT SYNC", "me", "nope", NONE_ALSO, "pilot").unwrap();
        assert!(a.roll_call && !a.named);
        // Direct @handle mentions still work on body lines outside quotes/code
        let a = address("first line\nplease check @me", "me", "nope", NONE_ALSO, "pilot").unwrap();
        assert!(a.named && !a.roll_call);
    }

    /// Per step and band.
    #[test]
    fn active_hears_name_roll_and_alarm() {
        let mut g = gate(100, 0);
        // now=0: under the active window
        assert_eq!(
            g.decide(0, "pilot", addr_named(), "n".into()),
            Decision::Deliver {
                lines: vec!["n".to_string()],
                band: Band::Info
            }
        );
        assert!(matches!(
            g.decide(0, "pilot", addr_roll(), "r".into()),
            Decision::Deliver { .. }
        ));
        assert!(matches!(
            g.decide(0, "pilot", addr_alarm(), "a".into()),
            Decision::Deliver { band: Band::Alert, .. }
        ));
    }

    #[test]
    fn idle_hears_name_and_roll_but_not_alarms() {
        let mut g = gate(100, 0);
        // two days: at the active-window edge -> Idle (silence under horizon)
        let idle_now = 2 * 86_400 * 1000;
        assert_eq!(g.step(idle_now), Step::Idle);
        assert!(matches!(
            g.decide(idle_now, "pilot", addr_named(), "n".into()),
            Decision::Deliver { .. }
        ));
        assert!(matches!(
            g.decide(idle_now, "pilot", addr_roll(), "r".into()),
            Decision::Deliver { .. }
        ));
        assert_eq!(
            g.decide(idle_now, "pilot", addr_alarm(), "a".into()),
            Decision::Skip,
            "an alarm is for sessions at work; an idle seat sleeps through it"
        );
    }

    #[test]
    fn elder_is_woken_by_name_only() {
        let mut g = gate(100, 0);
        let elder_now = 7 * 86_400 * 1000;
        assert_eq!(g.step(elder_now), Step::Elder);
        assert!(matches!(
            g.decide(elder_now, "pilot", addr_named(), "n".into()),
            Decision::Deliver { .. }
        ));
        assert_eq!(g.decide(elder_now, "pilot", addr_roll(), "r".into()), Decision::Skip);
        assert_eq!(g.decide(elder_now, "pilot", addr_alarm(), "a".into()), Decision::Skip);
    }

    /// The two-form law (docs/09): a bare nick is identity routing and wakes
    /// the seat whose session holds the claim for that nick.
    #[test]
    fn bare_nick_wakes_the_live_claimed_seat() {
        let mut g = gate(100, 0);
        assert!(matches!(
            g.decide(0, "pilot", addr_identity(), "n".into()),
            Decision::Deliver { .. }
        ));
        // idle: the claim still stands, so the bare nick still reaches it
        let idle_now = 2 * 86_400 * 1000;
        assert_eq!(g.step(idle_now), Step::Idle);
        assert!(matches!(
            g.decide(idle_now, "pilot", addr_identity(), "n".into()),
            Decision::Deliver { .. }
        ));
    }

    /// A bare nick is never ADMITTED for an elder — its claim was released in
    /// the room — but it is still ATTEMPTED: the inject is the liveness probe
    /// (docs/09 elder-liveness amendment), while the precision form pins the
    /// same session without one.
    #[test]
    fn bare_nick_at_an_elder_is_an_attempt_not_a_claim_admission() {
        let mut g = gate(100, 0);
        let elder_now = 7 * 86_400 * 1000;
        assert_eq!(g.step(elder_now), Step::Elder);
        assert_eq!(
            g.decide(elder_now, "pilot", addr_identity(), "n".into()),
            Decision::Skip,
            "an elder holds no claim: the gate admits nothing on the claim's authority"
        );
        assert!(
            identity_probe(Step::Elder, addr_identity()),
            "the bare nick is still attempted through the seat's inject"
        );
        assert!(matches!(
            g.decide(elder_now, "pilot", addr_named(), "n".into()),
            Decision::Deliver { .. }
        ));
    }

    /// The probe exists only where the claim is gone and the bare nick is the
    /// only name form: never at a live claim (the claim already proves
    /// liveness), never for a roll call or an alarm (an elder sleeps through
    /// those), and not for a line that also carries the exact token.
    #[test]
    fn identity_probe_is_exactly_the_claimless_bare_nick() {
        assert!(!identity_probe(Step::Active, addr_identity()));
        assert!(!identity_probe(Step::Idle, addr_identity()));
        assert!(identity_probe(Step::Elder, addr_identity()));
        assert!(!identity_probe(Step::Elder, addr_named()));
        assert!(!identity_probe(Step::Elder, addr_roll()));
        assert!(!identity_probe(Step::Elder, addr_alarm()));
        assert!(!identity_probe(
            Step::Elder,
            Address {
                named: true,
                identity: true,
                roll_call: false,
                alarm: false,
                topic: false,
            }
        ));
    }

    #[test]
    fn topic_subscription_actively_wakes_without_mention_and_respects_self_skip() {
        let formats = vec!["topic#release-drop".to_string()];
        let topics = vec!["release-drop".to_string()];
        let a = address_with_topics("v0.7.21 ready", &formats, "me", "me", NONE_ALSO, &topics, "ci")
            .expect("subscribed topic must wake without @mention");
        assert!(a.topic);
        assert!(admits(Step::Active, a));
        assert!(admits(Step::Idle, a));
        assert!(!admits(Step::Elder, a));

        assert!(
            address_with_topics("v0.7.21 ready", &formats, "me", "me", NONE_ALSO, &topics, "me")
                .is_none(),
            "self-skip still holds on subscribed topic"
        );
        assert!(
            address_with_topics(
                "unrelated",
                &["topic#other".to_string()],
                "me",
                "me",
                NONE_ALSO,
                &topics,
                "ci"
            )
            .is_none(),
            "unsubscribed topic must not wake"
        );
    }

    /// Card b716fd0e D2 — the exact-token law on SPEAKERS, not only on
    /// addresses: a lane seat (`--nick omo`) is spoken as `omo` and nothing
    /// else. `omo-3`'s speech is a different seat's line, so it must never be
    /// mistaken for the lane's own (that mistake silenced the address AND
    /// swallowed the line).
    #[test]
    fn speaks_as_is_the_whole_token_never_a_prefix() {
        let none: Vec<String> = Vec::new();
        assert!(speaks_as("omo", "omo", "omo"));
        assert!(speaks_as("OMO", "omo", "omo"), "case-insensitive, as the room records it");
        assert!(!speaks_as("omo-3", "omo", "omo"), "the longer lane is another seat");
        assert!(!speaks_as("omo3", "omo", "omo"));
        assert!(!speaks_as("", "omo", "omo"), "unattributed speech is nobody's own");
        assert!(speaks_as("pilot/abc", "pilot/abc", "pilot"));
        assert!(speaks_as("pilot", "pilot/abc", "pilot"));
        assert!(!speaks_as("pilot/abcd", "pilot/abc", "pilot"));
        // the address reader uses the same predicate: `omo-3` naming `@omo`
        // is a real mention, and `omo` naming it is the seat's own quiet line
        assert!(address("@omo go", "omo", "omo", &none, "omo-3").is_some());
        assert!(address("@omo go", "omo", "omo", &none, "omo").is_none());
    }

    /// The precision form pins exactly one session: the token is matched whole,
    /// so prefix neighbors are a different seat.
    #[test]
    fn scoped_token_pins_exactly() {
        let a = address("@lane/abc go", "lane/abc", "lane", NONE_ALSO, "pilot").unwrap();
        assert!(a.named && !a.identity);
        assert!(admits(Step::Active, a));
        for neighbor in ["@lane/abcd go", "@lane/ab go", "@lane/a go"] {
            assert!(
                address(neighbor, "lane/abc", "lane", NONE_ALSO, "pilot").is_none(),
                "{neighbor} names a different seat"
            );
        }
    }

    /// Both forms coexist: they name the same seat on one line, each keeps its
    /// own reach (the elder answers only the precise one), and a foreign nick
    /// is untouched by either.
    #[test]
    fn both_forms_coexist() {
        let a = address("@lane @lane/abc go", "lane/abc", "lane", NONE_ALSO, "pilot")
            .unwrap();
        assert!(a.named && a.identity, "one line can carry both forms");
        assert!(admits(Step::Active, a));
        assert!(admits(Step::Idle, a));
        assert!(admits(Step::Elder, a), "the exact token still reaches the elder");
        assert!(address("@lane/abc go", "watch/xyz", "watch", NONE_ALSO, "pilot").is_none());
        assert!(address("@watch go", "lane/abc", "lane", NONE_ALSO, "pilot").is_none());
    }

    /// Any life returns the seat to Active.
    #[test]
    fn life_returns_the_seat_to_active() {
        let mut g = gate(100, 0);
        let elder_now = 7 * 86_400 * 1000;
        assert_eq!(g.step(elder_now), Step::Elder);
        g.life(elder_now);
        assert_eq!(g.step(elder_now), Step::Active);
        assert!(matches!(
            g.decide(elder_now, "pilot", addr_alarm(), "a".into()),
            Decision::Deliver { .. }
        ));
    }

    /// The budget holds an over-budget line and drains it, with this line, on
    /// the next permitted wake — arrival order, nothing lost.
    #[test]
    fn budget_holds_then_drains_one_batch_in_order() {
        // burst 1, refill 1/day
        let mut g = gate(1, 1);
        assert_eq!(
            g.decide(0, "pilot", addr_named(), "A".into()),
            Decision::Deliver {
                lines: vec!["A".to_string()],
                band: Band::Info
            }
        );
        assert_eq!(
            g.decide(1, "pilot", addr_named(), "B".into()),
            Decision::Held { queued: 1 },
            "over budget -> HELD, never dropped and never refused"
        );
        assert_eq!(
            g.decide(2, "pilot", addr_named(), "C".into()),
            Decision::Held { queued: 2 }
        );
        // one day's refill permits, and the whole hold rides along
        let next_day = 86_400 * 1000;
        assert_eq!(
            g.decide(next_day, "pilot", addr_named(), "D".into()),
            Decision::Deliver {
                lines: vec!["B".to_string(), "C".to_string(), "D".to_string()],
                band: Band::Info
            },
            "held lines ride the next permitted wake as one batch, oldest first"
        );
    }

    /// Independent speakers and seats keep separate budgets.
    #[test]
    fn budgets_are_per_speaker_and_per_seat() {
        let mut g = gate(1, 0);
        assert!(matches!(
            g.decide(0, "alpha", addr_named(), "a1".into()),
            Decision::Deliver { .. }
        ));
        // a different speaker has its own allowance
        assert!(matches!(
            g.decide(0, "beta", addr_named(), "b1".into()),
            Decision::Deliver { .. }
        ));
        // the first speaker is out
        assert!(matches!(
            g.decide(0, "alpha", addr_named(), "a2".into()),
            Decision::Held { .. }
        ));
    }

    #[test]
    fn address_matches_mixed_case_handle_nick_and_aliases_case_insensitively() {
        let handle = "bird/ses_AbC123456789XyZ";
        let also = vec![
            "bird/ses_AbC123456789XyZ".to_string(),
            "bird/ses_AbC1".to_string(),
        ];

        // Mixed-case base62 session ID mention must match despite mention_tokens lowercasing
        let exact = address("@bird/ses_AbC123456789XyZ please reply", handle, "bird", &also, "human")
            .expect("mixed-case precision mention must wake");
        assert!(exact.named);
        assert!(!exact.identity);

        // Lowercased precision mention matches mixed-case handle
        let lowered = address("@bird/ses_abc123456789xyz please reply", handle, "bird", &also, "human")
            .expect("lowercased precision mention must wake");
        assert!(lowered.named);

        // 8-char short session alias matches case-insensitively
        let short = address("@bird/ses_AbC1 check status", "bird", "bird", &also, "human")
            .expect("8-char alias must wake bare-handle seat");
        assert!(short.named);

        // Mixed-case bare nick matches identity
        let nick_hit = address("@BIRD check status", handle, "Bird", &[], "human")
            .expect("case-insensitive bare nick must match identity");
        assert!(nick_hit.identity);
        assert!(!nick_hit.named);

        // Different session ID on the same nick must never match
        assert!(
            address("@bird/ses_Other999999999XyZ hello", handle, "bird", &also, "human").is_none(),
            "a different session ID must not wake this seat"
        );
    }
}
