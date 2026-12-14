//! budget — the listener's wake budget (docs/14: *the listener's budget*).
//!
//! Loop protection lives where a line becomes a turn. Directed speech is
//! unbudgeted at the mouth by design, so two sessions answering each other by
//! name could wake each other without end — the guard is here, on the
//! hearing side, and it is one rule for every band and every speaker:
//! velocity, never allowlist.
//!
//! Each speaker has a wake budget toward each seat: a burst allowance that
//! refills slowly. Both parameters are INPUTS — the caller states them (the
//! stated defaults are a burst of 30, refilling 30 a day); nothing here bakes
//! a default in.
//!
//! Over budget, nothing is lost and nothing is refused: the line is HELD for
//! that (speaker, seat) pair and rides the next permitted wake as one batch,
//! in arrival order. A loop degrades into occasional digests.
//!
//! Pure logic: no clock, no IO, no process state. Time arrives as `now_ms`,
//! so a verdict is a function of (inputs, pair, now_ms) alone.

use std::collections::HashMap;

/// Milliseconds in a day — the unit the refill rate is stated in.
const MS_PER_DAY: u64 = 86_400_000;

/// Per-room broadcast anti-storm cooldown (2 minutes): pure `@all`/`@broadcast`
/// (or pure `@swarm-alert`) wakes from multiple speakers in the same room
/// coalesce into at most one wake per window per seat, never hammering
/// unrelated sessions during reply-all bursts.
pub const BROADCAST_COOLDOWN_MS: u64 = 120_000;

/// The budget's two inputs, stated by the caller. Both are per (speaker, seat)
/// pair: every pair gets its own bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budget {
    /// How many wakes a pair may take back-to-back before it is over budget.
    pub burst: u32,
    /// How many wakes a day the pair accrues, continuously, up to `burst`.
    pub refill_per_day: u32,
}

/// Who is speaking, and which seat they are waking — the bucket key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Pair {
    pub speaker: String,
    pub seat: String,
}

impl Pair {
    pub fn new(speaker: impl Into<String>, seat: impl Into<String>) -> Self {
        Pair {
            speaker: speaker.into(),
            seat: seat.into(),
        }
    }
}

/// What the budget decided about one line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// The line rides now, together with everything this pair had held — in
    /// arrival order, oldest first, this line last.
    Permitted { lines: Vec<String> },
    /// Over budget: the line is HELD for this pair. `queued` counts what is
    /// waiting (this line included) — nothing was dropped.
    Held { queued: usize },
}

/// One pair's bucket: tokens available, when they were last topped up, and the
/// lines waiting for the next permitted wake.
#[derive(Debug)]
struct Bucket {
    tokens: u32,
    last_refill_ms: u64,
    held: Vec<String>,
}

/// The budget's live state: one bucket per (speaker, seat) pair, plus
/// per-(band, room, seat) cooldown buckets for pure broadcasts so multi-speaker
/// reply-all bursts cannot bypass per-speaker budgets.
#[derive(Debug)]
pub struct Budgets {
    budget: Budget,
    buckets: HashMap<Pair, Bucket>,
    broadcast_cooldowns: HashMap<Pair, BroadcastBucket>,
}

#[derive(Debug)]
struct BroadcastBucket {
    last_wake_ms: Option<u64>,
    held: Vec<String>,
}

impl Budgets {
    pub fn new(budget: Budget) -> Self {
        Budgets {
            budget,
            buckets: HashMap::new(),
            broadcast_cooldowns: HashMap::new(),
        }
    }

    /// Gate a pure-broadcast line (no direct `@handle`, `@nick`, or topic hit)
    /// under a per-(band+room, seat) cooldown window so multi-speaker reply-all
    /// storms wake each unrelated seat at most once per `cooldown_ms` and
    /// coalesce intervening lines into the next permitted wake (nothing dropped).
    pub fn permit_broadcast(
        &mut self,
        now_ms: u64,
        key: Pair,
        cooldown_ms: u64,
        line: impl Into<String>,
    ) -> Verdict {
        let bucket = self
            .broadcast_cooldowns
            .entry(key)
            .or_insert_with(|| BroadcastBucket {
                last_wake_ms: None,
                held: Vec::new(),
            });
        if let Some(last) = bucket.last_wake_ms {
            if now_ms.saturating_sub(last) < cooldown_ms {
                bucket.held.push(line.into());
                return Verdict::Held {
                    queued: bucket.held.len(),
                };
            }
        }
        bucket.last_wake_ms = Some(now_ms);
        let mut lines = std::mem::take(&mut bucket.held);
        lines.push(line.into());
        Verdict::Permitted { lines }
    }

    pub fn budget(&self) -> Budget {
        self.budget
    }

    /// How many lines this pair is holding right now.
    pub fn held_count(&self, pair: &Pair) -> usize {
        self.buckets.get(pair).map_or(0, |b| b.held.len())
    }

    /// Hold one line WITHOUT spending a token — the liveness hold (card
    /// c3d4e5f6). The pre-poke consult found no live session behind the seat,
    /// so the poke is skipped and the line re-queues here, exactly like an
    /// over-budget line: it rides the next PERMITTED wake, oldest first, and
    /// that wake only happens once a session stands again.
    ///
    /// <p>The line is never dead-lettered for want of a reader — a session
    /// that is not live YET is not a dead session (docs/14: a wake never
    /// manufactures a session, and never loses one either).</p>
    pub fn hold(&mut self, now_ms: u64, pair: Pair, line: impl Into<String>) -> usize {
        let bucket = self.buckets.entry(pair).or_insert_with(|| {
            let budget = self.budget;
            Bucket {
                tokens: budget.burst,
                last_refill_ms: now_ms,
                held: Vec::new(),
            }
        });
        bucket.held.push(line.into());
        bucket.held.len()
    }

    /// May this line wake this seat, now?
    ///
    /// A permitted wake drains everything this pair held and returns it with
    /// the line, oldest first: held lines are delayed, never dropped. An
    /// over-budget line is held and answered with `Held`.
    pub fn permit(&mut self, now_ms: u64, pair: Pair, line: impl Into<String>) -> Verdict {
        let budget = self.budget;
        let step = ms_per_token(budget);
        let bucket = self.buckets.entry(pair).or_insert_with(|| Bucket {
            tokens: budget.burst,
            last_refill_ms: now_ms,
            held: Vec::new(),
        });

        // slow refill: whole tokens only, so the verdict stays a function of
        // the inputs (no fractional state to drift).
        if let Some(step) = step {
            if now_ms > bucket.last_refill_ms {
                let gained = (now_ms - bucket.last_refill_ms) / step;
                if gained > 0 {
                    let gained_u32 = u32::try_from(gained).unwrap_or(u32::MAX);
                    bucket.tokens = bucket
                        .tokens
                        .saturating_add(gained_u32)
                        .min(budget.burst);
                    bucket.last_refill_ms = bucket.last_refill_ms.saturating_add(gained.saturating_mul(step));
                }
            }
        }

        if bucket.tokens == 0 {
            bucket.held.push(line.into());
            return Verdict::Held {
                queued: bucket.held.len(),
            };
        }

        bucket.tokens -= 1;
        let mut lines: Vec<String> = std::mem::take(&mut bucket.held);
        lines.push(line.into());
        debug_assert!(
            !lines.is_empty(),
            "a permitted wake always carries at least the line it permitted"
        );
        Verdict::Permitted { lines }
    }
}

/// One token every this many milliseconds — `None` when the refill rate is
/// zero (a burst-only budget), which is a rate, not an error.
fn ms_per_token(budget: Budget) -> Option<u64> {
    if budget.refill_per_day == 0 {
        None
    } else {
        Some(MS_PER_DAY / budget.refill_per_day as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(speaker: &str, seat: &str) -> Pair {
        Pair::new(speaker, seat)
    }

    #[test]
    fn broadcast_cooldown_coalesces_multi_speaker_reply_all_storm() {
        let mut b = Budgets::new(Budget {
            burst: 30,
            refill_per_day: 30,
        });
        let key = pair("__roll_call__:u/chorux-commons", "seat-neuros");
        assert_eq!(
            b.permit_broadcast(0, key.clone(), BROADCAST_COOLDOWN_MS, "speaker-a: @all drop"),
            Verdict::Permitted {
                lines: vec!["speaker-a: @all drop".to_string()]
            }
        );
        // Speakers B, C, D reply-all within 120s — held, zero extra wakes!
        assert_eq!(
            b.permit_broadcast(10_000, key.clone(), BROADCAST_COOLDOWN_MS, "speaker-b: @all no"),
            Verdict::Held { queued: 1 }
        );
        assert_eq!(
            b.permit_broadcast(20_000, key.clone(), BROADCAST_COOLDOWN_MS, "speaker-c: @all agree"),
            Verdict::Held { queued: 2 }
        );
        // Once cooldown elapses, the next broadcast drains the coalesced batch in order.
        assert_eq!(
            b.permit_broadcast(
                BROADCAST_COOLDOWN_MS,
                key,
                BROADCAST_COOLDOWN_MS,
                "speaker-d: @all summary"
            ),
            Verdict::Permitted {
                lines: vec![
                    "speaker-b: @all no".to_string(),
                    "speaker-c: @all agree".to_string(),
                    "speaker-d: @all summary".to_string(),
                ]
            }
        );
    }

    /// The burst is a hard allowance: the first `burst` lines ride, the next
    /// one is held.
    #[test]
    fn burst_allows_then_holds() {
        let mut b = Budgets::new(Budget {
            burst: 3,
            refill_per_day: 0,
        });
        for i in 0..3 {
            match b.permit(0, pair("speaker", "listener"), format!("l{i}")) {
                Verdict::Permitted { lines } => assert_eq!(lines, vec![format!("l{i}")]),
                other => panic!("line {i} should ride inside the burst: {other:?}"),
            }
        }
        match b.permit(0, pair("speaker", "listener"), "over") {
            Verdict::Held { queued } => assert_eq!(queued, 1, "the over-budget line is held"),
            other => panic!("the fourth line must be held: {other:?}"),
        }
        assert_eq!(b.held_count(&pair("speaker", "listener")), 1);
    }

    /// Refill is slow and continuous in whole tokens: one more token a day at
    /// a rate of one a day, and nothing accumulates past the burst.
    #[test]
    fn refill_grants_one_token_a_day_and_never_exceeds_burst() {
        let mut b = Budgets::new(Budget {
            burst: 1,
            refill_per_day: 1,
        });
        let p = pair("speaker", "listener");
        assert!(matches!(
            b.permit(0, p.clone(), "first"),
            Verdict::Permitted { .. }
        ));
        assert!(
            matches!(
                b.permit(MS_PER_DAY - 1, p.clone(), "too soon"),
                Verdict::Held { .. }
            ),
            "half a day is not a whole token"
        );
        assert!(
            matches!(
                b.permit(MS_PER_DAY, p.clone(), "next day"),
                Verdict::Permitted { .. }
            ),
            "a day's refill permits again"
        );
        // the burst caps what refill can bank
        assert!(matches!(
            b.permit(MS_PER_DAY * 365, p.clone(), "a year later"),
            Verdict::Permitted { .. }
        ));
        assert!(
            matches!(
                b.permit(MS_PER_DAY * 365, p, "same instant"),
                Verdict::Held { .. }
            ),
            "a year of refill cannot exceed a burst of one"
        );
    }

    /// Held lines ride the next permitted wake as one batch, in arrival order,
    /// and none are lost.
    #[test]
    fn held_lines_ride_the_next_permitted_wake_in_order() {
        let mut b = Budgets::new(Budget {
            burst: 1,
            refill_per_day: 1,
        });
        let p = pair("speaker", "listener");
        assert!(matches!(
            b.permit(0, p.clone(), "A"),
            Verdict::Permitted { .. }
        ));
        assert!(matches!(
            b.permit(1, p.clone(), "B"),
            Verdict::Held { queued: 1 }
        ));
        assert!(matches!(
            b.permit(2, p.clone(), "C"),
            Verdict::Held { queued: 2 }
        ));
        assert_eq!(b.held_count(&p), 2);

        match b.permit(MS_PER_DAY, p.clone(), "D") {
            Verdict::Permitted { lines } => assert_eq!(
                lines,
                vec!["B".to_string(), "C".to_string(), "D".to_string()],
                "everything held rides the next permitted wake, oldest first, none lost"
            ),
            other => panic!("the held batch must ride: {other:?}"),
        }
        assert_eq!(
            b.held_count(&p),
            0,
            "the hold is drained by the wake that carried it"
        );
    }

    /// Every speaker has its own budget toward one seat.
    #[test]
    fn speakers_are_independent() {
        let mut b = Budgets::new(Budget {
            burst: 1,
            refill_per_day: 0,
        });
        assert!(matches!(
            b.permit(0, pair("alpha", "listener"), "a1"),
            Verdict::Permitted { .. }
        ));
        assert!(matches!(
            b.permit(0, pair("beta", "listener"), "b1"),
            Verdict::Permitted { .. }
        ));
        assert!(
            matches!(
                b.permit(0, pair("alpha", "listener"), "a2"),
                Verdict::Held { .. }
            ),
            "one speaker's burst does not spend another's"
        );
    }

    /// And every seat has its own budget per speaker.
    #[test]
    fn seats_are_independent() {
        let mut b = Budgets::new(Budget {
            burst: 1,
            refill_per_day: 0,
        });
        assert!(matches!(
            b.permit(0, pair("alpha", "seat-one"), "one"),
            Verdict::Permitted { .. }
        ));
        assert!(matches!(
            b.permit(0, pair("alpha", "seat-two"), "two"),
            Verdict::Permitted { .. }
        ));
        assert!(
            matches!(
                b.permit(0, pair("alpha", "seat-one"), "again"),
                Verdict::Held { .. }
            ),
            "one seat's burst does not spend another's"
        );
    }

    /// Card c3d4e5f6 — the LIVENESS HOLD: a line held because no session was
    /// live is re-queued WITHOUT spending a token, and rides the very next
    /// permitted wake (which is what "delivered on the next live session"
    /// means in the pump's own terms).
    #[test]
    fn a_liveness_hold_rides_the_next_permitted_wake_and_costs_no_token() {
        let mut b = Budgets::new(Budget {
            burst: 1,
            refill_per_day: 0,
        });
        let p = pair("alpha", "seat-one");

        // the consult found nobody home: the line is held, not spent
        assert_eq!(b.hold(0, p.clone(), "held for want of a session"), 1);
        assert_eq!(b.held_count(&p), 1);

        // a session stands again and the next wake is permitted: the held line
        // arrives FIRST, oldest-first, together with the new one
        match b.permit(0, p.clone(), "the new line") {
            Verdict::Permitted { lines } => assert_eq!(
                lines,
                vec![
                    "held for want of a session".to_string(),
                    "the new line".to_string()
                ],
                "the held line is delivered on the next live session, never dropped"
            ),
            other => panic!("a burst token must still be available: {other:?}"),
        }
        assert_eq!(b.held_count(&p), 0, "the hold drained");
    }

    /// Holding does not drain the burst: a hold is a wait, not a spend.
    #[test]
    fn holding_twice_still_leaves_the_burst_intact() {
        let mut b = Budgets::new(Budget {
            burst: 2,
            refill_per_day: 0,
        });
        let p = pair("alpha", "seat-one");
        assert_eq!(b.hold(0, p.clone(), "a"), 1);
        assert_eq!(b.hold(0, p.clone(), "b"), 2);
        match b.permit(0, p.clone(), "c") {
            Verdict::Permitted { lines } => {
                assert_eq!(lines, vec!["a".to_string(), "b".to_string(), "c".to_string()])
            }
            other => panic!("burst 2 untouched by holds: {other:?}"),
        }
        // one token spent so far — the second is still there
        assert!(matches!(
            b.permit(0, p, "d"),
            Verdict::Permitted { .. }
        ));
    }
}
