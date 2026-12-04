//! liveness — the EAR'S PRE-POKE CONSULT (card c3d4e5f6).
//!
//! ## The dead-end this closes
//!
//! The pi-rpc and fifo injectors poked their stream blindly. When no session
//! was standing behind the seat, the poke refused — `"{path} has no reader
//! (session dead or ear not armed)"` — and the adapter DEAD-LETTERED the
//! payload. Measured 2026-11-15: **842 bytes dead-lettered** from one line
//! whose session was simply not live at the instant of the poke. The line was
//! already durable on the spool (the spool append precedes every poke), so the
//! dead-letter bought nothing and cost the wake.
//!
//! ## The law (docs/14, made operational)
//!
//! *A wake never manufactures a session, and a session that is not live right
//! now is not a dead session — it is a session that is not live YET.* The ear
//! asks the question the injector was answering the hard way:
//!
//! **is any session live behind this seat?**
//!
//!  * **live** — poke now, today's behaviour exactly.
//!  * **not live** — HOLD. The line stays on the spool (it never left it) and
//!    rides the next wake, when a session is standing. Nothing is dead-lettered
//!    for want of a reader, and nothing is hand-offed to another harness.
//!  * **unknown** — the adapter cannot answer the question (a fifo cannot tell
//!    you who reads it). The poke proceeds VERBATIM: an unanswerable probe is
//!    never evidence that the session is gone, so it may never suppress a wake.
//!
//! The distinction between "not live" and "unknown" is the whole safety
//! argument. A probe that cannot answer must not hold lines forever, so only an
//! adapter that *proves liveness* (`HarnessAdapter::proves_liveness`) may
//! return [`Liveness::Absent`].
//!
//! ## See also
//!
//! [[card:c3d4e5f6-7890-4b12-c3d4-e5f607182933]] — the card that wires this as
//! the unified capacity/idle signal, admission-side consult in
//! `barry/epistemic-engine-orchestrator` (`HarnessStateConsult`).

use std::time::Duration;

use crate::adapters::{AttestedSession, HarnessAdapter};

/// What the harness says about the session a wake is aimed at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Liveness {
    /// A session stands behind the seat — poke it now.
    Live,
    /// The harness attests NO session stands behind the seat (or none at all
    /// on this host). The line is HELD on the spool, never dead-lettered.
    Absent { reason: String },
    /// The adapter cannot answer. The poke proceeds verbatim: an unanswerable
    /// probe is never evidence of death.
    Unknown { reason: String },
}

impl Liveness {
    /// True when the poke must be attempted now.
    pub fn may_poke(&self) -> bool {
        !matches!(self, Liveness::Absent { .. })
    }

    /// The human-readable reason, for the loud log line. `Live` says so.
    pub fn describe(&self) -> String {
        match self {
            Liveness::Live => "live".to_string(),
            Liveness::Absent { reason } => format!("absent: {reason}"),
            Liveness::Unknown { reason } => format!("unknown: {reason}"),
        }
    }
}

/// The consult's own bound. An attest that hangs must not stall the pump, so a
/// timeout is `Unknown` — never `Absent`, never a held line on a wedged probe.
const CONSULT_TIMEOUT: Duration = Duration::from_secs(10);

/// Ask one adapter whether a session is live behind `session_id`.
///
/// `session_id` is empty when the seat is wakeable but names no session (the
/// bare-nick path): the consult then asks only "does this harness have ANY live
/// session", which is exactly the question that separates "nobody is home" from
/// "the wrong id is home".
pub async fn consult(adapter: &dyn HarnessAdapter, session_id: &str) -> Liveness {
    if !adapter.proves_liveness() && session_id.trim().is_empty() {
        // A fifo-style injector answers no session questions at all. Asking it
        // would only ever yield an error, and an error is not evidence.
        return Liveness::Unknown {
            reason: format!(
                "adapter '{}' cannot attest sessions — the poke proceeds verbatim",
                adapter.kind()
            ),
        };
    }
    match tokio::time::timeout(CONSULT_TIMEOUT, adapter.attest()).await {
        Err(_) => Liveness::Unknown {
            reason: format!(
                "adapter '{}' did not answer the attest within {}s — the poke proceeds verbatim",
                adapter.kind(),
                CONSULT_TIMEOUT.as_secs()
            ),
        },
        Ok(Err(reason)) => Liveness::Unknown {
            reason: format!(
                "adapter '{}' refused the attest ({reason}) — the poke proceeds verbatim",
                adapter.kind()
            ),
        },
        Ok(Ok(sessions)) => {
            let verdict = judge(&sessions, session_id, adapter.kind());
            let wanted = session_id.trim();
            if matches!(verdict, Liveness::Absent { .. }) && !wanted.is_empty() {
                // Bounded session lists (e.g. OpenCode v2 /api/session pagination)
                // can omit older live sessions on busy pods. Verify O(1) directly
                // before holding a wake as Absent.
                match tokio::time::timeout(CONSULT_TIMEOUT, adapter.session_exists(wanted)).await {
                    Ok(Some(Ok(true))) => return Liveness::Live,
                    Ok(Some(Ok(false))) => return verdict,
                    Ok(Some(Err(reason))) => {
                        return Liveness::Unknown {
                            reason: format!(
                                "adapter '{}' direct session check failed ({reason}) — the poke proceeds verbatim",
                                adapter.kind()
                            ),
                        };
                    }
                    Err(_) => {
                        return Liveness::Unknown {
                            reason: format!(
                                "adapter '{}' did not answer direct session check within {}s — the poke proceeds verbatim",
                                adapter.kind(),
                                CONSULT_TIMEOUT.as_secs()
                            ),
                        };
                    }
                    Ok(None) => return verdict,
                }
            }
            verdict
        }
    }
}

/// The pure decision — separated from I/O so the whole law is testable.
///
///  * a named `session_id` present in the attestation ⇒ [`Liveness::Live`];
///  * a named `session_id` absent from a NON-EMPTY attestation ⇒
///    [`Liveness::Absent`] (the harness listed its sessions and this is not one
///    of them — a real answer, docs/14: a wake never manufactures a session);
///  * an EMPTY attestation ⇒ [`Liveness::Absent`] (nobody is home at all);
///  * a blank `session_id` with a non-empty attestation ⇒ [`Liveness::Live`].
///
/// An empty attestation is a real answer for an adapter that proved liveness —
/// the `HarnessAdapter::attest` contract requires such an adapter to REFUSE
/// rather than answer empty precisely so the two facts never blur.
pub fn judge(sessions: &[AttestedSession], session_id: &str, kind: &str) -> Liveness {
    let wanted = session_id.trim();
    if sessions.is_empty() {
        return Liveness::Absent {
            reason: format!("adapter '{kind}' attests NO live session on this host"),
        };
    }
    if wanted.is_empty() {
        return Liveness::Live;
    }
    if sessions.iter().any(|s| s.id == wanted) {
        return Liveness::Live;
    }
    Liveness::Absent {
        reason: format!(
            "adapter '{kind}' attests {} live session(s) and '{wanted}' is not among them",
            sessions.len()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn att(id: &str) -> AttestedSession {
        AttestedSession {
            id: id.to_string(),
            last_activity_ms: None,
            title: None,
        }
    }

    /// A stub adapter whose attestation (or refusal) the test scripts.
    struct Stub {
        kind: &'static str,
        proves: bool,
        sessions: Result<Vec<AttestedSession>, String>,
        hang: bool,
    }

    impl HarnessAdapter for Stub {
        fn kind(&self) -> &'static str {
            self.kind
        }
        fn describe(&self) -> String {
            format!("stub:{}", self.kind)
        }
        fn deliver<'a>(
            &'a self,
            _event: &'a serde_json::Value,
            _frame: &'a str,
            _dead: &'a std::path::Path,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
            Box::pin(async move {})
        }
        fn attest<'a>(
            &'a self,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<Vec<AttestedSession>, String>> + Send + 'a,
            >,
        > {
            Box::pin(async move {
                if self.hang {
                    // the paused clock auto-advances past the consult's own
                    // timeout, which is exactly the arm under test
                    tokio::time::sleep(CONSULT_TIMEOUT + Duration::from_secs(1)).await;
                }
                self.sessions.clone()
            })
        }
        fn proves_liveness(&self) -> bool {
            self.proves
        }
    }

    fn stub(
        proves: bool,
        sessions: Result<Vec<AttestedSession>, String>,
        hang: bool,
    ) -> Stub {
        Stub {
            kind: "pi-rpc",
            proves,
            sessions,
            hang,
        }
    }

    #[tokio::test]
    async fn live_session_pokes_now() {
        let a = stub(true, Ok(vec![att("ses_live")]), false);
        assert_eq!(consult(&a, "ses_live").await, Liveness::Live);
        assert!(consult(&a, "ses_live").await.may_poke());
    }

    #[tokio::test]
    async fn no_live_session_is_ABSENT_and_never_pokes() {
        // the 2026-11-15 dead-letter, replayed: the harness answers, and the
        // answer is "nobody is here". The line must be HELD, not dead-lettered.
        let a = stub(true, Ok(vec![]), false);
        let v = consult(&a, "ses_dead").await;
        assert!(matches!(v, Liveness::Absent { .. }), "got {v:?}");
        assert!(!v.may_poke(), "an absent session must never be poked");
        assert!(v.describe().contains("NO live session"), "{v:?}");
    }

    #[tokio::test]
    async fn a_named_id_missing_from_a_nonempty_attestation_is_ABSENT() {
        // the harness listed its sessions and this one is gone — a real answer,
        // and docs/14 is explicit: a wake never manufactures a session.
        let a = stub(true, Ok(vec![att("ses_other")]), false);
        let v = consult(&a, "ses_gone").await;
        assert!(matches!(v, Liveness::Absent { .. }), "got {v:?}");
        assert!(!v.may_poke());
    }

    #[tokio::test]
    async fn a_refusing_adapter_is_UNKNOWN_so_the_poke_proceeds_verbatim() {
        // incapacity is NOT evidence of death — this is the law that keeps a
        // fifo's lines flowing when nothing can be asked about them.
        let a = stub(true, Err("socket unreachable".to_string()), false);
        let v = consult(&a, "ses_x").await;
        assert!(matches!(v, Liveness::Unknown { .. }), "got {v:?}");
        assert!(v.may_poke(), "an unanswerable probe never suppresses a wake");
        assert!(v.describe().contains("socket unreachable"), "{v:?}");
    }

    #[tokio::test]
    async fn an_adapter_that_cannot_prove_liveness_is_never_asked_for_an_id() {
        // a fifo answers no session questions; asking would only manufacture an
        // error, and an error would be mistaken for evidence.
        let a = stub(false, Err("cannot attest sessions".to_string()), false);
        let v = consult(&a, "ses_x").await;
        assert!(matches!(v, Liveness::Unknown { .. }), "got {v:?}");
        assert!(v.may_poke());
    }

    #[tokio::test(start_paused = true)]
    async fn a_hanging_attest_times_out_as_UNKNOWN_never_ABSENT() {
        // a wedged probe must not hold every line forever.
        let a = stub(true, Ok(vec![]), true);
        let v = consult(&a, "ses_x").await;
        assert!(matches!(v, Liveness::Unknown { .. }), "got {v:?}");
        assert!(v.may_poke());
        assert!(v.describe().contains("did not answer the attest"), "{v:?}");
    }

    #[test]
    fn judge_law_is_the_whole_table() {
        let sessions = vec![att("a"), att("b")];
        assert_eq!(judge(&sessions, "a", "k"), Liveness::Live);
        assert_eq!(judge(&sessions, "b", "k"), Liveness::Live);
        assert!(matches!(judge(&sessions, "c", "k"), Liveness::Absent { .. }));
        // a bare-nick seat names no session: any live session answers it
        assert_eq!(judge(&sessions, "", "k"), Liveness::Live);
        assert_eq!(judge(&sessions, "   ", "k"), Liveness::Live);
        // an empty attestation is "nobody home", with or without a name
        assert!(matches!(judge(&[], "a", "k"), Liveness::Absent { .. }));
        assert!(matches!(judge(&[], "", "k"), Liveness::Absent { .. }));
    }
}
