//! adapters — how a wake crosses the wall into one harness.
//!
//! Two families exist (ear/DESIGN.md plug points):
//! - **in-daemon adapters** (this registry): the daemon pokes the harness
//!   from outside — fifo, pi-rpc, hook. Adding a harness = one file
//!   implementing [`HarnessAdapter`] + one line in [`builders`]. No core
//!   edits anywhere else; that is the no-drama bar.
//! - **in-harness extensions** (e.g. paw/chorux-ear.ts): the ear lives
//!   INSIDE the session and calls the harness's own injection API. They
//!   cannot be daemon-side by construction and are not in this registry.
//!
//! Law carried by every adapter: never drop a wake quietly — every refusal
//! dead-letters the exact payload to <state>/dead.jsonl, loud.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;

pub mod antigravity;
pub mod fifo;
pub mod hook;
pub mod omo_rpc;
pub mod opencode_serve;
pub mod pi_engine;
pub mod pi_rpc;

/// One session a harness attests as live: its id, and — where the harness
/// tracks it — the last activity seen for that session (unix ms).
///
/// `last_activity_ms` is `None` when the harness does not report one. That is
/// deliberately not `Some(0)`: "unknown" and "active at the epoch" are
/// different facts, and the ear's own clock (silence since the session last
/// showed life) is the fallback for the first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttestedSession {
    pub id: String,
    pub last_activity_ms: Option<u64>,
    pub title: Option<String>,
}

/// Optional env var pinning exchange-tier `auto_seat_home()` and harness
/// home-seat spawn-on-wake to one exact session title (e.g.
/// `CHORUX_HOME_SESSION_TITLE="chorux room seat"`). Fail-closed: when set and
/// live sessions exist on the serve with different titles (such as private
/// Telegram user chats), `auto_seat_home()` NEVER falls back to
/// `max(last_activity_ms)`.
pub const HOME_SESSION_TITLE_ENV: &str = "CHORUX_HOME_SESSION_TITLE";

/// Returns the trimmed `CHORUX_HOME_SESSION_TITLE` value if set and non-empty.
pub fn home_session_title() -> Option<String> {
    std::env::var(HOME_SESSION_TITLE_ENV)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

pub trait HarnessAdapter: Send + Sync {
    fn kind(&self) -> &'static str;
    fn describe(&self) -> String;
    /// Deliver one wake: `event` is the raw room event, `frame` the quoted
    /// provenance line, `dead` the dead-letter sink. Every refusal
    /// dead-letters; nothing is dropped quietly.
    fn deliver<'a>(
        &'a self,
        event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

    /// The harness's live sessions — `(id; last activity where known)`.
    ///
    /// This is the whole truth a session seat rests on (docs/14: *a seat
    /// exists exactly while a session stands behind it*), so an adapter that
    /// cannot answer refuses here. It must NOT return an empty list: "I cannot
    /// attest" and "the harness has no sessions" are different facts, and the
    /// second silently releases every seat on the host.
    fn attest<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AttestedSession>, String>> + Send + 'a>> {
        Box::pin(async move { Err(format!("adapter {} cannot attest sessions", self.kind())) })
    }

    /// Deliver one wake to one session id — the session-seat path.
    ///
    /// Like [`HarnessAdapter::deliver`] every refusal dead-letters, loud. It
    /// differs in what it refuses to do: it never resolves by title and never
    /// creates a session, so a wake for a session the harness no longer has is
    /// a dead-letter, not a new session (docs/14: *a wake never manufactures a
    /// session*).
    fn deliver_to<'a>(
        &'a self,
        session_id: &'a str,
        _event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let reason = format!(
                "adapter {} cannot deliver to session {session_id}",
                self.kind()
            );
            dead_letter(dead, self.kind(), frame, &reason).await;
        })
    }

    /// Does this adapter ANSWER the liveness probe (`attest()` pre-poke consult)?
    ///
    /// An adapter that cannot prove liveness refuses every probe (its elders
    /// stay reachable by the exact form), and that incapacity is NOT evidence
    /// that the session is gone — so its refusals never accumulate toward a
    /// retirement. Only an adapter that can tell a dead session from a live
    /// one counts (docs/14: *the seat's retirement*).
    fn proves_liveness(&self) -> bool {
        false
    }

    /// Does this adapter implement `probe_session()` so that probe refusals
    /// are real evidence of a dead session (counting toward elder retirement)?
    ///
    /// Distinct from `proves_liveness()`: FIFO-based adapters (`fifo`, `pi-rpc`)
    /// can answer pre-poke reader liveness via `attest()`, but cannot probe a
    /// specific named session via `probe_session()`, so their default refusal
    /// must NEVER accumulate toward retiring an elder.
    fn proves_session_retirement(&self) -> bool {
        false
    }

    /// Deliver one wake to one session id AND report the harness's own answer
    /// — the LIVENESS PROBE (docs/09/14, the elder-liveness amendment).
    ///
    /// A seat that holds no live claim (an elder) is still wakeable by its
    /// everyday bare nick: the caller makes this call and `Ok(())` means the
    /// inject landed — the session is alive, its turn starts, its harness
    /// re-claims as its own reflex. `Err(reason)` means no session stands
    /// behind the id: the caller backs off (the storm guard) and logs a quiet
    /// dead-elder skip.
    ///
    /// Unlike [`HarnessAdapter::deliver_to`] a refusal does NOT dead-letter:
    /// a dead elder is an expected, quiet skip, and one DLQ line per room line
    /// would be noise, not a signal. The default refuses — an adapter that
    /// cannot prove liveness must not answer `Ok`; queueing a frame somewhere
    /// is never evidence that a session lives behind it.
    fn probe_session<'a>(
        &'a self,
        session_id: &'a str,
        _frame: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            Err(format!(
                "adapter {} cannot prove session {session_id} liveness",
                self.kind()
            ))
        })
    }

    /// Direct O(1) liveness check for ONE specific session id when the
    /// bounded `attest()` list does not contain it (e.g. a busy OpenCode v2
    /// serve whose session history exceeds the list page size). Returns:
    /// - `None` if this adapter has no direct per-session lookup (default);
    /// - `Some(Ok(true))` if the session is confirmed live;
    /// - `Some(Ok(false))` if confirmed absent (HTTP 404);
    /// - `Some(Err(reason))` if the direct check itself was indeterminate.
    fn session_exists<'a>(
        &'a self,
        _session_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<Result<bool, String>>> + Send + 'a>> {
        Box::pin(async { None })
    }

    /// Spawn a fresh session in this harness and immediately deliver the wake
    /// prompt to it (used when a connected harness's home seat or an absent
    /// session receives a wake so the harness never stays unwakeable).
    /// Returns the newly spawned session id on success.
    fn spawn_and_deliver<'a>(
        &'a self,
        _title: &'a str,
        _frame: &'a str,
        _dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
        Box::pin(async move {
            Err(format!(
                "adapter {} does not support spawn_and_deliver",
                self.kind()
            ))
        })
    }
}

/// Opt-in env var enabling session creation on wake.
///
/// Session creation on wake is HARD-BLOCKED by default: waking EXISTING live
/// seats (direct or broadcast) is always permitted, while minting brand-new
/// LLM sessions on wake is refused unless the operator explicitly sets
/// `CHORUX_EAR_ALLOW_SESSION_SPAWN=1` (or `true`/`yes`).
pub const ALLOW_SESSION_SPAWN_ENV: &str = "CHORUX_EAR_ALLOW_SESSION_SPAWN";

pub fn parse_allow_session_spawn(raw: Option<&str>) -> bool {
    match raw {
        Some(v) => matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"),
        None => false,
    }
}

pub fn session_spawn_enabled() -> bool {
    parse_allow_session_spawn(std::env::var(ALLOW_SESSION_SPAWN_ENV).ok().as_deref())
}

pub type Builder = fn(&str) -> Result<Box<dyn HarnessAdapter>, String>;

/// The registry. A new harness lands as `("kind", module::build)` here.
pub fn builders() -> &'static [(&'static str, Builder)] {
    &[
        ("fifo", fifo::build),
        ("pi-rpc", pi_rpc::build),
        ("pi-engine", pi_engine::build),
        ("hook", hook::build),
        ("opencode-serve", opencode_serve::build),
        ("omo-rpc", omo_rpc::build),
        ("antigravity", antigravity::build),
    ]
}

fn kinds() -> String {
    builders()
        .iter()
        .map(|(k, _)| *k)
        .collect::<Vec<_>>()
        .join("|")
}

/// Parse `<kind>:<arg>` (`--inject fifo:...`, config-file inject entries).
pub fn build(spec: &str) -> Result<Box<dyn HarnessAdapter>, String> {
    let (kind, arg) = spec.split_once(':').ok_or_else(|| {
        format!(
            "inject spec '{spec}': want <kind>:<arg> (kinds: {})",
            kinds()
        )
    })?;
    for (k, b) in builders() {
        if *k == kind {
            return b(arg);
        }
    }
    Err(format!(
        "inject spec '{spec}': unknown adapter '{kind}' (kinds: {})",
        kinds()
    ))
}

pub(crate) async fn dead_letter(dead: &Path, adapter: &str, payload: &str, reason: &str) {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    append_jsonl(
        dead,
        &serde_json::json!({
            "dlq_at_unix_ms": ms,
            "adapter": adapter,
            "reason": reason,
            "line": payload,
        }),
    )
    .await;
    eprintln!(
        "chorux-ear: dead-lettered {} bytes to {}",
        payload.len(),
        dead.display()
    );
}

pub(crate) async fn append_jsonl(f: &Path, v: &Value) {
    // a ~100-byte local append: plain std, no spawn_blocking indirection —
    // the ear's spool must land with OS semantics, nothing in between
    use std::io::Write;
    let res = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .append(true)
        .open(f)
        .and_then(|mut file| file.write_all(format!("{v}\n").as_bytes()));
    if let Err(e) = res {
        // the ear kill condition: never drop a wake — or its dead-letter — quietly
        eprintln!("chorux-ear: spool append failed at {}: {e}", f.display());
    }
}

pub(crate) fn shellexpand(p: &str) -> String {
    if let Some(rest) = p.strip_prefix("~/") {
        if let Ok(home) = std::env::var("HOME") {
            return format!("{home}/{rest}");
        }
    }
    p.to_string()
}

pub(crate) fn expand_arg(arg: &str, kind: &str) -> Result<PathBuf, String> {
    if arg.trim().is_empty() {
        return Err(format!("adapter '{kind}': empty argument"));
    }
    Ok(PathBuf::from(shellexpand(arg.trim())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_builds_every_kind_and_refuses_unknown() {
        assert_eq!(build("fifo:/tmp/x.fifo").unwrap().kind(), "fifo");
        assert_eq!(build("pi-rpc:~/x.fifo").unwrap().kind(), "pi-rpc");
        assert_eq!(build("pi-engine:/tmp/t.sock").unwrap().kind(), "pi-engine");
        assert_eq!(build("hook:cat > /dev/null").unwrap().kind(), "hook");
        assert_eq!(build("omo-rpc:/tmp/shards|01a1b2c3").unwrap().kind(), "omo-rpc");
        assert_eq!(build("antigravity:agy").unwrap().kind(), "antigravity");
        let err = build("smtp:/tmp/x")
            .err()
            .expect("unknown kind must refuse");
        assert!(err.contains("unknown adapter 'smtp'"), "err: {err}");
        let err = build("bogus").err().expect("spec without kind must refuse");
        assert!(err.contains("<kind>:<arg>"), "err: {err}");
    }

    // -- the session-seat contract: what an adapter owes docs/14 ------------

    #[tokio::test]
    async fn default_attest_refuses_loud_and_never_reads_as_no_sessions() {
        // a harness that cannot attest cannot host session seats. Returning
        // Ok(vec![]) here would read as "no live sessions" and release every
        // seat on the host, so the default refuses instead.
        // NB: fifo and pi-rpc NOW attest (card c3d4e5f6 — a reader on the fifo
        // IS the session); the refusing default is proven on an adapter that
        // genuinely cannot answer.
        let a = build("hook:cat > /dev/null").unwrap();
        let err = a
            .attest()
            .await
            .expect_err("the default attest must refuse, not answer empty");
        assert!(err.contains("cannot attest sessions"), "err: {err}");
        assert!(err.contains("hook"), "the refusing adapter is named: {err}");
    }

    #[tokio::test]
    async fn default_deliver_to_refuses_loud_by_dead_letter() {
        // the adapter law carries over: a refusal is loud, never a quiet drop
        let a = build("hook:cat > /dev/null").unwrap();
        let d = std::env::temp_dir().join(format!("ear-test-dlq-default-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let dead = d.join("dead.jsonl");
        let event = serde_json::json!({"handle": "vip/ses_1", "text": "ping"});
        a.deliver_to("ses_1", &event, "room line from vip: ping", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).expect("a refusal must dead-letter");
        assert!(
            dlq.contains("cannot deliver to session ses_1"),
            "dlq: {dlq}"
        );
        assert!(dlq.contains("hook"), "the refusing adapter is named: {dlq}");
        std::fs::remove_dir_all(&d).ok();
    }

    #[tokio::test]
    async fn default_probe_refuses_rather_than_claiming_a_live_session() {
        // the elder-liveness contract: an adapter that cannot prove liveness
        // says so. Answering Ok here would read as "the session is alive" and
        // keep a dead elder's wake path pretending to work.
        // NB: fifo and pi-rpc now answer BOTH attest and proves_liveness (card
        // c3d4e5f6); the refusing default is proven on the hook adapter, which
        // has no session surface at all.
        let a = build("hook:cat > /dev/null").unwrap();
        assert!(
            !a.proves_liveness(),
            "the default adapter cannot answer the probe — and says so"
        );
        let err = a
            .probe_session("ses_1", "room line from vip: ping")
            .await
            .expect_err("the default probe must refuse");
        assert!(err.contains("cannot prove session ses_1 liveness"), "err: {err}");
        assert!(err.contains("hook"), "the refusing adapter is named: {err}");
    }

    #[tokio::test]
    async fn fifo_and_pi_rpc_answer_the_liveness_question() {
        // card c3d4e5f6: a reader on the fifo IS the session, so both fifo
        // trails can now be asked before the poke — the pre-poke consult that
        // holds a line instead of dead-lettering it.
        assert!(build("fifo:/tmp/x.fifo").unwrap().proves_liveness());
        assert!(build("pi-rpc:/tmp/x.fifo").unwrap().proves_liveness());
    }
}
