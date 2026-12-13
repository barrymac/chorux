//! pi-rpc — deliver-pi-rpc's trail, verbatim: one Pi RPC prompt envelope per
//! wake, steer-shaped (a knock at the next tool boundary, never an
//! interruption), fifo-written with the fifo refusal taxonomy.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;

use serde_json::Value;

use super::fifo::fifo_write;
use super::{dead_letter, expand_arg, AttestedSession, HarnessAdapter};

pub struct PiRpc {
    path: PathBuf,
}

pub fn build(arg: &str) -> Result<Box<dyn HarnessAdapter>, String> {
    Ok(Box::new(PiRpc {
        path: expand_arg(arg, "pi-rpc")?,
    }))
}

impl PiRpc {
    fn envelope(event: &Value) -> String {
        let handle = event.get("handle").and_then(|h| h.as_str()).unwrap_or("?");
        let at = event.get("at").and_then(|a| a.as_str()).unwrap_or("");
        let text = event.get("text").and_then(|t| t.as_str()).unwrap_or("");
        // deliver-pi-rpc's python [11:19] slice on an ASCII ISO timestamp,
        // guarded against non-ASCII UTF-8 char-boundary panics
        let hhmmss = if at.is_ascii() && at.len() >= 19 {
            &at[11..19]
        } else {
            ""
        };
        let group = event.get("group").and_then(|g| g.as_str()).filter(|s| !s.is_empty());
        let seat = event.get("seat").and_then(|s| s.as_str()).filter(|s| !s.is_empty());
        let message = match (group, seat) {
            (Some(g), Some(s)) => {
                format!("[chorux/{g} {handle} {hhmmss} | reply as {s}] {text}")
            }
            (Some(g), None) => format!("[chorux/{g} {handle} {hhmmss}] {text}"),
            _ => format!("[chorux/{handle} {hhmmss}] {text}"),
        };
        serde_json::json!({
            "type": "prompt",
            "message": message,
            "streamingBehavior": "steer",
        })
        .to_string()
    }
}

impl HarnessAdapter for PiRpc {
    fn kind(&self) -> &'static str {
        "pi-rpc"
    }
    fn describe(&self) -> String {
        format!("pi-rpc:{}", self.path.display())
    }
    fn deliver<'a>(
        &'a self,
        event: &'a Value,
        _frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let payload = Self::envelope(event);
            if let Err(reason) = fifo_write(&self.path, &payload) {
                eprintln!(
                    "chorux-ear: inject {} refused: {reason} — dead-lettering",
                    self.describe()
                );
                dead_letter(dead, &self.describe(), &payload, &reason).await;
            }
        })
    }

    /// Card c3d4e5f6 — the pi-rpc injector CAN answer the liveness question,
    /// and that answer is the whole point of the pre-poke consult.
    ///
    /// The pi agent reads its prompt fifo from a live process. "Is a reader
    /// standing on the fifo" IS "is the pi session live", asked at the layer
    /// that actually knows: the kernel. [`fifo_write`] already derives this
    /// from `ENXIO` on `O_WRONLY|O_NONBLOCK`; asking it here first is the
    /// difference between HOLDING the line and dead-lettering it — the
    /// 2026-11-15 "inject refused: session dead" loss of 842 bytes.
    ///
    /// An empty attestation means "no reader is standing" — a real answer for
    /// an adapter that proves liveness, per the trait contract. A fifo that is
    /// MISSING (ear not armed, the session's reader gone) attests empty the
    /// same way: no session is live behind it, so the line is HELD and rides
    /// the next live session rather than being dead-lettered. A path that is
    /// not a fifo at all is a configuration fault, and refuses (`Err`, so the
    /// consult answers Unknown and the poke proceeds verbatim).
    fn attest<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AttestedSession>, String>> + Send + 'a>> {
        Box::pin(async move {
            if !self.path.exists() {
                return Ok(Vec::new());
            }
            match super::fifo::fifo_has_reader(&self.path) {
                Ok(true) => Ok(vec![AttestedSession {
                    // the fifo carries no session id: it IS the session's
                    // address. The pre-poke consult asks a blank id, and any
                    // attested session answers it (see liveness::judge).
                    id: String::new(),
                    last_activity_ms: None,
                    title: None,
                }]),
                Ok(false) => Ok(Vec::new()),
                Err(reason) => Err(reason),
            }
        })
    }

    fn proves_liveness(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event() -> Value {
        serde_json::json!({"handle":"pilot","at":"2026-10-29T14:43:31.028144124Z","text":"ping @omo"})
    }

    #[test]
    fn envelope_matches_deliver_pi_rpc() {
        let v: Value = serde_json::from_str(&PiRpc::envelope(&event())).unwrap();
        assert_eq!(v["type"], "prompt");
        assert_eq!(v["streamingBehavior"], "steer");
        assert_eq!(v["message"], "[chorux/pilot 14:43:31] ping @omo");
    }

    #[test]
    fn envelope_short_at_yields_no_clock() {
        let v: Value = serde_json::from_str(&PiRpc::envelope(&serde_json::json!({
            "handle":"a","at":"short","text":"t"
        })))
        .unwrap();
        assert_eq!(v["message"], "[chorux/a ] t");
    }

    // ---- card c3d4e5f6: pi-rpc answers the pre-poke liveness question ----

    fn tmp(name: &str) -> PathBuf {
        // a FIFO path: same 108-byte sun_path-class limit, same long
        // $TMPDIR under a CI checkout (see ear/src/testnet.rs)
        crate::testnet::short_temp_dir(&format!("pirpc-{name}"))
    }

    #[tokio::test]
    async fn attest_is_EMPTY_with_no_reader_and_set_with_one() {
        // the 2026-11-15 dead-letter, made answerable: the fifo knows whether a
        // pi process is reading it, so the ear can HOLD instead of losing 842 bytes.
        use nix::sys::stat::Mode as FMode;
        let d = tmp("attest");
        let fifo = d.join("prompt.fifo");
        nix::unistd::mkfifo(&fifo, FMode::S_IRWXU).unwrap();

        let adapter = build(fifo.to_str().unwrap()).unwrap();
        assert!(adapter.proves_liveness(), "pi-rpc now answers the question");
        assert!(
            adapter.attest().await.unwrap().is_empty(),
            "no reader standing => NO live session (a real answer, not a refusal)"
        );
        use std::os::unix::fs::OpenOptionsExt;
        let _r = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(nix::fcntl::OFlag::O_NONBLOCK.bits())
            .open(&fifo)
            .unwrap();
        let sessions = adapter.attest().await.unwrap();
        assert_eq!(sessions.len(), 1, "a reader standing => the session is live");
        assert!(sessions[0].id.is_empty(), "the fifo carries no session id");
        std::fs::remove_dir_all(&d).ok();
    }

    #[tokio::test]
    async fn attest_holds_on_a_missing_fifo_and_REFUSES_on_a_non_fifo() {
        // a missing fifo = no session is live behind it => EMPTY attest (the
        // line is HELD, not dead-lettered). A plain file is a config fault =>
        // Err, so the consult answers Unknown and the poke proceeds verbatim.
        let d = tmp("attest-err");
        let missing = build(d.join("nope.fifo").to_str().unwrap()).unwrap();
        assert!(
            missing.attest().await.unwrap().is_empty(),
            "a missing fifo is no live session, not an unanswerable probe"
        );

        let plain = d.join("plain");
        std::fs::write(&plain, "x").unwrap();
        let not_fifo = build(plain.to_str().unwrap()).unwrap();
        assert!(not_fifo.attest().await.is_err(), "a non-fifo path is unanswerable");
        std::fs::remove_dir_all(&d).ok();
    }

    #[test]
    fn envelope_includes_room_and_reply_seat_when_present() {
        let ev = serde_json::json!({
            "handle": "peer-a",
            "at": "2026-11-28T02:46:34Z",
            "text": "@pi-4/chorux-p ready?",
            "group": "ee-dev",
            "seat": "pi-4/chorux-p"
        });
        let parsed: serde_json::Value = serde_json::from_str(&PiRpc::envelope(&ev)).unwrap();
        assert_eq!(
            parsed["message"].as_str().unwrap(),
            "[chorux/ee-dev peer-a 02:46:34 | reply as pi-4/chorux-p] @pi-4/chorux-p ready?"
        );

        let legacy = serde_json::json!({
            "handle": "peer-a",
            "at": "2026-11-28T02:46:34Z",
            "text": "hi"
        });
        let parsed_legacy: serde_json::Value =
            serde_json::from_str(&PiRpc::envelope(&legacy)).unwrap();
        assert_eq!(
            parsed_legacy["message"].as_str().unwrap(),
            "[chorux/peer-a 02:46:34] hi"
        );
    }

    #[test]
    fn envelope_handles_non_ascii_at_without_panicking() {
        let ev = serde_json::json!({
            "handle": "peer-a",
            "at": "éééééééééééééééééééé",
            "text": "utf8 safety"
        });
        let parsed: serde_json::Value = serde_json::from_str(&PiRpc::envelope(&ev)).unwrap();
        assert_eq!(parsed["message"].as_str().unwrap(), "[chorux/peer-a ] utf8 safety");
    }
}
