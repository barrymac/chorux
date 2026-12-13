//! fifo — deliver-fifo's trail, verbatim: the raw event JSON line,
//! nonblocking write, refusal taxonomy (missing / not-a-fifo / no reader /
//! full), every refusal dead-lettered — a refused wake is never a lost wake.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;

use nix::fcntl::OFlag;
use nix::sys::stat::SFlag;
use serde_json::Value;
use std::os::unix::fs::MetadataExt;

use super::{dead_letter, expand_arg, AttestedSession, HarnessAdapter};

pub struct Fifo {
    path: PathBuf,
}

pub fn build(arg: &str) -> Result<Box<dyn HarnessAdapter>, String> {
    Ok(Box::new(Fifo {
        path: expand_arg(arg, "fifo")?,
    }))
}

impl Fifo {
    /// What crosses the wall on this trail: the raw event JSON, one line.
    fn payload(event: &Value) -> String {
        serde_json::to_string(event).unwrap_or_default()
    }
}

impl HarnessAdapter for Fifo {
    fn kind(&self) -> &'static str {
        "fifo"
    }
    fn describe(&self) -> String {
        format!("fifo:{}", self.path.display())
    }
    fn deliver<'a>(
        &'a self,
        event: &'a Value,
        _frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let payload = Self::payload(event);
            if let Err(reason) = fifo_write(&self.path, &payload) {
                eprintln!(
                    "chorux-ear: inject {} refused: {reason} — dead-lettering",
                    self.describe()
                );
                dead_letter(dead, &self.describe(), &payload, &reason).await;
            }
        })
    }

    /// Card c3d4e5f6 — the fifo injector answers the pre-poke liveness
    /// question from the kernel: a READER standing on the fifo IS the session.
    /// An empty attestation means no reader (the session is not live), which
    /// the pre-poke consult turns into a HOLD rather than a dead-letter; a
    /// path that is not a fifo is unanswerable and refuses.
    fn attest<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AttestedSession>, String>> + Send + 'a>> {
        Box::pin(async move {
            if !self.path.exists() {
                return Ok(Vec::new());
            }
            match fifo_has_reader(&self.path) {
                Ok(true) => Ok(vec![AttestedSession {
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

pub(crate) fn fifo_write(path: &Path, payload: &str) -> Result<(), String> {
    let meta = std::fs::metadata(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => format!(
            "{} does not exist (ear not armed / no reader standing)",
            path.display()
        ),
        _ => format!("cannot stat {}: {e}", path.display()),
    })?;
    if !SFlag::from_bits_truncate(meta.mode()).contains(SFlag::S_IFIFO) {
        return Err(format!("{} is not a fifo", path.display()));
    }
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(OFlag::O_NONBLOCK.bits())
        .open(path)
        .map_err(|e| {
            if e.raw_os_error() == Some(nix::errno::Errno::ENXIO as i32) {
                format!(
                    "{} has no reader (session dead or ear not armed)",
                    path.display()
                )
            } else {
                format!("open {}: {e}", path.display())
            }
        })?;
    // Kernel guarantees atomic non-blocking FIFO writes ONLY up to PIPE_BUF
    // (4096 bytes on Linux). Split multi-line batches per line and refuse any
    // single line exceeding PIPE_BUF so a partial write can never tear JSON.
    const PIPE_BUF_LIMIT: usize = 4096;
    let lines: Vec<&str> = if payload.contains('\n') {
        payload.lines().collect()
    } else {
        vec![payload]
    };
    for line in lines {
        let framed = format!("{line}\n");
        if framed.len() > PIPE_BUF_LIMIT {
            return Err(format!(
                "payload line ({} bytes) exceeds PIPE_BUF ({PIPE_BUF_LIMIT}) on {} — refusing to risk torn FIFO write",
                framed.len(),
                path.display()
            ));
        }
        file.write_all(framed.as_bytes()).map_err(|e| match e.kind() {
            std::io::ErrorKind::WouldBlock => {
                format!("{} full (reader wedged)", path.display())
            }
            _ => format!("write to {} failed: {e}", path.display()),
        })?;
    }
    Ok(())
}

/// Does a READER stand on this fifo right now — the pi session's liveness,
/// asked at the layer that knows (card c3d4e5f6).
///
/// `Ok(true)` — a reader is standing, so a wake will land.
/// `Ok(false)` — the fifo is a valid fifo with no reader: the pi session is
/// NOT live. This is a real answer, which is what lets the pre-poke consult
/// HOLD the line instead of dead-lettering it.
/// `Err` — the path is missing, not a fifo, or unreadable: the ear cannot say,
/// and an unanswerable probe must never suppress a wake.
///
/// The test is the kernel's own: `O_WRONLY|O_NONBLOCK` on a fifo with no
/// reader fails `ENXIO` and NOTHING is written — the same syscall
/// [`fifo_write`] makes, minus the payload.
pub(crate) fn fifo_has_reader(path: &Path) -> Result<bool, String> {
    let meta = std::fs::metadata(path)
        .map_err(|e| format!("cannot stat {}: {e}", path.display()))?;
    if !SFlag::from_bits_truncate(meta.mode()).contains(SFlag::S_IFIFO) {
        return Err(format!("{} is not a fifo", path.display()));
    }
    use std::os::unix::fs::OpenOptionsExt;
    match std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(OFlag::O_NONBLOCK.bits())
        .open(path)
    {
        Ok(_) => Ok(true),
        Err(e) if e.raw_os_error() == Some(nix::errno::Errno::ENXIO as i32) => Ok(false),
        Err(e) => Err(format!("open {}: {e}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nix::sys::stat::Mode as FMode;    use nix::unistd::mkfifo;

    fn tmp(name: &str) -> PathBuf {
        // a FIFO path: same 108-byte sun_path-class limit, same long
        // $TMPDIR under a CI checkout (see ear/src/testnet.rs)
        crate::testnet::short_temp_dir(&format!("fifo-{name}"))
    }

    fn event() -> Value {
        serde_json::json!({"handle":"pilot","at":"2026-10-29T14:43:31.028144124Z","text":"ping @omo"})
    }

    #[tokio::test]
    async fn refusal_no_reader_dead_letters() {
        let d = tmp("noref");
        let fifo = d.join("knock.fifo");
        mkfifo(&fifo, FMode::S_IRWXU).unwrap();
        let dead = d.join("dead.jsonl");
        build(fifo.to_str().unwrap())
            .unwrap()
            .deliver(&event(), "frame", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).unwrap();
        assert!(dlq.contains("no reader"), "reason missing in: {dlq}");
        // the payload rides the `line` field as a JSON string (quotes escaped) —
        // the contract is the round-trip: parse the record, parse the preserved
        // line, the original event must survive verbatim
        let rec: Value =
            serde_json::from_str(dlq.trim_end()).expect("dead.jsonl is one JSON record");
        let preserved: Value = serde_json::from_str(rec["line"].as_str().expect("line field"))
            .expect("preserved payload parses back as the event");
        assert_eq!(preserved["handle"], "pilot");
        assert_eq!(preserved["text"], "ping @omo");
    }

    #[tokio::test]
    async fn refusal_not_a_fifo() {
        let d = tmp("notfifo");
        let plain = d.join("plain");
        std::fs::write(&plain, "x").unwrap();
        let dead = d.join("dead.jsonl");
        build(plain.to_str().unwrap())
            .unwrap()
            .deliver(&event(), "frame", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).unwrap();
        assert!(dlq.contains("is not a fifo"), "reason missing in: {dlq}");
    }

    #[tokio::test]
    async fn happy_path_delivers_line() {
        use std::io::Read;
        use std::os::unix::fs::OpenOptionsExt;
        let d = tmp("happy");
        let fifo = d.join("knock.fifo");
        mkfifo(&fifo, FMode::S_IRWXU).unwrap();
        // O_RDONLY|O_NONBLOCK returns immediately with no writer — a reader
        // standing before the write, no timing dependence.
        let mut rfile = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(OFlag::O_NONBLOCK.bits())
            .open(&fifo)
            .unwrap();
        build(fifo.to_str().unwrap())
            .unwrap()
            .deliver(&event(), "frame", &d.join("dead.jsonl"))
            .await;
        let mut line = String::new();
        rfile.read_to_string(&mut line).unwrap();
        assert!(line.starts_with('{') && line.ends_with("}\n"), "line: {line}");
        let parsed: Value = serde_json::from_str(line.trim_end()).unwrap();
        assert_eq!(parsed["handle"], "pilot");
    }

    // ---- card c3d4e5f6: the pre-poke liveness answer ---------------------

    #[test]
    fn has_reader_is_false_with_no_reader_and_true_with_one() {
        use std::os::unix::fs::OpenOptionsExt;
        let d = tmp("hasreader");
        let fifo = d.join("knock.fifo");
        mkfifo(&fifo, FMode::S_IRWXU).unwrap();

        // nothing standing on the read end: the session is NOT live
        assert_eq!(fifo_has_reader(&fifo).unwrap(), false);

        // a reader stands: the session is live
        let _r = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(OFlag::O_NONBLOCK.bits())
            .open(&fifo)
            .unwrap();
        assert_eq!(fifo_has_reader(&fifo).unwrap(), true);
    }

    #[test]
    fn has_reader_refuses_on_a_missing_path_and_on_a_plain_file() {
        // unanswerable is an Err, never a false "not live" — an unanswerable
        // probe must never suppress a wake (the liveness::Liveness::Unknown law)
        let d = tmp("hasreader-err");
        assert!(fifo_has_reader(&d.join("absent.fifo")).is_err());
        let plain = d.join("plain");
        std::fs::write(&plain, "x").unwrap();
        assert!(fifo_has_reader(&plain).is_err());
    }

    #[test]
    fn fifo_write_refuses_single_line_over_pipe_buf() {
        use std::os::unix::fs::OpenOptionsExt;
        let d = tmp("pipebuf");
        let fifo = d.join("knock.fifo");
        mkfifo(&fifo, FMode::S_IRWXU).unwrap();
        let _r = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(OFlag::O_NONBLOCK.bits())
            .open(&fifo)
            .unwrap();
        let oversized = "x".repeat(5000);
        let err = fifo_write(&fifo, &oversized)
            .expect_err("payload over PIPE_BUF must refuse rather than risk torn FIFO write");
        assert!(err.contains("PIPE_BUF"), "err: {err}");
        let _ = std::fs::remove_dir_all(&d);
    }
}
