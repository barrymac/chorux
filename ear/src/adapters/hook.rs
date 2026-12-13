//! hook — the generic escape hatch: a command per wake, the QUOTED room
//! line on stdin, timeout-bounded; failures dead-letter loud.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::process::Command;

use super::{dead_letter, HarnessAdapter};

const HOOK_TIMEOUT: Duration = Duration::from_secs(15);

pub struct Hook {
    cmd: String,
    timeout: Duration,
}

pub fn build(arg: &str) -> Result<Box<dyn HarnessAdapter>, String> {
    if arg.trim().is_empty() {
        return Err("adapter 'hook': empty command".into());
    }
    Ok(Box::new(Hook {
        cmd: arg.trim().to_string(),
        timeout: HOOK_TIMEOUT,
    }))
}

impl Hook {
    #[cfg(test)]
    fn with_timeout(cmd: &str, timeout: Duration) -> Self {
        Hook {
            cmd: cmd.to_string(),
            timeout,
        }
    }

    async fn run(&self, quoted: &str) -> Result<(), String> {
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(&self.cmd)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("spawn: {e}"))?;
        let stdin_opt = child.stdin.take();
        let timeout = self.timeout;
        let outcome = tokio::time::timeout(timeout, async {
            if let Some(mut stdin) = stdin_opt {
                let mut w = BufWriter::new(&mut stdin);
                w.write_all(quoted.as_bytes())
                    .await
                    .map_err(|e| format!("stdin: {e}"))?;
                w.flush().await.map_err(|e| format!("stdin: {e}"))?;
                drop(w);
                drop(stdin);
            }
            let status = child.wait().await.map_err(|e| format!("wait: {e}"))?;
            if status.success() {
                Ok(())
            } else {
                Err(format!("exit {status}"))
            }
        })
        .await;

        match outcome {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => {
                // Ensure the child is terminated and reaped even if stdin failed
                // while the process was still alive.
                let _ = child.start_kill();
                let _ = child.wait().await;
                Err(e)
            }
            Err(_) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                Err(format!("hook exceeded {timeout:?}"))
            }
        }
    }
}

impl HarnessAdapter for Hook {
    fn kind(&self) -> &'static str {
        "hook"
    }
    fn describe(&self) -> String {
        format!("hook:{}", self.cmd)
    }
    fn deliver<'a>(
        &'a self,
        _event: &'a Value,
        frame: &'a str,
        dead: &'a Path,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if let Err(e) = self.run(frame).await {
                eprintln!(
                    "chorux-ear: hook {} failed: {e} — dead-lettering",
                    self.describe()
                );
                dead_letter(dead, &self.describe(), frame, &e).await;
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn hook_delivers_stdin_and_succeeds() {
        let dir = crate::testnet::short_temp_dir("hook-ok");
        let out = dir.join("captured.txt");
        let dead = dir.join("dead.jsonl");
        let hook = build(&format!("cat > {}", out.display())).unwrap();
        hook.deliver(&serde_json::json!({}), "room line from a: ping", &dead)
            .await;
        assert!(!dead.exists(), "successful hook must not dead-letter");
        assert_eq!(std::fs::read_to_string(&out).unwrap(), "room line from a: ping");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn hook_nonzero_exit_dead_letters_loud() {
        let dir = crate::testnet::short_temp_dir("hook-fail");
        let dead = dir.join("dead.jsonl");
        let hook = build("exit 42").unwrap();
        hook.deliver(&serde_json::json!({}), "room line from a: fail", &dead)
            .await;
        let dlq = std::fs::read_to_string(&dead).expect("failing hook must dead-letter");
        assert!(dlq.contains("42"), "dlq: {dlq}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn hook_timeout_kills_and_reaps_child_and_dead_letters() {
        let dir = crate::testnet::short_temp_dir("hook-timeout");
        let dead = dir.join("dead.jsonl");
        let hook = Hook::with_timeout("exec sleep 30", Duration::from_millis(150));
        let t0 = std::time::Instant::now();
        hook.deliver(&serde_json::json!({}), "room line from a: slow", &dead)
            .await;
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "hook must time out promptly, took {:?}",
            t0.elapsed()
        );
        let dlq = std::fs::read_to_string(&dead).expect("timed-out hook must dead-letter");
        assert!(dlq.contains("exceeded"), "dlq: {dlq}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn hook_large_payload_on_stdin_ignoring_child_times_out_instead_of_deadlocking() {
        let dir = crate::testnet::short_temp_dir("hook-stdin-block");
        let dead = dir.join("dead.jsonl");
        // >128 KiB exceeds Linux pipe buffer (64 KiB) so write_all would block
        // forever if not covered by the single total timeout.
        let big = "x".repeat(200_000);
        let hook = Hook::with_timeout("exec sleep 30", Duration::from_millis(150));
        let t0 = std::time::Instant::now();
        hook.deliver(&serde_json::json!({}), &big, &dead).await;
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "blocked stdin write must be bounded by HOOK_TIMEOUT, took {:?}",
            t0.elapsed()
        );
        assert!(dead.exists(), "timed-out stdin write must dead-letter");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
