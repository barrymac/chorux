//! testnet.rs — fixtures that hold on any host, not just this one.
//!
//! Two false premises have reddened CI from here, both of them "obviously
//! true on my machine":
//!
//! ## 1. A hardcoded port is not a closed port
//!
//! Two tests assert the failure path of a refused connection by aiming at a
//! hardcoded address, `http://127.0.0.1:1`, justified as "a port that is
//! guaranteed closed (1 is never a serve)". That justification is not a
//! property of the port: it is a property of the *host's sysctl*. Wherever
//! `net.ipv4.ip_unprivileged_port_start` is 0 — which is the default in
//! containers, and true on a plain developer box here, verified with
//! `sysctl net.ipv4.ip_unprivileged_port_start` returning 0 — ANY process can
//! bind 127.0.0.1:1. And wherever the tests run as root (a CI pod), all of
//! them can. A runner-side service, a sibling test, or a leftover listener
//! then makes "connect fails" false: the connection is ESTABLISHED and the
//! assertion that the dead-letter names `connect` fails with a reason like
//! `read: Connection reset by peer`. Measured live on 2026-12-04 by binding
//! port 1 and running the two tests: `refusal_unreachable_serve_dead_letters`
//! went red exactly this way, with the payload and adapter still correct.
//!
//! ## 2. The temp dir is not short
//!
//! `std::env::temp_dir()` is `$TMPDIR`, and where `$TMPDIR` is unset — which
//! is every CI step that does not set it — it is `/tmp`. Locally that is 4
//! bytes of prefix; inside a Woodpecker checkout it is the whole workspace,
//! and the workspace carries the forge's fully-qualified name:
//!
//! ```text
//! /woodpecker/src/<forge-fqdn>/<owner>/<repo>/ear/target/tmp
//! ```
//!
//! with a forge FQDN of a realistic length that is 86 bytes before a fixture
//! even names anything. The omo-rpc and pi fixtures then put a Unix SOCKET or
//! a FIFO under it, and `sun_path` is 108 bytes with no escaping: the omo
//! shard socket lands at ~145 bytes and the bind fails with `ENAMETOOLONG` /
//! "path must be shorter than SUN_LEN", while the same test is green on any
//! short-path host. Measured live on 2026-12-04 by pointing `TMPDIR` at a
//! 118-byte path: seven omo_rpc tests went red, all at
//! `UnixListener::bind(...).expect("stub bind")`, none of them wrong about
//! the adapter.
//!
//! ## What this gives instead
//!
//! `closed_loopback_url()` asks the kernel for a free port and gives it back;
//! `short_temp_root()` picks the shortest temp prefix that exists, falling
//! back to `/tmp` explicitly rather than trusting `$TMPDIR` to be sane.
//! Nothing here weakens an assertion — the tests still require a refused
//! connection and still bind their sockets and FIFOs; they no longer presume
//! a port or a path length that belongs to someone else's machine.

/// A loopback URL on a port the kernel just told us nothing is listening on.
///
/// The listener is bound and immediately dropped, so the port is free when
/// this returns. `SO_REUSEADDR` is deliberately NOT set: the point is to
/// release the port unconditionally, and on Linux a closed listening socket
/// does not linger in `TIME_WAIT` (only connections do), so the port comes
/// back unused rather than held.
///
/// The address is always `127.0.0.1`: this is an unreachable-target fixture
/// for tests, never a service.
pub(crate) fn closed_loopback_url() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("testnet: the kernel refused to allocate a loopback port");
    let port = listener
        .local_addr()
        .expect("testnet: allocated listener has no local address")
        .port();
    drop(listener);
    format!("http://127.0.0.1:{port}")
}

/// The shortest existing temp prefix, for fixtures that mint a **Unix socket
/// or a FIFO** — both of which are bounded by `sun_path`'s 108 bytes.
///
/// `/tmp` when it exists (the honest short answer on every Linux host and in
/// every CI image this repo builds on), else the platform's temp dir. The
/// caller joins a short, unique name under it; it must not add the
/// workspace's own depths back on top.
pub(crate) fn short_temp_root() -> std::path::PathBuf {
    let short = std::path::Path::new("/tmp");
    if short.is_dir() {
        return short.to_path_buf();
    }
    std::env::temp_dir()
}

/// A fresh, empty, **short** directory for one socket/FIFO fixture, named
/// `<tag>-<pid>-<nonce>` under [`short_temp_root`]. Removed first if a
/// previous run of the same test left it behind.
pub(crate) fn short_temp_dir(tag: &str) -> std::path::PathBuf {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let d = short_temp_root().join(format!("{tag}-{}-{nonce}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d)
        .unwrap_or_else(|e| panic!("testnet: cannot create {}: {e}", d.display()));
    d
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_url_it_returns_is_closed() {
        // The one property the callers rely on: connecting is REFUSED. If this
        // ever stops holding, the fixture has become the flake it replaced.
        let url = closed_loopback_url();
        let addr = url.strip_prefix("http://").expect("http:// prefix");
        let refused = std::net::TcpStream::connect(addr);
        assert!(
            refused.is_err(),
            "a port handed back by testnet must refuse connections; connected to {addr}"
        );
    }

    #[test]
    fn it_never_hands_back_a_privileged_port() {
        // The regression class this module exists for: a fixture anchored to a
        // low port is bindable by any process wherever the sysctl allows it.
        for _ in 0..8 {
            let url = closed_loopback_url();
            let port: u16 = url.rsplit(':').next().unwrap().parse().expect("port");
            assert!(
                port != 1,
                "testnet returned the not-guaranteed-closed port 1"
            );
            assert!(
                port > 1023,
                "testnet returned privileged-shaped port {port}; the ephemeral range is what the kernel guarantees"
            );
        }
    }

    #[test]
    fn a_socket_bound_under_the_short_root_fits_sun_path() {
        // The property the omo/pi/fifo fixtures rely on: a SOCKET path minted
        // under the short root fits Linux's 108-byte sun_path — with a long
        // $TMPDIR standing in for a CI workspace, which is exactly the
        // condition that reddened seven omo tests on 2026-12-04.
        let long = std::env::temp_dir().join("w".repeat(90));
        std::fs::create_dir_all(&long).ok();
        std::env::set_var("TMPDIR", &long);
        let d = short_temp_dir("chorux-sunpath");
        std::env::remove_var("TMPDIR");
        let sock = d.join("t-1111111111111111.sock");
        assert!(
            sock.as_os_str().len() < 108,
            "socket path is {} bytes, over sun_path: {}",
            sock.as_os_str().len(),
            sock.display()
        );
        // and it really binds, which is the failure the length caused
        std::os::unix::net::UnixListener::bind(&sock).expect("bind under the short root");
        let _ = std::fs::remove_dir_all(&d);
        let _ = std::fs::remove_dir_all(&long);
    }
}
