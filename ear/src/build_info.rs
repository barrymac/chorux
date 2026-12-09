//! build_info.rs — the version THIS artifact carries, stated once.
//!
//! The release version lives in ONE place for the whole system: the build
//! file. The crate's own `CARGO_PKG_VERSION` is not it — the crate is
//! versioned for cargo, the release for people, and the two drifted: an ear
//! built from a 0.5.2 release introduced itself as 0.3.4, so a fixed binary
//! and the broken one before it were indistinguishable by version. This
//! module is the only reader of the build's version, so the MCP `initialize`
//! handshakes (poll tier and mouth) can never disagree about it again.
//!
//! The value is baked in by `build.rs` from `CHORUX_BUILD_VERSION`, which the
//! CI build body (`ci/rust-build.sh`) sets from the release version — the
//! same string that names the image and the tag. NO fallback: a build that
//! cannot state its version refuses to compile rather than shipping a
//! plausible-looking stale one (fail-loud law).

/// The binary's version, exactly as the release declared it.
pub const VERSION: &str = env!("CHORUX_BUILD_VERSION");

#[cfg(test)]
mod tests {
    use super::VERSION;

    #[test]
    fn the_handshake_reports_the_build_version() {
        assert_eq!(VERSION, env!("CHORUX_BUILD_VERSION"));
    }

    #[test]
    fn never_the_crate_cargo_version() {
        assert_ne!(
            VERSION,
            env!("CARGO_PKG_VERSION"),
            "the ear reports the release version, not the crate version"
        );
    }

    #[test]
    fn is_a_dotted_release_string() {
        let parts: Vec<&str> = VERSION.split('.').collect();
        assert!(
            parts.len() >= 3 && parts.iter().all(|p| !p.is_empty()),
            "version must be a dotted release string, got {VERSION:?}"
        );
        assert!(
            parts
                .iter()
                .take(3)
                .all(|p| p.chars().all(|c| c.is_ascii_digit())),
            "the first three fields are numeric, got {VERSION:?}"
        );
    }
}
