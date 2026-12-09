// build.rs — bake the RELEASE version into the artifact, or refuse to build.
//
// The release version is the build file's (`build.gradle.kts`), passed in as
// CHORUX_BUILD_VERSION by ci/rust-build.sh — the same value that names the
// image and the tag. There is deliberately NO fallback to CARGO_PKG_VERSION:
// that silent default is the defect this replaces (an ear from a 0.5.2
// release called itself 0.3.4). Absent or malformed, the build dies here,
// loudly, instead of shipping a plausible stale version.

fn main() {
    println!("cargo:rerun-if-env-changed=CHORUX_BUILD_VERSION");
    let version = std::env::var("CHORUX_BUILD_VERSION").unwrap_or_else(|_| {
        panic!(
            "CHORUX_BUILD_VERSION is not set — the ear reports the RELEASE version and will not \
             guess one. Build through ci/rust-build.sh (which reads build.gradle.kts), or for a \
             local run: CHORUX_BUILD_VERSION=$(grep -E '^version = \"' build.gradle.kts \
             | head -1 | sed -E 's/.*\"([^\"]+)\".*/\\1/') cargo build"
        )
    });
    let version = version.trim();
    let fields: Vec<&str> = version.split('.').collect();
    if fields.len() < 3
        || fields
            .iter()
            .take(3)
            .any(|f| f.is_empty() || !f.chars().all(|c| c.is_ascii_digit()))
    {
        panic!(
            "CHORUX_BUILD_VERSION={version:?} is not a dotted release version (e.g. 0.5.2) — \
             refuse to stamp an artifact whose version nobody can trust"
        );
    }
    println!("cargo:rustc-env=CHORUX_BUILD_VERSION={version}");
}
