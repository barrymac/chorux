// build.rs — bake the RELEASE version into the artifact, or refuse to build
// (the ear's law, verbatim: no fallback to CARGO_PKG_VERSION — an artifact
// that guesses its version is indistinguishable from a fixed one).

fn main() {
    println!("cargo:rerun-if-env-changed=CHORUX_BUILD_VERSION");
    let version = std::env::var("CHORUX_BUILD_VERSION").unwrap_or_else(|_| {
        panic!(
            "CHORUX_BUILD_VERSION is not set — the gateway reports the RELEASE version and will \
             not guess one. Build through ci/rust-build.sh (which reads build.gradle.kts), or for \
             a local run: CHORUX_BUILD_VERSION=$(grep -E '^version = \"' build.gradle.kts \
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
