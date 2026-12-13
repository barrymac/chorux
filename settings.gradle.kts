rootProject.name = "chorux"

// Plugin resolution routes through the Google-hosted Maven Central mirror
// FIRST, with the Gradle Plugin Portal retained as fallback. Both serve the
// same artifacts; the mirror is the one that stays reachable when a public
// endpoint rate-limits a build fleet sharing one egress address.
pluginManagement {
    repositories {
        maven {
            name = "GoogleMavenCentral"
            url = uri("https://maven-central.storage-download.googleapis.com/maven2")
        }
        gradlePluginPortal()
    }
}
