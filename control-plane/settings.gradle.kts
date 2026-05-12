plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "0.8.0"
}

rootProject.name = "rhizome-control-plane"

include(
    ":common",
    ":orchestrator",
    ":gateway",
)
