// Subprojects get: JVM toolchain, detekt (baseline-gated), Kover (>=60% line-rate),
// and Dokka. jetcd 0.8.3 requires grpc-core <= 1.66.0 - pinned in subprojects.

plugins {
    kotlin("jvm") version "2.0.21" apply false
    id("io.gitlab.arturbosch.detekt") version "1.23.7" apply false
    id("org.jetbrains.kotlinx.kover") version "0.8.3"
    id("org.jetbrains.dokka") version "1.9.20"
}

allprojects {
    group = "io.maxbarsukov.rhizome"
    version = "0.3.0"

    repositories {
        mavenCentral()
    }
}

subprojects {
    apply(plugin = "org.jetbrains.dokka")
    apply(plugin = "org.jetbrains.kotlinx.kover")

    plugins.withId("org.jetbrains.kotlin.jvm") {
        extensions.configure<org.jetbrains.kotlin.gradle.dsl.KotlinJvmProjectExtension> {
            jvmToolchain(21)
        }

        dependencies {
            "testImplementation"(kotlin("test"))
        }

        tasks.withType<Test>().configureEach {
            useJUnitPlatform()
        }

        apply(plugin = "io.gitlab.arturbosch.detekt")

        dependencies {
            // KtLint-derived rules; must be wired via `detektPlugins`, not `implementation`.
            "detektPlugins"("io.gitlab.arturbosch.detekt:detekt-formatting:1.23.7")
        }

        extensions.configure<io.gitlab.arturbosch.detekt.extensions.DetektExtension> {
            toolVersion = "1.23.7"
            source.from(files("src/main/kotlin", "src/test/kotlin"))
            config.from(files(rootProject.file("config/detekt/detekt.yml")))
            buildUponDefaultConfig = true
            // Per-module baseline (./gradlew detektBaseline). New issues fail; pre-existing ones don't.
            baseline = project.file("detekt-baseline.xml")
            autoCorrect = false
            parallel = true
        }

        // Exclude protobuf-generated sources from detekt + coverage.
        tasks.withType<io.gitlab.arturbosch.detekt.Detekt>().configureEach {
            exclude("**/generated/**", "**/build/**")
            reports {
                html.required.set(true)
                xml.required.set(true)
                sarif.required.set(false)
                md.required.set(false)
            }
        }
    }
}

// Kover 0.8 requires explicit kover(project(...)) wiring; without it the root
// aggregate reports "No sources" and silently passes verification.
dependencies {
    kover(project(":common"))
    kover(project(":gateway"))
    kover(project(":orchestrator"))
}

kover {
    reports {
        verify {
            rule {
                bound {
                    minValue = 60
                }
            }
        }
        filters {
            excludes {
                // Generated protobuf + gRPC stubs. Nested outer-class names need both `*` and `**`.
                classes(
                    "io.rhizome.proto.v1.*",
                    "io.rhizome.proto.v1.**",
                    "io.grpc.*",
                    "com.google.protobuf.*",
                )
                packages(
                    "io.rhizome.proto.v1",
                )
            }
        }
    }
}

tasks.register("allDocs") {
    group = "documentation"
    description = "Build Dokka HTML for every Kotlin module"
    dependsOn(subprojects.mapNotNull { it.tasks.findByName("dokkaHtml") })
}
