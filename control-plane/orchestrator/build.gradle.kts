plugins {
    kotlin("jvm")
    kotlin("plugin.serialization") version "2.0.21"
    application
}

description = "rhizome orchestrator: placement, schema registry, deadlock slow path, load forecasting"

val ktorVersion = "2.3.12"
val coroutinesVersion = "1.9.0"
val serializationVersion = "1.7.3"
val slf4jVersion = "2.0.16"
val logbackVersion = "1.5.12"
val jetcdVersion = "0.8.3"
// jetcd 0.8.3 trips IllegalStateException on grpc-core >= 1.68 (Listener2.onAddresses).
val grpcVersion = "1.66.0"
// Micrometer here, not in :common, so gateway doesn't pull a metrics registry it doesn't need.
val micrometerVersion = "1.16.5"

dependencies {
    implementation(project(":common"))

    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:$coroutinesVersion")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-guava:$coroutinesVersion")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:$serializationVersion")

    implementation("io.ktor:ktor-server-core-jvm:$ktorVersion")
    implementation("io.ktor:ktor-server-netty-jvm:$ktorVersion")
    implementation("io.ktor:ktor-server-status-pages-jvm:$ktorVersion")

    implementation("io.etcd:jetcd-core:$jetcdVersion")
    implementation("io.grpc:grpc-netty-shaded:$grpcVersion")

    implementation("io.micrometer:micrometer-core:$micrometerVersion")
    implementation("io.micrometer:micrometer-registry-prometheus:$micrometerVersion")

    implementation("org.slf4j:slf4j-api:$slf4jVersion")
    implementation("ch.qos.logback:logback-classic:$logbackVersion")

    testImplementation("io.ktor:ktor-server-test-host-jvm:$ktorVersion")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:$coroutinesVersion")
}

application {
    mainClass.set("io.rhizome.orchestrator.MainKt")
}

// Copy the ADR-004 parity fixture onto the test classpath. `..` lands in the repo root.
val copyVictimFixture by tasks.registering(Copy::class) {
    from(rootProject.file("../tests/fixtures/victim-selection.json"))
    into(layout.buildDirectory.dir("resources/test"))
}

tasks.named("processTestResources") {
    dependsOn(copyVictimFixture)
}
