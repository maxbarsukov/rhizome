plugins {
    kotlin("jvm")
    kotlin("plugin.serialization") version "2.0.21"
    application
}

description = "rhizome gateway: GraphQL endpoint, cost-based query planner, sticky transaction router"

val ktorVersion = "2.3.12"
val coroutinesVersion = "1.9.0"
val serializationVersion = "1.7.3"
val slf4jVersion = "2.0.16"
val logbackVersion = "1.5.32"
val jetcdVersion = "0.8.3"

// jetcd 0.8.3 requires grpc-core <= 1.66.0.
val grpcVersion = "1.66.0"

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

    // JWT validation (HS256).
    implementation("com.auth0:java-jwt:4.4.0")

    // GraphQL: drive graphql-java directly (graphql-kotlin pins drift from our Ktor).
    // ExtendedScalars provides a 64-bit Long for vertex ids.
    implementation("com.graphql-java:graphql-java:22.3")
    implementation("com.graphql-java:graphql-java-extended-scalars:22.0")

    implementation("org.slf4j:slf4j-api:$slf4jVersion")
    implementation("ch.qos.logback:logback-classic:$logbackVersion")

    testImplementation("io.ktor:ktor-server-test-host-jvm:$ktorVersion")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:$coroutinesVersion")
}

application {
    mainClass.set("io.rhizome.gateway.MainKt")
}
