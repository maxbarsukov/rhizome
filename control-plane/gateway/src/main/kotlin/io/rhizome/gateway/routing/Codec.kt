package io.rhizome.gateway.routing

import kotlinx.serialization.json.Json

/** Forward-compatible: unknown keys tolerated, defaults encoded so leader=null round-trips. */
val RegistryJson: Json = Json {
    ignoreUnknownKeys = true
    encodeDefaults = true
}
