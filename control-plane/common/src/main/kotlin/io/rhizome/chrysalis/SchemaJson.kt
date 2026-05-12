package io.rhizome.chrysalis

import kotlinx.serialization.json.Json

/** Shared Json for schema documents in etcd. Forward-compatible: unknown keys are ignored. */
val SchemaJson: Json = Json {
    ignoreUnknownKeys = true
    encodeDefaults = true
    prettyPrint = false
}
