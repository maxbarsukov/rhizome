package io.rhizome.orchestrator.registry

import kotlinx.serialization.json.Json

/**
 * JSON codec shared by both registries. `ignoreUnknownKeys = true` is
 * a forward-compatibility knob: nodes may add fields to their
 * registry entries (e.g. `region`, `capabilities`) before the
 * orchestrator learns about them, and we don't want the orchestrator
 * to hard-fail on that.
 *
 * `encodeDefaults = true` so optional fields (`leader = null`) are
 * written explicitly - the Rust side emits them and round-trips
 * expect to see them.
 */
internal val RegistryJson: Json = Json {
    ignoreUnknownKeys = true
    encodeDefaults = true
}
