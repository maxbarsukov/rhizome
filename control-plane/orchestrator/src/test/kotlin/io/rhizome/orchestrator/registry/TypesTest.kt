package io.rhizome.orchestrator.registry

import kotlinx.serialization.json.Json
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

class TypesTest {
    private val json = Json { encodeDefaults = true }

    @Test
    fun `node entry round-trips with the wire field names used by rust`() {
        val entry = NodeEntry(id = 7, clientAddr = "127.0.0.1:7000", peerAddr = "127.0.0.1:7001")
        val encoded = json.encodeToString(NodeEntry.serializer(), entry)
        assertEquals(
            """{"id":7,"client_addr":"127.0.0.1:7000","peer_addr":"127.0.0.1:7001"}""",
            encoded,
        )
        assertEquals(entry, json.decodeFromString(NodeEntry.serializer(), encoded))
    }

    @Test
    fun `shard entry round-trips with leader set`() {
        val entry = ShardEntry(id = 0, replicas = listOf(1, 2, 3), leader = 1)
        val encoded = json.encodeToString(ShardEntry.serializer(), entry)
        assertEquals("""{"id":0,"replicas":[1,2,3],"leader":1}""", encoded)
        assertEquals(entry, json.decodeFromString(ShardEntry.serializer(), encoded))
    }

    @Test
    fun `shard entry round-trips with null leader`() {
        val entry = ShardEntry(id = 0, replicas = listOf(1, 2, 3))
        val encoded = json.encodeToString(ShardEntry.serializer(), entry)
        assertEquals("""{"id":0,"replicas":[1,2,3],"leader":null}""", encoded)
        val decoded = json.decodeFromString(ShardEntry.serializer(), encoded)
        assertEquals(entry, decoded)
        assertNull(decoded.leader)
    }

    @Test
    fun `shard entry rejects duplicate replicas`() {
        assertFailsWith<IllegalArgumentException> {
            ShardEntry(id = 1, replicas = listOf(1, 1, 2))
        }
    }

    @Test
    fun `shard entry rejects leader outside replica set`() {
        assertFailsWith<IllegalArgumentException> {
            ShardEntry(id = 1, replicas = listOf(1, 2, 3), leader = 9)
        }
    }

    @Test
    fun `keyspace helpers format keys under the expected prefixes`() {
        assertEquals("/rhizome/nodes/42", Keyspace.nodeKey(42))
        assertEquals("/rhizome/shards/7", Keyspace.shardKey(7))
    }
}
