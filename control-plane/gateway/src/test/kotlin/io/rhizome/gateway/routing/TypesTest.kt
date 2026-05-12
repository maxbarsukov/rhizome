package io.rhizome.gateway.routing

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class TypesTest {
    @Test
    fun `node entry roundtrips through registry json with snake case`() {
        val entry = NodeEntry(id = 3, clientAddr = "h:7000", peerAddr = "h:7100")
        val wire = RegistryJson.encodeToString(NodeEntry.serializer(), entry)
        assertTrue(wire.contains("\"client_addr\":\"h:7000\""), wire)
        assertTrue(wire.contains("\"peer_addr\":\"h:7100\""), wire)
        assertEquals(entry, RegistryJson.decodeFromString(NodeEntry.serializer(), wire))
    }

    @Test
    fun `shard entry roundtrips including null leader`() {
        val entry = ShardEntry(id = 5, replicas = listOf(1, 2, 3), leader = null)
        val wire = RegistryJson.encodeToString(ShardEntry.serializer(), entry)
        assertEquals(entry, RegistryJson.decodeFromString(ShardEntry.serializer(), wire))
    }

    @Test
    fun `shard entry with leader roundtrips`() {
        val entry = ShardEntry(id = 5, replicas = listOf(1, 2, 3), leader = 2)
        val decoded = RegistryJson.decodeFromString(
            ShardEntry.serializer(),
            RegistryJson.encodeToString(ShardEntry.serializer(), entry),
        )
        assertEquals(2, decoded.leader)
    }

    @Test
    fun `shard entry rejects duplicate replicas`() {
        assertFailsWith<IllegalArgumentException> {
            ShardEntry(id = 1, replicas = listOf(1, 1, 2))
        }
    }

    @Test
    fun `shard entry rejects leader not in replica set`() {
        assertFailsWith<IllegalArgumentException> {
            ShardEntry(id = 1, replicas = listOf(1, 2), leader = 9)
        }
    }

    @Test
    fun `registry json tolerates unknown fields for forward compat`() {
        val wire = """{"id":1,"client_addr":"a","peer_addr":"b","datacenter":"eu"}"""
        val entry = RegistryJson.decodeFromString(NodeEntry.serializer(), wire)
        assertEquals(1, entry.id)
        assertEquals("a", entry.clientAddr)
    }

    @Test
    fun `keyspace keys prefix the id`() {
        assertEquals("/rhizome/nodes/42", Keyspace.nodeKey(42))
        assertEquals("/rhizome/shards/7", Keyspace.shardKey(7))
    }
}
