/*
 * Copyright 2024-2026 Embabel Pty Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.embabel.dice.storage.sparql

import com.embabel.agent.core.ContextId
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.provenance.ProvenanceEntry
import com.embabel.dice.provenance.ProvenanceEvidenceKey
import com.embabel.dice.provenance.SourceRevisionRef
import com.embabel.dice.provenance.UriLocator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Atomic evidence subtraction, source-revision queries, the source-key collision check and batched
 * touches, against Fuseki/TDB2 over HTTP. The subtraction cases port the in-memory store's
 * `ProvenanceSubtractionAtomicityTest`.
 */
class SparqlProvenanceCapabilitiesTest {

    private val store = SparqlPropositionRepository(FusekiTestServer.connector())
    private val ctx = ContextId("ctx-subtraction")
    private val anchor = ProvenanceEntry(UriLocator("https://example.com/anchor"))
    private val folded = ProvenanceEntry(UriLocator("https://example.com/folded"))

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    private fun proposition(id: String, provenance: List<ProvenanceEntry>) = Proposition(
        id = id,
        contextId = ctx,
        text = "$id proposition",
        mentions = emptyList(),
        confidence = 0.9,
        provenanceEntries = provenance,
    )

    @Test
    fun `evidence added while a subtraction is running survives it`() {
        val executor = Executors.newFixedThreadPool(2)
        try {
            repeat(40) { round ->
                val id = "survivor-$round"
                val fresh = ProvenanceEntry(UriLocator("https://example.com/fresh-$round"))
                store.save(proposition(id, listOf(anchor, folded)))
                val start = CountDownLatch(1)
                val subtraction = executor.submit<Proposition?> {
                    start.await()
                    store.subtractProvenance(id, listOf(ProvenanceEvidenceKey.encode(folded)))
                }
                val addition = executor.submit<Proposition?> {
                    start.await()
                    store.addProvenance(id, listOf(fresh))
                }
                start.countDown()
                subtraction.get(30, TimeUnit.SECONDS)
                addition.get(30, TimeUnit.SECONDS)

                val entries = store.findById(id)!!.provenanceEntries
                assertTrue(fresh in entries, "round $round lost the concurrent addition: $entries")
                assertFalse(folded in entries, "round $round left the subtracted evidence behind: $entries")
                assertTrue(anchor in entries, "round $round dropped evidence nobody named: $entries")
            }
        } finally {
            executor.shutdownNow()
        }
    }

    @Test
    fun `subtracting from a deleted proposition answers null and leaves it deleted`() {
        val saved = store.save(proposition("deleted-midway", listOf(anchor)))
        assertTrue(store.delete(saved.id))
        assertNull(store.subtractProvenance(saved.id, listOf(ProvenanceEvidenceKey.encode(anchor))))
        assertNull(store.findById(saved.id))
        assertEquals(0, store.count())
        assertNull(store.addProvenance(saved.id, listOf(folded)), "an append does not resurrect it either")
        assertEquals(0, store.count())
    }

    @Test
    fun `a subtraction takes exactly the evidence it names, with grounding and source ids`() {
        val revisionOne = ProvenanceEntry(UriLocator("https://example.com/doc"), sourceRevision = "r1")
        val revisionTwo = ProvenanceEntry(UriLocator("https://example.com/doc"), sourceRevision = "r2")
        val saved = store.save(
            proposition("exact", listOf(anchor, revisionOne, revisionTwo)).copy(grounding = listOf("c1", "c2"), sourceIds = listOf("s1", "s2")),
        )

        val updated = store.subtractFoldedEvidence(saved.id, listOf(ProvenanceEvidenceKey.encode(revisionTwo)), listOf("c2"), listOf("s2"))!!

        assertEquals(listOf(anchor, revisionOne), updated.provenanceEntries)
        assertEquals(listOf("c1"), updated.grounding)
        assertEquals(listOf("s1"), updated.sourceIds)
        assertEquals(updated, store.findById(saved.id))
    }

    @Test
    fun `a subtraction that names nothing writes nothing`() {
        val saved = store.save(proposition("untouched", listOf(anchor, folded)))
        assertEquals(saved, store.subtractProvenance(saved.id, emptyList()))
        val unmatched = ProvenanceEvidenceKey.encode(ProvenanceEntry(UriLocator("https://example.com/other")))
        assertEquals(saved, store.subtractProvenance(saved.id, listOf(unmatched)))
        assertEquals(listOf(anchor, folded), store.findById(saved.id)?.provenanceEntries)
    }

    @Test
    fun `source revision queries`() {
        val doc = UriLocator("https://example.com/handbook")
        val r1 = store.save(proposition("rev-1", listOf(ProvenanceEntry(doc, sourceRevision = "r1"))))
        val r2 = store.save(proposition("rev-2", listOf(ProvenanceEntry(doc, sourceRevision = "r2"))))
        val none = store.save(proposition("rev-none", listOf(ProvenanceEntry(doc))))
        store.save(proposition("other-source", listOf(anchor)))

        assertEquals(setOf(r1.id, r2.id, none.id), store.findBySourceKey(ctx, doc.key()).map { it.id }.toSet())
        assertEquals(listOf(r2.id), store.findBySourceRevision(ctx, SourceRevisionRef(doc.key(), "r2")).map { it.id })
        assertEquals(listOf(none.id), store.findRevisionlessBySourceLocator(ctx, doc).map { it.id })
        assertTrue(store.findBySourceKey(ContextId("elsewhere"), doc.key()).isEmpty())
    }

    @Test
    fun `sources that used to collide are both kept on the dedup winner`() {
        // Port of the Neo4j case: ConnectorRef keys escape colons, so these no longer share a key.
        val original = com.embabel.dice.provenance.ConnectorRef("a:b", "c")
        val formerlyColliding = com.embabel.dice.provenance.ConnectorRef("a", "b:c")
        val stored = store.save(proposition("collide", listOf(ProvenanceEntry(original))))
        val second = store.save(proposition("collide", listOf(ProvenanceEntry(formerlyColliding))).copy(id = "other-id"))

        assertEquals(stored.id, second.id)
        assertEquals(setOf(original.key(), formerlyColliding.key()), store.findById(stored.id)!!.provenanceEntries.map { it.locator.key() }.toSet())
    }

    @Test
    fun `a stored source with a different identity under the same key is refused`() {
        // Keys are collision-free by construction now; the check guards data written by older code.
        val doc = UriLocator("https://example.com/doc")
        FusekiTestServer.connector().update(
            DiceRdf.PREFIXES + "INSERT DATA { GRAPH <${DiceRdf.SOURCES_GRAPH}> { " +
                "<${DiceRdf.sourceIri(doc.key()).uri}> dice:sourceKey \"${doc.key()}\" ; dice:sourceIdentity \"file\\u0000/elsewhere\" } }",
        )
        assertThrows<IllegalArgumentException> { store.save(proposition("refused", listOf(ProvenanceEntry(doc)))) }
        assertEquals(0, store.count())
    }

    @Test
    fun `touchAccessed moves lastAccessed for the whole batch in one request`() {
        val a = store.save(proposition("a", emptyList()).copy(lastAccessed = java.time.Instant.parse("2020-01-01T00:00:00Z")))
        val b = store.save(proposition("b", emptyList()).copy(lastAccessed = java.time.Instant.parse("2020-01-01T00:00:00Z")))
        val before = java.time.Instant.now()
        store.touchAccessed(listOf(a.id, b.id, "missing"))
        listOf(a.id, b.id).forEach { assertFalse(store.findById(it)!!.lastAccessed.isBefore(before)) }
        assertNull(store.findById("missing"))
    }
}
