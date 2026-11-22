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
import com.embabel.agent.rag.service.RetrievableIdentifier
import com.embabel.common.core.types.TextSimilaritySearchRequest
import com.embabel.dice.common.DiceMetadataKeys
import com.embabel.dice.conformance.ConformanceEmbeddingService
import com.embabel.dice.conformance.ConformanceEmbeddings
import com.embabel.dice.proposition.EntityMention
import com.embabel.dice.proposition.MentionRole
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.PropositionQuery
import com.embabel.dice.proposition.PropositionQuery.OrderBy
import com.embabel.dice.proposition.PropositionStatus
import com.embabel.dice.provenance.ProvenanceEntry
import com.embabel.dice.provenance.UriLocator
import com.embabel.dice.temporal.TemporalMetadata
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** Behaviour of the SPARQL backend beyond the shared contract, against Fuseki/TDB2 over HTTP. */
class SparqlPropositionRepositoryTest {

    private val repo = SparqlPropositionRepository(FusekiTestServer.connector())
    private val ctx = ContextId("repo-test")

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    private fun prop(
        text: String,
        context: ContextId = ctx,
        entities: List<String> = emptyList(),
        provenance: List<ProvenanceEntry> = emptyList(),
        status: PropositionStatus = PropositionStatus.ACTIVE,
    ) = Proposition(
        contextId = context,
        text = text,
        mentions = entities.mapIndexed { i, e -> EntityMention("span-$e", "Person", e, if (i == 0) MentionRole.SUBJECT else MentionRole.OBJECT) },
        confidence = 0.9,
        status = status,
        provenanceEntries = provenance,
    )

    private fun evidence(n: Int) = ProvenanceEntry(locator = UriLocator("https://example.com/doc-$n"), chunkId = "chunk-$n")

    @Nested
    inner class RoundTrip {

        @Test
        fun `every field survives a save and a load`() {
            val original = Proposition(
                contextId = ctx,
                text = "Rod lives in Sydney",
                mentions = listOf(EntityMention("Rod", "Person", "rod", MentionRole.SUBJECT, mapOf("hint" to "x"))),
                confidence = 0.8,
                decay = 0.1,
                importance = 0.7,
                reasoning = "stated directly",
                grounding = listOf("c1", "c2"),
                pinned = true,
                level = 1,
                sourceIds = listOf("s1"),
                reinforceCount = 2,
                metadata = mapOf(DiceMetadataKeys.TRUST_SCORE to 0.6, "nested" to mapOf("a" to 1)),
                temporal = TemporalMetadata(validFrom = Instant.parse("2024-01-01T00:00:00Z")),
                provenanceEntries = listOf(evidence(1)),
            )
            repo.save(original)
            val loaded = repo.findById(original.id)
            assertEquals(original, loaded)
        }

        @Test
        fun `ids that are not IRI-safe round-trip`() {
            val p = prop("odd id").copy(id = "a b/c#d?e%f")
            repo.save(p)
            assertEquals(p, repo.findById(p.id))
            assertTrue(repo.delete(p.id))
            assertNull(repo.findById(p.id))
        }
    }

    @Nested
    inner class Dedup {

        @Test
        fun `a new id with the text of a stored proposition returns the stored one and merges its evidence`() {
            val first = repo.save(prop("Rod visited Sydney", provenance = listOf(evidence(1))))
            val second = repo.save(prop("Rod visited Sydney", provenance = listOf(evidence(2))))

            assertEquals(first.id, second.id)
            assertEquals(1, repo.count())
            assertEquals(setOf(evidence(1), evidence(2)), repo.findById(first.id)!!.provenanceEntries.toSet())
        }

        @Test
        fun `the same text in another context is a different proposition`() {
            repo.save(prop("Rod visited Sydney"))
            repo.save(prop("Rod visited Sydney", context = ContextId("other")))
            assertEquals(2, repo.count())
        }

        @Test
        fun `an update to a stored id writes to that id`() {
            val p = repo.save(prop("Rod visited Sydney"))
            repo.save(p.copy(confidence = 0.4))
            assertEquals(0.4, repo.findById(p.id)!!.confidence)
        }

        @Test
        fun `concurrent writers of one fact over HTTP converge on one node`() {
            val writers = 16
            val pool = Executors.newFixedThreadPool(writers)
            val start = CountDownLatch(1)
            val results = (1..writers).map { n ->
                pool.submit<Proposition> {
                    start.await()
                    repo.save(prop("Many writers, one fact", provenance = listOf(evidence(n))))
                }
            }
            start.countDown()
            val ids = results.map { it.get(30, TimeUnit.SECONDS).id }.toSet()
            pool.shutdown()

            assertEquals(1, ids.size, "every writer must get the winner's id back")
            assertEquals(1, repo.count())
            assertEquals(writers, repo.findById(ids.single())!!.provenanceEntries.size, "no writer's evidence is lost")
        }
    }

    @Nested
    inner class Batch {

        @Test
        fun `a batch deduplicates within itself and against what is stored, and maps every input to its canonical`() {
            val stored = repo.save(prop("already stored", provenance = listOf(evidence(1))))
            val update = stored.copy(confidence = 0.3)
            val again = prop("already stored", provenance = listOf(evidence(2)))
            val fresh = prop("fresh fact", entities = listOf("A", "B"))
            val freshTwin = prop("fresh fact", provenance = listOf(evidence(3)))
            val blank = prop("")

            val result = repo.saveAllReturningCanonical(listOf(update, again, fresh, freshTwin, blank))

            assertEquals(stored.id, result.canonicalIdOf(again.id))
            assertEquals(fresh.id, result.canonicalIdOf(freshTwin.id))
            assertEquals(3, repo.count(), "stored, fresh and blank")
            assertEquals(0.3, repo.findById(stored.id)!!.confidence)
            assertEquals(setOf(evidence(1), evidence(2)), repo.findById(stored.id)!!.provenanceEntries.toSet())
            assertEquals(listOf(evidence(3)), repo.findById(fresh.id)!!.provenanceEntries)
            assertEquals(setOf(fresh.id), repo.findByEntity(RetrievableIdentifier("A", "Person")).map { it.id }.toSet())
        }

        @Test
        fun `a batch embeds every proposition for vector search`() {
            val vectorRepo = SparqlPropositionRepository(FusekiTestServer.connector(), ConformanceEmbeddingService())
            val near = prop(ConformanceEmbeddings.text("near", 10.0))
            val far = prop(ConformanceEmbeddings.text("far", 80.0))
            vectorRepo.saveAll(listOf(near, far))
            val hits = vectorRepo.findSimilarWithScores(
                TextSimilaritySearchRequest(query = ConformanceEmbeddings.text("q", 0.0), similarityThreshold = 0.0, topK = 1),
            )
            assertEquals(listOf(near.id), hits.map { it.match.id })
        }
    }

    @Nested
    inner class Provenance {

        @Test
        fun `a save that carries less evidence drops none`() {
            val p = repo.save(prop("Fact", provenance = listOf(evidence(1), evidence(2))))
            repo.save(p.copy(provenanceEntries = emptyList(), confidence = 0.5))
            assertEquals(listOf(evidence(1), evidence(2)), repo.findById(p.id)!!.provenanceEntries)
        }

        @Test
        fun `replaying the same evidence adds nothing`() {
            val p = repo.save(prop("Fact", provenance = listOf(evidence(1))))
            repo.save(p)
            repo.save(p)
            assertEquals(listOf(evidence(1)), repo.provenanceOf(p.id))
        }

        @Test
        fun `setProvenance replaces and clearProvenance removes`() {
            val p = repo.save(prop("Fact", provenance = listOf(evidence(1), evidence(2))))
            assertEquals(listOf(evidence(3)), repo.setProvenance(p.id, listOf(evidence(3)))!!.provenanceEntries)
            assertEquals(emptyList<ProvenanceEntry>(), repo.clearProvenance(p.id)!!.provenanceEntries)
        }

        @Test
        fun `a proposition that moves context takes its evidence along`() {
            val p = repo.save(prop("Fact", provenance = listOf(evidence(1))))
            val moved = ContextId("elsewhere")
            repo.save(p.copy(contextId = moved))
            assertEquals(listOf(evidence(1)), repo.findById(p.id)!!.provenanceEntries)
            assertTrue(repo.findByContextId(ctx).isEmpty())
            assertEquals(listOf(p.id), repo.findByContextId(moved).map { it.id })
        }
    }

    @Nested
    inner class Queries {

        @Test
        fun `entity filters push down`() {
            val ab = repo.save(prop("A and B", entities = listOf("A", "B")))
            val bc = repo.save(prop("B and C", entities = listOf("B", "C")))
            repo.save(prop("D alone", entities = listOf("D")))

            assertEquals(setOf(ab.id, bc.id), repo.query(PropositionQuery.forContextId(ctx).copy(entityId = "B")).ids())
            assertEquals(setOf(ab.id), repo.query(PropositionQuery.forContextId(ctx).copy(allEntityIds = listOf("A", "B"))).ids())
            assertEquals(setOf(ab.id, bc.id), repo.query(PropositionQuery.forContextId(ctx).copy(anyEntityIds = listOf("A", "C"))).ids())
            assertEquals(setOf(ab.id, bc.id), repo.findByEntity(RetrievableIdentifier("B", "Person")).map { it.id }.toSet())
        }

        @Test
        fun `effective confidence order and limit are applied after hydration`() {
            val now = Instant.now()
            val fresh = repo.save(prop("fresh").copy(decay = 0.5, contentRevised = now, lastAccessed = now))
            val old = repo.save(prop("old").copy(decay = 0.5, contentRevised = now - Duration.ofDays(30), lastAccessed = now - Duration.ofDays(30)))
            repo.save(prop("ancient").copy(decay = 0.5, contentRevised = now - Duration.ofDays(300), lastAccessed = now - Duration.ofDays(300)))

            val top2 = repo.query(PropositionQuery.forContextId(ctx).withOrderBy(OrderBy.EFFECTIVE_CONFIDENCE_DESC).copy(limit = 2))
            assertEquals(listOf(fresh.id, old.id), top2.map { it.id })
            assertEquals(1, repo.count(PropositionQuery.forContextId(ctx).withMinEffectiveConfidence(0.5)))
        }

        @Test
        fun `status, grounding and abstraction lookups`() {
            val src = repo.save(prop("source"))
            val abs = repo.save(prop("abstraction").copy(sourceIds = listOf(src.id), grounding = listOf("chunk-x")))
            repo.save(prop("gone", status = PropositionStatus.SUPERSEDED))

            assertEquals(setOf(src.id, abs.id), repo.findByStatus(PropositionStatus.ACTIVE).map { it.id }.toSet())
            assertEquals(listOf(abs.id), repo.findByGrounding("chunk-x").map { it.id })
            assertEquals(listOf(abs.id), repo.findAbstractionsOf(src.id).map { it.id })
            assertEquals(listOf(src.id), repo.findSources(abs).map { it.id })
        }

        private fun List<Proposition>.ids() = map { it.id }.toSet()
    }

    @Nested
    inner class Clearing {

        @Test
        fun `clearByContext drops only that context`() {
            repo.save(prop("keep", context = ContextId("tenant-a/keep")))
            repo.save(prop("drop 1", provenance = listOf(evidence(1))))
            repo.save(prop("drop 2"))

            assertEquals(2, repo.clearByContext(ctx.value))
            assertEquals(1, repo.count())
        }

        @Test
        fun `clearByContextPrefix and clearAll`() {
            repo.save(prop("a1", context = ContextId("tenant-a/1")))
            repo.save(prop("a2", context = ContextId("tenant-a/2")))
            repo.save(prop("b1", context = ContextId("tenant-b/1")))

            assertEquals(2, repo.clearByContextPrefix("tenant-a/"))
            assertEquals(1, repo.count())
            assertEquals(1, repo.clearAll())
            assertEquals(0, repo.count())
        }

        @Test
        fun `delete removes the node, its mentions and its evidence`() {
            val p = repo.save(prop("doomed", entities = listOf("A"), provenance = listOf(evidence(1))))
            assertTrue(repo.delete(p.id))
            assertFalse(repo.delete(p.id))
            val left = FusekiTestServer.connector().select(
                "SELECT (COUNT(*) AS ?n) WHERE { GRAPH ?g { ?s ?p ?o } FILTER(?g != <${DiceRdf.SOURCES_GRAPH}>) }",
            )
            assertEquals(0, left.single().getLiteral("n").int, "nothing of the proposition is left; only the shared source node stays")
        }
    }

    @Nested
    inner class VectorSearch {

        private val vectorRepo = SparqlPropositionRepository(FusekiTestServer.connector(), ConformanceEmbeddingService())

        @Test
        fun `nearest first, filtered before the cut`() {
            val near = vectorRepo.save(prop(ConformanceEmbeddings.text("near", 10.0)))
            val mid = vectorRepo.save(prop(ConformanceEmbeddings.text("mid", 40.0)))
            vectorRepo.save(prop(ConformanceEmbeddings.text("far", 80.0)))
            vectorRepo.save(prop(ConformanceEmbeddings.text("nearer but other context", 5.0), context = ContextId("other")))

            val request = TextSimilaritySearchRequest(query = ConformanceEmbeddings.text("query", 0.0), similarityThreshold = 0.0, topK = 2)
            val hits = vectorRepo.findSimilarWithScores(request, PropositionQuery.forContextId(ctx))

            assertEquals(listOf(near.id, mid.id), hits.map { it.match.id })
            assertTrue(hits[0].score > hits[1].score)
            assertNotNull(hits[0].match.text)
        }
    }
}
