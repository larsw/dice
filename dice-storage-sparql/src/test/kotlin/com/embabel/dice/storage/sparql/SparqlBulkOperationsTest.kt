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
import com.embabel.common.core.types.TextSimilaritySearchRequest
import com.embabel.dice.conformance.ConformanceEmbeddingService
import com.embabel.dice.conformance.ConformanceEmbeddings
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.PropositionQuery
import com.embabel.dice.proposition.store.InMemoryPropositionRepository
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

/** The one-request overrides agree with the in-memory store on the same data. */
class SparqlBulkOperationsTest {

    private val embeddings = ConformanceEmbeddingService()
    private val sparql = SparqlPropositionRepository(FusekiTestServer.connector(), embeddings)
    private val oracle = InMemoryPropositionRepository(embeddings)
    private val ctx = ContextId("bulk")

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    private fun seed(texts: List<String>) = texts.forEachIndexed { i, text ->
        val p = Proposition(id = "p%02d".format(i), contextId = ctx, text = text, mentions = emptyList(), confidence = 0.5 + i * 0.01)
        sparql.save(p)
        oracle.save(p)
    }

    @Test
    fun `findClusters agrees with the in-memory store`() {
        seed(listOf(0.0, 2.0, 4.0, 40.0, 42.0, 85.0, 88.0, 60.0).mapIndexed { i, deg -> ConformanceEmbeddings.text("fact $i", deg) })
        fun shape(clusters: List<com.embabel.agent.rag.service.Cluster<Proposition>>) =
            clusters.map { c -> c.anchor.id to c.similar.map { it.match.id }.toSet() }.toSet()

        val native = sparql.findClusters(0.99, 3, PropositionQuery.forContextId(ctx))
        val expected = oracle.findClusters(0.99, 3, PropositionQuery.forContextId(ctx))
        assertTrue(native.isNotEmpty())
        assertEquals(shape(expected), shape(native))
    }

    @Test
    fun `keywordOverlap agrees with the interface default`() {
        val texts = listOf("peanut allergy", "Peanut oil and peanut allergy", "allergy only", "nothing relevant", "PEANUT")
        seed(texts.mapIndexed { i, t -> ConformanceEmbeddings.text(t, i * 10.0) })
        val tokens = listOf("peanut", "allergy")
        val native = sparql.keywordOverlap(PropositionQuery.forContextId(ctx), tokens, 3)
        val expected = oracle.query(PropositionQuery.forContextId(ctx).orderedByEffectiveConfidence())
            .map { p -> p to tokens.count { p.text.contains(it, ignoreCase = true) } }
            .filter { it.second > 0 }.sortedByDescending { it.second }.map { it.first.id }.take(3)
        assertEquals(expected, native.map { it.id })
    }

    @Test
    fun `reembedAll gives vectors to propositions saved without them`() {
        val plain = SparqlPropositionRepository(FusekiTestServer.connector())
        plain.save(Proposition(contextId = ctx, text = ConformanceEmbeddings.text("near", 5.0), mentions = emptyList(), confidence = 0.9))
        plain.save(Proposition(contextId = ctx, text = ConformanceEmbeddings.text("far", 80.0), mentions = emptyList(), confidence = 0.9))
        val request = TextSimilaritySearchRequest(query = ConformanceEmbeddings.text("q", 0.0), similarityThreshold = 0.0, topK = 1)
        assertTrue(sparql.findSimilarWithScores(request).isEmpty(), "no vectors yet")

        assertEquals(2, sparql.reembedAll().propositions)
        assertEquals(listOf(ConformanceEmbeddings.text("near", 5.0)), sparql.findSimilarWithScores(request).map { it.match.text })
    }
}
