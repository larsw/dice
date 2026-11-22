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
import com.embabel.dice.conformance.AbstractFilteredVectorSearchContractTest
import com.embabel.dice.conformance.ConformanceEmbeddingService
import com.embabel.dice.conformance.ConformanceEmbeddings
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.PropositionQuery
import com.embabel.dice.proposition.PropositionStatus
import com.embabel.dice.proposition.PropositionStore
import com.embabel.dice.store.VectorFiltering
import org.apache.jena.query.DatasetFactory
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

/** The filtered-vector contract, with a Lucene HNSW index proposing the candidates. */
class SparqlLuceneFilteredVectorSearchContractTest : AbstractFilteredVectorSearchContractTest() {

    private val connector = SparqlConnector.dataset(DatasetFactory.createTxnMem())
    private val index = LuceneVectorIndex.inMemory()
    private val repository = SparqlPropositionRepository(connector, ConformanceEmbeddingService(), vectorIndex = index)

    @BeforeEach
    fun reset() {
        connector.update("DROP ALL")
        index.clear(null)
    }

    @AfterEach
    fun close() = index.close()

    override fun store(): PropositionStore = repository

    override fun expectedVectorFiltering(): VectorFiltering = VectorFiltering.BEFORE_TOP_K
}

/** The index follows the store, and a stale index costs speed, never correctness. */
class SparqlVectorIndexTest {

    private val connector = SparqlConnector.dataset(DatasetFactory.createTxnMem())
    private val index = LuceneVectorIndex.inMemory()
    private val repo = SparqlPropositionRepository(connector, ConformanceEmbeddingService(), vectorIndex = index)
    private val ctx = ContextId("indexed")
    private val q = TextSimilaritySearchRequest(query = ConformanceEmbeddings.text("q", 0.0), similarityThreshold = 0.0, topK = 2)

    @AfterEach
    fun close() = index.close()

    private fun prop(label: String, deg: Double, context: ContextId = ctx, status: PropositionStatus = PropositionStatus.ACTIVE) =
        Proposition(contextId = context, text = ConformanceEmbeddings.text(label, deg), mentions = emptyList(), confidence = 0.9, status = status)

    private fun nearest(query: PropositionQuery = PropositionQuery.forContextId(ctx)) =
        repo.findSimilarWithScores(q, query).map { it.match.text.substringBefore(" @") }

    @Test
    fun `saves, deletes and clears keep the index in step`() {
        val a = repo.save(prop("a", 5.0))
        repo.save(prop("b", 10.0))
        repo.saveAll(listOf(prop("c", 15.0), prop("d", 20.0)))
        assertEquals(listOf("a", "b"), nearest())
        assertEquals(listOf(a.id), index.nearest(ConformanceEmbeddings.embed(q.query, 8), setOf(ctx.value), 1))

        repo.delete(a.id)
        assertEquals(listOf("b", "c"), nearest())
        repo.clearByContext(ctx.value)
        assertEquals(emptyList<String>(), index.nearest(ConformanceEmbeddings.embed(q.query, 8), setOf(ctx.value), 5))
    }

    @Test
    fun `the index filters by context before ranking`() {
        repo.save(prop("foreign-1", 1.0, ContextId("other")))
        repo.save(prop("foreign-2", 2.0, ContextId("other")))
        repo.save(prop("mine-1", 30.0))
        repo.save(prop("mine-2", 40.0))
        assertEquals(listOf("mine-1", "mine-2"), nearest())
    }

    @Test
    fun `candidates failing the rest of the filter are replaced by an exact scan`() {
        // The ten nearest are superseded, so the index's over-fetched page holds too few that pass.
        (1..10).forEach { repo.save(prop("old-$it", it.toDouble(), status = PropositionStatus.SUPERSEDED)) }
        repo.save(prop("live-1", 50.0))
        repo.save(prop("live-2", 60.0))
        assertEquals(listOf("live-1", "live-2"), nearest(PropositionQuery.forContextId(ctx).withStatuses(setOf(PropositionStatus.ACTIVE))))
    }

    @Test
    fun `a stale index costs nothing in correctness, and a rebuild brings it back`() {
        repo.save(prop("a", 5.0))
        repo.save(prop("b", 10.0))
        index.clear(null) // the index lost everything
        assertEquals(listOf("a", "b"), nearest(), "an index out of step is bypassed for the exact scan")
        assertEquals(2, repo.rebuildVectorIndex())
        assertEquals(2, index.nearest(ConformanceEmbeddings.embed(q.query, 8), setOf(ctx.value), 5).size)
    }
}
