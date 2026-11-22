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
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.condition.EnabledIf
import org.springframework.transaction.support.TransactionTemplate

private const val AVAILABLE = "com.embabel.dice.storage.sparql.JenaVectorTestSupport#isAvailable"

/** The filtered-vector contract, with an embedded jena-vector dataset proposing the candidates through vec:query. */
@EnabledIf(AVAILABLE)
class SparqlJenaVectorEmbeddedContractTest : AbstractFilteredVectorSearchContractTest() {

    private val connector = SparqlConnector.dataset(JenaVectorTestSupport.dataset())
    private val repository = SparqlPropositionRepository(
        connector, ConformanceEmbeddingService(), vectorIndex = JenaVectorQueryIndex(connector, JenaVectorTestSupport.DIMENSION),
    )

    @BeforeEach
    fun reset() = connector.update("DROP ALL")

    override fun store(): PropositionStore = repository

    override fun expectedVectorFiltering(): VectorFiltering = VectorFiltering.BEFORE_TOP_K
}

/** The same contract against Fuseki serving a jena-vector dataset, over HTTP: the deployment with a vector database. */
@EnabledIf(AVAILABLE)
class SparqlJenaVectorRemoteContractTest : AbstractFilteredVectorSearchContractTest() {

    private val connector = FusekiTestServer.connector("vector")
    private val repository = SparqlPropositionRepository(
        connector, ConformanceEmbeddingService(), vectorIndex = JenaVectorQueryIndex(connector, JenaVectorTestSupport.DIMENSION),
    )

    @BeforeEach
    fun reset() = FusekiTestServer.reset("vector")

    override fun store(): PropositionStore = repository

    override fun expectedVectorFiltering(): VectorFiltering = VectorFiltering.BEFORE_TOP_K
}

/** The contract over HTTP with no index, scanning exactly: the baseline for the remote jena-vector run. */
class SparqlRemoteExactScanContractTest : AbstractFilteredVectorSearchContractTest() {

    private val connector = FusekiTestServer.connector("tdb2")
    private val repository = SparqlPropositionRepository(connector, ConformanceEmbeddingService())

    @BeforeEach
    fun reset() = FusekiTestServer.reset("tdb2")

    override fun store(): PropositionStore = repository

    override fun expectedVectorFiltering(): VectorFiltering = VectorFiltering.BEFORE_TOP_K
}

/** The store keeps its index in step with every write, including a rolled-back one; the repository only asks it. */
@EnabledIf(AVAILABLE)
class SparqlJenaVectorIndexTest {

    private val dataset = JenaVectorTestSupport.dataset()
    private val tx = SparqlTransactionManager(dataset)
    private val connector = tx.connector()
    private val index = JenaVectorQueryIndex(connector, JenaVectorTestSupport.DIMENSION)
    private val repo = SparqlPropositionRepository(connector, ConformanceEmbeddingService(), vectorIndex = index)
    private val ctx = ContextId("indexed")
    private val q = TextSimilaritySearchRequest(query = ConformanceEmbeddings.text("q", 0.0), similarityThreshold = 0.0, topK = 2)
    private val qv = ConformanceEmbeddings.embed(q.query, JenaVectorTestSupport.DIMENSION)

    private fun prop(label: String, deg: Double, context: ContextId = ctx, status: PropositionStatus = PropositionStatus.ACTIVE) =
        Proposition(contextId = context, text = ConformanceEmbeddings.text(label, deg), mentions = emptyList(), confidence = 0.9, status = status)

    private fun nearest(query: PropositionQuery = PropositionQuery.forContextId(ctx)) =
        repo.findSimilarWithScores(q, query).map { it.match.text.substringBefore(" @") }

    @Test
    fun `the store reports its index settings`() {
        assertEquals(JenaVectorQueryIndex.Settings(JenaVectorTestSupport.DIMENSION, "cosine"), index.verify())
    }

    @Test
    fun `saves, deletes and clears reach the store's index without the repository writing to it`() {
        val a = repo.save(prop("a", 5.0))
        repo.save(prop("b", 10.0))
        repo.saveAll(listOf(prop("c", 15.0), prop("d", 20.0)))
        assertEquals(listOf(a.id), index.nearest(qv, setOf(ctx.value), 1), "vec:query finds what was saved")
        assertEquals(listOf("a", "b"), nearest())

        repo.delete(a.id)
        assertEquals(listOf("b", "c"), nearest())
        repo.clearByContext(ctx.value)
        assertEquals(emptyList<String>(), index.nearest(qv, setOf(ctx.value), 5))
    }

    @Test
    fun `contexts are the index's graph filter`() {
        repo.save(prop("foreign-1", 1.0, ContextId("other")))
        repo.save(prop("foreign-2", 2.0, ContextId("other")))
        repo.save(prop("mine-1", 30.0))
        repo.save(prop("mine-2", 40.0))
        assertEquals(2, index.nearest(qv, setOf(ctx.value), 10).size)
        assertEquals(4, index.nearest(qv, null, 10).size, "no context: every context")
        assertEquals(listOf("mine-1", "mine-2"), nearest())
    }

    @Test
    fun `candidates failing the rest of the filter are replaced by an exact scan`() {
        // The ten nearest are superseded, so the over-fetched page holds too few that pass.
        (1..10).forEach { repo.save(prop("old-$it", it.toDouble(), status = PropositionStatus.SUPERSEDED)) }
        repo.save(prop("live-1", 50.0))
        repo.save(prop("live-2", 60.0))
        assertEquals(listOf("live-1", "live-2"), nearest(PropositionQuery.forContextId(ctx).withStatuses(setOf(PropositionStatus.ACTIVE))))
    }

    @Test
    fun `a rolled-back unit leaves nothing in the index`() {
        assertThrows<IllegalStateException> {
            TransactionTemplate(tx).executeWithoutResult {
                repo.save(prop("doomed", 1.0))
                throw IllegalStateException("roll back")
            }
        }
        assertEquals(emptyList<String>(), index.nearest(qv, setOf(ctx.value), 5))
        repo.save(prop("kept", 2.0))
        assertEquals(listOf("kept"), nearest())
    }

    @Test
    fun `an embedding service of another dimension is refused`() {
        val e = assertThrows<IllegalStateException> { JenaVectorQueryIndex(connector, 99).verify() }
        assertTrue(e.message!!.contains("dimension ${JenaVectorTestSupport.DIMENSION}"), e.message)
    }
}

/** A store without jena-vector is caught, not mistaken for an empty index. Runs with or without jena-vector. */
class JenaVectorQueryIndexWithoutAnIndexTest {

    private val connector = SparqlConnector.dataset(DatasetFactory.createTxnMem())

    @Test
    fun `verify fails on a store with no vector index`() {
        val e = assertThrows<IllegalStateException> { JenaVectorQueryIndex(connector).verify() }
        assertTrue(e.message!!.contains("no jena-vector index"), e.message)
    }

    @Test
    fun `similarity search falls back to the exact scan`() {
        val repo = SparqlPropositionRepository(connector, ConformanceEmbeddingService(), vectorIndex = JenaVectorQueryIndex(connector))
        val ctx = ContextId("plain")
        listOf("a" to 5.0, "b" to 10.0, "c" to 40.0).forEach { (label, deg) ->
            repo.save(Proposition(contextId = ctx, text = ConformanceEmbeddings.text(label, deg), mentions = emptyList(), confidence = 0.9))
        }
        val q = TextSimilaritySearchRequest(query = ConformanceEmbeddings.text("q", 0.0), similarityThreshold = 0.0, topK = 2)
        assertEquals(listOf("a", "b"), repo.findSimilarWithScores(q, PropositionQuery.forContextId(ctx)).map { it.match.text.substringBefore(" @") })
    }
}
