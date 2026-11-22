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
import com.embabel.dice.conformance.AbstractFilteredVectorSearchContractTest
import com.embabel.dice.conformance.ConformanceEmbeddingService
import com.embabel.dice.conformance.ConformanceEmbeddings
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.PropositionStatus
import com.embabel.dice.proposition.PropositionStore
import com.embabel.dice.store.ContextReadScope
import com.embabel.dice.store.ReadBudget
import com.embabel.dice.store.ReadBudgetExceededException
import com.embabel.dice.store.ReadCriteria
import com.embabel.dice.store.ReadKeywordQuery
import com.embabel.dice.store.ReadOrder
import com.embabel.dice.store.ReadQuery
import com.embabel.dice.store.ReadVectorSearchRequest
import com.embabel.dice.store.ScopedReadSpec
import com.embabel.dice.store.ScopedReads
import com.embabel.dice.store.ScopedVectorSearch
import com.embabel.dice.store.CapabilityReporting
import com.embabel.dice.store.StoreCapability
import com.embabel.dice.store.VectorFiltering
import org.apache.jena.query.DatasetFactory
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Duration
import java.time.Instant

/** Scoped reads held to their contexts and budget, over Fuseki/TDB2 via HTTP. */
class SparqlScopedReadsTest {

    private val store = SparqlPropositionRepository(FusekiTestServer.connector())
    private val vectorStore = SparqlPropositionRepository(FusekiTestServer.connector(), ConformanceEmbeddingService())
    private val aliceSession = ContextId("alice-session")
    private val teamHandbook = ContextId("team-handbook")
    private val scope = ContextReadScope.of(listOf(aliceSession, teamHandbook))
    private val active = ScopedReadSpec.of(scope).narrow(
        ReadCriteria {
            statuses = setOf(PropositionStatus.ACTIVE)
            minConfidence = 0.6
        },
    )

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    private fun seed() {
        store.save(Proposition.draft("alice-session", "allergy in the customer session", 0.8).withId("session").toProposition())
        store.save(Proposition.draft("team-handbook", "peanut allergy is in the handbook", 0.9).withId("handbook").toProposition())
        store.save(Proposition.draft("other-account", "peanut allergy in another account", 1.0).withId("other").toProposition())
        store.save(
            Proposition.draft("alice-session", "peanut allergy superseded entry", 1.0)
                .withId("superseded").withStatus(PropositionStatus.SUPERSEDED).toProposition(),
        )
    }

    @Test
    fun `reads only the authorized contexts (port of the in-memory case)`() {
        seed()
        val reads = store.scopedReads()
        val budget = ReadBudget.ofRows(2)
        val query = ReadQuery.of(ReadCriteria.empty()).orderedByEffectiveConfidence()

        assertEquals(listOf("handbook", "session"), reads.query(active, query, budget).map { it.id })
        assertEquals(listOf("handbook"), reads.query(active, query.withLimit(1), budget).map { it.id })
        assertEquals(2, reads.count(active, ReadCriteria.empty(), budget))
        assertEquals(listOf("handbook", "session"), reads.matchKeywords(active, ReadKeywordQuery.forTokens("peanut", "allergy"), budget).map { it.id })
        assertThrows<ReadBudgetExceededException> { reads.query(active, query, ReadBudget.ofRows(1)) }
        assertThrows<ReadBudgetExceededException> { reads.count(active, ReadCriteria.empty(), ReadBudget.ofRows(1)) }
    }

    @Test
    fun `pushed-down orders, keyword ranking and the live decay criteria`() {
        val now = Instant.now()
        listOf(
            Triple("a", "peanut allergy noted", 3),
            Triple("b", "allergy noted", 9),
            Triple("c", "peanut allergy and peanut oil", 1),
        ).forEach { (id, text, reinforce) ->
            store.save(Proposition.draft("alice-session", text, 0.9).withId(id).toProposition().copy(reinforceCount = reinforce))
        }
        store.save(
            Proposition.draft("alice-session", "faded", 0.9).withId("faded").toProposition()
                .copy(decay = 1.0, contentRevised = now - Duration.ofDays(30), lastAccessed = now - Duration.ofDays(30)),
        )
        val reads = store.scopedReads()
        val spec = ScopedReadSpec.of(scope)
        val budget = ReadBudget.ofRows(10)

        val byReinforce = reads.query(spec, ReadQuery.of(ReadCriteria.empty()).withOrder(ReadOrder.REINFORCE_COUNT_DESC), budget)
        assertEquals(listOf("b", "a", "c", "faded"), byReinforce.map { it.id })
        // Two tokens beat one; within a tie, the requested order decides.
        val keywords = reads.matchKeywords(spec, ReadKeywordQuery.forTokens("peanut", "allergy").withOrder(ReadOrder.REINFORCE_COUNT_DESC), budget)
        assertEquals(listOf("a", "c", "b"), keywords.map { it.id })
        val live = reads.count(spec, ReadCriteria { minEffectiveConfidence = 0.5 }, budget)
        assertEquals(3, live, "the faded proposition is filtered by its decayed confidence")
    }

    @Test
    fun `scoped similarity search stays in scope and respects the candidate budget`() {
        vectorStore.save(Proposition.draft("alice-session", ConformanceEmbeddings.text("near", 10.0), 0.9).withId("near").toProposition())
        vectorStore.save(Proposition.draft("team-handbook", ConformanceEmbeddings.text("mid", 40.0), 0.9).withId("mid").toProposition())
        vectorStore.save(Proposition.draft("other-account", ConformanceEmbeddings.text("nearest but foreign", 1.0), 0.9).withId("foreign").toProposition())
        val view = vectorStore.scopedReads()
        assertEquals(true, (view as CapabilityReporting).capabilities.supports(StoreCapability.SCOPED_VECTOR_SEARCH))
        val search = view as ScopedVectorSearch
        val request = ReadVectorSearchRequest(ConformanceEmbeddings.text("q", 0.0)) { topK = 5 }
        val budget = ReadBudget.ofRows(10).withMaxVectorCandidates(10)

        assertEquals(listOf("near", "mid"), search.findNearest(ScopedReadSpec.of(scope), request, budget).map { it.proposition.id })
        assertThrows<ReadBudgetExceededException> {
            search.findNearest(ScopedReadSpec.of(scope), request, ReadBudget.ofRows(10).withMaxVectorCandidates(1))
        }
    }
}

/** The cross-backend filtered-vector contract. Embedded dataset: the cases save hundreds of propositions each. */
class SparqlFilteredVectorSearchContractTest : AbstractFilteredVectorSearchContractTest() {

    private val connector = SparqlConnector.dataset(DatasetFactory.createTxnMem())
    private val repository = SparqlPropositionRepository(connector, ConformanceEmbeddingService())

    @BeforeEach
    fun reset() = connector.update("DROP ALL")

    override fun store(): PropositionStore = repository

    override fun expectedVectorFiltering(): VectorFiltering = VectorFiltering.BEFORE_TOP_K
}
