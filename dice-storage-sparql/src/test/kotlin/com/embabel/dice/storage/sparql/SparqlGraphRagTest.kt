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
import com.embabel.dice.proposition.EntityMention
import com.embabel.dice.proposition.MentionRole
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.PropositionQuery
import com.embabel.dice.proposition.PropositionStatus
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.condition.EnabledIf
import org.apache.jena.sparql.function.FunctionRegistry
import com.embabel.dice.storage.sparql.DiceRdf as D

private const val HAS_PROFILE = "http://jena.apache.org/graphrag#hasProfile"
private const val GRAPHRAG = "com.embabel.dice.storage.sparql.JenaVectorTestSupport#isGraphRagAvailable"

/**
 * Graph-expanded retrieval against an embedded store serving jena-graphrag with [SparqlGraphRag.PROFILE_TURTLE].
 * Proposition texts come from [ConformanceEmbeddings], so their angle to the question fixes their similarity.
 */
@EnabledIf(GRAPHRAG)
class SparqlGraphRagTest {

    private val connector = SparqlConnector.dataset(JenaVectorTestSupport.graphRagDataset())
    private val repo = SparqlPropositionRepository(
        connector, ConformanceEmbeddingService(), vectorIndex = JenaVectorQueryIndex(connector, JenaVectorTestSupport.DIMENSION),
    )
    private val ctx = ContextId("people")
    private val question = ConformanceEmbeddings.text("question", 0.0)

    private fun prop(label: String, deg: Double, vararg entities: String, context: ContextId = ctx,
                     status: PropositionStatus = PropositionStatus.ACTIVE) =
        repo.save(Proposition(
            contextId = context, text = ConformanceEmbeddings.text(label, deg), confidence = 0.9, status = status,
            mentions = entities.mapIndexed { i, e ->
                EntityMention(e, "Thing", e, if (i == 0) MentionRole.SUBJECT else MentionRole.OBJECT)
            },
        ))

    private fun label(p: Proposition) = p.text.substringBefore(" @")

    private fun related(topK: Int, seeds: Int = 1) =
        repo.graphRag().findRelated(question, ctx, topK, seeds).map { label(it.proposition) }

    private fun similar(topK: Int) =
        repo.findSimilarWithScores(TextSimilaritySearchRequest(query = question, similarityThreshold = 0.0, topK = topK), PropositionQuery.forContextId(ctx))
            .map { label(it.match) }

    @Test
    fun `a proposition sharing an entity with the nearest one outranks a closer unrelated one`() {
        prop("alice-works-at-acme", 0.0, "alice", "acme")
        prop("acme-is-in-oslo", 90.0, "acme", "oslo")
        prop("bob-likes-tea", 80.0, "bob")
        assertEquals(listOf("alice-works-at-acme", "bob-likes-tea"), similar(2), "by similarity, the unrelated one is closer")
        assertEquals(listOf("alice-works-at-acme", "acme-is-in-oslo"), related(2))
    }

    @Test
    fun `relationships in the entity graph are followed`() {
        prop("alice-works-at-acme", 0.0, "alice", "acme")
        prop("bob-likes-tea", 80.0, "bob")
        assertEquals(listOf("alice-works-at-acme"), related(5), "alice and bob are not connected yet")
        connector.update(
            "INSERT DATA { GRAPH <${D.DEFAULT_KG_GRAPH}> { " +
                "${D.nt(D.entityIri("alice"))} ${D.nt(D.relPredicate("KNOWS"))} ${D.nt(D.entityIri("bob"))} } }",
        )
        assertEquals(listOf("alice-works-at-acme", "bob-likes-tea"), related(5))
    }

    @Test
    fun `other contexts are never reached, and only active propositions are returned`() {
        prop("alice-works-at-acme", 0.0, "alice", "acme")
        prop("acme-elsewhere", 5.0, "acme", context = ContextId("other"))
        prop("acme-old", 10.0, "acme", status = PropositionStatus.SUPERSEDED)
        prop("acme-is-in-oslo", 90.0, "acme", "oslo")
        assertEquals(listOf("alice-works-at-acme", "acme-is-in-oslo"), related(5))
    }

    @Test
    fun `scores are highest first and come with hydrated propositions`() {
        prop("alice-works-at-acme", 0.0, "alice", "acme")
        prop("acme-is-in-oslo", 90.0, "acme", "oslo")
        val matches = repo.graphRag().findRelated(question, ctx, 5, seeds = 1)
        assertEquals(2, matches.size)
        assertTrue(matches[0].score > matches[1].score)
        assertEquals(listOf("alice", "acme"), matches[0].proposition.mentions.map { it.resolvedId })
    }

    @Test
    fun `a store without the profile is refused`() {
        val e = assertThrows<IllegalStateException> { repo.graphRag("urn:no:such:profile").findRelated(question, ctx) }
        assertTrue(e.message!!.contains("no profile"), e.message)
        // A vector dataset without graph profiles.
        val plain = SparqlPropositionRepository(SparqlConnector.dataset(JenaVectorTestSupport.dataset()), ConformanceEmbeddingService())
        assertThrows<IllegalStateException> { plain.graphRag().verify() }
        // A store without jena-graphrag at all: gr:hasProfile is unknown there, so unbound.
        val registry = FunctionRegistry.get()
        val factory = registry.get(HAS_PROFILE)
        registry.remove(HAS_PROFILE)
        try {
            val e2 = assertThrows<IllegalStateException> { repo.graphRag().verify() }
            assertTrue(e2.message!!.contains("no jena-graphrag"), e2.message)
        } finally {
            registry.put(HAS_PROFILE, factory)
        }
    }
}
