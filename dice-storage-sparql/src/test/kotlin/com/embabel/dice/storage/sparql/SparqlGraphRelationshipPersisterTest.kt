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
import com.embabel.dice.projection.graph.ProjectedRelationship
import com.embabel.dice.proposition.EntityMention
import com.embabel.dice.proposition.MentionRole
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.spi.AuthorityTier
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

/** The projected entity graph as RDF 1.2: asserted triples, properties on reifiers, joinable to propositions. */
class SparqlGraphRelationshipPersisterTest {

    private val sparql = FusekiTestServer.connector()
    private val persister = SparqlGraphRelationshipPersister(sparql)
    private val repo = SparqlPropositionRepository(sparql)

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    private fun worksAt(confidence: Double, sources: List<String>, description: String? = null) = ProjectedRelationship(
        sourceId = "alice",
        targetId = "acme",
        type = "WORKS_AT",
        confidence = confidence,
        description = description,
        sourcePropositionIds = sources,
        authority = AuthorityTier.values().first(),
    )

    @Test
    fun `a relationship is an asserted triple with its properties on a reifier`() {
        val result = persister.persist(listOf(worksAt(0.9, listOf("p1"))))
        assertEquals(1, result.persistedCount)

        val ask = """
            ${DiceRdf.PREFIXES}
            ASK { GRAPH <${DiceRdf.DEFAULT_KG_GRAPH}> {
              <urn:dice:entity:alice> <${DiceRdf.REL_NS}WORKS_AT> <urn:dice:entity:acme> .
              ?r rdf:reifies <<( <urn:dice:entity:alice> <${DiceRdf.REL_NS}WORKS_AT> <urn:dice:entity:acme> )>> ;
                 dice:confidence 0.9e0 ;
                 dice:sourceProposition <urn:dice:proposition:p1> .
            } }
        """.trimIndent()
        assertEquals(true, sparql.ask(ask))
    }

    @Test
    fun `persisting the same relationship again replaces its properties`() {
        persister.persist(listOf(worksAt(0.5, listOf("p1"))))
        persister.persist(listOf(worksAt(0.8, listOf("p2"), description = "Alice is an engineer at Acme")))

        val rows = sparql.select(
            """
            ${DiceRdf.PREFIXES}
            SELECT ?conf ?src ?desc WHERE { GRAPH <${DiceRdf.DEFAULT_KG_GRAPH}> {
              ?r rdf:reifies ?t ; dice:confidence ?conf ; dice:sourceProposition ?src ; dice:description ?desc .
            } }
            """.trimIndent(),
        )
        assertEquals(1, rows.size, "one reifier, one set of properties")
        assertEquals(0.8, rows.single().getLiteral("conf").double)
        assertEquals("urn:dice:proposition:p2", rows.single().getResource("src").uri)
    }

    @Test
    fun `one SPARQL query goes from an edge to the text behind it`() {
        val ctx = ContextId("kg-join")
        val p = repo.save(
            Proposition(
                contextId = ctx,
                text = "Alice works at Acme",
                mentions = listOf(
                    EntityMention("Alice", "Person", "alice", MentionRole.SUBJECT),
                    EntityMention("Acme", "Company", "acme", MentionRole.OBJECT),
                ),
                confidence = 0.9,
            ),
        )
        persister.persist(listOf(worksAt(0.9, listOf(p.id))))

        val rows = sparql.select(
            """
            ${DiceRdf.PREFIXES}
            SELECT ?rel ?text WHERE {
              GRAPH <${DiceRdf.DEFAULT_KG_GRAPH}> {
                ?r rdf:reifies <<( ?s ?rel ?o )>> ; dice:sourceProposition ?prop .
              }
              GRAPH ?ctx { ?prop dice:text ?text ; dice:mentionsEntity ?s , ?o . }
            }
            """.trimIndent(),
        )
        assertEquals(listOf("${DiceRdf.REL_NS}WORKS_AT" to "Alice works at Acme"), rows.map { it.getResource("rel").uri to it.getLiteral("text").string })
    }

    @Test
    fun `each context keeps its own properties for a shared edge`() {
        fun claim(ctx: String) = repo.save(
            Proposition(
                contextId = ContextId(ctx), text = "Alice works at Acme", confidence = 0.9,
                mentions = listOf(EntityMention("Alice", "Person", "alice", MentionRole.SUBJECT), EntityMention("Acme", "Company", "acme", MentionRole.OBJECT)),
            ),
        )
        val inA = claim("tenant-a")
        val inB = claim("tenant-b")
        persister.persist(listOf(worksAt(0.9, listOf(inA.id), description = "from A")))
        persister.persist(listOf(worksAt(0.4, listOf(inB.id), description = "from B")))

        val rows = sparql.select(
            "${DiceRdf.PREFIXES}SELECT ?ctx ?conf WHERE { GRAPH <${DiceRdf.DEFAULT_KG_GRAPH}> { ?r rdf:reifies ?t ; dice:contextId ?ctx ; dice:confidence ?conf } } ORDER BY ?ctx",
        ).map { it.getLiteral("ctx").string to it.getLiteral("conf").double }
        assertEquals(listOf("tenant-a" to 0.9, "tenant-b" to 0.4), rows, "B's projection did not overwrite A's")
        val asserted = sparql.select("${DiceRdf.PREFIXES}SELECT * WHERE { GRAPH <${DiceRdf.DEFAULT_KG_GRAPH}> { ?s <${DiceRdf.REL_NS}WORKS_AT> ?o } }")
        assertEquals(1, asserted.size, "one shared asserted triple")
    }
}
