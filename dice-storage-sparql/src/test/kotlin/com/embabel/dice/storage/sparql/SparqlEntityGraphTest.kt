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
import com.embabel.agent.core.DataDictionary
import com.embabel.agent.rag.filter.EntityFilter
import com.embabel.agent.rag.model.RelationshipDirection
import com.embabel.agent.rag.model.SimpleNamedEntityData
import com.embabel.agent.rag.service.NamedEntityDataRepository
import com.embabel.agent.rag.service.RelationshipData
import com.embabel.agent.rag.service.RetrievableIdentifier
import com.embabel.common.core.types.TextSimilaritySearchRequest
import com.embabel.dice.metamodel.ObservedSchema
import com.embabel.dice.projection.graph.NamedEntityDataRepositoryGraphRelationshipPersister
import com.embabel.dice.projection.graph.ProjectedRelationship
import com.embabel.dice.proposition.EntityMention
import com.embabel.dice.proposition.MentionRole
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.extraction.ExtractionRun
import com.embabel.dice.proposition.extraction.ExtractionRunLineage
import com.embabel.dice.proposition.extraction.ExtractionRunRef
import com.embabel.dice.proposition.extraction.ExtractionRunStatus
import com.embabel.dice.proposition.extraction.PersistOutcome
import com.embabel.dice.proposition.extraction.PersistStep
import com.embabel.dice.proposition.extraction.PersistUnit
import com.embabel.dice.proposition.extraction.PersistUnitWriter
import com.embabel.dice.provenance.ProvenanceEntry
import com.embabel.dice.provenance.UriLocator
import org.apache.jena.tdb2.TDB2Factory
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.transaction.support.TransactionTemplate
import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

/** The entity side in RDF: the entity repository, the stock persister on top of it, and observed schema. */
class SparqlEntityGraphTest {

    private val sparql = FusekiTestServer.connector()
    private val dictionary = DataDictionary.fromClasses("entities")
    private val entities = SparqlNamedEntityDataRepository(sparql, dictionary)

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    private fun entity(id: String, name: String, vararg labels: String, properties: Map<String, Any> = emptyMap()) =
        SimpleNamedEntityData(id = id, name = name, description = "$name, described", labels = labels.toSet(), properties = properties)

    private fun ref(id: String) = RetrievableIdentifier(id, "Entity")

    @Nested
    inner class Repository {

        @Test
        fun `an entity round-trips with its labels, properties and metadata`() {
            val alice = entity("alice", "Alice", "Person", "Employee", properties = mapOf("age" to 42, "city" to "Oslo"))
                .copy(metadata = mapOf("source" to "hr"), uri = "https://example.com/alice")
            entities.save(alice)
            val loaded = entities.findById("alice")!!
            assertEquals(alice.labels(), loaded.labels())
            assertEquals(mapOf("age" to 42, "city" to "Oslo"), loaded.properties)
            assertEquals(mapOf("source" to "hr"), loaded.metadata)
            assertEquals("https://example.com/alice", loaded.uri)
            assertEquals(listOf("alice"), entities.findByLabel("Employee").map { it.id })
        }

        @Test
        fun `text search is case-insensitive substring matching, filtered by label`() {
            entities.save(entity("acme", "Acme Corp", "Company"))
            entities.save(entity("acme-person", "Acme Fan", "Person"))
            val all = entities.textSearch(TextSimilaritySearchRequest("ACME", 0.0, 10), null, null)
            assertEquals(setOf("acme", "acme-person"), all.map { it.match.id }.toSet())
            val companies = entities.textSearch(TextSimilaritySearchRequest("acme", 0.0, 10), null, EntityFilter.hasAnyLabel("Company"))
            assertEquals(listOf("acme"), companies.map { it.match.id })
        }

        @Test
        fun `relationships navigate both ways, merge in place, and survive a re-save of their ends`() {
            entities.save(entity("alice", "Alice", "Person"))
            entities.save(entity("acme", "Acme", "Company"))
            entities.mergeRelationship(ref("alice"), ref("acme"), RelationshipData("WORKS_AT", mapOf("confidence" to 0.5)))
            entities.mergeRelationship(ref("alice"), ref("acme"), RelationshipData("WORKS_AT", mapOf("confidence" to 0.9)))
            entities.save(entity("alice", "Alice", "Person", "Engineer"))

            assertEquals(listOf("acme"), entities.findRelated(ref("alice"), "WORKS_AT", RelationshipDirection.OUTGOING).map { it.id })
            assertEquals(listOf("alice"), entities.findRelated(ref("acme"), "WORKS_AT", RelationshipDirection.INCOMING).map { it.id })
            assertEquals(listOf("acme"), entities.findRelated(ref("alice"), "WORKS_AT", RelationshipDirection.BOTH).map { it.id })
            val confidences = sparql.select("${DiceRdf.PREFIXES}SELECT ?c WHERE { GRAPH ?g { ?r a dice:Relationship ; dice:confidence ?c } }")
            assertEquals(listOf(0.9), confidences.map { it.getLiteral("c").double }, "one edge, properties replaced")
        }

        @Test
        fun `delete removes the entity, its edges and their reifiers`() {
            entities.save(entity("alice", "Alice", "Person"))
            entities.save(entity("acme", "Acme", "Company"))
            entities.createRelationship(ref("alice"), ref("acme"), RelationshipData("WORKS_AT"))
            assertTrue(entities.delete("alice"))
            assertFalse(entities.delete("alice"))
            assertNull(entities.findById("alice"))
            assertTrue(entities.findRelated(ref("acme"), "WORKS_AT", RelationshipDirection.INCOMING).isEmpty())
            assertFalse(sparql.ask("${DiceRdf.PREFIXES}ASK { GRAPH ?g { ?r a dice:Relationship } }"))
        }
    }

    @Test
    fun `the stock embabel persister over this repository writes the same edge shape as the SPARQL persister`() {
        entities.save(entity("alice", "Alice", "Person"))
        entities.save(entity("acme", "Acme", "Company"))
        val edge = ProjectedRelationship("alice", "acme", "WORKS_AT", 0.8, sourcePropositionIds = listOf("p1"))
        NamedEntityDataRepositoryGraphRelationshipPersister(entities).persist(listOf(edge))

        val ask = """
            ${DiceRdf.PREFIXES}
            ASK { GRAPH <${DiceRdf.DEFAULT_KG_GRAPH}> {
              <urn:dice:entity:alice> <${DiceRdf.REL_NS}WORKS_AT> <urn:dice:entity:acme> .
              ?r rdf:reifies <<( <urn:dice:entity:alice> <${DiceRdf.REL_NS}WORKS_AT> <urn:dice:entity:acme> )>> ;
                 dice:confidence 0.8e0 ; dice:sourceProposition <urn:dice:proposition:p1> .
            } }
        """.trimIndent()
        assertTrue(sparql.ask(ask))
        // And the SPARQL persister's write of the same edge merges onto it rather than adding a second.
        SparqlGraphRelationshipPersister(sparql).persist(listOf(edge))
        assertEquals(1, sparql.select("${DiceRdf.PREFIXES}SELECT ?r WHERE { GRAPH ?g { ?r rdf:reifies ?t } }").size)
    }

    @Test
    fun `observed schema reads entity types, relationship types and mention types`() {
        val repo = SparqlPropositionRepository(sparql)
        val ctx = ContextId("observed")
        val p = repo.save(
            Proposition(
                contextId = ctx, text = "Alice works at Acme", confidence = 0.9,
                mentions = listOf(EntityMention("Alice", "Person", "alice", MentionRole.SUBJECT), EntityMention("Acme", "Company", "acme", MentionRole.OBJECT)),
            ),
        )
        entities.save(entity("alice", "Alice", "Person"))
        entities.save(entity("acme", "Acme", "Company"))
        SparqlGraphRelationshipPersister(sparql).persist(listOf(ProjectedRelationship("alice", "acme", "WORKS_AT", 0.9, sourcePropositionIds = listOf(p.id))))
        entities.createRelationship(ref("acme"), ref("alice"), RelationshipData("EMPLOYS"))

        val source = SparqlObservedSchemaSource(sparql)
        val whole = source.observe()
        // embabel's base label is observed too, as it is as a Neo4j label.
        assertEquals(setOf("Person", "Company", com.embabel.agent.rag.model.NamedEntityData.ENTITY_LABEL), whole.entityTypeNames)
        assertEquals(setOf("WORKS_AT", "EMPLOYS"), whole.relationshipTypeNames)
        assertEquals(setOf("Person", "Company"), whole.mentionTypeNames)

        val scoped = source.observe(ctx)
        assertEquals(ObservedSchema.EntityTypeBasis.MENTION_TYPES, scoped.entityTypeBasis)
        assertEquals(setOf("Person", "Company"), scoped.entityTypeNames)
        assertEquals(setOf("WORKS_AT"), scoped.relationshipTypeNames, "only edges projected from this context's propositions")
    }

    @Test
    fun `a whole persist unit on one managed dataset is all or nothing`() {
        val dataset = TDB2Factory.createDataset()
        val tx = SparqlTransactionManager(dataset)
        val connector = tx.connector()
        val repo = SparqlPropositionRepository(connector)
        val runs = SparqlExtractionRunStore(connector)
        val links = SparqlPropositionRunLinkStore(connector)
        val stored = SparqlNamedEntityDataRepository(connector, dictionary)
        val failing = FailingRelationships(stored)
        val ctx = ContextId("unit")
        val run = ExtractionRun(contextId = ctx, lineage = ExtractionRunLineage.root(ExtractionRunRef("run-1")), status = ExtractionRunStatus.RUNNING, startedAt = Instant.now())
        runs.save(run)
        val claim = Proposition(
            contextId = ctx, text = "The team ships on Friday", confidence = 0.9, grounding = listOf("chunk-1"),
            mentions = listOf(EntityMention("the team", "Team", "team", MentionRole.SUBJECT)),
            provenanceEntries = listOf(ProvenanceEntry(UriLocator("https://example.com/unit"), chunkId = "chunk-1")),
        )
        val unit = PersistUnit.of(listOf(claim), listOf(entity("team", "The team", "Team")), emptyList()).withRun(run.key())
        val kept = AtomicReference<PersistOutcome>()

        assertThrows<IllegalStateException> {
            TransactionTemplate(tx).executeWithoutResult {
                val outcome = PersistUnitWriter.sequential(repo, failing, links).write(unit)
                kept.set(outcome)
                outcome.persistedOrThrow()
            }
        }
        val failed = assertInstanceOf(PersistOutcome.Failed::class.java, kept.get())
        assertEquals(PersistStep.STRUCTURAL_RELATIONSHIPS, failed.step)
        assertEquals(setOf(PersistStep.ENTITIES, PersistStep.PROPOSITIONS, PersistStep.RUN_LINKS, PersistStep.STRUCTURAL_RELATIONSHIPS), failed.leftInStore)
        assertEquals(0, repo.count(), "the claim was rolled back")
        assertNull(stored.findById("team"), "the entity was rolled back")
        assertTrue(links.propositionsOf(run.key(), 10).isEmpty(), "the run link was rolled back")

        // The same unit with working relationships commits every step.
        TransactionTemplate(tx).executeWithoutResult { PersistUnitWriter.sequential(repo, stored, links).write(unit).persistedOrThrow() }
        assertEquals(1, repo.count())
        assertEquals("The team", stored.findById("team")?.name)
        assertEquals(listOf(claim.id), links.propositionsOf(run.key(), 10))
    }

    /** Delegates to a real repository but fails every relationship write. */
    private class FailingRelationships(private val delegate: SparqlNamedEntityDataRepository) : NamedEntityDataRepository by delegate {
        override fun createRelationship(a: RetrievableIdentifier, b: RetrievableIdentifier, relationship: RelationshipData) =
            throw IllegalStateException("relationships are down")

        override fun mergeRelationship(a: RetrievableIdentifier, b: RetrievableIdentifier, relationship: RelationshipData) =
            throw IllegalStateException("relationships are down")
    }
}
