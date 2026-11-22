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
import com.embabel.dice.provenance.ProvenanceEntry
import com.embabel.dice.provenance.UriLocator
import org.apache.jena.fuseki.main.FusekiServer
import org.apache.jena.tdb2.TDB2Factory
import org.apache.jena.tdb2.sys.TDBInternal
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

/**
 * The production shape: a disk-backed TDB2 dataset behind Fuseki over HTTP. Everything written survives
 * stopping the server, releasing the database, and serving the same directory from a new server.
 */
class SparqlDiskRestartTest {

    @TempDir
    lateinit var dir: Path

    private fun <T> withServer(block: (SparqlConnector) -> T): T {
        val dataset = TDB2Factory.connectDataset(dir.toString())
        val server = FusekiServer.create().port(0).loopback(true).add("/dice", dataset).build().start()
        try {
            return block(SparqlConnector.fuseki("http://localhost:${server.httpPort}/dice"))
        } finally {
            server.stop()
            TDBInternal.expel(dataset.asDatasetGraph())
        }
    }

    @Test
    fun `propositions, evidence and the entity graph survive a restart`() {
        val p = Proposition(
            contextId = ContextId("durable"),
            text = "Alice works at Acme",
            mentions = listOf(
                EntityMention("Alice", "Person", "alice", MentionRole.SUBJECT),
                EntityMention("Acme", "Company", "acme", MentionRole.OBJECT),
            ),
            confidence = 0.9,
            provenanceEntries = listOf(ProvenanceEntry(locator = UriLocator("https://example.com/hr"), chunkId = "c1")),
        )

        withServer { sparql ->
            SparqlPropositionRepository(sparql).save(p)
            SparqlGraphRelationshipPersister(sparql).persist(
                listOf(ProjectedRelationship("alice", "acme", "WORKS_AT", 0.9, sourcePropositionIds = listOf(p.id))),
            )
        }

        withServer { sparql ->
            val repo = SparqlPropositionRepository(sparql)
            assertEquals(p, repo.findById(p.id))
            assertEquals(listOf("acme"), repo.neighborhood("alice", 1).neighbours.map { it.entityId })
            val edges = sparql.select(
                "${DiceRdf.PREFIXES}SELECT ?r WHERE { GRAPH <${DiceRdf.DEFAULT_KG_GRAPH}> { ?r rdf:reifies ?t } }",
            )
            assertEquals(1, edges.size)
        }
    }

    @Test
    fun `compaction shrinks the directory and keeps every proposition`() {
        val dataset = TDB2Factory.connectDataset(dir.toString())
        try {
            val repo = SparqlPropositionRepository(SparqlConnector.dataset(dataset))
            (1..200).forEach { repo.save(Proposition(contextId = ContextId("compact"), text = "fact $it", mentions = emptyList(), confidence = 0.9)) }
            (1..200).forEach { i -> repo.findAll().first { it.text == "fact $i" }.let { repo.save(it.copy(confidence = 0.5)) } }
            val (before, after) = Tdb2Maintenance.compact(dataset)
            org.junit.jupiter.api.Assertions.assertTrue(after < before, "compaction freed space: $before -> $after")
            assertEquals(200, repo.count())
            assertEquals(setOf(0.5), repo.findAll().map { it.confidence }.toSet())
        } finally {
            TDBInternal.expel(dataset.asDatasetGraph())
        }
    }
}
