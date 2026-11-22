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
import com.embabel.dice.incremental.ChunkHistoryStore
import com.embabel.dice.metamodel.DriftReportStore
import com.embabel.dice.metamodel.MetamodelVersionStore
import com.embabel.dice.metamodel.ObservedSchemaSource
import com.embabel.dice.projection.graph.GraphRelationshipPersister
import com.embabel.dice.projection.lineage.CollectorRecordStore
import com.embabel.dice.projection.lineage.ProjectionRecordStore
import com.embabel.dice.proposition.DecayManager
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.PropositionRepository
import com.embabel.dice.proposition.extraction.ExtractionRunStore
import com.embabel.dice.proposition.extraction.PropositionRunLinkStore
import com.embabel.dice.spi.CollectorTraceStore
import com.embabel.dice.storage.autoconfigure.CollectorAutoConfiguration
import com.embabel.dice.storage.autoconfigure.DiceStorageAutoConfiguration
import com.embabel.dice.storage.autoconfigure.MetamodelAutoConfiguration
import com.embabel.dice.storage.sparql.autoconfigure.SparqlStorageAutoConfiguration
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.io.TempDir
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import java.nio.file.Path

/** With the switch on, every DICE store is the SPARQL one, even with DICE's own auto-configuration present. */
class SparqlStorageAutoConfigurationTest {

    private val runner = ApplicationContextRunner().withConfiguration(
        AutoConfigurations.of(
            SparqlStorageAutoConfiguration::class.java,
            DiceStorageAutoConfiguration::class.java,
            CollectorAutoConfiguration::class.java,
            MetamodelAutoConfiguration::class.java,
        ),
    )

    private val stores = mapOf(
        PropositionRepository::class.java to SparqlPropositionRepository::class.java,
        DecayManager::class.java to SparqlDecayManager::class.java,
        ChunkHistoryStore::class.java to SparqlChunkHistoryStore::class.java,
        ProjectionRecordStore::class.java to SparqlProjectionRecordStore::class.java,
        CollectorRecordStore::class.java to SparqlCollectorRecordStore::class.java,
        CollectorTraceStore::class.java to SparqlCollectorTraceStore::class.java,
        MetamodelVersionStore::class.java to SparqlMetamodelVersionStore::class.java,
        DriftReportStore::class.java to SparqlDriftReportStore::class.java,
        ObservedSchemaSource::class.java to SparqlObservedSchemaSource::class.java,
        ExtractionRunStore::class.java to SparqlExtractionRunStore::class.java,
        PropositionRunLinkStore::class.java to SparqlPropositionRunLinkStore::class.java,
        GraphRelationshipPersister::class.java to SparqlGraphRelationshipPersister::class.java,
    )

    @Test
    fun `an embedded TDB2 directory backs every store, with a transaction manager`(@TempDir dir: Path) {
        runner.withPropertyValues("embabel.dice.store.sparql.enabled=true", "embabel.dice.store.sparql.location=$dir").run { context ->
            assertThat(context).hasNotFailed()
            stores.forEach { (contract, implementation) -> assertThat(context.getBean(contract)).isInstanceOf(implementation) }
            assertThat(context.getBean(PlatformTransactionManager::class.java)).isInstanceOf(SparqlTransactionManager::class.java)

            val repo = context.getBean(PropositionRepository::class.java)
            assertThrows<IllegalStateException> {
                TransactionTemplate(context.getBean(PlatformTransactionManager::class.java)).executeWithoutResult {
                    repo.save(Proposition(contextId = ContextId("boot"), text = "rolled back", mentions = emptyList(), confidence = 0.9))
                    error("fail the unit")
                }
            }
            repo.save(Proposition(contextId = ContextId("boot"), text = "kept", mentions = emptyList(), confidence = 0.9))
            assertThat(repo.findAll().map { it.text }).containsExactly("kept")
        }
    }

    @Test
    fun `a Fuseki URL backs every store, with no transaction manager of ours`() {
        runner.withPropertyValues("embabel.dice.store.sparql.enabled=true", "embabel.dice.store.sparql.url=${FusekiTestServer.url("mem")}").run { context ->
            assertThat(context).hasNotFailed()
            stores.forEach { (contract, implementation) -> assertThat(context.getBean(contract)).isInstanceOf(implementation) }
            assertThat(context).doesNotHaveBean(SparqlTransactionManager::class.java)
        }
    }

    @Test
    fun `a Lucene vector index is wired when asked for`() {
        runner.withPropertyValues("embabel.dice.store.sparql.enabled=true", "embabel.dice.store.sparql.vector-index=lucene").run { context ->
            assertThat(context).hasNotFailed()
            assertThat(context.getBean(PropositionVectorIndex::class.java)).isInstanceOf(LuceneVectorIndex::class.java)
        }
    }

    @Test
    fun `without the switch nothing of the SPARQL backend is wired`() {
        runner.run { context ->
            assertThat(context).doesNotHaveBean(SparqlConnector::class.java)
            assertThat(context).doesNotHaveBean(SparqlPropositionRepository::class.java)
            assertThat(context).doesNotHaveBean(SparqlTransactionManager::class.java)
        }
    }

    @Test
    fun `a dataset stamped with another layout version refuses to start`() {
        val connector = SparqlConnector.dataset(org.apache.jena.query.DatasetFactory.createTxnMem())
        connector.update(
            "${DiceRdf.PREFIXES}INSERT DATA { GRAPH <${SparqlVocabulary.META_GRAPH}> { <urn:dice:meta:dataset> dice:vocabularyVersion 99 } }",
        )
        assertThrows<IllegalStateException> { SparqlVocabulary.check(connector) }
        SparqlVocabulary.check(SparqlConnector.dataset(org.apache.jena.query.DatasetFactory.createTxnMem()))
    }

    @Test
    fun `a layout version 1 dataset is upgraded in place, embeddings retyped`() {
        val dataset = org.apache.jena.query.DatasetFactory.createTxnMem()
        val connector = SparqlConnector.dataset(dataset)
        val lexical = "AACAPwAAAAA=" // [1.0, 0.0]
        connector.update(
            "${DiceRdf.PREFIXES}INSERT DATA { GRAPH <${SparqlVocabulary.META_GRAPH}> { <urn:dice:meta:dataset> dice:vocabularyVersion 1 } " +
                "GRAPH <urn:dice:context:c> { <urn:dice:proposition:p> dice:embedding \"$lexical\"^^dice:float32Vector } }",
        )
        SparqlVocabulary.check(connector)
        val row = connector.select(
            "${DiceRdf.PREFIXES}SELECT ?v ?e WHERE { GRAPH <${SparqlVocabulary.META_GRAPH}> { ?m dice:vocabularyVersion ?v } " +
                "GRAPH ?g { ?p dice:embedding ?e } }",
        ).single()
        assertThat(row.getLiteral("v").int).isEqualTo(2)
        assertThat(row.getLiteral("e").datatypeURI).isEqualTo("http://jena.apache.org/vector#float32")
        assertThat(row.getLiteral("e").lexicalForm).isEqualTo(lexical)
        SparqlVocabulary.check(connector) // idempotent
    }

    @Test
    fun `the jena-vector index refuses to start on a store without one`() {
        runner.withPropertyValues("embabel.dice.store.sparql.enabled=true", "embabel.dice.store.sparql.vector-index=jena-vector").run { context ->
            assertThat(context).hasFailed()
            assertThat(context.startupFailure).rootCause().hasMessageContaining("no jena-vector index")
        }
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIf("com.embabel.dice.storage.sparql.JenaVectorTestSupport#isAvailable")
    fun `an assembler file builds an embedded jena-vector dataset, and its index is wired`(@TempDir dir: Path) {
        val file = dir.resolve("dice.ttl")
        java.nio.file.Files.writeString(file, JenaVectorTestSupport.description(location = dir.resolve("tdb2").toString()))
        runner.withPropertyValues(
            "embabel.dice.store.sparql.enabled=true",
            "embabel.dice.store.sparql.assembler=$file",
            "embabel.dice.store.sparql.vector-index=jena-vector",
        ).run { context ->
            assertThat(context).hasNotFailed()
            assertThat(context.getBean(PropositionVectorIndex::class.java)).isInstanceOf(JenaVectorQueryIndex::class.java)
            assertThat(context.getBean(PlatformTransactionManager::class.java)).isInstanceOf(SparqlTransactionManager::class.java)
            assertThat(com.embabel.dice.storage.sparql.Tdb2Maintenance.isCompactable(context.getBean(org.apache.jena.query.Dataset::class.java)))
                .describedAs("TDB2 under the vector dataset is found for compaction").isTrue()
        }
    }
}
