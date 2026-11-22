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
package com.embabel.dice.storage.sparql.autoconfigure

import com.embabel.agent.core.DataDictionary
import com.embabel.agent.rag.service.NamedEntityDataRepository
import com.embabel.common.ai.model.EmbeddingService
import com.embabel.dice.common.DiceEventListener
import com.embabel.dice.incremental.ChunkHistoryStore
import com.embabel.dice.metamodel.DriftReportStore
import com.embabel.dice.metamodel.MetamodelVersionStore
import com.embabel.dice.metamodel.ObservedSchemaSource
import com.embabel.dice.metamodel.SweptBaselineStore
import com.embabel.dice.projection.graph.GraphRelationshipPersister
import com.embabel.dice.projection.lineage.CollectorRecordStore
import com.embabel.dice.projection.lineage.ProjectionRecordStore
import com.embabel.dice.proposition.DecayManager
import com.embabel.dice.proposition.PropositionRepository
import com.embabel.dice.proposition.extraction.ExtractionRunStore
import com.embabel.dice.proposition.extraction.PropositionRunLinkStore
import com.embabel.dice.spi.CollectorTraceStore
import com.embabel.dice.storage.sparql.SparqlChunkHistoryStore
import com.embabel.dice.storage.sparql.SparqlCollectorRecordStore
import com.embabel.dice.storage.sparql.SparqlCollectorTraceStore
import com.embabel.dice.storage.sparql.JenaVectorQueryIndex
import com.embabel.dice.storage.sparql.LuceneVectorIndex
import com.embabel.dice.storage.sparql.PropositionVectorIndex
import com.embabel.dice.storage.sparql.SparqlConnector
import com.embabel.dice.storage.sparql.SparqlDecayManager
import com.embabel.dice.storage.sparql.SparqlDriftReportStore
import com.embabel.dice.storage.sparql.SparqlExtractionRunStore
import com.embabel.dice.storage.sparql.SparqlGraphRelationshipPersister
import com.embabel.dice.storage.sparql.SparqlMetamodelVersionStore
import com.embabel.dice.storage.sparql.SparqlNamedEntityDataRepository
import com.embabel.dice.storage.sparql.SparqlObservedSchemaSource
import com.embabel.dice.storage.sparql.SparqlProjectionRecordStore
import com.embabel.dice.storage.sparql.SparqlPropositionRepository
import com.embabel.dice.storage.sparql.SparqlPropositionRunLinkStore
import com.embabel.dice.storage.sparql.SparqlTransactionManager
import com.embabel.dice.storage.sparql.SparqlVocabulary
import org.apache.jena.query.Dataset
import org.apache.jena.query.DatasetFactory
import org.apache.jena.tdb2.TDB2Factory
import org.jetbrains.annotations.ApiStatus
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.transaction.PlatformTransactionManager
import java.nio.file.Path

/**
 * Settings of the SPARQL backend, under `embabel.dice.store.sparql`.
 *
 * One of [url], [assembler] and [location] chooses where the data lives: [url] is a Fuseki dataset service
 * over HTTP; [assembler] is a Jena assembler file describing an embedded dataset (for example a jena-vector
 * `vec:VectorDataset` over TDB2); [location] is a TDB2 directory opened in process. With none, an in-memory
 * TDB2 dataset is used, which does not survive a restart.
 */
@ApiStatus.Experimental
@ConfigurationProperties("embabel.dice.store.sparql")
data class SparqlStoreProperties(
    /** Switches the SPARQL backend on. */
    val enabled: Boolean = false,
    /** A Fuseki dataset service, for example `http://localhost:3030/dice`. */
    val url: String? = null,
    /** A TDB2 directory, opened in process with full transactions. */
    val location: String? = null,
    /**
     * A Jena assembler file describing the embedded dataset, used instead of [location]. Its assemblers must be
     * on the classpath: jena-vector and its Qdrant backend for a `vec:VectorDataset`, for example.
     */
    val assembler: String? = null,
    /** The IRI of the dataset to build from [assembler]; needed only when the file describes several top-level resources. */
    val assemblerDataset: String? = null,
    /** Remote only: accept per-request atomicity for writes made inside a Spring transaction. */
    val allowWritesInTransactions: Boolean = false,
    /** Evaluate effective confidence in SPARQL; turn off for a store without the XPath functions. */
    val decayInQuery: Boolean = true,
    /** The named graph of the projected entity graph. */
    val kgGraph: String = "urn:dice:kg",
    /**
     * `lucene` for a Lucene HNSW index beside the store (needs lucene-core); `jena-vector` for the store's own
     * index, when the dataset is a jena-vector `vec:VectorDataset` (remote, or embedded through [assembler]);
     * `none` scans exactly.
     */
    val vectorIndex: String = "none",
    /** Directory of the Lucene index; in memory (rebuilt from the store at start) when unset. */
    val vectorIndexLocation: String? = null,
    /** Embedded TDB2 on disk: how often to compact it (TDB2 grows with every write until compacted). Off when unset. */
    val compactInterval: java.time.Duration? = null,
)

/**
 * Wires every DICE store to the SPARQL backend when `embabel.dice.store.sparql.enabled=true`.
 *
 * It runs before DICE's own storage auto-configuration, whose stores all back off when a bean of their
 * interface exists, so the SPARQL stores replace the in-memory ones without touching that configuration.
 * Every bean here backs off the same way, so an application can still replace any single one. For an
 * embedded dataset it also registers a [SparqlTransactionManager], unless the application has a
 * transaction manager of its own, so a `@Transactional` persist unit is all or nothing.
 */
@ApiStatus.Experimental
@AutoConfiguration(
    beforeName = [
        "com.embabel.dice.storage.autoconfigure.DiceStorageAutoConfiguration",
        "com.embabel.dice.storage.autoconfigure.CollectorAutoConfiguration",
        "com.embabel.dice.storage.autoconfigure.MetamodelAutoConfiguration",
    ],
)
@ConditionalOnProperty(prefix = "embabel.dice.store.sparql", name = ["enabled"], havingValue = "true")
@EnableConfigurationProperties(SparqlStoreProperties::class)
class SparqlStorageAutoConfiguration {

    private val logger = LoggerFactory.getLogger(SparqlStorageAutoConfiguration::class.java)

    @Bean
    @ConditionalOnMissingBean(Dataset::class)
    @ConditionalOnExpression("'\${embabel.dice.store.sparql.url:}'.isBlank()")
    fun sparqlDataset(properties: SparqlStoreProperties): Dataset {
        properties.assembler?.takeIf { it.isNotBlank() }?.let { file ->
            logger.info("DICE SPARQL backend: dataset assembled from {}", file)
            return assembleDataset(file, properties.assemblerDataset?.takeIf { it.isNotBlank() })
        }
        val location = properties.location?.takeIf { it.isNotBlank() }
        logger.info("DICE SPARQL backend: {}", location?.let { "TDB2 at $it" } ?: "in-memory TDB2 (not durable)")
        return if (location != null) TDB2Factory.connectDataset(location) else TDB2Factory.createDataset()
    }

    /** Compacts an embedded TDB2 directory on a schedule, when `compact-interval` is set. */
    @Bean(destroyMethod = "shutdownNow")
    @ConditionalOnBean(Dataset::class)
    @ConditionalOnProperty(prefix = "embabel.dice.store.sparql", name = ["compact-interval"])
    fun sparqlCompaction(dataset: Dataset, properties: SparqlStoreProperties): java.util.concurrent.ScheduledExecutorService {
        val interval = requireNotNull(properties.compactInterval)
        val scheduler = java.util.concurrent.Executors.newSingleThreadScheduledExecutor { r -> Thread(r, "dice-tdb2-compaction").apply { isDaemon = true } }
        if (com.embabel.dice.storage.sparql.Tdb2Maintenance.isCompactable(dataset)) {
            scheduler.scheduleWithFixedDelay(
                {
                    runCatching { com.embabel.dice.storage.sparql.Tdb2Maintenance.compact(dataset) }
                        .onFailure { logger.warn("TDB2 compaction failed", it) }
                },
                interval.toMillis(), interval.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS,
            )
        } else {
            logger.warn("compact-interval is set but the dataset is not a TDB2 directory; nothing to compact")
        }
        return scheduler
    }

    @Bean
    @ConditionalOnBean(Dataset::class)
    @ConditionalOnMissingBean(PlatformTransactionManager::class)
    fun sparqlTransactionManager(dataset: Dataset): SparqlTransactionManager = SparqlTransactionManager(dataset)

    @Bean
    @ConditionalOnMissingBean(SparqlConnector::class)
    fun sparqlConnector(
        properties: SparqlStoreProperties,
        dataset: ObjectProvider<Dataset>,
        transactions: ObjectProvider<SparqlTransactionManager>,
    ): SparqlConnector {
        val url = properties.url?.takeIf { it.isNotBlank() }
        val connector = if (url != null) {
            logger.info("DICE SPARQL backend: Fuseki at {}", url)
            SparqlConnector.fuseki(url, properties.allowWritesInTransactions)
        } else {
            val ds = dataset.getObject()
            (transactions.ifAvailable ?: SparqlTransactionManager(ds)).connector()
        }
        SparqlVocabulary.check(connector)
        return connector
    }

    /** The store's own jena-vector index, checked at start: the store must answer `vec:query` with the embedding dimension. */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(PropositionVectorIndex::class)
    @ConditionalOnProperty(prefix = "embabel.dice.store.sparql", name = ["vector-index"], havingValue = "jena-vector")
    fun sparqlJenaVectorIndex(connector: SparqlConnector, embeddingService: ObjectProvider<EmbeddingService>): PropositionVectorIndex =
        JenaVectorQueryIndex(connector, embeddingService.ifAvailable?.dimensions).also { index ->
            val settings = index.verify()
            logger.info("DICE SPARQL vector index: the store's jena-vector index ({} dimensions, {})", settings.dimension, settings.metric)
        }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(PropositionVectorIndex::class)
    @ConditionalOnProperty(prefix = "embabel.dice.store.sparql", name = ["vector-index"], havingValue = "lucene")
    fun sparqlVectorIndex(properties: SparqlStoreProperties): PropositionVectorIndex =
        properties.vectorIndexLocation?.takeIf { it.isNotBlank() }?.let { LuceneVectorIndex.inDirectory(Path.of(it)) }
            ?: LuceneVectorIndex.inMemory()

    @Bean
    @ConditionalOnMissingBean(PropositionRepository::class)
    fun sparqlPropositionRepository(
        connector: SparqlConnector,
        properties: SparqlStoreProperties,
        embeddingService: ObjectProvider<EmbeddingService>,
        vectorIndex: ObjectProvider<PropositionVectorIndex>,
    ): PropositionRepository {
        val index = vectorIndex.ifAvailable
        val repository = SparqlPropositionRepository(connector, embeddingService.ifAvailable, properties.decayInQuery, index)
        // An index that does not match the store (new, in memory, or behind) is refilled from it. An index the
        // store maintains is the store's to rebuild.
        if (index != null && !index.maintainedByStore) logger.info("DICE SPARQL vector index rebuilt with {} entries", repository.rebuildVectorIndex())
        return repository
    }

    @Bean
    @ConditionalOnMissingBean(DecayManager::class)
    fun sparqlDecayManager(repository: PropositionRepository, connector: SparqlConnector): DecayManager =
        SparqlDecayManager(repository, connector)

    @Bean
    @ConditionalOnMissingBean(ChunkHistoryStore::class)
    fun sparqlChunkHistoryStore(connector: SparqlConnector): ChunkHistoryStore = SparqlChunkHistoryStore(connector)

    @Bean
    @ConditionalOnMissingBean(ProjectionRecordStore::class)
    fun sparqlProjectionRecordStore(connector: SparqlConnector): ProjectionRecordStore = SparqlProjectionRecordStore(connector)

    @Bean
    @ConditionalOnMissingBean(CollectorRecordStore::class)
    fun sparqlCollectorRecordStore(connector: SparqlConnector): CollectorRecordStore = SparqlCollectorRecordStore(connector)

    @Bean
    @ConditionalOnMissingBean(CollectorTraceStore::class)
    fun sparqlCollectorTraceStore(connector: SparqlConnector): SparqlCollectorTraceStore = SparqlCollectorTraceStore(connector)

    @Bean
    @ConditionalOnMissingBean(MetamodelVersionStore::class)
    fun sparqlMetamodelVersionStore(connector: SparqlConnector): SweptBaselineStore = SparqlMetamodelVersionStore(connector)

    @Bean
    @ConditionalOnMissingBean(DriftReportStore::class)
    fun sparqlDriftReportStore(connector: SparqlConnector): DriftReportStore = SparqlDriftReportStore(connector)

    @Bean
    @ConditionalOnMissingBean(ObservedSchemaSource::class)
    fun sparqlObservedSchemaSource(connector: SparqlConnector, properties: SparqlStoreProperties): ObservedSchemaSource =
        SparqlObservedSchemaSource(connector, properties.kgGraph)

    @Bean
    @ConditionalOnMissingBean(ExtractionRunStore::class)
    fun sparqlExtractionRunStore(connector: SparqlConnector, listener: ObjectProvider<DiceEventListener>): ExtractionRunStore =
        SparqlExtractionRunStore(connector, listener.getIfAvailable { DiceEventListener.DEV_NULL })

    @Bean
    @ConditionalOnMissingBean(PropositionRunLinkStore::class)
    fun sparqlPropositionRunLinkStore(connector: SparqlConnector): PropositionRunLinkStore = SparqlPropositionRunLinkStore(connector)

    @Bean
    @ConditionalOnMissingBean(GraphRelationshipPersister::class)
    fun sparqlGraphRelationshipPersister(connector: SparqlConnector, properties: SparqlStoreProperties): GraphRelationshipPersister =
        SparqlGraphRelationshipPersister(connector, properties.kgGraph)

    @Bean
    @ConditionalOnBean(DataDictionary::class)
    @ConditionalOnMissingBean(NamedEntityDataRepository::class)
    fun sparqlNamedEntityDataRepository(
        connector: SparqlConnector,
        dictionary: DataDictionary,
        properties: SparqlStoreProperties,
        embeddingService: ObjectProvider<EmbeddingService>,
    ): NamedEntityDataRepository =
        SparqlNamedEntityDataRepository(connector, dictionary, embeddingService.ifAvailable, kgGraph = properties.kgGraph)

    /**
     * The dataset [resource] describes in the assembler [file]; without [resource], the one top-level resource
     * (described, never referred to). A jena-vector file describes the vector dataset, the TDB2 dataset and the
     * index; only the vector dataset is top level.
     */
    private fun assembleDataset(file: String, resource: String?): Dataset {
        if (resource != null) return DatasetFactory.assemble(file, resource)
        val model = org.apache.jena.riot.RDFDataMgr.loadModel(file)
        val referenced = model.listObjects().toList().filter { it.isResource }.toSet()
        val roots = model.listSubjects().toList().filter { it !in referenced && it.hasProperty(org.apache.jena.vocabulary.RDF.type) }
        val root = roots.singleOrNull() ?: throw IllegalStateException(
            "The assembler file $file describes ${roots.size} top-level resources ${roots.map { it.toString() }}; " +
                "name the dataset with embabel.dice.store.sparql.assembler-dataset",
        )
        return DatasetFactory.assemble(root)
    }
}
