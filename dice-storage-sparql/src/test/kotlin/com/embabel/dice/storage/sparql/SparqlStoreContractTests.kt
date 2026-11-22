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

import com.embabel.dice.conformance.AbstractChunkHistoryStoreContractTest
import com.embabel.dice.incremental.ChunkHistoryStore
import com.embabel.dice.conformance.AbstractMetamodelVersionStoreContractTest
import com.embabel.dice.metamodel.SweptBaselineStore
import com.embabel.dice.conformance.AbstractCollectorTraceStoreContractTest
import com.embabel.dice.spi.CollectorTraceStore
import com.embabel.dice.conformance.AbstractAuditLogContractTest
import com.embabel.dice.audit.AbstractAuditLog
import com.embabel.dice.conformance.AbstractPropositionRunLinkStoreContractTest
import com.embabel.dice.proposition.extraction.PropositionRunLinkStore
import com.embabel.dice.conformance.AbstractExtractionRunStoreContractTest
import com.embabel.dice.common.DiceEventListener
import com.embabel.dice.proposition.extraction.ExtractionRunStore
import com.embabel.dice.conformance.AbstractDriftReportStoreContractTest
import com.embabel.dice.metamodel.DriftReportStore
import com.embabel.dice.conformance.AbstractCollectorRecordStoreContractTest
import com.embabel.dice.projection.lineage.CollectorRecordStore
import com.embabel.dice.conformance.AbstractProjectionRecordStoreContractTest
import com.embabel.dice.projection.lineage.ProjectionRecordStore
import org.junit.jupiter.api.BeforeEach

/*
 * The secondary stores against their conformance suites, on Fuseki/TDB2 over HTTP.
 */

class SparqlChunkHistoryStoreContractTest : AbstractChunkHistoryStoreContractTest() {
    private val store = SparqlChunkHistoryStore(FusekiTestServer.connector())

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    override fun store(): ChunkHistoryStore = store
}

class SparqlProjectionRecordStoreContractTest : AbstractProjectionRecordStoreContractTest() {
    private val store = SparqlProjectionRecordStore(FusekiTestServer.connector())

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    override fun store(): ProjectionRecordStore = store
}

class SparqlCollectorRecordStoreContractTest : AbstractCollectorRecordStoreContractTest() {
    private val store = SparqlCollectorRecordStore(FusekiTestServer.connector())

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    override fun store(): CollectorRecordStore = store
}

class SparqlDriftReportStoreContractTest : AbstractDriftReportStoreContractTest() {
    private val store = SparqlDriftReportStore(FusekiTestServer.connector())

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    override fun store(): DriftReportStore = store
}

class SparqlExtractionRunStoreContractTest : AbstractExtractionRunStoreContractTest() {
    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    override fun store(listener: DiceEventListener): ExtractionRunStore = SparqlExtractionRunStore(FusekiTestServer.connector(), listener)
}

class SparqlPropositionRunLinkStoreContractTest : AbstractPropositionRunLinkStoreContractTest() {
    private val connector = FusekiTestServer.connector()
    private val repository = SparqlPropositionRepository(connector)
    private val runs = SparqlExtractionRunStore(connector)
    private val store = SparqlPropositionRunLinkStore(connector)

    @BeforeEach
    fun seed() {
        FusekiTestServer.reset()
        listOf(tenant, neighbour).forEach { context -> fixtureRunIds.forEach { runs.save(run(it, context)) } }
        (fixturePropositionIds + disposablePropositionId).forEach { repository.save(proposition(it, tenant)) }
        neighbourPropositionIds.forEach { repository.save(proposition(it, neighbour)) }
    }

    override fun deleteProposition(id: String) {
        repository.delete(id)
    }

    override fun store(): PropositionRunLinkStore = store

    @org.junit.jupiter.api.Test
    fun `a link to a deleted proposition does not revive when the id is reused`() {
        val key = com.embabel.dice.proposition.extraction.ExtractionRunKey(tenant, com.embabel.dice.proposition.extraction.ExtractionRunRef(fixtureRunIds.first()))
        store.link(key, listOf(disposablePropositionId, fixturePropositionIds.first()))
        deleteProposition(disposablePropositionId)
        repository.save(proposition(disposablePropositionId, tenant))
        org.junit.jupiter.api.Assertions.assertEquals(listOf(fixturePropositionIds.first()), store.propositionsOf(key, 10))
        org.junit.jupiter.api.Assertions.assertTrue(store.runsOf(tenant.value, disposablePropositionId, 10).isEmpty())
    }
}

class SparqlAuditLogContractTest : AbstractAuditLogContractTest() {
    // The suite's instants: cutover 2026-01-02T00:00:00Z, records one nanosecond later.
    private val log = SparqlAuditLog(
        FusekiTestServer.connector(),
        java.time.Clock.fixed(java.time.Instant.parse("2026-01-02T00:00:00Z").plusNanos(1), java.time.ZoneOffset.UTC),
    )

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    override fun log(): AbstractAuditLog = log
}

class SparqlCollectorTraceStoreContractTest : AbstractCollectorTraceStoreContractTest() {
    private val store = SparqlCollectorTraceStore(FusekiTestServer.connector())

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    override fun store(): CollectorTraceStore = store
}

class SparqlMetamodelVersionStoreContractTest : AbstractMetamodelVersionStoreContractTest() {
    private val store = SparqlMetamodelVersionStore(FusekiTestServer.connector())

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    override fun store(): SweptBaselineStore = store
}
