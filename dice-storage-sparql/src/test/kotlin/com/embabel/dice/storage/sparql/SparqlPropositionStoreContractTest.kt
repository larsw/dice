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

import com.embabel.dice.conformance.AbstractPropositionStoreContractTest
import com.embabel.dice.proposition.PropositionStore
import org.junit.jupiter.api.BeforeEach

/** The cross-backend store contract, run against Fuseki/TDB2 over HTTP. */
class SparqlPropositionStoreContractTest : AbstractPropositionStoreContractTest() {

    private val repository = SparqlPropositionRepository(FusekiTestServer.connector())

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    override fun store(): PropositionStore = repository
}

/** The same contract against Fuseki's transactional in-memory dataset. */
class SparqlPropositionStoreMemContractTest : AbstractPropositionStoreContractTest() {

    private val repository = SparqlPropositionRepository(FusekiTestServer.connector("mem"))

    @BeforeEach
    fun reset() = FusekiTestServer.reset("mem")

    override fun store(): PropositionStore = repository
}

/** The same contract against an in-process TDB2 dataset, with no server: the embedded deployment. */
class SparqlPropositionStoreEmbeddedTdb2ContractTest : AbstractPropositionStoreContractTest() {

    private val connector = SparqlConnector.dataset(org.apache.jena.tdb2.TDB2Factory.createDataset())
    private val repository = SparqlPropositionRepository(connector)

    @BeforeEach
    fun reset() = connector.update("DROP ALL")

    override fun store(): PropositionStore = repository
}
