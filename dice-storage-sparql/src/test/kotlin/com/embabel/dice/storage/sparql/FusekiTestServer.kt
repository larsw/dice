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

import org.apache.jena.fuseki.main.FusekiServer
import org.apache.jena.query.Dataset
import org.apache.jena.query.DatasetFactory
import org.apache.jena.tdb2.TDB2Factory

/**
 * One embedded Fuseki per test JVM, on a random port, serving two datasets: `/mem` (the transactional
 * in-memory dataset) and `/tdb2` (an in-memory TDB2 dataset, the storage a production Fuseki uses). Tests
 * talk to it over HTTP through [SparqlConnector.fuseki], so they exercise the real SPARQL protocol, with
 * no Docker. With jena-vector on the test classpath it also serves `/vector`, a jena-vector dataset over
 * in-memory TDB2 ([JenaVectorTestSupport]).
 */
object FusekiTestServer {

    val memDataset: Dataset = DatasetFactory.createTxnMem()
    val tdb2Dataset: Dataset = TDB2Factory.createDataset()

    /** A jena-vector dataset, when jena-vector is on the test classpath. */
    val vectorDataset: Dataset? = if (JenaVectorTestSupport.isAvailable()) JenaVectorTestSupport.dataset() else null

    private val server: FusekiServer by lazy {
        FusekiServer.create()
            .port(0)
            .loopback(true)
            .add("/mem", memDataset)
            .add("/tdb2", tdb2Dataset)
            .apply { vectorDataset?.let { add("/vector", it) } }
            .build()
            .start()
            .also { s -> Runtime.getRuntime().addShutdownHook(Thread { s.stop() }) }
    }

    fun url(dataset: String = "tdb2"): String = "http://localhost:${server.httpPort}/$dataset"

    fun connector(dataset: String = "tdb2"): SparqlConnector = SparqlConnector.fuseki(url(dataset))

    /** Empties a dataset between tests (propositions, entity graph, everything). */
    fun reset(dataset: String = "tdb2") = connector(dataset).update("DROP ALL")
}
