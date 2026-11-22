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

import org.apache.jena.query.Dataset
import org.apache.jena.query.QuerySolution
import org.apache.jena.query.QuerySolutionMap
import org.apache.jena.rdfconnection.RDFConnection
import org.apache.jena.rdfconnection.RDFConnectionFuseki
import org.slf4j.LoggerFactory
import org.springframework.transaction.IllegalTransactionStateException
import org.springframework.transaction.support.TransactionSynchronizationManager

/**
 * Where the SPARQL backend sends its queries and updates.
 *
 * A fresh [RDFConnection] is opened per operation and closed after it, because a connection is not
 * meant to be shared between threads. Over HTTP that is cheap: the underlying `HttpClient` is shared.
 *
 * Every update is sent as ONE SPARQL Update request. Fuseki runs a request in a single write transaction,
 * and TDB2 (like the in-memory transactional dataset) admits one writer at a time, so the operations of
 * one request are atomic and serialised against every other writer, in this JVM or any other.
 */
fun interface SparqlConnector {

    fun connect(): RDFConnection

    fun select(query: String): List<QuerySolution> = connect().use { conn ->
        logger.trace("SPARQL query:\n{}", query)
        val rows = mutableListOf<QuerySolution>()
        // Copy each row while the read transaction is open: an in-process TDB2 dataset resolves result
        // nodes lazily, so a row read after the transaction ends fails with "Not in a transaction".
        conn.querySelect(query) { row ->
            rows.add(QuerySolutionMap().apply { row.varNames().forEachRemaining { v -> row.get(v)?.let { add(v, it) } } })
        }
        rows
    }

    fun ask(query: String): Boolean = connect().use { it.queryAsk(query) }

    fun update(request: String) {
        logger.trace("SPARQL update:\n{}", request)
        connect().use { it.update(request) }
    }

    companion object {
        private val logger = LoggerFactory.getLogger(SparqlConnector::class.java)

        /**
         * A Fuseki dataset service, for example `http://localhost:3030/dice`.
         *
         * Fuseki makes each request atomic, but nothing spans requests, so it cannot honour a caller's
         * transaction: a persist unit would be left half written by a failure, with no rollback. By default
         * a write made while a Spring transaction is active (whatever manager owns it) is therefore refused
         * with [IllegalTransactionStateException]. Pass `allowWritesInTransactions = true` to accept
         * per-request atomicity instead; the first such write logs a warning. Reads are never refused.
         * For all-or-nothing units over HTTP, run Fuseki in the application's JVM over the same dataset and
         * write through [dataset] with a [SparqlTransactionManager].
         */
        @JvmStatic
        @JvmOverloads
        fun fuseki(destination: String, allowWritesInTransactions: Boolean = false): SparqlConnector {
            val builder = RDFConnectionFuseki.create().destination(destination)
            return RemoteConnector(destination, allowWritesInTransactions) { builder.build() }
        }

        /** An in-process dataset (in-memory or TDB2), for embedded use without a server. */
        @JvmStatic
        fun dataset(dataset: Dataset): SparqlConnector = SparqlConnector { RDFConnection.connect(dataset) }
    }
}

/** Refuses writes inside a caller's transaction unless told to accept per-request atomicity. */
private class RemoteConnector(
    private val destination: String,
    private val allowWritesInTransactions: Boolean,
    private val open: () -> RDFConnection,
) : SparqlConnector {

    @Volatile
    private var warned = false

    override fun connect(): RDFConnection = open()

    override fun update(request: String) {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            if (!allowWritesInTransactions) {
                throw IllegalTransactionStateException(
                    "A write to remote Fuseki ($destination) was made inside a transaction, which Fuseki cannot " +
                        "roll back across requests. Write outside the transaction, use an embedded dataset with " +
                        "SparqlTransactionManager, or opt in to per-request atomicity.",
                )
            }
            if (!warned) {
                warned = true
                LoggerFactory.getLogger(SparqlConnector::class.java).warn(
                    "Writes to remote Fuseki ({}) inside a transaction are atomic per request only; a failed unit is not rolled back",
                    destination,
                )
            }
        }
        super.update(request)
    }
}
