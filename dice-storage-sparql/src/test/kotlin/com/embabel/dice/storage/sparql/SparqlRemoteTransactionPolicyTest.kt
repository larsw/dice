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
import com.embabel.dice.proposition.Proposition
import org.apache.jena.query.DatasetFactory
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.transaction.IllegalTransactionStateException
import org.springframework.transaction.InvalidIsolationLevelException
import org.springframework.transaction.InvalidTimeoutException
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate

/**
 * Remote Fuseki cannot roll back across requests, so a write inside a caller's transaction is refused
 * unless the deployment opts in to per-request atomicity. Settings Jena cannot honour are refused too.
 */
class SparqlRemoteTransactionPolicyTest {

    /** Any Spring transaction will do; this one happens to be over an unrelated in-memory dataset. */
    private val someTransaction = TransactionTemplate(SparqlTransactionManager(DatasetFactory.createTxnMem()))
    private val prop = Proposition(contextId = ContextId("remote-tx"), text = "a fact", mentions = emptyList(), confidence = 0.9)

    @BeforeEach
    fun reset() = FusekiTestServer.reset()

    @Test
    fun `a remote write inside a transaction is refused by default, and reads are not`() {
        val repo = SparqlPropositionRepository(SparqlConnector.fuseki(FusekiTestServer.url()))
        assertThrows<IllegalTransactionStateException> { someTransaction.executeWithoutResult { repo.save(prop) } }
        someTransaction.executeWithoutResult { assertEquals(0, repo.count()) }
        repo.save(prop)
        assertEquals(1, repo.count(), "outside a transaction the write goes through")
    }

    @Test
    fun `opting in accepts per-request atomicity`() {
        val repo = SparqlPropositionRepository(SparqlConnector.fuseki(FusekiTestServer.url(), allowWritesInTransactions = true))
        assertThrows<IllegalStateException> {
            someTransaction.executeWithoutResult {
                repo.save(prop)
                error("the unit fails after the write")
            }
        }
        assertEquals(1, repo.count(), "the write was not rolled back: that is what opting in accepts")
    }

    @Test
    fun `isolation levels and timeouts Jena cannot honour are refused`() {
        val tx = SparqlTransactionManager(DatasetFactory.createTxnMem())
        assertThrows<InvalidIsolationLevelException> {
            TransactionTemplate(tx).apply { isolationLevel = TransactionDefinition.ISOLATION_READ_COMMITTED }.executeWithoutResult { }
        }
        assertThrows<InvalidTimeoutException> {
            TransactionTemplate(tx).apply { timeout = 5 }.executeWithoutResult { }
        }
        TransactionTemplate(tx).apply { isolationLevel = TransactionDefinition.ISOLATION_SERIALIZABLE }.executeWithoutResult { }
    }
}
