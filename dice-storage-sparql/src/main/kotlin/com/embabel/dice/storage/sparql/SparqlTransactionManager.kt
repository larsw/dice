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
import org.apache.jena.query.TxnType
import org.apache.jena.rdfconnection.RDFConnection
import org.jetbrains.annotations.ApiStatus
import org.springframework.transaction.IllegalTransactionStateException
import org.springframework.transaction.InvalidIsolationLevelException
import org.springframework.transaction.InvalidTimeoutException
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.UnexpectedRollbackException
import org.springframework.transaction.support.AbstractPlatformTransactionManager
import org.springframework.transaction.support.DefaultTransactionStatus
import org.springframework.transaction.support.SmartTransactionObject
import org.springframework.transaction.support.TransactionSynchronizationManager

/**
 * A Spring transaction manager over an in-process Jena [Dataset] (TDB2 or the transactional in-memory
 * dataset), so a caller's `@Transactional` spans many repository and store calls and commits or rolls
 * back as one: the guarantee the Neo4j backend gives through Drivine.
 *
 * It begins a Jena transaction on the calling thread (`READ` for a read-only Spring transaction,
 * otherwise `WRITE`). Repository calls made through [connector] on that thread join it, because a local
 * `RDFConnection` runs each operation with Jena's `Txn`, which joins a transaction already active on the
 * thread instead of starting one.
 *
 * Two Jena behaviours shape the rest:
 * - When an operation that joined the transaction throws, Jena's `Txn` aborts and ends the whole
 *   transaction, not just the operation. Later operations on the thread would then run in transactions of
 *   their own and commit on their own, outside the caller's. [connector] refuses them instead, and
 *   commit reports the rollback.
 * - A thread holds at most one transaction per dataset and Jena cannot set one aside, so suspension
 *   (`REQUIRES_NEW`, `NOT_SUPPORTED`) is refused.
 *
 * TDB2 admits one writer at a time, so a write transaction holds every other writer back until it ends.
 * Keep transactions short. Isolation levels are not configurable: Jena transactions are serializable.
 *
 * Every store taking part in a unit must use [connector]: a raw `RDFConnection` to the same dataset would
 * bypass the guard against writing after an abort.
 *
 * Remote Fuseki has no transaction that spans requests; this manager applies only to embedded datasets.
 * See [SparqlConnector.fuseki] for what a caller's transaction means there.
 */
@ApiStatus.Experimental
class SparqlTransactionManager(private val dataset: Dataset) : AbstractPlatformTransactionManager() {

    init {
        require(dataset.supportsTransactions()) { "The dataset does not support transactions" }
        // A participating call that failed already aborted the Jena transaction; let commit say so.
        isFailEarlyOnGlobalRollbackOnly = true
    }

    /**
     * The connector the repositories and stores should use, so their calls join this manager's
     * transactions. Outside a Spring transaction each call runs in a transaction of its own.
     */
    fun connector(): SparqlConnector = SparqlConnector {
        val holder = TransactionSynchronizationManager.getResource(dataset) as? TxnHolder
        if (holder != null && !dataset.isInTransaction) {
            holder.aborted = true
            throw IllegalTransactionStateException(
                "The transaction on this thread was aborted by an earlier failure; no further work can join it",
            )
        }
        RDFConnection.connect(dataset)
    }

    private class TxnHolder(val readOnly: Boolean) {
        var aborted = false
    }

    private class TxnObject(var holder: TxnHolder?) : SmartTransactionObject {
        override fun isRollbackOnly(): Boolean = holder?.aborted == true
        override fun flush() = Unit
    }

    override fun doGetTransaction(): Any =
        TxnObject(TransactionSynchronizationManager.getResource(dataset) as? TxnHolder)

    override fun isExistingTransaction(transaction: Any): Boolean = (transaction as TxnObject).holder != null

    override fun doBegin(transaction: Any, definition: TransactionDefinition) {
        // Jena transactions are serializable and have no timeout: refuse settings that would not take effect.
        if (definition.isolationLevel != TransactionDefinition.ISOLATION_DEFAULT &&
            definition.isolationLevel != TransactionDefinition.ISOLATION_SERIALIZABLE
        ) {
            throw InvalidIsolationLevelException("Jena transactions are serializable; isolation ${definition.isolationLevel} is not supported")
        }
        if (definition.timeout != TransactionDefinition.TIMEOUT_DEFAULT) {
            throw InvalidTimeoutException("Jena transactions have no timeout", definition.timeout)
        }
        if (dataset.isInTransaction) {
            throw IllegalTransactionStateException(
                "This thread already has a Jena transaction on the dataset that Spring does not manage",
            )
        }
        val holder = TxnHolder(definition.isReadOnly)
        dataset.begin(if (definition.isReadOnly) TxnType.READ else TxnType.WRITE)
        TransactionSynchronizationManager.bindResource(dataset, holder)
        (transaction as TxnObject).holder = holder
    }

    override fun doCommit(status: DefaultTransactionStatus) {
        val holder = (status.transaction as TxnObject).holder!!
        if (!dataset.isInTransaction) {
            throw UnexpectedRollbackException("The Jena transaction was aborted by a failure inside it")
        }
        if (holder.readOnly) dataset.end() else dataset.commit()
    }

    override fun doRollback(status: DefaultTransactionStatus) {
        if (dataset.isInTransaction) dataset.abort()
    }

    override fun doSetRollbackOnly(status: DefaultTransactionStatus) {
        (status.transaction as TxnObject).holder?.aborted = true
    }

    override fun doCleanupAfterCompletion(transaction: Any) {
        try {
            // A transaction still open here did not complete normally: abort before ending it.
            if (dataset.isInTransaction) {
                try {
                    dataset.abort()
                } finally {
                    dataset.end()
                }
            }
        } finally {
            TransactionSynchronizationManager.unbindResourceIfPossible(dataset)
            (transaction as TxnObject).holder = null
        }
    }
}
