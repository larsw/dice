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
import com.embabel.agent.rag.service.RelationshipData
import com.embabel.agent.rag.service.RetrievableIdentifier
import com.embabel.agent.rag.service.support.InMemoryNamedEntityDataRepository
import com.embabel.dice.proposition.EntityMention
import com.embabel.dice.proposition.MentionRole
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.extraction.PersistOutcome
import com.embabel.dice.proposition.extraction.PersistStep
import com.embabel.dice.proposition.extraction.PersistUnit
import com.embabel.dice.proposition.extraction.PersistUnitWriter
import com.embabel.dice.provenance.ProvenanceEntry
import com.embabel.dice.provenance.UriLocator
import org.apache.jena.query.Dataset
import org.apache.jena.query.DatasetFactory
import org.apache.jena.tdb2.TDB2Factory
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.api.assertThrows
import org.springframework.transaction.IllegalTransactionStateException
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.TransactionSuspensionNotSupportedException
import org.springframework.transaction.UnexpectedRollbackException
import org.springframework.transaction.support.TransactionTemplate
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicReference

/**
 * A caller's Spring transaction spans repository calls on an embedded dataset and is all or nothing,
 * on both transactional dataset kinds.
 */
class SparqlTransactionManagerTest {

    companion object {
        @JvmStatic
        fun datasets(): List<Dataset> = listOf(TDB2Factory.createDataset(), DatasetFactory.createTxnMem())
    }

    private class Fixture(dataset: Dataset) {
        val tx = SparqlTransactionManager(dataset)
        val repo = SparqlPropositionRepository(tx.connector())
        val template = TransactionTemplate(tx)
    }

    private val ctx = ContextId("tx-test")

    private fun prop(text: String) = Proposition(
        contextId = ctx,
        text = text,
        mentions = listOf(EntityMention("the team", "Person", role = MentionRole.SUBJECT)),
        confidence = 0.9,
        grounding = listOf("chunk-1"),
        provenanceEntries = listOf(ProvenanceEntry(locator = UriLocator("https://example.com/$text"), chunkId = "chunk-1")),
    )

    @ParameterizedTest
    @MethodSource("datasets")
    fun `work inside a transaction commits together`(dataset: Dataset) {
        val f = Fixture(dataset)
        f.template.executeWithoutResult {
            f.repo.save(prop("one"))
            f.repo.save(prop("two"))
            assertEquals(2, f.repo.count(), "the transaction reads its own writes")
        }
        assertEquals(2, f.repo.count())
    }

    @ParameterizedTest
    @MethodSource("datasets")
    fun `a failure rolls every write back, and other threads never see them`(dataset: Dataset) {
        val f = Fixture(dataset)
        val seenElsewhere = AtomicReference<Int>()
        assertThrows<IllegalStateException> {
            f.template.executeWithoutResult {
                f.repo.save(prop("one"))
                seenElsewhere.set(CompletableFuture.supplyAsync { f.repo.count() }.get())
                throw IllegalStateException("boom")
            }
        }
        assertEquals(0, seenElsewhere.get(), "uncommitted writes are invisible to another thread")
        assertEquals(0, f.repo.count())
    }

    @ParameterizedTest
    @MethodSource("datasets")
    fun `a read-only transaction refuses writes`(dataset: Dataset) {
        val f = Fixture(dataset)
        val readOnly = TransactionTemplate(f.tx).apply { isReadOnly = true }
        assertThrows<Exception> { readOnly.executeWithoutResult { f.repo.save(prop("one")) } }
        assertEquals(0, f.repo.count())
    }

    @ParameterizedTest
    @MethodSource("datasets")
    fun `after a failure inside the transaction no later write can commit on its own`(dataset: Dataset) {
        val f = Fixture(dataset)
        assertThrows<UnexpectedRollbackException> {
            f.template.executeWithoutResult {
                f.repo.save(prop("before"))
                // A failure inside a joined Jena operation aborts the whole Jena transaction.
                runCatching { f.tx.connector().connect().use { c -> c.querySelect("SELECT * { GRAPH ?g { ?s ?p ?o } }") { error("row failure") } } }
                // The caller swallows it and carries on: the next write is refused, not auto-committed.
                assertThrows<IllegalTransactionStateException> { f.repo.save(prop("after")) }
            }
        }
        assertEquals(0, f.repo.count(), "neither the write before nor the write after survived")
    }

    @ParameterizedTest
    @MethodSource("datasets")
    fun `suspension is refused`(dataset: Dataset) {
        val f = Fixture(dataset)
        val requiresNew = TransactionTemplate(f.tx).apply { propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW }
        assertThrows<TransactionSuspensionNotSupportedException> {
            f.template.executeWithoutResult { requiresNew.executeWithoutResult { f.repo.save(prop("inner")) } }
        }
        assertEquals(0, f.repo.count())
    }

    @ParameterizedTest
    @MethodSource("datasets")
    fun `a persist unit that fails after its claim is written rolls the claim back`(dataset: Dataset) {
        val f = Fixture(dataset)
        val writer = PersistUnitWriter.sequential(f.repo, FailingLinks())
        val kept = AtomicReference<PersistOutcome>()

        assertThrows<IllegalStateException> {
            f.template.executeWithoutResult {
                val outcome = writer.write(PersistUnit.of(listOf(prop("The team ships on Friday")), emptyList(), emptyList()))
                kept.set(outcome)
                outcome.persistedOrThrow()
            }
        }

        val failed = assertInstanceOf(PersistOutcome.Failed::class.java, kept.get())
        assertEquals(PersistStep.STRUCTURAL_RELATIONSHIPS, failed.step)
        assertEquals(0, f.repo.count())
    }

    @ParameterizedTest
    @MethodSource("datasets")
    fun `without a transaction the same failure leaves the claim stored`(dataset: Dataset) {
        val f = Fixture(dataset)
        val outcome = PersistUnitWriter.sequential(f.repo, FailingLinks())
            .write(PersistUnit.of(listOf(prop("The team ships on Friday")), emptyList(), emptyList()))
        assertInstanceOf(PersistOutcome.Failed::class.java, outcome)
        assertEquals(1, f.repo.count())
    }

    /** An entity repository whose relationship writes all throw. */
    private class FailingLinks : InMemoryNamedEntityDataRepository(DataDictionary.fromClasses("unit")) {
        override fun createRelationship(a: RetrievableIdentifier, b: RetrievableIdentifier, relationship: RelationshipData) {
            throw IllegalStateException("relationships are down")
        }
    }
}
