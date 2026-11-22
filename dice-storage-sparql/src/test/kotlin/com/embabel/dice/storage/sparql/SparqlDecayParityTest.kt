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
import com.embabel.dice.proposition.PropositionQuery
import com.embabel.dice.proposition.PropositionQuery.OrderBy
import com.embabel.dice.proposition.PropositionStatus
import com.embabel.dice.proposition.store.InMemoryPropositionRepository
import com.embabel.dice.proposition.DecaySweepConfig
import com.embabel.dice.temporal.TemporalMetadata
import org.apache.jena.query.DatasetFactory
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import kotlin.random.Random

/**
 * Effective confidence computed inside SPARQL agrees with `Proposition.effectiveConfidenceAt`, on
 * randomised propositions covering every branch: plain decay from content or access time, open and
 * closed valid windows, windows not yet started or already over, and retraction.
 */
class SparqlDecayParityTest {

    private val ctx = ContextId("decay-parity")
    private val asOf = Instant.parse("2026-06-01T12:00:00Z")
    private val connector = SparqlConnector.dataset(DatasetFactory.createTxnMem())
    private val sparql = SparqlPropositionRepository(connector)

    /** The same store with decay evaluated in Kotlin, for SPARQL stores without the XPath functions. */
    private val inKotlin = SparqlPropositionRepository(connector, decayInQuery = false)
    private val oracle = InMemoryPropositionRepository()

    private fun seed(n: Int = 300): List<Proposition> {
        val rnd = Random(7)
        fun ago(maxDays: Int) = asOf - Duration.ofSeconds(rnd.nextLong(-2L * 86400, maxDays * 86400L))
        return (1..n).map { i ->
            val temporal = when (rnd.nextInt(6)) {
                0 -> TemporalMetadata(validFrom = ago(60))                                    // open window
                1 -> TemporalMetadata(validFrom = ago(60), validTo = asOf + Duration.ofDays(5)) // closed, current
                2 -> TemporalMetadata(validFrom = asOf - Duration.ofDays(rnd.nextLong(2, 60)), validTo = asOf - Duration.ofDays(1)) // window over
                3 -> TemporalMetadata(validFrom = asOf + Duration.ofDays(3))                   // not started
                4 -> TemporalMetadata(invalidatedAt = ago(10))                                 // retracted (maybe in future)
                else -> null
            }
            val content = ago(120)
            Proposition(
                id = "p%03d".format(i),
                contextId = ctx,
                text = "fact $i",
                mentions = emptyList(),
                confidence = rnd.nextDouble(0.1, 1.0),
                decay = listOf(0.0, 0.01, 0.05, 0.2, 1.0)[rnd.nextInt(5)],
                contentRevised = content,
                metadataRevised = content,
                lastAccessed = if (rnd.nextBoolean()) content else ago(30),
                temporal = temporal,
                status = PropositionStatus.ACTIVE,
            ).also { sparql.save(it); oracle.save(it) }
        }
    }

    @Test
    fun `filters and ordering on effective confidence match the Kotlin definition`() {
        seed()
        for (store in listOf(sparql, inKotlin)) for (k in listOf(0.5, 2.0)) {
            for (threshold in listOf(0.05, 0.3, 0.6)) {
                val above = PropositionQuery.forContextId(ctx).copy(minEffectiveConfidence = threshold, effectiveConfidenceAsOf = asOf, decayK = k)
                assertEquals(oracle.query(above).map { it.id }.toSet(), store.query(above).map { it.id }.toSet(), "min k=$k t=$threshold")
                val below = above.copy(minEffectiveConfidence = null, belowEffectiveConfidence = threshold)
                assertEquals(oracle.query(below).map { it.id }.toSet(), store.query(below).map { it.id }.toSet(), "below k=$k t=$threshold")
            }
            val top = PropositionQuery.forContextId(ctx).copy(orderBy = OrderBy.EFFECTIVE_CONFIDENCE_DESC, limit = 25, effectiveConfidenceAsOf = asOf, decayK = k)
            val expected = oracle.query(top).map { it.effectiveConfidenceAt(asOf, k) }
            val actual = store.query(top).map { it.effectiveConfidenceAt(asOf, k) }
            assertEquals(expected, actual, "top 25 by effective confidence, k=$k")
        }
    }

    @Test
    fun `the decay tick materialises the same value and sweeps with the shared policy`() {
        val props = seed(80)
        val manager = SparqlDecayManager(sparql, connector, clock = Clock.fixed(asOf, ZoneOffset.UTC))
        manager.materialize(ctx)
        val stored = connector.select(
            "${DiceRdf.PREFIXES}SELECT ?id ?ec WHERE { GRAPH ?g { ?p dice:id ?id ; dice:effectiveConfidence ?ec } }",
        ).associate { it.getLiteral("id").string to it.getLiteral("ec").double }
        assertEquals(props.size, stored.size)
        props.forEach { p -> assertEquals(p.effectiveConfidenceAt(asOf), stored.getValue(p.id), 1e-12, p.id) }

        val result = manager.sweep(ctx, DecaySweepConfig())
        val expected = oracle.let { SparqlDecayParityTestOracle.sweep(it, ctx) }
        assertEquals(expected, sparql.findByStatus(PropositionStatus.STALE).map { it.id }.toSet(), "same propositions go stale: $result")
    }
}

/** Runs the shared sweep on the in-memory store, for comparison. */
private object SparqlDecayParityTestOracle {
    fun sweep(store: InMemoryPropositionRepository, ctx: ContextId): Set<String> {
        com.embabel.dice.proposition.store.InMemoryDecayManager(store).sweep(ctx, DecaySweepConfig())
        return store.findByStatus(PropositionStatus.STALE).map { it.id }.toSet()
    }
}
