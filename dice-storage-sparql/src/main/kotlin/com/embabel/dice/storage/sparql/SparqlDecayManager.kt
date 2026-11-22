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
import com.embabel.dice.proposition.DecayManager
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.PropositionRepository
import org.jetbrains.annotations.ApiStatus
import java.time.Clock
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * The decay tick for the SPARQL store.
 *
 * DICE's own queries do not need it: [SparqlPropositionRepository] computes effective confidence live
 * inside each query. [materialize] writes the value as `dice:effectiveConfidence` (with
 * `dice:decayUpdatedAt`) for readers outside DICE, such as a dashboard querying Fuseki directly, using the
 * same [DecaySparql] expression, so the stored value agrees with `Proposition.effectiveConfidenceAt` at
 * the tick, including the access-time anchor. The lifecycle sweep (ACTIVE to STALE, optional pruning) is
 * the shared [DecayManager] logic.
 */
@ApiStatus.Experimental
class SparqlDecayManager @JvmOverloads constructor(
    repository: PropositionRepository,
    private val sparql: SparqlConnector,
    private val k: Double = Proposition.DEFAULT_DECAY_K,
    private val clock: Clock = Clock.systemUTC(),
) : DecayManager(repository) {

    override fun materialize(contextId: ContextId) = materializeIn(D.nt(D.contextGraph(contextId.value)), "")

    override fun materializeAll() =
        materializeIn("?g", "FILTER(STRSTARTS(STR(?g), ${D.nt(D.str(D.CONTEXT_GRAPH_PREFIX))}))")

    private fun materializeIn(graph: String, filter: String) {
        val now = clock.instant()
        val v = DecaySparql.variable(k)
        sparql.update(
            D.PREFIXES +
                "DELETE { GRAPH $graph { ?p dice:effectiveConfidence ?old ; dice:decayUpdatedAt ?oldAt } } " +
                "INSERT { GRAPH $graph { ?p dice:effectiveConfidence $v ; dice:decayUpdatedAt ${D.nt(D.dateTime(now))} } } " +
                "WHERE { GRAPH $graph { ?p a dice:Proposition . " +
                "OPTIONAL { ?p dice:effectiveConfidence ?old } OPTIONAL { ?p dice:decayUpdatedAt ?oldAt } " +
                DecaySparql.lines(now, k).joinToString(" ") + " } $filter }",
        )
    }
}
