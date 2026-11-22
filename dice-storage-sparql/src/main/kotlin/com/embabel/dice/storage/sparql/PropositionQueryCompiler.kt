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

import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.PropositionQuery
import com.embabel.dice.proposition.PropositionQuery.OrderBy
import java.time.Instant
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Compiles a [PropositionQuery] into a SPARQL graph pattern binding `?p` (the proposition IRI).
 *
 * Everything is pushed down: scope, entity mentions, status, level, the three clocks, raw confidence,
 * importance, reinforcement, pinning, the fail-open trust gate, and effective confidence, which
 * [DecaySparql] evaluates live at [asOf]. With [decayInQuery] off (for a SPARQL store without the XPath
 * functions it needs), effective confidence is left to [residualMatches] on the loaded propositions;
 * then [hasResidual] is true and the caller applies ordering and limit.
 */
internal class PropositionQueryCompiler(
    private val query: PropositionQuery,
    private val asOf: Instant = query.effectiveConfidenceAsOf ?: Instant.now(),
    private val decayInQuery: Boolean = true,
) {

    private val usesDecay: Boolean =
        query.minEffectiveConfidence != null ||
            query.belowEffectiveConfidence != null ||
            query.orderBy == OrderBy.EFFECTIVE_CONFIDENCE_DESC

    /** The query filters or orders on decayed confidence that is evaluated after hydration. */
    val hasResidual: Boolean = usesDecay && !decayInQuery

    val limitPushedDown: Boolean get() = !hasResidual && query.limit != null

    /** The decayed-confidence predicates of the query, evaluated on a loaded proposition. */
    fun residualMatches(p: Proposition, asOf: Instant): Boolean {
        query.minEffectiveConfidence?.let { if (p.effectiveConfidenceAt(asOf, query.decayK) < it) return false }
        query.belowEffectiveConfidence?.let { if (p.effectiveConfidenceAt(asOf, query.decayK) >= it) return false }
        return true
    }

    /** The graph pattern, including any variable [orderClause] sorts on. */
    fun pattern(): String {
        val graph = query.contextId?.let { D.nt(D.contextGraph(it.value)) } ?: "?g"
        val lines = filterLines().toMutableList()
        orderVariable()?.let { (variable, predicate) ->
            if (predicate == null) {
                if (decayLinesNeeded(lines)) lines += DecaySparql.lines(asOf, query.decayK)
            } else if (lines.none { it.startsWith("?p $predicate $variable ") }) {
                lines += "?p $predicate $variable ."
            }
        }
        return "GRAPH $graph {\n  ${lines.joinToString("\n  ")}\n}"
    }

    /**
     * The pushed-down filters as triple patterns and FILTERs on `?p`, without the graph. Two compilers'
     * lines can share one graph pattern: they bind the same variable to the same triple, so the
     * conditions simply add up.
     */
    fun filterLines(): List<String> {
        val lines = mutableListOf("?p a dice:Proposition .")

        query.entityId?.let { lines += "?p dice:mentionsEntity ${D.nt(D.entityIri(it))} ." }
        query.allEntityIds?.forEach { lines += "?p dice:mentionsEntity ${D.nt(D.entityIri(it))} ." }
        query.anyEntityIds?.let { ids ->
            if (ids.isEmpty()) {
                lines += "FILTER(false)"
            } else {
                lines += "FILTER EXISTS { ?p dice:mentionsEntity ?anyE . " +
                    "FILTER(?anyE IN (${ids.joinToString(", ") { D.nt(D.entityIri(it)) }})) }"
            }
        }
        query.statuses?.takeIf { it.isNotEmpty() }?.let { statuses ->
            lines += "?p dice:status ?status . FILTER(?status IN (${statuses.joinToString(", ") { D.nt(D.str(it.name)) }}))"
        }
        if (query.minLevel != null || query.maxLevel != null) {
            lines += "?p dice:level ?level ."
            query.minLevel?.let { lines += "FILTER(?level >= $it)" }
            query.maxLevel?.let { lines += "FILTER(?level <= $it)" }
        }
        range(lines, "created", "dice:created", query.createdAfter, query.createdBefore)
        range(lines, "lastTouched", "dice:lastTouched", query.revisedAfter, query.revisedBefore)
        range(lines, "lastAccessed", "dice:lastAccessed", query.accessedAfter, query.accessedBefore)
        query.minConfidence?.let { lines += "?p dice:confidence ?conf . FILTER(?conf >= ${D.nt(D.dbl(it))})" }
        query.minImportance?.let { lines += "?p dice:importance ?imp . FILTER(?imp >= ${D.nt(D.dbl(it))})" }
        query.minReinforceCount?.let { lines += "?p dice:reinforceCount ?rc . FILTER(?rc >= $it)" }
        query.pinned?.let { lines += "?p dice:pinned ${D.nt(D.bool(it))} ." }
        query.minTrustScore?.let {
            // Fail-open: an unscored proposition passes, exactly like the in-memory predicate.
            lines += "OPTIONAL { ?p dice:trustScore ?trust } FILTER(!BOUND(?trust) || ?trust >= ${D.nt(D.dbl(it))})"
        }
        if (decayInQuery && (query.minEffectiveConfidence != null || query.belowEffectiveConfidence != null)) {
            val v = DecaySparql.variable(query.decayK)
            lines += DecaySparql.lines(asOf, query.decayK)
            query.minEffectiveConfidence?.let { lines += "FILTER($v >= ${D.nt(D.dbl(it))})" }
            query.belowEffectiveConfidence?.let { lines += "FILTER($v < ${D.nt(D.dbl(it))})" }
        }
        return lines
    }

    /** `ORDER BY ...` for the pushed-down orderings, with `?p` as a deterministic tie-break. */
    fun orderClause(): String = when (val ov = orderVariable()) {
        null -> ""
        else -> "ORDER BY DESC(${ov.first}) ?p"
    }

    fun limitClause(): String = if (limitPushedDown) "LIMIT ${query.limit}" else ""

    private fun decayLinesNeeded(lines: List<String>): Boolean = lines.none { it.endsWith(" AS ${DecaySparql.variable(query.decayK)})") }

    /** The variable to sort on and the predicate binding it; a null predicate means the decay expression. */
    private fun orderVariable(): Pair<String, String?>? = when (query.orderBy) {
        OrderBy.NONE -> null
        OrderBy.EFFECTIVE_CONFIDENCE_DESC -> if (decayInQuery) DecaySparql.variable(query.decayK) to null else null
        OrderBy.CREATED_DESC -> "?created" to "dice:created"
        OrderBy.REVISED_DESC -> "?lastTouched" to "dice:lastTouched"
        OrderBy.LAST_ACCESSED_DESC -> "?lastAccessed" to "dice:lastAccessed"
        OrderBy.REINFORCE_COUNT_DESC -> "?rc" to "dice:reinforceCount"
        OrderBy.IMPORTANCE_DESC -> "?imp" to "dice:importance"
    }

    private fun range(lines: MutableList<String>, variable: String, predicate: String, after: Instant?, before: Instant?) {
        if (after == null && before == null) return
        lines += "?p $predicate ?$variable ."
        after?.let { lines += "FILTER(?$variable >= ${D.nt(D.dateTime(it))})" }
        before?.let { lines += "FILTER(?$variable <= ${D.nt(D.dateTime(it))})" }
    }
}
