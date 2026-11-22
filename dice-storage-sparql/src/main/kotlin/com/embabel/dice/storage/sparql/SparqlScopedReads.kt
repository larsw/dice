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
import com.embabel.dice.store.CapabilityReporting
import com.embabel.dice.store.ReadBudget
import com.embabel.dice.store.ReadCriteria
import com.embabel.dice.store.ReadCriterion
import com.embabel.dice.store.ReadKeywordQuery
import com.embabel.dice.store.ReadOrder
import com.embabel.dice.store.ReadQuery
import com.embabel.dice.store.ReadVectorSearchRequest
import com.embabel.dice.store.ScopedReadSpec
import com.embabel.dice.store.ScopedReads
import com.embabel.dice.store.ScopedVectorSearch
import com.embabel.dice.store.SimilarityScore
import com.embabel.dice.store.StoreCapabilities
import com.embabel.dice.store.StoreCapability
import com.embabel.dice.store.VectorMatch
import java.time.Instant
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Scoped reads over the SPARQL store: query, count, keyword match and similarity search held to a set of
 * contexts and a budget.
 *
 * The scope is a `VALUES` list of context graphs, so a read can never see a context it was not given.
 * Every criterion and ordering is pushed into SPARQL, as is the keyword overlap, except effective
 * confidence: it decays with time, so it is evaluated on the loaded propositions, exactly as
 * [Proposition.effectiveConfidenceAt] defines it. Unlike the Neo4j view, which leaves the live decay
 * criteria out, this view supports every criterion and ordering the in-memory view does.
 */
internal class SparqlScopedReads(
    private val sparql: SparqlConnector,
    private val hydrate: (List<String>) -> Map<String, Proposition>,
    private val embed: ((String) -> FloatArray)?,
    private val decayInQuery: Boolean = true,
) : ScopedReads, ScopedVectorSearch, CapabilityReporting {

    override val capabilities: StoreCapabilities =
        if (embed != null) StoreCapabilities.of(StoreCapability.SCOPED_READS, StoreCapability.SCOPED_VECTOR_SEARCH)
        else StoreCapabilities.of(StoreCapability.SCOPED_READS)

    override fun query(spec: ScopedReadSpec, query: ReadQuery, budget: ReadBudget): List<Proposition> {
        spec.requireOnly(CRITERIA, StoreCapability.SCOPED_READS)
        query.requireOnly(CRITERIA, ORDERS, StoreCapability.SCOPED_READS)
        query.limit?.let(budget::requireRows)
        return rows(spec, query.criteria, query.order, query.limit, budget, tokens = null)
    }

    override fun count(spec: ScopedReadSpec, criteria: ReadCriteria, budget: ReadBudget): Int {
        spec.requireOnly(CRITERIA, StoreCapability.SCOPED_READS)
        criteria.requireOnly(CRITERIA, StoreCapability.SCOPED_READS)
        val filters = filters(spec, criteria)
        val count = if (filters.any { it.hasResidual }) {
            residual(candidates(spec, filters, emptyList()), filters, criteria).size
        } else {
            sparql.select("${D.PREFIXES}SELECT (COUNT(DISTINCT ?p) AS ?n) WHERE { ${pattern(spec, filters, emptyList())} }")
                .single().getLiteral("n").int
        }
        budget.requireRows(count)
        return count
    }

    override fun matchKeywords(spec: ScopedReadSpec, request: ReadKeywordQuery, budget: ReadBudget): List<Proposition> {
        spec.requireOnly(CRITERIA, StoreCapability.SCOPED_READS)
        request.requireOnly(CRITERIA, ORDERS, StoreCapability.SCOPED_READS)
        request.limit?.let(budget::requireRows)
        return rows(spec, request.criteria, request.order, request.limit, budget, request.tokens)
    }

    override fun findNearest(spec: ScopedReadSpec, request: ReadVectorSearchRequest, budget: ReadBudget): List<VectorMatch> {
        val embedder = embed ?: throw UnsupportedOperationException("This store was built without an embedding service")
        spec.requireOnly(CRITERIA, StoreCapability.SCOPED_VECTOR_SEARCH)
        request.requireOnly(CRITERIA, StoreCapability.SCOPED_VECTOR_SEARCH)
        budget.requireVectorSearch()
        budget.requireRows(request.topK)
        val filters = filters(spec, request.criteria)
        val residual = filters.any { it.hasResidual }
        val limit = if (residual) "" else "LIMIT ${budget.maxVectorCandidates + 1}"
        val vectors = sparql.select(
            "${D.PREFIXES}SELECT ?p ?emb WHERE { ${pattern(spec, filters, emptyList())} GRAPH ?eg { ?p dice:embedding ?emb } } $limit",
        ).associate { D.propositionIdOf(it.getResource("p").uri) to VectorCodec.decode(it.getLiteral("emb").lexicalForm) }
        val candidates = if (residual) {
            residual(hydrate(vectors.keys.toList()).values.toList(), filters, request.criteria).map { it.id }
        } else {
            vectors.keys.toList()
        }.take(budget.maxVectorCandidates + 1)
        budget.requireVectorCandidates(candidates.size)
        if (candidates.isEmpty()) return emptyList()
        val query = embedder(request.text)
        if (query.all { it == 0f }) return emptyList()
        val scored = candidates.mapNotNull { id ->
            val score = cosineOrNull(query, vectors.getValue(id)) ?: return@mapNotNull null
            if (request.minScore != null && score < request.minScore!!) null else id to score
        }.sortedWith(compareByDescending<Pair<String, SimilarityScore>> { it.second }.thenBy { it.first })
            .take(request.topK)
        val byId = hydrate(scored.map { it.first })
        return scored.mapNotNull { (id, score) -> byId[id]?.let { VectorMatch.of(it, score) } }
    }

    // ---- shared machinery ----

    private fun rows(
        spec: ScopedReadSpec,
        criteria: ReadCriteria,
        order: ReadOrder,
        limit: Int?,
        budget: ReadBudget,
        tokens: List<String>?,
    ): List<Proposition> {
        val filters = filters(spec, criteria)
        val asOf = criteria.effectiveConfidenceAsOf ?: Instant.now()
        if (filters.any { it.hasResidual } || (order == ReadOrder.EFFECTIVE_CONFIDENCE_DESC && !decayInQuery)) {
            val matched = residual(candidates(spec, filters, tokens.orEmpty()), filters, criteria)
            val ranked = matched.sortedWith(
                compareByDescending<Proposition> { p -> tokens?.count { it in p.text.lowercase() } ?: 0 }
                    .then(comparator(order, asOf, criteria.decayK)),
            )
            return cap(ranked, limit, budget)
        }
        val (orderVar, orderLine) = if (order == ReadOrder.EFFECTIVE_CONFIDENCE_DESC) {
            DecaySparql.variable(criteria.decayK) to DecaySparql.lines(asOf, criteria.decayK).joinToString("\n  ")
        } else {
            orderBinding(order)
        }
        val overlap = if (tokens != null) "DESC(?overlap) " else ""
        val ranking = "ORDER BY $overlap${orderVar?.let { "DESC($it) " } ?: ""}?pid"
        val ids = sparql.select(
            "${D.PREFIXES}SELECT ?p WHERE { ${pattern(spec, filters, tokens.orEmpty(), orderLine)} } " +
                "$ranking LIMIT ${limit ?: (budget.maxRows + 1)}",
        ).map { D.propositionIdOf(it.getResource("p").uri) }
        if (limit == null) budget.requireRows(ids.size)
        val byId = hydrate(ids)
        return ids.mapNotNull { byId[it] }
    }

    private fun <T> cap(rows: List<T>, limit: Int?, budget: ReadBudget): List<T> {
        if (limit != null) return rows.take(limit)
        budget.requireRows(minOf(rows.size, budget.maxRows + 1))
        return rows
    }

    /** All propositions passing the pushed-down part of the filters, loaded, in id order. */
    private fun candidates(spec: ScopedReadSpec, filters: List<PropositionQueryCompiler>, tokens: List<String>): List<Proposition> {
        val ids = sparql.select("${D.PREFIXES}SELECT ?p WHERE { ${pattern(spec, filters, tokens)} } ORDER BY ?pid")
            .map { D.propositionIdOf(it.getResource("p").uri) }
        val byId = hydrate(ids)
        return ids.mapNotNull { byId[it] }
    }

    /** The decayed-confidence part of every filter, applied to loaded propositions. */
    private fun residual(rows: List<Proposition>, filters: List<PropositionQueryCompiler>, criteria: ReadCriteria): List<Proposition> {
        val asOf = criteria.effectiveConfidenceAsOf ?: Instant.now()
        return rows.filter { p -> filters.all { it.residualMatches(p, asOf) } }
    }

    /** Every filter evaluated at the request's one instant, so their decay lines coincide. */
    private fun filters(spec: ScopedReadSpec, criteria: ReadCriteria): List<PropositionQueryCompiler> {
        val asOf = criteria.effectiveConfidenceAsOf ?: Instant.now()
        return (spec.filters + criteria).map { PropositionQueryCompiler(toQuery(it), asOf, decayInQuery) }
    }

    private fun pattern(
        spec: ScopedReadSpec,
        filters: List<PropositionQueryCompiler>,
        tokens: List<String>,
        extraLine: String? = null,
    ): String {
        val lines = LinkedHashSet<String>()
        lines += "?p dice:id ?pid ."
        filters.forEach { lines += it.filterLines() }
        extraLine?.let { lines += it }
        if (tokens.isNotEmpty()) {
            val terms = tokens.joinToString(" + ") { "IF(CONTAINS(LCASE(?text), ${D.nt(D.str(it.lowercase()))}), 1, 0)" }
            lines += "?p dice:text ?text . BIND(($terms) AS ?overlap) FILTER(?overlap > 0)"
        }
        val graphs = spec.scope.contextIdValues.joinToString(" ") { D.nt(D.contextGraph(it)) }
        return "VALUES ?g { $graphs } GRAPH ?g {\n  ${lines.joinToString("\n  ")}\n}"
    }

    private fun orderBinding(order: ReadOrder): Pair<String?, String?> = when (order) {
        ReadOrder.NONE, ReadOrder.EFFECTIVE_CONFIDENCE_DESC -> null to null
        ReadOrder.CREATED_DESC -> "?oCreated" to "?p dice:created ?oCreated ."
        ReadOrder.REVISED_DESC -> "?oTouched" to "?p dice:lastTouched ?oTouched ."
        ReadOrder.LAST_ACCESSED_DESC -> "?oAccessed" to "?p dice:lastAccessed ?oAccessed ."
        ReadOrder.REINFORCE_COUNT_DESC -> "?oReinforce" to "?p dice:reinforceCount ?oReinforce ."
        ReadOrder.IMPORTANCE_DESC -> "?oImportance" to "?p dice:importance ?oImportance ."
    }

    private fun comparator(order: ReadOrder, asOf: Instant, decayK: Double): Comparator<Proposition> {
        val ranking: Comparator<Proposition> = when (order) {
            ReadOrder.NONE -> return compareBy { it.id }
            ReadOrder.EFFECTIVE_CONFIDENCE_DESC -> compareByDescending { it.effectiveConfidenceAt(asOf, decayK) }
            ReadOrder.CREATED_DESC -> compareByDescending { it.created }
            ReadOrder.REVISED_DESC -> compareByDescending { it.lastTouched }
            ReadOrder.LAST_ACCESSED_DESC -> compareByDescending { it.lastAccessed }
            ReadOrder.REINFORCE_COUNT_DESC -> compareByDescending { it.reinforceCount }
            ReadOrder.IMPORTANCE_DESC -> compareByDescending { it.importance }
        }
        return ranking.thenBy { it.id }
    }

    companion object {

        val CRITERIA: Set<ReadCriterion> = ReadCriterion.entries.toSet()

        val ORDERS: Set<ReadOrder> = ReadOrder.entries.toSet()

        fun toQuery(c: ReadCriteria): PropositionQuery = PropositionQuery(
            entityId = c.entityId,
            anyEntityIds = c.anyEntityIds,
            allEntityIds = c.allEntityIds,
            statuses = c.statuses,
            minLevel = c.minLevel,
            maxLevel = c.maxLevel,
            createdAfter = c.createdAfter,
            createdBefore = c.createdBefore,
            revisedAfter = c.revisedAfter,
            revisedBefore = c.revisedBefore,
            accessedAfter = c.accessedAfter,
            accessedBefore = c.accessedBefore,
            minConfidence = c.minConfidence,
            minEffectiveConfidence = c.minEffectiveConfidence,
            belowEffectiveConfidence = c.belowEffectiveConfidence,
            effectiveConfidenceAsOf = c.effectiveConfidenceAsOf,
            decayK = c.decayK,
            minImportance = c.minImportance,
            minReinforceCount = c.minReinforceCount,
            minTrustScore = c.minTrustScore,
            pinned = c.pinned,
        )

        /** Cosine as a score; null for an all-zero vector, which matches nothing. */
        fun cosineOrNull(query: FloatArray, vector: FloatArray): SimilarityScore? {
            if (vector.all { it == 0f }) return null
            require(query.size == vector.size) { "Vectors must have the same dimension" }
            var product = 0.0
            var queryNorm = 0.0
            var vectorNorm = 0.0
            for (i in query.indices) {
                val a = query[i].toDouble()
                val b = vector[i].toDouble()
                product += a * b
                queryNorm += a * a
                vectorNorm += b * b
            }
            return SimilarityScore.ofCosine(product / kotlin.math.sqrt(queryNorm * vectorNorm))
        }
    }
}
