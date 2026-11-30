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
import com.embabel.dice.proposition.PropositionStatus
import org.jetbrains.annotations.ApiStatus
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Graph-expanded retrieval: the propositions most relevant to a question, found by spreading from the nearest
 * ones through the entities they mention. It asks the store's jena-graphrag `gr:ppr` property function
 * (personalized PageRank), so the store must serve a `gr:GraphDataset` with the profile named [profile], over
 * a jena-vector dataset indexing `dice:embedding`. [PROFILE_TURTLE] is that profile.
 *
 * How it ranks: the question's [DEFAULT_SEEDS] nearest propositions in the context are the seeds. Score
 * spreads from them along `dice:mentionsEntity` to entities, from entities to the other propositions that
 * mention them, and between entities along relationships the graph projector wrote to [D.DEFAULT_KG_GRAPH].
 * A proposition that shares no words with the question but mentions the same entities as one that does
 * ranks high; plain similarity search would not find it.
 *
 * Seeds come from the context's graph only, and the walk reads that graph plus the entity graph, so other
 * contexts' propositions are never reached. Only propositions with one of the requested statuses are returned.
 * Scores are PageRank mass, comparable within one call only: they are not similarities.
 *
 * EXPERIMENTAL. Needs jena-graphrag on the store, which is not published.
 */
@ApiStatus.Experimental
class SparqlGraphRag internal constructor(
    private val sparql: SparqlConnector,
    private val embed: (String) -> FloatArray,
    private val hydrate: (List<String>) -> Map<String, Proposition>,
    /** IRI of the graph profile on the store. */
    val profile: String,
) {

    /** A proposition and its PageRank score: higher is more relevant, within one call. */
    data class Match(val proposition: Proposition, val score: Double)

    @Volatile
    private var verified = false

    /**
     * The [topK] propositions of [contextId] most relevant to [question].
     *
     * @param seeds How many nearest propositions start the walk. Few is better: extra seeds are mostly noise.
     * @param statuses Statuses a returned proposition may have. The walk passes through every proposition.
     */
    @JvmOverloads
    fun findRelated(
        question: String,
        contextId: ContextId,
        topK: Int = 10,
        seeds: Int = DEFAULT_SEEDS,
        statuses: Set<PropositionStatus> = setOf(PropositionStatus.ACTIVE),
    ): List<Match> {
        require(seeds > 0) { "seeds must be positive: $seeds" }
        if (topK <= 0 || statuses.isEmpty()) return emptyList()
        val vector = embed(question)
        if (vector.all { it == 0f }) return emptyList()
        if (!verified) verify()
        // gr:ppr cuts to its limit before the status join, so over-fetch to leave topK after it.
        val fetch = topK * OVER_FETCH
        val statusValues = statuses.joinToString(" ") { D.nt(D.str(it.name)) }
        val rows = sparql.select(
            "${D.PREFIXES}$PREFIX SELECT ?p ?score WHERE { GRAPH ${D.nt(D.contextGraph(contextId.value))} {\n" +
                "  (?p ?score) gr:ppr (<$profile> $fetch ${D.nt(D.vector(vector))} $seeds) .\n" +
                "  ?p dice:status ?status . VALUES ?status { $statusValues }\n" +
                "} } ORDER BY DESC(?score) LIMIT $topK",
        )
        val scored = rows.map { D.propositionIdOf(it.getResource("p").uri) to it.getLiteral("score").double }
        val byId = hydrate(scored.map { it.first })
        return scored.mapNotNull { (id, score) -> byId[id]?.let { Match(it, score) } }
    }

    /**
     * Checks that the store has jena-graphrag and the profile. Without this, a store lacking jena-graphrag
     * would read `gr:ppr` as an ordinary triple pattern and quietly find nothing.
     *
     * @throws IllegalStateException when it has neither, or not the profile.
     */
    fun verify() {
        val row = sparql.select("$PREFIX SELECT ?ok WHERE { BIND(gr:hasProfile(<$profile>) AS ?ok) }").firstOrNull()
        val ok = row?.getLiteral("ok")?.boolean
        checkNotNull(ok) {
            "The SPARQL store has no jena-graphrag: gr:hasProfile() is unbound. Serve a gr:GraphDataset with the " +
                "profile <$profile> (SparqlGraphRag.PROFILE_TURTLE)"
        }
        check(ok) { "The SPARQL store has jena-graphrag but no profile <$profile> (SparqlGraphRag.PROFILE_TURTLE)" }
        verified = true
    }

    companion object {
        /** The profile name the store is expected to serve. */
        const val DEFAULT_PROFILE = "${D.NS}graphrag"

        const val DEFAULT_SEEDS = 5

        /** gr:ppr's limit is this many times topK, to leave topK after the status filter. */
        private const val OVER_FETCH = 4

        private const val PREFIX = "PREFIX gr: <http://jena.apache.org/graphrag#>\n"

        /**
         * The graph profile for DICE's layout, to add to the store's configuration: propositions link to the
         * entities they mention, entities link along every relationship type, and the walk also reads the
         * entity graph. Use it with `gr:GraphDataset ; gr:dataset <a vec:VectorDataset> ; gr:profile dice:graphrag`.
         */
        val PROFILE_TURTLE = """
            PREFIX gr:   <http://jena.apache.org/graphrag#>
            PREFIX dice: <${D.NS}>

            dice:graphrag a gr:GraphProfile ;
                gr:edge          dice:mentionsEntity ;
                gr:edgeNamespace "${D.REL_NS}" ;
                gr:includeGraph  <${D.DEFAULT_KG_GRAPH}> ;
                gr:seedPredicate dice:embedding ;
                gr:resultClass   dice:Proposition .
        """.trimIndent()
    }
}
