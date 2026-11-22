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

import org.jetbrains.annotations.ApiStatus
import org.slf4j.LoggerFactory
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * The vector index of the SPARQL store itself, when the dataset is wrapped by jena-vector: Fuseki serving a
 * `vec:VectorDataset`, or an embedded dataset built from one. The store mirrors every `dice:embedding` it
 * commits into a vector database (Qdrant, for example) and answers jena-vector's `vec:query` property function;
 * this class only asks it. Unlike [LuceneVectorIndex], nothing is kept in the application, so every
 * application instance sharing the store shares the index, and a write from any of them is indexed in the
 * same transaction that commits it.
 *
 * The store is configured with `dice:embedding` (`https://embabel.com/dice/ns#embedding`) as its indexed
 * predicate, the embedding service's dimension, and the cosine metric. DICE's context graphs are the
 * index's graph filter, so a search confined to a context is filtered inside the vector database.
 *
 * As with any index, the repository checks every candidate against the whole query in SPARQL and scores it
 * from the stored vector; jena-vector also drops candidates whose data is gone. Rebuilding is done on the
 * store's side (jena-vector's `VectorIndexer`), after loading data around it.
 *
 * @param dimension The embedding service's dimension, checked against the store's index by [verify] when
 *   given.
 */
@ApiStatus.Experimental
class JenaVectorQueryIndex @JvmOverloads constructor(
    private val sparql: SparqlConnector,
    private val dimension: Int? = null,
) : PropositionVectorIndex {

    private val logger = LoggerFactory.getLogger(JenaVectorQueryIndex::class.java)

    @Volatile
    private var verified = false

    /** The settings of the store's vector index. */
    data class Settings(val dimension: Int, val metric: String)

    override val maintainedByStore: Boolean get() = true

    /** The store indexes its own writes. */
    override fun upsert(id: String, contextId: String, vector: FloatArray) = Unit

    /** The store indexes its own writes. */
    override fun delete(id: String) = Unit

    /** The store indexes its own writes. */
    override fun clear(contextId: String?) = Unit

    override fun count(contextIds: Set<String>?): Int =
        throw UnsupportedOperationException("The store maintains this index; jena-vector's VectorIndexer.check counts it on the store's side")

    override fun nearest(query: FloatArray, contextIds: Set<String>?, k: Int): List<String> {
        if (k <= 0 || query.all { it == 0f } || contextIds?.isEmpty() == true) return emptyList()
        if (!verified) verify()
        val search = "(?p ?score) vec:query (dice:embedding ${D.nt(D.vector(query))} $k)"
        // Each context is a named graph; the union graph is every named graph, so every context.
        val graphs = contextIds?.map { D.nt(D.contextGraph(it)) } ?: listOf("<$UNION_GRAPH>")
        val body = graphs.joinToString(" UNION ") { "{ GRAPH $it { $search } }" }
        return sparql.select("${D.PREFIXES}$PREFIX SELECT ?p ?score WHERE { $body } ORDER BY DESC(?score) LIMIT $k")
            .map { it.getResource("p").uri }
            .filter { it.startsWith(D.PROPOSITION_PREFIX) }
            .map(D::propositionIdOf)
            .distinct()
    }

    /** The store's index settings, from jena-vector's `vec:dimension()` and `vec:metric()`; null when it has none. */
    fun settings(): Settings? {
        val row = sparql.select("$PREFIX SELECT ?d ?m WHERE { BIND(vec:dimension() AS ?d) BIND(vec:metric() AS ?m) }")
            .firstOrNull() ?: return null
        if (!row.contains("d")) return null
        return Settings(row.getLiteral("d").int, row.getLiteral("m")?.string ?: "cosine")
    }

    /**
     * Checks that the store answers `vec:query`, with the expected dimension. Without this, a store lacking
     * jena-vector would treat `vec:query` as an ordinary triple pattern and quietly find nothing.
     *
     * @throws IllegalStateException when the store has no vector index, or one of another dimension.
     */
    fun verify(): Settings {
        val s = checkNotNull(settings()) {
            "The SPARQL store has no jena-vector index: vec:dimension() is unbound. Serve a vec:VectorDataset " +
                "indexing <${D.NS}embedding>, or choose another vector index"
        }
        check(dimension == null || s.dimension == dimension) {
            "The store's vector index holds vectors of dimension ${s.dimension}, but the embedding service produces $dimension"
        }
        if (s.metric != "cosine") {
            logger.warn("The store's vector index ranks by {}, DICE by cosine: candidates may be missed unless embeddings are normalised", s.metric)
        }
        verified = true
        return s
    }

    private companion object {
        const val PREFIX = "PREFIX vec: <http://jena.apache.org/vector#>\n"

        /** ARQ's name for the union of the named graphs. */
        const val UNION_GRAPH = "urn:x-arq:UnionGraph"
    }
}
