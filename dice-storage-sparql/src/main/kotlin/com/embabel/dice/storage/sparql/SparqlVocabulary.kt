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
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * The version of the RDF layout this code writes, recorded in the dataset itself.
 *
 * Neo4j declares its schema on every start. A SPARQL dataset needs no indexes, but it does carry a layout
 * (graph names, IRI rules, predicates) that a future version may change. [check] stamps a new dataset
 * with [VERSION] and refuses to start on a dataset stamped with another, so code never reads or writes
 * a layout it does not understand.
 */
@ApiStatus.Experimental
object SparqlVocabulary {

    /** Bumped whenever the RDF layout changes incompatibly. */
    const val VERSION = 1

    /** Named graph of the dataset's own metadata. */
    const val META_GRAPH = "urn:dice:meta"

    private const val META_NODE = "urn:dice:meta:dataset"

    /**
     * Stamps an unstamped dataset with [VERSION]; fails if it is stamped with another version.
     *
     * @throws IllegalStateException when the dataset holds another layout version.
     */
    @JvmStatic
    fun check(sparql: SparqlConnector) {
        sparql.update(
            D.PREFIXES + "INSERT { GRAPH <$META_GRAPH> { <$META_NODE> dice:vocabularyVersion $VERSION } } " +
                "WHERE { FILTER NOT EXISTS { GRAPH <$META_GRAPH> { <$META_NODE> dice:vocabularyVersion ?v } } }",
        )
        val stored = sparql.select(D.PREFIXES + "SELECT ?v WHERE { GRAPH <$META_GRAPH> { <$META_NODE> dice:vocabularyVersion ?v } }")
            .map { it.getLiteral("v").int }
        check(stored == listOf(VERSION)) {
            "This dataset holds DICE SPARQL layout version(s) $stored, but this code reads and writes version $VERSION"
        }
    }
}
