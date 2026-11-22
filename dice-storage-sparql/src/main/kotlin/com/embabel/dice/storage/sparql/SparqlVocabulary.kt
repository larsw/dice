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
 * with [VERSION], upgrades a dataset stamped with an earlier version it knows how to upgrade, and refuses to
 * start on any other, so code never reads or writes a layout it does not understand.
 *
 * Versions:
 * 1. The first layout. Embeddings had the datatype `dice:float32Vector`.
 * 2. Embeddings have the datatype `vec:float32` (`http://jena.apache.org/vector#float32`), same lexical form
 *    (base64 of little-endian float32s), so a jena-vector dataset indexes them. Upgraded from 1 in place.
 */
@ApiStatus.Experimental
object SparqlVocabulary {

    /** Bumped whenever the RDF layout changes incompatibly. */
    const val VERSION = 2

    /** Named graph of the dataset's own metadata. */
    const val META_GRAPH = "urn:dice:meta"

    private const val META_NODE = "urn:dice:meta:dataset"

    /**
     * Stamps an unstamped dataset with [VERSION], upgrades one stamped with version 1, and fails if it is
     * stamped with any other version.
     *
     * @throws IllegalStateException when the dataset holds another layout version.
     */
    @JvmStatic
    fun check(sparql: SparqlConnector) {
        upgradeFrom1(sparql)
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

    /**
     * Version 1 to 2: retypes every embedding from `dice:float32Vector` to `vec:float32` and restamps the
     * dataset, in one update request, so the change is all or nothing. Does nothing on any other version.
     */
    private fun upgradeFrom1(sparql: SparqlConnector) {
        val v1 = "GRAPH <$META_GRAPH> { <$META_NODE> dice:vocabularyVersion 1 }"
        sparql.update(
            D.PREFIXES +
                "DELETE { GRAPH ?g { ?p dice:embedding ?old } } INSERT { GRAPH ?g { ?p dice:embedding ?new } } " +
                "WHERE { $v1 GRAPH ?g { ?p dice:embedding ?old } " +
                "FILTER(DATATYPE(?old) = <${D.NS}float32Vector>) BIND(STRDT(STR(?old), <${D.FLOAT32_VECTOR}>) AS ?new) } ;\n" +
                "DELETE { $v1 } INSERT { GRAPH <$META_GRAPH> { <$META_NODE> dice:vocabularyVersion 2 } } WHERE { $v1 }",
        )
    }
}
