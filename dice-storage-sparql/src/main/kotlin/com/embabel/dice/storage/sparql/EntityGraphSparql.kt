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
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * SPARQL for walks over the *entity projection* of the proposition graph: two entities are adjacent when
 * an ACTIVE proposition mentions both. The SPARQL counterpart of the Neo4j backend's
 * `GraphProjectionCypher`, with the same hop ceiling and the same simple-path rule.
 *
 * Unlike Neo4j, an entity here is a node (its IRI), and every proposition links straight to it through
 * `dice:mentionsEntity`. So a hop is two triple patterns on one proposition, joined on the shared entity
 * IRI. A SPARQL property path could express reachability (`(^dice:mentionsEntity/dice:mentionsEntity)+`)
 * but neither the per-hop ACTIVE/context filter nor the hop count, so each hop length gets its own query,
 * exactly as the Cypher gets its own UNION branch.
 */
internal object EntityGraphSparql {

    /** Hop ceiling, mirroring the portable `GraphQuery` walk and the Cypher. */
    const val MAX_DEPTH = 5

    fun clampDepth(requested: Int): Int = requested.coerceIn(1, MAX_DEPTH)

    /**
     * Entities exactly [k] hops from `origin` on a simple path, with the proposition on the final hop.
     * Rows: `?ent ?via`. Callers combine lengths `1..depth`, keep each entity's smallest length as its
     * distance, and keep the `via` of the branches at that length.
     */
    fun neighborhoodBranch(origin: String, k: Int, contextId: ContextId?): String {
        val o = D.nt(D.entityIri(origin))
        val body = buildList {
            for (i in 1..k) {
                val from = if (i == 1) o else "?x${i - 1}"
                add(hop(i, from, "?x$i", contextId))
            }
            val distinct = buildList {
                for (i in 1..k) add("?x$i != $o")
                for (i in 1..k) for (j in i + 1..k) add("?x$i != ?x$j")
            }
            add("FILTER(${distinct.joinToString(" && ")})")
        }
        return "${D.PREFIXES}SELECT DISTINCT (?x$k AS ?ent) (?p$k AS ?via) WHERE {\n  ${body.joinToString("\n  ")}\n}"
    }

    /**
     * One shortest path of exactly [len] hops from `a` to `b`, or no row. Rows: `?e1..?e(len-1)` (the
     * intermediate entities) and `?p1..?p(len)` (the proposition on each hop).
     */
    fun pathBranch(a: String, b: String, len: Int, contextId: ContextId?): String {
        val an = D.nt(D.entityIri(a))
        val bn = D.nt(D.entityIri(b))
        val body = buildList {
            for (i in 1..len) {
                val from = if (i == 1) an else "?y${i - 1}"
                val to = if (i == len) bn else "?y$i"
                add(hop(i, from, to, contextId))
            }
            val conds = buildList {
                for (i in 1 until len) {
                    add("?y$i != $an")
                    add("?y$i != $bn")
                }
                for (i in 1 until len) for (j in i + 1 until len) add("?y$i != ?y$j")
            }
            if (conds.isNotEmpty()) add("FILTER(${conds.joinToString(" && ")})")
        }
        val vars = ((1 until len).map { "?y$it" } + (1..len).map { "?p$it" }).joinToString(" ")
        return "${D.PREFIXES}SELECT $vars WHERE {\n  ${body.joinToString("\n  ")}\n}\nLIMIT 1"
    }

    /** One hop: an ACTIVE proposition `?p<i>` mentioning both [from] and [to], confined to a context if given. */
    private fun hop(i: Int, from: String, to: String, contextId: ContextId?): String {
        val graph = contextId?.let { D.nt(D.contextGraph(it.value)) } ?: "?g$i"
        return "GRAPH $graph { ?p$i dice:mentionsEntity $from , $to ; dice:status \"ACTIVE\" . }"
    }
}
