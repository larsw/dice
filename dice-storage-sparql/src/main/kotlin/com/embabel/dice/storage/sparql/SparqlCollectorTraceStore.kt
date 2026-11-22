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
import com.embabel.dice.spi.CollectorCandidateEdge
import com.embabel.dice.spi.CollectorComponent
import com.embabel.dice.spi.CollectorDecision
import com.embabel.dice.spi.CollectorTraceQuery
import com.embabel.dice.spi.CollectorTraceStore
import com.embabel.dice.spi.RetiredProposition
import com.embabel.dice.storage.CollectorCandidateEdgeRowMapper
import com.embabel.dice.storage.CollectorComponentRowMapper
import com.embabel.dice.storage.CollectorDecisionRowMapper
import org.apache.jena.graph.NodeFactory
import org.jetbrains.annotations.ApiStatus
import org.slf4j.LoggerFactory
import java.time.Instant
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Multi-signal collector traces in the named graph `urn:dice:collector-trace`. Every row (edge, signal
 * score, component, decision, retirement) is a node named by the Neo4j mapper's own id and carrying that
 * mapper's row, so recording a row again replaces it, as the Neo4j store's `MERGE` does. Rows take their
 * context from their run: a row for a run with no recorded context is not written, as in Neo4j, and
 * deleting a context's traces deletes every row stamped with it.
 */
@ApiStatus.Experimental
class SparqlCollectorTraceStore(private val sparql: SparqlConnector) : CollectorTraceStore, CollectorTraceQuery {

    private val logger = LoggerFactory.getLogger(SparqlCollectorTraceStore::class.java)

    override fun recordRunContext(runId: String, contextId: ContextId) {
        val s = D.nt(runIri(runId))
        sparql.update(
            D.PREFIXES + "DELETE { GRAPH $G { $s ?p ?o } } WHERE { GRAPH $G { $s ?p ?o } } ;\n" +
                "INSERT DATA { GRAPH $G { $s a dice:TraceRun ; dice:runId ${D.nt(D.str(runId))} ; " +
                "dice:contextId ${D.nt(D.str(contextId.value))} ; dice:createdAt ${D.nt(D.dateTime(Instant.now()))} } }",
        )
    }

    override fun recordCandidateEdges(runId: String, edges: List<CollectorCandidateEdge>) {
        if (edges.isEmpty()) return
        val ops = edges.flatMap { edge ->
            val edgeId = CollectorCandidateEdgeRowMapper.edgeId(runId, edge)
            listOf(upsert(runId, edgeId, "dice:TraceEdge", CollectorCandidateEdgeRowMapper.edgeBindMap(runId, edge), emptyMap())) +
                edge.signals.map { signal ->
                    val row = CollectorCandidateEdgeRowMapper.signalBindMap(runId, edge, signal)
                    upsert(runId, row.getValue("id").toString(), "dice:TraceSignal", row, mapOf("dice:edgeId" to edgeId))
                }
        }
        sparql.update(D.PREFIXES + ops.joinToString(" ;\n"))
    }

    override fun recordComponents(runId: String, components: List<CollectorComponent>) {
        if (components.isEmpty()) return
        sparql.update(
            D.PREFIXES + components.joinToString(" ;\n") {
                upsert(runId, CollectorComponentRowMapper.componentId(runId, it), "dice:TraceComponent", CollectorComponentRowMapper.bindMap(runId, it), emptyMap())
            },
        )
    }

    override fun recordDecision(runId: String, decision: CollectorDecision) {
        val decisionId = CollectorDecisionRowMapper.decisionId(runId, decision)
        val ops = listOf(
            upsert(
                runId, decisionId, "dice:TraceDecision", CollectorDecisionRowMapper.bindMap(runId, decision),
                mapOf("dice:survivorId" to decision.survivorId),
                extra = "dice:createdAt ${D.nt(D.dateTime(Instant.now()))}",
            ),
        ) + decision.retired.map { retired ->
            val row = CollectorDecisionRowMapper.retiredBindMap(runId, decision, retired)
            upsert(runId, row.getValue("id").toString(), "dice:TraceRetired", row, mapOf("dice:decisionId" to decisionId, "dice:propositionId" to retired.propositionId))
        }
        sparql.update(D.PREFIXES + ops.joinToString(" ;\n"))
    }

    override fun deleteTracesForContext(contextId: ContextId) {
        sparql.update(
            D.PREFIXES + "DELETE { GRAPH $G { ?n ?p ?o } } WHERE { GRAPH $G { ?n dice:contextId ${D.nt(D.str(contextId.value))} ; ?p ?o } }",
        )
        logger.info("Deleted collector traces for context {}", contextId.value)
    }

    // ---- reads ----

    override fun findEdgesByRun(runId: String): List<CollectorCandidateEdge> {
        val signals = rows("dice:TraceSignal", "?n dice:runId ${D.nt(D.str(runId))} ; dice:edgeId ?key .")
            .mapNotNull { (key, row) -> read("signal") { key!! to CollectorCandidateEdgeRowMapper.signalFromRow(row) } }
            .groupBy({ it.first }, { it.second })
        return rows("dice:TraceEdge", "?n dice:runId ${D.nt(D.str(runId))} ; dice:id ?key .").mapNotNull { (id, row) ->
            read("edge") { CollectorCandidateEdgeRowMapper.fromRow(row, signals[id].orEmpty()) }
        }
    }

    override fun findDecisionsByRun(runId: String): List<CollectorDecision> =
        rows("dice:TraceDecision", "?n dice:runId ${D.nt(D.str(runId))} ; dice:id ?key .").mapNotNull { (id, row) ->
            read("decision") { CollectorDecisionRowMapper.fromRow(row, retiredFor(id!!)) }
        }

    override fun findDecisionForProposition(propositionId: String): CollectorDecision? {
        val bySurvivor = rows("dice:TraceDecision", "?n dice:survivorId ${D.nt(D.str(propositionId))} ; dice:id ?key .").firstOrNull()
        val found = bySurvivor ?: rows(
            "dice:TraceDecision",
            "?n dice:id ?key . ?ret a dice:TraceRetired ; dice:propositionId ${D.nt(D.str(propositionId))} ; dice:decisionId ?key .",
        ).firstOrNull() ?: return null
        return read("decision") { CollectorDecisionRowMapper.fromRow(found.second, retiredFor(found.first!!)) }
    }

    override fun findDecisionRetiring(propositionId: String): CollectorDecision? {
        val found = rows(
            "dice:TraceDecision",
            "?n dice:id ?key ; dice:createdAt ?created . ?ret a dice:TraceRetired ; dice:propositionId ${D.nt(D.str(propositionId))} ; dice:decisionId ?key .",
            "ORDER BY DESC(?created) DESC(?key) LIMIT 1",
        ).firstOrNull() ?: return null
        return read("decision") { CollectorDecisionRowMapper.fromRow(found.second, retiredFor(found.first!!)) }
    }

    private fun retiredFor(decisionId: String): List<RetiredProposition> =
        rows("dice:TraceRetired", "?n dice:decisionId ${D.nt(D.str(decisionId))} .").mapNotNull { (_, row) ->
            read("retired") { CollectorDecisionRowMapper.retiredFromRow(row) }
        }

    // ---- machinery ----

    /** Replaces node [id] with [row], stamped with its run's context; writes nothing for an unknown run. */
    private fun upsert(runId: String, id: String, type: String, row: Map<String, Any?>, keys: Map<String, String>, extra: String? = null): String {
        val s = D.nt(Records.iri("trace", id))
        val fields = buildList {
            add("a $type")
            add("dice:id ${D.nt(D.str(id))}")
            add("dice:runId ${D.nt(D.str(runId))}")
            add("dice:contextId ?ctx")
            keys.forEach { (p, v) -> add("$p ${D.nt(D.str(v))}") }
            extra?.let(::add)
            add("dice:row ${D.nt(D.json(Rows.toJson(row)))}")
        }.joinToString(" ; ")
        return "DELETE { GRAPH $G { $s ?p ?o } } INSERT { GRAPH $G { $s $fields } } " +
            "WHERE { GRAPH $G { ${D.nt(runIri(runId))} dice:contextId ?ctx } OPTIONAL { GRAPH $G { $s ?p ?o } } }"
    }

    /** `(key, row)` pairs for nodes of [type] matching [pattern], which may bind `?key`. */
    private fun rows(type: String, pattern: String, modifiers: String = "ORDER BY ?id"): List<Pair<String?, Map<String, Any?>>> =
        sparql.select(
            D.PREFIXES + "SELECT DISTINCT ?id ?key ?row WHERE { GRAPH $G { ?n a $type ; dice:id ?id ; dice:row ?row . $pattern } } $modifiers",
        ).map { it.getLiteral("key")?.string to Rows.fromJson(it.getLiteral("row").lexicalForm) }

    private fun <T> read(what: String, block: () -> T): T? =
        runCatching(block).onFailure { logger.warn("Skipping unreadable collector trace {} row: {}", what, it.message) }.getOrNull()

    private fun runIri(runId: String) = Records.iri("trace-run", runId)

    private companion object {
        val G = D.nt(NodeFactory.createURI("urn:dice:collector-trace"))
    }
}
