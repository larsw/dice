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
import com.embabel.dice.metamodel.DriftReport
import com.embabel.dice.metamodel.DriftReportStore
import com.embabel.dice.storage.DriftReportRowMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import org.apache.jena.graph.NodeFactory
import org.jetbrains.annotations.ApiStatus
import org.slf4j.LoggerFactory
import java.time.Instant
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Metamodel drift reports in the named graph `urn:dice:metamodel:drift`. A report is encoded with the
 * Neo4j backend's own `DriftReportRowMapper`, stored as one row literal, so both backends read the same
 * fields the same way. The natural key `(schemaName, versionHash, capturedAt, contextKey)` names the node,
 * so saving a report again updates it in place and keeps its position. Each report gets a sequence number
 * when first saved, which orders reports captured at the same instant newest-saved first.
 */
@ApiStatus.Experimental
class SparqlDriftReportStore(private val sparql: SparqlConnector) : DriftReportStore {

    private val logger = LoggerFactory.getLogger(SparqlDriftReportStore::class.java)

    override fun saveDriftReport(report: DriftReport) {
        val row = DriftReportRowMapper.bindMap(report)
        val s = D.nt(
            Records.iri("drift", report.schemaName, report.versionHash, report.capturedAt.toString(), DriftReportRowMapper.contextKeyFor(report.contextId)),
        )
        val fields = buildList {
            add("dice:schemaName ${D.nt(D.str(report.schemaName))}")
            add("dice:capturedAt ${D.nt(D.dateTime(report.capturedAt))}")
            report.contextId?.let { add("dice:contextId ${D.nt(D.str(it.value))}") }
            add("dice:row ${D.nt(D.json(Rows.toJson(row)))}")
        }.joinToString(" ; ")
        sparql.update(
            D.PREFIXES +
                "DELETE { GRAPH $G { $s ?p ?o } } INSERT { GRAPH $G { $s $fields } } " +
                "WHERE { GRAPH $G { $s dice:sequence ?seq ; ?p ?o FILTER(?p != dice:sequence && ?p != rdf:type) } } ;\n" +
                "INSERT { GRAPH $G { $s a dice:DriftReport ; dice:sequence ?next ; $fields } } " +
                "WHERE { FILTER NOT EXISTS { GRAPH $G { $s a dice:DriftReport } } " +
                "OPTIONAL { SELECT (MAX(?q) AS ?max) WHERE { GRAPH $G { ?r dice:schemaName ${D.nt(D.str(report.schemaName))} ; dice:sequence ?q } } } " +
                "BIND(COALESCE(?max, 0) + 1 AS ?next) }",
        )
    }

    override fun driftReports(schemaName: String, limit: Int, since: Instant?) = page(schemaName, limit, since, "")

    override fun globalDriftReports(schemaName: String, limit: Int, since: Instant?) =
        page(schemaName, limit, since, "FILTER NOT EXISTS { ?r dice:contextId ?anyContext }")

    override fun driftReportsInContext(schemaName: String, contextId: ContextId, limit: Int, since: Instant?) =
        page(schemaName, limit, since, "?r dice:contextId ${D.nt(D.str(contextId.value))} .")

    private fun page(schemaName: String, limit: Int, since: Instant?, scope: String): List<DriftReport> {
        require(limit > 0) { "limit must be positive, but was $limit" }
        val sinceFilter = since?.let { "FILTER(?at >= ${D.nt(D.dateTime(it))})" } ?: ""
        return sparql.select(
            D.PREFIXES + "SELECT ?row WHERE { GRAPH $G { ?r a dice:DriftReport ; dice:schemaName ${D.nt(D.str(schemaName))} ; " +
                "dice:capturedAt ?at ; dice:sequence ?seq ; dice:row ?row . $scope $sinceFilter } } " +
                "ORDER BY DESC(?at) DESC(?seq) LIMIT $limit",
        ).mapNotNull { row ->
            runCatching { DriftReportRowMapper.fromRow(Rows.fromJson(row.getLiteral("row").lexicalForm)) }
                .onFailure { logger.warn("Skipping unreadable drift report: {}", it.message) }
                .getOrNull()
        }
    }

    private companion object {
        val G = D.nt(NodeFactory.createURI("urn:dice:metamodel:drift"))
    }
}

/** A row map (strings, numbers, booleans, lists of those) as one JSON literal, and back. */
internal object Rows {
    private val mapper = jacksonObjectMapper()

    fun toJson(row: Map<String, Any?>): String = mapper.writeValueAsString(row.filterValues { it != null })

    fun fromJson(json: String): Map<String, Any?> = mapper.readValue(json)
}
