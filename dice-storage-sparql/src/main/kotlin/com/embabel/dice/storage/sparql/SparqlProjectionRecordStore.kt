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

import com.embabel.dice.projection.lineage.ProjectionLifecycle
import com.embabel.dice.projection.lineage.ProjectionRecord
import com.embabel.dice.projection.lineage.ProjectionRecordStore
import org.apache.jena.graph.NodeFactory
import org.apache.jena.query.QuerySolution
import org.jetbrains.annotations.ApiStatus
import java.time.Instant
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Projection lineage in the named graph `urn:dice:lineage:projection`. A record's IRI is derived from its
 * natural key `(propositionId, runId, target)`, so recording the same outcome again updates it in place,
 * as the Neo4j store's `MERGE` does. Every finder is pushed into SPARQL.
 */
@ApiStatus.Experimental
class SparqlProjectionRecordStore(private val sparql: SparqlConnector) : ProjectionRecordStore {

    override fun record(record: ProjectionRecord) {
        val s = D.nt(Records.iri("projection", record.propositionId, record.runId, record.target))
        val fields = buildList {
            add("dice:propositionId ${D.nt(D.str(record.propositionId))}")
            add("dice:target ${D.nt(D.str(record.target))}")
            add("dice:runId ${D.nt(D.str(record.runId))}")
            add("dice:lifecycle ${D.nt(D.str(record.lifecycle.name))}")
            add("dice:at ${D.nt(D.dateTime(record.at))}")
            add("dice:contextId ${D.nt(D.str(record.contextId))}")
            record.targetRef?.let { add("dice:targetRef ${D.nt(D.str(it))}") }
            record.reason?.let { add("dice:reason ${D.nt(D.str(it))}") }
        }
        sparql.update(
            D.PREFIXES + "DELETE { GRAPH $G { $s ?p ?o } } WHERE { GRAPH $G { $s ?p ?o } } ;\n" +
                "INSERT DATA { GRAPH $G { $s a dice:ProjectionRecord ; ${fields.joinToString(" ; ")} } }",
        )
    }

    override fun all(): List<ProjectionRecord> = find("")
    override fun findByProposition(propositionId: String) = find("?r dice:propositionId ${D.nt(D.str(propositionId))} .")
    override fun findByTarget(target: String) = find("?r dice:target ${D.nt(D.str(target))} .")
    override fun findByContext(contextId: String) = find("?r dice:contextId ${D.nt(D.str(contextId))} .")
    override fun findByRun(runId: String) = find("?r dice:runId ${D.nt(D.str(runId))} .")
    override fun findByTargetRef(targetRef: String) = find("?r dice:targetRef ${D.nt(D.str(targetRef))} .")
    override fun findStale() = find("?r dice:lifecycle ${D.nt(D.str(ProjectionLifecycle.STALE.name))} .")

    override fun markStaleByProposition(propositionId: String): Int {
        val stale = D.nt(D.str(ProjectionLifecycle.STALE.name))
        val pattern = "?r dice:propositionId ${D.nt(D.str(propositionId))} ; dice:lifecycle ?l . FILTER(?l != $stale)"
        val targets = sparql.select(D.PREFIXES + "SELECT ?r WHERE { GRAPH $G { $pattern } }").map { D.nt(it.getResource("r").asNode()) }
        if (targets.isEmpty()) return 0
        sparql.update(
            D.PREFIXES + "DELETE { GRAPH $G { ?r dice:lifecycle ?l } } INSERT { GRAPH $G { ?r dice:lifecycle $stale } } " +
                "WHERE { VALUES ?r { ${targets.joinToString(" ")} } GRAPH $G { ?r dice:lifecycle ?l . FILTER(?l != $stale) } }",
        )
        return targets.size
    }

    private fun find(pattern: String): List<ProjectionRecord> = sparql.select(
        D.PREFIXES + "SELECT * WHERE { GRAPH $G { ?r a dice:ProjectionRecord ; dice:propositionId ?pid ; dice:target ?target ; " +
            "dice:runId ?run ; dice:lifecycle ?lifecycle ; dice:at ?at ; dice:contextId ?ctx . $pattern " +
            "OPTIONAL { ?r dice:targetRef ?ref } OPTIONAL { ?r dice:reason ?reason } } } ORDER BY ?at ?r",
    ).map(::toRecord)

    private fun toRecord(row: QuerySolution) = ProjectionRecord(
        propositionId = row.getLiteral("pid").string,
        target = row.getLiteral("target").string,
        targetRef = row.getLiteral("ref")?.string,
        lifecycle = ProjectionLifecycle.valueOf(row.getLiteral("lifecycle").string),
        runId = row.getLiteral("run").string,
        at = Instant.parse(row.getLiteral("at").lexicalForm),
        reason = row.getLiteral("reason")?.string,
        contextId = row.getLiteral("ctx").string,
    )

    private companion object {
        val G = D.nt(NodeFactory.createURI("urn:dice:lineage:projection"))
    }
}

/** IRIs for records keyed by a tuple of strings: `urn:dice:{kind}:{sha256 of the tuple}`. */
internal object Records {
    fun iri(kind: String, vararg key: String) =
        NodeFactory.createURI("urn:dice:$kind:" + sha256(key.joinToString("\u0000")))

    fun sha256(value: String): String =
        java.security.MessageDigest.getInstance("SHA-256").digest(value.toByteArray(Charsets.UTF_8))
            .joinToString("") { "%02x".format(it) }
}
