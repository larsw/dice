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

import com.embabel.dice.projection.lineage.CollectorOutcome
import com.embabel.dice.projection.lineage.CollectorRecord
import com.embabel.dice.projection.lineage.CollectorRecordStore
import com.embabel.dice.projection.lineage.CollectorRun
import com.embabel.dice.proposition.PropositionStatus
import com.embabel.dice.spi.MarkReason
import org.apache.jena.graph.NodeFactory
import org.apache.jena.query.QuerySolution
import org.jetbrains.annotations.ApiStatus
import java.time.Instant
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * The collector audit trail in the named graph `urn:dice:lineage:collector`: one node per decision, keyed
 * by `(propositionId, runId)`, and one per run, keyed by `runId`. A run gets its sequence number once, when
 * first recorded, in the same request that checks it is new, so runs list in the order they started even
 * when their clocks disagree. That is the ordering the Neo4j store keeps with its run counter.
 */
@ApiStatus.Experimental
class SparqlCollectorRecordStore(private val sparql: SparqlConnector) : CollectorRecordStore {

    override fun record(record: CollectorRecord) {
        val s = D.nt(Records.iri("collector-record", record.propositionId, record.runId))
        val fields = buildList {
            add("dice:propositionId ${D.nt(D.str(record.propositionId))}")
            add("dice:runId ${D.nt(D.str(record.runId))}")
            add("dice:reasonKey ${D.nt(D.str(record.reason.key))}")
            (record.reason as? MarkReason.Duplicate)?.let { add("dice:survivorId ${D.nt(D.str(it.survivorId))}") }
            (record.reason as? MarkReason.Custom)?.let { add("dice:reasonDescription ${D.nt(D.str(it.description))}") }
            add("dice:outcome ${D.nt(D.str(record.outcome.name))}")
            add("dice:strategyName ${D.nt(D.str(record.strategyName))}")
            add("dice:at ${D.nt(D.dateTime(record.at))}")
            record.previousStatus?.let { add("dice:previousStatus ${D.nt(D.str(it.name))}") }
            record.newStatus?.let { add("dice:newStatus ${D.nt(D.str(it.name))}") }
            record.mergedIntoId?.let { add("dice:mergedIntoId ${D.nt(D.str(it))}") }
            record.undoneAt?.let { add("dice:undoneAt ${D.nt(D.dateTime(it))}") }
        }
        // An undo stamp is sticky: a replay without one leaves the stored stamp in place.
        val keepUndo = if (record.undoneAt == null) "FILTER(?p != dice:undoneAt)" else ""
        sparql.update(
            D.PREFIXES + "DELETE { GRAPH $G { $s ?p ?o } } WHERE { GRAPH $G { $s ?p ?o } $keepUndo } ;\n" +
                "INSERT DATA { GRAPH $G { $s a dice:CollectorRecord ; ${fields.joinToString(" ; ")} } }",
        )
    }

    override fun recordRun(run: CollectorRun) {
        val s = D.nt(Records.iri("collector-run", run.runId))
        val fields = buildList {
            add("dice:startedAt ${D.nt(D.dateTime(run.startedAt))}")
            run.finishedAt?.let { add("dice:finishedAt ${D.nt(D.dateTime(it))}") }
            add("dice:dryRun ${D.nt(D.bool(run.dryRun))}")
        }.joinToString(" ; ")
        sparql.update(
            D.PREFIXES +
                // A known run: replace its fields, keep its sequence.
                "DELETE { GRAPH $G { $s dice:startedAt ?a ; dice:finishedAt ?f ; dice:dryRun ?d } } " +
                "INSERT { GRAPH $G { $s $fields } } " +
                "WHERE { GRAPH $G { $s a dice:CollectorRun OPTIONAL { $s dice:startedAt ?a } OPTIONAL { $s dice:finishedAt ?f } " +
                "OPTIONAL { $s dice:dryRun ?d } } } ;\n" +
                // A new run: the next sequence number, decided inside the same write.
                "INSERT { GRAPH $G { $s a dice:CollectorRun ; dice:runId ${D.nt(D.str(run.runId))} ; dice:sequence ?next ; $fields } } " +
                "WHERE { FILTER NOT EXISTS { GRAPH $G { $s a dice:CollectorRun } } " +
                "OPTIONAL { SELECT (MAX(?seq) AS ?max) WHERE { GRAPH $G { ?r dice:sequence ?seq } } } " +
                "BIND(COALESCE(?max, 0) + 1 AS ?next) }",
        )
    }

    override fun findRun(runId: String): CollectorRun? = runs("?r dice:runId ${D.nt(D.str(runId))} .").firstOrNull()

    override fun runs(): List<CollectorRun> = runs("")

    override fun all(): List<CollectorRecord> = records("")
    override fun findByProposition(propositionId: String) = records("?r dice:propositionId ${D.nt(D.str(propositionId))} .")
    override fun findByRun(runId: String) = records("?r dice:runId ${D.nt(D.str(runId))} .")

    private fun runs(pattern: String): List<CollectorRun> = sparql.select(
        D.PREFIXES + "SELECT * WHERE { GRAPH $G { ?r a dice:CollectorRun ; dice:runId ?run ; dice:startedAt ?start ; " +
            "dice:dryRun ?dry ; dice:sequence ?seq . $pattern OPTIONAL { ?r dice:finishedAt ?end } } } " +
            "ORDER BY ?seq COALESCE(?end, ?start) ?run",
    ).map { row ->
        CollectorRun(
            runId = row.getLiteral("run").string,
            startedAt = Instant.parse(row.getLiteral("start").lexicalForm),
            finishedAt = row.getLiteral("end")?.let { Instant.parse(it.lexicalForm) },
            dryRun = row.getLiteral("dry").boolean,
        )
    }

    private fun records(pattern: String): List<CollectorRecord> = sparql.select(
        D.PREFIXES + "SELECT * WHERE { GRAPH $G { ?r a dice:CollectorRecord ; dice:propositionId ?pid ; dice:runId ?run ; " +
            "dice:reasonKey ?reason ; dice:outcome ?outcome ; dice:strategyName ?strategy ; dice:at ?at . $pattern " +
            "OPTIONAL { ?r dice:survivorId ?survivor } OPTIONAL { ?r dice:reasonDescription ?desc } " +
            "OPTIONAL { ?r dice:previousStatus ?prev } OPTIONAL { ?r dice:newStatus ?new } " +
            "OPTIONAL { ?r dice:mergedIntoId ?merged } OPTIONAL { ?r dice:undoneAt ?undone } } } ORDER BY ?at ?r",
    ).map(::toRecord)

    private fun toRecord(row: QuerySolution): CollectorRecord {
        val key = row.getLiteral("reason").string
        return CollectorRecord(
            propositionId = row.getLiteral("pid").string,
            reason = when (key) {
                MarkReason.Stale.key -> MarkReason.Stale
                MarkReason.Duplicate.RESERVED_KEY -> MarkReason.Duplicate(row.getLiteral("survivor")?.string.orEmpty())
                else -> MarkReason.Custom(key, row.getLiteral("desc")?.string.orEmpty())
            },
            outcome = CollectorOutcome.valueOf(row.getLiteral("outcome").string),
            strategyName = row.getLiteral("strategy").string,
            runId = row.getLiteral("run").string,
            at = Instant.parse(row.getLiteral("at").lexicalForm),
            previousStatus = row.getLiteral("prev")?.let { PropositionStatus.valueOf(it.string) },
            newStatus = row.getLiteral("new")?.let { PropositionStatus.valueOf(it.string) },
            mergedIntoId = row.getLiteral("merged")?.string,
            undoneAt = row.getLiteral("undone")?.let { Instant.parse(it.lexicalForm) },
        )
    }

    private companion object {
        val G = D.nt(NodeFactory.createURI("urn:dice:lineage:collector"))
    }
}
