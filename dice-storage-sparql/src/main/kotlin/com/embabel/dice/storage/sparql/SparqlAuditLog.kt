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

import com.embabel.dice.audit.AbstractAuditLog
import com.embabel.dice.audit.AuditActorRef
import com.embabel.dice.audit.AuditAttribution
import com.embabel.dice.audit.AuditCoverageException
import com.embabel.dice.audit.AuditEntry
import com.embabel.dice.audit.AuditKind
import com.embabel.dice.audit.AuditRecord
import com.embabel.dice.audit.AuditTransactionParticipation
import com.embabel.dice.audit.AuditedProposition
import com.embabel.dice.proposition.Proposition
import com.fasterxml.jackson.annotation.JsonAutoDetect
import com.fasterxml.jackson.annotation.PropertyAccessor
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import org.apache.jena.graph.NodeFactory
import org.apache.jena.query.QuerySolution
import org.jetbrains.annotations.ApiStatus
import java.time.Clock
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ThreadLocalRandom
import java.util.function.Supplier
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * The audit log in the named graph `urn:dice:audit`: per context, one header node (cutover, baseline,
 * sequence, last recorded instant, coverage) and one node per record.
 *
 * Every mutation reads the header, decides as the in-memory log decides, and writes the new header and
 * any records in one request that applies only if the header's write token is unchanged; a lost race
 * reads again. Sequence numbers are therefore gapless and strictly increasing per context across JVMs.
 * Entries and baselines are encoded as the Neo4j log encodes them (Jackson, fields only).
 *
 * Participation is best effort: the log does not join a host transaction. `duringWrite` serialises
 * writers to one context within this JVM.
 */
@ApiStatus.Experimental
class SparqlAuditLog @JvmOverloads constructor(
    private val sparql: SparqlConnector,
    private val clock: Clock = Clock.systemUTC(),
) : AbstractAuditLog() {

    override val transactionParticipation = AuditTransactionParticipation.BEST_EFFORT

    private val stripes = Array(64) { Any() }

    private data class Header(
        val token: String?,
        val cutover: Instant?,
        val invalidFrom: Instant?,
        val lastRecordedAt: Instant?,
        val baseline: List<AuditedProposition>,
        val baselineSequence: Long,
        val sequence: Long,
    ) {
        fun nextRecordedAt(now: Instant): Instant = maxOf(now, lastRecordedAt ?: Instant.MIN, cutover ?: Instant.MIN)
    }

    override fun initializeBaseline(contextId: String, cutover: Instant, completeSnapshot: Collection<Proposition>) {
        val baseline = baselineOf(contextId, completeSnapshot)
        require(cutover <= clock.instant()) { "Audit cutover cannot be in the future" }
        mutate(contextId) { h ->
            check(h.cutover == null || (h.invalidFrom != null && cutover > h.cutover)) { "A valid audit baseline cannot be replaced" }
            check(h.lastRecordedAt == null || cutover >= h.lastRecordedAt) { "Audit cutover cannot precede existing records" }
            Change(h.copy(baseline = baseline, baselineSequence = h.sequence, cutover = cutover, invalidFrom = null), result = Unit)
        }
    }

    override fun append(contextId: String, entry: AuditEntry): AuditRecord {
        requireAppend(contextId, entry)
        return mutate(contextId) { h -> appendTo(contextId, h, entry, clearRecords = false) }
    }

    override fun eraseContext(contextId: String, actor: AuditActorRef?): AuditRecord {
        requireContext(contextId)
        return mutate(contextId) { h ->
            val records = records(contextId, 0, null)
            val previous = records.singleOrNull()
            if (h.cutover == null && previous?.entry?.kind == AuditKind.ERASURE) return@mutate Change(null, result = previous)
            val tombstone = AuditEntry(
                AuditKind.ERASURE,
                attribution = AuditAttribution(actor),
                erasedRecordCount = records.count { it.entry.kind != AuditKind.ERASURE }.toLong(),
                erasedBaselineCount = h.baseline.size.toLong(),
            )
            appendTo(contextId, h.copy(cutover = null, baseline = emptyList(), invalidFrom = null), tombstone, clearRecords = true)
        }
    }

    override fun <T> duringWrite(contextId: String, action: Supplier<T>): T {
        requireContext(contextId)
        return synchronized(stripes[Math.floorMod(contextId.hashCode(), stripes.size)]) { action.get() }
    }

    override fun <T> duringPropositionCreations(contextId: String, propositionIds: Collection<String>, action: Supplier<T>): T =
        duringWrite(contextId, action)

    override fun invalidateCoverage(contextId: String) {
        requireContext(contextId)
        mutate(contextId) { h -> if (h.token == null) Change(null, result = Unit) else Change(h.copy(invalidFrom = h.cutover), result = Unit) }
    }

    override fun history(contextId: String, propositionId: String): List<AuditRecord> {
        requireContext(contextId)
        require(propositionId.isNotBlank())
        return readRecords(contextId, "?r dice:propositionId ${D.nt(D.str(propositionId))} .", "")
    }

    override fun query(contextId: String, afterSequence: Long, limit: Int): List<AuditRecord> {
        requirePage(contextId, afterSequence, limit)
        return records(contextId, afterSequence, limit)
    }

    override fun timeline(contextId: String): AuditTimeline {
        val h = header(contextId)
        if (h.token == null || h.cutover == null) {
            return AuditTimeline(null, null, clock.instant(), 0, 0, emptyList(), emptyList())
        }
        return AuditTimeline(
            h.cutover, h.invalidFrom, h.nextRecordedAt(clock.instant()), h.baselineSequence, h.sequence, h.baseline,
            records(contextId, h.baselineSequence, null),
        )
    }

    // ---- machinery ----

    private class Change<T>(val header: Header?, val records: List<AuditRecord> = emptyList(), val clearRecords: Boolean = false, val result: T)

    private fun appendTo(contextId: String, h: Header, entry: AuditEntry, clearRecords: Boolean): Change<AuditRecord> {
        val at = h.nextRecordedAt(clock.instant())
        val record = AuditRecord(contextId, Math.addExact(h.sequence, 1), at, entry)
        return Change(h.copy(sequence = record.sequence, lastRecordedAt = at), listOf(record), clearRecords, record)
    }

    /** Read the header, decide, write it back if unchanged since the read; again on a lost race. */
    private fun <T> mutate(contextId: String, decide: (Header) -> Change<T>): T {
        repeat(MAX_ATTEMPTS) { attempt ->
            val h = header(contextId)
            val change = decide(h)
            val next = change.header ?: return change.result
            if (write(contextId, h.token, next, change.records, change.clearRecords)) return change.result
            Thread.sleep(ThreadLocalRandom.current().nextLong(1L shl minOf(attempt, 6)))
        }
        throw IllegalStateException("Audit context $contextId kept changing; gave up after $MAX_ATTEMPTS attempts")
    }

    private fun write(contextId: String, expected: String?, h: Header, records: List<AuditRecord>, clearRecords: Boolean): Boolean {
        val s = D.nt(headerIri(contextId))
        val token = D.nt(D.str(UUID.randomUUID().toString()))
        val ctx = D.nt(D.str(contextId))
        val fields = buildList {
            add("a dice:AuditContext")
            add("dice:contextId $ctx")
            add("dice:token $token")
            add("dice:sequence ${D.nt(D.long(h.sequence))}")
            add("dice:baselineSequence ${D.nt(D.long(h.baselineSequence))}")
            add("dice:baseline ${D.nt(D.json(mapper.writeValueAsString(h.baseline)))}")
            h.cutover?.let { add("dice:cutover ${D.nt(D.dateTime(it))}") }
            h.invalidFrom?.let { add("dice:invalidFrom ${D.nt(D.dateTime(it))}") }
            h.lastRecordedAt?.let { add("dice:lastRecordedAt ${D.nt(D.dateTime(it))}") }
        }.joinToString(" ; ")
        val condition = expected?.let { "GRAPH $G { $s dice:token ${D.nt(D.str(it))} }" }
            ?: "FILTER NOT EXISTS { GRAPH $G { $s dice:token ?any } }"
        val claimed = "GRAPH $G { $s dice:token $token }"
        val ops = buildList {
            add("DELETE { GRAPH $G { $s ?p ?o } } INSERT { GRAPH $G { $s $fields } } WHERE { $condition OPTIONAL { GRAPH $G { $s ?p ?o } } }")
            if (clearRecords) {
                add("DELETE { GRAPH $G { ?r ?a ?b } } WHERE { $claimed GRAPH $G { ?r a dice:AuditRecord ; dice:contextId $ctx ; ?a ?b } }")
            }
            records.forEach { r ->
                val ri = D.nt(Records.iri("audit-record", contextId, r.sequence.toString()))
                val pid = r.entry.propositionId?.let { " ; dice:propositionId ${D.nt(D.str(it))}" } ?: ""
                add(
                    "INSERT { GRAPH $G { $ri a dice:AuditRecord ; dice:contextId $ctx ; dice:sequence ${D.nt(D.long(r.sequence))} ; " +
                        "dice:recordedAt ${D.nt(D.dateTime(r.recordedAt))} ; dice:payload ${D.nt(D.json(mapper.writeValueAsString(r.entry)))}$pid } } " +
                        "WHERE { $claimed }",
                )
            }
        }
        sparql.update(D.PREFIXES + ops.joinToString(" ;\n"))
        return sparql.ask(D.PREFIXES + "ASK { $claimed }")
    }

    private fun header(contextId: String): Header {
        val s = D.nt(headerIri(contextId))
        val row = sparql.select(
            D.PREFIXES + "SELECT * WHERE { GRAPH $G { $s dice:token ?token ; dice:sequence ?seq ; dice:baselineSequence ?bseq ; dice:baseline ?baseline " +
                "OPTIONAL { $s dice:cutover ?cutover } OPTIONAL { $s dice:invalidFrom ?invalid } OPTIONAL { $s dice:lastRecordedAt ?last } } }",
        ).firstOrNull() ?: return Header(null, null, null, null, emptyList(), 0, 0)
        val baseline: List<AuditedProposition> = mapper.readValue(row.getLiteral("baseline").lexicalForm)
        return Header(
            token = row.getLiteral("token").string,
            cutover = row.instant("cutover"),
            invalidFrom = row.instant("invalid"),
            lastRecordedAt = row.instant("last"),
            baseline = baseline,
            baselineSequence = row.getLiteral("bseq").long,
            sequence = row.getLiteral("seq").long,
        )
    }

    private fun records(contextId: String, after: Long, limit: Int?): List<AuditRecord> =
        readRecords(contextId, "FILTER(?seq > $after)", limit?.let { "LIMIT $it" } ?: "")

    private fun readRecords(contextId: String, pattern: String, limit: String): List<AuditRecord> =
        sparql.select(
            D.PREFIXES + "SELECT ?seq ?at ?payload ?pid WHERE { GRAPH $G { ?r a dice:AuditRecord ; dice:contextId ${D.nt(D.str(contextId))} ; " +
                "dice:sequence ?seq ; dice:recordedAt ?at ; dice:payload ?payload . OPTIONAL { ?r dice:propositionId ?pid } $pattern } } " +
                "ORDER BY ?seq $limit",
        ).map { row ->
            val record = AuditRecord(contextId, row.getLiteral("seq").long, Instant.parse(row.getLiteral("at").lexicalForm), mapper.readValue(row.getLiteral("payload").lexicalForm))
            if (record.propositionId != row.getLiteral("pid")?.string ||
                (record.before != null && record.before?.contextId != contextId) ||
                (record.after != null && record.after?.contextId != contextId)
            ) throw AuditCoverageException()
            record
        }

    private fun QuerySolution.instant(name: String): Instant? = getLiteral(name)?.let { Instant.parse(it.lexicalForm) }

    private fun headerIri(contextId: String) = Records.iri("audit-context", contextId)

    private companion object {
        const val MAX_ATTEMPTS = 64
        val G = D.nt(NodeFactory.createURI("urn:dice:audit"))
        val mapper = jacksonObjectMapper().findAndRegisterModules()
            .setVisibility(PropertyAccessor.GETTER, JsonAutoDetect.Visibility.NONE)
            .setVisibility(PropertyAccessor.IS_GETTER, JsonAutoDetect.Visibility.NONE)
            .setVisibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY)
    }
}
