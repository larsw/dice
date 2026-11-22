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

import com.embabel.dice.common.DiceEventListener
import com.embabel.dice.common.ExtractionRunTransitioned
import com.embabel.dice.proposition.extraction.ExtractionInvocationRecord
import com.embabel.dice.proposition.extraction.ExtractionRun
import com.embabel.dice.proposition.extraction.ExtractionRunConflictException
import com.embabel.dice.proposition.extraction.ExtractionRunKey
import com.embabel.dice.proposition.extraction.ExtractionRunNotFoundException
import com.embabel.dice.proposition.extraction.ExtractionRunStatus
import com.embabel.dice.proposition.extraction.ExtractionRunStore
import com.embabel.dice.proposition.extraction.ExtractionRunTransition
import com.embabel.dice.proposition.extraction.ExtractionRunTransitionOutcome
import com.embabel.dice.proposition.extraction.ExtractionRunTransitionResult
import com.embabel.dice.storage.ExtractionInvocationRowMapper
import com.embabel.dice.storage.ExtractionRunRowMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import org.apache.jena.graph.NodeFactory
import org.apache.jena.query.QuerySolution
import org.jetbrains.annotations.ApiStatus
import org.slf4j.LoggerFactory
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ThreadLocalRandom
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Extraction runs in the named graph `urn:dice:extraction-runs`, one node per run.
 *
 * The node keeps the run's header and its invocation rows (encoded with the Neo4j backend's own row
 * mappers), its terminal write's fingerprint once it has ended, typed triples for the paged reads, and a
 * write token. Every write reads the node, decides in Kotlin exactly as the in-memory store decides
 * (header versioning, the fixed lineage and start, terminal-attempt replay, terminal-write replay), and
 * replaces the node only if the token is still the one it read. A write that lost a race reads again and
 * decides again, so concurrent writers serialise without a lock, across JVMs.
 *
 * A transition that applies announces [ExtractionRunTransitioned] after the write has landed; a replay
 * stays silent.
 */
@ApiStatus.Experimental
class SparqlExtractionRunStore @JvmOverloads constructor(
    private val sparql: SparqlConnector,
    private val listener: DiceEventListener = DiceEventListener.DEV_NULL,
) : ExtractionRunStore {

    private val logger = LoggerFactory.getLogger(SparqlExtractionRunStore::class.java)

    private class Stored(
        val run: ExtractionRun,
        val token: String,
        val terminalFingerprint: String?,
    )

    // ---- writes ----

    override fun save(run: ExtractionRun): ExtractionRun {
        require(run.status == ExtractionRunStatus.RUNNING) {
            "save records a running run; ${run.status} is terminal and belongs to transition()"
        }
        require(run.finishedAt == null) { "a running run has not finished, so it carries no finishedAt" }
        val key = run.key()
        return writeLoop(key) { stored ->
            if (stored == null) {
                require(run.version == 0L) {
                    "a run's first save must name version 0, the version a run nobody has saved yet carries; " +
                        "this one names ${run.version}"
                }
                return@writeLoop Decision.Write(rebuild(run, emptyList(), 0L), null, result = null)
            }
            val current = stored.run
            if (current.status.isTerminal) {
                throw ExtractionRunConflictException(key, "already ended as ${current.status} and cannot be re-opened by a save")
            }
            if (current.lineage != run.lineage) {
                throw ExtractionRunConflictException(key, "stored lineage differs from the one being saved; lineage is fixed at insert")
            }
            if (current.startedAt != run.startedAt) {
                throw ExtractionRunConflictException(key, "stored startedAt differs from the one being saved; a run starts once")
            }
            val candidate = rebuild(run, current.invocations, current.version)
            if (candidate == current) return@writeLoop Decision.Done(current)
            if (run.version != current.version) {
                throw ExtractionRunConflictException(
                    key,
                    "the header was read at version ${run.version}; the store is now at ${current.version}. " +
                        "Read the run again with findRun and rebuild this save on what it holds now",
                )
            }
            Decision.Write(rebuild(run, current.invocations, current.version + 1), stored.terminalFingerprint, result = null)
        }.first
    }

    override fun recordInvocation(key: ExtractionRunKey, record: ExtractionInvocationRecord): ExtractionRun =
        writeLoop(key) { stored ->
            val current = stored?.run ?: throw ExtractionRunNotFoundException(key)
            if (current.status.isTerminal) {
                throw ExtractionRunConflictException(
                    key,
                    "already ended as ${current.status}; its invocation records are part of how it ended",
                )
            }
            val existing = current.invocations.find { it.id == record.id }
            val invocations = when {
                existing == null -> current.invocations + record
                existing.outcome.isTerminal &&
                    ExtractionInvocationRowMapper.fingerprint(existing) != ExtractionInvocationRowMapper.fingerprint(record) ->
                    throw ExtractionRunConflictException(
                        key,
                        "${existing.id} already ended as ${existing.outcome}; once an attempt is terminal only an " +
                            "identical write replays, and this one differs",
                    )
                else -> current.invocations.map { if (it.id == record.id) record else it }
            }
            // The version tracks header writes only.
            Decision.Write(rebuild(current, invocations, current.version), stored.terminalFingerprint, result = null)
        }.first

    override fun transition(key: ExtractionRunKey, transition: ExtractionRunTransition): ExtractionRunTransitionResult {
        val (run, result) = writeLoop(key) { stored ->
            val current = stored?.run ?: throw ExtractionRunNotFoundException(key)
            if (current.status.isTerminal) {
                if (stored.terminalFingerprint != transition.fingerprint) {
                    throw ExtractionRunConflictException(
                        key,
                        "already ended as ${current.status} under a different terminal write; this one claims ${transition.status}",
                    )
                }
                Decision.Done(current, ExtractionRunTransitionResult(current, ExtractionRunTransitionOutcome.REPLAYED))
            } else {
                val terminal = transition.applyTo(current)
                Decision.Write(terminal, transition.fingerprint, ExtractionRunTransitionResult(terminal, ExtractionRunTransitionOutcome.APPLIED))
            }
        }
        val outcome = result!!
        if (outcome.isApplied) {
            try {
                listener.onEvent(ExtractionRunTransitioned(run))
            } catch (t: Throwable) {
                logger.error("DiceEventListener threw announcing the transition for run {}", key, t)
            }
        }
        return outcome
    }

    private sealed interface Decision {
        class Write(val run: ExtractionRun, val terminalFingerprint: String?, val result: ExtractionRunTransitionResult?) : Decision
        class Done(val run: ExtractionRun, val result: ExtractionRunTransitionResult? = null) : Decision
    }

    /** Read, decide, write if unchanged since the read; again on a lost race. */
    private fun writeLoop(key: ExtractionRunKey, decide: (Stored?) -> Decision): Pair<ExtractionRun, ExtractionRunTransitionResult?> {
        repeat(MAX_ATTEMPTS) { attempt ->
            val stored = load(key)
            when (val decision = decide(stored)) {
                is Decision.Done -> return decision.run to decision.result
                is Decision.Write -> if (replace(key, stored?.token, decision.run, decision.terminalFingerprint)) {
                    return decision.run to decision.result
                }
            }
            Thread.sleep(ThreadLocalRandom.current().nextLong(1L shl minOf(attempt, 6)))
        }
        throw ExtractionRunConflictException(key, "kept changing under concurrent writers; gave up after $MAX_ATTEMPTS attempts")
    }

    /** Replaces the node if its token is still [expected] (or, with null, if there is no node). */
    private fun replace(key: ExtractionRunKey, expected: String?, run: ExtractionRun, terminalFingerprint: String?): Boolean {
        val s = D.nt(iri(key))
        val token = UUID.randomUUID().toString()
        val header = ExtractionRunRowMapper.headerBindMap(run) +
            mapOf("contextId" to key.contextId.value, "runId" to key.runRef.runId, "version" to run.version)
        val fields = buildList {
            add("a dice:ExtractionRun")
            add("dice:contextId ${D.nt(D.str(key.contextId.value))}")
            add("dice:runId ${D.nt(D.str(key.runRef.runId))}")
            add("dice:rootRunId ${D.nt(D.str(run.rootRef.runId))}")
            run.parentRef?.let { add("dice:parentRunId ${D.nt(D.str(it.runId))}") }
            add("dice:startedAt ${D.nt(D.dateTime(run.startedAt))}")
            add("dice:status ${D.nt(D.str(run.status.name))}")
            add("dice:row ${D.nt(D.json(Rows.toJson(header)))}")
            add("dice:invocations ${D.nt(D.json(mapper.writeValueAsString(run.invocations.map { ExtractionInvocationRowMapper.bindMap(it).filterValues { v -> v != null } })))}")
            terminalFingerprint?.let { add("dice:terminalFingerprint ${D.nt(D.str(it))}") }
            add("dice:token ${D.nt(D.str(token))}")
        }.joinToString(" ; ")
        val condition = if (expected == null) {
            "FILTER NOT EXISTS { GRAPH $G { $s dice:token ?any } }"
        } else {
            "GRAPH $G { $s dice:token ${D.nt(D.str(expected))} }"
        }
        sparql.update(
            D.PREFIXES + "DELETE { GRAPH $G { $s ?p ?o } } INSERT { GRAPH $G { $s $fields } } " +
                "WHERE { $condition OPTIONAL { GRAPH $G { $s ?p ?o } } }",
        )
        return sparql.ask(D.PREFIXES + "ASK { GRAPH $G { $s dice:token ${D.nt(D.str(token))} } }")
    }

    // ---- reads ----

    override fun findRun(key: ExtractionRunKey): ExtractionRun? = load(key)?.run

    override fun invocationsOf(key: ExtractionRunKey): List<ExtractionInvocationRecord> =
        load(key)?.run?.invocationsInPlanOrder().orEmpty()

    override fun runsInContext(contextIdValue: String, limit: Int, since: Instant?) =
        page(contextIdValue, limit, since, "")

    override fun childrenOf(contextIdValue: String, parentRunId: String, limit: Int) =
        page(contextIdValue, limit, null, "?r dice:parentRunId ${D.nt(D.str(parentRunId))} .")

    override fun runsOfRoot(contextIdValue: String, rootRunId: String, limit: Int, since: Instant?) =
        page(contextIdValue, limit, since, "?r dice:rootRunId ${D.nt(D.str(rootRunId))} .")

    override fun ancestorsOf(key: ExtractionRunKey, limit: Int): List<ExtractionRun> {
        require(limit > 0) { "limit must be positive, was $limit" }
        val start = findRun(key) ?: return emptyList()
        val walked = mutableListOf<ExtractionRun>()
        val seen = mutableSetOf(start.ref)
        var parentRef = start.parentRef
        // Scoped to the starting run's tenant: a parent that exists only elsewhere ends the walk.
        while (parentRef != null && walked.size < limit && seen.add(parentRef)) {
            val parent = findRun(ExtractionRunKey(key.contextId, parentRef)) ?: break
            walked += parent
            parentRef = parent.parentRef
        }
        return walked
    }

    private fun page(contextIdValue: String, limit: Int, since: Instant?, pattern: String): List<ExtractionRun> {
        require(limit > 0) { "limit must be positive, was $limit" }
        val sinceFilter = since?.let { "FILTER(?at >= ${D.nt(D.dateTime(it))})" } ?: ""
        return sparql.select(
            D.PREFIXES + "SELECT ?row ?inv ?token ?fp WHERE { GRAPH $G { ?r a dice:ExtractionRun ; " +
                "dice:contextId ${D.nt(D.str(contextIdValue))} ; dice:runId ?id ; dice:startedAt ?at ; dice:row ?row ; " +
                "dice:invocations ?inv ; dice:token ?token . OPTIONAL { ?r dice:terminalFingerprint ?fp } $pattern $sinceFilter } } " +
                "ORDER BY DESC(?at) ?id LIMIT $limit",
        ).map { toStored(it).run }
    }

    private fun load(key: ExtractionRunKey): Stored? = sparql.select(
        D.PREFIXES + "SELECT ?row ?inv ?token ?fp WHERE { GRAPH $G { ${D.nt(iri(key))} dice:row ?row ; dice:invocations ?inv ; " +
            "dice:token ?token . OPTIONAL { ${D.nt(iri(key))} dice:terminalFingerprint ?fp } } }",
    ).firstOrNull()?.let(::toStored)

    private fun toStored(row: QuerySolution): Stored {
        val invocations = mapper.readValue<List<Map<String, Any?>>>(row.getLiteral("inv").lexicalForm)
            .map(ExtractionInvocationRowMapper::fromRow)
        return Stored(
            run = ExtractionRunRowMapper.fromRow(Rows.fromJson(row.getLiteral("row").lexicalForm), invocations),
            token = row.getLiteral("token").string,
            terminalFingerprint = row.getLiteral("fp")?.string,
        )
    }

    private fun rebuild(run: ExtractionRun, invocations: List<ExtractionInvocationRecord>, version: Long) = ExtractionRun(
        contextId = run.contextId,
        lineage = run.lineage,
        status = run.status,
        startedAt = run.startedAt,
        finishedAt = run.finishedAt,
        profile = run.profile,
        sourceRevisions = run.sourceRevisions,
        fingerprints = run.fingerprints,
        runtime = run.runtime,
        requestedModel = run.requestedModel,
        subjectRefs = run.subjectRefs,
        experimentRef = run.experimentRef,
        cohortRef = run.cohortRef,
        replayFidelity = run.replayFidelity,
        counts = run.counts,
        invocations = invocations,
        failures = run.failures,
        version = version,
    )

    private fun iri(key: ExtractionRunKey) = Records.iri("run", key.contextId.value, key.runRef.runId)

    internal companion object {
        private const val MAX_ATTEMPTS = 64
        private val mapper = jacksonObjectMapper()

        /** The graph of extraction runs; run links point into it. */
        const val GRAPH = "urn:dice:extraction-runs"
        private val G = D.nt(NodeFactory.createURI(GRAPH))

        fun runIri(key: ExtractionRunKey) = Records.iri("run", key.contextId.value, key.runRef.runId)
    }
}
