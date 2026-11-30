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
import com.embabel.agent.rag.service.RetrievableIdentifier
import com.embabel.common.ai.model.EmbeddingService
import com.embabel.common.core.types.SimilarityResult
import com.embabel.common.core.types.TextSimilaritySearchRequest
import com.embabel.common.core.types.ZeroToOne
import com.embabel.agent.rag.service.Cluster
import com.embabel.dice.proposition.GraphQueryCapable
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.PropositionPersistenceResult
import com.embabel.dice.proposition.PropositionReembedIncompleteException
import com.embabel.dice.proposition.PropositionReembedReport
import com.embabel.dice.proposition.PropositionQuery
import com.embabel.dice.proposition.PropositionQuery.OrderBy
import com.embabel.dice.proposition.PropositionRepository
import com.embabel.dice.proposition.PropositionStatus
import com.embabel.dice.proposition.PropositionStoreType
import com.embabel.dice.proposition.ProvenanceSubtractionCapable
import com.embabel.dice.proposition.SourceRevisionQueryCapable
import com.embabel.dice.provenance.ConnectorRef
import com.embabel.dice.provenance.ContentAddressedLocator
import com.embabel.dice.provenance.FileLocator
import com.embabel.dice.provenance.ProvenanceEntry
import com.embabel.dice.provenance.ProvenanceEvidenceKey
import com.embabel.dice.provenance.SourceLocator
import com.embabel.dice.provenance.SourceRevisionRef
import com.embabel.dice.provenance.UriLocator
import com.embabel.dice.audit.AuditAccessTouch
import com.embabel.dice.audit.AuditCanonicalLookup
import com.embabel.dice.query.graph.GraphNeighborhood
import com.embabel.dice.store.CapabilityReporting
import com.embabel.dice.store.FilteredVectorSearch
import com.embabel.dice.store.ScopedReads
import com.embabel.dice.store.SimilarityScore
import com.embabel.dice.store.StoreCapabilities
import com.embabel.dice.store.StoreCapability
import com.embabel.dice.store.VectorMatch
import com.embabel.dice.store.VectorSearchRequest
import com.embabel.dice.query.graph.GraphPath
import com.embabel.dice.query.graph.PropositionLineage
import com.embabel.dice.query.graph.RelatedEntity
import org.apache.jena.graph.Node
import org.jetbrains.annotations.ApiStatus
import org.slf4j.LoggerFactory
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * A [PropositionRepository] over a SPARQL 1.1/1.2 store — Apache Jena Fuseki over HTTP, or an in-process
 * Jena dataset — with native entity-graph queries ([GraphQueryCapable]).
 *
 * **Layout.** Each context's propositions live in their own named graph (see [DiceRdf]). A proposition is a
 * node with typed triples for everything a query touches, plus a JSON snapshot used for hydration. Mentions
 * resolve to shared entity IRIs, which the projected entity graph (see [SparqlGraphRelationshipPersister])
 * uses too, so the two join in plain SPARQL.
 *
 * **Writes.** Every save is one SPARQL Update request, so one write transaction:
 * - the node and its mentions are *replaced* (authoritative), and
 * - provenance entries are *added* (append-only evidence): an entry already held is left alone, and a save
 *   that carries fewer entries never drops any. [setProvenance] and [clearProvenance] replace evidence
 *   deliberately, in the same single request as the node write.
 *
 * **Exact-text dedup.** A new proposition whose `(contextId, text)` is already stored is not inserted: the
 * insert is conditional (`FILTER NOT EXISTS`) inside the same request, and the store admits one writer at a
 * time, so two writers racing the same fact — in one JVM or several — converge on one node without a lock
 * or a uniqueness constraint. The loser's evidence is merged onto the winner, and the winner is returned.
 * An update to an id already stored always writes to that id.
 *
 * **Queries.** [PropositionQuery] is compiled to SPARQL ([PropositionQueryCompiler]); only effective
 * confidence is evaluated after hydration.
 *
 * **Vector search** is brute force: the store returns the candidates' embeddings and similarity is scored in
 * this process. Jena has no vector index; see the design note for the options.
 */
@ApiStatus.Experimental
class SparqlPropositionRepository @JvmOverloads constructor(
    private val sparql: SparqlConnector,
    private val embeddingService: EmbeddingService? = null,
    /**
     * Evaluate effective confidence inside SPARQL (needs the XPath `math:exp` and `fn:days-from-duration`
     * functions, which Jena implements). Off, it is evaluated in Kotlin on the loaded candidates.
     */
    private val decayInQuery: Boolean = true,
    /**
     * An optional nearest-neighbour index beside the store. It only proposes candidates; every result is
     * checked against the query in SPARQL and scored from the stored vector, so the store stays the system
     * of record. Without one, similarity search scans the filtered candidates exactly.
     */
    private val vectorIndex: PropositionVectorIndex? = null,
) : PropositionRepository, GraphQueryCapable, SourceRevisionQueryCapable, ProvenanceSubtractionCapable,
    FilteredVectorSearch, CapabilityReporting {

    private val logger = LoggerFactory.getLogger(SparqlPropositionRepository::class.java)

    /** The index this repository writes to: none when the store keeps its own index in step. */
    private val writableIndex: PropositionVectorIndex? = vectorIndex?.takeUnless { it.maintainedByStore }

    /** Insertion order of provenance entries; monotonic per process, ordered across processes by time. */
    private val provenanceSeq = AtomicLong(System.currentTimeMillis() * 1000)

    override val storeType: PropositionStoreType get() = PropositionStoreType.STORED

    override val luceneSyntaxNotes: String get() = "no lucene support"

    override val supportsVector: Boolean get() = embeddingService != null

    /**
     * Filtered similarity search is declared only with an embedding service. Scoring is exact and runs on
     * the filtered candidates, so the filter always applies before the cut to K.
     */
    override val capabilities: StoreCapabilities
        get() = if (embeddingService != null) StoreCapabilities.of(StoreCapability.FILTERED_VECTOR_SEARCH) else StoreCapabilities.of()

    /** Canonical lookup and access refresh for the opted-in audit wrapper, as the Neo4j repository supplies. */
    @ApiStatus.Experimental
    fun auditCanonicalLookup(): AuditCanonicalLookup = object : AuditCanonicalLookup, AuditAccessTouch {
        override fun findAuditCanonicalId(input: Proposition): String? =
            if (input.text.isBlank()) null
            else duplicateIds(input.contextId.value, input.text).firstOrNull { it != input.id }

        override fun touchAccessedInWrite(contextId: String, propositionIds: Collection<String>) {
            val inContext = existingIds(propositionIds.toList()).filter { id -> findById(id)?.contextId?.value == contextId }
            touchAccessed(inContext)
        }
    }

    /**
     * Graph-expanded retrieval through jena-graphrag's `gr:ppr`, for a store serving the graph profile
     * [profile] ([SparqlGraphRag.PROFILE_TURTLE]). Needs an embedding service.
     */
    @ApiStatus.Experimental
    @JvmOverloads
    fun graphRag(profile: String = SparqlGraphRag.DEFAULT_PROFILE): SparqlGraphRag {
        val e = checkNotNull(embeddingService) { "Graph retrieval embeds the question, so it needs an embedding service" }
        return SparqlGraphRag(sparql, { text: String -> e.embed(text) }, ::hydrate, profile)
    }

    /** Query, count, keyword match and (with an embedding service) similarity search held to a scope and a budget. */
    @ApiStatus.Experimental
    fun scopedReads(): ScopedReads = SparqlScopedReads(sparql, ::hydrate, embeddingService?.let { e -> { text: String -> e.embed(text) } }, decayInQuery)

    override fun findNearest(request: VectorSearchRequest): List<VectorMatch> {
        val embedder = embeddingService ?: throw UnsupportedOperationException("This store was built without an embedding service")
        val compiled = compiler(request.filter.copy(limit = null, orderBy = OrderBy.NONE))
        val query = embedder.embed(request.text)
        if (query.all { it == 0f }) return emptyList()
        val asOf = request.filter.effectiveConfidenceAsOf ?: Instant.now()
        val scored = nearest(compiled, request.filter.contextId?.let { setOf(it.value) }, query, request.topK, asOf) { vectors ->
            vectors.mapNotNull { (id, v) ->
                val score = SparqlScopedReads.cosineOrNull(query, v) ?: return@mapNotNull null
                if (request.minScore != null && score < request.minScore!!) null else id to score
            }
        }.sortedWith(compareByDescending<Pair<String, SimilarityScore>> { it.second }.thenBy { it.first })
            .take(request.topK)
        val byId = hydrate(scored.map { it.first })
        return scored.mapNotNull { (id, score) -> byId[id]?.let { VectorMatch.of(it, score) } }
    }

    /**
     * Candidates for a similarity search, scored by [score]: from [vectorIndex] when there is one and its
     * candidates suffice, otherwise from an exact scan of everything the query admits.
     *
     * An index the repository writes to is used only while it is in step with the store for [contexts] (same
     * entry count); an index the store maintains is trusted to be. Either is
     * asked for [OVERFETCH] times [k] neighbours within [contexts]; those are checked against
     * the whole query in SPARQL. The result is the exact scan's result whenever the index's neighbour order
     * is exact: either the index returned fewer than it was asked for (it holds no more in scope, so every
     * admissible proposition was considered), or at least [k] candidates survived (any admissible
     * proposition nearer than the k-th survivor is among the neighbours). Otherwise it falls back to the scan.
     */
    private fun <T> nearest(
        compiled: PropositionQueryCompiler,
        contexts: Set<String>?,
        query: FloatArray,
        k: Int,
        asOf: Instant,
        score: (Map<String, FloatArray>) -> List<T>,
    ): List<T> {
        val index = vectorIndex
        if (index != null && (index.maintainedByStore || inStep(index, contexts))) {
            val page = k * OVERFETCH
            val ids = try {
                index.nearest(query, contexts, page)
            } catch (e: RuntimeException) {
                logger.warn("Vector index search failed; scanning instead", e)
                null
            }
            if (ids != null) {
                val surviving = score(admitted(compiled, asOf, ids))
                if (ids.size < page || surviving.size >= k) return surviving
                logger.debug("Vector index candidates insufficient ({} of {}); scanning", surviving.size, k)
            }
        }
        return score(admitted(compiled, asOf, null))
    }

    /** Whether [index] holds as many entries for [contexts] as the store holds embedded propositions there. */
    private fun inStep(index: PropositionVectorIndex, contexts: Set<String>?): Boolean {
        val scope = contexts?.let { cs -> "VALUES ?g { ${cs.joinToString(" ") { D.nt(D.contextGraph(it)) }} } " } ?: ""
        val stored = sparql.select("${D.PREFIXES}SELECT (COUNT(DISTINCT ?p) AS ?n) WHERE { $scope GRAPH ?g { ?p dice:embedding ?e } }")
            .firstOrNull()?.getLiteral("n")?.int ?: 0
        val indexed = index.count(contexts)
        if (stored != indexed) {
            logger.warn("Vector index holds {} entries where the store holds {}; scanning instead. Rebuild it with rebuildVectorIndex()", indexed, stored)
        }
        return stored == indexed
    }

    /** Stored vectors of the propositions the query admits, among [ids] when given. */
    private fun admitted(compiled: PropositionQueryCompiler, asOf: Instant, ids: List<String>?): Map<String, FloatArray> {
        if (ids != null && ids.isEmpty()) return emptyMap()
        val restrict = ids?.let { "VALUES ?p { ${values(it)} } " } ?: ""
        val vectors = sparql.select(
            "${D.PREFIXES}SELECT ?p ?emb WHERE { $restrict${compiled.pattern()} GRAPH ?eg { ?p dice:embedding ?emb } }",
        ).associate { D.propositionIdOf(it.getResource("p").uri) to VectorCodec.decode(it.getLiteral("emb").lexicalForm) }
        if (!compiled.hasResidual) return vectors
        val keep = hydrate(vectors.keys.toList()).values.filter { compiled.residualMatches(it, asOf) }.map { it.id }.toSet()
        return vectors.filterKeys { it in keep }
    }

    /**
     * Rebuilds [vectorIndex] from the stored vectors, for a fresh or out-of-step index. Returns the entries
     * indexed. An index the store maintains is rebuilt on the store's side (jena-vector's `VectorIndexer`),
     * so this returns 0 for it.
     */
    fun rebuildVectorIndex(): Int {
        val index = writableIndex ?: return 0
        index.clear(null)
        val entries = sparql.select("${D.PREFIXES}SELECT ?id ?ctx ?emb WHERE { GRAPH ?g { ?p dice:id ?id ; dice:contextId ?ctx ; dice:embedding ?emb } }")
            .map { Triple(it.getLiteral("id").string, it.getLiteral("ctx").string, VectorCodec.decode(it.getLiteral("emb").lexicalForm)) }
        entries.chunked(WRITE_BATCH).forEach(index::upsertAll)
        return entries.size
    }

    private fun indexAll(entries: List<Pair<Proposition, FloatArray?>>) {
        val index = writableIndex ?: return
        entries.filter { it.second == null }.forEach { index.delete(it.first.id) }
        index.upsertAll(entries.mapNotNull { (p, v) -> v?.let { Triple(p.id, p.contextId.value, it) } })
    }

    // ========================================================================
    // Writes
    //
    // Every write claims the proposition's version first: one operation replaces `dice:version` with the
    // next number and stamps a fresh `dice:lastWrite` token, and every later operation in the same request
    // runs only where that token is present. A checked write (a read-modify-write) claims only if the
    // version is still the one it read, so a write in between makes the whole request a no-op, and the
    // caller reads again and retries: the role `@NodeStamp` plays in the Neo4j backend. A plain [save] is
    // unchecked, as it is there.
    // ========================================================================

    override fun save(proposition: Proposition): Proposition {
        checkSourceIdentities(proposition.provenanceEntries)
        if (proposition.text.isBlank() || exists(proposition.id)) {
            write(proposition)
            return proposition
        }
        // A new id with non-blank text: insert only if no same-text proposition is already in the context.
        val token = newToken()
        val embedding = embed(proposition)
        sparql.update(D.PREFIXES + insertOps(proposition, token, embedding).joinToString(" ;\n"))
        if (landed(listOf(token)).isEmpty()) return resolveDuplicate(proposition)
        indexAll(listOf(proposition to embedding))
        return proposition
    }

    /**
     * Saves a batch in as few round trips as the work allows: one existence check, one embedding call, one
     * update request per [WRITE_BATCH] propositions, one read to see which inserts landed. Each proposition
     * gets exactly what [save] would give it: operations in one request run in order, so a later insert in
     * the batch sees an earlier one with the same text and deduplicates onto it.
     */
    override fun saveAllReturningCanonical(propositions: Collection<Proposition>): PropositionPersistenceResult {
        val inputs = propositions.toList()
        // The same id twice in one batch needs the second save to see the first; keep that sequential.
        if (inputs.size <= 1 || inputs.distinctBy { it.id }.size != inputs.size) return super.saveAllReturningCanonical(inputs)
        checkSourceIdentities(inputs.flatMap { it.provenanceEntries })
        val existing = existingIds(inputs.map { it.id })
        val canonical = inputs.chunked(WRITE_BATCH).flatMap { batch ->
            val embeddings = embedAll(batch)
            val tokens = batch.associate { it.id to newToken() }
            val inserting = batch.filter { it.text.isNotBlank() && it.id !in existing }.map { it.id }.toSet()
            val ops = batch.flatMap { p ->
                if (p.id in inserting) insertOps(p, tokens.getValue(p.id), embeddings[p.id])
                else writeOps(p, tokens.getValue(p.id), embeddings[p.id])
            }
            sparql.update(D.PREFIXES + ops.joinToString(" ;\n"))
            val landed = landed(inserting.map { tokens.getValue(it) })
            indexAll(batch.filter { it.id !in inserting || tokens.getValue(it.id) in landed }.map { it to embeddings[it.id] })
            batch.map { p -> if (p.id !in inserting || tokens.getValue(p.id) in landed) p else resolveDuplicate(p) }
        }
        return PropositionPersistenceResult.of(inputs, canonical)
    }

    override fun saveAll(propositions: Collection<Proposition>) {
        saveAllReturningCanonical(propositions)
    }

    /** A new proposition whose text was already stored: fold its evidence onto the stored one and return that. */
    private fun resolveDuplicate(p: Proposition): Proposition {
        val winnerId = duplicateIds(p.contextId.value, p.text).firstOrNull()
            ?: return p.also { write(it) } // the sibling was deleted in between: store ours
        logger.debug("Dedup: '{}' already stored as {} in context {}", p.text, winnerId, p.contextId)
        if (p.provenanceEntries.isEmpty()) return findById(winnerId) ?: p
        // The winner was deleted in between: store ours, as an unchecked save would.
        return addProvenance(winnerId, p.provenanceEntries) ?: p.also { write(it) }
    }

    /** Inserts [p] unless its context already holds the same text; [token] marks the insert if it lands. */
    private fun insertOps(p: Proposition, token: String, embedding: FloatArray?): List<String> {
        val s = D.nt(D.propositionIri(p.id))
        val g = D.nt(D.contextGraph(p.contextId.value))
        val data = PropositionRdfMapper.nodeTriples(p, embedding) +
            p.provenanceEntries.distinct().flatMap { provenanceTriples(p.id, it) }
        return listOf(
            "INSERT { GRAPH $g {\n${PropositionRdfMapper.block(data)}\n$s dice:version 1 ; dice:lastWrite $token .\n} } " +
                "WHERE { FILTER NOT EXISTS { GRAPH $g { ?other dice:text ${D.nt(D.str(p.text))} } } }",
        ) + sourceOps(p.provenanceEntries)
    }

    /** The tokens, among [tokens], whose write landed. */
    private fun landed(tokens: Collection<String>): Set<String> {
        if (tokens.isEmpty()) return emptySet()
        return sparql.select(
            D.PREFIXES + "SELECT ?t WHERE { VALUES ?t { ${tokens.joinToString(" ")} } GRAPH ?g { ?s dice:lastWrite ?t } }",
        ).map { D.nt(D.str(it.getLiteral("t").string)) }.toSet()
    }

    private fun newToken(): String = D.nt(D.str(UUID.randomUUID().toString()))

    private fun existingIds(ids: List<String>): Set<String> =
        ids.chunked(HYDRATE_BATCH).flatMap { batch ->
            sparql.select(D.PREFIXES + "SELECT ?p WHERE { VALUES ?p { ${values(batch)} } GRAPH ?g { ?p a dice:Proposition } }")
                .map { D.propositionIdOf(it.getResource("p").uri) }
        }.toSet()

    private fun embedAll(batch: List<Proposition>): Map<String, FloatArray> {
        val embedder = embeddingService ?: return emptyMap()
        val toEmbed = batch.filter { it.text.isNotBlank() }
        if (toEmbed.isEmpty()) return emptyMap()
        return toEmbed.map { it.id }.zip(embedder.embed(toEmbed.map { it.text })).toMap()
    }

    /**
     * Writes [p] in place of whatever its id held, in one request: node and mentions replaced, the
     * provenance [p] carries added (an entry already held is left alone). [replaceProvenance] removes every
     * entry held before; [removeProvenance] removes the named ones.
     *
     * With [expectedVersion] the write applies only if the stored version is still that one, and the
     * proposition still exists. Returns whether it applied (always true when unchecked). A true write can
     * read as false if another write lands between this one and the check; the callers' changes are
     * idempotent, so the retry that follows is harmless.
     */
    private fun write(
        p: Proposition,
        expectedVersion: Long? = null,
        replaceProvenance: Boolean = false,
        removeProvenance: Collection<ProvenanceEntry> = emptyList(),
    ): Boolean {
        val token = newToken()
        val embedding = embed(p)
        sparql.update(D.PREFIXES + writeOps(p, token, embedding, expectedVersion, replaceProvenance, removeProvenance).joinToString(" ;\n"))
        val applied = expectedVersion == null || landed(listOf(token)).isNotEmpty()
        if (applied) indexAll(listOf(p to embedding))
        return applied
    }

    /** The operations of one [write], marked with [token]. */
    private fun writeOps(
        p: Proposition,
        token: String,
        embedding: FloatArray?,
        expectedVersion: Long? = null,
        replaceProvenance: Boolean = false,
        removeProvenance: Collection<ProvenanceEntry> = emptyList(),
    ): List<String> {
        val s = D.nt(D.propositionIri(p.id))
        val g = D.nt(D.contextGraph(p.contextId.value))
        val claimed = "GRAPH $g { $s dice:lastWrite $token }"
        val check = when (expectedVersion) {
            null -> ""
            0L -> "GRAPH ?eg { $s a dice:Proposition } FILTER(!BOUND(?v))"
            else -> "GRAPH ?eg { $s a dice:Proposition } FILTER(BOUND(?v) && ?v = $expectedVersion)"
        }
        val ops = buildList {
            add(
                "DELETE { GRAPH ?vg { $s dice:version ?v } } INSERT { GRAPH $g { $s dice:version ?nv ; dice:lastWrite $token } } " +
                    "WHERE { OPTIONAL { GRAPH ?vg { $s dice:version ?v } } $check BIND(COALESCE(?v, 0) + 1 AS ?nv) }",
            )
            add("DELETE { GRAPH ?g { ?m ?mp ?mo } } WHERE { $claimed GRAPH ?g { $s dice:mention ?m . ?m ?mp ?mo } }")
            val removal = when {
                replaceProvenance -> ""
                removeProvenance.isNotEmpty() ->
                    "VALUES ?pv { ${removeProvenance.joinToString(" ") { D.nt(D.provenanceIri(p.id, ProvenanceEvidenceKey.encode(it))) }} }"
                else -> null
            }
            removal?.let {
                add("DELETE { GRAPH ?g { $s dice:derivedFrom ?pv . ?pv ?a ?b } } WHERE { $claimed $it GRAPH ?g { $s dice:derivedFrom ?pv . ?pv ?a ?b } }")
            }
            add(
                "DELETE { GRAPH ?g { $s ?pp ?po } } WHERE { $claimed GRAPH ?g { $s ?pp ?po } " +
                    "FILTER(?pp != dice:derivedFrom && ?pp != dice:version && !(?pp = dice:lastWrite && ?po = $token)) }",
            )
            // A proposition that moved context takes its evidence with it.
            add(
                "DELETE { GRAPH ?g { $s dice:derivedFrom ?pv . ?pv ?a ?b } } INSERT { GRAPH $g { $s dice:derivedFrom ?pv . ?pv ?a ?b } } " +
                    "WHERE { $claimed GRAPH ?g { $s dice:derivedFrom ?pv . ?pv ?a ?b } FILTER(?g != $g) }",
            )
            add("INSERT { GRAPH $g {\n${PropositionRdfMapper.block(PropositionRdfMapper.nodeTriples(p, embedding))}\n} } WHERE { $claimed }")
            p.provenanceEntries.distinct().forEach { entry ->
                val node = D.nt(D.provenanceIri(p.id, ProvenanceEvidenceKey.encode(entry)))
                add(
                    "INSERT { GRAPH $g {\n${PropositionRdfMapper.block(provenanceTriples(p.id, entry))}\n} } " +
                        "WHERE { $claimed FILTER NOT EXISTS { GRAPH ?any { $s dice:derivedFrom $node } } }",
                )
            }
            addAll(sourceOps(p.provenanceEntries))
        }
        return ops
    }

    private fun provenanceTriples(propositionId: String, entry: ProvenanceEntry) =
        PropositionRdfMapper.provenanceTriples(propositionId, entry, provenanceSeq.incrementAndGet()).second

    /** A change computed from the current state, written only if nothing else wrote in between. */
    private class Revision(
        val proposition: Proposition,
        val replaceProvenance: Boolean = false,
        val removeProvenance: Collection<ProvenanceEntry> = emptyList(),
    )

    /**
     * Read-modify-write with retry. [change] returns null when there is nothing to write. Returns the
     * stored result, or null when the proposition does not exist (and then writes nothing).
     */
    private fun revise(id: String, change: (Proposition) -> Revision?): Proposition? {
        repeat(MAX_REVISE_ATTEMPTS) { attempt ->
            // Version first, state second: a write in between makes the version stale, never the state.
            val version = versionOf(id) ?: return null
            val current = findById(id) ?: return null
            val revision = change(current) ?: return current
            checkSourceIdentities(revision.proposition.provenanceEntries)
            if (write(revision.proposition, version, revision.replaceProvenance, revision.removeProvenance)) {
                return findById(id)
            }
            logger.debug("Stale write to proposition {} (attempt {}); reading again", id, attempt + 1)
            Thread.sleep(java.util.concurrent.ThreadLocalRandom.current().nextLong(1L shl minOf(attempt, 6)))
        }
        throw ConcurrentModificationException("Proposition $id kept changing; gave up after $MAX_REVISE_ATTEMPTS attempts")
    }

    /** The stored version, 0 for a proposition written before versions existed, null when absent. */
    private fun versionOf(id: String): Long? {
        val row = sparql.select(
            D.PREFIXES + "SELECT ?v WHERE { GRAPH ?g { ${D.nt(D.propositionIri(id))} a dice:Proposition " +
                "OPTIONAL { ${D.nt(D.propositionIri(id))} dice:version ?v } } }",
        ).firstOrNull() ?: return null
        return row.getLiteral("v")?.long ?: 0L
    }

    /**
     * Appends evidence in one request, with no read first: adding commutes with every other write, so it
     * needs no version check and cannot starve under contention. The request bumps the version and
     * `metadataRevised` only where the proposition exists, and the entries are inserted only after that,
     * so a deleted proposition stays deleted. A concurrent checked write sees the new version and retries.
     */
    override fun addProvenance(propositionId: String, entries: List<ProvenanceEntry>): Proposition? {
        checkSourceIdentities(entries)
        val s = D.nt(D.propositionIri(propositionId))
        val token = D.nt(D.str(UUID.randomUUID().toString()))
        val now = D.nt(D.dateTime(Instant.now()))
        val ops = buildList {
            add(
                "DELETE { GRAPH ?g { $s dice:version ?v ; dice:lastWrite ?lw ; dice:metadataRevised ?mr ; dice:lastTouched ?lt } } " +
                    "INSERT { GRAPH ?g { $s dice:version ?nv ; dice:lastWrite $token ; dice:metadataRevised $now ; dice:lastTouched ?nlt } } " +
                    "WHERE { GRAPH ?g { $s a dice:Proposition ; dice:contentRevised ?cr ; dice:metadataRevised ?mr ; dice:lastTouched ?lt " +
                    "OPTIONAL { $s dice:version ?v } OPTIONAL { $s dice:lastWrite ?lw } } " +
                    "BIND(COALESCE(?v, 0) + 1 AS ?nv) BIND(IF(?cr > $now, ?cr, $now) AS ?nlt) }",
            )
            entries.distinct().forEach { entry ->
                val node = D.nt(D.provenanceIri(propositionId, ProvenanceEvidenceKey.encode(entry)))
                add(
                    "INSERT { GRAPH ?g {\n${PropositionRdfMapper.block(provenanceTriples(propositionId, entry))}\n} } " +
                        "WHERE { GRAPH ?g { $s dice:lastWrite $token } FILTER NOT EXISTS { GRAPH ?any { $s dice:derivedFrom $node } } }",
                )
            }
            addAll(sourceOps(entries))
        }
        sparql.update(D.PREFIXES + ops.joinToString(" ;\n"))
        return findById(propositionId)
    }

    override fun setProvenance(propositionId: String, entries: List<ProvenanceEntry>): Proposition? =
        revise(propositionId) { Revision(it.withProvenance(entries), replaceProvenance = true) }

    override fun clearProvenance(propositionId: String): Proposition? = setProvenance(propositionId, emptyList())

    /**
     * Takes named evidence, grounding and source ids off in one checked write: evidence another writer adds
     * meanwhile makes the write stale, so it is read again and kept. A deleted proposition stays deleted.
     */
    override fun subtractFoldedEvidence(
        propositionId: String,
        provenanceRefs: List<String>,
        grounding: Collection<String>,
        sourceIds: Collection<String>,
    ): Proposition? = revise(propositionId) { current ->
        val updated = current.withoutFoldedEvidence(grounding.toList(), provenanceRefs, sourceIds.toList())
        val unchanged = updated.grounding == current.grounding &&
            updated.provenanceEntries == current.provenanceEntries &&
            updated.sourceIds == current.sourceIds
        if (unchanged) null else Revision(updated, removeProvenance = current.provenanceEntries - updated.provenanceEntries.toSet())
    }

    /** One request for the whole batch. Bumps each version, so a checked write in flight reads again. */
    override fun touchAccessed(ids: Collection<String>) {
        if (ids.isEmpty()) return
        val now = D.nt(D.dateTime(Instant.now()))
        ids.distinct().chunked(HYDRATE_BATCH).forEach { batch ->
            sparql.update(
                D.PREFIXES + "DELETE { GRAPH ?g { ?p dice:lastAccessed ?la ; dice:version ?v } } " +
                    "INSERT { GRAPH ?g { ?p dice:lastAccessed $now ; dice:version ?nv } } " +
                    "WHERE { VALUES ?p { ${values(batch)} } GRAPH ?g { ?p dice:lastAccessed ?la OPTIONAL { ?p dice:version ?v } } " +
                    "BIND(COALESCE(?v, 0) + 1 AS ?nv) }",
            )
        }
    }

    // ---- sources: one node per source key, so two different sources cannot share a key ----

    /**
     * Refuses evidence that names two structurally different sources under one key, within the write or
     * against what is stored: the check the Neo4j backend makes against its `:Source` nodes.
     */
    private fun checkSourceIdentities(entries: List<ProvenanceEntry>) {
        if (entries.isEmpty()) return
        val byKey = entries.groupBy { it.locator.key() }.mapValues { (key, group) ->
            val identity = sourceIdentity(group.first())
            require(group.all { sourceIdentity(it) == identity }) {
                "Source key collision for '$key': this write carries two structurally different locators under one source key"
            }
            identity
        }
        val stored = sparql.select(
            D.PREFIXES + "SELECT ?key ?identity WHERE { VALUES ?key { ${byKey.keys.joinToString(" ") { D.nt(D.str(it)) }} } " +
                "GRAPH ${D.nt(SOURCES_GRAPH)} { ?src dice:sourceKey ?key ; dice:sourceIdentity ?identity } }",
        )
        stored.forEach { row ->
            val key = row.getLiteral("key").string
            require(row.getLiteral("identity").string == byKey[key]) {
                "Source key collision for '$key': stored source identity differs from incoming locator"
            }
        }
    }

    private fun sourceOps(entries: List<ProvenanceEntry>): List<String> =
        entries.distinctBy { it.locator.key() }.map { entry ->
            val key = entry.locator.key()
            val src = D.nt(D.sourceIri(key))
            "INSERT { GRAPH ${D.nt(SOURCES_GRAPH)} { $src dice:sourceKey ${D.nt(D.str(key))} ; " +
                "dice:sourceIdentity ${D.nt(D.str(sourceIdentity(entry)))} } } " +
                "WHERE { FILTER NOT EXISTS { GRAPH ${D.nt(SOURCES_GRAPH)} { ?any dice:sourceKey ${D.nt(D.str(key))} } } }"
        }

    /** What makes a source the same source: its kind and identifying fields, not its display name. */
    private fun sourceIdentity(entry: ProvenanceEntry): String = when (val loc = entry.locator) {
        is UriLocator -> listOf("uri", loc.uri)
        is FileLocator -> listOf("file", loc.path)
        is ContentAddressedLocator -> listOf("content", loc.contentHash)
        is ConnectorRef -> listOf("connector", loc.connectorId, loc.externalId)
    }.joinToString("\u0000")

    override fun provenanceOf(propositionId: String): List<ProvenanceEntry> =
        provenanceFor(listOf(propositionId))[propositionId] ?: emptyList()

    override fun delete(id: String): Boolean {
        if (!exists(id)) return false
        val s = D.nt(D.propositionIri(id))
        sparql.update(
            D.PREFIXES + listOf(
                "DELETE { GRAPH ?g { $s dice:derivedFrom ?pv . ?pv ?a ?b } } WHERE { GRAPH ?g { $s dice:derivedFrom ?pv . ?pv ?a ?b } }",
                "DELETE { GRAPH ?g { ?m ?mp ?mo } } WHERE { GRAPH ?g { $s dice:mention ?m . ?m ?mp ?mo } }",
                "DELETE { GRAPH ?g { $s ?pp ?po } } WHERE { GRAPH ?g { $s ?pp ?po } }",
                // Its run links go with it, so a later proposition reusing the id does not inherit them.
                linksWhere("?l dice:propositionId ${D.nt(D.str(id))} ."),
            ).joinToString(" ;\n"),
        )
        writableIndex?.delete(id)
        return true
    }

    override fun clearAll(): Int =
        clearWhere("FILTER(STRSTARTS(STR(?g), ${D.nt(D.str(D.CONTEXT_GRAPH_PREFIX))}))").also { writableIndex?.clear(null) }

    /** A context's propositions are exactly its named graph, so clearing a context drops the graph. */
    override fun clearByContext(contextId: String): Int {
        val graph = D.nt(D.contextGraph(contextId))
        val n = countWhere("GRAPH $graph { ?p a dice:Proposition }")
        sparql.update(D.PREFIXES + "DROP SILENT GRAPH $graph ;\n" + linksWhere("?l dice:contextId ${D.nt(D.str(contextId))} ."))
        writableIndex?.clear(contextId)
        return n
    }

    override fun clearByContextPrefix(contextIdPrefix: String): Int {
        val contexts = sparql.select(
            D.PREFIXES + "SELECT DISTINCT ?c WHERE { GRAPH ?g { ?any dice:contextId ?c FILTER(STRSTARTS(?c, ${D.nt(D.str(contextIdPrefix))})) } }",
        ).map { it.getLiteral("c").string }
        val n = clearWhere("FILTER EXISTS { GRAPH ?g { ?any dice:contextId ?c FILTER(STRSTARTS(?c, ${D.nt(D.str(contextIdPrefix))})) } }")
        contexts.forEach { writableIndex?.clear(it) }
        return n
    }

    private fun clearWhere(graphFilter: String): Int {
        val n = countWhere("GRAPH ?g { ?p a dice:Proposition } $graphFilter")
        sparql.update(
            D.PREFIXES + "DELETE { GRAPH ?g { ?s ?p ?o } } WHERE { GRAPH ?g { ?s ?p ?o } $graphFilter } ;\n" +
                // Links whose context graph is gone.
                linksWhere("?l dice:contextId ?lc . FILTER NOT EXISTS { GRAPH ?lg { ?any dice:contextId ?lc } FILTER(STRSTARTS(STR(?lg), ${D.nt(D.str(D.CONTEXT_GRAPH_PREFIX))})) }"),
        )
        return n
    }

    // ========================================================================
    // Reads
    // ========================================================================

    override fun findById(id: String): Proposition? = hydrate(listOf(id))[id]

    override fun findAll(): List<Proposition> = query(PropositionQuery())

    override fun findByEntity(entityIdentifier: RetrievableIdentifier): List<Proposition> =
        query(PropositionQuery(entityId = entityIdentifier.id))

    override fun findByStatus(status: PropositionStatus): List<Proposition> =
        query(PropositionQuery(statuses = setOf(status)))

    override fun findByMinLevel(minLevel: Int): List<Proposition> = query(PropositionQuery(minLevel = minLevel))

    override fun findByContextIdValue(contextIdValue: String): List<Proposition> =
        query(PropositionQuery(contextId = ContextId(contextIdValue)))

    override fun findByGrounding(chunkId: String): List<Proposition> =
        hydrateOrdered(selectIds("GRAPH ?g { ?p dice:grounding ${D.nt(D.str(chunkId))} }"))

    override fun count(): Int = countWhere("GRAPH ?g { ?p a dice:Proposition }")

    override fun query(query: PropositionQuery): List<Proposition> {
        val compiled = compiler(query)
        val ids = selectIds(compiled.pattern(), compiled.orderClause(), compiled.limitClause())
        var result = hydrateOrdered(ids)
        if (compiled.hasResidual) {
            val asOf = query.effectiveConfidenceAsOf ?: Instant.now()
            query.minEffectiveConfidence?.let { t -> result = result.filter { it.effectiveConfidenceAt(asOf, query.decayK) >= t } }
            query.belowEffectiveConfidence?.let { t -> result = result.filter { it.effectiveConfidenceAt(asOf, query.decayK) < t } }
            if (query.orderBy == OrderBy.EFFECTIVE_CONFIDENCE_DESC) {
                result = result.sortedByDescending { it.effectiveConfidenceAt(asOf, query.decayK) }
            }
            query.limit?.let { result = result.take(it) }
        }
        return result
    }

    override fun count(query: PropositionQuery): Int {
        val compiled = compiler(query)
        if (compiled.hasResidual) return query(query).size
        val n = countWhere(compiled.pattern())
        return query.limit?.let { minOf(it, n) } ?: n
    }

    override fun findByCreatedBetween(start: Instant, end: Instant): List<Proposition> =
        query(PropositionQuery(createdAfter = start, createdBefore = end))

    override fun findByRevisedBetween(start: Instant, end: Instant): List<Proposition> =
        query(PropositionQuery(revisedAfter = start, revisedBefore = end))

    override fun findAbstractionsOf(propositionId: String): List<Proposition> =
        hydrateOrdered(selectIds("GRAPH ?g { ?p dice:sourceProposition ${D.nt(D.propositionIri(propositionId))} }"))

    // ========================================================================
    // SourceRevisionQueryCapable — evidence lookups pushed down to the provenance nodes
    // ========================================================================

    override fun findBySourceKey(contextIdValue: String, sourceKey: String): List<Proposition> =
        provenanceMatch(contextIdValue, "?pv dice:sourceKey ${D.nt(D.str(sourceKey))} .")

    override fun findBySourceRevision(contextIdValue: String, ref: SourceRevisionRef): List<Proposition> =
        provenanceMatch(
            contextIdValue,
            "?pv dice:sourceKey ${D.nt(D.str(ref.sourceKey))} ; dice:sourceRevision ${D.nt(D.str(ref.sourceRevision))} .",
        )

    override fun findRevisionlessBySourceLocator(contextIdValue: String, locator: SourceLocator): List<Proposition> =
        provenanceMatch(
            contextIdValue,
            "?pv dice:sourceKey ${D.nt(D.str(locator.key()))} . FILTER NOT EXISTS { ?pv dice:sourceRevision ?rev }",
        )

    private fun provenanceMatch(contextIdValue: String, pattern: String): List<Proposition> =
        hydrateOrdered(selectIds("GRAPH ${D.nt(D.contextGraph(contextIdValue))} { ?p dice:derivedFrom ?pv . $pattern }"))

    // ========================================================================
    // Vector search — brute force over the SPARQL-filtered candidates
    // ========================================================================

    override fun findSimilarWithScores(textSimilaritySearchRequest: TextSimilaritySearchRequest): List<SimilarityResult<Proposition>> =
        findSimilarWithScores(textSimilaritySearchRequest, PropositionQuery())

    override fun findSimilarWithScores(
        textSimilaritySearchRequest: TextSimilaritySearchRequest,
        query: PropositionQuery,
    ): List<SimilarityResult<Proposition>> {
        val embedder = embeddingService ?: return emptyList()
        val q = embedder.embed(textSimilaritySearchRequest.query)
        val compiled = compiler(query.copy(limit = null, orderBy = OrderBy.NONE))
        val asOf = query.effectiveConfidenceAsOf ?: Instant.now()
        val scored = nearest(compiled, query.contextId?.let { setOf(it.value) }, q, textSimilaritySearchRequest.topK, asOf) { vectors ->
            vectors.map { (id, v) -> id to VectorCodec.cosine(q, v) }.filter { it.second >= textSimilaritySearchRequest.similarityThreshold }
        }.sortedByDescending { it.second }.take(textSimilaritySearchRequest.topK)
        val byId = hydrate(scored.map { it.first })
        return scored.mapNotNull { (id, score) -> byId[id]?.let { SimilarityResult(match = it, score = score) } }
    }

    // ========================================================================
    // One-request overrides of the interface defaults
    // ========================================================================

    /**
     * Pushes the token overlap into SPARQL, so only propositions matching at least one token are loaded;
     * ranks by overlap, then by effective confidence, as the default does.
     */
    override fun keywordOverlap(base: PropositionQuery, tokens: List<String>, limit: Int): List<Proposition> {
        if (tokens.isEmpty() || limit <= 0) return emptyList()
        val compiled = compiler(base.copy(limit = null, orderBy = OrderBy.NONE))
        val terms = tokens.joinToString(" + ") { "IF(CONTAINS(LCASE(?text), ${D.nt(D.str(it.lowercase()))}), 1, 0)" }
        val overlap = sparql.select(
            "${D.PREFIXES}SELECT DISTINCT ?p ?overlap WHERE { ${compiled.pattern()} " +
                "GRAPH ?tg { ?p dice:text ?text } BIND(($terms) AS ?overlap) FILTER(?overlap > 0) }",
        ).associate { D.propositionIdOf(it.getResource("p").uri) to it.getLiteral("overlap").int }
        val asOf = base.effectiveConfidenceAsOf ?: Instant.now()
        return hydrate(overlap.keys.toList()).values
            .filter { compiled.residualMatches(it, asOf) }
            .sortedWith(
                compareByDescending<Proposition> { overlap.getValue(it.id) }
                    .thenByDescending { it.effectiveConfidenceAt(asOf, base.decayK) },
            )
            .take(limit)
    }

    /**
     * One read of every stored embedding, then the clustering in memory, instead of the default's vector
     * search per candidate. Same result: each anchor's neighbours are its nearest `topK + 1` over the whole
     * store above the threshold, kept when they are candidates too and sort after the anchor.
     */
    override fun findClusters(
        similarityThreshold: ZeroToOne,
        topK: Int,
        query: PropositionQuery,
    ): List<Cluster<Proposition>> {
        if (embeddingService == null) return emptyList()
        val candidateIds = selectIds(compiler(query.copy(limit = null, orderBy = OrderBy.NONE)).pattern()).toSet()
        if (candidateIds.isEmpty()) return emptyList()
        val vectors = sparql.select("${D.PREFIXES}SELECT ?p ?emb WHERE { GRAPH ?g { ?p dice:embedding ?emb } }")
            .associate { D.propositionIdOf(it.getResource("p").uri) to VectorCodec.decode(it.getLiteral("emb").lexicalForm) }
        val neighbours = candidateIds.mapNotNull { anchor ->
            val a = vectors[anchor] ?: return@mapNotNull null
            val similar = vectors.asSequence()
                .map { (id, v) -> id to VectorCodec.cosine(a, v) }
                .filter { it.second >= similarityThreshold }
                .sortedByDescending { it.second }
                .take(topK + 1)
                .filter { (id, _) -> id != anchor && id in candidateIds && anchor < id }
                .take(topK)
                .toList()
            if (similar.isEmpty()) null else anchor to similar
        }
        val byId = hydrate(neighbours.flatMap { (anchor, similar) -> listOf(anchor) + similar.map { it.first } })
        return neighbours.mapNotNull { (anchor, similar) ->
            val a = byId[anchor] ?: return@mapNotNull null
            Cluster(anchor = a, similar = similar.mapNotNull { (id, score) -> byId[id]?.let { SimilarityResult(match = it, score = score) } })
        }.sortedByDescending { it.similar.size }
    }

    /** Re-embeds in batches: one embedding call and one update per [WRITE_BATCH] propositions. */
    override fun reembedAll(): PropositionReembedReport {
        val embedder = embeddingService ?: return PropositionReembedReport(propositions = 0, indexRecreated = false)
        val texts = sparql.select("${D.PREFIXES}SELECT ?p ?text WHERE { GRAPH ?g { ?p a dice:Proposition ; dice:text ?text } }")
            .map { D.propositionIdOf(it.getResource("p").uri) to it.getLiteral("text").string }
            .filter { it.second.isNotBlank() }
        val failures = mutableMapOf<String, Throwable>()
        texts.chunked(WRITE_BATCH).forEach { batch ->
            try {
                val vectors = embedder.embed(batch.map { it.second })
                val values = batch.zip(vectors).joinToString(" ") { (row, v) -> "(${D.nt(D.propositionIri(row.first))} ${D.nt(D.vector(v))})" }
                sparql.update(
                    D.PREFIXES + "DELETE { GRAPH ?g { ?p dice:embedding ?old } } INSERT { GRAPH ?g { ?p dice:embedding ?new } } " +
                        "WHERE { VALUES (?p ?new) { $values } GRAPH ?g { ?p a dice:Proposition OPTIONAL { ?p dice:embedding ?old } } }",
                )
            } catch (e: Exception) {
                batch.forEach { failures[it.first] = e }
            }
        }
        rebuildVectorIndex()
        val report = PropositionReembedReport(propositions = texts.size - failures.size, indexRecreated = vectorIndex != null)
        if (failures.isNotEmpty()) throw PropositionReembedIncompleteException.of(report, failures)
        return report
    }

    // ========================================================================
    // GraphQueryCapable — entity-graph walks pushed down to SPARQL
    // ========================================================================

    override val honorsContextFilter: Boolean get() = true

    override fun neighborhood(entityId: String, depth: Int): GraphNeighborhood =
        neighborhood(entityId, depth, null as ContextId?)

    override fun neighborhood(entityId: String, depth: Int, contextId: ContextId?): GraphNeighborhood =
        neighborhood(entityId, depth, contextId, EntityGraphSparql.MAX_DEPTH)

    override fun neighborhood(entityId: String, depth: Int, contextId: ContextId?, maxDepth: Int): GraphNeighborhood {
        val bound = depth.coerceIn(1, EntityGraphSparql.clampDepth(maxDepth))
        // entity -> (distance, via ids at that distance)
        val best = linkedMapOf<String, Pair<Int, MutableSet<String>>>()
        for (k in 1..bound) {
            sparql.select(EntityGraphSparql.neighborhoodBranch(entityId, k, contextId)).forEach { row ->
                val ent = D.entityIdOf(row.getResource("ent").uri)
                val via = D.propositionIdOf(row.getResource("via").uri)
                val current = best[ent]
                when {
                    current == null -> best[ent] = k to mutableSetOf(via)
                    current.first == k -> current.second.add(via)
                }
            }
        }
        val byId = hydrate(best.values.flatMap { it.second })
        return GraphNeighborhood(
            entityId = entityId,
            neighbours = best.map { (ent, hit) ->
                RelatedEntity(entityId = ent, via = hit.second.mapNotNull { byId[it] }, distance = hit.first)
            },
        )
    }

    override fun pathBetween(entityIdA: String, entityIdB: String): List<GraphPath> =
        pathBetween(entityIdA, entityIdB, null as ContextId?)

    override fun pathBetween(entityIdA: String, entityIdB: String, contextId: ContextId?): List<GraphPath> =
        pathBetween(entityIdA, entityIdB, contextId, EntityGraphSparql.MAX_DEPTH)

    override fun pathBetween(entityIdA: String, entityIdB: String, contextId: ContextId?, maxDepth: Int): List<GraphPath> {
        if (entityIdA == entityIdB) return listOf(GraphPath(entityIds = listOf(entityIdA), edges = emptyList()))
        // Shortest first: the first length with a row wins, so longer lengths are never queried.
        for (len in 1..EntityGraphSparql.clampDepth(maxDepth)) {
            val row = sparql.select(EntityGraphSparql.pathBranch(entityIdA, entityIdB, len, contextId)).firstOrNull() ?: continue
            val entities = listOf(entityIdA) + (1 until len).map { D.entityIdOf(row.getResource("y$it").uri) } + entityIdB
            val edgeIds = (1..len).map { D.propositionIdOf(row.getResource("p$it").uri) }
            val byId = hydrate(edgeIds)
            return listOf(GraphPath(entityIds = entities, edges = edgeIds.mapNotNull { byId[it] }))
        }
        return emptyList()
    }

    override fun whyExplain(propositionId: String): PropositionLineage? = whyExplain(propositionId, null)

    override fun whyExplain(propositionId: String, contextId: ContextId?): PropositionLineage? {
        val prop = findById(propositionId) ?: return null
        if (contextId != null && prop.contextId != contextId) return null
        return PropositionLineage(
            proposition = prop,
            provenanceEntries = prop.provenanceEntries,
            groundingChunkIds = prop.grounding,
            sources = findSources(prop),
            reinforceCount = prop.reinforceCount,
            status = prop.status,
            temporal = prop.temporal,
        )
    }

    // ========================================================================
    // Helpers
    // ========================================================================

    private fun embed(p: Proposition): FloatArray? = embeddingService?.takeIf { p.text.isNotBlank() }?.embed(p.text)

    private fun exists(id: String): Boolean =
        sparql.ask(D.PREFIXES + "ASK { GRAPH ?g { ${D.nt(D.propositionIri(id))} a dice:Proposition } }")

    private fun duplicateIds(contextId: String, text: String): List<String> =
        sparql.select(
            D.PREFIXES + "SELECT ?id WHERE { GRAPH ${D.nt(D.contextGraph(contextId))} " +
                "{ ?p dice:text ${D.nt(D.str(text))} ; dice:id ?id } } ORDER BY ?id",
        ).map { it.getLiteral("id").string }

    private fun selectIds(pattern: String, order: String = "", limit: String = ""): List<String> =
        sparql.select("${D.PREFIXES}SELECT DISTINCT ?p WHERE { $pattern } $order $limit")
            .map { D.propositionIdOf(it.getResource("p").uri) }

    private fun countWhere(pattern: String): Int =
        sparql.select("${D.PREFIXES}SELECT (COUNT(DISTINCT ?p) AS ?n) WHERE { $pattern }")
            .firstOrNull()?.getLiteral("n")?.int ?: 0

    private fun hydrateOrdered(ids: List<String>): List<Proposition> {
        val byId = hydrate(ids)
        return ids.mapNotNull { byId[it] }
    }

    /** Loads the snapshots and provenance of [ids] in two queries (VALUES-bound), whatever their number. */
    private fun hydrate(ids: List<String>): Map<String, Proposition> {
        val distinct = ids.distinct()
        if (distinct.isEmpty()) return emptyMap()
        val provenance = provenanceFor(distinct)
        return distinct.chunked(HYDRATE_BATCH).flatMap { batch ->
            sparql.select(
                "${D.PREFIXES}SELECT ?p ?snap ?mr ?la WHERE { VALUES ?p { ${values(batch)} } " +
                    "GRAPH ?g { ?p dice:snapshot ?snap ; dice:metadataRevised ?mr ; dice:lastAccessed ?la } }",
            ).map { row ->
                val id = D.propositionIdOf(row.getResource("p").uri)
                // Touches and evidence appends update these two clocks in place, so the triples win over the snapshot.
                id to PropositionRdfMapper.fromSnapshot(row.getLiteral("snap").lexicalForm, provenance[id] ?: emptyList()).copy(
                    metadataRevised = Instant.parse(row.getLiteral("mr").lexicalForm),
                    lastAccessed = Instant.parse(row.getLiteral("la").lexicalForm),
                )
            }
        }.toMap()
    }

    private fun provenanceFor(ids: List<String>): Map<String, List<ProvenanceEntry>> =
        ids.distinct().chunked(HYDRATE_BATCH).flatMap { batch ->
            sparql.select(
                "${D.PREFIXES}SELECT ?p ?entry ?seq WHERE { VALUES ?p { ${values(batch)} } " +
                    "GRAPH ?g { ?p dice:derivedFrom ?pv . ?pv dice:entry ?entry ; dice:seq ?seq } } ORDER BY ?p ?seq",
            ).map { D.propositionIdOf(it.getResource("p").uri) to PropositionRdfMapper.provenanceFromJson(it.getLiteral("entry").lexicalForm) }
        }.groupBy({ it.first }, { it.second })

    /** Deletes the run links matching [pattern] (on `?l`). */
    private fun linksWhere(pattern: String): String {
        val g = "<${SparqlPropositionRunLinkStore.GRAPH}>"
        return "DELETE { GRAPH $g { ?l ?la ?lb } } WHERE { GRAPH $g { $pattern ?l ?la ?lb } }"
    }

    private fun compiler(query: PropositionQuery) = PropositionQueryCompiler(query, decayInQuery = decayInQuery)

    private fun values(ids: List<String>): String = ids.joinToString(" ") { D.nt(D.propositionIri(it)) }

    private companion object {
        const val HYDRATE_BATCH = 500
        const val MAX_REVISE_ATTEMPTS = 8
        const val WRITE_BATCH = 500

        /** How many neighbours to ask the vector index for, per result wanted. */
        const val OVERFETCH = 4
        val SOURCES_GRAPH: Node = org.apache.jena.graph.NodeFactory.createURI(D.SOURCES_GRAPH)
    }
}
