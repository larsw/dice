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

import com.embabel.dice.common.DiceMetadataKeys
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.provenance.ProvenanceEntry
import com.embabel.dice.provenance.ProvenanceEvidenceKey
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import org.apache.jena.graph.Node
import org.apache.jena.graph.Triple
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Maps a [Proposition] to RDF and back.
 *
 * Two representations live side by side on the proposition node:
 * - **typed triples** for every field a query filters, orders or walks on (status, level, timestamps,
 *   confidence, entity mentions, abstraction sources...). These are what SPARQL sees.
 * - a **snapshot**: the whole proposition as an `rdf:JSON` literal, minus provenance. Hydration reads only
 *   the snapshot, so free-form metadata maps, mention hints and temporal metadata round-trip exactly,
 *   without an RDF mapping for every nested type.
 *
 * Provenance entries are separate nodes ([provenanceTriples]) because their write semantics differ: they
 * are append-only evidence, while the node and its mentions are replaced on every save.
 */
internal object PropositionRdfMapper {

    val mapper: ObjectMapper = jacksonObjectMapper().findAndRegisterModules()
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

    /** The node and mention triples of [p]: everything a save replaces. */
    fun nodeTriples(p: Proposition, embedding: FloatArray?): List<Triple> {
        val s = D.propositionIri(p.id)
        val out = mutableListOf<Triple>()
        fun add(pred: Node, obj: Node) = out.add(Triple.create(s, pred, obj))

        add(D.rdfType, D.classProposition)
        add(D.id, D.str(p.id))
        add(D.contextId, D.str(p.contextId.value))
        add(D.text, D.str(p.text))
        add(D.status, D.str(p.status.name))
        add(D.level, D.int(p.level))
        add(D.confidence, D.dbl(p.confidence))
        add(D.decay, D.dbl(p.decay))
        add(D.importance, D.dbl(p.importance))
        add(D.created, D.dateTime(p.created))
        add(D.contentRevised, D.dateTime(p.contentRevised))
        add(D.metadataRevised, D.dateTime(p.metadataRevised))
        add(D.lastAccessed, D.dateTime(p.lastAccessed))
        add(D.lastTouched, D.dateTime(p.lastTouched))
        add(D.pinned, D.bool(p.pinned))
        add(D.reinforceCount, D.int(p.reinforceCount))
        trustScoreOf(p)?.let { add(D.trustScore, D.dbl(it)) }
        p.temporal?.validFrom?.let { add(D.validFrom, D.dateTime(it)) }
        p.temporal?.validTo?.let { add(D.validTo, D.dateTime(it)) }
        p.temporal?.invalidatedAt?.let { add(D.invalidatedAt, D.dateTime(it)) }
        p.grounding.forEach { add(D.grounding, D.str(it)) }
        p.sourceIds.forEach { add(D.sourceProposition, D.propositionIri(it)) }
        add(D.snapshot, D.json(mapper.writeValueAsString(p.copy(provenanceEntries = emptyList()))))
        embedding?.let { add(D.embedding, D.vector(it)) }

        p.mentions.forEachIndexed { i, m ->
            val mi = D.mentionIri(p.id, i)
            add(D.mention, mi)
            out.add(Triple.create(mi, D.rdfType, D.classMention))
            out.add(Triple.create(mi, D.index, D.int(i)))
            out.add(Triple.create(mi, D.span, D.str(m.span)))
            out.add(Triple.create(mi, D.entityType, D.str(m.type)))
            out.add(Triple.create(mi, D.role, D.str(m.role.name)))
            m.resolvedId?.let { rid ->
                val e = D.entityIri(rid)
                out.add(Triple.create(mi, D.resolvesTo, e))
                add(D.mentionsEntity, e)
            }
        }
        return out
    }

    /** One provenance entry as its own node, keyed by (proposition, entry) so a replay adds nothing. */
    fun provenanceTriples(propositionId: String, entry: ProvenanceEntry, seq: Long): Pair<Node, List<Triple>> {
        val json = mapper.writeValueAsString(entry)
        val node = D.provenanceIri(propositionId, ProvenanceEvidenceKey.encode(entry))
        val triples = buildList {
            add(Triple.create(D.propositionIri(propositionId), D.derivedFrom, node))
            add(Triple.create(node, D.rdfType, D.classProvenanceEntry))
            add(Triple.create(node, D.entry, D.json(json)))
            add(Triple.create(node, D.sourceKey, D.str(entry.locator.key())))
            add(Triple.create(node, D.seq, D.long(seq)))
            add(Triple.create(node, D.source, D.sourceIri(entry.locator.key())))
            entry.chunkId?.let { add(Triple.create(node, D.chunkId, D.str(it))) }
            entry.sourceRevision?.let { add(Triple.create(node, D.sourceRevision, D.str(it))) }
        }
        return node to triples
    }

    fun fromSnapshot(json: String, provenance: List<ProvenanceEntry>): Proposition =
        mapper.readValue<Proposition>(json).copy(provenanceEntries = provenance)

    fun provenanceFromJson(json: String): ProvenanceEntry = mapper.readValue(json)

    private fun trustScoreOf(p: Proposition): Double? =
        (p.metadata[DiceMetadataKeys.TRUST_SCORE] as? Number)?.toDouble()?.takeIf { it.isFinite() }

    /** Triples as a SPARQL data block: `s p o .` lines, every term escaped. */
    fun block(triples: List<Triple>): String =
        triples.joinToString("\n") { "${D.nt(it.subject)} ${D.nt(it.predicate)} ${D.nt(it.`object`)} ." }
}
