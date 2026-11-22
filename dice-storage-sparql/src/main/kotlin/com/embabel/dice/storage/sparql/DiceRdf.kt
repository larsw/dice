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

import org.apache.jena.datatypes.xsd.XSDDatatype
import org.apache.jena.graph.Node
import org.apache.jena.graph.NodeFactory
import org.apache.jena.riot.out.NodeFmtLib
import org.apache.jena.vocabulary.RDF
import java.net.URLDecoder
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant

/**
 * The RDF vocabulary and IRI minting rules of the SPARQL backend.
 *
 * Instance IRIs are URNs built from the domain ids by percent-encoding, so an IRI decodes back to its
 * id without a lookup, and an entity id always maps to the same IRI in every graph. That shared entity
 * IRI is what lets the proposition graphs and the projected entity graph join natively in SPARQL.
 *
 * Layout in the dataset:
 * - one named graph per [com.embabel.agent.core.ContextId] holds that context's propositions, mentions
 *   and provenance ([contextGraph]);
 * - one named graph holds the projected entity graph ([DEFAULT_KG_GRAPH]).
 */
object DiceRdf {

    /** Namespace of the DICE terms. */
    const val NS = "https://embabel.com/dice/ns#"

    /** Namespace of projected relationship predicates (one predicate per relationship type). */
    const val REL_NS = "https://embabel.com/dice/rel/"

    /** Namespace of domain entity types (one class per label), as `rdf:type` of entity IRIs. */
    const val TYPE_NS = "https://embabel.com/dice/type/"

    const val CONTEXT_GRAPH_PREFIX = "urn:dice:context:"
    const val PROPOSITION_PREFIX = "urn:dice:proposition:"
    const val MENTION_PREFIX = "urn:dice:mention:"
    const val ENTITY_PREFIX = "urn:dice:entity:"
    const val PROVENANCE_PREFIX = "urn:dice:provenance:"
    const val EDGE_PREFIX = "urn:dice:edge:"
    const val SOURCE_PREFIX = "urn:dice:source:"

    /** Named graph of the source nodes, one per source key, shared by every context. */
    const val SOURCES_GRAPH = "urn:dice:sources"

    /** Named graph of the projected entity graph. */
    const val DEFAULT_KG_GRAPH = "urn:dice:kg"

    // ---- classes ----
    val classProposition: Node = term("Proposition")
    val classMention: Node = term("Mention")
    val classProvenanceEntry: Node = term("ProvenanceEntry")
    val classEntity: Node = term("Entity")
    val classRelationship: Node = term("Relationship")

    // ---- proposition properties ----
    val id: Node = term("id")
    val contextId: Node = term("contextId")
    val text: Node = term("text")
    val status: Node = term("status")
    val level: Node = term("level")
    val confidence: Node = term("confidence")
    val decay: Node = term("decay")
    val importance: Node = term("importance")
    val created: Node = term("created")
    val contentRevised: Node = term("contentRevised")
    val metadataRevised: Node = term("metadataRevised")
    val lastAccessed: Node = term("lastAccessed")

    /** max(contentRevised, metadataRevised): what "revised" filters and REVISED_DESC key on. */
    val lastTouched: Node = term("lastTouched")
    val pinned: Node = term("pinned")
    val reinforceCount: Node = term("reinforceCount")
    val trustScore: Node = term("trustScore")
    val grounding: Node = term("grounding")
    val sourceProposition: Node = term("sourceProposition")
    val mention: Node = term("mention")

    /** Derived shortcut `proposition -> entity`, so an entity hop is one triple pattern, not two. */
    val mentionsEntity: Node = term("mentionsEntity")

    /** Lossless Jackson snapshot of the proposition (without provenance), used for hydration. */
    val snapshot: Node = term("snapshot")
    val embedding: Node = term("embedding")

    // ---- mention properties ----
    val span: Node = term("span")
    val entityType: Node = term("entityType")
    val role: Node = term("role")
    val index: Node = term("index")
    val resolvesTo: Node = term("resolvesTo")

    // ---- provenance ----
    val derivedFrom: Node = term("derivedFrom")
    val entry: Node = term("entry")
    val chunkId: Node = term("chunkId")
    val sourceKey: Node = term("sourceKey")
    val source: Node = term("source")
    val seq: Node = term("seq")
    val sourceRevision: Node = term("sourceRevision")

    // ---- temporal window (only when the proposition has one) ----
    val validFrom: Node = term("validFrom")
    val validTo: Node = term("validTo")
    val invalidatedAt: Node = term("invalidatedAt")

    /** Materialised effective confidence, written by [SparqlDecayManager] for readers outside DICE. */
    val effectiveConfidence: Node = term("effectiveConfidence")
    val decayUpdatedAt: Node = term("decayUpdatedAt")
    val sourceIdentity: Node = term("sourceIdentity")

    // ---- write coordination ----
    /** Incremented by every write; a checked write applies only if it is unchanged since the read. */
    val version: Node = term("version")

    /** A token naming the write that claimed the current version. */
    val lastWrite: Node = term("lastWrite")

    // ---- projected entity graph ----
    val entityId: Node = term("entityId")
    val label: Node = term("label")
    val description: Node = term("description")
    val authority: Node = term("authority")

    val rdfType: Node = RDF.type.asNode()
    val rdfReifies: Node = NodeFactory.createURI(RDF.uri + "reifies")

    /** `rdf:JSON`, the RDF 1.2 datatype for JSON literals. */
    private const val RDF_JSON = "http://www.w3.org/1999/02/22-rdf-syntax-ns#JSON"

    /**
     * Base64 of little-endian float32s: jena-vector's `vec:float32`, so a dataset wrapped by jena-vector indexes
     * the embeddings as they are written. Plain Jena keeps the literal verbatim as an unknown datatype.
     * Layout version 1 used `dice:float32Vector` with the same lexical form ([SparqlVocabulary] upgrades it).
     */
    const val FLOAT32_VECTOR = "http://jena.apache.org/vector#float32"

    private fun term(local: String): Node = NodeFactory.createURI(NS + local)

    // ---- IRI minting ----

    fun encode(value: String): String =
        URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20")

    fun decode(encoded: String): String = URLDecoder.decode(encoded, StandardCharsets.UTF_8)

    fun contextGraph(contextId: String): Node = NodeFactory.createURI(CONTEXT_GRAPH_PREFIX + encode(contextId))
    fun propositionIri(id: String): Node = NodeFactory.createURI(PROPOSITION_PREFIX + encode(id))
    fun mentionIri(propositionId: String, index: Int): Node =
        NodeFactory.createURI(MENTION_PREFIX + encode(propositionId) + "/" + index)

    fun entityIri(entityId: String): Node = NodeFactory.createURI(ENTITY_PREFIX + encode(entityId))
    fun relPredicate(type: String): Node = NodeFactory.createURI(REL_NS + encode(type))
    fun typeClass(label: String): Node = NodeFactory.createURI(TYPE_NS + encode(label))

    /** One provenance entry of one proposition, named by the shared evidence key (`ProvenanceEvidenceKey`). */
    fun provenanceIri(propositionId: String, evidenceKey: String): Node =
        NodeFactory.createURI(PROVENANCE_PREFIX + sha256Hex(propositionId + "\u0000" + evidenceKey))

    fun sourceIri(sourceKey: String): Node = NodeFactory.createURI(SOURCE_PREFIX + sha256Hex(sourceKey))

    /** An edge's reifier; with a context, the one carrying that context's properties for the edge. */
    @JvmOverloads
    fun edgeIri(sourceId: String, type: String, targetId: String, contextId: String? = null): Node =
        NodeFactory.createURI(
            EDGE_PREFIX + sha256Hex(sourceId + "\u0000" + type + "\u0000" + targetId + (contextId?.let { "\u0000" + it } ?: "")),
        )

    fun propositionIdOf(iri: String): String = decode(iri.removePrefix(PROPOSITION_PREFIX))
    fun entityIdOf(iri: String): String = decode(iri.removePrefix(ENTITY_PREFIX))

    // ---- literals ----

    fun str(value: String): Node = NodeFactory.createLiteralString(value)
    fun int(value: Int): Node = NodeFactory.createLiteralDT(value.toString(), XSDDatatype.XSDinteger)
    fun long(value: Long): Node = NodeFactory.createLiteralDT(value.toString(), XSDDatatype.XSDinteger)
    fun dbl(value: Double): Node = NodeFactory.createLiteralDT(value.toString(), XSDDatatype.XSDdouble)
    fun bool(value: Boolean): Node = NodeFactory.createLiteralDT(value.toString(), XSDDatatype.XSDboolean)
    fun dateTime(value: Instant): Node = NodeFactory.createLiteralDT(value.toString(), XSDDatatype.XSDdateTime)
    fun json(value: String): Node = NodeFactory.createLiteralDT(value, org.apache.jena.datatypes.TypeMapper.getInstance().getSafeTypeByName(RDF_JSON))
    fun vector(value: FloatArray): Node =
        NodeFactory.createLiteralDT(VectorCodec.encode(value), org.apache.jena.datatypes.TypeMapper.getInstance().getSafeTypeByName(FLOAT32_VECTOR))

    /** A node in SPARQL syntax, escaped. Every value interpolated into a query goes through this. */
    fun nt(node: Node): String = NodeFmtLib.strNT(node)

    const val PREFIXES = "PREFIX dice: <$NS>\nPREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>\n" +
        "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n" + DecaySparql.PREFIXES

    private fun sha256Hex(value: String): String =
        MessageDigest.getInstance("SHA-256").digest(value.toByteArray(StandardCharsets.UTF_8))
            .joinToString("") { "%02x".format(it) }
}

/** Packs an embedding into a compact literal: base64 of little-endian float32s. */
internal object VectorCodec {
    fun encode(v: FloatArray): String {
        val buf = java.nio.ByteBuffer.allocate(v.size * 4).order(java.nio.ByteOrder.LITTLE_ENDIAN)
        v.forEach { buf.putFloat(it) }
        return java.util.Base64.getEncoder().encodeToString(buf.array())
    }

    fun decode(s: String): FloatArray {
        val buf = java.nio.ByteBuffer.wrap(java.util.Base64.getDecoder().decode(s)).order(java.nio.ByteOrder.LITTLE_ENDIAN)
        return FloatArray(buf.remaining() / 4) { buf.getFloat() }
    }

    fun cosine(a: FloatArray, b: FloatArray): Double {
        if (a.size != b.size) return 0.0
        var dot = 0.0
        var na = 0.0
        var nb = 0.0
        for (i in a.indices) {
            dot += a[i] * b[i]
            na += a[i] * a[i]
            nb += b[i] * b[i]
        }
        val d = kotlin.math.sqrt(na) * kotlin.math.sqrt(nb)
        return if (d == 0.0) 0.0 else dot / d
    }
}
