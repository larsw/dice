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

import com.embabel.agent.core.DataDictionary
import com.embabel.agent.rag.filter.EntityFilter
import com.embabel.agent.rag.filter.InMemoryPropertyFilter
import com.embabel.agent.rag.filter.PropertyFilter
import com.embabel.agent.rag.model.NamedEntityData
import com.embabel.agent.rag.model.RelationshipDirection
import com.embabel.agent.rag.model.SimpleNamedEntityData
import com.embabel.agent.rag.service.NamedEntityDataRepository
import com.embabel.agent.rag.service.RelationshipData
import com.embabel.agent.rag.service.RetrievableIdentifier
import com.embabel.agent.rag.service.TextQueryMode
import com.embabel.common.ai.model.EmbeddingService
import com.embabel.common.core.types.SimilarityResult
import com.embabel.common.core.types.TextSimilaritySearchRequest
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import org.apache.jena.graph.NodeFactory
import org.apache.jena.query.QuerySolution
import org.jetbrains.annotations.ApiStatus
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * embabel-agent's entity repository over the SPARQL store, so the entity side of DICE lands in RDF too.
 *
 * An entity is the IRI [DiceRdf.entityIri] that proposition mentions already point at, in the entity
 * graph ([DiceRdf.DEFAULT_KG_GRAPH]): `rdf:type dice:Entity` plus one class in [DiceRdf.TYPE_NS] per
 * label, name and description, and its properties and metadata as JSON (properties with scalar values
 * also as typed triples in [PROP_NS], so SPARQL can filter on them). A relationship is the asserted triple
 * `<a> rel:NAME <b>` with its properties on an RDF 1.2 reifier, the same shape
 * [SparqlGraphRelationshipPersister] writes, so the two agree.
 *
 * Saving an entity replaces its own triples and leaves its relationships alone. Text search is
 * case-insensitive substring matching on name and description, as in the in-memory repository; vector
 * search is brute force over stored embeddings. Metadata and entity filters are applied with
 * embabel-agent's own in-memory filter, so they mean exactly what they mean there.
 */
@ApiStatus.Experimental
class SparqlNamedEntityDataRepository @JvmOverloads constructor(
    private val sparql: SparqlConnector,
    override val dataDictionary: DataDictionary,
    private val embeddingService: EmbeddingService? = null,
    override val objectMapper: tools.jackson.databind.ObjectMapper = tools.jackson.module.kotlin.jacksonObjectMapper(),
    kgGraph: String = D.DEFAULT_KG_GRAPH,
) : NamedEntityDataRepository {

    private val g = D.nt(NodeFactory.createURI(kgGraph))
    private val json = jacksonObjectMapper().findAndRegisterModules()

    override val supportedQueryModes: Set<TextQueryMode> = setOf(TextQueryMode.LITERAL)

    override val luceneSyntaxNotes: String = "Basic substring matching only"

    override fun save(entity: NamedEntityData): NamedEntityData {
        val s = D.nt(D.entityIri(entity.id))
        val fields = buildList {
            add("a dice:Entity")
            entity.labels().forEach { add("a ${D.nt(D.typeClass(it))}") }
            add("dice:entityId ${D.nt(D.str(entity.id))}")
            add("dice:name ${D.nt(D.str(entity.name))}")
            add("dice:description ${D.nt(D.str(entity.description))}")
            entity.uri?.let { add("dice:uri ${D.nt(D.str(it))}") }
            add("dice:properties ${D.nt(D.json(json.writeValueAsString(entity.properties)))}")
            add("dice:metadata ${D.nt(D.json(json.writeValueAsString(entity.metadata)))}")
            entity.properties.forEach { (k, v) -> scalar(v)?.let { add("${D.nt(NodeFactory.createURI(PROP_NS + D.encode(k)))} $it") } }
            embeddingService?.let { add("dice:embedding ${D.nt(D.vector(it.embed(embeddingText(entity))))}") }
        }.joinToString(" ; ")
        sparql.update(
            D.PREFIXES + "DELETE { GRAPH $g { $s ?p ?o } } WHERE { GRAPH $g { $s ?p ?o } " +
                "FILTER(!STRSTARTS(STR(?p), ${D.nt(D.str(D.REL_NS))})) } ;\n" +
                "INSERT DATA { GRAPH $g { $s $fields } }",
        )
        return entity
    }

    override fun findById(id: String): NamedEntityData? = load(listOf(id))[id]

    override fun findByLabel(label: String): List<NamedEntityData> =
        loadWhere("?e a ${D.nt(D.typeClass(label))} .")

    override fun delete(id: String): Boolean {
        val e = D.nt(D.entityIri(id))
        if (!sparql.ask(D.PREFIXES + "ASK { GRAPH $g { $e a dice:Entity } }")) return false
        sparql.update(
            D.PREFIXES + listOf(
                "DELETE { GRAPH $g { ?r ?rp ?ro } } WHERE { GRAPH $g { ?r rdf:reifies <<( $e ?p ?o )>> ; ?rp ?ro } }",
                "DELETE { GRAPH $g { ?r ?rp ?ro } } WHERE { GRAPH $g { ?r rdf:reifies <<( ?s ?p $e )>> ; ?rp ?ro } }",
                "DELETE { GRAPH $g { ?s ?p $e } } WHERE { GRAPH $g { ?s ?p $e } }",
                "DELETE { GRAPH $g { $e ?p ?o } } WHERE { GRAPH $g { $e ?p ?o } }",
            ).joinToString(" ;\n"),
        )
        return true
    }

    override fun vectorSearch(
        request: TextSimilaritySearchRequest,
        metadataFilter: PropertyFilter?,
        entityFilter: EntityFilter?,
    ): List<SimilarityResult<NamedEntityData>> {
        val embedder = embeddingService ?: return emptyList()
        val q = embedder.embed(request.query)
        val scored = sparql.select(D.PREFIXES + "SELECT ?id ?emb WHERE { GRAPH $g { ?e dice:entityId ?id ; dice:embedding ?emb } }")
            .map { it.getLiteral("id").string to VectorCodec.cosine(q, VectorCodec.decode(it.getLiteral("emb").lexicalForm)) }
            .filter { it.second >= request.similarityThreshold }
        val byId = load(scored.map { it.first })
        return scored.mapNotNull { (id, score) -> byId[id]?.let { SimilarityResult(match = it, score = score) } }
            .let { InMemoryPropertyFilter.filterResults(it, metadataFilter, entityFilter) }
            .sortedByDescending { it.score }
            .take(request.topK)
    }

    override fun textSearch(
        request: TextSimilaritySearchRequest,
        metadataFilter: PropertyFilter?,
        entityFilter: EntityFilter?,
    ): List<SimilarityResult<NamedEntityData>> {
        val needle = D.nt(D.str(request.query.lowercase()))
        return loadWhere("?e dice:name ?n ; dice:description ?d . FILTER(CONTAINS(LCASE(?n), $needle) || CONTAINS(LCASE(?d), $needle))")
            .map { SimilarityResult(match = it, score = 1.0) }
            .let { InMemoryPropertyFilter.filterResults(it, metadataFilter, entityFilter) }
            .take(request.topK)
    }

    override fun createRelationship(a: RetrievableIdentifier, b: RetrievableIdentifier, relationship: RelationshipData) =
        writeRelationship(a, b, relationship)

    /** Upsert: one edge per `(a, name, b)`, its properties replaced, as the Neo4j repository's `MERGE ... SET`. */
    override fun mergeRelationship(a: RetrievableIdentifier, b: RetrievableIdentifier, relationship: RelationshipData) =
        writeRelationship(a, b, relationship)

    override fun findRelated(
        source: RetrievableIdentifier,
        relationshipName: String,
        direction: RelationshipDirection,
    ): List<NamedEntityData> {
        val e = D.nt(nodeOf(source))
        val p = D.nt(D.relPredicate(relationshipName))
        val pattern = when (direction) {
            RelationshipDirection.OUTGOING -> "$e $p ?e ."
            RelationshipDirection.INCOMING -> "?e $p $e ."
            RelationshipDirection.BOTH -> "{ $e $p ?e } UNION { ?e $p $e }"
        }
        return loadWhere(pattern)
    }

    /** A proposition endpoint (DICE's structural `MENTIONS` edges) is the proposition's own node; anything else an entity. */
    private fun nodeOf(ref: RetrievableIdentifier) =
        if (ref.type == PROPOSITION_TYPE) D.propositionIri(ref.id) else D.entityIri(ref.id)

    private fun writeRelationship(a: RetrievableIdentifier, b: RetrievableIdentifier, relationship: RelationshipData) {
        val s = D.nt(nodeOf(a))
        val o = D.nt(nodeOf(b))
        val p = D.nt(D.relPredicate(relationship.name))
        val r = D.nt(D.edgeIri(a.id, relationship.name, b.id))
        val props = relationship.properties.entries.mapNotNull { (k, v) ->
            when {
                k == "sourcePropositions" && v is Collection<*> -> v.joinToString(" ; ") { "dice:sourceProposition ${D.nt(D.propositionIri(it.toString()))}" }
                else -> scalar(v)?.let { "${D.nt(NodeFactory.createURI(D.NS + D.encode(k)))} $it" }
            }
        }.filter { it.isNotEmpty() }
        val reifier = (listOf("a dice:Relationship", "rdf:reifies <<( $s $p $o )>>") + props).joinToString(" ; ")
        sparql.update(
            D.PREFIXES + "DELETE { GRAPH $g { $r ?rp ?ro } } WHERE { GRAPH $g { $r ?rp ?ro } } ;\n" +
                "INSERT DATA { GRAPH $g { $s $p $o . $r $reifier } }",
        )
    }

    private fun loadWhere(pattern: String): List<NamedEntityData> {
        val ids = sparql.select(D.PREFIXES + "SELECT DISTINCT ?id WHERE { GRAPH $g { $pattern ?e a dice:Entity ; dice:entityId ?id } } ORDER BY ?id")
            .map { it.getLiteral("id").string }
        val byId = load(ids)
        return ids.mapNotNull { byId[it] }
    }

    private fun load(ids: List<String>): Map<String, NamedEntityData> {
        if (ids.isEmpty()) return emptyMap()
        val values = ids.distinct().joinToString(" ") { D.nt(D.entityIri(it)) }
        val rows = sparql.select(
            D.PREFIXES + "SELECT ?e ?id ?name ?desc ?uri ?props ?meta ?type WHERE { VALUES ?e { $values } GRAPH $g { " +
                "?e a dice:Entity ; dice:entityId ?id ; dice:name ?name ; dice:description ?desc ; dice:properties ?props ; dice:metadata ?meta . " +
                "OPTIONAL { ?e dice:uri ?uri } OPTIONAL { ?e a ?type FILTER(STRSTARTS(STR(?type), ${D.nt(D.str(D.TYPE_NS))})) } } }",
        )
        return rows.groupBy { it.getLiteral("id").string }.mapValues { (_, group) -> toEntity(group) }
    }

    private fun toEntity(rows: List<QuerySolution>): NamedEntityData {
        val first = rows.first()
        return SimpleNamedEntityData(
            id = first.getLiteral("id").string,
            uri = first.getLiteral("uri")?.string,
            name = first.getLiteral("name").string,
            description = first.getLiteral("desc").string,
            labels = rows.mapNotNull { it.getResource("type")?.uri?.removePrefix(D.TYPE_NS)?.let(D::decode) }.toSet(),
            properties = json.readValue(first.getLiteral("props").lexicalForm),
            metadata = json.readValue(first.getLiteral("meta").lexicalForm),
        )
    }

    private fun scalar(v: Any?): String? = when (v) {
        is String -> D.nt(D.str(v))
        is Boolean -> D.nt(D.bool(v))
        is Int, is Long, is Short -> D.nt(D.long((v as Number).toLong()))
        is Double, is Float -> D.nt(D.dbl((v as Number).toDouble()))
        else -> null
    }

    private fun embeddingText(entity: NamedEntityData): String =
        (listOf(entity.name, entity.description) + entity.labels()).joinToString(" ")

    companion object {
        /** Namespace of entity property predicates, for scalar properties. */
        const val PROP_NS = "https://embabel.com/dice/prop/"

        private const val PROPOSITION_TYPE = "Proposition"
    }
}
