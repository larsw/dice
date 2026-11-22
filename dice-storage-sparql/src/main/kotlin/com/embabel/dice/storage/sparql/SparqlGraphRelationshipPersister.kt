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
import com.embabel.dice.projection.graph.GraphProjector
import com.embabel.dice.projection.graph.GraphRelationshipPersister
import com.embabel.dice.projection.graph.ProjectedRelationship
import com.embabel.dice.projection.graph.RelationshipPersistenceResult
import com.embabel.dice.proposition.ProjectionResults
import com.embabel.dice.proposition.Proposition
import org.apache.jena.graph.Node
import org.apache.jena.graph.NodeFactory
import org.apache.jena.graph.Triple
import org.jetbrains.annotations.ApiStatus
import org.slf4j.LoggerFactory
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Writes projected relationships into the entity graph as RDF 1.2.
 *
 * A relationship `A -[WORKS_AT]-> B` becomes the asserted triple `<A> rel:WORKS_AT <B>` in the entity graph
 * (a named graph, [DiceRdf.DEFAULT_KG_GRAPH] by default), so the graph reads as ordinary linked data. Its
 * properties — confidence, decay, description, authority tier, and the propositions it was projected from —
 * hang off a *reifier*, `?r rdf:reifies <<( <A> rel:WORKS_AT <B> )>>`, the RDF 1.2 way to talk about a
 * triple without a node per relationship in the graph's main shape.
 *
 * The asserted triple is shared, but each context whose propositions back the edge gets its own reifier,
 * named from `(source, type, target, context)` and carrying `dice:contextId`, so one context's confidence
 * or authority never overwrites another's, and per-context access rules can apply to edge properties.
 * Persisting the same relationship again replaces its properties in each context instead of adding a
 * second edge: the upsert `mergeRelationship` gives the Neo4j backend. Each write is one SPARQL Update
 * request.
 *
 * Entity and proposition IRIs are the ones [SparqlPropositionRepository] mints, so a single SPARQL query can
 * go from a relationship to the text of the propositions behind it.
 */
@ApiStatus.Experimental
class SparqlGraphRelationshipPersister @JvmOverloads constructor(
    private val sparql: SparqlConnector,
    kgGraph: String = D.DEFAULT_KG_GRAPH,
) : GraphRelationshipPersister {

    private val logger = LoggerFactory.getLogger(SparqlGraphRelationshipPersister::class.java)
    private val graph: Node = NodeFactory.createURI(kgGraph)

    override fun persist(results: ProjectionResults<ProjectedRelationship>): RelationshipPersistenceResult =
        persist(results.projected)

    override fun persist(relationships: List<ProjectedRelationship>): RelationshipPersistenceResult {
        val persisted = mutableSetOf<String>()
        val failed = mutableSetOf<String>()
        val errors = mutableListOf<String>()
        for (r in relationships) {
            try {
                persistRelationship(r)
                persisted += r.edgeRef
            } catch (e: Exception) {
                failed += r.edgeRef
                errors += "Failed to persist ${r.infoString(false)}: ${e.message}"
                logger.warn("Failed to persist {}", r.infoString(false), e)
            }
        }
        return RelationshipPersistenceResult(
            persistedCount = persisted.size,
            failedCount = failed.size,
            errors = errors,
            persistedRelationshipRefs = persisted,
            failedRelationshipRefs = failed,
        )
    }

    override fun persistRelationship(relationship: ProjectedRelationship) {
        val s = D.entityIri(relationship.sourceId)
        val o = D.entityIri(relationship.targetId)
        val p = D.relPredicate(relationship.type)
        val tripleTerm = "<<( ${D.nt(s)} ${D.nt(p)} ${D.nt(o)} )>>"
        val entities = listOf(relationship.sourceId to s, relationship.targetId to o).flatMap { (id, iri) ->
            listOf(Triple.create(iri, D.rdfType, D.classEntity), Triple.create(iri, D.entityId, D.str(id)))
        }
        // One reifier per context whose propositions back the edge, so contexts never overwrite each other's
        // edge properties. Source propositions the store does not hold share one context-free reifier.
        val byContext = contextsOf(relationship.sourcePropositionIds)
        val groups: Map<String?, List<String>> = relationship.sourcePropositionIds.groupBy { byContext[it] }
            .ifEmpty { mapOf(null to emptyList()) }
        val g = D.nt(graph)
        val ops = groups.flatMap { (contextId, sources) ->
            val reifier = D.edgeIri(relationship.sourceId, relationship.type, relationship.targetId, contextId)
            val props = buildList {
                add(Triple.create(reifier, D.rdfType, D.classRelationship))
                add(Triple.create(reifier, D.confidence, D.dbl(relationship.confidence)))
                if (relationship.decay > 0) add(Triple.create(reifier, D.decay, D.dbl(relationship.decay)))
                relationship.description?.let { add(Triple.create(reifier, D.description, D.str(it))) }
                relationship.authority?.let { add(Triple.create(reifier, D.authority, D.str(it.name))) }
                contextId?.let { add(Triple.create(reifier, D.contextId, D.str(it))) }
                sources.forEach { add(Triple.create(reifier, D.sourceProposition, D.propositionIri(it))) }
            }
            listOf(
                "DELETE { GRAPH $g { ${D.nt(reifier)} ?pp ?oo } } WHERE { GRAPH $g { ${D.nt(reifier)} ?pp ?oo } }",
                "INSERT DATA { GRAPH $g {\n${PropositionRdfMapper.block(entities)}\n${D.nt(s)} ${D.nt(p)} ${D.nt(o)} .\n" +
                    "${D.nt(reifier)} rdf:reifies $tripleTerm .\n${PropositionRdfMapper.block(props)}\n} }",
            )
        }
        sparql.update(D.PREFIXES + ops.joinToString(" ;\n"))
    }

    /** The context of each source proposition the store holds. */
    private fun contextsOf(propositionIds: List<String>): Map<String, String> {
        if (propositionIds.isEmpty()) return emptyMap()
        return sparql.select(
            D.PREFIXES + "SELECT ?id ?ctx WHERE { VALUES ?p { ${propositionIds.distinct().joinToString(" ") { D.nt(D.propositionIri(it)) }} } " +
                "GRAPH ?g { ?p dice:id ?id ; dice:contextId ?ctx } }",
        ).associate { it.getLiteral("id").string to it.getLiteral("ctx").string }
    }

    override fun projectAndPersist(
        propositions: List<Proposition>,
        graphProjector: GraphProjector,
        schema: DataDictionary,
    ): Pair<ProjectionResults<ProjectedRelationship>, RelationshipPersistenceResult> {
        val results = graphProjector.projectAll(propositions, schema)
        return results to persist(results)
    }
}
