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
import com.embabel.dice.metamodel.ObservedSchema
import com.embabel.dice.metamodel.ObservedSchemaSource
import org.jetbrains.annotations.ApiStatus
import java.time.Clock
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * What the SPARQL store actually holds, for metamodel drift detection.
 *
 * Unlike the Neo4j source, nothing has to be subtracted: DICE's own bookkeeping lives in its own
 * vocabulary and graphs, never in the domain namespaces. So for the whole store the entity types are the
 * classes in [DiceRdf.TYPE_NS] that entities in the entity graph carry, the relationship types are the
 * predicates in [DiceRdf.REL_NS], and the mention types are the types propositions were extracted with.
 * For one context, entity types are that context's mention types, and relationship types are those of
 * edges projected from that context's propositions, as in Neo4j.
 */
@ApiStatus.Experimental
class SparqlObservedSchemaSource @JvmOverloads constructor(
    private val sparql: SparqlConnector,
    private val kgGraph: String = D.DEFAULT_KG_GRAPH,
    private val clock: Clock = Clock.systemUTC(),
) : ObservedSchemaSource {

    override fun observe(contextId: ContextId?): ObservedSchema =
        if (contextId == null) {
            ObservedSchema(
                entityTypeNames = names(
                    "GRAPH <$kgGraph> { ?e a ?t } FILTER(STRSTARTS(STR(?t), ${D.nt(D.str(D.TYPE_NS))}))", D.TYPE_NS,
                ),
                relationshipTypeNames = relationshipTypes(""),
                capturedAt = clock.instant(),
                entityTypeBasis = ObservedSchema.EntityTypeBasis.GRAPH_LABELS,
                mentionTypeNames = mentionTypes("?g"),
            )
        } else {
            val ctx = D.nt(D.contextGraph(contextId.value))
            ObservedSchema(
                entityTypeNames = mentionTypes(ctx),
                relationshipTypeNames = relationshipTypes("GRAPH $ctx { ?src a dice:Proposition }"),
                capturedAt = clock.instant(),
                entityTypeBasis = ObservedSchema.EntityTypeBasis.MENTION_TYPES,
            )
        }

    private fun mentionTypes(graph: String): Set<String> = sparql.select(
        D.PREFIXES + "SELECT DISTINCT ?t WHERE { GRAPH $graph { ?p a dice:Proposition ; dice:mention ?m . ?m dice:entityType ?t } }",
    ).map { it.getLiteral("t").string }.toSet()

    /** Relationship predicates in the entity graph, optionally only edges projected from propositions matching [source]. */
    private fun relationshipTypes(source: String): Set<String> {
        val restriction = if (source.isEmpty()) "" else "?r rdf:reifies <<( ?s ?t ?o )>> ; dice:sourceProposition ?src . $source"
        return names(
            "GRAPH <$kgGraph> { ?s ?t ?o . $restriction } FILTER(STRSTARTS(STR(?t), ${D.nt(D.str(D.REL_NS))}))", D.REL_NS,
        )
    }

    private fun names(pattern: String, namespace: String): Set<String> =
        sparql.select(D.PREFIXES + "SELECT DISTINCT ?t WHERE { $pattern }")
            .map { D.decode(it.getResource("t").uri.removePrefix(namespace)) }.toSet()
}
