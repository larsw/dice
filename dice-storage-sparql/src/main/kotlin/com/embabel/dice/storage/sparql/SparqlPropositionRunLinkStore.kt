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

import com.embabel.dice.proposition.extraction.ExtractionRunKey
import com.embabel.dice.proposition.extraction.ExtractionRunNotFoundException
import com.embabel.dice.proposition.extraction.ExtractionRunRef
import com.embabel.dice.proposition.extraction.PropositionRunLinkScopeException
import com.embabel.dice.proposition.extraction.PropositionRunLinkStore
import org.apache.jena.graph.NodeFactory
import org.jetbrains.annotations.ApiStatus
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Links between propositions and the extraction runs that produced them, in the named graph
 * `urn:dice:run-links`, one node per `(context, run, proposition)`.
 *
 * A link needs the run in [SparqlExtractionRunStore]'s graph and the proposition in its context's graph,
 * both in the same tenant. Each insert repeats both checks in its own `WHERE`, so a run or proposition
 * deleted between the check and the write leaves no link. Deleting a proposition through
 * [SparqlPropositionRepository] deletes its links, so a later proposition reusing the id does not inherit
 * them; reads also skip any link whose proposition is gone.
 */
@ApiStatus.Experimental
class SparqlPropositionRunLinkStore(private val sparql: SparqlConnector) : PropositionRunLinkStore {

    override fun link(key: ExtractionRunKey, propositionIds: Collection<String>): Int {
        val ids = propositionIds.distinct()
        if (ids.isEmpty()) return 0
        val run = D.nt(SparqlExtractionRunStore.runIri(key))
        val ctx = D.nt(D.contextGraph(key.contextId.value))
        if (!sparql.ask(D.PREFIXES + "ASK { GRAPH <${SparqlExtractionRunStore.GRAPH}> { $run a dice:ExtractionRun } }")) {
            throw ExtractionRunNotFoundException(key)
        }
        val held = sparql.select(
            D.PREFIXES + "SELECT ?p WHERE { VALUES ?p { ${ids.joinToString(" ") { D.nt(D.propositionIri(it)) }} } " +
                "GRAPH $ctx { ?p a dice:Proposition } }",
        ).map { D.propositionIdOf(it.getResource("p").uri) }.toSet()
        val missing = ids.filterNot { it in held }
        if (missing.isNotEmpty()) throw PropositionRunLinkScopeException(key, missing)

        sparql.update(
            D.PREFIXES + ids.joinToString(" ;\n") { id ->
                val l = D.nt(Records.iri("run-link", key.contextId.value, key.runRef.runId, id))
                "INSERT { GRAPH $G { $l a dice:RunLink ; dice:contextId ${D.nt(D.str(key.contextId.value))} ; " +
                    "dice:runId ${D.nt(D.str(key.runRef.runId))} ; dice:propositionId ${D.nt(D.str(id))} } } " +
                    "WHERE { GRAPH <${SparqlExtractionRunStore.GRAPH}> { $run a dice:ExtractionRun } " +
                    "GRAPH $ctx { ${D.nt(D.propositionIri(id))} a dice:Proposition } }"
            },
        )
        return ids.size
    }

    override fun runsOf(contextIdValue: String, propositionId: String, limit: Int): List<ExtractionRunRef> {
        require(limit > 0) { "limit must be positive, was $limit" }
        return sparql.select(
            D.PREFIXES + "SELECT DISTINCT ?run WHERE { GRAPH $G { ?l dice:contextId ${D.nt(D.str(contextIdValue))} ; " +
                "dice:propositionId ${D.nt(D.str(propositionId))} ; dice:runId ?run } " +
                "GRAPH ${D.nt(D.contextGraph(contextIdValue))} { ${D.nt(D.propositionIri(propositionId))} a dice:Proposition } } " +
                "ORDER BY ?run LIMIT $limit",
        ).map { ExtractionRunRef(it.getLiteral("run").string) }
    }

    override fun propositionsOf(key: ExtractionRunKey, limit: Int): List<String> {
        require(limit > 0) { "limit must be positive, was $limit" }
        return sparql.select(
            D.PREFIXES + "SELECT DISTINCT ?pid WHERE { GRAPH $G { ?l dice:contextId ${D.nt(D.str(key.contextId.value))} ; " +
                "dice:runId ${D.nt(D.str(key.runRef.runId))} ; dice:propositionId ?pid } " +
                "GRAPH ${D.nt(D.contextGraph(key.contextId.value))} { ?p dice:id ?pid } } ORDER BY ?pid LIMIT $limit",
        ).map { it.getLiteral("pid").string }
    }

    internal companion object {
        const val GRAPH = "urn:dice:run-links"
        private val G = D.nt(NodeFactory.createURI(GRAPH))
    }
}
