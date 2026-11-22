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
import com.embabel.dice.incremental.AnalysisBookmark
import com.embabel.dice.incremental.BookmarkKey
import com.embabel.dice.incremental.ChunkHistoryStore
import com.embabel.dice.incremental.HashKey
import com.embabel.dice.incremental.ProcessedChunkRecord
import org.apache.jena.graph.Node
import org.apache.jena.graph.NodeFactory
import org.jetbrains.annotations.ApiStatus
import java.time.Instant
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Processed-chunk history in its own named graph per context (`urn:dice:chunks:{contextId}`), so clearing
 * a context drops one graph. A chunk is keyed by `(context, content hash)`; recording it again replaces
 * the record, as the Neo4j store's merge by id does.
 */
@ApiStatus.Experimental
class SparqlChunkHistoryStore(private val sparql: SparqlConnector) : ChunkHistoryStore {

    override fun isProcessed(key: HashKey): Boolean =
        sparql.ask(D.PREFIXES + "ASK { GRAPH ${g(key.contextId.value)} { ${D.nt(chunkIri(key))} a dice:ProcessedChunk } }")

    override fun recordProcessed(record: ProcessedChunkRecord) {
        val s = D.nt(chunkIri(record.hashKey))
        val g = g(record.hashKey.contextId.value)
        sparql.update(
            D.PREFIXES + "DELETE { GRAPH $g { $s ?p ?o } } WHERE { GRAPH $g { $s ?p ?o } } ;\n" +
                "INSERT DATA { GRAPH $g { $s a dice:ProcessedChunk ; " +
                "dice:contextId ${D.nt(D.str(record.hashKey.contextId.value))} ; " +
                "dice:contentHash ${D.nt(D.str(record.hashKey.contentHash))} ; " +
                "dice:sourceId ${D.nt(D.str(record.bookmarkKey.sourceId))} ; " +
                "dice:startIndex ${D.nt(D.int(record.startIndex))} ; dice:endIndex ${D.nt(D.int(record.endIndex))} ; " +
                "dice:processedAt ${D.nt(D.dateTime(record.processedAt))} } }",
        )
    }

    override fun getLastBookmark(key: BookmarkKey): AnalysisBookmark? {
        val row = sparql.select(
            D.PREFIXES + "SELECT ?end ?at WHERE { GRAPH ${g(key.contextId.value)} { " +
                "?c a dice:ProcessedChunk ; dice:sourceId ${D.nt(D.str(key.sourceId))} ; dice:endIndex ?end ; dice:processedAt ?at ; " +
                "dice:contentHash ?h } } ORDER BY DESC(?at) DESC(?end) DESC(?h) LIMIT 1",
        ).firstOrNull() ?: return null
        return AnalysisBookmark(key.sourceId, row.getLiteral("end").int, Instant.parse(row.getLiteral("at").lexicalForm))
    }

    override fun clearByContext(contextId: ContextId) = sparql.update("DROP SILENT GRAPH ${g(contextId.value)}")

    override fun clearByContextValue(contextIdValue: String) = clearByContext(ContextId(contextIdValue))

    override fun clearAll() = sparql.update(
        D.PREFIXES + "DELETE { GRAPH ?g { ?s ?p ?o } } WHERE { GRAPH ?g { ?s ?p ?o } " +
            "FILTER(STRSTARTS(STR(?g), ${D.nt(D.str(GRAPH_PREFIX))})) }",
    )

    private fun g(contextId: String): String = D.nt(NodeFactory.createURI(GRAPH_PREFIX + D.encode(contextId)))

    private fun chunkIri(key: HashKey): Node =
        NodeFactory.createURI("urn:dice:chunk:" + D.encode(key.contextId.value) + "/" + D.encode(key.contentHash))

    private companion object {
        const val GRAPH_PREFIX = "urn:dice:chunks:"
    }
}
