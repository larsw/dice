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

import org.apache.lucene.document.Document
import org.apache.lucene.document.Field
import org.apache.lucene.document.KnnFloatVectorField
import org.apache.lucene.document.StringField
import org.apache.lucene.index.DirectoryReader
import org.apache.lucene.index.IndexWriter
import org.apache.lucene.index.IndexWriterConfig
import org.apache.lucene.index.Term
import org.apache.lucene.index.VectorSimilarityFunction
import org.apache.lucene.search.BooleanClause
import org.apache.lucene.search.BooleanQuery
import org.apache.lucene.search.IndexSearcher
import org.apache.lucene.search.KnnFloatVectorQuery
import org.apache.lucene.search.SearcherManager
import org.apache.lucene.search.TermQuery
import org.apache.lucene.store.ByteBuffersDirectory
import org.apache.lucene.store.Directory
import org.apache.lucene.store.FSDirectory
import org.jetbrains.annotations.ApiStatus
import java.io.Closeable
import java.nio.file.Path

/**
 * A nearest-neighbour index over proposition embeddings, kept beside the SPARQL store.
 *
 * The store stays the system of record: the index only proposes candidates, which the repository then
 * checks against the full query in SPARQL and scores exactly from the stored vectors. Before using the
 * index for a scope, the repository compares [count] with the store's own count of embedded propositions
 * in that scope; an index out of step is bypassed for an exact scan (and should be rebuilt). When too few
 * candidates survive the check, the repository also falls back to the scan. The index filters by context
 * before ranking, so one tenant's near neighbours never crowd out another's. An approximate index (HNSW)
 * can still miss a true neighbour, as any vector index can.
 */
@ApiStatus.Experimental
interface PropositionVectorIndex : Closeable {

    /**
     * Whether the store keeps this index in step by itself, as a jena-vector dataset does
     * ([JenaVectorQueryIndex]). The repository then never writes to it and does not compare counts before
     * using it; [upsert], [delete], [clear] and [count] are not called.
     */
    val maintainedByStore: Boolean get() = false

    fun upsert(id: String, contextId: String, vector: FloatArray)

    /** Many upserts; an index that commits per write overrides this to commit once. */
    fun upsertAll(entries: List<Triple<String, String, FloatArray>>) = entries.forEach { (id, ctx, v) -> upsert(id, ctx, v) }

    fun delete(id: String)

    /** Removes every entry of [contextId], or every entry when null. */
    fun clear(contextId: String?)

    /** How many entries [contextIds] holds (every context when null), including entries with a zero vector. */
    fun count(contextIds: Set<String>?): Int

    /** The ids nearest to [query] among entries in [contextIds] (any context when null), best first, at most [k]. */
    fun nearest(query: FloatArray, contextIds: Set<String>?, k: Int): List<String>

    override fun close() = Unit
}

/**
 * [PropositionVectorIndex] on Lucene's HNSW vector index, filtered by context inside the search (Lucene
 * runs an exact search when the filter is selective). In memory by default, or in a directory to survive
 * restarts; [SparqlPropositionRepository.rebuildVectorIndex] refills it from the store either way.
 */
@ApiStatus.Experimental
class LuceneVectorIndex private constructor(private val directory: Directory) : PropositionVectorIndex {

    private val writer = IndexWriter(directory, IndexWriterConfig())
    private val searchers = SearcherManager(writer, null)

    override fun upsert(id: String, contextId: String, vector: FloatArray) = upsertAll(listOf(Triple(id, contextId, vector)))

    override fun upsertAll(entries: List<Triple<String, String, FloatArray>>) {
        if (entries.isEmpty()) return
        entries.forEach { (id, contextId, vector) ->
            writer.updateDocument(
                Term(ID, id),
                Document().apply {
                    add(StringField(ID, id, Field.Store.YES))
                    add(StringField(CONTEXT, contextId, Field.Store.NO))
                    // Cosine is undefined for a zero vector, which matches nothing anyway: the entry is kept,
                    // so counts agree with the store, but carries no vector to search.
                    if (vector.any { it != 0f }) add(KnnFloatVectorField(VECTOR, vector, VectorSimilarityFunction.COSINE))
                },
            )
        }
        refresh()
    }

    override fun delete(id: String) {
        writer.deleteDocuments(Term(ID, id))
        refresh()
    }

    override fun clear(contextId: String?) {
        if (contextId == null) writer.deleteAll() else writer.deleteDocuments(Term(CONTEXT, contextId))
        refresh()
    }

    override fun count(contextIds: Set<String>?): Int {
        val searcher = searchers.acquire()
        try {
            return searcher.count(contextFilter(contextIds) ?: org.apache.lucene.search.MatchAllDocsQuery())
        } finally {
            searchers.release(searcher)
        }
    }

    private fun contextFilter(contextIds: Set<String>?) = contextIds?.let { ids ->
        BooleanQuery.Builder().apply { ids.forEach { add(TermQuery(Term(CONTEXT, it)), BooleanClause.Occur.SHOULD) } }.build()
    }

    override fun nearest(query: FloatArray, contextIds: Set<String>?, k: Int): List<String> {
        if (k <= 0 || query.all { it == 0f }) return emptyList()
        val filter = contextFilter(contextIds)
        val searcher: IndexSearcher = searchers.acquire()
        try {
            val hits = searcher.search(KnnFloatVectorQuery(VECTOR, query, k, filter), k)
            val fields = searcher.storedFields()
            return hits.scoreDocs.map { fields.document(it.doc).get(ID) }
        } finally {
            searchers.release(searcher)
        }
    }

    override fun close() {
        searchers.close()
        writer.close()
        directory.close()
    }

    private fun refresh() {
        writer.commit()
        searchers.maybeRefreshBlocking()
    }

    companion object {
        private const val ID = "id"
        private const val CONTEXT = "context"
        private const val VECTOR = "vector"

        @JvmStatic
        fun inMemory(): LuceneVectorIndex = LuceneVectorIndex(ByteBuffersDirectory())

        @JvmStatic
        fun inDirectory(path: Path): LuceneVectorIndex = LuceneVectorIndex(FSDirectory.open(path))

        init {
            DirectoryReader::class.java // fail fast if Lucene is missing
        }
    }
}
