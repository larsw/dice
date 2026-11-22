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
import com.embabel.common.ai.model.EmbeddingService
import com.embabel.common.ai.model.PricingModel
import com.embabel.common.core.types.TextSimilaritySearchRequest
import com.embabel.dice.proposition.EntityMention
import com.embabel.dice.proposition.GraphQueryCapable
import com.embabel.dice.proposition.MentionRole
import com.embabel.dice.proposition.Proposition
import com.embabel.dice.proposition.PropositionQuery
import com.embabel.dice.proposition.PropositionQuery.OrderBy
import com.embabel.dice.proposition.PropositionRepository
import com.embabel.dice.query.graph.GraphNeighborhood
import org.apache.jena.tdb2.TDB2Factory
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Test
import kotlin.random.Random
import kotlin.system.measureNanoTime

/**
 * The cross-backend benchmark, SPARQL side. Off by default:
 * `./mvnw -pl dice-storage-sparql test -Dtest=SparqlBenchmarkTest -Ddice.bench=true [-Ddice.bench.n=50000]
 * [-Ddice.bench.modes=http,embedded,lucene]`. The Neo4j side is `DrivineBenchmarkIntegrationTest` in
 * dice-storage, on the same data from the same generator.
 */
class SparqlBenchmarkTest {

    @Test
    fun benchmark() {
        assumeTrue(System.getProperty("dice.bench") == "true", "set -Ddice.bench=true to run")
        val n = Integer.getInteger("dice.bench.n", 50_000)
        val modes = System.getProperty("dice.bench.modes", "http,embedded,lucene").split(',')
        for (mode in modes) {
            val repo = when (mode) {
                "http" -> {
                    FusekiTestServer.reset()
                    SparqlPropositionRepository(FusekiTestServer.connector(), BenchEmbeddings)
                }
                "embedded" -> SparqlPropositionRepository(SparqlConnector.dataset(TDB2Factory.createDataset()), BenchEmbeddings)
                "disk" -> {
                    // Compacted every dice.bench.compactEvery propositions: TDB2 keeps every old block until compacted.
                    val dir = java.nio.file.Files.createTempDirectory("dice-bench-tdb2")
                    val dataset = TDB2Factory.connectDataset(dir.toString())
                    val diskRepo = SparqlPropositionRepository(SparqlConnector.dataset(dataset), BenchEmbeddings)
                    try {
                        val compactEvery = Integer.getInteger("dice.bench.compactEvery", 50_000)
                        BenchScenario.run("sparql-$mode", diskRepo, diskRepo, n, afterBatch = { saved ->
                            // Never fill the disk: stop well before it runs out.
                            check(dir.toFile().usableSpace > 8L * 1_073_741_824) { "less than 8 GB free on the benchmark's disk; stopping" }
                            if (saved % compactEvery == 0) {
                                val (before, after) = Tdb2Maintenance.compact(dataset)
                                println("BENCH sparql-disk   compaction at $saved: ${before / 1_048_576} MB -> ${after / 1_048_576} MB")
                            }
                        })
                    } finally {
                        dir.toFile().deleteRecursively()
                    }
                    continue
                }
                "lucene" -> SparqlPropositionRepository(
                    SparqlConnector.dataset(TDB2Factory.createDataset()), BenchEmbeddings, vectorIndex = LuceneVectorIndex.inMemory(),
                )
                else -> error("unknown mode $mode")
            }
            BenchScenario.run("sparql-$mode", repo, repo, n)
        }
    }
}

/** Deterministic 16-dimension embeddings, the same function as dice-storage's FakeEmbeddingService. */
internal object BenchEmbeddings : EmbeddingService {
    override val dimensions: Int = 16
    override val name: String = "bench"
    override val provider: String = "bench"
    override val pricingModel: PricingModel? = null
    override fun embed(text: String): FloatArray =
        FloatArray(dimensions) { i -> Random(text.hashCode().toLong() * 1_000_003L + i).nextDouble(-1.0, 1.0).toFloat() }
    override fun embed(texts: List<String>): List<FloatArray> = texts.map(::embed)
}

/**
 * The scenario both backends run: [n] propositions over 50 contexts, two entity mentions each, with one hub
 * entity per context on 5% of the propositions. Copied verbatim into dice-storage's benchmark.
 */
internal object BenchScenario {

    const val CONTEXTS = 50

    fun data(n: Int): Sequence<Proposition> {
        val rnd = Random(42)
        val perContext = n / CONTEXTS
        val entities = maxOf(perContext / 4, 4)
        return (0 until n).asSequence().map { i ->
            val c = i % CONTEXTS
            val a = if (rnd.nextDouble() < 0.05) "hub" else "e${rnd.nextInt(entities)}"
            val b = "e${rnd.nextInt(entities)}"
            Proposition(
                id = "p$i",
                contextId = ContextId("ctx-$c"),
                text = "fact $i in ctx-$c about $a and $b",
                mentions = listOf(
                    EntityMention(a, "Thing", "c$c-$a", MentionRole.SUBJECT),
                    EntityMention(b, "Thing", "c$c-$b", MentionRole.OBJECT),
                ),
                confidence = rnd.nextDouble(0.3, 1.0),
                importance = rnd.nextDouble(),
                decay = listOf(0.0, 0.01, 0.1)[rnd.nextInt(3)],
            )
        }
    }

    fun run(
        label: String,
        repo: PropositionRepository,
        graph: GraphQueryCapable,
        n: Int,
        beforeQueries: () -> Unit = {},
        afterBatch: (Int) -> Unit = {},
    ) {
        var saved = 0
        var maintenance = 0L
        val saveMs = measureNanoTime {
            data(n).chunked(500).forEach { batch ->
                repo.saveAll(batch)
                saved += batch.size
                maintenance += measureNanoTime { afterBatch(saved) }
            }
        } / 1e6 - maintenance / 1e6
        report(label, "saveAll x$n (batches of 500)", saveMs, perItem = n)
        beforeQueries()
        val ctx = ContextId("ctx-7")
        timed(label, "query: ctx + minConfidence 0.8, IMPORTANCE_DESC, limit 20") {
            repo.query(PropositionQuery.forContextId(ctx).copy(minConfidence = 0.8, orderBy = OrderBy.IMPORTANCE_DESC, limit = 20))
        }
        timed(label, "query: ctx + entity") { repo.query(PropositionQuery.forContextId(ctx).copy(entityId = "c7-e3")) }
        timed(label, "query: ctx + hub entity") { repo.query(PropositionQuery.forContextId(ctx).copy(entityId = "c7-hub")) }
        timed(label, "query: ctx, EFFECTIVE_CONFIDENCE_DESC, limit 20") {
            repo.query(PropositionQuery.forContextId(ctx).withOrderBy(OrderBy.EFFECTIVE_CONFIDENCE_DESC).copy(limit = 20))
        }
        timed(label, "count: ctx + minEffectiveConfidence 0.5") { repo.count(PropositionQuery.forContextId(ctx).withMinEffectiveConfidence(0.5)) }
        timed(label, "neighborhood depth 2, normal entity, scoped") { graph.neighborhood("c7-e3", 2, ctx) }
        timed(label, "neighborhood depth 2, hub entity, scoped") { graph.neighborhood("c7-hub", 2, ctx) }
        timed(label, "neighborhood depth 3, normal entity, scoped") { graph.neighborhood("c7-e3", 3, ctx) }
        timed(label, "pathBetween two normal entities, scoped") { graph.pathBetween("c7-e1", "c7-e2", ctx) }
        timed(label, "vector top 10, scoped to ctx") {
            repo.findSimilarWithScores(TextSimilaritySearchRequest("fact about e3", 0.0, 10), PropositionQuery.forContextId(ctx))
        }
    }

    private fun timed(label: String, op: String, block: () -> Any?) {
        block() // warm
        val runs = 5
        var size = 0
        val ms = (1..runs).sumOf { measureNanoTime { size = sizeOf(block()) } } / 1e6 / runs
        report(label, "$op -> $size", ms)
    }

    private fun sizeOf(result: Any?): Int = when (result) {
        is Collection<*> -> result.size
        is GraphNeighborhood -> result.neighbours.size
        is Int -> result
        else -> -1
    }

    private fun report(label: String, op: String, ms: Double, perItem: Int? = null) {
        val extra = perItem?.let { " (%.3f ms each)".format(ms / it) } ?: ""
        println("BENCH %-16s %-62s %10.1f ms%s".format(label, op, ms, extra))
    }
}
