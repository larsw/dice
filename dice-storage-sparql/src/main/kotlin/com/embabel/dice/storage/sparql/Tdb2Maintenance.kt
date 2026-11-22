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

import org.apache.jena.query.Dataset
import org.apache.jena.sparql.core.DatasetGraph
import org.apache.jena.sparql.core.DatasetGraphWrapper
import org.apache.jena.tdb2.DatabaseMgr
import org.apache.jena.tdb2.sys.TDBInternal
import org.jetbrains.annotations.ApiStatus
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.isRegularFile

/**
 * Keeps an embedded TDB2 dataset's disk use in check.
 *
 * TDB2 is copy-on-write: every write transaction writes new index blocks and keeps the old ones until the
 * database is compacted. DICE writes in many small transactions (one per save or batch), so a
 * write-heavy store grows far beyond its live data: in the benchmark, about 100 KB of disk per proposition
 * before compaction. [compact] writes a fresh generation holding only live data and deletes the old one.
 * Run it on a schedule (`embabel.dice.store.sparql.compact-interval`) or after bulk loads. A remote
 * Fuseki is compacted on the server (`POST /$/compact/{dataset}`).
 */
@ApiStatus.Experimental
object Tdb2Maintenance {

    private val logger = LoggerFactory.getLogger(Tdb2Maintenance::class.java)

    /**
     * Whether [dataset] is a TDB2 database on disk, the only kind compaction applies to, directly or under
     * wrappers (a jena-vector or jena-text dataset over TDB2).
     */
    @JvmStatic
    fun isCompactable(dataset: Dataset): Boolean =
        tdb2(dataset)?.let { !TDBInternal.getDatabaseContainer(it).location.isMem } ?: false

    /** The TDB2 dataset graph of [dataset], unwrapping wrappers; null when there is none. */
    private fun tdb2(dataset: Dataset): DatasetGraph? {
        var d: DatasetGraph? = dataset.asDatasetGraph()
        while (d != null && !TDBInternal.isTDB2(d)) d = (d as? DatasetGraphWrapper)?.wrapped
        return d
    }

    /**
     * Compacts [dataset] and deletes the old generation. Writers wait while it runs; readers continue.
     *
     * @return The directory's size in bytes before and after.
     */
    @JvmStatic
    fun compact(dataset: Dataset): Pair<Long, Long> {
        require(isCompactable(dataset)) { "Only a disk-backed TDB2 dataset can be compacted" }
        val tdb2 = tdb2(dataset)!!
        val dir = Path.of(TDBInternal.getDatabaseContainer(tdb2).location.directoryPath)
        val before = sizeOf(dir)
        DatabaseMgr.compact(tdb2, true)
        val after = sizeOf(dir)
        logger.info("Compacted TDB2 at {}: {} MB -> {} MB", dir, before / MB, after / MB)
        return before to after
    }

    /** Bytes under [dir]. */
    @JvmStatic
    fun sizeOf(dir: Path): Long = Files.walk(dir).use { paths -> paths.filter { it.isRegularFile() }.mapToLong(Files::size).sum() }

    private const val MB = 1024L * 1024L
}
