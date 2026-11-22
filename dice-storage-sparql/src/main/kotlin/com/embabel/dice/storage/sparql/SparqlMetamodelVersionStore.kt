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

import com.embabel.dice.metamodel.MetamodelVersion
import com.embabel.dice.metamodel.SweptBaselineStore
import com.embabel.dice.storage.MetamodelVersionRowMapper
import org.apache.jena.graph.NodeFactory
import org.jetbrains.annotations.ApiStatus
import org.slf4j.LoggerFactory
import java.time.Clock
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * Metamodel version history in the named graph `urn:dice:metamodel:versions`, encoded with the Neo4j
 * backend's `MetamodelVersionRowMapper`. A version is keyed by `(schemaName, contentHash)`: saving it
 * again refreshes its content and keeps its first-save time and its place in the history. A new version
 * takes the next sequence number for its schema in the same request that checks it is new. The swept
 * (reconciled) baseline is a pointer on the schema's own node.
 */
@ApiStatus.Experimental
class SparqlMetamodelVersionStore @JvmOverloads constructor(
    private val sparql: SparqlConnector,
    private val clock: Clock = Clock.systemUTC(),
) : SweptBaselineStore {

    private val logger = LoggerFactory.getLogger(SparqlMetamodelVersionStore::class.java)

    override fun saveVersion(version: MetamodelVersion) {
        val now = clock.instant()
        val row = MetamodelVersionRowMapper.bindMap(version, now) - SAVED_AT_KEYS
        val s = D.nt(Records.iri("metamodel-version", version.schemaName, version.contentHash))
        val schema = D.nt(D.str(version.schemaName))
        val rowLiteral = D.nt(D.json(Rows.toJson(row)))
        sparql.update(
            D.PREFIXES +
                // A known version: new content, same first-save time and sequence.
                "DELETE { GRAPH $G { $s dice:row ?old } } INSERT { GRAPH $G { $s dice:row $rowLiteral } } " +
                "WHERE { GRAPH $G { $s a dice:MetamodelVersion ; dice:row ?old } } ;\n" +
                "INSERT { GRAPH $G { $s a dice:MetamodelVersion ; dice:schemaName $schema ; " +
                "dice:contentHash ${D.nt(D.str(version.contentHash))} ; dice:sequence ?next ; dice:row $rowLiteral ; " +
                "dice:savedAt ${D.nt(D.str(now.toString()))} ; dice:savedAtEpochMillis ${D.nt(D.long(now.toEpochMilli()))} } } " +
                "WHERE { FILTER NOT EXISTS { GRAPH $G { $s a dice:MetamodelVersion } } " +
                "OPTIONAL { SELECT (MAX(?q) AS ?max) WHERE { GRAPH $G { ?v dice:schemaName $schema ; dice:sequence ?q } } } " +
                "BIND(COALESCE(?max, 0) + 1 AS ?next) }",
        )
    }

    override fun latestVersion(schemaName: String): MetamodelVersion? = versions(schemaName, "", "LIMIT 1").firstOrNull()

    override fun versionHistory(schemaName: String): List<MetamodelVersion> = versions(schemaName, "", "")

    override fun findVersion(schemaName: String, contentHash: String): MetamodelVersion? =
        versions(schemaName, "?v dice:contentHash ${D.nt(D.str(contentHash))} .", "LIMIT 1").firstOrNull()

    override fun markSwept(version: MetamodelVersion) {
        saveVersion(version)
        val s = D.nt(Records.iri("metamodel-schema", version.schemaName))
        sparql.update(
            D.PREFIXES + "DELETE { GRAPH $G { $s dice:sweptContentHash ?old } } WHERE { GRAPH $G { $s dice:sweptContentHash ?old } } ;\n" +
                "INSERT DATA { GRAPH $G { $s a dice:MetamodelSchema ; dice:schemaName ${D.nt(D.str(version.schemaName))} ; " +
                "dice:sweptContentHash ${D.nt(D.str(version.contentHash))} } }",
        )
    }

    override fun sweptVersion(schemaName: String): MetamodelVersion? {
        val hash = sparql.select(
            D.PREFIXES + "SELECT ?h WHERE { GRAPH $G { ${D.nt(Records.iri("metamodel-schema", schemaName))} dice:sweptContentHash ?h } }",
        ).firstOrNull()?.getLiteral("h")?.string ?: return null
        return findVersion(schemaName, hash)
    }

    private fun versions(schemaName: String, pattern: String, modifiers: String): List<MetamodelVersion> = sparql.select(
        D.PREFIXES + "SELECT ?row ?savedAt ?millis WHERE { GRAPH $G { ?v a dice:MetamodelVersion ; " +
            "dice:schemaName ${D.nt(D.str(schemaName))} ; dice:sequence ?seq ; dice:row ?row ; dice:savedAt ?savedAt ; " +
            "dice:savedAtEpochMillis ?millis . $pattern } } ORDER BY DESC(?seq) $modifiers",
    ).mapNotNull { r ->
        val row = Rows.fromJson(r.getLiteral("row").lexicalForm) +
            mapOf("savedAt" to r.getLiteral("savedAt").string, "savedAtEpochMillis" to r.getLiteral("millis").long)
        runCatching { MetamodelVersionRowMapper.fromRow(row) }
            .onFailure { logger.warn("Skipping unreadable metamodel version: {}", it.message) }
            .getOrNull()
    }

    private companion object {
        val G = D.nt(NodeFactory.createURI("urn:dice:metamodel:versions"))
        val SAVED_AT_KEYS = setOf("savedAt", "savedAtEpochMillis")
    }
}
