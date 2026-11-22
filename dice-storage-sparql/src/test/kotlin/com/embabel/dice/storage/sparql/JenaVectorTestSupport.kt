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

import com.embabel.dice.conformance.ConformanceEmbeddingService
import org.apache.jena.query.Dataset
import org.apache.jena.query.DatasetFactory
import org.apache.jena.rdf.model.ModelFactory
import java.io.StringReader

/**
 * jena-vector datasets for tests, built from assembler descriptions, so no test code depends on jena-vector
 * classes. jena-vector is a test dependency only under the Maven profile `jena-vector`; without it, the
 * tests that need it are skipped (`@EnabledIf` on [isAvailable]).
 */
object JenaVectorTestSupport {

    /** The dimension of [ConformanceEmbeddingService]'s embeddings, which every test here uses. */
    const val DIMENSION = ConformanceEmbeddingService.DEFAULT_DIMENSIONS

    @JvmStatic
    fun isAvailable(): Boolean = runCatching { Class.forName("org.apache.jena.query.vector.VectorQuery") }.isSuccess

    /** The assembler description of a vector dataset over in-memory TDB2, indexing dice:embedding. */
    fun description(dimension: Int = DIMENSION, location: String = "--mem--") = """
        PREFIX vec:  <http://jena.apache.org/vector#>
        PREFIX tdb2: <http://jena.apache.org/2016/tdb#>

        <urn:test:dataset> a vec:VectorDataset ;
            vec:dataset   <urn:test:tdb> ;
            vec:index     <urn:test:index> ;
            vec:predicate <${DiceRdf.NS}embedding> .

        <urn:test:tdb> a tdb2:DatasetTDB2 ; tdb2:location "$location" .

        <urn:test:index> a vec:InMemoryIndex ; vec:dimension $dimension ; vec:metric "cosine" .
    """.trimIndent()

    /** A new vector dataset over in-memory TDB2, with an exact in-memory index. */
    fun dataset(dimension: Int = DIMENSION): Dataset {
        val model = ModelFactory.createDefaultModel().read(StringReader(description(dimension)), null, "TTL")
        // assemble(Model, Resource) takes a type, not a root; assemble(Resource) takes the root.
        return DatasetFactory.assemble(model.getResource("urn:test:dataset"))
    }
}
