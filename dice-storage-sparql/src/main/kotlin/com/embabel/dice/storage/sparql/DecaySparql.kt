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

import java.time.Instant
import com.embabel.dice.storage.sparql.DiceRdf as D

/**
 * `Proposition.effectiveConfidenceAt(asOf, k)` as a SPARQL expression, so decayed confidence can be
 * filtered and ordered on inside the store, live, with no materialised column to go stale.
 *
 * A transcript of the Kotlin, branch for branch:
 * - retracted (`invalidatedAt <= asOf`) → 0;
 * - with a valid window (`validFrom` set): outside it → 0; a closed window → the raw confidence; an
 *   open-ended one decays from `validFrom`;
 * - otherwise decays from the anchor `max(contentRevised, lastAccessed)`.
 *
 * Decay is `confidence * exp(-decay * k * days)`, with `days` the whole days elapsed, clamped at 0, as
 * `Duration.toDays()` counts them. `dateTime - dateTime` gives an `xsd:dayTimeDuration` in ARQ, and
 * `fn:days-from-duration` reads its whole days. A start later than `asOf` is clamped to zero days before
 * subtracting, because in Jena 6.2 that subtraction came back as a positive day count. `math:exp` is the
 * XPath function ARQ implements. A SPARQL store without these functions should run with decay evaluated
 * in Kotlin (`decayInQuery = false`).
 */
internal object DecaySparql {

    const val PREFIXES = "PREFIX fn: <http://www.w3.org/2005/xpath-functions#>\n" +
        "PREFIX math: <http://www.w3.org/2005/xpath-functions/math#>\n"

    /** The variable [lines] binds for this `k`; distinct per `k`, so two decay rates can share a pattern. */
    fun variable(k: Double): String = "?ec_" + k.toString().replace('.', '_').replace('-', 'm')

    /** Lines binding [variable] for `?p`, evaluated at [asOf]. */
    fun lines(asOf: Instant, k: Double): List<String> {
        val v = variable(k)
        val t = v.removePrefix("?")
        val at = D.nt(D.dateTime(asOf))
        val kk = D.nt(D.dbl(k))
        return listOf(
            "?p dice:confidence ?${t}_conf ; dice:decay ?${t}_decay ; dice:contentRevised ?${t}_cr ; dice:lastAccessed ?${t}_la .",
            "OPTIONAL { ?p dice:validFrom ?${t}_vf } OPTIONAL { ?p dice:validTo ?${t}_vt } OPTIONAL { ?p dice:invalidatedAt ?${t}_inv }",
            "BIND(IF(?${t}_cr > ?${t}_la, ?${t}_cr, ?${t}_la) AS ?${t}_anchor)",
            // Clamp before subtracting: ARQ's days-from-duration loses the sign of a negative duration.
            "BIND(IF(?${t}_anchor > $at, 0, fn:days-from-duration($at - ?${t}_anchor)) AS ?${t}_da)",
            "BIND(IF(BOUND(?${t}_vf) && ?${t}_vf <= $at, fn:days-from-duration($at - ?${t}_vf), 0) AS ?${t}_dv)",
            "BIND(" +
                "IF(BOUND(?${t}_inv) && ?${t}_inv <= $at, 0.0e0, " +
                "IF(BOUND(?${t}_vf), " +
                "IF($at < ?${t}_vf || (BOUND(?${t}_vt) && $at >= ?${t}_vt), 0.0e0, " +
                "IF(BOUND(?${t}_vt), ?${t}_conf, ?${t}_conf * math:exp(-1 * ?${t}_decay * $kk * ?${t}_dv))), " +
                "?${t}_conf * math:exp(-1 * ?${t}_decay * $kk * ?${t}_da)))" +
                " AS $v)",
        )
    }
}
