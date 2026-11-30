# SPARQL backend: Apache Jena as an alternative to Neo4j

EXPERIMENTAL. DICE can keep everything it stores in an RDF store, Apache Jena (a Fuseki server over
HTTP, or a TDB2 dataset in process), instead of Neo4j. The backend is the module `dice-storage-sparql`
with its starter `dice-starter-sparql`. Both are built and tested in the reactor but not published.
The work followed [`specs/sparql-backend-parity-plan.md`](../../specs/sparql-backend-parity-plan.md).

**Status.** Feature parity with the Neo4j backend: every store SPI DICE persists through has a SPARQL
implementation, and each passes the same conformance suite the Neo4j one runs. Spring Boot wiring
replaces the in-memory stores the same way the Neo4j wiring does. On some points the SPARQL backend
goes further than Neo4j (filtered vector search declared and passing its suite, effective confidence
computed live, context-scoped edge properties). The differences that remain are listed under
[Known differences](#known-differences-and-follow-ups).

## Using it

```yaml
embabel:
  dice:
    store:
      sparql:
        enabled: true
        location: /var/lib/dice/tdb2      # embedded TDB2, full transactions
        # url: http://localhost:3030/dice  # or a Fuseki dataset service over HTTP
        # assembler: /etc/dice/dataset.ttl # or an embedded dataset from a Jena assembler file
        vector-index: lucene               # optional: lucene, jena-vector, or none (exact scan, the default)
```

With none of `location`, `url` and `assembler`, an in-memory TDB2 dataset is used, which does not survive a
restart.
`SparqlStorageAutoConfiguration` runs before DICE's own storage auto-configuration. Every store there
backs off when a bean of its interface exists, so the SPARQL stores replace the in-memory ones. Every
SPARQL bean backs off the same way, so an application can still replace any one of them.

Without Spring, build the pieces directly:

```kotlin
val tx = SparqlTransactionManager(TDB2Factory.connectDataset("/var/lib/dice/tdb2"))
val connector = tx.connector()                       // or SparqlConnector.fuseki("http://…/dice")
val propositions = SparqlPropositionRepository(connector, embeddingService)
val entities = SparqlNamedEntityDataRepository(connector, dataDictionary)
```

## What is built

| SPI | SPARQL implementation | Evidence |
|---|---|---|
| `PropositionRepository` (+ `GraphQueryCapable`, `SourceRevisionQueryCapable`, `ProvenanceSubtractionCapable`, `FilteredVectorSearch`) | `SparqlPropositionRepository` | Store contract on Fuseki/TDB2, Fuseki in-memory and embedded TDB2; graph parity with the portable walk; filtered-vector contract (with and without a vector index); ported subtraction atomicity cases |
| `ScopedReads`, `ScopedVectorSearch` | `scopedReads()` | Ported in-memory cases, plus live-decay criteria the Neo4j view leaves out |
| `DecayManager` | `SparqlDecayManager` | Materialised value equals `effectiveConfidenceAt`; same sweep outcome as in-memory |
| `ChunkHistoryStore` | `SparqlChunkHistoryStore` | Conformance suite (10) |
| `ProjectionRecordStore` | `SparqlProjectionRecordStore` | Conformance suite (11) |
| `CollectorRecordStore` | `SparqlCollectorRecordStore` | Conformance suite (10) |
| `CollectorTraceStore`, `CollectorTraceQuery` | `SparqlCollectorTraceStore` | Conformance suite (10) |
| `SweptBaselineStore` | `SparqlMetamodelVersionStore` | Conformance suite (10) |
| `DriftReportStore` | `SparqlDriftReportStore` | Conformance suite (12) |
| `ExtractionRunStore` | `SparqlExtractionRunStore` | Conformance suite (67) |
| `PropositionRunLinkStore` | `SparqlPropositionRunLinkStore` | Conformance suite (15) + no-revive case |
| `AuditLog` (`AbstractAuditLog`) | `SparqlAuditLog` | Conformance suite (5) |
| `ObservedSchemaSource` | `SparqlObservedSchemaSource` | Whole-store and per-context cases |
| `GraphRelationshipPersister` | `SparqlGraphRelationshipPersister` | RDF 1.2 shape, upsert, per-context properties, joins to propositions |
| `NamedEntityDataRepository` (embabel-agent) | `SparqlNamedEntityDataRepository` | Round trip, labels, text search, relationships, delete; the stock embabel persister over it |
| Spring transactions | `SparqlTransactionManager` | Commit, rollback, isolation, read-only, abort guard; a whole persist unit (entities, claim, run link, relationships) all or nothing |
| Spring Boot wiring | `SparqlStorageAutoConfiguration` | Embedded and remote contexts with DICE's own auto-configuration present |

Tests run against an embedded Fuseki (`jena-fuseki-main`) on a random port, over the real SPARQL
protocol, with no Docker: `./mvnw -B -pl dice-storage-sparql test` (343 tests; the opt-in benchmark, the cases that apply only to after-the-cut vector stores and the jena-vector and jena-graphrag tests skip, 44 in all; with `-Pjena-vector`, 8 skip).

## The RDF model

```mermaid
flowchart LR
    subgraph CTX["GRAPH urn:dice:context:{contextId}"]
        P["urn:dice:proposition:{id}<br/>dice:text, dice:status, dice:confidence,<br/>dice:created ... dice:snapshot (rdf:JSON)"]
        M["urn:dice:mention:{id}/{i}<br/>dice:span, dice:entityType, dice:role"]
        PV["urn:dice:provenance:{sha256}<br/>dice:entry (rdf:JSON), dice:seq"]
        P -- dice:mention --> M
        P -- dice:derivedFrom --> PV
    end
    subgraph KG["GRAPH urn:dice:kg"]
        R["urn:dice:edge:{sha256}<br/>dice:confidence, dice:authority"]
    end
    E1(("urn:dice:entity:alice"))
    E2(("urn:dice:entity:acme"))
    M -- dice:resolvesTo --> E1
    P -- dice:mentionsEntity --> E1
    P -- dice:mentionsEntity --> E2
    E1 -- "rel:WORKS_AT" --> E2
    R -- "rdf:reifies &lt;&lt;( alice WORKS_AT acme )&gt;&gt;" --> E1
    R -- dice:sourceProposition --> P
```

The same proposition in TriG:

```turtle
GRAPH <urn:dice:context:support-chat> {
  <urn:dice:proposition:7f3a> a dice:Proposition ;
      dice:text "Alice works at Acme" ;
      dice:status "ACTIVE" ;
      dice:confidence 9.0E-1 ;
      dice:lastTouched "2026-11-22T10:00:00Z"^^xsd:dateTime ;
      dice:mentionsEntity <urn:dice:entity:alice> , <urn:dice:entity:acme> ;
      dice:mention <urn:dice:mention:7f3a/0> ;
      dice:snapshot "{...the whole proposition...}"^^rdf:JSON ;
      dice:derivedFrom <urn:dice:provenance:9c1e...> .
}
GRAPH <urn:dice:kg> {
  <urn:dice:entity:alice> <https://embabel.com/dice/rel/WORKS_AT> <urn:dice:entity:acme> .
  <urn:dice:edge:41d0...> rdf:reifies <<( <urn:dice:entity:alice> <https://embabel.com/dice/rel/WORKS_AT> <urn:dice:entity:acme> )>> ;
      dice:confidence 9.0E-1 ;
      dice:authority "PRIMARY" ;
      dice:sourceProposition <urn:dice:proposition:7f3a> .
}
```

Four decisions shape it.

**One named graph per context.** `ContextId` is DICE's primary scope, and a named graph is RDF's
unit of scope. A scoped query reads `GRAPH <ctx>`, and `clearByContext` is `DROP GRAPH`. An unscoped
read spans the graphs with `GRAPH ?g`, and an unscoped walk binds a separate graph variable on each
hop, so a path may cross contexts exactly as the Neo4j walk allows. Scoped operations never rely on
a union default graph.

**Typed triples for querying, a JSON snapshot for hydration.** Every field a query filters, orders
or walks on gets a typed triple. The whole proposition (without provenance) is also stored as one
`rdf:JSON` literal, and loads read only that literal. Free-form `metadata` maps, mention hints and
temporal metadata round-trip exactly, with no RDF mapping for each nested type. The cost is storing
those fields twice. The triples are derived from the same object in the same request, so they cannot
drift apart.

**Entities are IRIs shared by both graphs.** In Neo4j an entity is only a `resolvedId` string that
many `:Mention` nodes share, so every hop in a walk has to join on string equality. Here,
`urn:dice:entity:{id}` is a node. Propositions point at it through `dice:mentionsEntity` (a
denormalised shortcut beside the full mention node), and the projected entity graph uses the same
IRI. So one SPARQL query can go from a relationship to the text of the propositions behind it (see
`SparqlGraphRelationshipPersisterTest`).

**Edge properties on RDF 1.2 reifiers, one per context.** A projected relationship is a plain asserted
triple, so the entity graph reads as ordinary linked data. Its confidence, authority and source
propositions hang off a reifier (`rdf:reifies <<( s p o )>>`). Each context whose propositions back
the edge gets its own reifier, named from `(source, type, target, context)` and carrying
`dice:contextId`, so one context's properties never overwrite another's. Persisting the same edge again
replaces its properties in that context: the upsert Neo4j's `MERGE ... SET` gives.

The dataset's named graphs:

| Graph | Holds |
|---|---|
| `urn:dice:context:{contextId}` | Propositions, mentions and provenance entries of one context |
| `urn:dice:kg` | The entity graph: entities, relationships, reifiers |
| `urn:dice:sources` | One node per provenance source key, for the collision check |
| `urn:dice:chunks:{contextId}` | Processed-chunk history of one context |
| `urn:dice:extraction-runs`, `urn:dice:run-links` | Extraction runs and their links to propositions |
| `urn:dice:lineage:projection`, `urn:dice:lineage:collector`, `urn:dice:collector-trace` | Projection lineage, the collector audit trail and collector traces |
| `urn:dice:metamodel:versions`, `urn:dice:metamodel:drift` | Metamodel versions and drift reports |
| `urn:dice:audit` | The audit log |
| `urn:dice:meta` | The dataset's layout version (`SparqlVocabulary`) |

**Layout versions.** Version 2 types embeddings as `vec:float32` (`http://jena.apache.org/vector#float32`,
base64 of little-endian float32s), so a jena-vector dataset indexes them (below). Version 1 used
`dice:float32Vector` with the same lexical form. `SparqlVocabulary.check`, run at start, upgrades a version 1
dataset in place in one update request: it retypes every embedding, then restamps the dataset.


## Reads and writes: SPARQL Update or Graph Store Protocol

Conditional and partial writes use SPARQL Update, because only Update has a `WHERE`: dedup, version
checks, append-only evidence, changing one proposition among many in a context graph. Whole-graph work
suits the Graph Store Protocol: dropping a context, bulk load and export (N-Quads/TriG to the *dataset*
endpoint, never a named-graph one), and reading a whole record graph. Measured on 2,000 propositions,
loading the same quads through GSP `POST` took half the time of an `INSERT DATA` request, because
RIOT's streaming parser is much faster than the SPARQL Update parser; building updates as Jena objects
halves it in process too. The write path does not use either yet (see follow-ups): its writes are
conditional and claimed by a token in one request, and splitting them would give up that atomicity.

## How the Neo4j guarantees carry over

| Neo4j backend | SPARQL backend |
|---|---|
| Stripe lock plus `(contextId, text)` uniqueness constraint | A conditional insert (`FILTER NOT EXISTS`) inside one update request. Fuseki runs a request as one write transaction and TDB2 admits one writer, so this is atomic across every JVM writing through the same Fuseki. Tested with 16 concurrent HTTP writers. Not a constraint: a writer that bypasses Fuseki is not caught. |
| Two-phase save (mentions replaced, provenance `PRESERVE`) | One request: node and mentions replaced; each evidence entry added under `FILTER NOT EXISTS`, named by `ProvenanceEvidenceKey`, so a replay adds nothing |
| `@NodeStamp` optimistic concurrency | `dice:version`, claimed by the first operation of each write request with a fresh token; later operations run only where the token is present. Checked writes (set, subtract) retry with jittered backoff. Appending evidence commutes, so it needs no check and cannot starve under contention. |
| Source-key collision check on `:Source` nodes | Source nodes in `urn:dice:sources`, checked before the write |
| Native neighbourhood/path Cypher | One SPARQL query per hop length; paths stop at the first length with a row. Same ceiling (5), simple-path rule and context confinement |
| Materialised `effectiveConfidence` plus decay tick | Computed live in SPARQL (below); `SparqlDecayManager` materialises the same value for outside readers |
| Vector index on `Proposition.embedding` | Exact scan of the SPARQL-filtered candidates, an optional Lucene HNSW index beside the store, or the store's own jena-vector index over a vector database (below) |
| Drivine joins the caller's transaction | Embedded: `SparqlTransactionManager`. Remote: refused by default (below) |
| Lineage stores `MERGE` on natural keys | Record IRIs derived from the natural keys; replays update in place |

## Transactions

**Embedded.** `SparqlTransactionManager` begins a Jena transaction on the calling thread (`READ` for a
read-only Spring transaction, otherwise `WRITE`); repository calls made through its `connector()` join
it, because local `RDFConnection` operations use Jena's `Txn`, which joins a transaction already active
on the thread. When an operation inside fails, Jena's `Txn` aborts the whole transaction, not just the
operation. The connector then refuses further work on that thread, so nothing commits on its own, and
commit reports the rollback. Suspension (`REQUIRES_NEW`), timeouts and non-serializable isolation are
refused rather than ignored. TDB2 holds its single writer for the whole transaction, so keep units
short and embed outside them where the caller can.

**Remote.** Fuseki makes each request atomic, but nothing spans requests. A write made while any Spring
transaction is active is therefore refused by default; `SparqlConnector.fuseki(url,
allowWritesInTransactions = true)` (`allow-writes-in-transactions`) accepts per-request atomicity and
warns once. Reads are never refused. Buffering writes until commit was rejected because a persist unit
reads its own writes (dedup winner, canonical ids, run links); RDF Patch/Delta is a replication format,
not a transaction; Jena's `RDFLinkHTTP.begin` is a client-side lock.

**Both at once.** For all-or-nothing units and HTTP readers, run Fuseki inside the application's JVM
over the same TDB2 dataset (`FusekiServer.create().add("/dice", dataset)`), write through
`SparqlTransactionManager`, and let other clients read over HTTP.

## Effective confidence, live in SPARQL

`DecaySparql` translates `Proposition.effectiveConfidenceAt` into SPARQL, branch for branch:
retraction, closed and open valid windows, and decay from `max(contentRevised, lastAccessed)`, using
the XPath `math:exp` and `fn:days-from-duration` functions ARQ implements. Filters, ordering and limits
on decayed confidence therefore run inside the store, live, with no column to go stale. A randomised
parity test checks it against the Kotlin on every branch. A store without those functions sets
`decay-in-query: false`, and the same rules run in Kotlin on the loaded candidates.

Two findings on the way. In Jena 6.2, `fn:days-from-duration` of `asOf - later` returned a positive
day count, so starts after `asOf` are clamped before subtracting. And the Neo4j decay tick
(`GraphDecayManager.DECAY_EXPRESSION`) anchors decay on `contentRevised` alone, so for a proposition
used since its last content change, the Neo4j materialised value is lower than `effectiveConfidenceAt`.

## Vector search

Without an index, similarity search scores every candidate the SPARQL filter admits, exactly, so the
filter always applies before the cut to K; the repository declares `FilteredVectorSearch` with
`BEFORE_TOP_K` and passes its conformance suite. (The Neo4j repository declares no filtering mode, so
those cases skip there.)

With `LuceneVectorIndex` (`vector-index: lucene`), a Lucene HNSW index filtered by context proposes
`4 × K` candidates, which are checked against the whole query in SPARQL and scored from the stored
vectors. The index is used only while its entry count for the scope matches the store's; otherwise the
search scans exactly and logs a warning, and `rebuildVectorIndex()` refills it. If the page was full and
fewer than K candidates survive the rest of the filter, the search also falls back to the scan. The
filtered-vector conformance suite passes with the index too. As with any HNSW index, a true neighbour
can occasionally be missed.

### The store's own index: jena-vector

The Lucene index lives in the application, so with a remote Fuseki and several application instances each
has its own copy, rebuilt from the store at start and kept in step only with that instance's writes.
[jena-vector](https://github.com/larsw/jena-vector-module) moves the index to the store: a Fuseki (or
embedded) dataset wrapped as a `vec:VectorDataset` mirrors every `dice:embedding` it commits into a vector
database (Qdrant first, behind a small interface), inside the transaction that commits it, and answers the
`vec:query` property function. `JenaVectorQueryIndex` (`vector-index: jena-vector`) only asks it:

```sparql
SELECT ?p ?score WHERE {
  GRAPH <urn:dice:context:…> { (?p ?score) vec:query (dice:embedding "…"^^vec:float32 40) }
} ORDER BY DESC(?score) LIMIT 40
```

- **Context filter inside the vector database.** Each DICE context is a named graph, and jena-vector filters by
  the pattern's graph inside the nearest-neighbour search, so another context's near neighbours never crowd
  out this one's. A search over every context uses the union graph.
- **Same candidate handling as Lucene.** `4 × K` candidates, each checked against the whole query in SPARQL and
  scored from the stored vector; too few survivors fall back to the exact scan. jena-vector also drops
  candidates whose data is gone, so a failed index delete never shows.
- **No count check, no rebuild from DICE.** The store keeps the index in step (`maintainedByStore`), so the
  repository neither writes to it nor compares counts before each search. A rolled-back Spring transaction
  on an embedded vector dataset leaves nothing in the index. After loading data around the store, rebuild on
  the store's side with jena-vector's `VectorIndexer`.
- **Checked at start.** jena-vector's `vec:dimension()` and `vec:metric()` report the index settings. Startup
  fails when the store has none, or one whose dimension differs from the embedding service's; without the
  check, a store lacking jena-vector would read `vec:query` as an ordinary triple pattern and find nothing. A
  search that fails at run time logs a warning and scans exactly.

Remote: run jena-vector-module's Docker image (Fuseki with jena-vector and the Qdrant backend) with
`DATASET_NAME=dice`, `VECTOR_PREDICATES=https://embabel.com/dice/ns#embedding` and `VECTOR_DIMENSION` set to the
embedding model's, and point `url` at `http://host:3030/dice`. Embedded: describe a `vec:VectorDataset` over TDB2
in an assembler file and set `assembler`, with jena-vector and its Qdrant backend on the classpath. Compaction
finds the TDB2 dataset under the wrapper.

DICE has no compile dependency on jena-vector, which is not published. Its tests run under the Maven profile
`jena-vector` (after installing jena-vector locally): the filtered-vector contract embedded and over HTTP, plus
index behaviour (writes, deletes, clears, context filter, fallback, rollback, dimension check). Checked once by
hand against the Docker image and a real Qdrant 1.20.2.

### Graph-expanded retrieval: jena-graphrag

EXPERIMENTAL. jena-graphrag (a companion to jena-vector, not yet published) adds personalized PageRank to a jena-vector
store as the `gr:ppr` property function. `SparqlPropositionRepository.graphRag()` returns a `SparqlGraphRag`,
whose `findRelated(question, contextId, topK, seeds)` uses it to rank a context's propositions:

- **Seeds:** the question's nearest propositions in the context (5 by default), through jena-vector.
- **Walk:** score spreads from the seeds along `dice:mentionsEntity` to entities, back to every proposition of
  the context that mentions them, and between entities along the relationships in `urn:dice:kg` (any predicate
  under `https://embabel.com/dice/rel/`). A proposition that shares no words with the question but mentions the
  same entities as one that does ranks high, where similarity search alone would miss it.
- **Scope:** seeds come from the context's graph, and the walk reads that graph and the entity graph only, so
  other contexts are never reached. Only `ACTIVE` propositions are returned by default; the walk passes through
  all of them.
- **Scores** are PageRank mass, comparable within one call, not similarities.

The store needs a `gr:GraphDataset` around its `vec:VectorDataset`, with the profile in
`SparqlGraphRag.PROFILE_TURTLE` (`dice:graphrag`). The first call checks it with `gr:hasProfile` and fails if the
store lacks jena-graphrag or the profile, rather than reading `gr:ppr` as a triple pattern that matches nothing.
With jena-graphrag's Docker image the profile comes from environment variables:

```
VECTOR_PREDICATES=https://embabel.com/dice/ns#embedding
GRAPH_PROFILE=https://embabel.com/dice/ns#graphrag
GRAPH_EDGES=https://embabel.com/dice/ns#mentionsEntity
GRAPH_EDGE_NAMESPACES=https://embabel.com/dice/rel/
GRAPH_INCLUDE_GRAPHS=urn:dice:kg
GRAPH_SEED_PREDICATES=https://embabel.com/dice/ns#embedding
GRAPH_RESULT_CLASSES=https://embabel.com/dice/ns#Proposition
```

On 2WikiMultiHopQA, the same walk over passages raised passage recall@5 from 74 to 95 against dense retrieval
alone (jena-graphrag's `bench/README.md`, with its caveats). Its tests (`SparqlGraphRagTest`) run under the
same `jena-vector` profile, after installing jena-graphrag locally: multi-hop over shared entities, relationships
in the entity graph, context confinement, the status filter, and the start-up check. It is not yet wired into
auto-configuration or the MCP tools.

## Disk growth and compaction

TDB2 is copy-on-write: every write transaction writes new copies of the index pages it touches and
keeps the old ones until the database is compacted. DICE writes in many transactions, so an embedded
TDB2 directory grows far beyond its live data. Measured at 50,000 propositions:

| Write request size | Directory before compaction | After compaction | Save time per proposition |
|---|---:|---:|---:|
| 100 propositions | 18.7 GB | 876 MB | 6.6 ms |
| 500 propositions (current) | 6.7 GB | 876 MB | 2.9 ms |

Larger requests mean fewer transactions, and pages touched in one transaction are copied once, so the
batch size went from 100 to 500. Compaction is still required: `Tdb2Maintenance.compact(dataset)` writes
a fresh generation of live data and deletes the old one (writers wait, readers continue), and
`embabel.dice.store.sparql.compact-interval` runs it on a schedule. A remote Fuseki is compacted on the
server (`POST /$/compact/{dataset}`). Size the disk for the live data plus the growth between
compactions plus one extra copy while a compaction runs.

## Security

Fuseki's data access control can restrict which named graphs a user reads, which fits the
context-per-graph layout. It is documented for read-only datasets, so it does not authorise writes per
graph: keep the update endpoint behind DICE, or behind a gateway that enforces context authorisation.
Edge properties are per context (one reifier each), so read rules can apply to them; the asserted
entity triples themselves are shared.

## Measurements

Both backends ran the same scenario (`SparqlBenchmarkTest`, `DrivineBenchmarkIntegrationTest`) on the
same generated data: 50,000 propositions over 50 contexts, two entity mentions each, one hub entity per
context on 5% of the propositions, 16-dimension embeddings, saved in batches of 500. Neo4j ran in
Testcontainers with decay materialised before the queries, so its effective-confidence queries took the
fast path. SPARQL ran on in-memory TDB2, embedded and behind Fuseki over loopback HTTP. One laptop,
means of five warm runs; every operation returned the same number of results on every backend except
where noted.

| Operation (50k) | SPARQL embedded | SPARQL + Lucene | SPARQL over HTTP | Neo4j |
|---|---:|---:|---:|---:|
| Save, per proposition (batched) | 3.4 ms | 3.5 ms | 3.6 ms | 19.2 ms |
| Context + `minConfidence`, `IMPORTANCE_DESC`, limit 20 | 33 ms | 36 ms | 51 ms | 39 ms |
| Context + entity (8 rows) | 5 ms | 4 ms | 31 ms | 21 ms |
| Context + hub entity (62 rows) | 12 ms | 16 ms | 43 ms | 35 ms |
| Context, `EFFECTIVE_CONFIDENCE_DESC`, limit 20 | 68 ms | 69 ms | 83 ms | 33 ms |
| Count, context + `minEffectiveConfidence` (736) | 53 ms | 46 ms | 53 ms | 8 ms |
| Neighbourhood depth 2, normal entity (88) | 26 ms | 14 ms | 46 ms | 66 ms |
| Neighbourhood depth 2, hub entity (214) | 79 ms | 44 ms | 106 ms | 109 ms |
| Neighbourhood depth 3, normal entity (239) | 78 ms | 85 ms | 139 ms | 132 ms |
| Path between two entities | 2 ms | 2 ms | 24 ms | 214 ms |
| Vector top 10, scoped to a context | 17 ms | 16 ms | 73 ms | 17 ms (1 row) |

What the numbers say:

- **Writes are 5–6× faster** than Neo4j's, embedded or over HTTP.
- **Graph walks and paths are as fast or faster**, even over HTTP; paths much faster, because each hop
  length is its own query and the first length with a row ends the search.
- **Effective confidence is slower** (2× for ordering, 6× for a count): SPARQL computes it live per
  proposition, where Neo4j reads a column its decay tick materialised. That column can be up to a tick
  out of date, and it uses a different decay anchor (see above); the live value is always exact.
- **Neo4j's scoped vector search returned 1 of 10** asked for: its vector index picks the nearest
  overall and then drops the ones outside the context. SPARQL filters before the cut, so it returns 10.
- **The Lucene index** made no difference at this size and dimension (16), where the exact scan of one
  context's ~1,000 vectors is already cheap. It pays off with many vectors per context and real
  embedding widths.
- **HTTP adds a few to a few tens of milliseconds per query**, mostly per-request overhead.

**At 200,000 propositions** (disk-backed TDB2, compacted every 25,000; the 50k table above was taken
with 100-proposition write requests, before the batch size went to 500):

| Operation | 50k, disk | 200k, disk |
|---|---:|---:|
| Save, per proposition (batched, compaction excluded) | 2.9 ms | 3.6 ms |
| Context + `minConfidence`, `IMPORTANCE_DESC`, limit 20 | 30 ms | 53 ms |
| Context + entity | 5 ms (8 rows) | 11 ms (11 rows) |
| Context + hub entity | 13 ms (62) | 37 ms (209) |
| Context, `EFFECTIVE_CONFIDENCE_DESC`, limit 20 | 49 ms | 131 ms |
| Count, context + `minEffectiveConfidence` | 31 ms (736) | 130 ms (2,884) |
| Neighbourhood depth 2, normal / hub entity | 18 / 40 ms | 33 / 107 ms |
| Neighbourhood depth 3, normal entity | 58 ms (239) | 171 ms (857) |
| Path between two entities | 2 ms | 37 ms |
| Vector top 10, scoped to a context | 13 ms | 33 ms |

Each context holds four times as much at 200k, and the times grow roughly with the rows a query touches.
Effective confidence grows the most, because it is computed for every proposition in the context. The
compacted directory grew linearly, about 15 KB per proposition (3.0 GB at 200k). The plan asked for
500,000; that run was stopped, because between compactions the directory would have needed more than
the free space on the benchmark machine. Extrapolating linearly, 500k compacts to about 7.5 GB.

## Known differences and follow-ups

- **Row mappers.** The lineage, metamodel, extraction-run and collector-trace stores reuse
  `dice-storage`'s row mappers, so the SPARQL module depends on `dice-storage` with Drivine and the
  Neo4j driver excluded. Moving the mappers to a backend-neutral module is a public-API change of its
  own.
- **Faster writes.** Building updates as Jena objects (embedded) or loading data through GSP (remote)
  halves write cost, but needs the conditional, token-claimed writes split into a claim and a bulk load.
- **Audit participation.** `SparqlAuditLog` reports `BEST_EFFORT`. Under `SparqlTransactionManager` it
  could join the host transaction (`JOINS_HOST_TRANSACTION`), as the Neo4j log does.
- **Scoped vector search** scans exactly; it does not use the vector index yet.
- **jena-vector is unpublished.** Its tests need `-Pjena-vector` and a local install; publishing it (or
  upstreaming it to Apache Jena) would let the default build run them.
- **Store type switch.** The backend is switched on with `embabel.dice.store.sparql.enabled`, since
  `embabel.dice.store.type` is deprecated; DICE's own configuration still logs its "unknown type"
  warning only if `type` is set to something else.
- **Docker API pin.** The root pom pins Testcontainers to Docker API 1.41, which Docker Engine 29 refuses
  (its minimum is 1.44); `-Dtestcontainers.docker.api.version=1.44` runs the Neo4j integration tests.

## What RDF offers that Neo4j does not

- **Standards.** Any SPARQL 1.1/1.2 client can query the store; it federates with `SERVICE` and can be
  validated with SHACL.
- **Entities are nodes shared by both graphs**, so one query goes from an edge to the text behind it.
- **Vocabulary alignment.** Provenance maps to PROV-O, entity types to schema.org or a domain ontology,
  and the `DataDictionary` to OWL/SHACL shapes.

## External review

The design was reviewed twice by a second model (GPT-6.2 Astra), at most two iterations per question.
The first review shaped the layout: graph ACLs do not cover writes, dedup relies on one Fuseki owning
the dataset, the missing provenance capabilities, context-scoped edge properties, and the decay anchor.
The second reviewed the transaction design: it confirmed Jena's join behaviour, recommended refusing
remote writes inside transactions by default, hardening cleanup and refusing unsupported settings, and
set the GSP boundaries above. All of it is applied.

## Open questions

- Is the per-context named-graph layout right for very many small contexts (one per chat session)?
  Unscoped `GRAPH ?g` queries over thousands of graphs need measuring.
- Should instance IRIs be configurable (a deployment base IRI instead of `urn:dice:`)?
- Should the vocabulary move to a published namespace, with an OWL/SHACL description?
