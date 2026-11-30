# `dice-storage-sparql` module — Agent Navigation Guide

EXPERIMENTAL and not published. The Apache Jena implementation of every DICE store SPI: a Fuseki dataset
over HTTP, or a TDB2 dataset in process. The design and its measurements are in
[`docs/design/sparql-backend.md`](../docs/design/sparql-backend.md); the work plan is
[`specs/sparql-backend-parity-plan.md`](../specs/sparql-backend-parity-plan.md).

## What it implements

| SPI | Class |
|---|---|
| `PropositionRepository`, `GraphQueryCapable`, `SourceRevisionQueryCapable`, `ProvenanceSubtractionCapable`, `FilteredVectorSearch` | `SparqlPropositionRepository` (`scopedReads()` gives `ScopedReads` + `ScopedVectorSearch`) |
| `DecayManager` | `SparqlDecayManager` |
| `ChunkHistoryStore`, `ProjectionRecordStore`, `CollectorRecordStore`, `CollectorTraceStore` | `SparqlChunkHistoryStore`, `SparqlProjectionRecordStore`, `SparqlCollectorRecordStore`, `SparqlCollectorTraceStore` |
| `SweptBaselineStore`, `DriftReportStore`, `ObservedSchemaSource` | `SparqlMetamodelVersionStore`, `SparqlDriftReportStore`, `SparqlObservedSchemaSource` |
| `ExtractionRunStore`, `PropositionRunLinkStore`, `AbstractAuditLog` | `SparqlExtractionRunStore`, `SparqlPropositionRunLinkStore`, `SparqlAuditLog` |
| `GraphRelationshipPersister`, `NamedEntityDataRepository` | `SparqlGraphRelationshipPersister`, `SparqlNamedEntityDataRepository` |
| Spring transactions (embedded) | `SparqlTransactionManager` |
| Spring Boot wiring | `autoconfigure/SparqlStorageAutoConfiguration` (`embabel.dice.store.sparql.*`) |

## Where things are

- `DiceRdf` — the vocabulary, IRI minting and literal helpers. Every value interpolated into SPARQL goes
  through `DiceRdf.nt(...)`, which escapes it.
- `SparqlConnector` — where queries and updates go. `fuseki(url)` refuses writes inside a Spring
  transaction unless told otherwise; `dataset(ds)` is in process. Use `SparqlTransactionManager.connector()`
  for embedded datasets so writes join Spring transactions.
- `PropositionRdfMapper` — proposition to triples and back (typed triples plus a JSON snapshot).
- `PropositionQueryCompiler`, `DecaySparql`, `EntityGraphSparql` — `PropositionQuery`, effective
  confidence and entity-graph walks as SPARQL.
- `PropositionVectorIndex`, `LuceneVectorIndex`, `JenaVectorQueryIndex` — the optional nearest-neighbour
  index: Lucene beside the store, or the store's own jena-vector index asked through `vec:query`.
- `SparqlGraphRag` — EXPERIMENTAL graph-expanded retrieval through jena-graphrag's `gr:ppr`
  (`repository.graphRag()`); the store must serve the profile in `SparqlGraphRag.PROFILE_TURTLE`.
- `SparqlVocabulary` — the layout version stamped in the dataset, and the upgrade from version 1.

## Rules that keep it correct

- **One request per write.** Every write is a single SPARQL Update request, so one transaction. Writes
  claim `dice:version` with a token in their first operation and make every later operation conditional
  on it. Do not split a write into several requests.
- **Read-modify-write is checked.** Use `revise` (proposition) or the token loops (extraction runs, audit
  log), never load-then-save, for anything that must not lose a concurrent write.
- **Decay rules live in one place.** Change `Proposition.effectiveConfidenceAt` and `DecaySparql`
  together; `SparqlDecayParityTest` holds them equal.
- **Row mappers come from `dice-storage`.** The lineage, metamodel, extraction-run and collector-trace
  stores encode records with `dice-storage`'s mappers; Drivine is excluded from the dependency.

## Tests

`./mvnw -B -pl dice-storage-sparql test` runs everything against an embedded Fuseki on a random port
(`FusekiTestServer`), with no Docker. The secondary stores run DICE's conformance suites
(`SparqlStoreContractTests.kt`). `SparqlBenchmarkTest` is off unless `-Ddice.bench=true`.

The jena-vector tests (`SparqlJenaVectorIndexTest.kt`) and the jena-graphrag tests (`SparqlGraphRagTest.kt`)
need those libraries on the test classpath, which only the profile `jena-vector` adds; without it they skip.
jena-graphrag is not published either: install it from a local checkout (`./mvnw install`). jena-vector is not published, so install it first from
[larsw/jena-vector-module](https://github.com/larsw/jena-vector-module):
`./mvnw -B -pl dice-storage-sparql -Pjena-vector test`. No main or test code refers to jena-vector classes:
the main code sends `vec:query` in SPARQL, and the tests build vector datasets from assembler descriptions
(`JenaVectorTestSupport`).
