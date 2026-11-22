# Plan: Neo4j feature parity for the SPARQL backend

Status: complete (2026-11-22). Follow-ups are listed in the design note. Branch `feat/fuseki-sparql-kg`. Background and the RDF model
are in [`docs/design/sparql-backend.md`](../docs/design/sparql-backend.md).

**Goal.** A deployment can pick Apache Jena (Fuseki over HTTP, or an in-process TDB2 dataset) instead of
Neo4j and get the same behaviour: the same SPIs implemented, the same conformance suites passing, the
same durability, and the same Spring wiring. Where the SPARQL backend cannot match a guarantee, the
gap is stated in the code and the design note, not discovered later.

**Done means** every phase's checklist is ticked and its conformance suites pass on three dataset kinds
(Fuseki/TDB2 over HTTP, Fuseki in-memory over HTTP, embedded TDB2), unless a phase says otherwise.

## Protocol choice: SPARQL Update or Graph Store Protocol

Both go through `RDFConnection`, so the choice is per operation.

| Use | Protocol | Why |
|---|---|---|
| Conditional writes: dedup, version checks, append-only evidence | SPARQL Update | Only Update has `WHERE`/`FILTER NOT EXISTS`, so the check and the write share one transaction |
| Changing part of a graph (one proposition among many in a context) | SPARQL Update | GSP replaces or appends whole graphs |
| Replacing a whole record kept as its own named graph | GSP `PUT` | One request, atomic, no delete pattern to get wrong |
| Dropping a context or record graph | GSP `DELETE` (or `DROP GRAPH`) | Same effect; GSP needs no query text |
| Bulk load, export, backup | GSP `POST`/`GET` in N-Quads or TriG | Streams; no SPARQL parse of large data |
| Reading one whole record graph | GSP `GET` | Returns the graph; mapping it back is a model walk |

GSP `PUT` overwrites without looking, so it is only for graphs with a single writer per record (a
record id the writer owns). Records that several writers update concurrently stay on SPARQL Update with
a version check. Further boundaries (from the Astra review):

- Bulk TriG/N-Quads transfer goes to Fuseki's *dataset* endpoint, never a named-graph endpoint. Locally,
  `RDFLinkDataset` clears the whole dataset on a `PUT` of quad data.
- A GSP `DELETE` of an absent graph answers 404; map it to the `DROP SILENT` behaviour callers expect.
- Set media types explicitly, and test RDF 1.2 triple terms round-tripping through the formats used.
- No blank nodes in anything written over GSP: a retried `POST` would duplicate them.
- Backup is a Fuseki/TDB2 facility (`/$/backup`, `tdb2.tdbbackup`), not GSP.

Record stores (phase 3) will keep one named graph per record where the record is written as a whole
(extraction runs, metamodel versions, drift reports), and use GSP for those writes.

## Phase 1 — Transactions

The Neo4j backend joins the caller's Spring transaction, and a persist unit (entities, propositions,
run links, structural relationships) is all or nothing
(`dice-storage/.../PersistUnitTransactionIntegrationTest`). The unit reads its own writes: the dedup
winner, canonical ids, run links to just-saved propositions.

- [x] `SparqlTransactionManager` (Spring `PlatformTransactionManager`) for embedded datasets: begin a
      Jena write transaction on the thread, commit or abort it at the end. Repository operations on that
      thread join it.
- [x] Remote Fuseki: SPARQL has no transaction that spans requests. **Decision:** a write made while
      any Spring transaction is active is refused by default (`IllegalTransactionStateException`);
      `SparqlConnector.fuseki(url, allowWritesInTransactions = true)` opts in to per-request atomicity
      and logs a warning once. Reads are never refused. Rejected: buffering writes until commit (breaks
      reading your own writes); an RDF Patch/Delta scope (a replication format, not a transaction); Jena's
      `RDFLinkHTTP.begin` (a client-side lock, not a Fuseki transaction).
- [x] The manager refuses settings it cannot honour: non-serializable isolation, timeouts, suspension.
      Cleanup aborts a transaction left open and always unbinds, in `finally` blocks.
- [x] Every store in a persist unit (entities via `SparqlNamedEntityDataRepository`, propositions, run
      links, structural relationships) shares the managed dataset; a whole unit rolls back
      (`SparqlEntityGraphTest`).
- [x] Embedding: batched saves embed before the write request, but inside a caller's transaction the
      call still runs while TDB2's writer is held. Documented: embed outside transactions where the
      caller can.
- [x] Document the in-JVM Fuseki deployment (design note, Transactions).
- [x] Port `PersistUnitTransactionIntegrationTest` (embedded mode), for the steps that exist so far:
      entities, propositions, structural relationships. The run-link cases follow once
      `PropositionRunLinkStore` and `ExtractionRunStore` exist (phase 3).
- [x] Guard: a failure inside a joined Jena operation aborts the whole Jena transaction (`Txn.exec`'s
      `onThrowable`), so later writes on the thread are refused instead of committing on their own, and
      commit reports the rollback.

Decision input: Astra review, iteration 1 of at most 2 (no second iteration needed).

## Phase 2 — Proposition repository parity

- [x] `SourceRevisionQueryCapable`: `findBySourceKey`, `findBySourceRevision`,
      `findRevisionlessBySourceLocator`. Store revision and locator fields on provenance nodes.
- [x] `ProvenanceSubtractionCapable.subtractFoldedEvidence`, atomic through a checked write.
- [x] Source nodes (`urn:dice:source:{key}`, graph `urn:dice:sources`) and the source-key collision check.
- [x] Optimistic concurrency: a `dice:version` triple claimed by the first operation of each write
      request, later operations conditional on the claim's token; checked writes retry with jittered
      backoff. Evidence appends need no check (they commute), so dedup merges cannot starve.
- [x] `auditCanonicalLookup()` and `touchAccessedInWrite`.
- [x] `scopedReads()`: `ScopedReads` + `ScopedVectorSearch` with `CapabilityReporting`, every criterion
      and ordering supported (the Neo4j view leaves out the live-decay ones). The repository itself
      implements `FilteredVectorSearch` and declares `BEFORE_TOP_K`; it passes
      `AbstractFilteredVectorSearchContractTest` (12 cases, 1 skipped as it applies only to after-the-cut
      stores). The Neo4j repository declares nothing there, so those cases skip on Neo4j.
- [x] One-request overrides: `findClusters` (one read of the embeddings), `keywordOverlap` (overlap in
      SPARQL), `reembedAll` (batched), `touchAccessed` (one request per batch). Parity-tested against the
      in-memory store.
- [x] Batched `saveAll` / `saveAllReturningCanonical`: one existence check, one embedding call, one
      update request per 100 propositions, one read for which inserts landed. Over HTTP on loopback:
      4.0 ms per proposition batched against 23.7 ms one at a time (2,000 each, TDB2).
- [x] Effective confidence: computed live in SPARQL (`DecaySparql`, from `math:exp` and
      `fn:days-from-duration`), so filters, ordering and limits all run in the store and nothing goes
      stale. Randomised parity against `effectiveConfidenceAt` covers every branch, in both modes
      (`decayInQuery` on, and off for stores without the XPath functions). `SparqlDecayManager`
      materialises the same value for outside readers and runs the shared lifecycle sweep. Found on the
      way: in Jena 6.2, `fn:days-from-duration` of `asOf - later` came back positive, so starts after
      `asOf` are clamped before subtracting.

## Phase 3 — Secondary stores

Each store gets a SPARQL implementation in its own named graph and passes its conformance suite.
Ordered smallest first.

| Store | Suite (tests) | Graph layout | Protocol |
|---|---|---|---|
| [x] `ChunkHistoryStore` | 10 | per context | Update |
| [x] `ProjectionRecordStore` | 11 | `urn:dice:lineage:projection` | Update (natural-key upsert) |
| [x] `CollectorRecordStore` | 10 | `urn:dice:lineage:collector` | Update (append-only) |
| [x] `DriftReportStore` | 12 | one graph per report | GSP `PUT` |
| [x] `PropositionRunLinkStore` | 15 | `urn:dice:runlinks` | Update |
| [x] `AuditLog` | 5 | `urn:dice:audit` | Update (append-only) |
| [x] `CollectorTraceStore` + `CollectorTraceQuery` | 10 | `urn:dice:collector-trace` | Update |
| [x] `MetamodelVersionStore` (`SweptBaselineStore`) | 10 | one graph per version | GSP `PUT` + Update |
| [x] `ExtractionRunStore` | 67 | one graph per run | GSP `PUT` + Update (status transitions are conditional) |
| [x] `ObservedSchemaSource` | none | reads the proposition and entity graphs | Query |

Every store passes its conformance suite over HTTP (TDB2): chunk history 10, projection records 11,
collector records 10, drift reports 12, run links 15 (+1 no-revive case), audit log 5, collector traces 10,
metamodel versions 10, extraction runs 67. How:

- **Shared encoding.** The lineage, metamodel, extraction-run and collector-trace stores encode records
  with `dice-storage`'s own row mappers (pure functions to and from plain maps), stored as one row literal
  plus typed triples for the fields queries use, so both backends read the same fields the same way. The
  SPARQL module depends on `dice-storage` with Drivine and the Neo4j driver excluded. Follow-up: move the
  mappers to a backend-neutral module, as a public-API change of its own.
- **Read, decide, conditional write.** The extraction-run store and the audit log keep their rules in
  Kotlin, ported from the in-memory stores, and write a record only if its write token is unchanged since
  the read, retrying on a lost race. Sequence numbers (collector runs, drift reports, metamodel versions,
  audit records) are assigned in the same request that checks the record is new.
- **Cascades.** Deleting or clearing propositions deletes their run links, so a reused id does not inherit
  them.
- **Not ported.** The in-memory stores' caps (`maxRuns`) have no Neo4j counterpart and none here. The audit
  log is best effort (`BEST_EFFORT`), not `JOINS_HOST_TRANSACTION` like the Neo4j log; within the embedded
  transaction manager it could join, which is a phase 1 follow-up. `ObservedSchemaSource` has no suite;
  its test comes with the entity repository in phase 4, which writes the entity types it reads.

## Phase 4 — Wiring and operations

- [x] Autoconfiguration: `SparqlStorageAutoConfiguration` in the SPARQL module (the published
      autoconfigure module cannot depend on an unpublished one), switched on with
      `embabel.dice.store.sparql.enabled=true` (the old `store.type` switch is deprecated), with
      `url` (remote) or `location` (embedded TDB2), ordered before DICE's own configuration, every bean
      `@ConditionalOnMissingBean`, and a `SparqlTransactionManager` for embedded datasets.
- [x] `dice-starter-sparql` (unpublished): `dice-starter` plus the SPARQL backend.
- [x] Startup check of the vocabulary version stored in the dataset (`SparqlVocabulary`).
- [x] Context-scoped projected edges: one reifier per context backing an edge, carrying
      `dice:contextId`; the asserted triple is shared. Write-authorisation note in the design note.
- [x] `NamedEntityDataRepository` over SPARQL (`SparqlNamedEntityDataRepository`); the stock embabel
      persister over it writes the same edge shape as `SparqlGraphRelationshipPersister`.

## Phase 5 — Performance

- [x] Effective confidence pushed into SPARQL (done in phase 2).
- [x] Vector index option: `PropositionVectorIndex` with `LuceneVectorIndex` (HNSW, context filter
      inside the search), candidates checked against the store, an entry-count check that bypasses an
      out-of-step index, and an exact fallback. The filtered-vector suite passes with it.
- [x] Benchmark against Neo4j at 50k on identical data (`SparqlBenchmarkTest`,
      `DrivineBenchmarkIntegrationTest`), and SPARQL alone at 200k on disk. 500k was not run: TDB2's
      growth between compactions would have exceeded the benchmark machine's free disk. Results, and
      the copy-on-write growth finding that led to `Tdb2Maintenance` and 500-proposition write
      requests, are in the design note.

## Working rules

- Every phase ends with the module's full test suite green and the design note updated.
- Astra (GPT-6.2 via Junie) is consulted on design questions, at most two iterations per question.
- No change to the public API of published modules. If one becomes necessary, it goes in its own
  change with its API listing diff.

## Log

- 2026-11-22: plan written. Phase 1 started.
- 2026-11-22: embedded transactions done (14 tests on TDB2 and in-memory). Remote-mode policy waits for
  the Astra review. Phase 2: versioned writes, atomic subtraction, atomic append, source nodes and the
  collision check, source-revision queries, batched touches (8 tests, including 40 rounds of a
  subtraction racing an append over HTTP). Provenance node IRIs now use `ProvenanceEvidenceKey`, the
  key the Neo4j backend uses. `metadataRevised` and `lastAccessed` are read from their triples, which
  in-place updates change, rather than from the snapshot. Module suite: 77 pass, 1 skipped (the opt-in benchmark).
- 2026-11-22: Astra transaction review applied: remote writes inside a transaction refused by default
  with an opt-in; unsupported isolation and timeouts refused; cleanup hardened; GSP boundaries recorded.
  Module suite: 80 pass, 1 skipped.
- 2026-11-22: batched saves done (dedup within the batch and against the store, canonical ids, batch
  embedding). Module suite: 82 pass, 1 skipped.
- 2026-11-22: phase 2 done except the audit lookup, which moves to phase 3 with the audit log. Scoped
  reads, filtered vector search (conformance suite passing), one-request bulk overrides, live decay in
  SPARQL with a materialising decay manager. Module suite: 102 pass, 2 skipped.
- 2026-11-22: phase 3 done: every secondary store passes its conformance suite. Module suite: 253 pass,
  2 skipped.
- 2026-11-22: phases 4 and 5 done. Entity repository, per-context edge properties, auto-configuration,
  starter, layout-version check, Lucene vector index with a staleness check, live decay in SPARQL,
  TDB2 compaction. Benchmarks: SPARQL saves 5–6x faster than Neo4j at 50k, graph walks as fast or
  faster, effective-confidence ordering and counts slower (live versus materialised). Plan complete.
