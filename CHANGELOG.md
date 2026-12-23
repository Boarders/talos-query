# Revision history for talos-query

## 0.1.0.0 -- 2026-12-22

* Initial release of `talos-query`: a format-extensible, vectorized streaming
  query engine unifying `talos-csv` (CSV/DSV) and `talos` (NDJSON/JSON), built
  on `talos-simd` (GHC 10 native 128-bit SIMD primops).
* Source-independent execution over single-core memory (`csvBytes`,
  `ndjsonBytes`), multi-core parallel slicing (`csvPar`, `ndjsonPar`),
  bounded-memory file streaming (`csvFile`, `ndjsonFile`), and zero-copy
  in-memory columnar batches (`memSource`, `memBatch`, `runBatches`).
* Compile-time type-checked schemas (`:::`, `OverloadedLabels`, `Open`,
  `AnySchema`) that evolve across pipeline stages (`≔` / `=.` / `with` /
  `mask` / `omit` / `has`), with unified single-pass `Sink` combinators
  (`count`, `sumOf`, `sumInt64Of`, `mean`, `variance`, `stdDev`, `vwap`,
  `rate`, `topK`, `first*`, `vector*`, `compress*`, `↓`, `split`, `branch`,
  `pureSink`) executing both top-level and inside `by` / `byHash` / `byWord8`.
* Native 128-bit SIMD comparisons on `ColWord8` (`Word8X16#`) and `ColWord32`
  (`Word32X4#`), dense 256-slot byte grouping (`byWord8`, `countByWord8`), and
  dictionary-encoded text columns (`ColDictText`, `ColDictText8`) with
  zero-hash `GROUP BY`, 128-bit SIMD predicate pushdown, and O(D) join/set
  probing.
* Fast CSV and NDJSON execution: quote-aware projected SIMD CSV scanning,
  quote-parity parallel CSV slicing, `talos` 0.2.1 Stage-1 `NdjsonIndex`
  boundary scanning, early-exit JSON path extraction, zero-allocation string
  predicates, L2-chunked streaming, and multi-core `ndjsonPar`.
* Stateful Mealy scans (`⨟` / `|>>`: `diff`, `lag`, `pctChange`, `rollingSum`,
  `rollingMean`, `ewma`, `changed`, `segmented`, `resetOn`) with multi-core
  `ParallelLookbehind` warmup slices.
* Schema-typed O(1) hash joins (`indexCsv`, `indexNdjson`, `⋈` / `enrich`,
  `⟕` / `attach`, `enrichWith`, `attachWith`, `pick`, `pickAs`), hash-set
  membership (`KeySet`, `∈`), nested JSON path extraction (`(.:)`, `zoom`)
  across NDJSON and JSON-in-CSV, conditional column updates (`↓`, `%~`, `.~`,
  `amend`), and streaming CSV/NDJSON emitters (`emitCsvAll`, `writeCsvHandle`,
  `writeNdjsonHandle`).
