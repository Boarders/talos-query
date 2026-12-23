# talos-query

[![CI](https://github.com/Boarders/talos-query/actions/workflows/ci.yml/badge.svg)](https://github.com/Boarders/talos-query/actions/workflows/ci.yml)
[![Hackage](https://img.shields.io/hackage/v/talos-query.svg)](https://hackage.haskell.org/package/talos-query)
[![License: 0BSD](https://img.shields.io/badge/license-0BSD-blue.svg)](LICENSE)

A format-extensible, vectorized streaming query engine unifying [`talos-csv`](https://github.com/boarders/talos-csv) (CSV/DSV) and [`talos`](https://github.com/boarders/talos) (NDJSON/JSON).

- **Source-independent execution**: write a query once and run it:
  - single-core in memory (`csvBytes`, `ndjsonBytes`)
  - multi-core in parallel (`csvPar`, `ndjsonPar`)
  - in bounded memory over large files (`csvFile`, `ndjsonFile`)
  - over zero-copy columnar batches (`memSource`, including compact byte/word and dictionary-encoded text columns)
  - or extend it to new columnar data formats.
- **Type-checked schemas & single-pass aggregations**: column names and types are checked at compile time and evolve as stages add or drop columns, with aggregations and `GROUP BY` executing in a single streaming pass.
- **Rolling scans, hash joins, & nested JSON**: supports stateful scans (`rollingMean`, `ewma`, `diff`, `lag`), schema-typed hash joins and set membership, and nested JSON path extraction across both NDJSON and JSON-in-CSV.
- **Conditional updates & streaming output**: update selected rows and columns in place or stream transformed results directly back to CSV and NDJSON handles.

## Quick Taste

```haskell
{-# LANGUAGE DataKinds, OverloadedLabels, OverloadedStrings, TypeApplications, TypeOperators #-}

import Talos.Query.Prelude

type CorridorLog =
  '[ "hallway"     ::: Text
   , "interior_ft" ::: Double
   , "exterior_ft" ::: Double
   , "temp_c"      ::: Double
   ]

-- Schema evolves at compile time: #delta_ft (Double) and #impossible (Bool Mask)
-- come into scope downstream; `split` runs both partitions in a single pass inside `by`.
anomalyReport :: Query CorridorLog (Map Text ((Int, Maybe Double), (Int, Maybe Double)))
anomalyReport =
  from @CorridorLog
    ≫ #delta_ft   ≔ #interior_ft - #exterior_ft
    ≫ #impossible ≔ #delta_ft .> 0.025
    ≫ by #hallway (split #impossible (count &&& mean #temp_c))

-- The same Query runs on CSV, multi-core parallel CSV, bounded-memory file, or NDJSON
-- (`run` / `runWith` return `IO (Either QueryError r)`):
main :: IO ()
main = do
  r1 <- run (csvBytes    rawCsv)  anomalyReport
  r2 <- run (csvPar      bigCsv)  anomalyReport
  r3 <- run (csvFile     "h.csv") anomalyReport
  r4 <- run (ndjsonBytes rawJson) anomalyReport

  -- Tune execution via `RunConfig`:
  --   rcBatchSize         (default 4096, clamped >= 64)
  --   rcMaxThreads        (default Nothing = all GHC caps; Just k clamped >= 1)
  --   rcMinParallelBytes  (default 524288 = 512 KiB)
  --   rcFileChunkBytes    (default 1048576 = 1 MiB, clamped >= 65536)
  --   rcProjectedFastPath (default True: quote-aware 128-bit SIMD projected scanner)
  --   rcMinFastPathBytes  (default 4096)
  let cfg = defaultRunConfig { rcBatchSize = 8192, rcMaxThreads = Just 8 }
  r5 <- runWith cfg (csvPar bigCsv) anomalyReport
  print (r1, r2, r3, r4, r5)
```

## Benchmarks (Apple Silicon M5 Max, GHC 10.0.1-rc1 `-O2`)

![talos-query CSV benchmark chart](docs/benchmarks.png)

Measured on a 30-column wide trade CSV (80k rows = 15.7 MB single-core; 320k rows = 62.9 MB multi-core, 18 CPU caps) and 40k NDJSON documents:

| Workload | Polars 2.2 (Rust, 1c / multi) | Rust `ByteRecord` (1c / multi) | `talos-query` (1 core) | `talos-query` (`csvPar`, `-N`) |
| :--- | ---: | ---: | ---: | ---: |
| **Selective Bitmask Pushdown** (`IEX ∧ qty >= 8000`) | 1,858 / 14,748 MB/s | 1,511 / 10,951 MB/s | **4,094 MB/s** *(80k: 4,143)* | **24,081 MB/s (24.1 GB/s)** |
| **Raw-Byte Hash `GROUP BY` + VWAP + Rate** | 1,986 / 9,639 MB/s | 1,254 / 8,795 MB/s | **3,062 MB/s** *(80k: 3,156)* | **22,140 MB/s (22.1 GB/s)** |
| **Multi-Mask Pivot KPIs** (4 masks, 1 pass) | — | — | **2,532 MB/s** | **18,051 MB/s (18.1 GB/s)** |
| **Schema-Typed Hash Join** (`#symbol ⋈ ref`) + `by #sector` | — | — | **3,236 MB/s** | **17,709 MB/s (17.7 GB/s)** |
| **Fused Mealy Scans** (`ewma` + `rollingMean` / `ParallelLookbehind`) | — | — | **4,857 MB/s** | **29,181 MB/s (29.2 GB/s)** *(`diff ⨟ rollingMean 20`)* |
| **128-bit SIMD `Word8`/`Word32` + `byWord8` / `countByWord8`** (1M rows) | — | — | **6,697 / 14,034 MB/s** | — |
| **Unified NDJSON** (`talos`, Selective / `GROUP BY`) | — | — | **543 MB/s** / **302 MB/s** | — |

### Bluesky Jetstream NDJSON Queries (60,000 events, 28.4 MB)

![talos-query Bluesky Jetstream NDJSON benchmark chart](docs/bluesky-benchmarks.png)

Single-core and multi-core comparison on nested ATProto Jetstream firehose events (`commit.operation`, `commit.collection`, `commit.record.reply`), verified for exact equality against a Haskell oracle:

| Engine | Query B1 (Post Replies + Engagement) | Query B2 (`GROUP BY collection`, `split` create/delete) |
| :--- | ---: | ---: |
| `jq -s` (C, 1 core) | 118 MB/s | — |
| `aeson` Typed `FromJSON` (Haskell, 1 core) | 244 MB/s | 241 MB/s |
| `aeson` `Value` dynamic lookup (Haskell, 1 core) | 254 MB/s | 247 MB/s |
| DuckDB `read_json` (auto-schema, 1 core) | 463 MB/s | 510 MB/s |
| Python `orjson` (1 core) | 529 MB/s | 479 MB/s |
| Polars `scan_ndjson` + schema (Rust, 1 core) | 559 MB/s | 683 MB/s |
| Node.js V8 `JSON.parse` (1 core) | 578 MB/s | 548 MB/s |
| Rust `serde_json` (typed struct, 1 core) | 1,060 MB/s | 1,044 MB/s |
| Rust `sonic-rs` SIMD (typed struct, 1 core) | 1,189 MB/s | 1,156 MB/s |
| **`talos-query` (`ndjsonBytes` / `ndjsonFile`, default GHC SIMD, 1 core)** | **1,354 / 1,232 MB/s** | **1,120 / 1,005 MB/s** |
| DuckDB `read_json` (explicit schema, 1 / multi-core) | 1,646 / 2,679 MB/s | 1,835 / 2,896 MB/s |
| **`talos-query` (`ndjsonBytes` / `ndjsonFile`, optional `talos +c-simd`, 1 core)** | **2,118 / 1,682 MB/s** | **1,535 / 1,328 MB/s** |
| Polars `scan_ndjson` + schema (multi-core) | 4,539 MB/s | 5,769 MB/s |
| **`talos-query` (`ndjsonPar`, default GHC SIMD, 18 cores)** | **4,885 MB/s (4.9 GB/s)** | **4,070 MB/s (4.1 GB/s)** |
| **`talos-query` (`ndjsonPar`, optional `talos +c-simd`, 18 cores)** | **7,238 MB/s (7.2 GB/s)** | **5,664 MB/s (5.7 GB/s)** |

## Running

```bash
cabal run -f build-examples talos-query-examples  # 8 runnable examples
cabal test all                                    # 49 tests + 9 README checks + 266 doctests
cabal bench talos-query-bench                     # CSV single-core, multi-core, and Word8/Word32 SIMD
cabal bench talos-query-bluesky-bench             # Bluesky Jetstream NDJSON vs aeson (default GHC SIMD)
cabal bench talos-query-bluesky-bench --constraint="talos +c-simd" --builddir=dist-csimd
```

## Requirements & GHCi Notes

- **GHC >= 10.0** (uses GHC 10's native 128-bit SIMD primops via `talos-simd`, `talos-csv`, and `talos`).
- **GHCi**: GHC 10's bytecode interpreter does not execute SIMD primops directly. For `cabal repl`, pass `-fobject-code`:

```bash
cabal repl --repl-options=-fobject-code
```
