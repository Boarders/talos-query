# talos-query

A pure-Haskell, **4,096-row vectorized bitmask** streaming query engine unifying [`talos-csv`](../talos-csv) (CSV/DSV) and [`talos`](../json_simd) (NDJSON/JSON) — **zero SQL, zero FFI**.

Combines:
- **Lawvere left-to-right diagrammatic pipelines** (`≫` / `|>`), schema-indexed stages (`Stage s s'`), product fan-out (`&&&`), and subobject restriction (`↓` / `on`, `split`, `branch`)
- **Unified `Expr s a`** where bitmasks (`MaskExpr s = Expr s Bool`) and fused Mealy scans (`#temp_c ⨟ diff ⨟ rollingMean 2`) share one GADT — giving **zero-annotation compile-time schema evolution** via `≔` / `=.` / `with` / `mask`
- **Unified `Sink s r`**: the *exact same* combinators (`count`, `sumOf`, `mean`, `vwap`, `rate`, `&&&`, `↓`, `split`) run at zero-allocation speed both top-level AND inside `by #col (...)` via embedded dense-array `GroupAgg` kernels
- **APL / BQN-inspired packed bitmask algebra** (`Mask` = 64 × `Word64` = 512 bytes per 4,096-row batch): shared `Boolean` lattice (`∧`, `∨`, `∖`, `neg` + ASCII `.&`, `.|`, `.\`, `.^`), `compress`, `where` (`⍸`), `ind` arithmetic, and `segmented` scans
- **Optic setters with conditional masking & zero-copy raw-byte pass-through**: `#impossible ↓ (#temp_c %~ subtract 1.0)`, `#status .~ "anomalous"`, `omit #note`, `amend [...]`, `emitCsvAll`
- **Schema-typed O(1) hash joins & hash-set membership**: `indexCsv @Schema #key`, `⋈` (`enrich`), `⟕` (`attach`), `enrichWith`/`pick`/`pickAs`, and `#hex_id ∈ canonSet`
- **Nested JSON lenses & paths**: `#footnote .: #author` and `zoom #footnote (...)` (on NDJSON and JSON-embedded-in-CSV!)
- **One unified `run` + typed `Source`s** (`csvBytes`, `csvPar`, `csvFile`, `ndjsonBytes`, `ndjsonFile`, `memSource`) + short aliases (`runCsv`, `runCsvPar`, `runCsvFile`, `runNdjson`, `runNdjsonFile`) + batch-effectful `StageM`/`SinkM` (`writeCsvHandle`, `writeNdjsonHandle`, `tapBatchM`)

## Quick Taste (*House of Leaves* — The Five-and-a-Half Minute Hallway)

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
-- come into scope downstream; `split` runs BOTH partitions in ONE pass inside `by`!
anomalyReport :: Query CorridorLog (Map Text ((Int, Maybe Double), (Int, Maybe Double)))
anomalyReport =
  from @CorridorLog
    ≫ #delta_ft   ≔ #interior_ft - #exterior_ft
    ≫ #impossible ≔ #delta_ft .> 0.025       -- > 5/16 of an inch!
    ≫ by #hallway (split #impossible (count &&& mean #temp_c))

-- Exact same Query runs on CSV, multi-core parallel CSV, bounded-memory file, or NDJSON!
r1 <- run (csvBytes    rawCsv)  anomalyReport
r2 <- run (csvPar      bigCsv)  anomalyReport
r3 <- run (csvFile     "h.csv") anomalyReport
r4 <- run (ndjsonBytes rawJson) anomalyReport

-- Tune batch size, thread cap, chunking, or fast-path thresholds with `runWith`
-- (`defaultRunConfig` is completely inlined away to machine literals at compile time!):
let cfg = defaultRunConfig { rcBatchSize = 8192, rcMaxThreads = Just 8 }
r5 <- runWith cfg (csvPar bigCsv) anomalyReport
```

## Benchmarks (100% Pure Haskell `+simd`, Apple Silicon M5 Max, GHC 10.0.1-rc1 `-O2`)

Measured on a 30-column wide trade CSV (80k rows = 15.7 MB single-core; 320k rows = 62.9 MB multi-core, 18 CPU caps) and 40k NDJSON documents:

| Workload | `cassava` (Haskell) | Polars 2.2 (Rust) | Rust `ByteRecord` | `talos-query` v2 (1 core) | `talos-query` v2 (`csvPar`, `-N`) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Selective Bitmask Pushdown** (`IEX ∧ qty >= 8000`) | 65.9 MB/s | 1,858 / 14,748 MB/s | 1,511 / 10,951 MB/s | **3,217 MB/s** *(80k: 3,702)* | **26,010 MB/s (26.0 GB/s)** |
| **Raw-Byte Hash `GROUP BY` + VWAP + Rate** | 67.5 MB/s | 1,986 / 9,639 MB/s | 1,254 / 8,795 MB/s | **2,720 MB/s** *(80k: 2,826)* | **21,836 MB/s (21.8 GB/s)** |
| **APL Multi-Mask Pivot KPIs** (4 masks, 1 pass) | — | — | — | **2,258 MB/s** | **17,380 MB/s (17.4 GB/s)** |
| **Schema-Typed Hash Join** (`#symbol ⋈ ref`) + `by #sector` | — | — | — | **3,040 MB/s** | **16,334 MB/s (16.3 GB/s)** |
| **Fused Mealy Scans** (`ewma 0.1` + `rollingMean 20`) | — | — | — | **3,854 MB/s** | *(sequential stateful)* |
| **Unified NDJSON** (`talos`, Selective / `GROUP BY`) | — | — | — | **480 MB/s** / **283 MB/s** | — |

## Running

```bash
cabal run talos-query-examples   # 7 House of Leaves & Library of Babel v2 examples
cabal test all                   # 18 Hedgehog + unit tests (zero warnings!)
cabal bench talos-query-bench    # Head-to-head vs cassava + multi-core benchmarks
```
