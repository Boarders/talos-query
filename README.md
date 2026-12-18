# talos-query

A pure-Haskell, **4,096-row vectorized bitmask** streaming query engine unifying [`talos-csv`](../talos-csv) (CSV/DSV) and [`talos`](../json_simd) (NDJSON/JSON) — **zero SQL, zero FFI**.

Combines:
- **Lawvere left-to-right diagrammatic pipelines** (`≫` / `|>`), product fan-out (`&&&`), and subobject splitting (`partitionBy`)
- **APL / BQN / q-inspired first-class packed bitmasks** (`Mask` = 64 × `Word64` = 512 bytes per 4,096-row batch): Boolean meet/join/diff/xor (`.&`, `.|`, `.\`, `.^`, `neg`), `countWhere` (`+/`), `rate`, `compress` (`/`), `where` (`⍸`), `indicator` arithmetic, and masked inner-product VWAP
- **Gradually typed schemas**: compile-time checked `OverloadedRecordDot` (`r.exchange`, `r.price`, `r.qty`) alongside a dynamic escape hatch (`r .@ "note"`, `#col`, `colD`)
- **Category-theoretic Mealy-machine stateful scans** (`StatefulScan` — `Category`, `Applicative`): `diffScan >>> rollingMeanScan`, `ewmaScan`, `runningSum`, `segmentedSumScan` across batch boundaries
- **Optic setters with zero-copy raw-byte pass-through**: `overDouble`, `setText`, `dropCol` + `emitEditedCsv`
- **O(1) streaming hash-lookup joins**: `semiJoin`, `antiJoin`, `innerJoin` (Prism), `leftJoin` (Lens-to-`Maybe`)
- **Raw-byte zero-allocation hash `GROUP BY`** (`RawKeyDict` + `by`) & **multi-core parallel execution** (`runCsvParallel`)
- **One query, two formats**: the exact same `Query` runs over CSV (`runCsv`, `runCsvFile`, `runCsvParallel`), NDJSON (`runNdjson`, `runNdjsonFile`), and JSON-embedded-in-CSV (`jPath`)

## Quick Taste

```haskell
{-# LANGUAGE DataKinds, OverloadedRecordDot, OverloadedStrings, TypeApplications, TypeOperators #-}

import Talos.Query.Prelude

type TradeSchema =
  '[ "exchange" ::: Text
   , "symbol"   ::: Text
   , "price"    ::: Double
   , "fee"      ::: Double
   , "qty"      ::: Int64
   ]

-- APL bitmask subobject algebra + Lawvere diagrammatic pipeline:
q :: Query TradeSchema (Map Text (Int, Maybe Double, Double))
q = query @TradeSchema $ \r ->
      where_ (r.exchange .== "IEX" .& r.qty .>= 8000)
      ≫ by r.symbol
          ( (,,) <$> gCount
                 <*> gVwap r.price r.qty
                 <*> gRate (r.price .> 180.0)
          )

-- Exact same Query runs on CSV, parallel CSV, bounded-memory file, or NDJSON!
runCsv         q csvBytes
runCsvParallel q csvBytes
runCsvFile     q "trades.csv"
runNdjson      q ndjsonBytes
```

## Benchmarks (100% Pure Haskell `+simd`, Apple Silicon M5 Max, GHC 10.0.1-rc1 `-O2`)

Measured on a 30-column wide trade CSV (80k rows = 15.7 MB single-core; 320k rows = 62.9 MB multi-core) and 40k NDJSON documents:

| Workload | Single-Core (`runCsv`) | Multi-Core (`runCsvParallel`, `-N`) |
| :--- | ---: | ---: |
| **APL Multi-Mask Pivot KPIs** (4 masks, 1 pass) | **1,490 MB/s** | **7,769 MB/s (7.8 GB/s)** |
| **Selective Bitmask Pushdown** (`IEX & qty >= 8000`) | **2,008 MB/s** | **7,009 MB/s (7.0 GB/s)** |
| **Streaming Hash Join** (`trades ⋈ instruments`) + `GROUP BY sector` | **1,518 MB/s** | **6,212 MB/s (6.2 GB/s)** |
| **Raw-Byte Hash `GROUP BY exchange`** + VWAP + rate | **1,342 MB/s** | **6,208 MB/s (6.2 GB/s)** |
| **Stateful Mealy Scans** (`ewmaScan` + `rollingMeanScan 20`) | **1,880 MB/s** | *(sequential stateful)* |
| **Unified NDJSON** (`talos`, Selective Pushdown / `GROUP BY`) | **365 MB/s** / **213 MB/s** | — |

## Running

```bash
cabal run talos-query-examples   # 7 APL + Category Theory + Gradual Typing examples
cabal test all                   # Hedgehog bitmask/cross-format/parallel property suite
cabal bench talos-query-bench    # Single-core + multi-core throughput benchmarks
```
