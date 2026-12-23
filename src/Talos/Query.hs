-- | Main entrypoint for @talos-query@ — an extensible, vectorized streaming
-- query engine unifying @talos-csv@ (CSV\/DSV) and @talos@ (JSON\/NDJSON).
--
-- For a convenience prelude that also re-exports common schema and result types
-- ('Data.Int.Int64', 'Data.Word.Word8', 'Data.Word.Word32', 'Data.Text.Text',
-- 'Data.Map.Strict.Map', 'Data.Vector.Vector'), see "Talos.Query.Prelude".
--
-- === QuickStart
--
-- Define a column schema once and run the same vectorized 'Query' over CSV,
-- multi-core parallel CSV, bounded-memory files, or NDJSON:
--
-- @
-- {-# LANGUAGE DataKinds, OverloadedLabels, OverloadedStrings, TypeApplications, TypeOperators #-}
--
-- import Data.Map.Strict (Map)
-- import Data.Text (Text)
-- import Talos.Query
--
-- type CorridorLog =
--   '[ "hallway"     ::: Text
--    , "interior_ft" ::: Double
--    , "exterior_ft" ::: Double
--    , "temp_c"      ::: Double
--    ]
--
-- -- Schema evolves at compile time: #delta_ft (Double) and #impossible (Bool Mask)
-- -- come into scope downstream; 'split' runs both partitions in a single pass inside 'by'.
-- anomalyReport :: Query CorridorLog (Map Text ((Int, Maybe Double), (Int, Maybe Double)))
-- anomalyReport =
--   from \@CorridorLog
--     ≫ #delta_ft   ≔ #interior_ft - #exterior_ft
--     ≫ #impossible ≔ #delta_ft .> 0.025
--     ≫ by #hallway (split #impossible (count &&& mean #temp_c))
--
-- main :: IO ()
-- main = do
--   r1 <- run (csvBytes    rawCsv)  anomalyReport
--   r2 <- run (csvPar      bigCsv)  anomalyReport
--   r3 <- run (csvFile     "h.csv") anomalyReport
--   r4 <- run (ndjsonBytes rawJson) anomalyReport
--   let cfg = defaultRunConfig { rcBatchSize = 8192, rcMaxThreads = Just 8 }
--   r5 <- runWith cfg (csvPar bigCsv) anomalyReport
--   print (r1, r2, r3, r4, r5)
-- @
module Talos.Query
  ( -- * Errors & execution configuration
    module Talos.Query.Error
  , module Talos.Query.Config
    -- * Packed bitmask algebra & SIMD comparisons
  , module Talos.Query.Mask
    -- * Gradually typed schemas
  , module Talos.Query.Schema
    -- * Mealy-machine streaming scans
  , StatefulScan(..)
  , scanLookbehind
  , (>>>)
  , mapScan
  , lmapScan
  , runScanList
  , runSum
  , runProd
  , runMax
  , runMin
  , runCount
  , runMean
  , lag
  , diff
  , pctChange
  , rollingSum
  , rollingMean
  , ewma
  , changed
  , segmentedScan
    -- * Columnar batches
  , defaultBatchSize
  , ColData(..)
  , BatchSource(CsvBatchSource, NdjsonBatchSource, MemBatchSource)
  , BatchFrame(..)
  , mkBatchFrame
  , batchHeaders
  , csvToBatches
  , ndjsonToBatches
  , memBatch
  , CmpOp(..)
    -- * Vectorized expressions, bitmasks & scan pipes
  , Expr(..)
  , MaskExpr
  , colD
  , colI
  , colW8
  , colW32
  , colT
  , colB
  , colOptD
  , colOptI
  , colOptT
  , dyn
  , (.@)
  , jPath
  , (.:)
  , JsonStep(..)
  , text
  , int64
  , word8
  , word32
  , double
  , bool
  , optDouble
  , optInt64
  , optText
  , LitExpr(..)
  , dbl
  , asDouble
  , ind
  , indicator
  , ifMask
  , ifMaskInt64
  , coalesceDouble
  , coalesceInt64
  , coalesceText
  , litDouble
  , litInt64
  , litWord8
  , litWord32
  , litText
  , maskAllExpr
  , maskNoneExpr
  , (.==)
  , (./=)
  , (.<)
  , (.<=)
  , (.>)
  , (.>=)
  , between
  , oneOf
  , startsWith
  , (∈)
  , inSet
  , notInSet
  , has
  , present
  , isPresent
  , isMissing
  , isTrue
  , maskWhereDouble
  , maskWhereInt64
  , maskWhereText
  , ScanInputVal(..)
  , SegmentedScan(..)
  , ResetOnScan(..)
  , ScanOp(..)
  , segmented
  , resetOn
  , (⨟)
  , (|>>)
  , ColExprType(..)
  , CmpExpr(..)
    -- * O(1) hash joins & hash-set membership
  , module Talos.Query.Join
    -- * Diagrammatic pipelines, sinks, grouping & emitters
  , module Talos.Query.Pipeline
    -- * CSV & NDJSON execution backends and unified sources
  , module Talos.Query.Exec.Csv
  , module Talos.Query.Exec.Ndjson
  , module Talos.Query.Source
  ) where

import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(CsvBatchSource, NdjsonBatchSource, MemBatchSource)
  , CmpOp(..), ColData(..), batchHeaders, csvToBatches, defaultBatchSize
  , memBatch, mkBatchFrame, ndjsonToBatches
  )
import Talos.Query.Config
import Talos.Query.Error
import Talos.Query.Exec.Csv
import Talos.Query.Exec.Ndjson
import Talos.Query.Expr
  ( CmpExpr(..), ColExprType(..), Expr(..), JsonStep(..), LitExpr(..), MaskExpr
  , ResetOnScan(..), ScanInputVal(..), ScanOp(..), SegmentedScan(..), asDouble
  , between, bool, coalesceDouble, coalesceInt64, coalesceText, colB, colD, colI
  , colOptD, colOptI, colOptT, colT, colW32, colW8, dbl, double, dyn, has
  , ifMask, ifMaskInt64, inSet, ind, indicator, int64, isMissing, isPresent
  , isTrue, jPath, litDouble, litInt64, litText, litWord32, litWord8
  , maskAllExpr, maskNoneExpr, maskWhereDouble, maskWhereInt64, maskWhereText
  , notInSet, oneOf, optDouble, optInt64, optText, present, resetOn, segmented
  , startsWith, text, word32, word8, (.@), (.:), (./=), (.<), (.<=), (.==)
  , (.>), (.>=), (|>>), (∈), (⨟)
  )
import Talos.Query.Join
import Talos.Query.Mask
import Talos.Query.Pipeline
import Talos.Query.Scan
  ( StatefulScan(..), changed, diff, ewma, lag, lmapScan, mapScan, pctChange
  , rollingMean, rollingSum, runCount, runMax, runMean, runMin, runProd
  , runScanList, runSum, scanLookbehind, segmentedScan, (>>>)
  )
import Talos.Query.Schema
import Talos.Query.Source
