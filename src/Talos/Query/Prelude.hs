-- | Convenience prelude re-exporting "Talos.Query" together with common schema
-- and result types ('Int64', 'Word8', 'Word32', 'T.Text', 'M.Map', 'V.Vector').
--
-- A few short combinators ('bool', 'diff', 'over', 'set', 'zoom') share names
-- with functions in @Data.Bool@, @Hedgehog@, or @lens@\/@optics@; import
-- qualified or hide colliding names when combining with those packages.
--
-- === QuickStart
--
-- Define a column schema once and run the same vectorized 'Query' over CSV,
-- multi-core parallel CSV, bounded-memory files, or NDJSON:
--
-- @
-- {-# LANGUAGE DataKinds, OverloadedLabels, OverloadedStrings, TypeApplications, TypeOperators #-}
--
-- import Talos.Query.Prelude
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
module Talos.Query.Prelude
  ( module Talos.Query
  , Int64
  , Word8
  , Word32
  , T.Text
  , M.Map
  , V.Vector
  ) where

import Data.Int (Int64)
import qualified Data.Map.Strict as M
import qualified Data.Text as T
import qualified Data.Vector as V
import Data.Word (Word8, Word32)
import Talos.Query
