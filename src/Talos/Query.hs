-- | Top-level entry point for @talos-query@: a pure-Haskell, vectorized
-- 4,096-row bitmask, Lawvere-categorical, APL-flavored streaming query engine
-- unifying @talos-csv@ (CSV) and @talos@ (NDJSON).
--
-- == Quick Taste (House of Leaves — The Navidson Record)
--
-- @
-- {-# LANGUAGE DataKinds, OverloadedLabels, OverloadedStrings #-}
-- import Talos.Query.Prelude
--
-- type CorridorLog =
--   '[ "hallway"     ::: Text
--    , "interior_ft" ::: Double
--    , "exterior_ft" ::: Double
--    , "temp_c"      ::: Double
--    ]
--
-- anomalyReport :: Query CorridorLog (Map Text ((Int, Maybe Double), (Int, Maybe Double)))
-- anomalyReport =
--   from \@CorridorLog
--     ≫ #delta_ft   ≔ #interior_ft - #exterior_ft
--     ≫ #impossible ≔ #delta_ft .> 0.026     -- > 5\/16 of an inch!
--     ≫ by #hallway (split #impossible (count &&& mean #temp_c))
--
-- -- Run the exact same query on CSV, parallel multi-core CSV, or NDJSON:
-- --   run (csvBytes rawCsv) anomalyReport
-- --   run (csvPar   bigCsv) anomalyReport
-- --   run (ndjsonBytes raw) anomalyReport
-- @
module Talos.Query
  ( module Talos.Query.Error
  , module Talos.Query.Config
  , module Talos.Query.Mask
  , module Talos.Query.Schema
  , module Talos.Query.Scan
  , module Talos.Query.Batch
  , module Talos.Query.Expr
  , module Talos.Query.Join
  , module Talos.Query.Pipeline
  , module Talos.Query.Exec.Csv
  , module Talos.Query.Exec.Ndjson
  , module Talos.Query.Source
  ) where

import Talos.Query.Batch
import Talos.Query.Config
import Talos.Query.Error
import Talos.Query.Exec.Csv
import Talos.Query.Exec.Ndjson
import Talos.Query.Expr
import Talos.Query.Join
import Talos.Query.Mask
import Talos.Query.Pipeline
import Talos.Query.Scan
import Talos.Query.Schema
import Talos.Query.Source
