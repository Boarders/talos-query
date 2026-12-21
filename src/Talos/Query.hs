-- | Top-level entry point for @talos-query@: a pure-Haskell vectorized
-- bitmask streaming query engine unifying @talos-csv@ (CSV) and @talos@ (NDJSON).
--
-- @
-- {-# LANGUAGE DataKinds, OverloadedLabels, OverloadedStrings #-}
-- import Talos.Query.Prelude
--
-- type Trade =
--   '[ "exchange" ::: Text
--    , "symbol"   ::: Text
--    , "price"    ::: Double
--    , "qty"      ::: Int64
--    ]
--
-- report :: Query Trade (Map Text ((Int, Maybe Double), (Int, Maybe Double)))
-- report =
--   from \@Trade
--     ≫ #large ≔ #qty .>= 5000
--     ≫ by #symbol (split #large (count &&& mean #price))
--
-- -- Run the same query on CSV, parallel multi-core CSV, or NDJSON:
-- --   run (csvBytes rawCsv) report
-- --   run (csvPar   bigCsv) report
-- --   run (ndjsonBytes raw) report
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
