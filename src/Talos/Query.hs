-- | Top-level entry point for @talos-query@: vectorized 4,096-row bitmask,
-- Lawvere-categorical, APL-flavored, gradually typed streaming query engine
-- unifying @talos-csv@ (CSV) and @talos@ (NDJSON).
module Talos.Query
  ( module Talos.Query.Error
  , module Talos.Query.Mask
  , module Talos.Query.Schema
  , module Talos.Query.Scan
  , module Talos.Query.Batch
  , module Talos.Query.Expr
  , module Talos.Query.Join
  , module Talos.Query.Pipeline
  , module Talos.Query.Exec.Csv
  , module Talos.Query.Exec.Ndjson
  ) where

import Talos.Query.Batch
import Talos.Query.Error
import Talos.Query.Exec.Csv
import Talos.Query.Exec.Ndjson
import Talos.Query.Expr
import Talos.Query.Join
import Talos.Query.Mask
import Talos.Query.Pipeline
import Talos.Query.Scan
import Talos.Query.Schema
