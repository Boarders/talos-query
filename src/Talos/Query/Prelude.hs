-- | Batteries-included prelude for writing concise @talos-query@ pipelines.
module Talos.Query.Prelude
  ( module Talos.Query
  , Int64
  , T.Text
  , M.Map
  , V.Vector
  ) where

import Data.Int (Int64)
import qualified Data.Map.Strict as M
import Talos.Query
import qualified Data.Text as T
import qualified Data.Vector as V
