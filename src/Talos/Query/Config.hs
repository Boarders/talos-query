-- | Tunable execution configuration ('RunConfig') for @talos-query@.
--
-- 'defaultRunConfig' is marked @INLINE@ so GHC constant-folds all fields away
-- in the default 'Talos.Query.Source.run', 'Talos.Query.Exec.Csv.runCsv', and
-- 'Talos.Query.Exec.Csv.runCsvPar' paths with zero runtime overhead.
--
-- Power users can override individual fields to tune throughput or memory for
-- their workload:
--
-- @
-- let cfg = defaultRunConfig
--       { rcBatchSize      = 8192        -- larger batches for narrow numeric tables
--       , rcMaxThreads     = Just 8      -- cap cores in a multi-tenant server
--       , rcFileChunkBytes = 4 * 1024 * 1024 -- 4 MiB IO chunks for fast NVMe
--       }
-- runWith cfg (csvPar bigCsv) myQuery
-- @
module Talos.Query.Config
  ( RunConfig(..)
  , defaultRunConfig
  ) where

-- | Execution tuning parameters for 'Talos.Query.Source.runWith' and
-- 'Talos.Query.Source.runWithM'.
data RunConfig = RunConfig
  { rcBatchSize         :: !Int
    -- ^ Rows per vectorized batch (default: @4096@ = 512-byte bitmask, L1\/L2 sweet spot).
  , rcMaxThreads        :: !(Maybe Int)
    -- ^ Optional cap on worker threads for 'Talos.Query.Source.csvPar'
    -- (default: @Nothing@ = use all GHC capabilities via @+RTS -N@).
  , rcMinParallelBytes  :: !Int
    -- ^ Minimum slice size in bytes per parallel worker (default: @524288@ = 512 KiB).
  , rcFileChunkBytes    :: !Int
    -- ^ Bounded-memory IO read chunk size in bytes for 'Talos.Query.Source.csvFile'
    -- and 'Talos.Query.Source.ndjsonFile' (default: @1048576@ = 1 MiB).
  , rcProjectedFastPath :: !Bool
    -- ^ Enable the zero-copy projected 128-bit SIMD CSV fast path on quote-free
    -- inputs when the query's columns are statically known (default: @True@).
  , rcMinFastPathBytes  :: !Int
    -- ^ Minimum CSV input size in bytes to activate the projected fast path
    -- (default: @4096@).
  } deriving (Show, Eq)

-- | Default execution configuration tuned for modern L1\/L2 caches and multi-core CPUs.
{-# INLINE defaultRunConfig #-}
defaultRunConfig :: RunConfig
defaultRunConfig = RunConfig
  { rcBatchSize         = 4096
  , rcMaxThreads        = Nothing
  , rcMinParallelBytes  = 512 * 1024
  , rcFileChunkBytes    = 1024 * 1024
  , rcProjectedFastPath = True
  , rcMinFastPathBytes  = 4096
  }
