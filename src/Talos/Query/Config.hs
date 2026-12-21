-- | Execution configuration ('RunConfig') and pipeline metadata types
-- ('Parallelism', 'ColProjection', 'StageMeta', 'StepFlow') for @talos-query@.
--
-- 'defaultRunConfig' is marked @INLINE@ so GHC constant-folds all fields away
-- in the default 'Talos.Query.Source.run', 'Talos.Query.Exec.Csv.runCsv', and
-- 'Talos.Query.Exec.Csv.runCsvPar' paths with zero runtime overhead.
--
-- @
-- let cfg = defaultRunConfig
--       { rcBatchSize      = 8192            -- larger batches for narrow numeric tables
--       , rcMaxThreads     = Just 8          -- cap cores in a multi-tenant server
--       , rcFileChunkBytes = 4 * 1024 * 1024 -- 4 MiB IO chunks for NVMe storage
--       }
-- runWith cfg (csvPar bigCsv) myQuery
-- @
module Talos.Query.Config
  ( -- * Execution configuration
    RunConfig(..)
  , defaultRunConfig
    -- * Pipeline metadata & stream control types
  , Parallelism(..)
  , ColProjection(..)
  , StageMeta(..)
  , StepFlow(..)
  ) where

import qualified Data.Text as T

-- | Execution tuning parameters for 'Talos.Query.Source.runWith' and
-- 'Talos.Query.Source.runWithM'.
data RunConfig = RunConfig
  { rcBatchSize         :: !Int
    -- ^ Rows per vectorized batch (default: @4096@, 512-byte bitmask).
  , rcMaxThreads        :: !(Maybe Int)
    -- ^ Optional cap on worker threads for 'Talos.Query.Source.csvPar'
    -- (default: @Nothing@, using all GHC capabilities via @+RTS -N@).
  , rcMinParallelBytes  :: !Int
    -- ^ Minimum slice size in bytes per parallel worker (default: @524288@ = 512 KiB).
  , rcFileChunkBytes    :: !Int
    -- ^ Bounded-memory IO read chunk size in bytes for 'Talos.Query.Source.csvFile'
    -- and 'Talos.Query.Source.ndjsonFile' (default: @1048576@ = 1 MiB).
  , rcProjectedFastPath :: !Bool
    -- ^ Enable the zero-copy projected 128-bit SIMD CSV scanner on quote-free
    -- inputs when the query's required columns are statically known (default: @True@).
  , rcMinFastPathBytes  :: !Int
    -- ^ Minimum CSV input size in bytes to activate the projected scanner
    -- (default: @4096@).
  } deriving (Show, Eq)

-- | Default execution configuration tuned for L1\/L2 cache residency and multi-core CPUs.
{-# INLINE defaultRunConfig #-}
defaultRunConfig :: RunConfig
defaultRunConfig = RunConfig
  { rcBatchSize         = 4096
  , rcMaxThreads        = Nothing
  , rcMinParallelBytes  = 524288
  , rcFileChunkBytes    = 1048576
  , rcProjectedFastPath = True
  , rcMinFastPathBytes  = 4096
  }

-- | Whether a streaming stage can safely execute across independent parallel
-- partitions ('ParallelSafe') or requires sequential row order ('SequentialOnly').
data Parallelism
  = ParallelSafe
  | SequentialOnly
  deriving (Show, Eq)

instance Semigroup Parallelism where
  {-# INLINE (<>) #-}
  ParallelSafe   <> x = x
  SequentialOnly <> _ = SequentialOnly

instance Monoid Parallelism where
  {-# INLINE mempty #-}
  mempty = ParallelSafe

-- | Static column-projection requirement of a stage, sink, or query.
-- When 'NeedCols' is known, the CSV backend can activate its projected SIMD
-- scanner and skip all unreferenced columns.
data ColProjection
  = NeedCols ![T.Text]
  | NeedAllCols
  deriving (Show, Eq)

instance Semigroup ColProjection where
  {-# INLINE (<>) #-}
  NeedCols a <> NeedCols b = NeedCols (a ++ b)
  _          <> _          = NeedAllCols

instance Monoid ColProjection where
  {-# INLINE mempty #-}
  mempty = NeedCols []

-- | Static execution metadata tracked on each 'Talos.Query.Pipeline.Stage'.
data StageMeta = StageMeta
  { smParallel :: !Parallelism
  , smCols     :: !ColProjection
  } deriving (Show, Eq)

instance Semigroup StageMeta where
  {-# INLINE (<>) #-}
  StageMeta p1 c1 <> StageMeta p2 c2 = StageMeta (p1 <> p2) (c1 <> c2)

instance Monoid StageMeta where
  {-# INLINE mempty #-}
  mempty = StageMeta mempty mempty

-- | Batch-level continuation signal returned by stage step functions.
data StepFlow
  = Continue
  | Stop
  deriving (Show, Eq)

instance Semigroup StepFlow where
  {-# INLINE (<>) #-}
  Continue <> x = x
  Stop     <> _ = Stop

instance Monoid StepFlow where
  {-# INLINE mempty #-}
  mempty = Continue
