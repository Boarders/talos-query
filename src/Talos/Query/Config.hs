{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}

-- | Execution configuration — t'RunConfig' — and static pipeline metadata types
-- ('Parallelism', 'ColProjection', t'StageMeta', 'StepFlow').
--
-- 'defaultRunConfig' is marked @INLINE@ so GHC constant-folds default field
-- accesses in the standard execution paths.
module Talos.Query.Config
  ( -- * Execution configuration
    RunConfig(..)
  , defaultRunConfig
    -- * Pipeline metadata & stream control types
  , Parallelism(..)
  , parallelismLookbehind
  , ColProjection(..)
  , StageMeta(..)
  , StepFlow(..)
  ) where

import Control.DeepSeq (NFData)
import qualified Data.Text as T
import GHC.Generics (Generic)

-- $setup
-- >>> :set -XOverloadedStrings
-- >>> import Talos.Query.Config

-- | Execution tuning parameters for 'Talos.Query.Source.runWith' and
-- 'Talos.Query.Source.runWithM'.
--
-- Invariants (enforced by runtime clamping):
--
-- * \(\mathrm{rcBatchSize}\) is clamped to \(\max(64, \mathrm{rcBatchSize})\) (\(\ge 64\)).
-- * \(\mathrm{rcMaxThreads} = \mathrm{Just}\;k\) is clamped to \(\max(1, k)\) (\(\ge 1\)).
-- * \(\mathrm{rcFileChunkBytes}\) is clamped to \(\max(65536, \mathrm{rcFileChunkBytes})\) (\(\ge 65536\)).
-- * \(\mathrm{rcMinParallelBytes}\) is clamped to \(\max(1, \mathrm{rcMinParallelBytes})\) (\(\ge 1\); non-positive values behave as \(1\)).
-- * \(\mathrm{rcMinFastPathBytes}\) acts as a lower-bound byte threshold (\(\ge 0\); non-positive values enable the projected scanner for all inputs).
data RunConfig = RunConfig
  { rcBatchSize         :: !Int
    -- ^ Rows per vectorized batch (default: @4096@, 512-byte bitmask;
    -- clamped to \(\ge 64\)).
  , rcMaxThreads        :: !(Maybe Int)
    -- ^ Optional cap on worker threads for 'Talos.Query.Source.csvPar' and
    -- 'Talos.Query.Source.ndjsonPar' (default: 'Nothing', using all GHC
    -- capabilities via @+RTS -N@; @Just k@ is clamped to \(\ge 1\)).
  , rcMinParallelBytes  :: !Int
    -- ^ Minimum slice size in bytes per parallel worker (default: @524288@ = 512 KiB;
    -- clamped to \(\ge 1\)).
  , rcFileChunkBytes    :: !Int
    -- ^ Bounded-memory IO read chunk size in bytes for 'Talos.Query.Source.csvFile'
    -- and 'Talos.Query.Source.ndjsonFile' (default: @1048576@ = 1 MiB;
    -- clamped to \(\ge 65536\)).
  , rcProjectedFastPath :: !Bool
    -- ^ Enable the projected 128-bit SIMD CSV scanner (supports quote-free and
    -- quoted CSV inputs) when the query's required columns are statically known
    -- (default: 'True').
  , rcMinFastPathBytes  :: !Int
    -- ^ Minimum CSV input size in bytes to activate the projected scanner
    -- (default: @4096@; values \(\le 0\) activate on any input size).
  } deriving stock (Show, Eq, Generic)

instance NFData RunConfig

-- | Default execution configuration (@4096@-row batches, @512 KiB@ minimum
-- parallel slice, @1 MiB@ file chunks, projected SIMD scanner enabled).
--
-- >>> rcBatchSize defaultRunConfig
-- 4096
-- >>> rcFileChunkBytes defaultRunConfig
-- 1048576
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

-- | Parallel execution classification of a streaming stage.
--
-- * 'ParallelSafe': stateless and row-count preserving.
-- * 'ParallelFilter': stateless filter that may drop rows (safe in parallel,
--   but composing before a 'ParallelLookbehind' degrades to 'SequentialOnly').
-- * 'ParallelLookbehind' @k@: bounded lookbehind of \(k \ge 0\) preceding rows
--   (parallelized by warming up each slice's state on the preceding \(k\) rows).
-- * 'ParallelLookbehindFiltered' @k@: bounded lookbehind \(k \ge 0\) followed
--   by a filter.
-- * 'SequentialOnly': unbounded cross-row state requiring sequential execution.
--
-- Invariants:
--
-- * Lookbehind arguments satisfy \(k \ge 0\).
-- * Under 'Semigroup' composition, lookbehinds add
--   (\(\mathrm{ParallelLookbehind}\;k_1 \diamond \mathrm{ParallelLookbehind}\;k_2 = \mathrm{ParallelLookbehind}\;(k_1 + k_2)\)),
--   while any filter preceding a lookbehind degrades to 'SequentialOnly'.
data Parallelism
  = ParallelSafe
  | ParallelFilter
  | ParallelLookbehind !Int
  | ParallelLookbehindFiltered !Int
  | SequentialOnly
  deriving stock (Show, Eq, Generic)

instance NFData Parallelism

-- | Extract the lookbehind row count \(k \ge 0\) required for parallel slice
-- warmup, or 'Nothing' if @p@ is 'SequentialOnly'.
--
-- >>> parallelismLookbehind ParallelSafe
-- Just 0
-- >>> parallelismLookbehind (ParallelLookbehind 1 <> ParallelLookbehind 2)
-- Just 3
-- >>> parallelismLookbehind (ParallelFilter <> ParallelLookbehind 1)
-- Nothing
{-# INLINE parallelismLookbehind #-}
parallelismLookbehind
  :: Parallelism -- ^ @p@ — stage parallelism classification
  -> Maybe Int
parallelismLookbehind ParallelSafe                   = Just 0
parallelismLookbehind ParallelFilter                 = Just 0
parallelismLookbehind (ParallelLookbehind k)         = Just k
parallelismLookbehind (ParallelLookbehindFiltered k) = Just k
parallelismLookbehind SequentialOnly                 = Nothing

instance Semigroup Parallelism where
  {-# INLINE (<>) #-}
  ParallelSafe                 <> x                            = x
  x                            <> ParallelSafe                 = x
  SequentialOnly               <> _                            = SequentialOnly
  _                            <> SequentialOnly               = SequentialOnly
  ParallelFilter               <> ParallelFilter               = ParallelFilter
  ParallelFilter               <> ParallelLookbehind _         = SequentialOnly
  ParallelFilter               <> ParallelLookbehindFiltered _ = SequentialOnly
  ParallelLookbehind k         <> ParallelFilter               = ParallelLookbehindFiltered k
  ParallelLookbehindFiltered k <> ParallelFilter               = ParallelLookbehindFiltered k
  ParallelLookbehind k1        <> ParallelLookbehind k2        = ParallelLookbehind (k1 + k2)
  ParallelLookbehind k1        <> ParallelLookbehindFiltered k2 = ParallelLookbehindFiltered (k1 + k2)
  ParallelLookbehindFiltered _ <> ParallelLookbehind _         = SequentialOnly
  ParallelLookbehindFiltered _ <> ParallelLookbehindFiltered _ = SequentialOnly

instance Monoid Parallelism where
  {-# INLINE mempty #-}
  mempty = ParallelSafe

-- | Static column-projection requirement of a stage, sink, or query.
-- When 'NeedCols' is known, the CSV backend can activate its projected SIMD
-- scanner and skip all unreferenced columns.
--
-- >>> NeedCols ["price"] <> NeedCols ["qty"]
-- NeedCols ["price","qty"]
-- >>> NeedCols ["price"] <> NeedAllCols
-- NeedAllCols
data ColProjection
  = NeedCols ![T.Text]
  | NeedAllCols
  deriving stock (Show, Eq, Generic)

instance NFData ColProjection

instance Semigroup ColProjection where
  {-# INLINE (<>) #-}
  NeedCols a <> NeedCols b = NeedCols (a ++ b)
  _          <> _          = NeedAllCols

instance Monoid ColProjection where
  {-# INLINE mempty #-}
  mempty = NeedCols []

-- | Static execution metadata tracked on each 'Talos.Query.Pipeline.Stage'.
data StageMeta = StageMeta
  { smParallel :: !Parallelism   -- ^ Parallelism classification of the stage.
  , smCols     :: !ColProjection -- ^ Static set of input columns referenced by the stage.
  } deriving stock (Show, Eq, Generic)

instance NFData StageMeta

instance Semigroup StageMeta where
  {-# INLINE (<>) #-}
  StageMeta p1 c1 <> StageMeta p2 c2 = StageMeta (p1 <> p2) (c1 <> c2)

instance Monoid StageMeta where
  {-# INLINE mempty #-}
  mempty = StageMeta mempty mempty

-- | Batch-level continuation signal returned by stage step functions.
--
-- >>> Continue <> Stop
-- Stop
data StepFlow
  = Continue
  | Stop
  deriving stock (Show, Eq, Generic)

instance NFData StepFlow

instance Semigroup StepFlow where
  {-# INLINE (<>) #-}
  Continue <> x = x
  Stop     <> _ = Stop

instance Monoid StepFlow where
  {-# INLINE mempty #-}
  mempty = Continue
