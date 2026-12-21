{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE FunctionalDependencies #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Diagrammatic left-to-right query pipelines for @talos-query@.
--
-- Pipelines compose from five algebraic building blocks:
--
-- 1. __Schema-indexed stages__ ('Stage' @s s'@): transform columnar batches
--    and evolve the compile-time schema ('keep', 'mask', 'with' \/ '≔' \/ '=.',
--    '%~', '.~', 'omit', 'enrich' \/ '⋈', 'attach' \/ '⟕').
-- 2. __Unified single-pass sinks__ ('Sink' @s r@): carry both a flat vectorized
--    kernel and an optional dense-array 'GroupAgg' kernel, so combinators
--    ('count', 'sumOf', 'mean', 'variance', 'stdDev', 'vwap', 'rate', 'topK',
--    '&&&', '↓', 'split') work identically top-level and inside @by #col (...)@.
-- 3. __Subobject restriction__ ('Restrictable', '↓' \/ 'on'): restricts a
--    'Sink', 'SinkM', or schema-preserving 'Stage' @s s@ to rows matching a mask.
-- 4. __Fused Mealy scans__ ('Talos.Query.Expr.ScanOp', '⨟' \/ '|>>'): compose
--    stateful streaming scans left-to-right across batch boundaries.
-- 5. __Batch-effectful streaming__ ('StageM', 'SinkM', 'QueryM', 'QueryPlan'):
--    pure vectorized loops within each batch and monadic effects at batch
--    boundaries only ('writeCsvHandle', 'writeNdjsonHandle', 'tapBatchM').
module Talos.Query.Pipeline
  ( -- * Diagrammatic composition ('Pipe', '≫', '|>')
    Pipe(..)
  , (≫)
  , (|>)
  , Stage(..)
  , Sink(..)
  , Query(..)
  , from
  , fromAny
  , idStage
  , sinkQuery
  , stageMeta
  , sinkCols
  , sinkHasGroupAgg
  , queryNeededCols
  , queryParallelism
    -- * Plan-time configuration ('QueryPlan')
  , QueryPlan
  , askPlan
  , runPlan
    -- * Batch-level effectful layer ('StageM', 'SinkM', 'QueryM')
  , StageM(..)
  , SinkM(..)
  , QueryM(..)
  , liftStage
  , liftSink
  , liftQuery
  , mapBatchM
  , tapBatchM
  , writeCsvHandle
  , writeNdjsonHandle
    -- * Filtering & windowing
  , keep
  , nonNull
  , taking
  , dropping
    -- * Schema-evolving column & mask bindings ('≔', '=.', 'with', 'mask')
  , BindColVal(..)
  , (≔)
  , (=.)
  , with
  , mask
    -- * Optic setters & schema projection ('%~', '.~', 'over', 'set', 'omit', 'amend')
  , SettableCol(..)
  , (%~)
  , (.~)
  , over
  , set
  , omit
  , amend
    -- * Subobject restriction ('Restrictable', '↓', 'on', 'split', 'branch')
  , Restrictable(..)
  , (↓)
  , split
  , branch
    -- * Schema-typed O(1) hash joins ('enrich' / '⋈', 'attach' / '⟕', 'Pick')
  , enrich
  , (⋈)
  , attach
  , (⟕)
  , Pick(..)
  , pick
  , pickAs
  , (<+>)
  , enrichWith
  , attachWith
    -- * Nested JSON object lens ('zoom')
  , zoom
    -- * Unified single-pass sinks (flat & grouped)
  , (&&&)
  , count
  , countWhere
  , rate
  , sumOf
  , sumWhere
  , sumInt64Of
  , mean
  , meanWhere
  , variance
  , stdDev
  , minOf
  , maxOf
  , vwap
  , vwapWhere
  , topK
  , firstDouble
  , firstInt64
  , firstText
  , vectorDouble
  , vectorInt64
  , vectorText
  , compressDouble
    -- * Grouped aggregation ('by', 'byHash', 'countBy', 'byWord8', 'countByWord8', 'GroupAgg')
  , by
  , byHash
  , countBy
  , byWord8
  , countByWord8
  , GroupAgg(..)
    -- * Streaming CSV & NDJSON emitters
  , OutCol(..)
  , EmitCol(..)
  , (.=)
  , as
  , toCsv
  , toNdjson
  , emitCsvAll
    -- * Batch execution helpers
  , runBatches
  , runBatchesM
  ) where

import Control.Category (Category)
import qualified Control.Category as Cat
import Control.Monad.IO.Class (MonadIO, liftIO)
import Control.Monad.ST (RealWorld, runST, stToIO)
import Data.Bits (countTrailingZeros, shiftL, shiftR, (.&.), (.|.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import qualified Data.ByteString.Short as SBS
import qualified Data.HashMap.Strict as HM
import Data.Int (Int64)
import Data.IORef (IORef, newIORef, readIORef, writeIORef)
import Data.Kind (Type)
import Data.List (sortBy)
import qualified Data.Map.Strict as M
import Data.Ord (Down(..))
import Data.Proxy (Proxy(..))
import qualified Data.Talos.Csv.Encode as CEnc
import qualified Data.Talos.Csv.OnDemand as COD
import qualified Data.Talos.Csv.Options as COpts
import qualified Data.Talos.Encode as JEnc
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word8, Word64)
import GHC.IO (unsafeDupablePerformIO)
import GHC.OverloadedLabels (IsLabel(..))
import GHC.TypeLits (KnownSymbol, Symbol, symbolVal)
import System.IO (Handle)
import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(..), ColData(..), attachBatchMemo, batchHeaders
  , csvRowRawCell, evalBoolMask, evalInt64CmpMaskCaching, evalInt64MaskCaching
  , readColDouble, readColInt64, readColText, zoomBatchFrame
  )
import Talos.Query.Config
  ( ColProjection(..), Parallelism(..), StageMeta(..), StepFlow(..) )
import Talos.Query.Error (QueryError(..))
import Talos.Query.Expr
  ( ColExprType(..), Expr(..), MaskExpr, directColName
  , evalDouble, evalInt64, evalMask, evalOptDouble, evalOptInt64, evalOptText
  , evalText, evalWord8, exprCols, runBoolOnBoxed, runSingleBatchBoolScan
  , runSingleBatchDoubleScan, runSingleBatchPrimScan, runSingleBatchSegBoolScan
  , runSingleBatchSegPrimScan
  )
import Talos.Query.HashAgg
  ( RawKeyDict, assignCsvGroupIds, assignTextGroupIds, dictKeysShort, dictSize
  , newRawKeyDict
  )
import Talos.Query.Join
  ( RefTable(..), applyInnerJoin, applyLeftJoin )
import Talos.Query.Mask
  ( Boolean(..), Mask(..), maskAnd, maskAndNot, maskCompressBoxed
  , maskCompressPrim, maskCount, maskDotDoubleInt64, maskFalse, maskMaxDouble
  , maskMinDouble, maskNone, maskOr, maskSelectBoxed, maskSelectPrim
  , maskSumDouble, maskSumInt64, maskTest, maskWelfordDouble, neg, wordCountFor
  )
import Talos.Query.Scan (StatefulScan(..), changed)
import Talos.Query.Schema
  ( type (:::), AnySchema, AppendSchema, DropSchema, ExtendSchema, Json, JoinSchema
  , Label(..), LeftJoinSchema, MaybeWrapSchema, ResolveCol, labelText
  )

--------------------------------------------------------------------------------
-- 1. Core Indexed Types: Stage s s', Unified Sink s r, Query s r
--------------------------------------------------------------------------------

-- | Extract the static execution metadata of a 'Stage'.
{-# INLINE stageMeta #-}
stageMeta :: Stage s s' -> StageMeta
stageMeta (Stage meta _ _) = meta

-- | Extract the static column projection of a 'Sink'.
{-# INLINE sinkCols #-}
sinkCols :: Sink s r -> ColProjection
sinkCols (Sink _ _ _ _ _ cols) = cols

-- | Returns 'True' when a 'Sink' carries a dense-array 'GroupAgg' kernel
-- (enabling the zero-allocation fast path inside 'by' and 'byHash').
{-# INLINE sinkHasGroupAgg #-}
sinkHasGroupAgg :: Sink s r -> Bool
sinkHasGroupAgg (Sink _ _ _ _ (Just _) _) = True
sinkHasGroupAgg (Sink _ _ _ _ Nothing  _) = False

-- | Static column-projection requirement of a 'Query'.
{-# INLINE queryNeededCols #-}
queryNeededCols :: Query s r -> ColProjection
queryNeededCols (Query (Stage meta _ _) (Sink _ _ _ _ _ skc)) = smCols meta <> skc

-- | Static parallelism capability of a 'Query'.
{-# INLINE queryParallelism #-}
queryParallelism :: Query s r -> Parallelism
queryParallelism (Query (Stage meta _ _) _) = smParallel meta

-- | A schema-indexed streaming transformation over columnar 'BatchFrame's.
-- Tracks static execution metadata ('StageMeta') and supports early
-- short-circuiting via 'StepFlow'.
data Stage (s :: [Type]) (s' :: [Type]) = forall st. Stage
  !StageMeta
  !st
  !(st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))

-- | Identity morphism on streams.
{-# INLINE idStage #-}
idStage :: Stage s s
idStage = Stage mempty () (\() bf -> Right ((), bf, Continue))

-- | Start a compile-time schema-checked pipeline:
-- @from \@MySchema ≫ keep (#a .> #b) ≫ count@.
{-# INLINE from #-}
from :: forall s. Stage s s
from = idStage

-- | Start a gradual\/untyped exploratory pipeline where column labels resolve
-- dynamically at runtime.
{-# INLINE fromAny #-}
fromAny :: Stage AnySchema AnySchema
fromAny = idStage

-- | Diagrammatic left-to-right composition of two schema-indexed stages.
composeStage :: Stage s1 s2 -> Stage s2 s3 -> Stage s1 s3
composeStage (Stage m1 s10 step1) (Stage m2 s20 step2) =
  Stage (m1 <> m2) (s10, s20) $ \(!st1, !st2) bf -> do
    (st1', bf1, flow1) <- step1 st1 bf
    if maskNone (bfActive bf1)
      then Right ((st1', st2), bf1, flow1)
      else do
        (st2', bf2, flow2) <- step2 st2 bf1
        Right ((st1', st2'), bf2, flow1 <> flow2)

instance Category Stage where
  {-# INLINE id #-}
  id = idStage
  {-# INLINE (.) #-}
  (.) = flip composeStage

instance Semigroup (Stage s s) where
  (<>) = composeStage

instance Monoid (Stage s s) where
  mempty = idStage

-- | Vectorized per-group accumulator maintaining persistent worker-local mutable
-- dense arrays indexed by 0-based group IDs assigned by a persistent 'RawKeyDict'.
-- Eliminates per-batch vector allocations and per-batch 'HM.HashMap' merges.
data GroupAgg (s :: [Type]) r = forall mstate gacc. GroupAgg
  !(IO mstate)                                                                -- ^ allocate worker-local mutable state
  !(mstate -> Int -> IO ())                                                   -- ^ ensure capacity >= numGroups
  !(mstate -> BatchFrame -> Int -> VP.Vector Int -> IO (Either QueryError ())) -- ^ in-place batch update
  !(mstate -> Int -> IO (V.Vector gacc))                                      -- ^ snapshot once at end of slice
  !(gacc -> gacc -> gacc)                                                     -- ^ associative merge across workers
  !(gacc -> r)                                                                -- ^ finalize

instance Functor (GroupAgg s) where
  {-# INLINE fmap #-}
  fmap f (GroupAgg mk ens step snap merge done) = GroupAgg mk ens step snap merge (f . done)

instance Applicative (GroupAgg s) where
  {-# INLINE pure #-}
  pure r = GroupAgg (pure ()) (\() _ -> pure ()) (\() _ _ _ -> pure (Right ())) (\() k -> pure (V.replicate k ())) (\() () -> ()) (\() -> r)
  {-# INLINE (<*>) #-}
  GroupAgg mkF ensF stepF snapF mergeF doneF <*> GroupAgg mkA ensA stepA snapA mergeA doneA =
    GroupAgg
      ((,) <$> mkF <*> mkA)
      (\(!msF, !msA) k -> ensF msF k >> ensA msA k)
      (\(!msF, !msA) bf k gids -> do
         rF <- stepF msF bf k gids
         case rF of
           Left err -> pure (Left err)
           Right () -> stepA msA bf k gids)
      (\(!msF, !msA) k -> V.zip <$> snapF msF k <*> snapA msA k)
      (\(!f1, !a1) (!f2, !a2) -> (mergeF f1 f2, mergeA a1 a2))
      (\(!f, !a) -> doneF f (doneA a))

-- | Restrict a 'GroupAgg' to rows matching a 'MaskExpr'.
onGroupAgg :: MaskExpr s -> GroupAgg s r -> GroupAgg s r
onGroupAgg me (GroupAgg mk ens step snap merge done) =
  GroupAgg mk ens
    (\ms bf k gids -> case evalMask me bf of
       Left err -> pure (Left err)
       Right m
         | maskNone m -> pure (Right ())
         | otherwise  -> step ms (bf { bfActive = m }) k gids)
    snap merge done

-- | A unified single-pass streaming terminal consumer with:
--
-- * associative state merge (supporting single-pass 'Applicative'\/'&&&' and
--   multi-core parallel execution),
-- * an optional dense-array 'GroupAgg' kernel so the same 'Sink' runs at full
--   vectorized speed both top-level and inside @by #col (...)@.
data Sink (s :: [Type]) r = forall acc. Sink
  !acc                                          -- ^ initial accumulator
  !(acc -> BatchFrame -> Either QueryError acc) -- ^ ingest one batch
  !(acc -> acc -> acc)                          -- ^ associative merge
  !(acc -> r)                                   -- ^ finalize
  !(Maybe (GroupAgg s r))                       -- ^ optional dense GROUP BY kernel
  !ColProjection                                -- ^ required input columns

instance Functor (Sink s) where
  {-# INLINE fmap #-}
  fmap f (Sink a0 step merge done mGA cols) = Sink a0 step merge (f . done) (fmap f <$> mGA) cols

instance Applicative (Sink s) where
  {-# INLINE pure #-}
  pure r = Sink () (\() _ -> Right ()) (\() () -> ()) (\() -> r) (Just (pure r)) mempty
  {-# INLINE (<*>) #-}
  Sink f0 stepF mergeF doneF mGAF cF <*> Sink a0 stepA mergeA doneA mGAA cA =
    Sink (f0, a0)
         (\(!sf, !sa) bf -> do
            !sf' <- stepF sf bf
            !sa' <- stepA sa bf
            Right (sf', sa'))
         (\(!sf1, !sa1) (!sf2, !sa2) -> (mergeF sf1 sf2, mergeA sa1 sa2))
         (\(!sf, !sa) -> doneF sf (doneA sa))
         ((<*>) <$> mGAF <*> mGAA)
         (cF <> cA)

-- | Product pairing: run two independent sinks in one streaming pass.
-- Works both top-level and inside @by #col (count &&& vwap #price #qty)@.
infixr 3 &&&
{-# INLINE (&&&) #-}
(&&&) :: Sink s a -> Sink s b -> Sink s (a, b)
s1 &&& s2 = (,) <$> s1 <*> s2

-- | Complete executable streaming query starting at schema @s@ and producing @r@.
-- Intermediate schema evolutions from '≔', 'mask', 'omit', or 'enrich' are
-- existentially hidden so callers see @Query InputSchema Result@.
data Query (s :: [Type]) r = forall sMid. Query !(Stage s sMid) !(Sink sMid r)

instance Functor (Query s) where
  fmap f (Query st sk) = Query st (fmap f sk)

-- | Lift a 'Sink' directly into a 'Query' with the identity stage.
{-# INLINE sinkQuery #-}
sinkQuery :: Sink s r -> Query s r
sinkQuery = Query idStage

--------------------------------------------------------------------------------
-- 2. Plan-Time Configuration ('QueryPlan') & Batch-Effectful Layer ('StageM'/'SinkM')
--------------------------------------------------------------------------------

-- | Plan-time configuration reader: build a pure 'Query' from runtime
-- configuration (thresholds, reference tables, key sets) before streaming begins.
type QueryPlan env s r = env -> Query s r

{-# INLINE askPlan #-}
askPlan :: (env -> Query s r) -> QueryPlan env s r
askPlan = id

{-# INLINE runPlan #-}
runPlan :: env -> QueryPlan env s r -> Query s r
runPlan env qp = qp env

-- | A batch-level monadic streaming stage: pure vectorized loops within each
-- batch, monadic effects @m@ at batch boundaries only.
data StageM m (s :: [Type]) (s' :: [Type]) = forall st. StageM
  !st
  !(st -> BatchFrame -> m (Either QueryError (st, BatchFrame, StepFlow)))

-- | A batch-level monadic streaming sink (for example, streaming CSV or NDJSON
-- directly to a 'Handle' in bounded memory).
data SinkM m (s :: [Type]) r = forall acc. SinkM
  !acc
  !(acc -> BatchFrame -> m (Either QueryError acc))
  !(acc -> m r)

instance Functor m => Functor (SinkM m s) where
  fmap f (SinkM a0 step done) = SinkM a0 step (fmap f . done)

-- | Complete monadic streaming query over schema @s@ yielding @m (Either QueryError r)@.
data QueryM m (s :: [Type]) r = forall sMid. QueryM !(StageM m s sMid) !(SinkM m sMid r)

instance Functor m => Functor (QueryM m s) where
  fmap f (QueryM st sk) = QueryM st (fmap f sk)

{-# INLINE liftStage #-}
liftStage :: Applicative m => Stage s s' -> StageM m s s'
liftStage (Stage _ st0 step) = StageM st0 (\st bf -> pure (step st bf))

{-# INLINE liftSink #-}
liftSink :: Applicative m => Sink s r -> SinkM m s r
liftSink (Sink a0 step _ done _ _) = SinkM a0 (\a bf -> pure (step a bf)) (pure . done)

{-# INLINE liftQuery #-}
liftQuery :: Applicative m => Query s r -> QueryM m s r
liftQuery (Query st sk) = QueryM (liftStage st) (liftSink sk)

composeStageM :: Monad m => StageM m s1 s2 -> StageM m s2 s3 -> StageM m s1 s3
composeStageM (StageM s10 step1) (StageM s20 step2) =
  StageM (s10, s20) $ \(!st1, !st2) bf -> do
    r1 <- step1 st1 bf
    case r1 of
      Left err -> pure (Left err)
      Right (st1', bf1, flow1) ->
        if maskNone (bfActive bf1)
          then pure (Right ((st1', st2), bf1, flow1))
          else do
            r2 <- step2 st2 bf1
            case r2 of
              Left err -> pure (Left err)
              Right (st2', bf2, flow2) ->
                pure (Right ((st1', st2'), bf2, flow1 <> flow2))

-- | Transform each active batch in monad @m@.
mapBatchM :: Monad m => (BatchFrame -> m (Either QueryError BatchFrame)) -> StageM m s s
mapBatchM f = StageM () $ \() bf -> do
  res <- f bf
  pure $ case res of
    Left err  -> Left err
    Right bf' -> Right ((), bf', Continue)

-- | Observe each active batch for logging or metrics without modifying rows.
tapBatchM :: Monad m => (BatchFrame -> m ()) -> StageM m s s
tapBatchM f = StageM () $ \() bf -> do
  f bf
  pure (Right ((), bf, Continue))

--------------------------------------------------------------------------------
-- 3. Type-Directed Lawvere Diagrammatic Composition ('Pipe', '≫', '|>')
--------------------------------------------------------------------------------

-- | Diagrammatic left-to-right composition across pure AND effectful stages,
-- sinks, and queries:
--
-- * @Stage s1 s2 ≫ Stage s2 s3     -> Stage s1 s3@
-- * @Stage s1 s2 ≫ Sink  s2 r      -> Query s1 r@
-- * @Stage s1 s2 ≫ Query s2 r      -> Query s1 r@
-- * @Stage s1 s2 ≫ SinkM m s2 r    -> QueryM m s1 r@
-- * @StageM m s1 s2 ≫ Sink s2 r    -> QueryM m s1 r@
-- * @StageM m s1 s2 ≫ SinkM m s2 r -> QueryM m s1 r@
class Pipe a b c | a b -> c where
  pipe :: a -> b -> c

instance (s2 ~ s2') => Pipe (Stage s1 s2) (Stage s2' s3) (Stage s1 s3) where
  {-# INLINE pipe #-}
  pipe = composeStage

instance (s2 ~ s2') => Pipe (Stage s1 s2) (Sink s2' r) (Query s1 r) where
  {-# INLINE pipe #-}
  pipe = Query

instance (s2 ~ s2') => Pipe (Stage s1 s2) (Query s2' r) (Query s1 r) where
  {-# INLINE pipe #-}
  pipe st1 (Query st2 sk) = Query (composeStage st1 st2) sk

instance (Monad m, m ~ m', s2 ~ s2') => Pipe (StageM m s1 s2) (StageM m' s2' s3) (StageM m s1 s3) where
  {-# INLINE pipe #-}
  pipe = composeStageM

instance (Monad m, m ~ m', s2 ~ s2') => Pipe (StageM m s1 s2) (SinkM m' s2' r) (QueryM m s1 r) where
  {-# INLINE pipe #-}
  pipe = QueryM

instance (Monad m, m ~ m', s2 ~ s2') => Pipe (StageM m s1 s2) (QueryM m' s2' r) (QueryM m s1 r) where
  {-# INLINE pipe #-}
  pipe st1 (QueryM st2 sk) = QueryM (composeStageM st1 st2) sk

instance (Monad m, s2 ~ s2') => Pipe (Stage s1 s2) (StageM m s2' s3) (StageM m s1 s3) where
  {-# INLINE pipe #-}
  pipe st1 st2 = composeStageM (liftStage st1) st2

instance (Monad m, s2 ~ s2') => Pipe (StageM m s1 s2) (Stage s2' s3) (StageM m s1 s3) where
  {-# INLINE pipe #-}
  pipe st1 st2 = composeStageM st1 (liftStage st2)

instance (Monad m, s2 ~ s2') => Pipe (Stage s1 s2) (SinkM m s2' r) (QueryM m s1 r) where
  {-# INLINE pipe #-}
  pipe st1 sk = QueryM (liftStage st1) sk

instance (Monad m, s2 ~ s2') => Pipe (StageM m s1 s2) (Sink s2' r) (QueryM m s1 r) where
  {-# INLINE pipe #-}
  pipe st1 sk = QueryM st1 (liftSink sk)

instance (Monad m, s2 ~ s2') => Pipe (Stage s1 s2) (QueryM m s2' r) (QueryM m s1 r) where
  {-# INLINE pipe #-}
  pipe st1 (QueryM st2 sk) = QueryM (composeStageM (liftStage st1) st2) sk

-- | Lawvere diagrammatic left-to-right composition (Unicode).
-- Left-associative so schemas propagate strictly top-to-bottom / left-to-right!
infixl 1 ≫
{-# INLINE (≫) #-}
(≫) :: Pipe a b c => a -> b -> c
(≫) = pipe

-- | ASCII alias for '≫'.
infixl 1 |>
{-# INLINE (|>) #-}
(|>) :: Pipe a b c => a -> b -> c
(|>) = pipe

--------------------------------------------------------------------------------
-- 4. Filtering & Windowing Stages
--------------------------------------------------------------------------------

-- | Filter rows by a vectorized bitmask predicate ('MaskExpr').
keep :: MaskExpr s -> Stage s s
keep me = Stage (StageMeta ParallelFilter (NeedCols (exprCols me))) () $ \() bf ->
  if maskNone (bfActive bf)
    then Right ((), bf, Continue)
    else case me of
      MCmpInt64Lit (EColInt64 name) op v -> do
        (m, mv) <- evalInt64CmpMaskCaching name op v bf
        let !der' = case mv of
                      Just vec -> HM.insert name (ColInt64 vec) (bfDerived bf)
                      Nothing  -> bfDerived bf
        Right ((), bf { bfActive = maskAnd (bfActive bf) m, bfDerived = der' }, Continue)
      MPredInt64 (EColInt64 name) p -> do
        (m, mv) <- evalInt64MaskCaching name p bf
        let !der' = case mv of
                      Just v  -> HM.insert name (ColInt64 v) (bfDerived bf)
                      Nothing -> bfDerived bf
        Right ((), bf { bfActive = maskAnd (bfActive bf) m, bfDerived = der' }, Continue)
      _ -> do
        m <- evalMask me bf
        Right ((), bf { bfActive = maskAnd (bfActive bf) m }, Continue)

-- | Keep only rows where the named column is non-null / non-empty.
nonNull :: Expr s a -> Stage s s
nonNull e = case directColName e of
  Just n  -> keep (MNonEmpty n)
  Nothing -> idStage

-- | Keep only the first @k@ active rows across batches and stop streaming
-- once the limit is reached.
taking :: Int -> Stage s s
taking k0 = Stage (StageMeta SequentialOnly mempty) (max 0 k0) $ \remK bf ->
  if remK <= 0
    then Right (0, bf { bfActive = maskFalse (bfLen bf) }, Stop)
    else
      let !act = bfActive bf
          !cnt = maskCount act
      in if cnt <= remK
           then let !rem' = remK - cnt
                in Right (rem', bf, if rem' > 0 then Continue else Stop)
           else let !m' = takeFirstKMask remK act
                in Right (0, bf { bfActive = m' }, Stop)

-- | Drop the first @k@ active rows across batches.
dropping :: Int -> Stage s s
dropping k0 = Stage (StageMeta SequentialOnly mempty) (max 0 k0) $ \remDrop bf ->
  if remDrop <= 0
    then Right (0, bf, Continue)
    else
      let !act = bfActive bf
          !cnt = maskCount act
      in if cnt <= remDrop
           then Right (remDrop - cnt, bf { bfActive = maskFalse (bfLen bf) }, Continue)
           else let !dropM = takeFirstKMask remDrop act
                    !keepM = maskAndNot act dropM
                in Right (0, bf { bfActive = keepM }, Continue)

takeFirstKMask :: Int -> Mask -> Mask
takeFirstKMask k0 (Mask n ws) =
  let !nw = wordCountFor n
  in Mask n $ runST $ do
       mv <- VPM.replicate nw (0 :: Word64)
       let go !wIdx !remK
             | wIdx >= nw || remK <= 0 = VP.unsafeFreeze mv
             | otherwise =
                 let !w0 = VP.unsafeIndex ws wIdx
                 in if w0 == 0
                      then go (wIdx + 1) remK
                      else
                        let pickBits !w !r !acc
                              | w == 0 || r <= 0 = (acc, r)
                              | otherwise =
                                  let !bit = countTrailingZeros w
                                  in pickBits (w .&. (w - 1)) (r - 1) (acc .|. (1 `shiftL` bit))
                            (!kept, !rem') = pickBits w0 remK 0
                        in do
                          VPM.unsafeWrite mv wIdx kept
                          go (wIdx + 1) rem'
       go 0 k0

--------------------------------------------------------------------------------
-- 5. Schema-Evolving Column, Mask & Mealy-Scan Bindings ('≔', '=.', 'with', 'mask')
--------------------------------------------------------------------------------

-- | Column types that can be bound into a schema via @#col ≔ expr@ / @with #col expr@.
-- Because pure expressions, bitmasks (@Expr s Bool@), and fused Mealy scans
-- (@#temp_c ⨟ diff ⨟ rollingMean 2@) are all unified under @Expr s a@, GHC infers
-- every column and scan type automatically with ZERO annotations!
class BindColVal a where
  bindExprStage :: T.Text -> Expr s a -> Stage s s'

-- | Concise infix schema-evolving column/mask/scan assignment (Unicode @≔@).
-- Binds tighter than '≫' so @#a ≔ ... ≫ #b ≔ ...@ needs zero parens!
infix 2 ≔
{-# INLINE (≔) #-}
(≔) :: (KnownSymbol name, BindColVal a)
    => Label name -> Expr s a -> Stage s (ExtendSchema name a s)
lbl ≔ expr = bindExprStage (labelText lbl) expr

-- | ASCII alias for '≔': @#notional =. #price * dbl #qty@.
infix 2 =.
{-# INLINE (=.) #-}
(=.) :: (KnownSymbol name, BindColVal a)
     => Label name -> Expr s a -> Stage s (ExtendSchema name a s)
(=.) = (≔)

-- | Readable named alias for '≔': @with #notional (#price * dbl #qty)@.
{-# INLINE with #-}
with :: (KnownSymbol name, BindColVal a)
     => Label name -> Expr s a -> Stage s (ExtendSchema name a s)
with = (≔)

-- | Explicitly materialize a 512-byte 'MaskExpr' into the schema as a @Bool@ column:
-- @mask #iex (#exchange .== "IEX")@.
{-# INLINE mask #-}
mask :: KnownSymbol name => Label name -> MaskExpr s -> Stage s (ExtendSchema name Bool s)
mask lbl me = bindExprStage (labelText lbl) me

scanParOf :: Maybe Int -> Parallelism
scanParOf Nothing  = SequentialOnly
scanParOf (Just 0) = ParallelSafe
scanParOf (Just k) = ParallelLookbehind k

instance BindColVal Double where
  bindExprStage name expr =
    let !req = NeedCols (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan lb s0 step bk) ->
        Stage (StageMeta (scanParOf lb) req) s0 $ \st bf -> do
          (st', v) <- runSingleBatchDoubleScan tag src st step bk bf
          Right (st', bf { bfDerived = HM.insert name (ColDouble v) (bfDerived bf) }, Continue)
      EScanSeg tag me src (StatefulScan _ s0 step _) ->
        Stage (StageMeta SequentialOnly req) s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', v) <- runSingleBatchSegPrimScan tag bMask src st step bf 0.0
          Right (st', bf { bfDerived = HM.insert name (ColDouble v) (bfDerived bf) }, Continue)
      EScanRst tag kExpr src (StatefulScan _ s0 stepS _) ->
        case changed of
          StatefulScan _ c0 stepC _ ->
            Stage (StageMeta SequentialOnly req) (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', v) <- runSingleBatchSegPrimScan tag bMask src stS stepS bf 0.0
              Right ((stC', stS'), bf { bfDerived = HM.insert name (ColDouble v) (bfDerived bf) }, Continue)
      _ ->
        Stage (StageMeta ParallelSafe req) () $ \() bf -> do
          v <- evalDouble expr bf
          Right ((), bf { bfDerived = HM.insert name (ColDouble v) (bfDerived bf) }, Continue)

instance BindColVal Int64 where
  bindExprStage name expr =
    let !req = NeedCols (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan lb s0 step _) ->
        Stage (StageMeta (scanParOf lb) req) s0 $ \st bf -> do
          (st', v) <- runSingleBatchPrimScan tag src st step bf 0
          Right (st', bf { bfDerived = HM.insert name (ColInt64 v) (bfDerived bf) }, Continue)
      EScanSeg tag me src (StatefulScan _ s0 step _) ->
        Stage (StageMeta SequentialOnly req) s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', v) <- runSingleBatchSegPrimScan tag bMask src st step bf 0
          Right (st', bf { bfDerived = HM.insert name (ColInt64 v) (bfDerived bf) }, Continue)
      EScanRst tag kExpr src (StatefulScan _ s0 stepS _) ->
        case changed of
          StatefulScan _ c0 stepC _ ->
            Stage (StageMeta SequentialOnly req) (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', v) <- runSingleBatchSegPrimScan tag bMask src stS stepS bf 0
              Right ((stC', stS'), bf { bfDerived = HM.insert name (ColInt64 v) (bfDerived bf) }, Continue)
      _ ->
        Stage (StageMeta ParallelSafe req) () $ \() bf -> do
          v <- evalInt64 expr bf
          Right ((), bf { bfDerived = HM.insert name (ColInt64 v) (bfDerived bf) }, Continue)

instance BindColVal T.Text where
  bindExprStage name expr = Stage (StageMeta ParallelSafe (NeedCols (exprCols expr))) () $ \() bf -> do
    v <- evalText expr bf
    Right ((), bf { bfDerived = HM.insert name (ColText v) (bfDerived bf) }, Continue)

instance BindColVal Bool where
  bindExprStage name expr =
    let !req = NeedCols (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan lb s0 step _) ->
        Stage (StageMeta (scanParOf lb) req) s0 $ \st bf -> do
          (st', m) <- runSingleBatchBoolScan tag src st step bf
          Right (st', bf { bfDerived = HM.insert name (ColBool m) (bfDerived bf) }, Continue)
      EScanSeg tag me src (StatefulScan _ s0 step _) ->
        Stage (StageMeta SequentialOnly req) s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', m) <- runSingleBatchSegBoolScan tag bMask src st step bf
          Right (st', bf { bfDerived = HM.insert name (ColBool m) (bfDerived bf) }, Continue)
      EScanRst tag kExpr src (StatefulScan _ s0 stepS _) ->
        case changed of
          StatefulScan _ c0 stepC _ ->
            Stage (StageMeta SequentialOnly req) (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', m) <- runSingleBatchSegBoolScan tag bMask src stS stepS bf
              Right ((stC', stS'), bf { bfDerived = HM.insert name (ColBool m) (bfDerived bf) }, Continue)
      _ ->
        Stage (StageMeta ParallelSafe req) () $ \() bf -> do
          m <- evalMask expr bf
          Right ((), bf { bfDerived = HM.insert name (ColBool m) (bfDerived bf) }, Continue)

--------------------------------------------------------------------------------
-- 6. Optic Setters ('%~', '.~', 'over', 'set', 'omit', 'amend')
--------------------------------------------------------------------------------

-- | Column types that support in-place optic modification ('%~' \/ '.~') while
-- preserving untouched columns as raw bytes under 'emitCsvAll'.
class SettableCol a where
  overColName :: T.Text -> (a -> a) -> Stage s s
  setColName  :: T.Text -> a -> Stage s s

instance SettableCol Double where
  overColName = overDouble
  setColName  = setDouble

instance SettableCol Int64 where
  overColName = overInt64
  setColName  = setInt64

instance SettableCol T.Text where
  overColName = overText
  setColName  = setText

-- | Optic over-setter: @#price %~ (* 1.05)@.
infix 2 %~
{-# INLINE (%~) #-}
(%~) :: (KnownSymbol name, ResolveCol name s a, SettableCol a)
     => Label name -> (a -> a) -> Stage s s
lbl %~ f = overColName (labelText lbl) f

-- | Optic constant setter: @#currency .~ "EUR"@.
infix 2 .~
{-# INLINE (.~) #-}
(.~) :: (KnownSymbol name, ResolveCol name s a, SettableCol a)
     => Label name -> a -> Stage s s
lbl .~ v = setColName (labelText lbl) v

-- | Named alias for '(%~)': @over #price (* 1.05)@.
{-# INLINE over #-}
over :: (KnownSymbol name, ResolveCol name s a, SettableCol a)
     => Label name -> (a -> a) -> Stage s s
over = (%~)

-- | Named alias for '(.~)': @set #currency "EUR"@.
{-# INLINE set #-}
set :: (KnownSymbol name, ResolveCol name s a, SettableCol a)
    => Label name -> a -> Stage s s
set = (.~)

-- | Schema-shrinking column projection: removes @#col@ both at runtime and from
-- the compile-time schema ('DropSchema').
{-# INLINE omit #-}
omit :: KnownSymbol name => Label name -> Stage s (DropSchema name s)
omit lbl =
  let !name = labelText lbl
  in Stage mempty () $ \() bf ->
       Right ((), bf { bfDropped = HM.insert name () (bfDropped bf)
                     , bfDerived = HM.delete name (bfDerived bf) }, Continue)

-- | Compose a list of schema-preserving optic edits in sequence.
{-# INLINE amend #-}
amend :: [Stage s s] -> Stage s s
amend = mconcat

overDouble :: T.Text -> (Double -> Double) -> Stage s s
overDouble name f = Stage (StageMeta ParallelSafe (NeedCols [name])) () $ \() bf -> do
  v <- readColDouble name bf
  Right ((), bf { bfDerived = HM.insert name (ColDouble (VP.map f v)) (bfDerived bf) }, Continue)

overInt64 :: T.Text -> (Int64 -> Int64) -> Stage s s
overInt64 name f = Stage (StageMeta ParallelSafe (NeedCols [name])) () $ \() bf -> do
  v <- readColInt64 name bf
  Right ((), bf { bfDerived = HM.insert name (ColInt64 (VP.map f v)) (bfDerived bf) }, Continue)

overText :: T.Text -> (T.Text -> T.Text) -> Stage s s
overText name f = Stage (StageMeta ParallelSafe (NeedCols [name])) () $ \() bf -> do
  v <- readColText name bf
  Right ((), bf { bfDerived = HM.insert name (ColText (V.map f v)) (bfDerived bf) }, Continue)

setDouble :: T.Text -> Double -> Stage s s
setDouble name c = Stage mempty () $ \() bf ->
  Right ((), bf { bfDerived = HM.insert name (ColDouble (VP.replicate (bfLen bf) c)) (bfDerived bf) }, Continue)

setInt64 :: T.Text -> Int64 -> Stage s s
setInt64 name c = Stage mempty () $ \() bf ->
  Right ((), bf { bfDerived = HM.insert name (ColInt64 (VP.replicate (bfLen bf) c)) (bfDerived bf) }, Continue)

setText :: T.Text -> T.Text -> Stage s s
setText name c = Stage mempty () $ \() bf ->
  Right ((), bf { bfDerived = HM.insert name (ColText (V.replicate (bfLen bf) c)) (bfDerived bf) }, Continue)

--------------------------------------------------------------------------------
-- 7. Subobject Restriction ('Restrictable', '↓', 'on', 'split', 'branch')
--------------------------------------------------------------------------------

-- | Restrict a consumer or schema-preserving setter to the rows selected by
-- a 'MaskExpr':
--
-- * On a 'Sink': @#iex ↓ (count &&& vwap #price #qty)@ (preserves 'GroupAgg').
-- * On a 'Stage s s': @#iex ↓ (#price %~ (* 1.05))@ modifies only rows where
--   @#iex@ holds, leaving all other active rows unchanged.
-- * On a 'SinkM': @#iex ↓ writeCsvHandle h [...]@.
class Restrictable s t | t -> s where
  on :: MaskExpr s -> t -> t

-- | Unicode subobject restriction operator. Binds tighter than '&&&'.
infixr 4 ↓
{-# INLINE (↓) #-}
(↓) :: Restrictable s t => MaskExpr s -> t -> t
(↓) = on

instance Restrictable s (Sink s r) where
  on me (Sink a0 step merge done mGA cols) =
    Sink a0
      (\acc bf ->
         if maskNone (bfActive bf)
           then Right acc
           else do
             m <- evalMask me bf
             if maskNone m
               then Right acc
               else step acc (bf { bfActive = m }))
      merge done (onGroupAgg me <$> mGA) (NeedCols (exprCols me) <> cols)

instance Monad m => Restrictable s (SinkM m s r) where
  on me (SinkM a0 step done) =
    SinkM a0
      (\acc bf ->
         if maskNone (bfActive bf)
           then pure (Right acc)
           else case evalMask me bf of
             Left err -> pure (Left err)
             Right m
               | maskNone m -> pure (Right acc)
               | otherwise  -> step acc (bf { bfActive = m }))
      done

instance Restrictable s (Stage s s) where
  on me (Stage meta st0 step) =
    Stage (StageMeta ParallelSafe (NeedCols (exprCols me)) <> meta) st0 $ \st bf ->
      let !allAct = bfActive bf
      in if maskNone allAct
           then Right (st, bf, Continue)
           else do
             m <- evalMask me bf
             if maskNone m
               then Right (st, bf, Continue)
               else do
                 let !bfSub = bf { bfActive = m }
                 (st', bfSub', flow) <- step st bfSub
                 let !elseMask = maskAndNot allAct m
                     !bfElse   = bf { bfActive = elseMask }
                 blended <- blendDerivedMap m bfElse (bfDerived bf) (bfDerived bfSub')
                 Right (st', bf { bfDerived = blended }, flow)

blendDerivedMap
  :: Mask
  -> BatchFrame
  -> HM.HashMap T.Text ColData
  -> HM.HashMap T.Text ColData
  -> Either QueryError (HM.HashMap T.Text ColData)
blendDerivedMap hitMask bfElse origMap newMap =
  foldMHM origMap (HM.toList newMap)
  where
    foldMHM !acc [] = Right acc
    foldMHM !acc ((k, cdNew):rest) = do
      cdBlended <- blendOneCol hitMask bfElse k cdNew
      foldMHM (HM.insert k cdBlended acc) rest

blendOneCol :: Mask -> BatchFrame -> T.Text -> ColData -> Either QueryError ColData
blendOneCol hitMask bfElse k cdNew = case cdNew of
  ColDouble vNew -> do
    vOrig <- case readColDouble k bfElse of
               Right v -> Right v
               Left _  -> Right (VP.replicate (bfLen bfElse) 0.0)
    Right (ColDouble (maskSelectPrim hitMask vNew vOrig))
  ColInt64 vNew -> do
    vOrig <- case readColInt64 k bfElse of
               Right v -> Right v
               Left _  -> Right (VP.replicate (bfLen bfElse) 0)
    Right (ColInt64 (maskSelectPrim hitMask vNew vOrig))
  ColText vNew -> do
    vOrig <- case readColText k bfElse of
               Right v -> Right v
               Left _  -> Right (V.replicate (bfLen bfElse) T.empty)
    Right (ColText (maskSelectBoxed hitMask vNew vOrig))
  ColBool mNew -> do
    mOrig <- case evalBoolMask k bfElse of
               Right m -> Right m
               Left _  -> Right (maskFalse (bfLen bfElse))
    Right (ColBool (maskOr (maskAnd hitMask mNew) (maskAndNot mOrig hitMask)))
  other -> Right other

-- | Run the same 'Sink' on both sides of a boolean 'MaskExpr' in one pass.
-- Works both top-level and inside @by #col (split #big (count &&& mean #x))@.
{-# INLINE split #-}
split :: MaskExpr s -> Sink s r -> Sink s (r, r)
split me s = (me ↓ s) &&& (neg me ↓ s)

-- | Run two different 'Sink's on the true and false partitions of a 'MaskExpr'
-- in one streaming pass.
{-# INLINE branch #-}
branch :: MaskExpr s -> Sink s a -> Sink s b -> Sink s (a, b)
branch me s1 s2 = (me ↓ s1) &&& (neg me ↓ s2)

--------------------------------------------------------------------------------
-- 8. Schema-Typed O(1) Hash Joins ('enrich' / '⋈', 'attach' / '⟕', 'Pick')
--------------------------------------------------------------------------------

-- | Schema-typed O(1) hash inner join: filters to matching rows and adds
-- every non-key column of @RefTable key right@ to the compile-time schema.
enrich
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key -> RefTable key right -> Stage s (JoinSchema key s right)
enrich lbl rt =
  let !kName  = labelText lbl
      !colMap = [(c, c) | c <- rtNames rt]
  in Stage (StageMeta ParallelFilter (NeedCols [kName])) () $ \() bf -> do
       bf' <- applyInnerJoin rt kName colMap bf
       Right ((), bf', Continue)

-- | Relational inner join operator (Unicode bowtie).
infix 2 ⋈
{-# INLINE (⋈) #-}
(⋈) :: (KnownSymbol key, ResolveCol key s T.Text)
    => Label key -> RefTable key right -> Stage s (JoinSchema key s right)
(⋈) = enrich

-- | Schema-typed O(1) hash left join: retains all active rows and adds
-- every non-key column of @RefTable key right@ wrapped in 'Maybe'.
attach
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key -> RefTable key right -> Stage s (LeftJoinSchema key s right)
attach lbl rt =
  let !kName  = labelText lbl
      !colMap = [(c, c) | c <- rtNames rt]
  in Stage (StageMeta ParallelSafe (NeedCols [kName])) () $ \() bf -> do
       bf' <- applyLeftJoin rt kName colMap bf
       Right ((), bf', Continue)

-- | Relational left outer join operator.
infix 2 ⟕
{-# INLINE (⟕) #-}
(⟕) :: (KnownSymbol key, ResolveCol key s T.Text)
    => Label key -> RefTable key right -> Stage s (LeftJoinSchema key s right)
(⟕) = attach

-- | Typed column picker for selective\/aliased joins:
-- @enrichWith #symbol insts (pick #sector <+> pickAs #beta #stock_beta)@.
newtype Pick (right :: [Type]) (picked :: [Type]) = Pick [(T.Text, T.Text)]
  deriving (Show, Eq)

-- | Pick one column from the right table under its original name.
pick :: (KnownSymbol c, ResolveCol c right a) => Label c -> Pick right '[c ::: a]
pick lbl = let !n = labelText lbl in Pick [(n, n)]

-- | Pick one column from the right table and rename it on attachment.
pickAs
  :: (KnownSymbol c, KnownSymbol dst, ResolveCol c right a)
  => Label c -> Label dst -> Pick right '[dst ::: a]
pickAs src dst = Pick [(labelText src, labelText dst)]

infixr 5 <+>
(<+>) :: Pick right a -> Pick right b -> Pick right (AppendSchema a b)
Pick xs <+> Pick ys = Pick (xs ++ ys)

-- | Inner join attaching only the columns specified in 'Pick'.
enrichWith
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key -> RefTable key right -> Pick right picked -> Stage s (AppendSchema picked s)
enrichWith lbl rt (Pick colMap) =
  let !kName = labelText lbl
  in Stage (StageMeta ParallelFilter (NeedCols [kName])) () $ \() bf -> do
       bf' <- applyInnerJoin rt kName colMap bf
       Right ((), bf', Continue)

-- | Left join attaching only the columns specified in 'Pick' (wrapped in 'Maybe').
attachWith
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key -> RefTable key right -> Pick right picked -> Stage s (AppendSchema (MaybeWrapSchema picked) s)
attachWith lbl rt (Pick colMap) =
  let !kName = labelText lbl
  in Stage (StageMeta ParallelSafe (NeedCols [kName])) () $ \() bf -> do
       bf' <- applyLeftJoin rt kName colMap bf
       Right ((), bf', Continue)

--------------------------------------------------------------------------------
-- 9. Nested JSON Object Lens ('zoom')
--------------------------------------------------------------------------------

-- | Focus a sub-query into a nested JSON object column (supported on NDJSON
-- documents and JSON-encoded CSV cells; composes arbitrarily deep).
zoom
  :: (KnownSymbol name, ResolveCol name s (Json nested))
  => Label name -> Query nested r -> Query s r
zoom lbl (Query (Stage meta st0 stepStage) (Sink a0 stepSink mergeSink doneSink mGA _)) =
  let !seg = labelText lbl
      !zStage = Stage (StageMeta (smParallel meta) NeedAllCols) st0 $ \st bf -> stepStage st (zoomBatchFrame seg bf)
      !zSink  = Sink a0 stepSink mergeSink doneSink mGA NeedAllCols
  in Query zStage zSink

--------------------------------------------------------------------------------
-- 10. Unified Single-Pass Sinks (Flat Vectorized + Dense GroupAgg)
--------------------------------------------------------------------------------

-- | Active row count via hardware @POPCNT@ (flat and grouped).
count :: Sink s Int
count = Sink 0
  (\acc bf -> Right (acc + maskCount (bfActive bf)))
  (+) id (Just gCount) mempty

-- | Count rows matching a 'MaskExpr'.
countWhere :: MaskExpr s -> Sink s Int
countWhere me = Sink 0
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         m <- evalMask me bf
         Right (acc + maskCount m))
  (+) id (Just (gCountWhere me)) (NeedCols (exprCols me))

-- | Fraction of active rows matching a 'MaskExpr' (in @[0, 1]@).
rate :: MaskExpr s -> Sink s Double
rate me =
  (\hit tot -> if tot == 0 then 0.0 else fromIntegral hit / fromIntegral tot)
    <$> countWhere me <*> count

-- | Sum of a @Double@ expression across active rows (flat and grouped).
sumOf :: Expr s Double -> Sink s Double
sumOf expr = Sink 0.0
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (acc + maskSumDouble (bfActive bf) v))
  (+) id (Just (gSum expr)) (NeedCols (exprCols expr))

-- | Masked sum of a @Double@ expression where @me@ holds.
sumWhere :: MaskExpr s -> Expr s Double -> Sink s Double
sumWhere me expr = me ↓ sumOf expr

-- | Sum of an @Int64@ expression across active rows (flat and grouped).
sumInt64Of :: Expr s Int64 -> Sink s Int64
sumInt64Of expr = Sink 0
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalInt64 expr bf
         Right (acc + maskSumInt64 (bfActive bf) v))
  (+) id (Just (gSumInt64 expr)) (NeedCols (exprCols expr))

-- | Arithmetic mean of a @Double@ expression (flat and grouped).
mean :: Expr s Double -> Sink s (Maybe Double)
mean expr =
  (\s n -> if n == 0 then Nothing else Just (s / fromIntegral n))
    <$> sumOf expr <*> count

-- | Masked mean where @me@ holds.
meanWhere :: MaskExpr s -> Expr s Double -> Sink s (Maybe Double)
meanWhere me expr = me ↓ mean expr

{-# INLINE mergeWelford #-}
mergeWelford :: (Int, Double, Double) -> (Int, Double, Double) -> (Int, Double, Double)
mergeWelford (0, _, _) b = b
mergeWelford a (0, _, _) = a
mergeWelford (!nA, !muA, !m2A) (!nB, !muB, !m2B) =
  let !n   = nA + nB
      !del = muB - muA
      !mu  = muA + del * (fromIntegral nB / fromIntegral n)
      !m2  = m2A + m2B + del * del * (fromIntegral nA * fromIntegral nB / fromIntegral n)
  in (n, mu, m2)

-- | Parallel Chan-Welford sample variance (flat and dense 'GroupAgg').
variance :: Expr s Double -> Sink s (Maybe Double)
variance expr = Sink (0 :: Int, 0.0 :: Double, 0.0 :: Double)
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (mergeWelford acc (maskWelfordDouble (bfActive bf) v)))
  mergeWelford
  (\(n, _, m2) -> if n < 2 then Nothing else Just (m2 / fromIntegral (n - 1)))
  (Just (gVariance expr)) (NeedCols (exprCols expr))

-- | Sample standard deviation (square root of 'variance'; inherits dense 'GroupAgg').
stdDev :: Expr s Double -> Sink s (Maybe Double)
stdDev expr = fmap sqrt <$> variance expr

-- | Minimum of a @Double@ expression (flat and grouped).
minOf :: Expr s Double -> Sink s (Maybe Double)
minOf expr = Sink Nothing
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (mergeMin acc (maskMinDouble (bfActive bf) v)))
  mergeMin id (Just (gMin expr)) (NeedCols (exprCols expr))
  where
    mergeMin Nothing  b        = b
    mergeMin a        Nothing  = a
    mergeMin (Just a) (Just b) = Just (min a b)

-- | Maximum of a @Double@ expression (flat and grouped).
maxOf :: Expr s Double -> Sink s (Maybe Double)
maxOf expr = Sink Nothing
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (mergeMax acc (maskMaxDouble (bfActive bf) v)))
  mergeMax id (Just (gMax expr)) (NeedCols (exprCols expr))
  where
    mergeMax Nothing  b        = b
    mergeMax a        Nothing  = a
    mergeMax (Just a) (Just b) = Just (max a b)

-- | Volume-weighted average price via masked inner product ('maskDotDoubleInt64'),
-- flat and grouped.
vwap :: Expr s Double -> Expr s Int64 -> Sink s (Maybe Double)
vwap pxExpr qtyExpr = Sink (0.0 :: Double, 0 :: Int64)
  (\(!num, !den) bf ->
     if maskNone (bfActive bf)
       then Right (num, den)
       else do
         px  <- evalDouble pxExpr bf
         qty <- evalInt64 qtyExpr bf
         let !m = bfActive bf
         Right (num + maskDotDoubleInt64 m px qty, den + maskSumInt64 m qty))
  (\(!n1, !d1) (!n2, !d2) -> (n1 + n2, d1 + d2))
  (\(num, den) -> if den == 0 then Nothing else Just (num / fromIntegral den))
  (Just (gVwap pxExpr qtyExpr))
  (NeedCols (exprCols pxExpr ++ exprCols qtyExpr))

-- | Masked VWAP over rows matching @me@.
vwapWhere :: MaskExpr s -> Expr s Double -> Expr s Int64 -> Sink s (Maybe Double)
vwapWhere me pxExpr qtyExpr = me ↓ vwap pxExpr qtyExpr

insertTopK :: Int -> Double -> [Double] -> [Double]
insertTopK !k !x xs
  | k <= 0    = []
  | otherwise = go k xs
  where
    go 0 _      = []
    go _ []     = [x]
    go !r (y:ys)
      | x >= y    = x : take (r - 1) (y : ys)
      | otherwise = y : go (r - 1) ys

mergeTopK :: Int -> [Double] -> [Double] -> [Double]
mergeTopK !k = go k
  where
    go 0 _      _      = []
    go !r []    ys     = take r ys
    go !r xs    []     = take r xs
    go !r (x:xs) (y:ys)
      | x >= y    = x : go (r - 1) xs (y:ys)
      | otherwise = y : go (r - 1) (x:xs) ys

-- | Top-@k@ largest @Double@ values across active rows (flat and dense 'GroupAgg').
topK :: Int -> Expr s Double -> Sink s [Double]
topK k expr = Sink []
  (\acc bf ->
     if k <= 0 || maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         let !comp = VP.toList (maskCompressPrim (bfActive bf) v)
         Right (take k (sortBy (\a b -> compare (Down a) (Down b)) (acc ++ comp))))
  (mergeTopK k)
  id (Just (gTopK k expr)) (NeedCols (exprCols expr))

-- | First active @Double@ value in row order (flat and dense 'GroupAgg').
firstDouble :: Expr s Double -> Sink s (Maybe Double)
firstDouble expr = Sink Nothing
  (\acc bf -> case acc of
     Just _  -> Right acc
     Nothing ->
       if maskNone (bfActive bf)
         then Right Nothing
         else do
           let !m1 = takeFirstKMask 1 (bfActive bf)
           v <- evalDouble expr (bf { bfActive = m1 })
           let !c = maskCompressPrim m1 v
           Right (if VP.null c then Nothing else Just (VP.unsafeIndex c 0)))
  (\a b -> case a of Just _ -> a; Nothing -> b)
  id (Just (gFirstDouble expr)) (NeedCols (exprCols expr))

-- | First active @Int64@ value in row order (flat and dense 'GroupAgg').
firstInt64 :: Expr s Int64 -> Sink s (Maybe Int64)
firstInt64 expr = Sink Nothing
  (\acc bf -> case acc of
     Just _  -> Right acc
     Nothing ->
       if maskNone (bfActive bf)
         then Right Nothing
         else do
           let !m1 = takeFirstKMask 1 (bfActive bf)
           v <- evalInt64 expr (bf { bfActive = m1 })
           let !c = maskCompressPrim m1 v
           Right (if VP.null c then Nothing else Just (VP.unsafeIndex c 0)))
  (\a b -> case a of Just _ -> a; Nothing -> b)
  id (Just (gFirstInt64 expr)) (NeedCols (exprCols expr))

-- | First active @Text@ value in row order (flat and dense 'GroupAgg').
firstText :: Expr s T.Text -> Sink s (Maybe T.Text)
firstText expr = Sink Nothing
  (\acc bf -> case acc of
     Just _  -> Right acc
     Nothing ->
       if maskNone (bfActive bf)
         then Right Nothing
         else do
           let !m1 = takeFirstKMask 1 (bfActive bf)
           v <- evalText expr (bf { bfActive = m1 })
           let !c = maskCompressBoxed m1 v
           Right (if V.null c then Nothing else Just (V.unsafeIndex c 0)))
  (\a b -> case a of Just _ -> a; Nothing -> b)
  id (Just (gFirstText expr)) (NeedCols (exprCols expr))

-- | Collect active values into an unboxed 'VP.Vector Double' (flat and dense 'GroupAgg').
vectorDouble :: Expr s Double -> Sink s (VP.Vector Double)
vectorDouble expr = Sink []
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (maskCompressPrim (bfActive bf) v : acc))
  (\a b -> b ++ a)
  (VP.concat . reverse)
  (Just (gVectorDouble expr)) (NeedCols (exprCols expr))

-- | Collect active values into an unboxed 'VP.Vector Int64' (flat and dense 'GroupAgg').
vectorInt64 :: Expr s Int64 -> Sink s (VP.Vector Int64)
vectorInt64 expr = Sink []
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalInt64 expr bf
         Right (maskCompressPrim (bfActive bf) v : acc))
  (\a b -> b ++ a)
  (VP.concat . reverse)
  (Just (gVectorInt64 expr)) (NeedCols (exprCols expr))

-- | Collect active values into a 'V.Vector T.Text' (flat and dense 'GroupAgg').
vectorText :: Expr s T.Text -> Sink s (V.Vector T.Text)
vectorText expr = Sink []
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalText expr bf
         Right (maskCompressBoxed (bfActive bf) v : acc))
  (\a b -> b ++ a)
  (V.concat . reverse)
  (Just (gVectorText expr)) (NeedCols (exprCols expr))

-- | Compress active @Double@ values where @me@ holds into an unboxed vector.
compressDouble :: MaskExpr s -> Expr s Double -> Sink s (VP.Vector Double)
compressDouble me expr = me ↓ vectorDouble expr

--------------------------------------------------------------------------------
-- 11. Raw-Byte Hash GROUP BY ('by', 'byHash', 'countBy')
--------------------------------------------------------------------------------

-- | Single-pass vectorized raw-byte hash @GROUP BY@ into an ordered 'M.Map'.
-- Accepts any 'Sink' @s r@ directly and automatically selects its dense
-- 'GroupAgg' kernel whenever available, falling back to per-group bitmask
-- slicing for nested @by@ or custom sinks.
by :: Expr s T.Text -> Sink s r -> Sink s (M.Map T.Text r)
by = byWithFinalizer
  (\fn -> HM.foldlWithKey' (\m k v -> M.insert (TE.decodeUtf8 (SBS.fromShort k)) (fn v) m) M.empty)
  (\fn ks vs numG ->
     let go !m !i
           | i >= numG = m
           | otherwise =
               let !kTxt = TE.decodeUtf8 (SBS.fromShort (V.unsafeIndex ks i))
                   !val  = fn (V.unsafeIndex vs i)
               in go (M.insert kTxt val m) (i + 1)
     in go M.empty 0)

-- | Single-pass vectorized raw-byte hash @GROUP BY@ into a 'HM.HashMap'.
byHash :: Expr s T.Text -> Sink s r -> Sink s (HM.HashMap T.Text r)
byHash = byWithFinalizer
  (\fn -> HM.foldlWithKey' (\m k v -> HM.insert (TE.decodeUtf8 (SBS.fromShort k)) (fn v) m) HM.empty)
  (\fn ks vs numG ->
     let go !m !i
           | i >= numG = m
           | otherwise =
               let !kTxt = TE.decodeUtf8 (SBS.fromShort (V.unsafeIndex ks i))
                   !val  = fn (V.unsafeIndex vs i)
               in go (HM.insert kTxt val m) (i + 1)
     in go HM.empty 0)

data ByFastState mstate gacc
  = ByEmpty
  | ByLive !(RawKeyDict RealWorld) !mstate
  | ByMerged !(HM.HashMap SBS.ShortByteString gacc)

byWithFinalizer
  :: Monoid out
  => (forall x. (x -> r) -> HM.HashMap SBS.ShortByteString x -> out)
  -> (forall x. (x -> r) -> V.Vector SBS.ShortByteString -> V.Vector x -> Int -> out)
  -> Expr s T.Text
  -> Sink s r
  -> Sink s out
byWithFinalizer finalizeMap finalizeLive keyExpr (Sink a0 stepS mergeS doneS mGA skCols) =
  let !allCols = NeedCols (exprCols keyExpr) <> skCols
  in case mGA of
    Just (GroupAgg mkState ensState stepState snapState mergeG doneG) ->
      Sink ByEmpty stepBatch mergeBy doneBy Nothing allCols
      where
        stepBatch !st bf
          | maskNone (bfActive bf) = Right st
          | otherwise = unsafeDupablePerformIO $ do
              (!dict, !ms) <- case st of
                ByLive d m -> pure (d, m)
                ByEmpty    -> (,) <$> stToIO (newRawKeyDict 64) <*> mkState
                ByMerged _ -> error "byHash: stepBatch called after merge"
              eGids <- assignGroupIdsIO dict keyExpr bf
              case eGids of
                Left err -> pure (Left err)
                Right gidsVec -> do
                  !numG <- stToIO (dictSize dict)
                  if numG == 0
                    then pure (Right (ByLive dict ms))
                    else do
                      ensState ms numG
                      let !bfM = case bfMemo bf of
                                   Just _  -> bf
                                   Nothing -> attachBatchMemo bf
                      eRes <- stepState ms bfM numG gidsVec
                      pure $ case eRes of
                        Left err -> Left err
                        Right () -> Right (ByLive dict ms)

        foldLiveInto f dict ms !accMap = unsafeDupablePerformIO $ do
          !numG <- stToIO (dictSize dict)
          ks <- stToIO (dictKeysShort dict)
          vs <- snapState ms numG
          let go !m !i
                | i >= numG = m
                | otherwise = go (HM.insertWith f (V.unsafeIndex ks i) (V.unsafeIndex vs i) m) (i + 1)
          pure (go accMap 0)

        mergeBy ByEmpty b = b
        mergeBy a ByEmpty = a
        mergeBy (ByMerged mA) (ByMerged mB) = ByMerged (HM.unionWith mergeG mA mB)
        mergeBy (ByMerged mA) (ByLive dB mB) = ByMerged (foldLiveInto (flip mergeG) dB mB mA)
        mergeBy (ByLive dA mA) (ByMerged mB) = ByMerged (foldLiveInto mergeG dA mA mB)
        mergeBy (ByLive dA mA) (ByLive dB mB) =
          let !mapA = foldLiveInto (flip mergeG) dA mA HM.empty
          in ByMerged (foldLiveInto (flip mergeG) dB mB mapA)

        doneBy ByEmpty      = mempty
        doneBy (ByMerged m) = finalizeMap doneG m
        doneBy (ByLive dict ms) = unsafeDupablePerformIO $ do
          !numG <- stToIO (dictSize dict)
          ks <- stToIO (dictKeysShort dict)
          vs <- snapState ms numG
          pure (finalizeLive doneG ks vs numG)
    Nothing ->
      Sink HM.empty stepFallback (HM.unionWith mergeS) (finalizeMap doneS) Nothing allCols
      where
        stepFallback !accMap bf
          | maskNone (bfActive bf) = Right accMap
          | otherwise = do
              (keysVec, gidsVec) <- computeBatchGroupsShort keyExpr bf
              let !numG = V.length keysVec
              if numG == 0
                then Right accMap
                else
                  let !groupMasks = splitGroupMasks (bfActive bf) numG gidsVec
                      go !m !i
                        | i >= numG = Right m
                        | otherwise = do
                            let !k  = V.unsafeIndex keysVec i
                                !gm = V.unsafeIndex groupMasks i
                                !cur = HM.findWithDefault a0 k m
                            !cur' <- stepS cur (bf { bfActive = gm })
                            go (HM.insert k cur' m) (i + 1)
                  in go accMap 0

assignGroupIdsIO
  :: RawKeyDict RealWorld
  -> Expr s T.Text
  -> BatchFrame
  -> IO (Either QueryError (VP.Vector Int))
assignGroupIdsIO dict keyExpr bf = case (keyExpr, bfSource bf) of
  (EColText name, CsvProjSource{})
    | null (bfJsonPrefix bf) && not (HM.member name (bfDerived bf)) ->
        stToIO (assignCsvGroupIds dict name bf)
  (EColText name, CsvBatchSource{})
    | null (bfJsonPrefix bf) && not (HM.member name (bfDerived bf)) ->
        stToIO (assignCsvGroupIds dict name bf)
  _ -> case evalText keyExpr bf of
    Left err -> pure (Left err)
    Right tv -> Right <$> stToIO (assignTextGroupIds dict (bfActive bf) tv)

splitGroupMasks :: Mask -> Int -> VP.Vector Int -> V.Vector Mask
splitGroupMasks (Mask n activeWs) numG gids = runST $ do
  let !nw = VP.length activeWs
  mMasks <- V.generateM numG (\_ -> VPM.replicate nw (0 :: Word64))
  let goW !wIdx
        | wIdx >= nw = V.mapM (fmap (Mask n) . VP.unsafeFreeze) mMasks
        | otherwise  =
            let !base = wIdx `shiftL` 6
                !w0   = VP.unsafeIndex activeWs wIdx
                goB !w
                  | w == 0    = goW (wIdx + 1)
                  | otherwise = do
                      let !bit = countTrailingZeros w
                          !idx = base + bit
                          !gid = VP.unsafeIndex gids idx
                          !mv  = V.unsafeIndex mMasks gid
                      !cur <- VPM.unsafeRead mv wIdx
                      VPM.unsafeWrite mv wIdx (cur .|. (1 `shiftL` bit))
                      goB (w .&. (w - 1))
            in goB w0
  goW 0

computeBatchGroupsShort :: Expr s T.Text -> BatchFrame -> Either QueryError (V.Vector SBS.ShortByteString, VP.Vector Int)
computeBatchGroupsShort keyExpr bf = case (keyExpr, bfSource bf) of
  (EColText name, CsvProjSource{})
    | null (bfJsonPrefix bf) && not (HM.member name (bfDerived bf)) ->
        runST $ do
          dict <- newRawKeyDict 32
          eGids <- assignCsvGroupIds dict name bf
          case eGids of
            Left err   -> pure (Left err)
            Right gids -> do
              ks <- dictKeysShort dict
              pure (Right (ks, gids))
  (EColText name, CsvBatchSource{})
    | null (bfJsonPrefix bf) && not (HM.member name (bfDerived bf)) ->
        runST $ do
          dict <- newRawKeyDict 32
          eGids <- assignCsvGroupIds dict name bf
          case eGids of
            Left err   -> pure (Left err)
            Right gids -> do
              ks <- dictKeysShort dict
              pure (Right (ks, gids))
  _ -> do
    tv <- evalText keyExpr bf
    Right $ runST $ do
      dict <- newRawKeyDict 32
      gids <- assignTextGroupIds dict (bfActive bf) tv
      ks   <- dictKeysShort dict
      pure (ks, gids)

-- | Frequency table per group key.
countBy :: Expr s T.Text -> Sink s (M.Map T.Text Int)
countBy keyExpr = by keyExpr count

--------------------------------------------------------------------------------
-- Dense 256-slot Word8 Grouping ('byWord8' & 'countByWord8') — zero hashing!
--------------------------------------------------------------------------------

data CountW8State
  = CW8Empty
  | CW8Live   !(VPM.IOVector Int)
  | CW8Frozen !(VP.Vector Int)

-- | Ultra-fast dense 256-slot frequency table over a 'Word8' column (zero
-- hashing, zero 'T.Text' allocation, >1B rows/sec).
countByWord8 :: Expr s Word8 -> Sink s (M.Map Word8 Int)
countByWord8 keyExpr =
  let !allCols = NeedCols (exprCols keyExpr)
      stepBatch !st bf
        | maskNone (bfActive bf) = Right st
        | otherwise = case evalWord8 keyExpr bf of
            Left err -> Left err
            Right tags -> unsafeDupablePerformIO $ do
              mv <- case st of
                CW8Live m   -> pure m
                CW8Empty    -> VPM.replicate 256 (0 :: Int)
                CW8Frozen v -> VP.thaw v
              let !(Mask _ ws) = bfActive bf
                  !nw = VP.length ws
                  goW !wIdx
                    | wIdx >= nw = pure ()
                    | otherwise  =
                        let !base = wIdx `shiftL` 6
                            !w0   = VP.unsafeIndex ws wIdx
                        in if w0 == 0
                             then goW (wIdx + 1)
                             else if w0 == maxBound
                               then
                                 let goD !bit
                                       | bit >= 64 = goW (wIdx + 1)
                                       | otherwise = do
                                           let !g = fromIntegral (VP.unsafeIndex tags (base + bit))
                                           !c <- VPM.unsafeRead mv g
                                           VPM.unsafeWrite mv g (c + 1)
                                           goD (bit + 1)
                                 in goD 0
                               else
                                 let goB !w
                                       | w == 0    = goW (wIdx + 1)
                                       | otherwise = do
                                           let !bit = countTrailingZeros w
                                               !g   = fromIntegral (VP.unsafeIndex tags (base + bit))
                                           !c <- VPM.unsafeRead mv g
                                           VPM.unsafeWrite mv g (c + 1)
                                           goB (w .&. (w - 1))
                                 in goB w0
              goW 0
              pure (Right (CW8Live mv))

      freezeCW8 CW8Empty      = VP.replicate 256 0
      freezeCW8 (CW8Frozen v) = v
      freezeCW8 (CW8Live mv)  = unsafeDupablePerformIO (VP.freeze mv)

      mergeCW8 CW8Empty b = b
      mergeCW8 a CW8Empty = a
      mergeCW8 a b        = CW8Frozen (VP.zipWith (+) (freezeCW8 a) (freezeCW8 b))

      doneCW8 CW8Empty = M.empty
      doneCW8 st =
        let !v = freezeCW8 st
        in M.fromAscList
             [ (fromIntegral i, c)
             | i <- [0 :: Int .. 255]
             , let !c = VP.unsafeIndex v i
             , c > 0
             ]
  in Sink CW8Empty stepBatch mergeCW8 doneCW8 Nothing allCols

data ByW8State mstate gacc
  = ByW8Empty
  | ByW8Live   !(VPM.IOVector Word64) !mstate
  | ByW8Merged !(M.Map Word8 gacc)

-- | Dense 256-slot grouped aggregation over a 'Word8' column. Feeds directly
-- into @talos-query@'s unified 'GroupAgg' kernels ('count', 'mean', 'stdDev',
-- 'split', '↓', '&&&', etc.) with zero hashing and zero 'T.Text' overhead.
byWord8 :: Expr s Word8 -> Sink s r -> Sink s (M.Map Word8 r)
byWord8 keyExpr (Sink a0 stepS mergeS doneS mGA skCols) =
  let !allCols = NeedCols (exprCols keyExpr) <> skCols
  in case mGA of
    Just (GroupAgg mkState ensState stepState snapState mergeG doneG) ->
      Sink ByW8Empty stepBatch mergeBy doneBy Nothing allCols
      where
        stepBatch !st bf
          | maskNone (bfActive bf) = Right st
          | otherwise = case evalWord8 keyExpr bf of
              Left err   -> Left err
              Right tags -> unsafeDupablePerformIO $ do
                (!seen, !ms) <- case st of
                  ByW8Live s m -> pure (s, m)
                  ByW8Empty    -> do
                    s <- VPM.replicate 4 (0 :: Word64)
                    m <- mkState
                    ensState m 256
                    pure (s, m)
                  ByW8Merged _ -> error "byWord8: stepBatch called after merge"
                let !(Mask n ws) = bfActive bf
                    !nw = VP.length ws
                gidsM <- VPM.unsafeNew n
                let fillW !wIdx
                      | wIdx >= nw = pure ()
                      | otherwise  =
                          let !base = wIdx `shiftL` 6
                              !w0   = VP.unsafeIndex ws wIdx
                          in if w0 == 0
                               then fillW (wIdx + 1)
                               else if w0 == maxBound
                                 then
                                   let fillD !bit
                                         | bit >= 64 = fillW (wIdx + 1)
                                         | otherwise = do
                                             let !idx = base + bit
                                                 !g   = fromIntegral (VP.unsafeIndex tags idx) :: Int
                                                 !sw  = g `shiftR` 6
                                                 !sb  = g .&. 63
                                             VPM.unsafeWrite gidsM idx g
                                             !oldS <- VPM.unsafeRead seen sw
                                             VPM.unsafeWrite seen sw (oldS .|. (1 `shiftL` sb))
                                             fillD (bit + 1)
                                   in fillD 0
                                 else
                                   let fillB !w
                                         | w == 0    = fillW (wIdx + 1)
                                         | otherwise = do
                                             let !bit = countTrailingZeros w
                                                 !idx = base + bit
                                                 !g   = fromIntegral (VP.unsafeIndex tags idx) :: Int
                                                 !sw  = g `shiftR` 6
                                                 !sb  = g .&. 63
                                             VPM.unsafeWrite gidsM idx g
                                             !oldS <- VPM.unsafeRead seen sw
                                             VPM.unsafeWrite seen sw (oldS .|. (1 `shiftL` sb))
                                             fillB (w .&. (w - 1))
                                   in fillB w0
                fillW 0
                gidsVec <- VP.unsafeFreeze gidsM
                let !bfM = case bfMemo bf of
                             Just _  -> bf
                             Nothing -> attachBatchMemo bf
                eRes <- stepState ms bfM 256 gidsVec
                pure $ case eRes of
                  Left err -> Left err
                  Right () -> Right (ByW8Live seen ms)

        snapLiveToMap seen ms = unsafeDupablePerformIO $ do
          vs <- snapState ms 256
          s0 <- VPM.unsafeRead seen 0
          s1 <- VPM.unsafeRead seen 1
          s2 <- VPM.unsafeRead seen 2
          s3 <- VPM.unsafeRead seen 3
          let extractW !baseG !w0 !acc = go w0 acc
                where
                  go 0 !a = a
                  go !w !a =
                    let !bit = countTrailingZeros w
                        !g   = baseG + bit
                    in go (w .&. (w - 1)) ((fromIntegral g :: Word8, V.unsafeIndex vs g) : a)
              !pairs = reverse (extractW 192 s3 (extractW 128 s2 (extractW 64 s1 (extractW 0 s0 []))))
          pure (M.fromAscList pairs)

        mergeBy ByW8Empty b = b
        mergeBy a ByW8Empty = a
        mergeBy (ByW8Merged mA) (ByW8Merged mB) = ByW8Merged (M.unionWith mergeG mA mB)
        mergeBy (ByW8Merged mA) (ByW8Live sB mB) = ByW8Merged (M.unionWith mergeG mA (snapLiveToMap sB mB))
        mergeBy (ByW8Live sA mA) (ByW8Merged mB) = ByW8Merged (M.unionWith mergeG (snapLiveToMap sA mA) mB)
        mergeBy (ByW8Live sA mA) (ByW8Live sB mB) =
          ByW8Merged (M.unionWith mergeG (snapLiveToMap sA mA) (snapLiveToMap sB mB))

        doneBy ByW8Empty        = M.empty
        doneBy (ByW8Merged m)   = M.map doneG m
        doneBy (ByW8Live s m)   = M.map doneG (snapLiveToMap s m)

    Nothing ->
      Sink M.empty stepFallback (M.unionWith mergeS) (M.map doneS) Nothing allCols
      where
        stepFallback !accMap bf
          | maskNone (bfActive bf) = Right accMap
          | otherwise = case evalWord8 keyExpr bf of
              Left err   -> Left err
              Right tags ->
                let !(Mask n ws) = bfActive bf
                    !nw = VP.length ws
                    (!seenList, !gMasks) = runST $ do
                      mSeen <- VPM.replicate 256 (0 :: Int)
                      mIds  <- VPM.unsafeNew n
                      let goW !wIdx
                            | wIdx >= nw = pure ()
                            | otherwise  =
                                let !base = wIdx `shiftL` 6
                                    !w0   = VP.unsafeIndex ws wIdx
                                    goB !w
                                      | w == 0    = goW (wIdx + 1)
                                      | otherwise = do
                                          let !bit = countTrailingZeros w
                                              !idx = base + bit
                                              !g   = fromIntegral (VP.unsafeIndex tags idx) :: Int
                                          VPM.unsafeWrite mIds idx g
                                          VPM.unsafeWrite mSeen g 1
                                          goB (w .&. (w - 1))
                                in goB w0
                      goW 0
                      gVec <- VP.unsafeFreeze mIds
                      let !ms = splitGroupMasks (bfActive bf) 256 gVec
                      present <- V.generateM 256 (VPM.unsafeRead mSeen)
                      let ks = [i | i <- [0 .. 255], V.unsafeIndex present i /= 0]
                      pure (ks, ms)
                    go !m [] = Right m
                    go !m (g : rest) = do
                      let !k   = fromIntegral g :: Word8
                          !gm  = V.unsafeIndex gMasks g
                          !cur = M.findWithDefault a0 k m
                      !cur' <- stepS cur (bf { bfActive = gm })
                      go (M.insert k cur' m) rest
                in go accMap seenList

-- Built-in persistent vectorized GroupAgg kernels

data GrowPrim a = GrowPrim !(IORef (VPM.IOVector a)) !a

newGrowPrim :: VP.Prim a => a -> IO (GrowPrim a)
newGrowPrim def = do
  mv <- VPM.replicate 64 def
  ref <- newIORef mv
  pure (GrowPrim ref def)

{-# INLINE ensureGrowPrim #-}
ensureGrowPrim :: VP.Prim a => GrowPrim a -> Int -> IO ()
ensureGrowPrim (GrowPrim ref def) !needed = do
  mv <- readIORef ref
  let !cap = VPM.length mv
  if needed <= cap
    then pure ()
    else do
      let growCap !c | c >= needed = c
                     | otherwise   = growCap (c * 2)
          !newCap = growCap (max 64 cap)
      mv' <- VPM.unsafeNew newCap
      VPM.unsafeCopy (VPM.unsafeSlice 0 cap mv') mv
      VPM.set (VPM.unsafeSlice cap (newCap - cap) mv') def
      writeIORef ref mv'

data GrowBoxed a = GrowBoxed !(IORef (VM.IOVector a)) a

newGrowBoxed :: a -> IO (GrowBoxed a)
newGrowBoxed def = do
  mv <- VM.replicate 64 def
  ref <- newIORef mv
  pure (GrowBoxed ref def)

{-# INLINE ensureGrowBoxed #-}
ensureGrowBoxed :: GrowBoxed a -> Int -> IO ()
ensureGrowBoxed (GrowBoxed ref def) !needed = do
  mv <- readIORef ref
  let !cap = VM.length mv
  if needed <= cap
    then pure ()
    else do
      let growCap !c | c >= needed = c
                     | otherwise   = growCap (c * 2)
          !newCap = growCap (max 64 cap)
      mv' <- VM.unsafeNew newCap
      VM.unsafeCopy (VM.unsafeSlice 0 cap mv') mv
      VM.set (VM.unsafeSlice cap (newCap - cap) mv') def
      writeIORef ref mv'

gCount :: GroupAgg s Int
gCount = GroupAgg
  (newGrowPrim (0 :: Int))
  ensureGrowPrim
  (\(GrowPrim ref _) bf _ gids -> do
     mv <- readIORef ref
     let !(Mask _ ws) = bfActive bf
         !nw = VP.length ws
         goW !wIdx
           | wIdx >= nw = pure (Right ())
           | otherwise  =
               let !base = wIdx `shiftL` 6
                   !w0   = VP.unsafeIndex ws wIdx
                   goB !w
                     | w == 0    = goW (wIdx + 1)
                     | otherwise = do
                         let !bit = countTrailingZeros w
                             !gid = VP.unsafeIndex gids (base + bit)
                         !cur <- VPM.unsafeRead mv gid
                         VPM.unsafeWrite mv gid (cur + 1)
                         goB (w .&. (w - 1))
               in goB w0
     goW 0)
  (\(GrowPrim ref _) k -> do
     mv <- readIORef ref
     V.generateM k (VPM.unsafeRead mv))
  (+) id

gCountWhere :: MaskExpr s -> GroupAgg s Int
gCountWhere me = GroupAgg
  (newGrowPrim (0 :: Int))
  ensureGrowPrim
  (\(GrowPrim ref _) bf _ gids -> case evalMask me bf of
     Left err -> pure (Left err)
     Right (Mask _ ws) -> do
       mv <- readIORef ref
       let !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = pure (Right ())
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex ws wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise = do
                           let !bit = countTrailingZeros w
                               !gid = VP.unsafeIndex gids (base + bit)
                           !cur <- VPM.unsafeRead mv gid
                           VPM.unsafeWrite mv gid (cur + 1)
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0)
  (\(GrowPrim ref _) k -> do
     mv <- readIORef ref
     V.generateM k (VPM.unsafeRead mv))
  (+) id

gSum :: Expr s Double -> GroupAgg s Double
gSum expr = GroupAgg
  (newGrowPrim (0.0 :: Double))
  ensureGrowPrim
  (\(GrowPrim ref _) bf _ gids -> case evalDouble expr bf of
     Left err -> pure (Left err)
     Right vals -> do
       mv <- readIORef ref
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = pure (Right ())
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex ws wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise = do
                           let !bit = countTrailingZeros w
                               !idx = base + bit
                               !gid = VP.unsafeIndex gids idx
                           !cur <- VPM.unsafeRead mv gid
                           VPM.unsafeWrite mv gid (cur + VP.unsafeIndex vals idx)
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0)
  (\(GrowPrim ref _) k -> do
     mv <- readIORef ref
     V.generateM k (VPM.unsafeRead mv))
  (+) id

gSumInt64 :: Expr s Int64 -> GroupAgg s Int64
gSumInt64 expr = GroupAgg
  (newGrowPrim (0 :: Int64))
  ensureGrowPrim
  (\(GrowPrim ref _) bf _ gids -> case evalInt64 expr bf of
     Left err -> pure (Left err)
     Right vals -> do
       mv <- readIORef ref
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = pure (Right ())
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex ws wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise = do
                           let !bit = countTrailingZeros w
                               !idx = base + bit
                               !gid = VP.unsafeIndex gids idx
                           !cur <- VPM.unsafeRead mv gid
                           VPM.unsafeWrite mv gid (cur + VP.unsafeIndex vals idx)
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0)
  (\(GrowPrim ref _) k -> do
     mv <- readIORef ref
     V.generateM k (VPM.unsafeRead mv))
  (+) id

gVariance :: Expr s Double -> GroupAgg s (Maybe Double)
gVariance expr = GroupAgg
  ((,,) <$> newGrowPrim (0 :: Int) <*> newGrowPrim (0.0 :: Double) <*> newGrowPrim (0.0 :: Double))
  (\(gN, gMu, gM2) k -> ensureGrowPrim gN k >> ensureGrowPrim gMu k >> ensureGrowPrim gM2 k)
  (\(GrowPrim rN _, GrowPrim rMu _, GrowPrim rM2 _) bf _ gids -> case evalDouble expr bf of
     Left err -> pure (Left err)
     Right vals -> do
       mN  <- readIORef rN
       mMu <- readIORef rMu
       mM2 <- readIORef rM2
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = pure (Right ())
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex ws wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise = do
                           let !bit = countTrailingZeros w
                               !idx = base + bit
                               !gid = VP.unsafeIndex gids idx
                               !x   = VP.unsafeIndex vals idx
                           !n0  <- VPM.unsafeRead mN gid
                           !mu0 <- VPM.unsafeRead mMu gid
                           !m20 <- VPM.unsafeRead mM2 gid
                           let !n1  = n0 + 1
                               !d1  = x - mu0
                               !mu1 = mu0 + d1 / fromIntegral n1
                               !d2  = x - mu1
                               !m21 = m20 + d1 * d2
                           VPM.unsafeWrite mN  gid n1
                           VPM.unsafeWrite mMu gid mu1
                           VPM.unsafeWrite mM2 gid m21
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0)
  (\(GrowPrim rN _, GrowPrim rMu _, GrowPrim rM2 _) k -> do
     mN  <- readIORef rN
     mMu <- readIORef rMu
     mM2 <- readIORef rM2
     V.generateM k (\i -> (,,) <$> VPM.unsafeRead mN i <*> VPM.unsafeRead mMu i <*> VPM.unsafeRead mM2 i))
  mergeWelford
  (\(n, _, m2) -> if n < 2 then Nothing else Just (m2 / fromIntegral (n - 1)))

gVwap :: Expr s Double -> Expr s Int64 -> GroupAgg s (Maybe Double)
gVwap pxExpr qtyExpr = GroupAgg
  ((,) <$> newGrowPrim (0.0 :: Double) <*> newGrowPrim (0 :: Int64))
  (\(gNum, gDen) k -> ensureGrowPrim gNum k >> ensureGrowPrim gDen k)
  (\(GrowPrim rNum _, GrowPrim rDen _) bf _ gids ->
     case (evalDouble pxExpr bf, evalInt64 qtyExpr bf) of
       (Left err, _) -> pure (Left err)
       (_, Left err) -> pure (Left err)
       (Right pxs, Right qtys) -> do
         mNum <- readIORef rNum
         mDen <- readIORef rDen
         let !(Mask _ ws) = bfActive bf
             !nw = VP.length ws
             goW !wIdx
               | wIdx >= nw = pure (Right ())
               | otherwise  =
                   let !base = wIdx `shiftL` 6
                       !w0   = VP.unsafeIndex ws wIdx
                       goB !w
                         | w == 0    = goW (wIdx + 1)
                         | otherwise = do
                             let !bit = countTrailingZeros w
                                 !idx = base + bit
                                 !gid = VP.unsafeIndex gids idx
                                 !p   = VP.unsafeIndex pxs idx
                                 !q   = VP.unsafeIndex qtys idx
                             !cn <- VPM.unsafeRead mNum gid
                             !cd <- VPM.unsafeRead mDen gid
                             VPM.unsafeWrite mNum gid (cn + p * fromIntegral q)
                             VPM.unsafeWrite mDen gid (cd + q)
                             goB (w .&. (w - 1))
                   in goB w0
         goW 0)
  (\(GrowPrim rNum _, GrowPrim rDen _) k -> do
     mNum <- readIORef rNum
     mDen <- readIORef rDen
     V.generateM k (\i -> (,) <$> VPM.unsafeRead mNum i <*> VPM.unsafeRead mDen i))
  (\(!n1, !d1) (!n2, !d2) -> (n1 + n2, d1 + d2))
  (\(num, den) -> if den == 0 then Nothing else Just (num / fromIntegral den))

gMin :: Expr s Double -> GroupAgg s (Maybe Double)
gMin expr = GroupAgg
  ((,) <$> newGrowPrim (0 :: Word8) <*> newGrowPrim (0.0 :: Double))
  (\(gHas, gVal) k -> ensureGrowPrim gHas k >> ensureGrowPrim gVal k)
  (\(GrowPrim rHas _, GrowPrim rVal _) bf _ gids -> case evalDouble expr bf of
     Left err -> pure (Left err)
     Right vals -> do
       mHas <- readIORef rHas
       mVal <- readIORef rVal
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = pure (Right ())
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex ws wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise = do
                           let !bit = countTrailingZeros w
                               !idx = base + bit
                               !gid = VP.unsafeIndex gids idx
                               !x   = VP.unsafeIndex vals idx
                           !h <- VPM.unsafeRead mHas gid
                           if h == 0
                             then VPM.unsafeWrite mHas gid 1 >> VPM.unsafeWrite mVal gid x
                             else do
                               !cur <- VPM.unsafeRead mVal gid
                               if x < cur then VPM.unsafeWrite mVal gid x else pure ()
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0)
  (\(GrowPrim rHas _, GrowPrim rVal _) k -> do
     mHas <- readIORef rHas
     mVal <- readIORef rVal
     V.generateM k $ \i -> do
       !h <- VPM.unsafeRead mHas i
       if h == 0 then pure Nothing else Just <$> VPM.unsafeRead mVal i)
  (\a b -> case (a, b) of (Nothing, y) -> y; (x, Nothing) -> x; (Just x, Just y) -> Just (min x y))
  id

gMax :: Expr s Double -> GroupAgg s (Maybe Double)
gMax expr = GroupAgg
  ((,) <$> newGrowPrim (0 :: Word8) <*> newGrowPrim (0.0 :: Double))
  (\(gHas, gVal) k -> ensureGrowPrim gHas k >> ensureGrowPrim gVal k)
  (\(GrowPrim rHas _, GrowPrim rVal _) bf _ gids -> case evalDouble expr bf of
     Left err -> pure (Left err)
     Right vals -> do
       mHas <- readIORef rHas
       mVal <- readIORef rVal
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = pure (Right ())
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex ws wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise = do
                           let !bit = countTrailingZeros w
                               !idx = base + bit
                               !gid = VP.unsafeIndex gids idx
                               !x   = VP.unsafeIndex vals idx
                           !h <- VPM.unsafeRead mHas gid
                           if h == 0
                             then VPM.unsafeWrite mHas gid 1 >> VPM.unsafeWrite mVal gid x
                             else do
                               !cur <- VPM.unsafeRead mVal gid
                               if x > cur then VPM.unsafeWrite mVal gid x else pure ()
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0)
  (\(GrowPrim rHas _, GrowPrim rVal _) k -> do
     mHas <- readIORef rHas
     mVal <- readIORef rVal
     V.generateM k $ \i -> do
       !h <- VPM.unsafeRead mHas i
       if h == 0 then pure Nothing else Just <$> VPM.unsafeRead mVal i)
  (\a b -> case (a, b) of (Nothing, y) -> y; (x, Nothing) -> x; (Just x, Just y) -> Just (max x y))
  id

gTopK :: Int -> Expr s Double -> GroupAgg s [Double]
gTopK topN expr = GroupAgg
  (newGrowBoxed ([] :: [Double]))
  ensureGrowBoxed
  (\(GrowBoxed ref _) bf _ gids ->
     if topN <= 0
       then pure (Right ())
       else case evalDouble expr bf of
         Left err -> pure (Left err)
         Right vals -> do
           mv <- readIORef ref
           let !(Mask _ ws) = bfActive bf
               !nw = VP.length ws
               goW !wIdx
                 | wIdx >= nw = pure (Right ())
                 | otherwise  =
                     let !base = wIdx `shiftL` 6
                         !w0   = VP.unsafeIndex ws wIdx
                         goB !w
                           | w == 0    = goW (wIdx + 1)
                           | otherwise = do
                               let !bit = countTrailingZeros w
                                   !idx = base + bit
                                   !gid = VP.unsafeIndex gids idx
                                   !x   = VP.unsafeIndex vals idx
                               cur <- VM.unsafeRead mv gid
                               VM.unsafeWrite mv gid (insertTopK topN x cur)
                               goB (w .&. (w - 1))
                     in goB w0
           goW 0)
  (\(GrowBoxed ref _) k -> do
     mv <- readIORef ref
     V.generateM k (VM.unsafeRead mv))
  (mergeTopK topN)
  id

gFirstDouble :: Expr s Double -> GroupAgg s (Maybe Double)
gFirstDouble expr = GroupAgg
  ((,) <$> newGrowPrim (0 :: Word8) <*> newGrowPrim (0.0 :: Double))
  (\(gHas, gVal) k -> ensureGrowPrim gHas k >> ensureGrowPrim gVal k)
  (\(GrowPrim rHas _, GrowPrim rVal _) bf _ gids -> case evalDouble expr bf of
     Left err -> pure (Left err)
     Right vals -> do
       mHas <- readIORef rHas
       mVal <- readIORef rVal
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = pure (Right ())
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex ws wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise = do
                           let !bit = countTrailingZeros w
                               !idx = base + bit
                               !gid = VP.unsafeIndex gids idx
                           !h <- VPM.unsafeRead mHas gid
                           if h == 0
                             then VPM.unsafeWrite mHas gid 1 >> VPM.unsafeWrite mVal gid (VP.unsafeIndex vals idx)
                             else pure ()
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0)
  (\(GrowPrim rHas _, GrowPrim rVal _) k -> do
     mHas <- readIORef rHas
     mVal <- readIORef rVal
     V.generateM k $ \i -> do
       !h <- VPM.unsafeRead mHas i
       if h == 0 then pure Nothing else Just <$> VPM.unsafeRead mVal i)
  (\a b -> case a of Just _ -> a; Nothing -> b)
  id

gFirstInt64 :: Expr s Int64 -> GroupAgg s (Maybe Int64)
gFirstInt64 expr = GroupAgg
  ((,) <$> newGrowPrim (0 :: Word8) <*> newGrowPrim (0 :: Int64))
  (\(gHas, gVal) k -> ensureGrowPrim gHas k >> ensureGrowPrim gVal k)
  (\(GrowPrim rHas _, GrowPrim rVal _) bf _ gids -> case evalInt64 expr bf of
     Left err -> pure (Left err)
     Right vals -> do
       mHas <- readIORef rHas
       mVal <- readIORef rVal
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = pure (Right ())
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex ws wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise = do
                           let !bit = countTrailingZeros w
                               !idx = base + bit
                               !gid = VP.unsafeIndex gids idx
                           !h <- VPM.unsafeRead mHas gid
                           if h == 0
                             then VPM.unsafeWrite mHas gid 1 >> VPM.unsafeWrite mVal gid (VP.unsafeIndex vals idx)
                             else pure ()
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0)
  (\(GrowPrim rHas _, GrowPrim rVal _) k -> do
     mHas <- readIORef rHas
     mVal <- readIORef rVal
     V.generateM k $ \i -> do
       !h <- VPM.unsafeRead mHas i
       if h == 0 then pure Nothing else Just <$> VPM.unsafeRead mVal i)
  (\a b -> case a of Just _ -> a; Nothing -> b)
  id

gFirstText :: Expr s T.Text -> GroupAgg s (Maybe T.Text)
gFirstText expr = GroupAgg
  (newGrowBoxed (Nothing :: Maybe T.Text))
  ensureGrowBoxed
  (\(GrowBoxed ref _) bf _ gids -> case evalText expr bf of
     Left err -> pure (Left err)
     Right vals -> do
       mv <- readIORef ref
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = pure (Right ())
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex ws wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise = do
                           let !bit = countTrailingZeros w
                               !idx = base + bit
                               !gid = VP.unsafeIndex gids idx
                           cur <- VM.unsafeRead mv gid
                           case cur of
                             Just _  -> goB (w .&. (w - 1))
                             Nothing -> do
                               VM.unsafeWrite mv gid (Just (V.unsafeIndex vals idx))
                               goB (w .&. (w - 1))
                 in goB w0
       goW 0)
  (\(GrowBoxed ref _) k -> do
     mv <- readIORef ref
     V.generateM k (VM.unsafeRead mv))
  (\a b -> case a of Just _ -> a; Nothing -> b)
  id

gVectorPrim :: VP.Prim a => (BatchFrame -> Either QueryError (VP.Vector a)) -> GroupAgg s (VP.Vector a)
gVectorPrim evalFn = GroupAgg
  (newGrowBoxed ([] :: [VP.Vector a]))
  ensureGrowBoxed
  (\(GrowBoxed ref _) bf numG gids -> case evalFn bf of
     Left err -> pure (Left err)
     Right vals -> do
       mv <- readIORef ref
       let chunks = runST $ do
             mCnt <- VPM.replicate numG (0 :: Int)
             let !(Mask _ ws) = bfActive bf
                 !nw = VP.length ws
                 countW !wIdx
                   | wIdx >= nw = pure ()
                   | otherwise  =
                       let !base = wIdx `shiftL` 6
                           !w0   = VP.unsafeIndex ws wIdx
                           countB !w
                             | w == 0    = countW (wIdx + 1)
                             | otherwise = do
                                 let !bit = countTrailingZeros w
                                     !gid = VP.unsafeIndex gids (base + bit)
                                 !c <- VPM.unsafeRead mCnt gid
                                 VPM.unsafeWrite mCnt gid (c + 1)
                                 countB (w .&. (w - 1))
                       in countB w0
             countW 0
             mBufs <- V.generateM numG (\g -> VPM.unsafeNew =<< VPM.unsafeRead mCnt g)
             mPos  <- VPM.replicate numG (0 :: Int)
             let fillW !wIdx
                   | wIdx >= nw = V.generateM numG $ \g -> do
                       !c <- VPM.unsafeRead mCnt g
                       if c == 0
                         then pure Nothing
                         else Just <$> VP.unsafeFreeze (V.unsafeIndex mBufs g)
                   | otherwise  =
                       let !base = wIdx `shiftL` 6
                           !w0   = VP.unsafeIndex ws wIdx
                           fillB !w
                             | w == 0    = fillW (wIdx + 1)
                             | otherwise = do
                                 let !bit = countTrailingZeros w
                                     !idx = base + bit
                                     !gid = VP.unsafeIndex gids idx
                                 !p <- VPM.unsafeRead mPos gid
                                 VPM.unsafeWrite (V.unsafeIndex mBufs gid) p (VP.unsafeIndex vals idx)
                                 VPM.unsafeWrite mPos gid (p + 1)
                                 fillB (w .&. (w - 1))
                       in fillB w0
             fillW 0
           appendAll !g
             | g >= numG = pure (Right ())
             | otherwise = case V.unsafeIndex chunks g of
                 Nothing -> appendAll (g + 1)
                 Just v  -> do
                   cur <- VM.unsafeRead mv g
                   VM.unsafeWrite mv g (v : cur)
                   appendAll (g + 1)
       appendAll 0)
  (\(GrowBoxed ref _) k -> do
     mv <- readIORef ref
     V.generateM k (VM.unsafeRead mv))
  (\a b -> b ++ a)
  (VP.concat . reverse)

gVectorDouble :: Expr s Double -> GroupAgg s (VP.Vector Double)
gVectorDouble expr = gVectorPrim (evalDouble expr)

gVectorInt64 :: Expr s Int64 -> GroupAgg s (VP.Vector Int64)
gVectorInt64 expr = gVectorPrim (evalInt64 expr)

gVectorText :: Expr s T.Text -> GroupAgg s (V.Vector T.Text)
gVectorText expr = GroupAgg
  (newGrowBoxed ([] :: [V.Vector T.Text]))
  ensureGrowBoxed
  (\(GrowBoxed ref _) bf numG gids -> case evalText expr bf of
     Left err -> pure (Left err)
     Right vals -> do
       mv <- readIORef ref
       let chunks = runST $ do
             mCnt <- VPM.replicate numG (0 :: Int)
             let !(Mask _ ws) = bfActive bf
                 !nw = VP.length ws
                 countW !wIdx
                   | wIdx >= nw = pure ()
                   | otherwise  =
                       let !base = wIdx `shiftL` 6
                           !w0   = VP.unsafeIndex ws wIdx
                           countB !w
                             | w == 0    = countW (wIdx + 1)
                             | otherwise = do
                                 let !bit = countTrailingZeros w
                                     !gid = VP.unsafeIndex gids (base + bit)
                                 !c <- VPM.unsafeRead mCnt gid
                                 VPM.unsafeWrite mCnt gid (c + 1)
                                 countB (w .&. (w - 1))
                       in countB w0
             countW 0
             mBufs <- V.generateM numG (\g -> VM.unsafeNew =<< VPM.unsafeRead mCnt g)
             mPos  <- VPM.replicate numG (0 :: Int)
             let fillW !wIdx
                   | wIdx >= nw = V.generateM numG $ \g -> do
                       !c <- VPM.unsafeRead mCnt g
                       if c == 0
                         then pure Nothing
                         else Just <$> V.unsafeFreeze (V.unsafeIndex mBufs g)
                   | otherwise  =
                       let !base = wIdx `shiftL` 6
                           !w0   = VP.unsafeIndex ws wIdx
                           fillB !w
                             | w == 0    = fillW (wIdx + 1)
                             | otherwise = do
                                 let !bit = countTrailingZeros w
                                     !idx = base + bit
                                     !gid = VP.unsafeIndex gids idx
                                 !p <- VPM.unsafeRead mPos gid
                                 VM.unsafeWrite (V.unsafeIndex mBufs gid) p (V.unsafeIndex vals idx)
                                 VPM.unsafeWrite mPos gid (p + 1)
                                 fillB (w .&. (w - 1))
                       in fillB w0
             fillW 0
           appendAll !g
             | g >= numG = pure (Right ())
             | otherwise = case V.unsafeIndex chunks g of
                 Nothing -> appendAll (g + 1)
                 Just v  -> do
                   cur <- VM.unsafeRead mv g
                   VM.unsafeWrite mv g (v : cur)
                   appendAll (g + 1)
       appendAll 0)
  (\(GrowBoxed ref _) k -> do
     mv <- readIORef ref
     V.generateM k (VM.unsafeRead mv))
  (\a b -> b ++ a)
  (V.concat . reverse)

--------------------------------------------------------------------------------
-- 12. Streaming CSV & NDJSON Emitters (bare #labels, `as`, `.=`, Handle IO)
--------------------------------------------------------------------------------

-- | An output column binding for 'toCsv', 'toNdjson', 'writeCsvHandle', and
-- 'writeNdjsonHandle'. Supports:
--
-- * Bare schema-checked labels: @toCsv [#hallway, #interior_ft, #temp_c]@
-- * Inline renaming: @#hallway \`as\` "corridor"@
-- * Computed expressions: @"delta_ft" .= (#interior_ft - #exterior_ft)@
data OutCol (s :: [Type])
  = OutDouble    !T.Text !(Expr s Double)
  | OutInt64     !T.Text !(Expr s Int64)
  | OutText      !T.Text !(Expr s T.Text)
  | OutBool      !T.Text !(Expr s Bool)
  | OutOptDouble !T.Text !(Expr s (Maybe Double))
  | OutOptInt64  !T.Text !(Expr s (Maybe Int64))
  | OutOptText   !T.Text !(Expr s (Maybe T.Text))

class EmitCol a where
  mkOutCol :: T.Text -> Expr s a -> OutCol s

instance EmitCol Double         where mkOutCol = OutDouble
instance EmitCol Int64          where mkOutCol = OutInt64
instance EmitCol T.Text         where mkOutCol = OutText
instance EmitCol Bool           where mkOutCol = OutBool
instance EmitCol (Maybe Double) where mkOutCol = OutOptDouble
instance EmitCol (Maybe Int64)  where mkOutCol = OutOptInt64
instance EmitCol (Maybe T.Text) where mkOutCol = OutOptText

-- | Bare schema-checked labels directly inside @toCsv [#symbol, #price]@!
instance (KnownSymbol name, ResolveCol name s a, ColExprType a, EmitCol a)
      => IsLabel name (OutCol s) where
  {-# INLINE fromLabel #-}
  fromLabel =
    let !n = T.pack (symbolVal (Proxy @name))
    in mkOutCol n (namedColExpr n :: Expr s a)

-- | Rename an output column: @#symbol \`as\` "sym"@.
as :: OutCol s -> T.Text -> OutCol s
as (OutDouble    _ e) n = OutDouble    n e
as (OutInt64     _ e) n = OutInt64     n e
as (OutText      _ e) n = OutText      n e
as (OutBool      _ e) n = OutBool      n e
as (OutOptDouble _ e) n = OutOptDouble n e
as (OutOptInt64  _ e) n = OutOptInt64  n e
as (OutOptText   _ e) n = OutOptText   n e

-- | Bind a named output column from any typed expression.
infix 4 .=
{-# INLINE (.=) #-}
(.=) :: EmitCol a => T.Text -> Expr s a -> OutCol s
(.=) = mkOutCol

outColName :: OutCol s -> T.Text
outColName (OutDouble    n _) = n
outColName (OutInt64     n _) = n
outColName (OutText      n _) = n
outColName (OutBool      n _) = n
outColName (OutOptDouble n _) = n
outColName (OutOptInt64  n _) = n
outColName (OutOptText   n _) = n

outColCols :: OutCol s -> [T.Text]
outColCols (OutDouble    _ e) = exprCols e
outColCols (OutInt64     _ e) = exprCols e
outColCols (OutText      _ e) = exprCols e
outColCols (OutBool      _ e) = exprCols e
outColCols (OutOptDouble _ e) = exprCols e
outColCols (OutOptInt64  _ e) = exprCols e
outColCols (OutOptText   _ e) = exprCols e

-- | Emit active rows as RFC 4180 CSV using @talos-csv@'s encoder.
toCsv :: [OutCol s] -> Sink s BS.ByteString
toCsv cols =
  let !hdrRow = foldMap (CEnc.fieldE . outColName) cols
      !hdrB   = CEnc.encodeRowWith COpts.defaultCsvOptions hdrRow
  in Sink mempty
       (\acc bf ->
          if maskNone (bfActive bf)
            then Right acc
            else do
              !chunk <- renderCsvBatch cols bf
              Right (acc <> chunk))
       (<>)
       (\body -> LBS.toStrict (BB.toLazyByteString (hdrB <> body)))
       Nothing (NeedCols (concatMap outColCols cols))

-- | Stream active rows as RFC 4180 CSV directly to a 'Handle' in bounded memory.
-- Returns the total number of rows written.
writeCsvHandle :: MonadIO m => Handle -> [OutCol s] -> SinkM m s Int
writeCsvHandle h cols =
  let !hdrRow = foldMap (CEnc.fieldE . outColName) cols
      !hdrB   = CEnc.encodeRowWith COpts.defaultCsvOptions hdrRow
  in SinkM (False, 0 :: Int)
       (\(!hdrWritten, !nRows) bf -> do
          !hdrW' <- if hdrWritten
                      then pure True
                      else liftIO (BB.hPutBuilder h hdrB) >> pure True
          if maskNone (bfActive bf)
            then pure (Right (hdrW', nRows))
            else case renderCsvBatch cols bf of
              Left err -> pure (Left err)
              Right chunk -> do
                liftIO (BB.hPutBuilder h chunk)
                pure (Right (hdrW', nRows + maskCount (bfActive bf))))
       (\(!hdrWritten, !nRows) -> do
          if hdrWritten then pure () else liftIO (BB.hPutBuilder h hdrB)
          pure nRows)

-- | Optic-setter CSV emitter: streams every non-dropped column, passing
-- untouched CSV columns through as raw bytes without parsing or re-escaping,
-- and encoding only columns modified by '%~', '.~', or '≔'.
emitCsvAll :: Sink s BS.ByteString
emitCsvAll = Sink (Nothing :: Maybe BB.Builder, mempty :: BB.Builder)
  (\(mHdr, acc) bf ->
     let !hdrs = batchHeaders bf
         !hdr' = case mHdr of
                   Just h  -> Just h
                   Nothing -> Just (CEnc.encodeRowWith COpts.defaultCsvOptions (foldMap CEnc.fieldE hdrs))
     in if maskNone (bfActive bf)
          then Right (hdr', acc)
          else
            let !(Mask _ ws) = bfActive bf
                !nw = VP.length ws
                !colSpecs = map (resolveEditedCol bf) hdrs
                goW !wIdx !b
                  | wIdx >= nw = b
                  | otherwise  =
                      let !base = wIdx `shiftL` 6
                          !w0   = VP.unsafeIndex ws wIdx
                          goB !w !bb
                            | w == 0    = goW (wIdx + 1) bb
                            | otherwise =
                                let !bit = countTrailingZeros w
                                    !idx = base + bit
                                    !line = renderEditedLine (bfSource bf) idx colSpecs
                                in goB (w .&. (w - 1)) (bb <> line)
                      in goB w0 b
            in Right (hdr', goW 0 acc))
  (\(h1, b1) (h2, b2) -> (case h1 of Just _ -> h1; Nothing -> h2, b1 <> b2))
  (\(mHdr, body) -> LBS.toStrict (BB.toLazyByteString (maybe mempty id mHdr <> body)))
  Nothing NeedAllCols

-- | Emit active rows as NDJSON (supports CSV-to-NDJSON and NDJSON-to-NDJSON).
toNdjson :: [OutCol s] -> Sink s BS.ByteString
toNdjson cols = Sink mempty
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         !chunk <- renderNdjsonBatch cols bf
         Right (acc <> chunk))
  (<>)
  (LBS.toStrict . BB.toLazyByteString)
  Nothing (NeedCols (concatMap outColCols cols))

-- | Stream active rows as NDJSON directly to a 'Handle' in bounded memory.
-- Returns the total number of rows written.
writeNdjsonHandle :: MonadIO m => Handle -> [OutCol s] -> SinkM m s Int
writeNdjsonHandle h cols =
  SinkM (0 :: Int)
    (\ !nRows bf ->
       if maskNone (bfActive bf)
         then pure (Right nRows)
         else case renderNdjsonBatch cols bf of
           Left err -> pure (Left err)
           Right chunk -> do
             liftIO (BB.hPutBuilder h chunk)
             pure (Right (nRows + maskCount (bfActive bf))))
    pure

renderCsvBatch :: [OutCol s] -> BatchFrame -> Either QueryError BB.Builder
renderCsvBatch cols bf = do
  evald <- mapM (evalOutCol bf) cols
  let !(Mask _ ws) = bfActive bf
      !nw = VP.length ws
      goW !wIdx !b
        | wIdx >= nw = b
        | otherwise  =
            let !base = wIdx `shiftL` 6
                !w0   = VP.unsafeIndex ws wIdx
                goB !w !bb
                  | w == 0    = goW (wIdx + 1) bb
                  | otherwise =
                      let !bit = countTrailingZeros w
                          !idx = base + bit
                          !row = foldMap (encodeCellAt idx) evald
                      in goB (w .&. (w - 1)) (bb <> CEnc.encodeRowWith COpts.defaultCsvOptions row)
            in goB w0 b
  Right (goW 0 mempty)

renderNdjsonBatch :: [OutCol s] -> BatchFrame -> Either QueryError BB.Builder
renderNdjsonBatch cols bf = do
  evald <- mapM (evalOutCol bf) cols
  let !(Mask _ ws) = bfActive bf
      !nw = VP.length ws
      goW !wIdx !b
        | wIdx >= nw = b
        | otherwise  =
            let !base = wIdx `shiftL` 6
                !w0   = VP.unsafeIndex ws wIdx
                goB !w !bb
                  | w == 0    = goW (wIdx + 1) bb
                  | otherwise =
                      let !bit = countTrailingZeros w
                          !idx = base + bit
                          !obj = encodeJsonLine idx evald
                      in goB (w .&. (w - 1)) (bb <> obj)
            in goB w0 b
  Right (goW 0 mempty)

data EditedColSpec
  = RawCsvPass !Int
  | DerivedCol !ColData

resolveEditedCol :: BatchFrame -> T.Text -> EditedColSpec
resolveEditedCol bf name = case HM.lookup name (bfDerived bf) of
  Just cd -> DerivedCol cd
  Nothing -> case bfSource bf of
    CsvBatchSource _ _ _ hm _ -> case COD.lookupHeader hm name of
      Just ci -> RawCsvPass ci
      Nothing -> DerivedCol (ColText (V.replicate (bfLen bf) T.empty))
    MemBatchSource _ cols -> case HM.lookup name cols of
      Just cd -> DerivedCol cd
      Nothing -> DerivedCol (ColText (V.replicate (bfLen bf) T.empty))
    CsvProjSource{} -> DerivedCol (ColText (V.replicate (bfLen bf) T.empty))
    NdjsonBatchSource{} -> DerivedCol (ColText (V.replicate (bfLen bf) T.empty))

renderEditedLine :: BatchSource -> Int -> [EditedColSpec] -> BB.Builder
renderEditedLine src idx specs = go True specs <> BB.byteString "\r\n"
  where
    go _ [] = mempty
    go isFirst (sp:rest) =
      let !sep = if isFirst then mempty else BB.char7 ','
          !cell = case sp of
            RawCsvPass ci -> BB.byteString (csvRowRawCell src idx ci)
            DerivedCol cd -> renderColDataCell idx cd
      in sep <> cell <> go False rest

renderColDataCell :: Int -> ColData -> BB.Builder
renderColDataCell idx cd = case cd of
  ColDouble v      -> CEnc.encodeField COpts.defaultCsvOptions (VP.unsafeIndex v idx)
  ColInt64 v       -> CEnc.encodeField COpts.defaultCsvOptions (VP.unsafeIndex v idx)
  ColWord8 v       -> BB.word8Dec (VP.unsafeIndex v idx)
  ColWord32 v      -> BB.word32Dec (VP.unsafeIndex v idx)
  ColText v        -> CEnc.encodeField COpts.defaultCsvOptions (V.unsafeIndex v idx)
  ColBool m        -> CEnc.encodeField COpts.defaultCsvOptions (maskTest m idx)
  ColOptDouble v m -> if maskTest m idx then CEnc.encodeField COpts.defaultCsvOptions (VP.unsafeIndex v idx) else mempty
  ColOptInt64  v m -> if maskTest m idx then CEnc.encodeField COpts.defaultCsvOptions (VP.unsafeIndex v idx) else mempty
  ColOptText v     -> maybe mempty (CEnc.encodeField COpts.defaultCsvOptions) (V.unsafeIndex v idx)

data EvaldOutCol
  = EvaldD    !T.Text !(VP.Vector Double)
  | EvaldI    !T.Text !(VP.Vector Int64)
  | EvaldT    !T.Text !(V.Vector T.Text)
  | EvaldB    !T.Text !Mask
  | EvaldOptD !T.Text !(VP.Vector Double) !Mask
  | EvaldOptI !T.Text !(VP.Vector Int64)  !Mask
  | EvaldOptT !T.Text !(V.Vector (Maybe T.Text))

evalOutCol :: BatchFrame -> OutCol s -> Either QueryError EvaldOutCol
evalOutCol bf (OutDouble    n e) = EvaldD n <$> evalDouble e bf
evalOutCol bf (OutInt64     n e) = EvaldI n <$> evalInt64  e bf
evalOutCol bf (OutText      n e) = EvaldT n <$> evalText   e bf
evalOutCol bf (OutBool      n e) = EvaldB n <$> evalMask e bf
evalOutCol bf (OutOptDouble n e) = uncurry (EvaldOptD n) <$> evalOptDouble e bf
evalOutCol bf (OutOptInt64  n e) = uncurry (EvaldOptI n) <$> evalOptInt64  e bf
evalOutCol bf (OutOptText   n e) = EvaldOptT n <$> evalOptText e bf

encodeCellAt :: Int -> EvaldOutCol -> CEnc.Row
encodeCellAt i (EvaldD _ v)      = CEnc.fieldE (VP.unsafeIndex v i)
encodeCellAt i (EvaldI _ v)      = CEnc.fieldE (VP.unsafeIndex v i)
encodeCellAt i (EvaldT _ v)      = CEnc.fieldE (V.unsafeIndex v i)
encodeCellAt i (EvaldB _ m)      = CEnc.fieldE (maskTest m i)
encodeCellAt i (EvaldOptD _ v m) = CEnc.fieldE (if maskTest m i then Just (VP.unsafeIndex v i) else Nothing)
encodeCellAt i (EvaldOptI _ v m) = CEnc.fieldE (if maskTest m i then Just (VP.unsafeIndex v i) else Nothing)
encodeCellAt i (EvaldOptT _ v)   = CEnc.fieldE (V.unsafeIndex v i)

encodeJsonLine :: Int -> [EvaldOutCol] -> BB.Builder
encodeJsonLine i cols =
  JEnc.toBuilder (JEnc.object (foldMap toField cols)) <> BB.char7 '\n'
  where
    toField (EvaldD k v)      = k JEnc..= VP.unsafeIndex v i
    toField (EvaldI k v)      = k JEnc..= VP.unsafeIndex v i
    toField (EvaldT k v)      = k JEnc..= V.unsafeIndex v i
    toField (EvaldB k m)      = k JEnc..= maskTest m i
    toField (EvaldOptD k v m) = k JEnc..= (if maskTest m i then Just (VP.unsafeIndex v i) else Nothing)
    toField (EvaldOptI k v m) = k JEnc..= (if maskTest m i then Just (VP.unsafeIndex v i) else Nothing)
    toField (EvaldOptT k v)   = k JEnc..= V.unsafeIndex v i

--------------------------------------------------------------------------------
-- 14. Batch Execution Drivers (Pure & Monadic)
--------------------------------------------------------------------------------

-- | Execute a pure 'Query' over a list of 'BatchFrame's, honoring early
-- termination from 'taking'.
runBatches :: Query s r -> [BatchFrame] -> Either QueryError r
runBatches (Query (Stage _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) batches =
  go st0 acc0 batches
  where
    go !_ !acc [] = Right (doneSink acc)
    go !st !acc (bf:rest) = do
      (st', bf', flow) <- stepStage st bf
      !acc' <- if maskNone (bfActive bf')
                 then Right acc
                 else stepSink acc (attachBatchMemo bf')
      case flow of
        Continue -> go st' acc' rest
        Stop     -> Right (doneSink acc')

-- | Execute a monadic 'QueryM' over a list of 'BatchFrame's.
runBatchesM :: Monad m => QueryM m s r -> [BatchFrame] -> m (Either QueryError r)
runBatchesM (QueryM (StageM st0 stepStage) (SinkM acc0 stepSink doneSink)) batches =
  go st0 acc0 batches
  where
    go !_ !acc [] = Right <$> doneSink acc
    go !st !acc (bf:rest) = do
      rSt <- stepStage st bf
      case rSt of
        Left err -> pure (Left err)
        Right (st', bf', flow) -> do
          rAcc <- if maskNone (bfActive bf')
                    then pure (Right acc)
                    else stepSink acc bf'
          case rAcc of
            Left err   -> pure (Left err)
            Right acc' ->
              case flow of
                Continue -> go st' acc' rest
                Stop     -> Right <$> doneSink acc'
