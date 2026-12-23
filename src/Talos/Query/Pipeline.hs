{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE FunctionalDependencies #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Diagrammatic left-to-right query pipelines — t'Stage', t'Sink', t'Query',
-- t'StageM', t'SinkM', t'QueryM', 'QueryPlan' — with schema evolution ('≔',
-- 'omit', 'enrich' \/ '⋈', 'attach' \/ '⟕'), subobject restriction ('↓' \/
-- 'on', 'split', 'branch'), unified flat\/grouped sinks ('by', 'byHash',
-- 'byWord8'), optic setters ('%~', '.~'), and streaming CSV\/NDJSON emitters.
module Talos.Query.Pipeline
  ( -- * Diagrammatic composition ('Pipe', '≫', '|>')
    Pipe(..)
  , (≫)
  , (|>)
  , Stage
  , Sink
  , pureSink
  , Query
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
    -- * Batch-level effectful layer: t'StageM', t'SinkM', t'QueryM'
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
    -- * Schema-typed O(1) hash joins ('enrich' / '⋈', 'attach' / '⟕', t'Pick')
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
  , firstWord8
  , firstWord32
  , firstText
  , vectorDouble
  , vectorInt64
  , vectorWord8
  , vectorWord32
  , vectorText
  , compressDouble
  , compressInt64
  , compressText
    -- * Grouped aggregation ('by', 'byHash', 'countBy', 'byWord8', 'countByWord8', t'GroupAgg')
  , by
  , byHash
  , countBy
  , byWord8
  , countByWord8
  , GroupAgg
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

import Control.DeepSeq (NFData)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Control.Monad.ST (RealWorld, ST, runST, stToIO)
import Data.Bits (countTrailingZeros, shiftL, (.&.), (.|.))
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
import Data.Word (Word8, Word32, Word64)
import GHC.Exts (isTrue#, reallyUnsafePtrEquality#)
import GHC.Generics (Generic)
import GHC.IO (unsafeDupablePerformIO)
import GHC.OverloadedLabels (IsLabel(..))
import GHC.TypeLits (KnownSymbol, symbolVal)
import System.IO (Handle)
import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(..), ColData(..), attachBatchMemo, batchHeaders
  , csvRowRawCell, evalBoolMask, evalInt64CmpMaskCaching, evalInt64MaskCaching
  , readColDouble, readColInt64, readColOptDouble, readColOptInt64
  , readColOptText, readColText, readColWord8, readColWord32, setActiveMask
  , zoomBatchFrame
  )
import Talos.Query.Config
  ( ColProjection(..), Parallelism(..), StageMeta(..), StepFlow(..) )
import Talos.Query.Error (QueryError(..))
import Talos.Query.Expr
  ( ColExprType(..), Expr(..), MaskExpr, directColName, evalDouble, evalInt64
  , evalMask, evalOptDouble, evalOptInt64, evalOptText, evalText, evalWord8
  , evalWord32, exprCols, jsonExprPath, runBoolOnBoxed, runSingleBatchBoolScan
  , runSingleBatchBoxedScan, runSingleBatchDoubleScan, runSingleBatchPrimScan
  , runSingleBatchSegBoolScan, runSingleBatchSegBoxedScan
  , runSingleBatchSegPrimScan
  )
import Talos.Query.FastCsv (ProjChunk(..))
import Talos.Query.HashAgg
  ( RawKeyDict, assignCsvGroupIds, assignDict8GroupIds, assignDict32GroupIds
  , assignTextGroupIds, dictKeysShort, dictSize, newRawKeyDict
  )
import Talos.Query.Internal.Pipeline
  ( GroupAgg(..), GroupIds(..), Query(..), QueryM(..), Sink(..), SinkM(..)
  , Stage(..), StageM(..), composeStage, composeStageM, idStage
  )
import Talos.Query.Join
  ( RefTable(..), applyInnerJoin, applyLeftJoin )
import Talos.Query.Mask
  ( Mask(..), maskAnd, maskAndNot, maskCompressBoxed, maskCompressPrim
  , maskCount, maskDotDoubleInt64, maskFalse, maskMaxDouble, maskMinDouble
  , maskNone, maskOr, maskSelectBoxed, maskSelectPrim, maskSumDouble
  , maskSumInt64, maskTest, maskWelfordDouble, neg, wordCountFor
  )
import Talos.Query.Scan (StatefulScan(..), changed)
import Talos.Query.Schema
  ( type (:::), AnySchema, AppendSchema, DropSchema, ExtendSchema, Json, JoinSchema
  , Label(..), LeftJoinSchema, MaybeWrapSchema, ResolveCol, labelText
  )

-- $setup
-- >>> :set -XDataKinds -XOverloadedLabels -XOverloadedStrings -XTypeApplications -XTypeOperators
-- >>> import qualified Data.ByteString as BS
-- >>> import Data.Int (Int64)
-- >>> import Data.Text (Text)
-- >>> import Data.Word (Word8)
-- >>> import qualified Data.Vector.Primitive as VP
-- >>> import Talos.Query.Batch (ColData(..), memBatch)
-- >>> import Talos.Query.Config (ColProjection(..), Parallelism(..))
-- >>> import Talos.Query.Exec.Csv (runCsv)
-- >>> import Talos.Query.Exec.Ndjson (runNdjson)
-- >>> import Talos.Query.Expr
-- >>> import Talos.Query.Join (indexCsv)
-- >>> import Talos.Query.Mask (Boolean(..), maskCount)
-- >>> import Talos.Query.Pipeline
-- >>> import Talos.Query.Scan (diff, rollingMean)
-- >>> import Talos.Query.Schema (type (:::), Json)
-- >>> type Trade = '["symbol" ::: Text, "exchange" ::: Text, "price" ::: Double, "qty" ::: Int64]
-- >>> let tradesCsv = "symbol,exchange,price,qty\nAAPL,IEX,180.0,100\nAAPL,NASDAQ,190.0,300\nNVDA,IEX,120.0,200\n" :: BS.ByteString

--------------------------------------------------------------------------------
-- 1. Core Indexed Types: Stage s s', Unified Sink s r, Query s r
--------------------------------------------------------------------------------

-- | Smart constructor for building a custom pure t'Sink' without accessing
-- internal mutable t'GroupAgg' state.
--
-- Sinks built with 'pureSink' work top-level, in parallel
-- ('Talos.Query.Source.csvPar'), and inside 'by' \/ 'byHash' \/ 'byWord8'
-- (via per-group bitmask slicing).
--
-- __Preconditions:__
--
-- * @merge@ is associative with identity @a0@ (for deterministic results under
--   parallel execution).
{-# INLINE pureSink #-}
pureSink
  :: acc                                          -- ^ @a0@ — initial accumulator
  -> (acc -> BatchFrame -> Either QueryError acc) -- ^ @step@ — ingest one active batch
  -> (acc -> acc -> acc)                          -- ^ @merge@ — associative merge across workers
  -> (acc -> r)                                   -- ^ @done@ — finalize accumulator
  -> ColProjection                                -- ^ @cols@ — required input columns
  -> Sink s r
pureSink a0 step merge done cols =
  Sink a0 (\acc bf -> if maskNone (bfActive bf) then Right acc else step acc bf) merge done Nothing cols

-- | Extract the static execution metadata of a t'Stage'.
{-# INLINE stageMeta #-}
stageMeta :: Stage s s' -> StageMeta
stageMeta (Stage meta _ _) = meta

-- | Extract the static column projection of a t'Sink'.
{-# INLINE sinkCols #-}
sinkCols :: Sink s r -> ColProjection
sinkCols (Sink _ _ _ _ _ cols) = cols

-- | Return 'True' when @sk@ carries a dense-array t'GroupAgg' kernel for
-- 'by', 'byHash', and 'byWord8'.
{-# INLINE sinkHasGroupAgg #-}
sinkHasGroupAgg
  :: Sink s r -- ^ @sk@ — pipeline sink
  -> Bool
sinkHasGroupAgg (Sink _ _ _ _ (Just _) _) = True
sinkHasGroupAgg (Sink _ _ _ _ Nothing  _) = False

-- | Static column-projection requirement of @q@.
--
-- >>> queryNeededCols (from @Trade ≫ keep (#exchange .== "IEX") ≫ sumOf #price)
-- NeedCols ["exchange","price"]
{-# INLINE queryNeededCols #-}
queryNeededCols
  :: Query s r -- ^ @q@ — query
  -> ColProjection
queryNeededCols (Query (Stage meta _ _) (Sink _ _ _ _ _ skc)) = smCols meta <> skc

-- | Static parallelism capability of @q@.
--
-- >>> queryParallelism (from @Trade ≫ #dp ≔ #price ⨟ diff ⨟ rollingMean 3 ≫ mean #dp)
-- ParallelLookbehind 3
{-# INLINE queryParallelism #-}
queryParallelism
  :: Query s r -- ^ @q@ — query
  -> Parallelism
queryParallelism (Query (Stage meta _ _) _) = smParallel meta

-- | Start a compile-time schema-checked pipeline:
--
-- >>> runCsv (from @Trade ≫ keep (#exchange .== "IEX") ≫ count) tradesCsv
-- Right 2
{-# INLINE from #-}
from :: forall s. Stage s s
from = idStage

-- | Start a gradual\/untyped exploratory pipeline where column labels resolve
-- dynamically at runtime.
--
-- >>> runCsv (fromAny ≫ keep (text #exchange .== "IEX") ≫ count) tradesCsv
-- Right 2
{-# INLINE fromAny #-}
fromAny :: Stage AnySchema AnySchema
fromAny = idStage

-- | Restrict a t'GroupAgg' to rows matching a 'MaskExpr'.
onGroupAgg :: MaskExpr s -> GroupAgg s r -> GroupAgg s r
onGroupAgg me (GroupAgg mk ens step snap merge done) =
  GroupAgg mk ens
    (\ms bf k gids -> case evalMask me bf of
       Left err -> pure (Left err)
       Right m
         | maskNone m -> pure (Right ())
         | otherwise  -> step ms (attachBatchMemo (setActiveMask m bf)) k gids)
    snap merge done

-- | Product pairing: run two independent sinks in one streaming pass.
-- Works both top-level and inside @by #col (count &&& vwap #price #qty)@.
--
-- >>> runCsv (from @Trade ≫ (count &&& vwap #price #qty)) tradesCsv
-- Right (3,Just 165.0)
infixr 3 &&&
{-# INLINE (&&&) #-}
(&&&) :: Sink s a -> Sink s b -> Sink s (a, b)
s1 &&& s2 = (,) <$> s1 <*> s2

-- | Lift a t'Sink' directly into a t'Query' with the identity stage.
{-# INLINE sinkQuery #-}
sinkQuery :: Sink s r -> Query s r
sinkQuery = Query idStage

--------------------------------------------------------------------------------
-- 2. Plan-Time Configuration ('QueryPlan') & Batch-Effectful Layer (t'StageM'/t'SinkM')
--------------------------------------------------------------------------------

-- | Plan-time configuration reader: build a pure t'Query' from runtime
-- configuration (thresholds, reference tables, key sets) before streaming begins.
type QueryPlan env s r = env -> Query s r

-- | Construct a 'QueryPlan' that reads a runtime environment @env@ before streaming.
{-# INLINE askPlan #-}
askPlan :: (env -> Query s r) -> QueryPlan env s r
askPlan = id

-- | Instantiate a 'QueryPlan' with a concrete environment @env@ into an executable t'Query'.
--
-- >>> let plan = askPlan (\minQty -> from @Trade ≫ keep (#qty .>= lit minQty) ≫ count)
-- >>> runCsv (runPlan (200 :: Int64) plan) tradesCsv
-- Right 2
{-# INLINE runPlan #-}
runPlan
  :: env                -- ^ @env@ — runtime configuration environment
  -> QueryPlan env s r  -- ^ @qp@ — parameterized query plan
  -> Query s r
runPlan env qp = qp env

-- | Lift a pure t'Stage' into a batch-effectful t'StageM'.
{-# INLINE liftStage #-}
liftStage :: Applicative m => Stage s s' -> StageM m s s'
liftStage (Stage _ st0 step) = StageM st0 (\st bf -> pure (step st bf))

-- | Lift a pure t'Sink' into a batch-effectful t'SinkM'.
{-# INLINE liftSink #-}
liftSink :: Applicative m => Sink s r -> SinkM m s r
liftSink (Sink a0 step _ done _ _) = SinkM a0 (\a bf -> pure (step a bf)) (pure . done)

-- | Lift a pure t'Query' into a batch-effectful t'QueryM'.
{-# INLINE liftQuery #-}
liftQuery :: Applicative m => Query s r -> QueryM m s r
liftQuery (Query st sk) = QueryM (liftStage st) (liftSink sk)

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

-- | Left-to-right diagrammatic composition (Unicode). Left-associative so
-- schemas propagate top-to-bottom \/ left-to-right.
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
        Right ((), setActiveMask (maskAnd (bfActive bf) m) (bf { bfDerived = der' }), Continue)
      MPredInt64 (EColInt64 name) p -> do
        (m, mv) <- evalInt64MaskCaching name p bf
        let !der' = case mv of
                      Just v  -> HM.insert name (ColInt64 v) (bfDerived bf)
                      Nothing -> bfDerived bf
        Right ((), setActiveMask (maskAnd (bfActive bf) m) (bf { bfDerived = der' }), Continue)
      _ -> do
        m <- evalMask me bf
        Right ((), setActiveMask (maskAnd (bfActive bf) m) bf, Continue)

-- | Keep only rows where the column, nested JSON path (e.g. @#footnote .: #author@),
-- or computed 'T.Text' expression is non-null \/ non-empty.
--
-- For non-nullable computed numeric or boolean expressions, preserves all active rows.
nonNull :: Expr s a -> Stage s s
nonNull e
  | Just n  <- directColName e = keep (MNonEmpty n)
  | Just ps <- jsonExprPath e  = keep (MNonEmptyPath ps)
  | otherwise = case e of
      ELitText _     -> keep (MPredText e (not . T.null))
      EMapT _ _      -> keep (MPredText e (not . T.null))
      ECoalesceT _ _ -> keep (MPredText e (not . T.null))
      _              -> idStage

-- | Keep only the first \(\max(0, k)\) active rows across batches and signal
-- 'Stop' once the limit is reached.
--
-- >>> runCsv (from @Trade ≫ taking 2 ≫ vectorText #symbol) tradesCsv
-- Right ["AAPL","AAPL"]
taking
  :: Int -- ^ @k@ — maximum number of active rows to retain (clamped to \(\ge 0\))
  -> Stage s s
taking k0 = Stage (StageMeta SequentialOnly mempty) (max 0 k0) $ \remK bf ->
  if remK <= 0
    then Right (0, setActiveMask (maskFalse (bfLen bf)) bf, Stop)
    else
      let !act = bfActive bf
          !cnt = maskCount act
      in if cnt <= remK
           then let !rem' = remK - cnt
                in Right (rem', bf, if rem' > 0 then Continue else Stop)
           else let !m' = takeFirstKMask remK act
                in Right (0, setActiveMask m' bf, Stop)

-- | Drop the first \(\max(0, k)\) active rows across batches.
--
-- >>> runCsv (from @Trade ≫ dropping 1 ≫ vectorText #symbol) tradesCsv
-- Right ["AAPL","NVDA"]
dropping
  :: Int -- ^ @k@ — number of leading active rows to skip (clamped to \(\ge 0\))
  -> Stage s s
dropping k0 = Stage (StageMeta SequentialOnly mempty) (max 0 k0) $ \remDrop bf ->
  if remDrop <= 0
    then Right (0, bf, Continue)
    else
      let !act = bfActive bf
          !cnt = maskCount act
      in if cnt <= remDrop
           then Right (remDrop - cnt, setActiveMask (maskFalse (bfLen bf)) bf, Continue)
           else let !dropM = takeFirstKMask remDrop act
                    !keepM = maskAndNot act dropM
                in Right (0, setActiveMask keepM bf, Continue)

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

-- | Column types that can be bound into a schema via @#col ≔ expr@ \/ @with #col expr@.
-- Pure expressions, bitmasks (@Expr s Bool@), and fused Mealy scans share 'Expr',
-- so column and scan types are inferred directly from @expr@.
class BindColVal a where
  bindExprStage :: T.Text -> Expr s a -> Stage s s'

-- | Infix schema-evolving column\/mask\/scan assignment (Unicode @≔@).
-- Binds tighter than '≫' so chained assignments do not require parentheses.
--
-- >>> runCsv (from @Trade ≫ #notional ≔ #price * dbl #qty ≫ sumOf #notional) tradesCsv
-- Right 99000.0
infix 2 ≔
{-# INLINE (≔) #-}
(≔)
  :: (KnownSymbol name, BindColVal a)
  => Label name -- ^ @lbl@ — target column label
  -> Expr s a   -- ^ @expr@ — column, mask, or Mealy-scan expression
  -> Stage s (ExtendSchema name a s)
lbl ≔ expr = bindExprStage (labelText lbl) expr

-- | ASCII alias for '≔': @#notional =. #price * dbl #qty@.
infix 2 =.
{-# INLINE (=.) #-}
(=.)
  :: (KnownSymbol name, BindColVal a)
  => Label name -- ^ @lbl@ — target column label
  -> Expr s a   -- ^ @expr@ — column, mask, or Mealy-scan expression
  -> Stage s (ExtendSchema name a s)
(=.) = (≔)

-- | Named alias for '≔': @with #notional (#price * dbl #qty)@.
{-# INLINE with #-}
with
  :: (KnownSymbol name, BindColVal a)
  => Label name -- ^ @lbl@ — target column label
  -> Expr s a   -- ^ @expr@ — column, mask, or Mealy-scan expression
  -> Stage s (ExtendSchema name a s)
with = (≔)

-- | Materialize a 'MaskExpr' into the schema as a @Bool@ column.
--
-- >>> runCsv (from @Trade ≫ mask #iex (#exchange .== "IEX") ≫ countWhere #iex) tradesCsv
-- Right 2
{-# INLINE mask #-}
mask
  :: KnownSymbol name
  => Label name -- ^ @lbl@ — target boolean column label
  -> MaskExpr s -- ^ @me@ — bitmask expression
  -> Stage s (ExtendSchema name Bool s)
mask lbl me = bindExprStage (labelText lbl) me

scanParOf :: Maybe Int -> Parallelism
scanParOf Nothing  = SequentialOnly
scanParOf (Just 0) = ParallelSafe
scanParOf (Just k) = ParallelLookbehind k

{-# INLINE insertDerivedCol #-}
insertDerivedCol :: T.Text -> ColData -> BatchFrame -> BatchFrame
insertDerivedCol name cd bf = bf
  { bfDerived = HM.insert name cd (bfDerived bf)
  , bfDropped = HM.delete name (bfDropped bf)
  , bfMemo    = Nothing
  }

instance BindColVal Double where
  bindExprStage name expr =
    let !req = NeedCols (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan lb s0 step bk) ->
        Stage (StageMeta (scanParOf lb) req) s0 $ \st bf -> do
          (st', v) <- runSingleBatchDoubleScan tag src st step bk bf
          Right (st', insertDerivedCol name (ColDouble v) bf, Continue)
      EScanSeg tag me src (StatefulScan _ s0 step _) ->
        Stage (StageMeta SequentialOnly req) s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', v) <- runSingleBatchSegPrimScan tag bMask src st step bf 0.0
          Right (st', insertDerivedCol name (ColDouble v) bf, Continue)
      EScanRst tag kExpr src (StatefulScan _ s0 stepS _) ->
        case changed of
          StatefulScan _ c0 stepC _ ->
            Stage (StageMeta SequentialOnly req) (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', v) <- runSingleBatchSegPrimScan tag bMask src stS stepS bf 0.0
              Right ((stC', stS'), insertDerivedCol name (ColDouble v) bf, Continue)
      _ ->
        Stage (StageMeta ParallelSafe req) () $ \() bf -> do
          v <- evalDouble expr bf
          Right ((), insertDerivedCol name (ColDouble v) bf, Continue)

instance BindColVal Int64 where
  bindExprStage name expr =
    let !req = NeedCols (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan lb s0 step _) ->
        Stage (StageMeta (scanParOf lb) req) s0 $ \st bf -> do
          (st', v) <- runSingleBatchPrimScan tag src st step bf 0
          Right (st', insertDerivedCol name (ColInt64 v) bf, Continue)
      EScanSeg tag me src (StatefulScan _ s0 step _) ->
        Stage (StageMeta SequentialOnly req) s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', v) <- runSingleBatchSegPrimScan tag bMask src st step bf 0
          Right (st', insertDerivedCol name (ColInt64 v) bf, Continue)
      EScanRst tag kExpr src (StatefulScan _ s0 stepS _) ->
        case changed of
          StatefulScan _ c0 stepC _ ->
            Stage (StageMeta SequentialOnly req) (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', v) <- runSingleBatchSegPrimScan tag bMask src stS stepS bf 0
              Right ((stC', stS'), insertDerivedCol name (ColInt64 v) bf, Continue)
      _ ->
        Stage (StageMeta ParallelSafe req) () $ \() bf -> do
          v <- evalInt64 expr bf
          Right ((), insertDerivedCol name (ColInt64 v) bf, Continue)

instance BindColVal T.Text where
  bindExprStage name expr =
    let !req = NeedCols (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan lb s0 step _) ->
        Stage (StageMeta (scanParOf lb) req) s0 $ \st bf -> do
          (st', v) <- runSingleBatchBoxedScan tag src st step bf T.empty
          Right (st', insertDerivedCol name (ColText v) bf, Continue)
      EScanSeg tag me src (StatefulScan _ s0 step _) ->
        Stage (StageMeta SequentialOnly req) s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', v) <- runSingleBatchSegBoxedScan tag bMask src st step bf T.empty
          Right (st', insertDerivedCol name (ColText v) bf, Continue)
      EScanRst tag kExpr src (StatefulScan _ s0 stepS _) ->
        case changed of
          StatefulScan _ c0 stepC _ ->
            Stage (StageMeta SequentialOnly req) (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', v) <- runSingleBatchSegBoxedScan tag bMask src stS stepS bf T.empty
              Right ((stC', stS'), insertDerivedCol name (ColText v) bf, Continue)
      _ ->
        Stage (StageMeta ParallelSafe req) () $ \() bf -> do
          v <- evalText expr bf
          Right ((), insertDerivedCol name (ColText v) bf, Continue)

instance BindColVal Word8 where
  bindExprStage name expr =
    let !req = NeedCols (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan lb s0 step _) ->
        Stage (StageMeta (scanParOf lb) req) s0 $ \st bf -> do
          (st', v) <- runSingleBatchPrimScan tag src st step bf 0
          Right (st', insertDerivedCol name (ColWord8 v) bf, Continue)
      EScanSeg tag me src (StatefulScan _ s0 step _) ->
        Stage (StageMeta SequentialOnly req) s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', v) <- runSingleBatchSegPrimScan tag bMask src st step bf 0
          Right (st', insertDerivedCol name (ColWord8 v) bf, Continue)
      EScanRst tag kExpr src (StatefulScan _ s0 stepS _) ->
        case changed of
          StatefulScan _ c0 stepC _ ->
            Stage (StageMeta SequentialOnly req) (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', v) <- runSingleBatchSegPrimScan tag bMask src stS stepS bf 0
              Right ((stC', stS'), insertDerivedCol name (ColWord8 v) bf, Continue)
      _ ->
        Stage (StageMeta ParallelSafe req) () $ \() bf -> do
          v <- evalWord8 expr bf
          Right ((), insertDerivedCol name (ColWord8 v) bf, Continue)

instance BindColVal Word32 where
  bindExprStage name expr =
    let !req = NeedCols (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan lb s0 step _) ->
        Stage (StageMeta (scanParOf lb) req) s0 $ \st bf -> do
          (st', v) <- runSingleBatchPrimScan tag src st step bf 0
          Right (st', insertDerivedCol name (ColWord32 v) bf, Continue)
      EScanSeg tag me src (StatefulScan _ s0 step _) ->
        Stage (StageMeta SequentialOnly req) s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', v) <- runSingleBatchSegPrimScan tag bMask src st step bf 0
          Right (st', insertDerivedCol name (ColWord32 v) bf, Continue)
      EScanRst tag kExpr src (StatefulScan _ s0 stepS _) ->
        case changed of
          StatefulScan _ c0 stepC _ ->
            Stage (StageMeta SequentialOnly req) (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', v) <- runSingleBatchSegPrimScan tag bMask src stS stepS bf 0
              Right ((stC', stS'), insertDerivedCol name (ColWord32 v) bf, Continue)
      _ ->
        Stage (StageMeta ParallelSafe req) () $ \() bf -> do
          v <- evalWord32 expr bf
          Right ((), insertDerivedCol name (ColWord32 v) bf, Continue)

instance BindColVal Bool where
  bindExprStage name expr =
    let !req = NeedCols (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan lb s0 step _) ->
        Stage (StageMeta (scanParOf lb) req) s0 $ \st bf -> do
          (st', m) <- runSingleBatchBoolScan tag src st step bf
          Right (st', insertDerivedCol name (ColBool m) bf, Continue)
      EScanSeg tag me src (StatefulScan _ s0 step _) ->
        Stage (StageMeta SequentialOnly req) s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', m) <- runSingleBatchSegBoolScan tag bMask src st step bf
          Right (st', insertDerivedCol name (ColBool m) bf, Continue)
      EScanRst tag kExpr src (StatefulScan _ s0 stepS _) ->
        case changed of
          StatefulScan _ c0 stepC _ ->
            Stage (StageMeta SequentialOnly req) (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', m) <- runSingleBatchSegBoolScan tag bMask src stS stepS bf
              Right ((stC', stS'), insertDerivedCol name (ColBool m) bf, Continue)
      _ ->
        Stage (StageMeta ParallelSafe req) () $ \() bf -> do
          m <- evalMask expr bf
          Right ((), insertDerivedCol name (ColBool m) bf, Continue)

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

instance SettableCol Word8 where
  overColName = overWord8
  setColName  = setWord8

instance SettableCol Word32 where
  overColName = overWord32
  setColName  = setWord32

-- | Optic over-setter applying @f@ in place to column @lbl@: @#price %~ (* 1.05)@.
infix 2 %~
{-# INLINE (%~) #-}
(%~)
  :: (KnownSymbol name, ResolveCol name s a, SettableCol a)
  => Label name -- ^ @lbl@ — target column label
  -> (a -> a)   -- ^ @f@ — element-wise transform
  -> Stage s s
lbl %~ f = overColName (labelText lbl) f

-- | Optic constant setter overwriting column @lbl@ with @v@: @#currency .~ "EUR"@.
infix 2 .~
{-# INLINE (.~) #-}
(.~)
  :: (KnownSymbol name, ResolveCol name s a, SettableCol a)
  => Label name -- ^ @lbl@ — target column label
  -> a          -- ^ @v@ — replacement constant value
  -> Stage s s
lbl .~ v = setColName (labelText lbl) v

-- | Named alias for '(%~)': @over #price (* 1.05)@.
{-# INLINE over #-}
over
  :: (KnownSymbol name, ResolveCol name s a, SettableCol a)
  => Label name -- ^ @lbl@ — target column label
  -> (a -> a)   -- ^ @f@ — element-wise transform
  -> Stage s s
over = (%~)

-- | Named alias for '(.~)': @set #currency "EUR"@.
{-# INLINE set #-}
set
  :: (KnownSymbol name, ResolveCol name s a, SettableCol a)
  => Label name -- ^ @lbl@ — target column label
  -> a          -- ^ @v@ — replacement constant value
  -> Stage s s
set = (.~)

-- | Schema-shrinking column projection: removes @#col@ both at runtime and from
-- the compile-time schema ('DropSchema').
{-# INLINE omit #-}
omit :: KnownSymbol name => Label name -> Stage s (DropSchema name s)
omit lbl =
  let !name = labelText lbl
  in Stage mempty () $ \() bf ->
       Right ((), bf { bfDropped = HM.insert name () (bfDropped bf)
                     , bfDerived = HM.delete name (bfDerived bf)
                     , bfMemo    = Nothing }, Continue)

-- | Compose a list of schema-preserving optic edits in sequence.
--
-- >>> runCsv (from @Trade ≫ amend [#price %~ (* 2.0), #exchange .~ "DARK"] ≫ firstDouble #price &&& firstText #exchange) tradesCsv
-- Right (Just 360.0,Just "DARK")
{-# INLINE amend #-}
amend :: [Stage s s] -> Stage s s
amend = mconcat

overDouble :: T.Text -> (Double -> Double) -> Stage s s
overDouble name f = Stage (StageMeta ParallelSafe (NeedCols [name])) () $ \() bf -> do
  v <- readColDouble name bf
  Right ((), insertDerivedCol name (ColDouble (VP.map f v)) bf, Continue)

overInt64 :: T.Text -> (Int64 -> Int64) -> Stage s s
overInt64 name f = Stage (StageMeta ParallelSafe (NeedCols [name])) () $ \() bf -> do
  v <- readColInt64 name bf
  Right ((), insertDerivedCol name (ColInt64 (VP.map f v)) bf, Continue)

overText :: T.Text -> (T.Text -> T.Text) -> Stage s s
overText name f = Stage (StageMeta ParallelSafe (NeedCols [name])) () $ \() bf -> do
  v <- readColText name bf
  Right ((), insertDerivedCol name (ColText (V.map f v)) bf, Continue)

setDouble :: T.Text -> Double -> Stage s s
setDouble name c = Stage mempty () $ \() bf ->
  Right ((), insertDerivedCol name (ColDouble (VP.replicate (bfLen bf) c)) bf, Continue)

setInt64 :: T.Text -> Int64 -> Stage s s
setInt64 name c = Stage mempty () $ \() bf ->
  Right ((), insertDerivedCol name (ColInt64 (VP.replicate (bfLen bf) c)) bf, Continue)

setText :: T.Text -> T.Text -> Stage s s
setText name c = Stage mempty () $ \() bf ->
  Right ((), insertDerivedCol name (ColText (V.replicate (bfLen bf) c)) bf, Continue)

overWord8 :: T.Text -> (Word8 -> Word8) -> Stage s s
overWord8 name f = Stage (StageMeta ParallelSafe (NeedCols [name])) () $ \() bf -> do
  v <- readColWord8 name bf
  Right ((), insertDerivedCol name (ColWord8 (VP.map f v)) bf, Continue)

setWord8 :: T.Text -> Word8 -> Stage s s
setWord8 name c = Stage mempty () $ \() bf ->
  Right ((), insertDerivedCol name (ColWord8 (VP.replicate (bfLen bf) c)) bf, Continue)

overWord32 :: T.Text -> (Word32 -> Word32) -> Stage s s
overWord32 name f = Stage (StageMeta ParallelSafe (NeedCols [name])) () $ \() bf -> do
  v <- readColWord32 name bf
  Right ((), insertDerivedCol name (ColWord32 (VP.map f v)) bf, Continue)

setWord32 :: T.Text -> Word32 -> Stage s s
setWord32 name c = Stage mempty () $ \() bf ->
  Right ((), insertDerivedCol name (ColWord32 (VP.replicate (bfLen bf) c)) bf, Continue)

--------------------------------------------------------------------------------
-- 7. Subobject Restriction ('Restrictable', '↓', 'on', 'split', 'branch')
--------------------------------------------------------------------------------

-- | Restrict a consumer or schema-preserving setter to the rows selected by
-- a 'MaskExpr':
--
-- * On a t'Sink': @#iex ↓ (count &&& vwap #price #qty)@ (preserves t'GroupAgg').
-- * On a 'Stage s s': @#iex ↓ (#price %~ (* 1.05))@ modifies only rows where
--   @#iex@ holds, leaving all other active rows unchanged.
-- * On a t'SinkM': @#iex ↓ writeCsvHandle h [...]@.
class Restrictable s t | t -> s where
  on
    :: MaskExpr s -- ^ @me@ — subobject selection bitmask expression
    -> t          -- ^ @target@ — consumer or schema-preserving stage to restrict
    -> t

-- | Unicode subobject restriction operator (alias for 'on'). Binds tighter than '&&&'.
infixr 4 ↓
{-# INLINE (↓) #-}
(↓)
  :: Restrictable s t
  => MaskExpr s -- ^ @me@ — subobject selection bitmask expression
  -> t          -- ^ @target@ — consumer or schema-preserving stage to restrict
  -> t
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
               else step acc (setActiveMask m bf))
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
               | otherwise  -> step acc (setActiveMask m bf))
      done

instance Restrictable s (Stage s s) where
  on me (Stage meta st0 step) =
    Stage (StageMeta ParallelFilter (NeedCols (exprCols me)) <> meta) st0 $ \st bf ->
      let !allAct = bfActive bf
      in if maskNone allAct
           then Right (st, bf, Continue)
           else do
             m <- evalMask me bf
             if maskNone m
               then Right (st, bf, Continue)
               else do
                 let !bfSub = setActiveMask m bf
                 (st', bfSub', flow) <- step st bfSub
                 let !elseMask = maskAndNot allAct m
                     !bfElse   = setActiveMask elseMask bf
                     !newAct   = maskOr (bfActive bfSub') elseMask
                 blended <- blendDerivedMap m bfElse (bfDerived bf) (bfDerived bfSub')
                 Right (st', bf { bfActive = newAct, bfDerived = blended, bfMemo = Nothing }, flow)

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
blendOneCol hitMask bfElse k cdNew
  | maskNone (bfActive bfElse) = Right cdNew
  | otherwise = case cdNew of
      ColDouble vNew -> do
        vOrig <- case readColDouble k bfElse of
                   Right v              -> Right v
                   Left (MissingField _) -> Right (VP.replicate (bfLen bfElse) 0.0)
                   Left err             -> Left err
        Right (ColDouble (maskSelectPrim hitMask vNew vOrig))
      ColInt64 vNew -> do
        vOrig <- case readColInt64 k bfElse of
                   Right v              -> Right v
                   Left (MissingField _) -> Right (VP.replicate (bfLen bfElse) 0)
                   Left err             -> Left err
        Right (ColInt64 (maskSelectPrim hitMask vNew vOrig))
      ColWord8 vNew -> do
        vOrig <- case readColWord8 k bfElse of
                   Right v              -> Right v
                   Left (MissingField _) -> Right (VP.replicate (bfLen bfElse) 0)
                   Left err             -> Left err
        Right (ColWord8 (maskSelectPrim hitMask vNew vOrig))
      ColWord32 vNew -> do
        vOrig <- case readColWord32 k bfElse of
                   Right v              -> Right v
                   Left (MissingField _) -> Right (VP.replicate (bfLen bfElse) 0)
                   Left err             -> Left err
        Right (ColWord32 (maskSelectPrim hitMask vNew vOrig))
      ColText vNew -> do
        vOrig <- case readColText k bfElse of
                   Right v              -> Right v
                   Left (MissingField _) -> Right (V.replicate (bfLen bfElse) T.empty)
                   Left err             -> Left err
        Right (ColText (maskSelectBoxed hitMask vNew vOrig))
      ColDictText codes dict -> do
        let !n    = bfLen bfElse
            !dLen = V.length dict
            !vNew = V.generate n $ \i ->
              let !c = fromIntegral (VP.unsafeIndex codes i) :: Int
              in if c >= 0 && c < dLen then V.unsafeIndex dict c else T.empty
        vOrig <- case readColText k bfElse of
                   Right v              -> Right v
                   Left (MissingField _) -> Right (V.replicate n T.empty)
                   Left err             -> Left err
        Right (ColText (maskSelectBoxed hitMask vNew vOrig))
      ColDictText8 codes dict -> do
        let !n    = bfLen bfElse
            !dLen = V.length dict
            !vNew = V.generate n $ \i ->
              let !c = fromIntegral (VP.unsafeIndex codes i) :: Int
              in if c < dLen then V.unsafeIndex dict c else T.empty
        vOrig <- case readColText k bfElse of
                   Right v              -> Right v
                   Left (MissingField _) -> Right (V.replicate n T.empty)
                   Left err             -> Left err
        Right (ColText (maskSelectBoxed hitMask vNew vOrig))
      ColBool mNew -> do
        mOrig <- case evalBoolMask k bfElse of
                   Right m              -> Right m
                   Left (MissingField _) -> Right (maskFalse (bfLen bfElse))
                   Left err             -> Left err
        Right (ColBool (maskOr (maskAnd hitMask mNew) (maskAndNot mOrig hitMask)))
      ColOptDouble vNew mNew -> do
        (vOrig, mOrig) <- readColOptDouble k bfElse
        Right (ColOptDouble (maskSelectPrim hitMask vNew vOrig) (maskOr (maskAnd hitMask mNew) (maskAndNot mOrig hitMask)))
      ColOptInt64 vNew mNew -> do
        (vOrig, mOrig) <- readColOptInt64 k bfElse
        Right (ColOptInt64 (maskSelectPrim hitMask vNew vOrig) (maskOr (maskAnd hitMask mNew) (maskAndNot mOrig hitMask)))
      ColOptText vNew -> do
        vOrig <- readColOptText k bfElse
        Right (ColOptText (maskSelectBoxed hitMask vNew vOrig))

-- | Run @s@ on both the true and false partitions of @me@ in a single pass.
-- Works both top-level and inside @by #col (split #big (count &&& mean #x))@.
--
-- >>> runCsv (from @Trade ≫ split (#exchange .== "IEX") (count &&& mean #price)) tradesCsv
-- Right ((2,Just 150.0),(1,Just 190.0))
{-# INLINE split #-}
split
  :: MaskExpr s -- ^ @me@ — partitioning bitmask expression
  -> Sink s r   -- ^ @s@ — sink applied to both partitions
  -> Sink s (r, r)
split me s = (me ↓ s) &&& (neg me ↓ s)

-- | Run @s1@ on the true partition and @s2@ on the false partition of @me@ in
-- a single pass.
--
-- >>> runCsv (from @Trade ≫ branch (#exchange .== "IEX") (sumInt64Of #qty) count) tradesCsv
-- Right (300,1)
{-# INLINE branch #-}
branch
  :: MaskExpr s -- ^ @me@ — partitioning bitmask expression
  -> Sink s a   -- ^ @s1@ — sink applied where @me@ holds
  -> Sink s b   -- ^ @s2@ — sink applied where @me@ is 'False'
  -> Sink s (a, b)
branch me s1 s2 = (me ↓ s1) &&& (neg me ↓ s2)

--------------------------------------------------------------------------------
-- 8. Schema-Typed O(1) Hash Joins ('enrich' / '⋈', 'attach' / '⟕', t'Pick')
--------------------------------------------------------------------------------

-- | Schema-typed \(O(1)\) hash inner join: restricts active rows to matches in
-- @rt@ and adds every non-key column of @RefTable key right@ to the schema.
enrich
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key            -- ^ @lbl@ — left-side join key label
  -> RefTable key right   -- ^ @rt@ — indexed reference table
  -> Stage s (JoinSchema key s right)
enrich lbl rt =
  let !kName  = labelText lbl
      !colMap = [(c, c) | c <- rtNames rt]
  in Stage (StageMeta ParallelFilter (NeedCols [kName])) () $ \() bf -> do
       bf' <- applyInnerJoin rt kName colMap bf
       Right ((), bf', Continue)

-- | Relational inner join operator (Unicode bowtie).
--
-- >>> type Ref = '["symbol" ::: Text, "sector" ::: Text]
-- >>> let Right ref = indexCsv @Ref #symbol ("symbol,sector\nAAPL,Tech\n" :: BS.ByteString)
-- >>> runCsv (from @Trade ≫ #symbol ⋈ ref ≫ by #sector count) tradesCsv
-- Right (fromList [("Tech",2)])
infix 2 ⋈
{-# INLINE (⋈) #-}
(⋈)
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key            -- ^ @lbl@ — left-side join key label
  -> RefTable key right   -- ^ @rt@ — indexed reference table
  -> Stage s (JoinSchema key s right)
(⋈) = enrich

-- | Schema-typed \(O(1)\) hash left join: retains all active rows and adds
-- every non-key column of @RefTable key right@ wrapped in 'Maybe'.
attach
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key            -- ^ @lbl@ — left-side join key label
  -> RefTable key right   -- ^ @rt@ — indexed reference table
  -> Stage s (LeftJoinSchema key s right)
attach lbl rt =
  let !kName  = labelText lbl
      !colMap = [(c, c) | c <- rtNames rt]
  in Stage (StageMeta ParallelSafe (NeedCols [kName])) () $ \() bf -> do
       bf' <- applyLeftJoin rt kName colMap bf
       Right ((), bf', Continue)

-- | Relational left outer join operator.
--
-- >>> type Ref = '["symbol" ::: Text, "sector" ::: Text]
-- >>> let Right ref = indexCsv @Ref #symbol ("symbol,sector\nAAPL,Tech\n" :: BS.ByteString)
-- >>> runCsv (from @Trade ≫ #symbol ⟕ ref ≫ #sec ≔ coalesceText "Other" #sector ≫ countBy #sec) tradesCsv
-- Right (fromList [("Other",1),("Tech",2)])
infix 2 ⟕
{-# INLINE (⟕) #-}
(⟕)
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key            -- ^ @lbl@ — left-side join key label
  -> RefTable key right   -- ^ @rt@ — indexed reference table
  -> Stage s (LeftJoinSchema key s right)
(⟕) = attach

-- | Typed column picker for selective\/aliased joins:
-- @enrichWith #symbol insts (pick #sector <+> pickAs #beta #stock_beta)@.
newtype Pick (right :: [Type]) (picked :: [Type]) = Pick [(T.Text, T.Text)]
  deriving stock (Show, Eq, Generic)

instance NFData (Pick right picked)

-- | Pick one column from the right table under its original name.
pick :: (KnownSymbol c, ResolveCol c right a) => Label c -> Pick right '[c ::: a]
pick lbl = let !n = labelText lbl in Pick [(n, n)]

-- | Pick one column from the right table and rename it on attachment.
pickAs
  :: (KnownSymbol c, KnownSymbol dst, ResolveCol c right a)
  => Label c   -- ^ @src@ — right-table source column label
  -> Label dst -- ^ @dst@ — output column label
  -> Pick right '[dst ::: a]
pickAs src dst = Pick [(labelText src, labelText dst)]

infixr 5 <+>
-- | Combine two t'Pick' column selections for 'enrichWith' or 'attachWith'.
(<+>) :: Pick right a -> Pick right b -> Pick right (AppendSchema a b)
Pick xs <+> Pick ys = Pick (xs ++ ys)

-- | Inner join attaching only the columns specified in @pickedCols@.
--
-- >>> type Ref = '["symbol" ::: Text, "sector" ::: Text, "beta" ::: Double]
-- >>> let Right ref = indexCsv @Ref #symbol ("symbol,sector,beta\nAAPL,Tech,1.2\n" :: BS.ByteString)
-- >>> runCsv (from @Trade ≫ enrichWith #symbol ref (pick #sector <+> pickAs #beta #stock_beta) ≫ mean #stock_beta) tradesCsv
-- Right (Just 1.2)
enrichWith
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key          -- ^ @lbl@ — left-side join key label
  -> RefTable key right -- ^ @rt@ — indexed reference table
  -> Pick right picked  -- ^ @pickedCols@ — selected payload columns
  -> Stage s (AppendSchema picked s)
enrichWith lbl rt (Pick colMap) =
  let !kName = labelText lbl
  in Stage (StageMeta ParallelFilter (NeedCols [kName])) () $ \() bf -> do
       bf' <- applyInnerJoin rt kName colMap bf
       Right ((), bf', Continue)

-- | Left join attaching only the columns specified in @pickedCols@ (wrapped in 'Maybe').
attachWith
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key          -- ^ @lbl@ — left-side join key label
  -> RefTable key right -- ^ @rt@ — indexed reference table
  -> Pick right picked  -- ^ @pickedCols@ — selected payload columns
  -> Stage s (AppendSchema (MaybeWrapSchema picked) s)
attachWith lbl rt (Pick colMap) =
  let !kName = labelText lbl
  in Stage (StageMeta ParallelSafe (NeedCols [kName])) () $ \() bf -> do
       bf' <- applyLeftJoin rt kName colMap bf
       Right ((), bf', Continue)

--------------------------------------------------------------------------------
-- 9. Nested JSON Object Lens ('zoom')
--------------------------------------------------------------------------------

-- | Focus @subQuery@ into a nested JSON object column @lbl@ (supported on
-- NDJSON documents and JSON-encoded CSV cells; composes to arbitrary depth).
--
-- >>> type Meta = '["author" ::: Text, "depth" ::: Int64]
-- >>> type Doc = '["meta" ::: Json Meta]
-- >>> let ndj = "{\"meta\":{\"author\":\"Zampano\",\"depth\":4}}\n{\"meta\":{\"author\":\"Truant\",\"depth\":2}}\n" :: BS.ByteString
-- >>> runNdjson (from @Doc ≫ zoom #meta (keep (#depth .>= 3) ≫ countBy #author)) ndj
-- Right (fromList [("Zampano",1)])
zoom
  :: (KnownSymbol name, ResolveCol name s (Json nested))
  => Label name      -- ^ @lbl@ — nested JSON object column label
  -> Query nested r  -- ^ @subQuery@ — query evaluated against the nested object schema
  -> Query s r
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

-- | Fraction of active rows matching a 'MaskExpr':
-- \(\frac{c_{\text{hit}}}{c_{\text{active}}} \in [0, 1]\)
-- (returns \(0.0\) when \(c_{\text{active}} = 0\)).
--
-- >>> runCsv (from @Trade ≫ rate (#price .>= 180.0)) ("symbol,exchange,price,qty\nA,IEX,180.0,1\nB,IEX,100.0,1\n" :: BS.ByteString)
-- Right 0.5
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

-- | Masked sum of @expr@ where @me@ holds.
sumWhere
  :: MaskExpr s    -- ^ @me@ — predicate mask
  -> Expr s Double -- ^ @expr@ — value expression
  -> Sink s Double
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

-- | Arithmetic mean \(\bar{x} = \frac{1}{n} \sum_{i=1}^{n} x_i\) of a
-- @Double@ expression (returns 'Nothing' when \(n = 0\); flat and grouped).
mean :: Expr s Double -> Sink s (Maybe Double)
mean expr = Sink (0.0 :: Double, 0 :: Int)
  (\(!s, !n) bf ->
     if maskNone (bfActive bf)
       then Right (s, n)
       else do
         v <- evalDouble expr bf
         Right (s + maskSumDouble (bfActive bf) v, n + maskCount (bfActive bf)))
  (\(!s1, !n1) (!s2, !n2) -> (s1 + s2, n1 + n2))
  (\(s, n) -> if n == 0 then Nothing else Just (s / fromIntegral n))
  (Just (gMean expr))
  (NeedCols (exprCols expr))

-- | Masked arithmetic mean of @expr@ over active rows where @me@ holds
-- (returns 'Nothing' when no active rows match @me@).
meanWhere
  :: MaskExpr s    -- ^ @me@ — predicate mask
  -> Expr s Double -- ^ @expr@ — value expression
  -> Sink s (Maybe Double)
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

-- | Parallel Chan-Welford sample variance (Bessel-corrected):
-- \(s^2 = \frac{1}{n - 1} \sum_{i=1}^{n} (x_i - \bar{x})^2\) for \(n \ge 2\)
-- (returns 'Nothing' when \(n < 2\); flat and dense t'GroupAgg').
--
-- >>> runCsv (from @Trade ≫ variance #price) ("symbol,exchange,price,qty\nA,IEX,2.0,1\nA,IEX,4.0,1\nA,IEX,6.0,1\n" :: BS.ByteString)
-- Right (Just 4.0)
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

-- | Sample standard deviation \(s = \sqrt{s^2}\) (returns 'Nothing' when
-- \(n < 2\); inherits dense t'GroupAgg' from 'variance').
--
-- >>> runCsv (from @Trade ≫ stdDev #price) ("symbol,exchange,price,qty\nA,IEX,2.0,1\nA,IEX,4.0,1\nA,IEX,6.0,1\n" :: BS.ByteString)
-- Right (Just 2.0)
stdDev :: Expr s Double -> Sink s (Maybe Double)
stdDev expr = fmap sqrt <$> variance expr

-- | Minimum non-@NaN@ value of a @Double@ expression (flat and grouped).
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
    mergeMin (Just a) (Just b) = Just (if a < b then a else b)

-- | Maximum non-@NaN@ value of a @Double@ expression (flat and grouped).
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
    mergeMax (Just a) (Just b) = Just (if a > b then a else b)

-- | Volume-weighted average price
-- \(\frac{\sum_i \mathrm{px}_i \cdot \mathrm{qty}_i}{\sum_i \mathrm{qty}_i}\)
-- via 'maskDotDoubleInt64' (returns 'Nothing' if the total quantity is \(0\)).
vwap
  :: Expr s Double -- ^ @pxExpr@ — price expression
  -> Expr s Int64  -- ^ @qtyExpr@ — quantity expression
  -> Sink s (Maybe Double)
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

-- | Masked VWAP over rows where @me@ holds.
vwapWhere
  :: MaskExpr s    -- ^ @me@ — predicate mask
  -> Expr s Double -- ^ @pxExpr@ — price expression
  -> Expr s Int64  -- ^ @qtyExpr@ — quantity expression
  -> Sink s (Maybe Double)
vwapWhere me pxExpr qtyExpr = me ↓ vwap pxExpr qtyExpr

insertTopK :: Int -> Double -> [Double] -> [Double]
insertTopK !k !x xs
  | k <= 0    = []
  | isNaN x   = xs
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

-- | Top-@k@ largest non-@NaN@ @Double@ values of @expr@ across active rows in
-- non-increasing order \(y_0 \ge y_1 \ge \dots \ge y_{m-1}\) with
-- \(m \le \max(0, k)\) (returns @[]@ when \(k \le 0\); @NaN@ values are
-- ignored; flat and dense t'GroupAgg').
--
-- >>> runCsv (from @Trade ≫ topK 2 #price) tradesCsv
-- Right [190.0,180.0]
topK
  :: Int           -- ^ @k@ — maximum number of values to retain (\(k \le 0 \implies \mathrm{[]}\))
  -> Expr s Double -- ^ @expr@ — value expression
  -> Sink s [Double]
topK k expr = Sink []
  (\acc bf ->
     if k <= 0 || maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         let !comp = filter (not . isNaN) (VP.toList (maskCompressPrim (bfActive bf) v))
         Right (take k (sortBy (\a b -> compare (Down a) (Down b)) (acc ++ comp))))
  (mergeTopK k)
  id (Just (gTopK k expr)) (NeedCols (exprCols expr))

-- | First active @Double@ value in row order (flat and dense t'GroupAgg').
firstDouble :: Expr s Double -> Sink s (Maybe Double)
firstDouble expr = Sink Nothing
  (\acc bf -> case acc of
     Just _  -> Right acc
     Nothing ->
       if maskNone (bfActive bf)
         then Right Nothing
         else do
           let !m1 = takeFirstKMask 1 (bfActive bf)
           v <- evalDouble expr (setActiveMask m1 bf)
           let !c = maskCompressPrim m1 v
           Right (if VP.null c then Nothing else Just (VP.unsafeIndex c 0)))
  (\a b -> case a of Just _ -> a; Nothing -> b)
  id (Just (gFirstDouble expr)) (NeedCols (exprCols expr))

-- | First active @Int64@ value in row order (flat and dense t'GroupAgg').
firstInt64 :: Expr s Int64 -> Sink s (Maybe Int64)
firstInt64 expr = Sink Nothing
  (\acc bf -> case acc of
     Just _  -> Right acc
     Nothing ->
       if maskNone (bfActive bf)
         then Right Nothing
         else do
           let !m1 = takeFirstKMask 1 (bfActive bf)
           v <- evalInt64 expr (setActiveMask m1 bf)
           let !c = maskCompressPrim m1 v
           Right (if VP.null c then Nothing else Just (VP.unsafeIndex c 0)))
  (\a b -> case a of Just _ -> a; Nothing -> b)
  id (Just (gFirstInt64 expr)) (NeedCols (exprCols expr))

-- | First active @Word8@ value in row order (flat and dense t'GroupAgg').
firstWord8 :: Expr s Word8 -> Sink s (Maybe Word8)
firstWord8 expr = Sink Nothing
  (\acc bf -> case acc of
     Just _  -> Right acc
     Nothing ->
       if maskNone (bfActive bf)
         then Right Nothing
         else do
           let !m1 = takeFirstKMask 1 (bfActive bf)
           v <- evalWord8 expr (setActiveMask m1 bf)
           let !c = maskCompressPrim m1 v
           Right (if VP.null c then Nothing else Just (VP.unsafeIndex c 0)))
  (\a b -> case a of Just _ -> a; Nothing -> b)
  id (Just (gFirstWord8 expr)) (NeedCols (exprCols expr))

-- | First active @Word32@ value in row order (flat and dense t'GroupAgg').
firstWord32 :: Expr s Word32 -> Sink s (Maybe Word32)
firstWord32 expr = Sink Nothing
  (\acc bf -> case acc of
     Just _  -> Right acc
     Nothing ->
       if maskNone (bfActive bf)
         then Right Nothing
         else do
           let !m1 = takeFirstKMask 1 (bfActive bf)
           v <- evalWord32 expr (setActiveMask m1 bf)
           let !c = maskCompressPrim m1 v
           Right (if VP.null c then Nothing else Just (VP.unsafeIndex c 0)))
  (\a b -> case a of Just _ -> a; Nothing -> b)
  id (Just (gFirstWord32 expr)) (NeedCols (exprCols expr))

-- | First active @Text@ value in row order (flat and dense t'GroupAgg').
firstText :: Expr s T.Text -> Sink s (Maybe T.Text)
firstText expr = Sink Nothing
  (\acc bf -> case acc of
     Just _  -> Right acc
     Nothing ->
       if maskNone (bfActive bf)
         then Right Nothing
         else do
           let !m1 = takeFirstKMask 1 (bfActive bf)
           v <- evalText expr (setActiveMask m1 bf)
           let !c = maskCompressBoxed m1 v
           Right (if V.null c then Nothing else Just (V.unsafeIndex c 0)))
  (\a b -> case a of Just _ -> a; Nothing -> b)
  id (Just (gFirstText expr)) (NeedCols (exprCols expr))

-- | Collect active values into an unboxed 'VP.Vector' @Double@ (flat and dense t'GroupAgg').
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

-- | Collect active values into an unboxed 'VP.Vector' @Int64@ (flat and dense t'GroupAgg').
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

-- | Collect active values into an unboxed 'VP.Vector' @Word8@ (flat and dense t'GroupAgg').
vectorWord8 :: Expr s Word8 -> Sink s (VP.Vector Word8)
vectorWord8 expr = Sink []
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalWord8 expr bf
         Right (maskCompressPrim (bfActive bf) v : acc))
  (\a b -> b ++ a)
  (VP.concat . reverse)
  (Just (gVectorWord8 expr)) (NeedCols (exprCols expr))

-- | Collect active values into an unboxed 'VP.Vector' @Word32@ (flat and dense t'GroupAgg').
vectorWord32 :: Expr s Word32 -> Sink s (VP.Vector Word32)
vectorWord32 expr = Sink []
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalWord32 expr bf
         Right (maskCompressPrim (bfActive bf) v : acc))
  (\a b -> b ++ a)
  (VP.concat . reverse)
  (Just (gVectorWord32 expr)) (NeedCols (exprCols expr))

-- | Collect active values into a 'V.Vector' 'T.Text' (flat and dense t'GroupAgg').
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
compressDouble
  :: MaskExpr s    -- ^ @me@ — selection mask
  -> Expr s Double -- ^ @expr@ — value expression
  -> Sink s (VP.Vector Double)
compressDouble me expr = me ↓ vectorDouble expr

-- | Compress active @Int64@ values where @me@ holds into an unboxed vector.
compressInt64
  :: MaskExpr s   -- ^ @me@ — selection mask
  -> Expr s Int64 -- ^ @expr@ — value expression
  -> Sink s (VP.Vector Int64)
compressInt64 me expr = me ↓ vectorInt64 expr

-- | Compress active 'T.Text' values where @me@ holds into a boxed vector.
compressText
  :: MaskExpr s    -- ^ @me@ — selection mask
  -> Expr s T.Text -- ^ @expr@ — value expression
  -> Sink s (V.Vector T.Text)
compressText me expr = me ↓ vectorText expr

--------------------------------------------------------------------------------
-- 11. Raw-Byte Hash GROUP BY ('by', 'byHash', 'countBy')
--------------------------------------------------------------------------------

-- | Single-pass raw-byte hash @GROUP BY@ on @keyExpr@ into an ordered 'M.Map'.
-- Uses the dense t'GroupAgg' kernel of @sk@ when available, falling back to
-- per-group bitmask slicing for nested 'by' or custom sinks.
--
-- >>> runCsv (from @Trade ≫ by #symbol (count &&& sumInt64Of #qty)) tradesCsv
-- Right (fromList [("AAPL",(2,400)),("NVDA",(1,200))])
by
  :: Expr s T.Text -- ^ @keyExpr@ — grouping key expression
  -> Sink s r      -- ^ @sk@ — per-group sink
  -> Sink s (M.Map T.Text r)
by = byWithFinalizer
  (\fn -> HM.foldlWithKey' (\m k v -> M.insert (TE.decodeUtf8Lenient (SBS.fromShort k)) (fn v) m) M.empty)
  (\fn ks vs numG ->
     let go !m !i
           | i >= numG = m
           | otherwise =
               let !kTxt = TE.decodeUtf8Lenient (SBS.fromShort (V.unsafeIndex ks i))
                   !val  = fn (V.unsafeIndex vs i)
               in go (M.insert kTxt val m) (i + 1)
     in go M.empty 0)

-- | Single-pass raw-byte hash @GROUP BY@ on @keyExpr@ into a 'HM.HashMap',
-- running @sk@ per distinct key.
byHash
  :: Expr s T.Text -- ^ @keyExpr@ — grouping key expression
  -> Sink s r      -- ^ @sk@ — per-group sink
  -> Sink s (HM.HashMap T.Text r)
byHash = byWithFinalizer
  (\fn -> HM.foldlWithKey' (\m k v -> HM.insert (TE.decodeUtf8Lenient (SBS.fromShort k)) (fn v) m) HM.empty)
  (\fn ks vs numG ->
     let go !m !i
           | i >= numG = m
           | otherwise =
               let !kTxt = TE.decodeUtf8Lenient (SBS.fromShort (V.unsafeIndex ks i))
                   !val  = fn (V.unsafeIndex vs i)
               in go (HM.insert kTxt val m) (i + 1)
     in go HM.empty 0)

data ByFastState mstate gacc
  = ByEmpty
  | ByLive !(RawKeyDict RealWorld) !mstate
  | ByDict8Live !(V.Vector T.Text) !(VPM.IOVector Word8) !mstate !(HM.HashMap SBS.ShortByteString gacc)
  | ByMerged !(HM.HashMap SBS.ShortByteString gacc)

-- | Mark seen 8-bit dictionary codes into @seenB@ (a 256-byte L1 table) and
-- verify every active code satisfies \(c < dLen\).
{-# INLINE markSeenDict8 #-}
markSeenDict8 :: T.Text -> Int -> VPM.IOVector Word8 -> Mask -> VP.Vector Word8 -> IO (Either QueryError ())
markSeenDict8 colName !dLen seenB (Mask n ws) codes
  | VP.length codes < n =
      pure (Left (CustomQueryError ("Dictionary code vector shorter than batch in column: " <> colName)))
  | dLen == 256 =
      let !nw = VP.length ws
          goW !wIdx
            | wIdx >= nw = pure (Right ())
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
                                   let !c = fromIntegral (VP.unsafeIndex codes (base + bit)) :: Int
                                   VPM.unsafeWrite seenB c 1
                                   goD (bit + 1)
                         in goD 0
                       else
                         let goB !w
                               | w == 0    = goW (wIdx + 1)
                               | otherwise = do
                                   let !bit = countTrailingZeros w
                                       !c   = fromIntegral (VP.unsafeIndex codes (base + bit)) :: Int
                                   VPM.unsafeWrite seenB c 1
                                   goB (w .&. (w - 1))
                         in goB w0
      in goW 0
  | otherwise =
      let !nw = VP.length ws
          goW !wIdx
            | wIdx >= nw = pure (Right ())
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
                                   let !c = fromIntegral (VP.unsafeIndex codes (base + bit)) :: Int
                                   if c >= dLen
                                     then pure (Left (CustomQueryError
                                       ("Dictionary code out of bounds in column: " <> colName)))
                                     else do
                                       VPM.unsafeWrite seenB c 1
                                       goD (bit + 1)
                         in goD 0
                       else
                         let goB !w
                               | w == 0    = goW (wIdx + 1)
                               | otherwise = do
                                   let !bit = countTrailingZeros w
                                       !c   = fromIntegral (VP.unsafeIndex codes (base + bit)) :: Int
                                   if c >= dLen
                                     then pure (Left (CustomQueryError
                                       ("Dictionary code out of bounds in column: " <> colName)))
                                     else do
                                       VPM.unsafeWrite seenB c 1
                                       goB (w .&. (w - 1))
                         in goB w0
      in goW 0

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
        stepIntoLive dict ms bf = do
          eGids <- assignGroupIdsIO dict keyExpr bf
          case eGids of
            Left err -> pure (Left err)
            Right gidsVec -> do
              !numG <- stToIO (dictSize dict)
              if numG == 0
                then pure (Right (dict, ms))
                else do
                  ensState ms numG
                  let !bfM = case bfMemo bf of
                               Just _  -> bf
                               Nothing -> attachBatchMemo bf
                  eRes <- stepState ms bfM numG (GIdsInt gidsVec)
                  pure $ case eRes of
                    Left err -> Left err
                    Right () -> Right (dict, ms)

        dictAllUnique :: V.Vector T.Text -> Bool
        dictAllUnique d =
          let !n = V.length d
              go !i !seen
                | i >= n    = True
                | otherwise =
                    let !t = V.unsafeIndex d i
                    in if HM.member t seen
                         then False
                         else go (i + 1) (HM.insert t () seen)
          in go 0 HM.empty

        lookupDict8Key bf = case keyExpr of
          EColText name -> case lookupDictTextCol name bf of
            Just (Right (codes, colDict)) | V.length colDict <= 256 -> Just (name, codes, colDict)
            _ -> Nothing
          _ -> Nothing

        stepIntoDict8 colName colDict seenB ms codes bf = do
          let !dLen = V.length colDict
          eOk <- markSeenDict8 colName dLen seenB (bfActive bf) codes
          case eOk of
            Left err -> pure (Left err)
            Right () -> do
              let !bfM = case bfMemo bf of
                           Just _  -> bf
                           Nothing -> attachBatchMemo bf
              stepState ms bfM dLen (GIds8 codes)

        flushDict8Into colDict seenB ms !accMap = unsafeDupablePerformIO $ do
          let !dLen = V.length colDict
          vs <- snapState ms dLen
          let go !m !i
                | i >= dLen = pure m
                | otherwise = do
                    !s <- VPM.unsafeRead seenB i
                    if s == 0
                      then go m (i + 1)
                      else do
                        let !k = SBS.toShort (TE.encodeUtf8 (V.unsafeIndex colDict i))
                            !v = V.unsafeIndex vs i
                        go (HM.insertWith (flip mergeG) k v m) (i + 1)
          go accMap 0

        stepBatch !st bf
          | maskNone (bfActive bf) = Right st
          | otherwise = unsafeDupablePerformIO $ case lookupDict8Key bf of
              Just (colName, codes, colDict) -> case st of
                ByDict8Live curDict seenB ms accMap
                  | isTrue# (reallyUnsafePtrEquality# curDict colDict) -> do
                      eRes <- stepIntoDict8 colName curDict seenB ms codes bf
                      pure $ case eRes of
                        Left err -> Left err
                        Right () -> Right (ByDict8Live curDict seenB ms accMap)
                  | dictAllUnique colDict -> do
                      let !accMap' = flushDict8Into curDict seenB ms accMap
                          !dLen    = V.length colDict
                      seenB' <- VPM.replicate dLen (0 :: Word8)
                      ms'    <- mkState
                      ensState ms' dLen
                      eRes <- stepIntoDict8 colName colDict seenB' ms' codes bf
                      pure $ case eRes of
                        Left err -> Left err
                        Right () -> Right (ByDict8Live colDict seenB' ms' accMap')
                  | otherwise -> do
                      let !accMap' = flushDict8Into curDict seenB ms accMap
                      d <- stToIO (newRawKeyDict 64)
                      m <- mkState
                      res <- stepIntoLive d m bf
                      pure $ case res of
                        Left err       -> Left err
                        Right (d', m') -> Right (ByMerged (foldLiveInto (flip mergeG) d' m' accMap'))
                ByEmpty
                  | dictAllUnique colDict -> do
                      let !dLen = V.length colDict
                      seenB <- VPM.replicate dLen (0 :: Word8)
                      ms    <- mkState
                      ensState ms dLen
                      eRes <- stepIntoDict8 colName colDict seenB ms codes bf
                      pure $ case eRes of
                        Left err -> Left err
                        Right () -> Right (ByDict8Live colDict seenB ms HM.empty)
                  | otherwise -> do
                      d <- stToIO (newRawKeyDict 64)
                      m <- mkState
                      fmap (uncurry ByLive) <$> stepIntoLive d m bf
                ByMerged accMap
                  | dictAllUnique colDict -> do
                      let !dLen = V.length colDict
                      seenB <- VPM.replicate dLen (0 :: Word8)
                      ms    <- mkState
                      ensState ms dLen
                      eRes <- stepIntoDict8 colName colDict seenB ms codes bf
                      pure $ case eRes of
                        Left err -> Left err
                        Right () -> Right (ByDict8Live colDict seenB ms accMap)
                  | otherwise -> do
                      d <- stToIO (newRawKeyDict 64)
                      m <- mkState
                      res <- stepIntoLive d m bf
                      pure $ case res of
                        Left err       -> Left err
                        Right (d', m') -> Right (ByMerged (foldLiveInto (flip mergeG) d' m' accMap))
                ByLive d m -> fmap (uncurry ByLive) <$> stepIntoLive d m bf
              Nothing -> case st of
                ByLive d m -> fmap (uncurry ByLive) <$> stepIntoLive d m bf
                ByEmpty -> do
                  d <- stToIO (newRawKeyDict 64)
                  m <- mkState
                  fmap (uncurry ByLive) <$> stepIntoLive d m bf
                ByDict8Live curDict seenB ms accMap -> do
                  let !accMap' = flushDict8Into curDict seenB ms accMap
                  d <- stToIO (newRawKeyDict 64)
                  m <- mkState
                  res <- stepIntoLive d m bf
                  pure $ case res of
                    Left err       -> Left err
                    Right (d', m') -> Right (ByMerged (foldLiveInto (flip mergeG) d' m' accMap'))
                ByMerged accMap -> do
                  d <- stToIO (newRawKeyDict 64)
                  m <- mkState
                  res <- stepIntoLive d m bf
                  pure $ case res of
                    Left err       -> Left err
                    Right (d', m') -> Right (ByMerged (foldLiveInto (flip mergeG) d' m' accMap))

        foldLiveInto f dict ms !accMap = unsafeDupablePerformIO $ do
          !numG <- stToIO (dictSize dict)
          ks <- stToIO (dictKeysShort dict)
          vs <- snapState ms numG
          let go !m !i
                | i >= numG = m
                | otherwise = go (HM.insertWith f (V.unsafeIndex ks i) (V.unsafeIndex vs i) m) (i + 1)
          pure (go accMap 0)

        toMergedMap ByEmpty = HM.empty
        toMergedMap (ByMerged m) = m
        toMergedMap (ByLive d m) = foldLiveInto (flip mergeG) d m HM.empty
        toMergedMap (ByDict8Live d s m acc) = flushDict8Into d s m acc

        mergeBy ByEmpty b = b
        mergeBy a ByEmpty = a
        mergeBy (ByMerged mA) (ByMerged mB) = ByMerged (HM.unionWith mergeG mA mB)
        mergeBy (ByMerged mA) (ByLive dB mB) = ByMerged (foldLiveInto (flip mergeG) dB mB mA)
        mergeBy (ByLive dA mA) (ByMerged mB) = ByMerged (foldLiveInto mergeG dA mA mB)
        mergeBy (ByLive dA mA) (ByLive dB mB) =
          let !mapA = foldLiveInto (flip mergeG) dA mA HM.empty
          in ByMerged (foldLiveInto (flip mergeG) dB mB mapA)
        mergeBy a b = ByMerged (HM.unionWith mergeG (toMergedMap a) (toMergedMap b))

        doneBy ByEmpty      = mempty
        doneBy (ByMerged m) = finalizeMap doneG m
        doneBy (ByDict8Live d s m acc) = finalizeMap doneG (flushDict8Into d s m acc)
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
                            !cur' <- stepS cur (setActiveMask gm bf)
                            go (HM.insert k cur' m) (i + 1)
                  in go accMap 0

lookupDictTextCol :: T.Text -> BatchFrame -> Maybe (Either (VP.Vector Word32, V.Vector T.Text) (VP.Vector Word8, V.Vector T.Text))
lookupDictTextCol name bf
  | not (null (bfJsonPrefix bf)) || HM.member name (bfDropped bf) = Nothing
  | otherwise = case HM.lookup name (bfDerived bf) of
      Just (ColDictText c d)  -> Just (Left (c, d))
      Just (ColDictText8 c d) -> Just (Right (c, d))
      Just _                  -> Nothing
      Nothing -> case bfSource bf of
        MemBatchSource _ cols -> case HM.lookup name cols of
          Just (ColDictText c d)  -> Just (Left (c, d))
          Just (ColDictText8 c d) -> Just (Right (c, d))
          _                       -> Nothing
        _ -> Nothing

assignGroupIdsIO
  :: RawKeyDict RealWorld
  -> Expr s T.Text
  -> BatchFrame
  -> IO (Either QueryError (VP.Vector Int))
assignGroupIdsIO dict keyExpr bf = case (keyExpr, bfSource bf) of
  (EColText name, _)
    | Just (Left (codes, colDict)) <- lookupDictTextCol name bf ->
        stToIO (assignDict32GroupIds name dict (bfActive bf) codes colDict)
    | Just (Right (codes, colDict)) <- lookupDictTextCol name bf ->
        stToIO (assignDict8GroupIds name dict (bfActive bf) codes colDict)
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
  (EColText name, _)
    | Just (Left (codes, colDict)) <- lookupDictTextCol name bf ->
        runST $ do
          dict <- newRawKeyDict 32
          eGids <- assignDict32GroupIds name dict (bfActive bf) codes colDict
          case eGids of
            Left err   -> pure (Left err)
            Right gids -> do
              ks <- dictKeysShort dict
              pure (Right (ks, gids))
    | Just (Right (codes, colDict)) <- lookupDictTextCol name bf ->
        runST $ do
          dict <- newRawKeyDict 32
          eGids <- assignDict8GroupIds name dict (bfActive bf) codes colDict
          case eGids of
            Left err   -> pure (Left err)
            Right gids -> do
              ks <- dictKeysShort dict
              pure (Right (ks, gids))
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
-- Dense 256-slot Word8 Grouping ('byWord8' and 'countByWord8')
--------------------------------------------------------------------------------

data CountW8State
  = CW8Empty
  | CW8Live   !(VPM.IOVector Int)
  | CW8Frozen !(VP.Vector Int)

-- | Dense 256-slot frequency table over a 'Word8' column without hashing.
--
-- >>> type Ev = '["zone" ::: Word8, "v" ::: Double]
-- >>> let bf = memBatch 4 [("zone", ColWord8 (VP.fromList [1, 2, 1, 1])), ("v", ColDouble (VP.fromList [10, 20, 30, 40]))]
-- >>> runBatches (from @Ev ≫ countByWord8 #zone) [bf]
-- Right (fromList [(1,3),(2,1)])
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
  | ByW8Live   !(VPM.IOVector Word8) !mstate
  | ByW8Merged !(M.Map Word8 gacc)

-- | Dense 256-slot grouped aggregation on @keyExpr@ without hashing.
-- Uses the dense t'GroupAgg' kernel of @sk@ when available.
--
-- >>> type Ev = '["zone" ::: Word8, "v" ::: Double]
-- >>> let bf = memBatch 4 [("zone", ColWord8 (VP.fromList [1, 2, 1, 1])), ("v", ColDouble (VP.fromList [10, 20, 30, 40]))]
-- >>> runBatches (from @Ev ≫ byWord8 #zone (count &&& sumOf #v)) [bf]
-- Right (fromList [(1,(3,80.0)),(2,(1,20.0))])
byWord8
  :: Expr s Word8 -- ^ @keyExpr@ — byte-valued grouping key expression
  -> Sink s r     -- ^ @sk@ — per-group sink
  -> Sink s (M.Map Word8 r)
byWord8 keyExpr (Sink a0 stepS mergeS doneS mGA skCols) =
  let !allCols = NeedCols (exprCols keyExpr) <> skCols
  in case mGA of
    Just (GroupAgg mkState ensState stepState snapState mergeG doneG) ->
      Sink ByW8Empty stepBatch mergeBy doneBy Nothing allCols
      where
        stepIntoW8Live seenB ms tags bf = do
          let !(Mask _ ws) = bfActive bf
              !nw = VP.length ws
              fillW !wIdx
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
                                       let !g = fromIntegral (VP.unsafeIndex tags (base + bit)) :: Int
                                       VPM.unsafeWrite seenB g 1
                                       fillD (bit + 1)
                             in fillD 0
                           else
                             let fillB !w
                                   | w == 0    = fillW (wIdx + 1)
                                   | otherwise = do
                                       let !bit = countTrailingZeros w
                                           !g   = fromIntegral (VP.unsafeIndex tags (base + bit)) :: Int
                                       VPM.unsafeWrite seenB g 1
                                       fillB (w .&. (w - 1))
                             in fillB w0
          fillW 0
          let !bfM = case bfMemo bf of
                       Just _  -> bf
                       Nothing -> attachBatchMemo bf
          eRes <- stepState ms bfM 256 (GIds8 tags)
          pure $ case eRes of
            Left err -> Left err
            Right () -> Right (seenB, ms)

        stepBatch !st bf
          | maskNone (bfActive bf) = Right st
          | otherwise = case evalWord8 keyExpr bf of
              Left err   -> Left err
              Right tags -> unsafeDupablePerformIO $ case st of
                ByW8Live s m -> fmap (uncurry ByW8Live) <$> stepIntoW8Live s m tags bf
                ByW8Empty -> do
                  s <- VPM.replicate 256 (0 :: Word8)
                  m <- mkState
                  ensState m 256
                  fmap (uncurry ByW8Live) <$> stepIntoW8Live s m tags bf
                ByW8Merged accMap -> do
                  s <- VPM.replicate 256 (0 :: Word8)
                  m <- mkState
                  ensState m 256
                  res <- stepIntoW8Live s m tags bf
                  pure $ case res of
                    Left err       -> Left err
                    Right (s', m') -> Right (ByW8Merged (M.unionWith mergeG accMap (snapLiveToMap s' m')))

        snapLiveToMap seenB ms = unsafeDupablePerformIO $ do
          vs <- snapState ms 256
          let go !i !acc
                | i < 0     = pure (M.fromAscList acc)
                | otherwise = do
                    !s <- VPM.unsafeRead seenB i
                    if s == 0
                      then go (i - 1) acc
                      else go (i - 1) ((fromIntegral i :: Word8, V.unsafeIndex vs i) : acc)
          go 255 []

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
                      !cur' <- stepS cur (setActiveMask gm bf)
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

-- | 3-way active-bit traversal over 'GroupIds' (IO): skips zero words, runs a
-- counted @0..63@ dense loop on @maxBound@ words (breaking the serial
-- @countTrailingZeros@\/@w .&. (w - 1)@ dependency), and uses @countTrailingZeros@
-- on partial words.
{-# INLINE forEachActiveGid #-}
forEachActiveGid :: Mask -> GroupIds -> (Int -> Int -> IO ()) -> IO ()
forEachActiveGid (Mask _ ws) gids body = case gids of
  GIds8 v8 ->
    let !nw = VP.length ws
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
                                 let !idx = base + bit
                                     !gid = fromIntegral (VP.unsafeIndex v8 idx) :: Int
                                 body idx gid
                                 goD (bit + 1)
                       in goD 0
                     else
                       let goB !w
                             | w == 0    = goW (wIdx + 1)
                             | otherwise = do
                                 let !bit = countTrailingZeros w
                                     !idx = base + bit
                                     !gid = fromIntegral (VP.unsafeIndex v8 idx) :: Int
                                 body idx gid
                                 goB (w .&. (w - 1))
                       in goB w0
    in goW 0
  GIdsInt vi ->
    let !nw = VP.length ws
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
                                 let !idx = base + bit
                                     !gid = VP.unsafeIndex vi idx
                                 body idx gid
                                 goD (bit + 1)
                       in goD 0
                     else
                       let goB !w
                             | w == 0    = goW (wIdx + 1)
                             | otherwise = do
                                 let !bit = countTrailingZeros w
                                     !idx = base + bit
                                     !gid = VP.unsafeIndex vi idx
                                 body idx gid
                                 goB (w .&. (w - 1))
                       in goB w0
    in goW 0

{-# INLINE forEachActiveGidST #-}
forEachActiveGidST :: Mask -> GroupIds -> (Int -> Int -> ST st ()) -> ST st ()
forEachActiveGidST (Mask _ ws) gids body = case gids of
  GIds8 v8 ->
    let !nw = VP.length ws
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
                                 let !idx = base + bit
                                     !gid = fromIntegral (VP.unsafeIndex v8 idx) :: Int
                                 body idx gid
                                 goD (bit + 1)
                       in goD 0
                     else
                       let goB !w
                             | w == 0    = goW (wIdx + 1)
                             | otherwise = do
                                 let !bit = countTrailingZeros w
                                     !idx = base + bit
                                     !gid = fromIntegral (VP.unsafeIndex v8 idx) :: Int
                                 body idx gid
                                 goB (w .&. (w - 1))
                       in goB w0
    in goW 0
  GIdsInt vi ->
    let !nw = VP.length ws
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
                                 let !idx = base + bit
                                     !gid = VP.unsafeIndex vi idx
                                 body idx gid
                                 goD (bit + 1)
                       in goD 0
                     else
                       let goB !w
                             | w == 0    = goW (wIdx + 1)
                             | otherwise = do
                                 let !bit = countTrailingZeros w
                                     !idx = base + bit
                                     !gid = VP.unsafeIndex vi idx
                                 body idx gid
                                 goB (w .&. (w - 1))
                       in goB w0
    in goW 0

gCount :: GroupAgg s Int
gCount = GroupAgg
  (newGrowPrim (0 :: Int))
  ensureGrowPrim
  (\(GrowPrim ref _) bf _ gids -> do
     mv <- readIORef ref
     forEachActiveGid (bfActive bf) gids $ \_ !gid -> do
       !cur <- VPM.unsafeRead mv gid
       VPM.unsafeWrite mv gid (cur + 1)
     pure (Right ()))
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
     Right m  -> do
       mv <- readIORef ref
       forEachActiveGid m gids $ \_ !gid -> do
         !cur <- VPM.unsafeRead mv gid
         VPM.unsafeWrite mv gid (cur + 1)
       pure (Right ()))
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
       forEachActiveGid (bfActive bf) gids $ \ !idx !gid -> do
         !cur <- VPM.unsafeRead mv gid
         VPM.unsafeWrite mv gid (cur + VP.unsafeIndex vals idx)
       pure (Right ()))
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
       forEachActiveGid (bfActive bf) gids $ \ !idx !gid -> do
         !cur <- VPM.unsafeRead mv gid
         VPM.unsafeWrite mv gid (cur + VP.unsafeIndex vals idx)
       pure (Right ()))
  (\(GrowPrim ref _) k -> do
     mv <- readIORef ref
     V.generateM k (VPM.unsafeRead mv))
  (+) id

gMean :: Expr s Double -> GroupAgg s (Maybe Double)
gMean expr = GroupAgg
  ((,) <$> newGrowPrim (0.0 :: Double) <*> newGrowPrim (0 :: Int))
  (\(gS, gC) k -> ensureGrowPrim gS k >> ensureGrowPrim gC k)
  (\(GrowPrim rS _, GrowPrim rC _) bf _ gids -> case evalDouble expr bf of
     Left err -> pure (Left err)
     Right vals -> do
       mS <- readIORef rS
       mC <- readIORef rC
       forEachActiveGid (bfActive bf) gids $ \ !idx !gid -> do
         !cs <- VPM.unsafeRead mS gid
         !cc <- VPM.unsafeRead mC gid
         VPM.unsafeWrite mS gid (cs + VP.unsafeIndex vals idx)
         VPM.unsafeWrite mC gid (cc + 1)
       pure (Right ()))
  (\(GrowPrim rS _, GrowPrim rC _) k -> do
     mS <- readIORef rS
     mC <- readIORef rC
     V.generateM k (\i -> (,) <$> VPM.unsafeRead mS i <*> VPM.unsafeRead mC i))
  (\(!s1, !c1) (!s2, !c2) -> (s1 + s2, c1 + c2))
  (\(s, n) -> if n == 0 then Nothing else Just (s / fromIntegral n))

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
       forEachActiveGid (bfActive bf) gids $ \ !idx !gid -> do
         let !x = VP.unsafeIndex vals idx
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
       pure (Right ()))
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
         forEachActiveGid (bfActive bf) gids $ \ !idx !gid -> do
           let !p = VP.unsafeIndex pxs idx
               !q = VP.unsafeIndex qtys idx
           !cn <- VPM.unsafeRead mNum gid
           !cd <- VPM.unsafeRead mDen gid
           VPM.unsafeWrite mNum gid (cn + p * fromIntegral q)
           VPM.unsafeWrite mDen gid (cd + q)
         pure (Right ()))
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
       forEachActiveGid (bfActive bf) gids $ \ !idx !gid -> do
         let !x = VP.unsafeIndex vals idx
         if isNaN x
           then pure ()
           else do
             !h <- VPM.unsafeRead mHas gid
             if h == 0
               then VPM.unsafeWrite mHas gid 1 >> VPM.unsafeWrite mVal gid x
               else do
                 !cur <- VPM.unsafeRead mVal gid
                 if x < cur then VPM.unsafeWrite mVal gid x else pure ()
       pure (Right ()))
  (\(GrowPrim rHas _, GrowPrim rVal _) k -> do
     mHas <- readIORef rHas
     mVal <- readIORef rVal
     V.generateM k $ \i -> do
       !h <- VPM.unsafeRead mHas i
       if h == 0 then pure Nothing else Just <$> VPM.unsafeRead mVal i)
  (\a b -> case (a, b) of (Nothing, y) -> y; (x, Nothing) -> x; (Just x, Just y) -> Just (if x < y then x else y))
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
       forEachActiveGid (bfActive bf) gids $ \ !idx !gid -> do
         let !x = VP.unsafeIndex vals idx
         if isNaN x
           then pure ()
           else do
             !h <- VPM.unsafeRead mHas gid
             if h == 0
               then VPM.unsafeWrite mHas gid 1 >> VPM.unsafeWrite mVal gid x
               else do
                 !cur <- VPM.unsafeRead mVal gid
                 if x > cur then VPM.unsafeWrite mVal gid x else pure ()
       pure (Right ()))
  (\(GrowPrim rHas _, GrowPrim rVal _) k -> do
     mHas <- readIORef rHas
     mVal <- readIORef rVal
     V.generateM k $ \i -> do
       !h <- VPM.unsafeRead mHas i
       if h == 0 then pure Nothing else Just <$> VPM.unsafeRead mVal i)
  (\a b -> case (a, b) of (Nothing, y) -> y; (x, Nothing) -> x; (Just x, Just y) -> Just (if x > y then x else y))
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
           forEachActiveGid (bfActive bf) gids $ \ !idx !gid -> do
             let !x = VP.unsafeIndex vals idx
             cur <- VM.unsafeRead mv gid
             VM.unsafeWrite mv gid (insertTopK topN x cur)
           pure (Right ()))
  (\(GrowBoxed ref _) k -> do
     mv <- readIORef ref
     V.generateM k (VM.unsafeRead mv))
  (mergeTopK topN)
  id

gFirstDouble :: Expr s Double -> GroupAgg s (Maybe Double)
gFirstDouble expr = gFirstPrim (0.0 :: Double) (evalDouble expr)

gFirstInt64 :: Expr s Int64 -> GroupAgg s (Maybe Int64)
gFirstInt64 expr = gFirstPrim (0 :: Int64) (evalInt64 expr)

gFirstWord8 :: Expr s Word8 -> GroupAgg s (Maybe Word8)
gFirstWord8 expr = gFirstPrim (0 :: Word8) (evalWord8 expr)

gFirstWord32 :: Expr s Word32 -> GroupAgg s (Maybe Word32)
gFirstWord32 expr = gFirstPrim (0 :: Word32) (evalWord32 expr)

gFirstPrim :: VP.Prim a => a -> (BatchFrame -> Either QueryError (VP.Vector a)) -> GroupAgg s (Maybe a)
gFirstPrim defVal evalFn = GroupAgg
  ((,) <$> newGrowPrim (0 :: Word8) <*> newGrowPrim defVal)
  (\(gHas, gVal) k -> ensureGrowPrim gHas k >> ensureGrowPrim gVal k)
  (\(GrowPrim rHas _, GrowPrim rVal _) bf _ gids -> case evalFn bf of
     Left err -> pure (Left err)
     Right vals -> do
       mHas <- readIORef rHas
       mVal <- readIORef rVal
       forEachActiveGid (bfActive bf) gids $ \ !idx !gid -> do
         !h <- VPM.unsafeRead mHas gid
         if h == 0
           then VPM.unsafeWrite mHas gid 1 >> VPM.unsafeWrite mVal gid (VP.unsafeIndex vals idx)
           else pure ()
       pure (Right ()))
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
       forEachActiveGid (bfActive bf) gids $ \ !idx !gid -> do
         cur <- VM.unsafeRead mv gid
         case cur of
           Just _  -> pure ()
           Nothing -> VM.unsafeWrite mv gid (Just (V.unsafeIndex vals idx))
       pure (Right ()))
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
             forEachActiveGidST (bfActive bf) gids $ \_ !gid -> do
               !c <- VPM.unsafeRead mCnt gid
               VPM.unsafeWrite mCnt gid (c + 1)
             mBufs <- V.generateM numG (\g -> VPM.unsafeNew =<< VPM.unsafeRead mCnt g)
             mPos  <- VPM.replicate numG (0 :: Int)
             forEachActiveGidST (bfActive bf) gids $ \ !idx !gid -> do
               !p <- VPM.unsafeRead mPos gid
               VPM.unsafeWrite (V.unsafeIndex mBufs gid) p (VP.unsafeIndex vals idx)
               VPM.unsafeWrite mPos gid (p + 1)
             V.generateM numG $ \g -> do
               !c <- VPM.unsafeRead mCnt g
               if c == 0
                 then pure Nothing
                 else Just <$> VP.unsafeFreeze (V.unsafeIndex mBufs g)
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

gVectorWord8 :: Expr s Word8 -> GroupAgg s (VP.Vector Word8)
gVectorWord8 expr = gVectorPrim (evalWord8 expr)

gVectorWord32 :: Expr s Word32 -> GroupAgg s (VP.Vector Word32)
gVectorWord32 expr = gVectorPrim (evalWord32 expr)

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
             forEachActiveGidST (bfActive bf) gids $ \_ !gid -> do
               !c <- VPM.unsafeRead mCnt gid
               VPM.unsafeWrite mCnt gid (c + 1)
             mBufs <- V.generateM numG (\g -> VM.unsafeNew =<< VPM.unsafeRead mCnt g)
             mPos  <- VPM.replicate numG (0 :: Int)
             forEachActiveGidST (bfActive bf) gids $ \ !idx !gid -> do
               !p <- VPM.unsafeRead mPos gid
               VM.unsafeWrite (V.unsafeIndex mBufs gid) p (V.unsafeIndex vals idx)
               VPM.unsafeWrite mPos gid (p + 1)
             V.generateM numG $ \g -> do
               !c <- VPM.unsafeRead mCnt g
               if c == 0
                 then pure Nothing
                 else Just <$> V.unsafeFreeze (V.unsafeIndex mBufs g)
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
  | OutWord8     !T.Text !(Expr s Word8)
  | OutWord32    !T.Text !(Expr s Word32)
  | OutText      !T.Text !(Expr s T.Text)
  | OutBool      !T.Text !(Expr s Bool)
  | OutOptDouble !T.Text !(Expr s (Maybe Double))
  | OutOptInt64  !T.Text !(Expr s (Maybe Int64))
  | OutOptText   !T.Text !(Expr s (Maybe T.Text))

-- | Column value types that can be encoded by 'toCsv', 'toNdjson',
-- 'writeCsvHandle', and 'writeNdjsonHandle'.
class EmitCol a where
  mkOutCol :: T.Text -> Expr s a -> OutCol s

instance EmitCol Double         where mkOutCol = OutDouble
instance EmitCol Int64          where mkOutCol = OutInt64
instance EmitCol Word8          where mkOutCol = OutWord8
instance EmitCol Word32         where mkOutCol = OutWord32
instance EmitCol T.Text         where mkOutCol = OutText
instance EmitCol Bool           where mkOutCol = OutBool
instance EmitCol (Maybe Double) where mkOutCol = OutOptDouble
instance EmitCol (Maybe Int64)  where mkOutCol = OutOptInt64
instance EmitCol (Maybe T.Text) where mkOutCol = OutOptText

-- | Bare schema-checked labels directly inside @toCsv [#symbol, #price]@.
instance (KnownSymbol name, ResolveCol name s a, ColExprType a, EmitCol a)
      => IsLabel name (OutCol s) where
  {-# INLINE fromLabel #-}
  fromLabel =
    let !n = T.pack (symbolVal (Proxy @name))
    in mkOutCol n (namedColExpr n :: Expr s a)

-- | Rename an output column: @#symbol \`as\` "sym"@.
as
  :: OutCol s -- ^ @col@ — output column specification
  -> T.Text   -- ^ @name@ — replacement header\/field name
  -> OutCol s
as (OutDouble    _ e) n = OutDouble    n e
as (OutInt64     _ e) n = OutInt64     n e
as (OutWord8     _ e) n = OutWord8     n e
as (OutWord32    _ e) n = OutWord32    n e
as (OutText      _ e) n = OutText      n e
as (OutBool      _ e) n = OutBool      n e
as (OutOptDouble _ e) n = OutOptDouble n e
as (OutOptInt64  _ e) n = OutOptInt64  n e
as (OutOptText   _ e) n = OutOptText   n e

-- | Bind a named output column from a typed expression.
infix 4 .=
{-# INLINE (.=) #-}
(.=)
  :: EmitCol a
  => T.Text   -- ^ @name@ — output header\/field name
  -> Expr s a -- ^ @expr@ — column expression
  -> OutCol s
(.=) = mkOutCol

outColName :: OutCol s -> T.Text
outColName (OutDouble    n _) = n
outColName (OutInt64     n _) = n
outColName (OutWord8     n _) = n
outColName (OutWord32    n _) = n
outColName (OutText      n _) = n
outColName (OutBool      n _) = n
outColName (OutOptDouble n _) = n
outColName (OutOptInt64  n _) = n
outColName (OutOptText   n _) = n

outColCols :: OutCol s -> [T.Text]
outColCols (OutDouble    _ e) = exprCols e
outColCols (OutInt64     _ e) = exprCols e
outColCols (OutWord8     _ e) = exprCols e
outColCols (OutWord32    _ e) = exprCols e
outColCols (OutText      _ e) = exprCols e
outColCols (OutBool      _ e) = exprCols e
outColCols (OutOptDouble _ e) = exprCols e
outColCols (OutOptInt64  _ e) = exprCols e
outColCols (OutOptText   _ e) = exprCols e

-- | Emit active rows as RFC 4180 CSV using @talos-csv@'s encoder.
--
-- >>> runCsv (from @Trade ≫ keep (#exchange .== "IEX") ≫ toCsv [#symbol `as` "sym", #price]) tradesCsv
-- Right "sym,price\r\nAAPL,180.0\r\nNVDA,120.0\r\n"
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

-- | Stream active rows as RFC 4180 CSV directly to @h@ in bounded memory.
-- Returns the total number of rows written.
--
-- __Preconditions:__
--
-- * @h@ is open for writing (prefer binary mode via 'System.IO.withBinaryFile').
--
-- __Throws:__ 'System.IO.Error.IOError' if writing to @h@ fails.
writeCsvHandle
  :: MonadIO m
  => Handle     -- ^ @h@ — writable destination handle
  -> [OutCol s] -- ^ @cols@ — ordered output column specifications
  -> SinkM m s Int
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

sourceCsvOpts :: BatchSource -> COpts.CsvOptions
sourceCsvOpts (CsvBatchSource opts _ _ _ _) = opts
sourceCsvOpts (CsvProjSource pc)            = pcOpts pc
sourceCsvOpts _                             = COpts.defaultCsvOptions

-- | Optic-setter CSV emitter: streams every non-dropped column, passing
-- untouched CSV columns through as raw bytes without parsing or re-escaping,
-- preserving the source CSV dialect ('COpts.CsvOptions'), and encoding only
-- columns modified by '%~', '.~', or '≔'.
--
-- >>> runCsv (from @Trade ≫ (#exchange .== "IEX") ↓ (#price %~ (+ 1.0)) ≫ omit #qty ≫ emitCsvAll) ("symbol,exchange,price,qty\nAAPL,IEX,180.0,100\nNVDA,NASDAQ,120.0,200\n" :: BS.ByteString)
-- Right "symbol,exchange,price\r\nAAPL,IEX,181.0\r\nNVDA,NASDAQ,120.0\r\n"
emitCsvAll :: Sink s BS.ByteString
emitCsvAll = Sink (Nothing :: Maybe BB.Builder, Nothing :: Maybe BB.Builder, mempty :: BB.Builder)
  (\(mHdr, mFbHdr, acc) bf ->
     let !opts = sourceCsvOpts (bfSource bf)
         !hdrs = batchHeaders bf
         !mkHdr = if null hdrs
                    then Nothing
                    else Just (CEnc.encodeRowWith opts (foldMap CEnc.fieldE hdrs))
     in if maskNone (bfActive bf)
          then
            let !fb' = case mFbHdr of { Just _ -> mFbHdr; Nothing -> mkHdr }
            in Right (mHdr, fb', acc)
          else
            let !hdr' = case mHdr of { Just _ -> mHdr; Nothing -> mkHdr }
                !(Mask _ ws) = bfActive bf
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
                                    !line = renderEditedLine opts (bfSource bf) idx colSpecs
                                in goB (w .&. (w - 1)) (bb <> line)
                      in goB w0 b
            in Right (hdr', mFbHdr, goW 0 acc))
  (\(h1, fb1, b1) (h2, fb2, b2) ->
     ( case h1 of { Just _ -> h1; Nothing -> h2 }
     , case fb1 of { Just _ -> fb1; Nothing -> fb2 }
     , b1 <> b2
     ))
  (\(mHdr, mFbHdr, body) ->
     let !hdrB = case mHdr of
                   Just h  -> h
                   Nothing -> maybe mempty id mFbHdr
     in LBS.toStrict (BB.toLazyByteString (hdrB <> body)))
  Nothing NeedAllCols

-- | Emit active rows as NDJSON (supports CSV-to-NDJSON and NDJSON-to-NDJSON).
--
-- >>> runCsv (from @Trade ≫ keep (#symbol .== "NVDA") ≫ toNdjson [#symbol, "val" .= (#price * dbl #qty)]) tradesCsv
-- Right "{\"symbol\":\"NVDA\",\"val\":24000.0}\n"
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

-- | Stream active rows as NDJSON directly to @h@ in bounded memory.
-- Returns the total number of rows written.
--
-- __Preconditions:__
--
-- * @h@ is open for writing (prefer binary mode via 'System.IO.withBinaryFile').
--
-- __Throws:__ 'System.IO.Error.IOError' if writing to @h@ fails.
writeNdjsonHandle
  :: MonadIO m
  => Handle     -- ^ @h@ — writable destination handle
  -> [OutCol s] -- ^ @cols@ — ordered output field specifications
  -> SinkM m s Int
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

renderEditedLine :: COpts.CsvOptions -> BatchSource -> Int -> [EditedColSpec] -> BB.Builder
renderEditedLine opts src idx specs =
  let !delimB = BB.word8 (COpts.csvDelimiter opts)
      !eolB   = case COpts.csvEncodeLineEnding opts of
                  COpts.CRLF -> BB.byteString "\r\n"
                  COpts.LF   -> BB.char7 '\n'
      go _ [] = mempty
      go isFirst (sp:rest) =
        let !sep = if isFirst then mempty else delimB
            !cell = case sp of
              RawCsvPass ci -> BB.byteString (csvRowRawCell src idx ci)
              DerivedCol cd -> renderColDataCell opts idx cd
        in sep <> cell <> go False rest
  in go True specs <> eolB

renderColDataCell :: COpts.CsvOptions -> Int -> ColData -> BB.Builder
renderColDataCell opts idx cd = case cd of
  ColDouble v      -> CEnc.encodeField opts (VP.unsafeIndex v idx)
  ColInt64 v       -> CEnc.encodeField opts (VP.unsafeIndex v idx)
  ColWord8 v       -> BB.word8Dec (VP.unsafeIndex v idx)
  ColWord32 v      -> BB.word32Dec (VP.unsafeIndex v idx)
  ColText v        -> CEnc.encodeField opts (V.unsafeIndex v idx)
  ColDictText c d  ->
    let !code = fromIntegral (VP.unsafeIndex c idx) :: Int
        !txt  = if code >= 0 && code < V.length d then V.unsafeIndex d code else T.empty
    in CEnc.encodeField opts txt
  ColDictText8 c d ->
    let !code = fromIntegral (VP.unsafeIndex c idx) :: Int
        !txt  = if code < V.length d then V.unsafeIndex d code else T.empty
    in CEnc.encodeField opts txt
  ColBool m        -> CEnc.encodeField opts (maskTest m idx)
  ColOptDouble v m -> if maskTest m idx then CEnc.encodeField opts (VP.unsafeIndex v idx) else mempty
  ColOptInt64  v m -> if maskTest m idx then CEnc.encodeField opts (VP.unsafeIndex v idx) else mempty
  ColOptText v     -> maybe mempty (CEnc.encodeField opts) (V.unsafeIndex v idx)

data EvaldOutCol
  = EvaldD    !T.Text !(VP.Vector Double)
  | EvaldI    !T.Text !(VP.Vector Int64)
  | EvaldW8   !T.Text !(VP.Vector Word8)
  | EvaldW32  !T.Text !(VP.Vector Word32)
  | EvaldT    !T.Text !(V.Vector T.Text)
  | EvaldB    !T.Text !Mask
  | EvaldOptD !T.Text !(VP.Vector Double) !Mask
  | EvaldOptI !T.Text !(VP.Vector Int64)  !Mask
  | EvaldOptT !T.Text !(V.Vector (Maybe T.Text))

evalOutCol :: BatchFrame -> OutCol s -> Either QueryError EvaldOutCol
evalOutCol bf (OutDouble    n e) = EvaldD   n <$> evalDouble e bf
evalOutCol bf (OutInt64     n e) = EvaldI   n <$> evalInt64  e bf
evalOutCol bf (OutWord8     n e) = EvaldW8  n <$> evalWord8  e bf
evalOutCol bf (OutWord32    n e) = EvaldW32 n <$> evalWord32 e bf
evalOutCol bf (OutText      n e) = EvaldT   n <$> evalText   e bf
evalOutCol bf (OutBool      n e) = EvaldB   n <$> evalMask   e bf
evalOutCol bf (OutOptDouble n e) = uncurry (EvaldOptD n) <$> evalOptDouble e bf
evalOutCol bf (OutOptInt64  n e) = uncurry (EvaldOptI n) <$> evalOptInt64  e bf
evalOutCol bf (OutOptText   n e) = EvaldOptT n <$> evalOptText e bf

encodeCellAt :: Int -> EvaldOutCol -> CEnc.Row
encodeCellAt i (EvaldD _ v)      = CEnc.fieldE (VP.unsafeIndex v i)
encodeCellAt i (EvaldI _ v)      = CEnc.fieldE (VP.unsafeIndex v i)
encodeCellAt i (EvaldW8 _ v)     = CEnc.fieldE (fromIntegral (VP.unsafeIndex v i) :: Int64)
encodeCellAt i (EvaldW32 _ v)    = CEnc.fieldE (fromIntegral (VP.unsafeIndex v i) :: Int64)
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
    toField (EvaldW8 k v)     = k JEnc..= (fromIntegral (VP.unsafeIndex v i) :: Int64)
    toField (EvaldW32 k v)    = k JEnc..= (fromIntegral (VP.unsafeIndex v i) :: Int64)
    toField (EvaldT k v)      = k JEnc..= V.unsafeIndex v i
    toField (EvaldB k m)      = k JEnc..= maskTest m i
    toField (EvaldOptD k v m) = k JEnc..= (if maskTest m i then Just (VP.unsafeIndex v i) else Nothing)
    toField (EvaldOptI k v m) = k JEnc..= (if maskTest m i then Just (VP.unsafeIndex v i) else Nothing)
    toField (EvaldOptT k v)   = k JEnc..= V.unsafeIndex v i

--------------------------------------------------------------------------------
-- 13. Batch Execution Drivers (Pure & Monadic)
--------------------------------------------------------------------------------

-- | Execute a pure @q@ over @batches@, honoring early termination from 'taking'.
--
-- __Preconditions:__
--
-- * Every column vector @col@ in each @bf@ of @batches@ satisfies
--   \(\mathrm{length}(\mathrm{col}) \ge \mathrm{bfLen}\;\mathrm{bf}\).
runBatches
  :: Query s r    -- ^ @q@ — query to execute
  -> [BatchFrame] -- ^ @batches@ — input columnar batch frames
  -> Either QueryError r
runBatches (Query (Stage _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) batches =
  go st0 acc0 batches
  where
    go !_ !acc [] = Right (doneSink acc)
    go !st !acc (bf:rest) = do
      (st', bf', flow) <- stepStage st bf
      !acc' <- stepSink acc (if maskNone (bfActive bf') then bf' else attachBatchMemo bf')
      case flow of
        Continue -> go st' acc' rest
        Stop     -> Right (doneSink acc')

-- | Execute a monadic @qm@ over @batches@, honoring early termination from 'taking'.
--
-- __Preconditions:__
--
-- * Every column vector @col@ in each @bf@ of @batches@ satisfies
--   \(\mathrm{length}(\mathrm{col}) \ge \mathrm{bfLen}\;\mathrm{bf}\).
--
-- __Throws:__ Any exception raised by user monadic actions inside @qm@.
runBatchesM
  :: Monad m
  => QueryM m s r -- ^ @qm@ — monadic query to execute
  -> [BatchFrame] -- ^ @batches@ — input columnar batch frames
  -> m (Either QueryError r)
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
