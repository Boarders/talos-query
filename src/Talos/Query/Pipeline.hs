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

-- | Lawvere-style left-to-right diagrammatic query pipelines for @talos-query@ v2.
--
-- Everything composes from five algebraic building blocks:
--
-- 1. __Schema-indexed stages__ ('Stage' @s s'@): transform 4,096-row batches and
--    evolve the compile-time schema ('keep', 'mask', 'with' / '≔' / '=.', '%~', '.~',
--    'omit', 'enrich' / '⋈', 'attach' / '⟕').
-- 2. __Unified single-pass sinks__ ('Sink' @s r@): carry both a flat vectorized
--    kernel AND a zero-allocation dense-array 'GroupAgg' kernel, so the *exact
--    same* combinators ('count', 'sumOf', 'mean', 'vwap', 'rate', '&&&', '↓',
--    'split') work both top-level and inside @by #col (...)@!
-- 3. __Subobject restriction__ ('Restrictable', '↓' / 'on'): restricts either a
--    'Sink' (masked aggregation / 'split') OR a 'Stage' @s s@ (conditional
--    masked optic setter like @#impossible ↓ (#temp_c %~ subtract 5.0)@!).
-- 4. __Fused Mealy scans__ ('ScanExpr', '⨟' / '|>>'): compose stateful streaming
--    scans left-to-right (@#temp_c ⨟ diff ⨟ rollingMean 3@, @segmented #newHall runSum@).
-- 5. __Batch-effectful streaming__ ('StageM', 'SinkM', 'QueryM', 'QueryPlan'):
--    pure 4,096-row loops inside; monadic IO at batch boundaries only
--    ('writeCsvHandle', 'writeNdjsonHandle', 'tapBatchM').
--
-- == Example: The Five-and-a-Half Minute Hallway (House of Leaves)
--
-- @
-- corridorReport :: Query CorridorLog (Map Text ((Int, Maybe Double), (Int, Maybe Double)))
-- corridorReport =
--   from \@CorridorLog
--     ≫ #delta_ft   ≔ #interior_ft - #exterior_ft
--     ≫ #impossible ≔ #delta_ft .> 0.026            -- > 5\/16 of an inch!
--     ≫ #newHall    ≔ #hallway ⨟ changed
--     ≫ #cum_delta  ≔ #delta_ft ⨟ segmented #newHall runSum
--     ≫ by #hallway (split #impossible (count &&& mean #temp_c))
-- @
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
  , query
  , queryUntyped
  , idStage
  , allRows
  , sinkQuery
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
  , where_
  , filtered
  , nonNull
  , taking
  , dropping
    -- * Schema-evolving column & mask bindings ('≔', '=.', 'with', 'mask')
  , BindColVal(..)
  , (≔)
  , (=.)
  , with
  , mask
  , withDouble
  , withInt64
  , withText
  , withMask
    -- * Legacy stateful scan stage helpers
  , scanDouble
  , scanInt64
  , scanSegmentedDouble
    -- * Optic setters & schema projection ('%~', '.~', 'over', 'set', 'omit', 'amend')
  , SettableCol(..)
  , (%~)
  , (.~)
  , over
  , set
  , omit
  , dropCol
  , amend
  , overDouble
  , overInt64
  , overText
  , setDouble
  , setInt64
  , setText
    -- * Subobject restriction ('Restrictable', '↓', 'on', 'split', 'branch')
  , Restrictable(..)
  , (↓)
  , split
  , branch
  , partitionBy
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
  , semiJoin
  , antiJoin
  , innerJoin
  , leftJoin
    -- * Nested JSON object lens ('zoom')
  , zoom
    -- * Unified single-pass Sinks & GROUP BY ('by', 'byHash', 'countBy')
  , (&&&)
  , count
  , countWhere
  , rate
  , sumOf
  , sumWhere
  , sumInt64Of
  , mean
  , meanOf
  , meanWhere
  , variance
  , varianceOf
  , stdDev
  , stdDevOf
  , minOf
  , maxOf
  , vwap
  , vwapOf
  , vwapWhere
  , topK
  , topKOf
  , firstDouble
  , firstInt64
  , firstText
  , vectorDouble
  , vectorInt64
  , vectorText
  , compressDouble
  , GroupAgg(..)
  , by
  , byHash
  , countBy
    -- * Legacy GroupAgg aliases (prefer unified Sinks directly inside 'by')
  , gCount
  , gCountWhere
  , gRate
  , gSum
  , gSumInt64
  , gMean
  , gVwap
  , gMin
  , gMax
  , gPair
    -- * Streaming CSV & NDJSON emitters
  , OutCol(..)
  , EmitCol(..)
  , (.=)
  , as
  , toCsv
  , toNdjson
  , emitCsvAll
  , emitCsv
  , emitEditedCsv
  , emitNdjson
    -- * Batch execution helpers
  , queryNeededCols
  , runBatches
  , runBatchesM
  ) where

import Control.Category (Category)
import qualified Control.Category as Cat
import Control.Monad.IO.Class (MonadIO, liftIO)
import Control.Monad.ST (runST)
import Data.Bits (countTrailingZeros, shiftL, (.&.), (.|.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import qualified Data.ByteString.Short as SBS
import qualified Data.HashMap.Strict as HM
import Data.Int (Int64)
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
import Data.Word (Word64)
import GHC.OverloadedLabels (IsLabel(..))
import GHC.TypeLits (KnownSymbol, Symbol, symbolVal)
import System.IO (Handle)
import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(..), ColData(..), attachBatchMemo, batchHeaders
  , csvRowRawCell, evalBoolMask, evalInt64MaskCaching, readColDouble
  , readColInt64, readColText, zoomBatchFrame
  )
import Talos.Query.Error (QueryError(..))
import Talos.Query.Expr
  ( ColExprType(..), Expr(..), MaskExpr, ScanInputTag(..), directColName
  , evalDouble, evalInt64, evalMask, evalOptDouble, evalOptInt64, evalOptText
  , evalText, exprCols, runBoolOnBoxed, runSingleBatchBoolScan
  , runSingleBatchPrimScan, runSingleBatchSegBoolScan
  , runSingleBatchSegPrimScan
  )
import Talos.Query.HashAgg
  ( assignCsvGroupIds, assignTextGroupIds, dictKeysShort, newRawKeyDict )
import Talos.Query.Join
  ( RefTable(..), applyInnerJoin, applyLeftJoin, probeSemiMask )
import Talos.Query.Mask
  ( Boolean(..), Mask(..), maskAnd, maskAndNot, maskAny, maskCompressBoxed
  , maskCompressPrim, maskCount, maskDotDoubleInt64, maskFalse, maskMaxDouble
  , maskMinDouble, maskNone, maskOr, maskSelectBoxed, maskSelectPrim
  , maskSumDouble, maskSumInt64, maskTest, maskWelfordDouble, neg, wordCountFor
  )
import Talos.Query.Scan (StatefulScan(..), changed, segmentedScan)
import Talos.Query.Schema
  ( type (:::), AnySchema, AppendSchema, DropSchema, ExtendSchema, Json, JoinSchema
  , Label(..), LeftJoinSchema, MaybeWrapSchema, ResolveCol, RowProxy(..)
  , labelText
  )

--------------------------------------------------------------------------------
-- 1. Core Indexed Types: Stage s s', Unified Sink s r, Query s r
--------------------------------------------------------------------------------

mergeCols :: Maybe [T.Text] -> Maybe [T.Text] -> Maybe [T.Text]
mergeCols (Just a) (Just b) = Just (a ++ b)
mergeCols _        _        = Nothing

-- | Report the static set of CSV column names referenced by a 'Query'
-- (@Nothing@ if the query inspects all columns, e.g. 'emitCsvAll').
queryNeededCols :: Query s r -> Maybe [T.Text]
queryNeededCols (Query (Stage _ sc _ _) (Sink _ _ _ _ _ skc)) = mergeCols sc skc

-- | A schema-indexed streaming transformation over 4,096-row 'BatchFrame's.
-- Tracks whether the stage is stateless (safe for multi-core parallel execution),
-- which input columns it references (enabling Polars-style projected SIMD CSV
-- scanning), and supports early short-circuiting (@Bool = False@).
data Stage (s :: [Type]) (s' :: [Type]) = forall st. Stage
  !Bool                                                        -- ^ stateless / parallel-safe?
  !(Maybe [T.Text])                                            -- ^ projected columns (Nothing = all)
  !st                                                          -- ^ initial cross-batch state
  !(st -> BatchFrame -> Either QueryError (st, BatchFrame, Bool))

-- | Identity morphism on streams.
{-# INLINE idStage #-}
idStage :: Stage s s
idStage = Stage True (Just []) () (\() bf -> Right ((), bf, True))

-- | Readable alias for 'idStage'.
{-# INLINE allRows #-}
allRows :: Stage s s
allRows = idStage

-- | Start a compile-time schema-checked pipeline:
-- @from \@CorridorLog ≫ keep (#interior_ft .> #exterior_ft) ≫ count@.
{-# INLINE from #-}
from :: forall s. Stage s s
from = idStage

-- | Start a gradual/untyped exploratory pipeline (every @#col@ resolves dynamically).
{-# INLINE fromAny #-}
fromAny :: Stage AnySchema AnySchema
fromAny = idStage

-- | Diagrammatic left-to-right composition of two schema-indexed stages.
composeStage :: Stage s1 s2 -> Stage s2 s3 -> Stage s1 s3
composeStage (Stage p1 c1 s10 step1) (Stage p2 c2 s20 step2) =
  Stage (p1 && p2) (mergeCols c1 c2) (s10, s20) $ \(!st1, !st2) bf -> do
    (st1', bf1, cont1) <- step1 st1 bf
    if maskNone (bfActive bf1)
      then Right ((st1', st2), bf1, cont1)
      else do
        (st2', bf2, cont2) <- step2 st2 bf1
        Right ((st1', st2'), bf2, cont1 && cont2)

instance Category Stage where
  {-# INLINE id #-}
  id = idStage
  {-# INLINE (.) #-}
  (.) = flip composeStage

instance Semigroup (Stage s s) where
  (<>) = composeStage

instance Monoid (Stage s s) where
  mempty = idStage

-- | Vectorized per-group accumulator: updates a dense array indexed by 0-based
-- group IDs assigned by 'RawKeyDict' (zero 'T.Text' allocation per row on CSV!).
data GroupAgg (s :: [Type]) r = forall gacc. GroupAgg
  !gacc                                                                      -- ^ empty group state
  !(BatchFrame -> Int -> VP.Vector Int -> Either QueryError (V.Vector gacc)) -- ^ per-batch dense reduction
  !(gacc -> gacc -> gacc)                                                    -- ^ associative merge across batches/cores
  !(gacc -> r)                                                               -- ^ finalize

instance Functor (GroupAgg s) where
  {-# INLINE fmap #-}
  fmap f (GroupAgg z bRed merge done) = GroupAgg z bRed merge (f . done)

instance Applicative (GroupAgg s) where
  {-# INLINE pure #-}
  pure r = GroupAgg () (\_ k _ -> Right (V.replicate k ())) (\() () -> ()) (\() -> r)
  {-# INLINE (<*>) #-}
  GroupAgg zf redF mergeF doneF <*> GroupAgg za redA mergeA doneA =
    GroupAgg (zf, za)
      (\bf k gids -> do
         vf <- redF bf k gids
         va <- redA bf k gids
         Right (V.zip vf va))
      (\(!f1, !a1) (!f2, !a2) -> (mergeF f1 f2, mergeA a1 a2))
      (\(!f, !a) -> doneF f (doneA a))

-- | Restrict a 'GroupAgg' to rows matching a 'MaskExpr'.
onGroupAgg :: MaskExpr s -> GroupAgg s r -> GroupAgg s r
onGroupAgg me (GroupAgg z red merge done) =
  GroupAgg z
    (\bf k gids -> do
       m <- evalMask me bf
       if maskNone m
         then Right (V.replicate k z)
         else red (bf { bfActive = m }) k gids)
    merge done

-- | A unified single-pass streaming terminal consumer with:
--
-- * associative state merge (single-pass 'Applicative'/'&&&' AND multi-core parallel!),
-- * an optional dense-array 'GroupAgg' kernel so the *exact same* 'Sink' runs at
--   full zero-allocation speed both top-level and inside @by #col (...)@!
data Sink (s :: [Type]) r = forall acc. Sink
  !acc                                          -- ^ initial accumulator
  !(acc -> BatchFrame -> Either QueryError acc) -- ^ ingest one 4,096-row batch
  !(acc -> acc -> acc)                          -- ^ associative parallel merge
  !(acc -> r)                                   -- ^ finalize
  !(Maybe (GroupAgg s r))                       -- ^ optional dense-array GROUP BY kernel
  !(Maybe [T.Text])                             -- ^ projected columns (Nothing = all)

instance Functor (Sink s) where
  {-# INLINE fmap #-}
  fmap f (Sink a0 step merge done mGA cols) = Sink a0 step merge (f . done) (fmap f <$> mGA) cols

instance Applicative (Sink s) where
  {-# INLINE pure #-}
  pure r = Sink () (\() _ -> Right ()) (\() () -> ()) (\() -> r) (Just (pure r)) (Just [])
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
         (mergeCols cF cA)

-- | Lawvere product pairing: run two independent sinks in ONE streaming pass!
-- Works both top-level AND inside @by #col (count &&& vwap #price #qty)@!
infixr 3 &&&
{-# INLINE (&&&) #-}
(&&&) :: Sink s a -> Sink s b -> Sink s (a, b)
s1 &&& s2 = (,) <$> s1 <*> s2

-- | Complete executable streaming query starting at schema @s@ and producing @r@.
-- Intermediate schema evolutions from @:=@, @mask@, @omit@, or @enrich@ are
-- existentially hidden so callers see clean @Query InputSchema Result@ types!
data Query (s :: [Type]) r = forall sMid. Query !(Stage s sMid) !(Sink sMid r)

instance Functor (Query s) where
  fmap f (Query st sk) = Query st (fmap f sk)

-- | Lift a 'Sink' directly into a 'Query' with the identity stage.
{-# INLINE sinkQuery #-}
sinkQuery :: Sink s r -> Query s r
sinkQuery = Query idStage

-- | Legacy RowProxy helper for @OverloadedRecordDot@ users.
{-# INLINE query #-}
query :: forall s r. (RowProxy s -> Query s r) -> Query s r
query f = f (RowProxy @s)

-- | Legacy untyped RowProxy helper.
{-# INLINE queryUntyped #-}
queryUntyped :: (RowProxy AnySchema -> Query AnySchema r) -> Query AnySchema r
queryUntyped f = f (RowProxy @AnySchema)

--------------------------------------------------------------------------------
-- 2. Plan-Time Configuration ('QueryPlan') & Batch-Effectful Layer ('StageM'/'SinkM')
--------------------------------------------------------------------------------

-- | Plan-time configuration reader: build a pure 'Query' from runtime config
-- (thresholds, reference tables, key sets) before streaming begins — zero
-- overhead inside the hot 4,096-row loop!
type QueryPlan env s r = env -> Query s r

{-# INLINE askPlan #-}
askPlan :: (env -> Query s r) -> QueryPlan env s r
askPlan = id

{-# INLINE runPlan #-}
runPlan :: env -> QueryPlan env s r -> Query s r
runPlan env qp = qp env

-- | A batch-level monadic streaming stage: pure vectorized loops inside each
-- 4,096-row batch, monadic effects @m@ at batch boundaries only.
data StageM m (s :: [Type]) (s' :: [Type]) = forall st. StageM
  !st
  !(st -> BatchFrame -> m (Either QueryError (st, BatchFrame, Bool)))

-- | A batch-level monadic streaming sink (e.g. streaming CSV/NDJSON directly to
-- a 'Handle' in constant memory).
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
liftStage (Stage _ _ st0 step) = StageM st0 (\st bf -> pure (step st bf))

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
      Right (st1', bf1, cont1) ->
        if maskNone (bfActive bf1)
          then pure (Right ((st1', st2), bf1, cont1))
          else do
            r2 <- step2 st2 bf1
            case r2 of
              Left err -> pure (Left err)
              Right (st2', bf2, cont2) ->
                pure (Right ((st1', st2'), bf2, cont1 && cont2))

-- | Transform each active 4,096-row batch in monad @m@.
mapBatchM :: Monad m => (BatchFrame -> m (Either QueryError BatchFrame)) -> StageM m s s
mapBatchM f = StageM () $ \() bf -> do
  res <- f bf
  pure $ case res of
    Left err  -> Left err
    Right bf' -> Right ((), bf', True)

-- | Observe each active 4,096-row batch for logging/metrics without modifying rows.
tapBatchM :: Monad m => (BatchFrame -> m ()) -> StageM m s s
tapBatchM f = StageM () $ \() bf -> do
  f bf
  pure (Right ((), bf, True))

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

-- | Filter rows by a vectorized bitmask predicate ('MaskExpr'):
-- @keep (#interior_ft .> #exterior_ft ∧ has #explorer)@.
keep :: MaskExpr s -> Stage s s
keep me = Stage True (Just (exprCols me)) () $ \() bf ->
  if maskNone (bfActive bf)
    then Right ((), bf, True)
    else case me of
      MPredInt64 (EColInt64 name) p -> do
        (m, mv) <- evalInt64MaskCaching name p bf
        let !der' = case mv of
                      Just v  -> HM.insert name (ColInt64 v) (bfDerived bf)
                      Nothing -> bfDerived bf
        Right ((), bf { bfActive = maskAnd (bfActive bf) m, bfDerived = der' }, True)
      _ -> do
        m <- evalMask me bf
        Right ((), bf { bfActive = maskAnd (bfActive bf) m }, True)

-- | SQL-style alias for 'keep'.
where_ :: MaskExpr s -> Stage s s
where_ = keep

-- | Optics-style alias for 'keep'.
filtered :: MaskExpr s -> Stage s s
filtered = keep

-- | Keep only rows where the named column is non-null / non-empty.
nonNull :: Expr s a -> Stage s s
nonNull e = case directColName e of
  Just n  -> keep (MNonEmpty n)
  Nothing -> idStage

-- | Keep only the first @k@ active rows across batches and short-circuit immediately!
taking :: Int -> Stage s s
taking k0 = Stage False (Just []) (max 0 k0) $ \remK bf ->
  if remK <= 0
    then Right (0, bf { bfActive = maskFalse (bfLen bf) }, False)
    else
      let !act = bfActive bf
          !cnt = maskCount act
      in if cnt <= remK
           then let !rem' = remK - cnt
                in Right (rem', bf, rem' > 0)
           else let !m' = takeFirstKMask remK act
                in Right (0, bf { bfActive = m' }, False)

-- | Drop the first @k@ active rows across batches.
dropping :: Int -> Stage s s
dropping k0 = Stage False (Just []) (max 0 k0) $ \remDrop bf ->
  if remDrop <= 0
    then Right (0, bf, True)
    else
      let !act = bfActive bf
          !cnt = maskCount act
      in if cnt <= remDrop
           then Right (remDrop - cnt, bf { bfActive = maskFalse (bfLen bf) }, True)
           else let !dropM = takeFirstKMask remDrop act
                    !keepM = maskAndNot act dropM
                in Right (0, bf { bfActive = keepM }, True)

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

instance BindColVal Double where
  bindExprStage name expr =
    let !req = Just (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan s0 step) ->
        Stage False req s0 $ \st bf -> do
          (st', v) <- runSingleBatchPrimScan tag src st step bf 0.0
          Right (st', bf { bfDerived = HM.insert name (ColDouble v) (bfDerived bf) }, True)
      EScanSeg tag me src (StatefulScan s0 step) ->
        Stage False req s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', v) <- runSingleBatchSegPrimScan tag bMask src st step bf 0.0
          Right (st', bf { bfDerived = HM.insert name (ColDouble v) (bfDerived bf) }, True)
      EScanRst tag kExpr src (StatefulScan s0 stepS) ->
        case changed of
          StatefulScan c0 stepC ->
            Stage False req (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', v) <- runSingleBatchSegPrimScan tag bMask src stS stepS bf 0.0
              Right ((stC', stS'), bf { bfDerived = HM.insert name (ColDouble v) (bfDerived bf) }, True)
      _ ->
        Stage True req () $ \() bf -> do
          v <- evalDouble expr bf
          Right ((), bf { bfDerived = HM.insert name (ColDouble v) (bfDerived bf) }, True)

instance BindColVal Int64 where
  bindExprStage name expr =
    let !req = Just (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan s0 step) ->
        Stage False req s0 $ \st bf -> do
          (st', v) <- runSingleBatchPrimScan tag src st step bf 0
          Right (st', bf { bfDerived = HM.insert name (ColInt64 v) (bfDerived bf) }, True)
      EScanSeg tag me src (StatefulScan s0 step) ->
        Stage False req s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', v) <- runSingleBatchSegPrimScan tag bMask src st step bf 0
          Right (st', bf { bfDerived = HM.insert name (ColInt64 v) (bfDerived bf) }, True)
      EScanRst tag kExpr src (StatefulScan s0 stepS) ->
        case changed of
          StatefulScan c0 stepC ->
            Stage False req (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', v) <- runSingleBatchSegPrimScan tag bMask src stS stepS bf 0
              Right ((stC', stS'), bf { bfDerived = HM.insert name (ColInt64 v) (bfDerived bf) }, True)
      _ ->
        Stage True req () $ \() bf -> do
          v <- evalInt64 expr bf
          Right ((), bf { bfDerived = HM.insert name (ColInt64 v) (bfDerived bf) }, True)

instance BindColVal T.Text where
  bindExprStage name expr = Stage True (Just (exprCols expr)) () $ \() bf -> do
    v <- evalText expr bf
    Right ((), bf { bfDerived = HM.insert name (ColText v) (bfDerived bf) }, True)

instance BindColVal Bool where
  bindExprStage name expr =
    let !req = Just (exprCols expr)
    in case expr of
      EScan tag src (StatefulScan s0 step) ->
        Stage False req s0 $ \st bf -> do
          (st', m) <- runSingleBatchBoolScan tag src st step bf
          Right (st', bf { bfDerived = HM.insert name (ColBool m) (bfDerived bf) }, True)
      EScanSeg tag me src (StatefulScan s0 step) ->
        Stage False req s0 $ \st bf -> do
          bMask <- evalMask me bf
          (st', m) <- runSingleBatchSegBoolScan tag bMask src st step bf
          Right (st', bf { bfDerived = HM.insert name (ColBool m) (bfDerived bf) }, True)
      EScanRst tag kExpr src (StatefulScan s0 stepS) ->
        case changed of
          StatefulScan c0 stepC ->
            Stage False req (c0, s0) $ \(!stC, !stS) bf -> do
              kv <- evalText kExpr bf
              let (!stC', !bMask) = runBoolOnBoxed (bfActive bf) kv stC stepC
              (stS', m) <- runSingleBatchSegBoolScan tag bMask src stS stepS bf
              Right ((stC', stS'), bf { bfDerived = HM.insert name (ColBool m) (bfDerived bf) }, True)
      _ ->
        Stage True req () $ \() bf -> do
          m <- evalMask expr bf
          Right ((), bf { bfDerived = HM.insert name (ColBool m) (bfDerived bf) }, True)

-- Legacy untyped column derivation & scan helpers
withDouble :: T.Text -> Expr s Double -> Stage s s
withDouble = bindExprStage

withInt64 :: T.Text -> Expr s Int64 -> Stage s s
withInt64 = bindExprStage

withText :: T.Text -> Expr s T.Text -> Stage s s
withText = bindExprStage

withMask :: T.Text -> MaskExpr s -> Stage s s
withMask = bindExprStage

scanDouble :: T.Text -> Expr s Double -> StatefulScan Double Double -> Stage s s
scanDouble name expr sc = bindExprStage name (EScan SITDouble expr sc)

scanInt64 :: T.Text -> Expr s Int64 -> StatefulScan Int64 Int64 -> Stage s s
scanInt64 name expr sc = bindExprStage name (EScan SITInt64 expr sc)

scanSegmentedDouble :: T.Text -> Expr s T.Text -> Expr s Double -> StatefulScan (Bool, Double) Double -> Stage s s
scanSegmentedDouble name keyExpr valExpr sc = bindExprStage name (EScanRst SITDouble keyExpr valExpr sc)

--------------------------------------------------------------------------------
-- 7. Optic Setters ('%~', '.~', 'over', 'set', 'omit', 'amend')
--------------------------------------------------------------------------------

-- | Column types that support in-place optic modification ('%~' / '.~') while
-- preserving all untouched columns as zero-copy raw bytes under 'emitCsvAll'.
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

-- | Optic over-setter: @#price %~ (* 1.05)@ or @#temp_c %~ subtract 5.0@.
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

-- | Readable named alias for '(%~)': @over #price (* 1.05)@.
{-# INLINE over #-}
over :: (KnownSymbol name, ResolveCol name s a, SettableCol a)
     => Label name -> (a -> a) -> Stage s s
over = (%~)

-- | Readable named alias for '(.~)': @set #currency "EUR"@.
{-# INLINE set #-}
set :: (KnownSymbol name, ResolveCol name s a, SettableCol a)
    => Label name -> a -> Stage s s
set = (.~)

-- | Schema-shrinking column projection: removes @#col@ both at runtime and from
-- the compile-time schema ('DropSchema') so downstream references fail to compile!
{-# INLINE omit #-}
omit :: KnownSymbol name => Label name -> Stage s (DropSchema name s)
omit lbl =
  let !name = labelText lbl
  in Stage True (Just []) () $ \() bf ->
       Right ((), bf { bfDropped = HM.insert name () (bfDropped bf)
                     , bfDerived = HM.delete name (bfDerived bf) }, True)

-- | Legacy untyped drop column helper.
dropCol :: T.Text -> Stage s s
dropCol name = Stage True (Just []) () $ \() bf ->
  Right ((), bf { bfDropped = HM.insert name () (bfDropped bf)
                , bfDerived = HM.delete name (bfDerived bf) }, True)

-- | Compose a list of schema-preserving optic edits in sequence:
--
-- @
-- amend
--   [ #impossible ↓ (#temp_c %~ subtract 5.0)
--   , #status .~ "surveyed"
--   ]
-- @
{-# INLINE amend #-}
amend :: [Stage s s] -> Stage s s
amend = mconcat

overDouble :: T.Text -> (Double -> Double) -> Stage s s
overDouble name f = Stage True (Just [name]) () $ \() bf -> do
  v <- readColDouble name bf
  Right ((), bf { bfDerived = HM.insert name (ColDouble (VP.map f v)) (bfDerived bf) }, True)

overInt64 :: T.Text -> (Int64 -> Int64) -> Stage s s
overInt64 name f = Stage True (Just [name]) () $ \() bf -> do
  v <- readColInt64 name bf
  Right ((), bf { bfDerived = HM.insert name (ColInt64 (VP.map f v)) (bfDerived bf) }, True)

overText :: T.Text -> (T.Text -> T.Text) -> Stage s s
overText name f = Stage True (Just [name]) () $ \() bf -> do
  v <- readColText name bf
  Right ((), bf { bfDerived = HM.insert name (ColText (V.map f v)) (bfDerived bf) }, True)

setDouble :: T.Text -> Double -> Stage s s
setDouble name c = Stage True (Just []) () $ \() bf ->
  Right ((), bf { bfDerived = HM.insert name (ColDouble (VP.replicate (bfLen bf) c)) (bfDerived bf) }, True)

setInt64 :: T.Text -> Int64 -> Stage s s
setInt64 name c = Stage True (Just []) () $ \() bf ->
  Right ((), bf { bfDerived = HM.insert name (ColInt64 (VP.replicate (bfLen bf) c)) (bfDerived bf) }, True)

setText :: T.Text -> T.Text -> Stage s s
setText name c = Stage True (Just []) () $ \() bf ->
  Right ((), bf { bfDerived = HM.insert name (ColText (V.replicate (bfLen bf) c)) (bfDerived bf) }, True)

--------------------------------------------------------------------------------
-- 8. Subobject Restriction ('Restrictable', '↓', 'on', 'split', 'branch')
--------------------------------------------------------------------------------

-- | Restrict a consumer or schema-preserving setter to the subobject selected by
-- a 'MaskExpr':
--
-- * On a 'Sink': @#iex ↓ (count &&& vwap #price #qty)@ (preserves 'GroupAgg'!)
-- * On a 'Stage s s': @#iex ↓ (#price %~ (* 1.05))@ — modifies ONLY rows where
--   @#iex@ holds, leaving all other active rows untouched!
-- * On a 'SinkM': @#iex ↓ writeCsvHandle h [...]@
class Restrictable s t | t -> s where
  on :: MaskExpr s -> t -> t

-- | Unicode subobject restriction operator. Binds tighter than '&&&' so
-- @#big ↓ stats &&& neg #big ↓ stats@ parses cleanly with zero outer parens!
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
      merge done (onGroupAgg me <$> mGA) (mergeCols (Just (exprCols me)) cols)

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
  on me (Stage isStateless sc st0 step) =
    Stage isStateless (mergeCols (Just (exprCols me)) sc) st0 $ \st bf ->
      let !allAct = bfActive bf
      in if maskNone allAct
           then Right (st, bf, True)
           else do
             m <- evalMask me bf
             if maskNone m
               then Right (st, bf, True)
               else do
                 let !bfSub = bf { bfActive = m }
                 (st', bfSub', cont) <- step st bfSub
                 let !elseMask = maskAndNot allAct m
                     !bfElse   = bf { bfActive = elseMask }
                 blended <- blendDerivedMap m bfElse (bfDerived bf) (bfDerived bfSub')
                 Right (st', bf { bfDerived = blended }, cont)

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

-- | Run the *same* 'Sink' on both sides of a boolean 'MaskExpr' in ONE pass!
-- Works both top-level and inside @by #col (split #big (count &&& mean #temp_c))@!
{-# INLINE split #-}
split :: MaskExpr s -> Sink s r -> Sink s (r, r)
split me s = (me ↓ s) &&& (neg me ↓ s)

-- | Run two different 'Sink's on the true and false partitions of a 'MaskExpr'
-- in ONE streaming pass!
{-# INLINE branch #-}
branch :: MaskExpr s -> Sink s a -> Sink s b -> Sink s (a, b)
branch me s1 s2 = (me ↓ s1) &&& (neg me ↓ s2)

-- | Legacy alias for 'branch'.
{-# INLINE partitionBy #-}
partitionBy :: MaskExpr s -> Sink s a -> Sink s b -> Sink s (a, b)
partitionBy = branch

--------------------------------------------------------------------------------
-- 9. Schema-Typed O(1) Hash Joins ('enrich' / '⋈', 'attach' / '⟕', 'Pick')
--------------------------------------------------------------------------------

-- | Schema-typed O(1) hash **inner join** (Prism): filters to matching rows and
-- adds every non-key column of @RefTable key right@ into the compile-time schema!
--
-- @
-- from \@BabelStream
--   ≫ #hex_id ⋈ catalog
--   ≫ by #shelf (count &&& mean #coherent)
-- @
enrich
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key -> RefTable key right -> Stage s (JoinSchema key s right)
enrich lbl rt =
  let !kName  = labelText lbl
      !colMap = [(c, c) | c <- rtNames rt]
  in Stage True (Just [kName]) () $ \() bf -> do
       bf' <- applyInnerJoin rt kName colMap bf
       Right ((), bf', True)

-- | Relational inner join operator (Unicode bowtie). Binds tighter than '≫' so
-- @from \@Babel ≫ #hex_id ⋈ catalog ≫ ...@ needs zero parens!
infix 2 ⋈
{-# INLINE (⋈) #-}
(⋈) :: (KnownSymbol key, ResolveCol key s T.Text)
    => Label key -> RefTable key right -> Stage s (JoinSchema key s right)
(⋈) = enrich

-- | Schema-typed O(1) hash **left join** (Lens): keeps all active rows and adds
-- every non-key column of @RefTable key right@ wrapped in 'Maybe'!
attach
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key -> RefTable key right -> Stage s (LeftJoinSchema key s right)
attach lbl rt =
  let !kName  = labelText lbl
      !colMap = [(c, c) | c <- rtNames rt]
  in Stage True (Just [kName]) () $ \() bf -> do
       bf' <- applyLeftJoin rt kName colMap bf
       Right ((), bf', True)

-- | Relational left outer join operator.
infix 2 ⟕
{-# INLINE (⟕) #-}
(⟕) :: (KnownSymbol key, ResolveCol key s T.Text)
    => Label key -> RefTable key right -> Stage s (LeftJoinSchema key s right)
(⟕) = attach

-- | Typed column picker for selective/aliased joins:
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
  in Stage True (Just [kName]) () $ \() bf -> do
       bf' <- applyInnerJoin rt kName colMap bf
       Right ((), bf', True)

-- | Left join attaching only the columns specified in 'Pick' (wrapped in 'Maybe').
attachWith
  :: (KnownSymbol key, ResolveCol key s T.Text)
  => Label key -> RefTable key right -> Pick right picked -> Stage s (AppendSchema (MaybeWrapSchema picked) s)
attachWith lbl rt (Pick colMap) =
  let !kName = labelText lbl
  in Stage True (Just [kName]) () $ \() bf -> do
       bf' <- applyLeftJoin rt kName colMap bf
       Right ((), bf', True)

-- Legacy untyped join helpers
semiJoin :: Expr s T.Text -> RefTable key right -> Stage s s
semiJoin keyExpr rt = Stage True (Just (exprCols keyExpr)) () $ \() bf ->
  if maskNone (bfActive bf)
    then Right ((), bf, True)
    else case directColName keyExpr of
      Just colName -> do
        m <- probeSemiMask rt colName bf
        Right ((), bf { bfActive = maskAnd (bfActive bf) m }, True)
      Nothing -> do
        tv <- evalText keyExpr bf
        let !tmpBf = bf { bfDerived = HM.insert "__join_key__" (ColText tv) (bfDerived bf) }
        m <- probeSemiMask rt "__join_key__" tmpBf
        Right ((), bf { bfActive = maskAnd (bfActive bf) m }, True)

antiJoin :: Expr s T.Text -> RefTable key right -> Stage s s
antiJoin keyExpr rt = Stage True (Just (exprCols keyExpr)) () $ \() bf ->
  if maskNone (bfActive bf)
    then Right ((), bf, True)
    else case directColName keyExpr of
      Just colName -> do
        m <- probeSemiMask rt colName bf
        Right ((), bf { bfActive = maskAndNot (bfActive bf) m }, True)
      Nothing -> do
        tv <- evalText keyExpr bf
        let !tmpBf = bf { bfDerived = HM.insert "__join_key__" (ColText tv) (bfDerived bf) }
        m <- probeSemiMask rt "__join_key__" tmpBf
        Right ((), bf { bfActive = maskAndNot (bfActive bf) m }, True)

innerJoin :: Expr s T.Text -> RefTable key right -> [(T.Text, T.Text)] -> Stage s s
innerJoin keyExpr rt colMap = Stage True (Just (exprCols keyExpr)) () $ \() bf ->
  if maskNone (bfActive bf)
    then Right ((), bf, True)
    else case directColName keyExpr of
      Just colName -> do
        bf' <- applyInnerJoin rt colName colMap bf
        Right ((), bf', True)
      Nothing -> do
        tv <- evalText keyExpr bf
        let !tmpBf = bf { bfDerived = HM.insert "__join_key__" (ColText tv) (bfDerived bf) }
        bf' <- applyInnerJoin rt "__join_key__" colMap tmpBf
        Right ((), bf' { bfDerived = HM.delete "__join_key__" (bfDerived bf') }, True)

leftJoin :: Expr s T.Text -> RefTable key right -> [(T.Text, T.Text)] -> Stage s s
leftJoin keyExpr rt colMap = Stage True (Just (exprCols keyExpr)) () $ \() bf ->
  if maskNone (bfActive bf)
    then Right ((), bf, True)
    else case directColName keyExpr of
      Just colName -> do
        bf' <- applyLeftJoin rt colName colMap bf
        Right ((), bf', True)
      Nothing -> do
        tv <- evalText keyExpr bf
        let !tmpBf = bf { bfDerived = HM.insert "__join_key__" (ColText tv) (bfDerived bf) }
        bf' <- applyLeftJoin rt "__join_key__" colMap tmpBf
        Right ((), bf' { bfDerived = HM.delete "__join_key__" (bfDerived bf') }, True)

--------------------------------------------------------------------------------
-- 10. Nested JSON Object Lens ('zoom')
--------------------------------------------------------------------------------

-- | Focus a sub-query into a nested JSON object column (works on NDJSON
-- documents AND JSON-encoded CSV cells, and composes arbitrarily deep!):
--
-- @
-- from \@CorridorLog
--   ≫ zoom #footnote (keep (#depth .> 2) ≫ by #author count)
-- @
zoom
  :: (KnownSymbol name, ResolveCol name s (Json nested))
  => Label name -> Query nested r -> Query s r
zoom lbl (Query (Stage isStateless _ st0 stepStage) (Sink a0 stepSink mergeSink doneSink mGA _)) =
  let !seg = labelText lbl
      !zStage = Stage isStateless Nothing st0 $ \st bf -> stepStage st (zoomBatchFrame seg bf)
      !zSink  = Sink a0 stepSink mergeSink doneSink mGA Nothing
  in Query zStage zSink

--------------------------------------------------------------------------------
-- 11. Unified Single-Pass Sinks (Flat Vectorized + Dense GroupAgg!)
--------------------------------------------------------------------------------

-- | Active row count via hardware @POPCNT@ (flat AND grouped!).
count :: Sink s Int
count = Sink 0
  (\acc bf -> Right (acc + maskCount (bfActive bf)))
  (+) id (Just gCount) (Just [])

-- | Count rows matching a 'MaskExpr'.
countWhere :: MaskExpr s -> Sink s Int
countWhere me = Sink 0
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         m <- evalMask me bf
         Right (acc + maskCount m))
  (+) id (Just (gCountWhere me)) (Just (exprCols me))

-- | Fraction of active rows matching a 'MaskExpr' (in @[0, 1]@).
rate :: MaskExpr s -> Sink s Double
rate me =
  (\hit tot -> if tot == 0 then 0.0 else fromIntegral hit / fromIntegral tot)
    <$> countWhere me <*> count

-- | Sum of a @Double@ expression across active rows (flat AND grouped!).
sumOf :: Expr s Double -> Sink s Double
sumOf expr = Sink 0.0
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (acc + maskSumDouble (bfActive bf) v))
  (+) id (Just (gSum expr)) (Just (exprCols expr))

-- | Masked sum of a @Double@ expression where @me@ holds.
sumWhere :: MaskExpr s -> Expr s Double -> Sink s Double
sumWhere me expr = me ↓ sumOf expr

-- | Sum of an @Int64@ expression across active rows (flat AND grouped!).
sumInt64Of :: Expr s Int64 -> Sink s Int64
sumInt64Of expr = Sink 0
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalInt64 expr bf
         Right (acc + maskSumInt64 (bfActive bf) v))
  (+) id (Just (gSumInt64 expr)) (Just (exprCols expr))

-- | Arithmetic mean of a @Double@ expression (flat AND grouped!).
mean :: Expr s Double -> Sink s (Maybe Double)
mean expr =
  (\s n -> if n == 0 then Nothing else Just (s / fromIntegral n))
    <$> sumOf expr <*> count

-- | Legacy alias for 'mean'.
meanOf :: Expr s Double -> Sink s (Maybe Double)
meanOf = mean

-- | Masked mean where @me@ holds.
meanWhere :: MaskExpr s -> Expr s Double -> Sink s (Maybe Double)
meanWhere me expr = me ↓ mean expr

-- | Parallel Chan-Welford sample variance (exact merge across batches/cores!).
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
  Nothing (Just (exprCols expr))
  where
    mergeWelford (0, _, _) b = b
    mergeWelford a (0, _, _) = a
    mergeWelford (!nA, !muA, !m2A) (!nB, !muB, !m2B) =
      let !n   = nA + nB
          !del = muB - muA
          !mu  = muA + del * (fromIntegral nB / fromIntegral n)
          !m2  = m2A + m2B + del * del * (fromIntegral nA * fromIntegral nB / fromIntegral n)
      in (n, mu, m2)

varianceOf :: Expr s Double -> Sink s (Maybe Double)
varianceOf = variance

-- | Sample standard deviation (square root of 'variance').
stdDev :: Expr s Double -> Sink s (Maybe Double)
stdDev expr = fmap sqrt <$> variance expr

stdDevOf :: Expr s Double -> Sink s (Maybe Double)
stdDevOf = stdDev

-- | Minimum of a @Double@ expression (flat AND grouped!).
minOf :: Expr s Double -> Sink s (Maybe Double)
minOf expr = Sink Nothing
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (mergeMin acc (maskMinDouble (bfActive bf) v)))
  mergeMin id (Just (gMin expr)) (Just (exprCols expr))
  where
    mergeMin Nothing  b        = b
    mergeMin a        Nothing  = a
    mergeMin (Just a) (Just b) = Just (min a b)

-- | Maximum of a @Double@ expression (flat AND grouped!).
maxOf :: Expr s Double -> Sink s (Maybe Double)
maxOf expr = Sink Nothing
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (mergeMax acc (maskMaxDouble (bfActive bf) v)))
  mergeMax id (Just (gMax expr)) (Just (exprCols expr))
  where
    mergeMax Nothing  b        = b
    mergeMax a        Nothing  = a
    mergeMax (Just a) (Just b) = Just (max a b)

-- | Volume-Weighted Average Price via masked inner product ('maskDotDoubleInt64'):
-- @(+/ px * qty) / (+/ qty)@ in ONE pass — works identically top-level AND inside @by@!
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
  (Just (exprCols pxExpr ++ exprCols qtyExpr))

-- | Legacy alias for 'vwap'.
vwapOf :: Expr s Double -> Expr s Int64 -> Sink s (Maybe Double)
vwapOf = vwap

-- | Masked VWAP over rows matching @me@.
vwapWhere :: MaskExpr s -> Expr s Double -> Expr s Int64 -> Sink s (Maybe Double)
vwapWhere me pxExpr qtyExpr = me ↓ vwap pxExpr qtyExpr

-- | Top-@k@ largest @Double@ values across active rows.
topK :: Int -> Expr s Double -> Sink s [Double]
topK k expr = Sink []
  (\acc bf ->
     if k <= 0 || maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         let !comp = VP.toList (maskCompressPrim (bfActive bf) v)
         Right (take k (sortBy (\a b -> compare (Down a) (Down b)) (acc ++ comp))))
  (\a b -> take k (sortBy (\x y -> compare (Down x) (Down y)) (a ++ b)))
  id Nothing (Just (exprCols expr))

topKOf :: Int -> Expr s Double -> Sink s [Double]
topKOf = topK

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
  id Nothing (Just (exprCols expr))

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
  id Nothing (Just (exprCols expr))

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
  id Nothing (Just (exprCols expr))

-- | Collect active values into an unboxed 'VP.Vector Double' (APL compress across batches!).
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
  Nothing (Just (exprCols expr))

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
  Nothing (Just (exprCols expr))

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
  Nothing (Just (exprCols expr))

-- | APL @m / e@ across the stream: compress values matching @me@ into an unboxed vector.
compressDouble :: MaskExpr s -> Expr s Double -> Sink s (VP.Vector Double)
compressDouble me expr = me ↓ vectorDouble expr

--------------------------------------------------------------------------------
-- 12. Fast Raw-Byte Hash GROUP BY ('by', 'byHash', 'countBy')
--------------------------------------------------------------------------------

-- | Single-pass vectorized raw-byte hash @GROUP BY@ into an ordered 'M.Map'.
-- Accepts **any** 'Sink' @s r@ directly:
--
-- @
-- by #symbol (count &&& vwap #price #qty)
-- by #hallway (split #impossible (count &&& mean #temp_c))
-- @
--
-- Automatically uses the zero-allocation dense-array 'GroupAgg' kernel whenever
-- available (every built-in aggregation, '&&&', '↓', 'split', 'Functor', 'Applicative'),
-- and falls back seamlessly to per-group bitmask slicing for nested @by@ or custom sinks!
by :: Expr s T.Text -> Sink s r -> Sink s (M.Map T.Text r)
by keyExpr sink = M.fromList . HM.toList <$> byHash keyExpr sink

-- | Single-pass vectorized raw-byte hash @GROUP BY@ into a 'HM.HashMap'.
byHash :: Expr s T.Text -> Sink s r -> Sink s (HM.HashMap T.Text r)
byHash keyExpr (Sink a0 stepS mergeS doneS mGA skCols) =
  let !allCols = mergeCols (Just (exprCols keyExpr)) skCols
      finalizeMap fn = HM.foldlWithKey' (\m k v -> HM.insert (TE.decodeUtf8 (SBS.fromShort k)) (fn v) m) HM.empty
  in case mGA of
    Just (GroupAgg _ batchReduce mergeG doneG) ->
      Sink HM.empty stepBatch (HM.unionWith mergeG) (finalizeMap doneG) Nothing allCols
      where
        stepBatch !accMap bf
          | maskNone (bfActive bf) = Right accMap
          | otherwise = do
              (keysVec, gidsVec) <- computeBatchGroupsShort keyExpr bf
              let !numG = V.length keysVec
              if numG == 0
                then Right accMap
                else do
                  let !bfM = case bfMemo bf of
                               Just _  -> bf
                               Nothing -> attachBatchMemo bf
                  perGroup <- batchReduce bfM numG gidsVec
                  let mergeInto !m !i
                        | i >= numG = m
                        | otherwise =
                            let !k = V.unsafeIndex keysVec i
                                !g = V.unsafeIndex perGroup i
                            in mergeInto (HM.insertWith (flip mergeG) k g m) (i + 1)
                  Right (mergeInto accMap 0)
    Nothing ->
      -- General fallback (supports nested `by #a (by #b count)`, `variance`, `topK`, etc.)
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

-- Built-in vectorized GroupAgg primitives (also exported for legacy compatibility)

{-# INLINE gPair #-}
gPair :: GroupAgg s a -> GroupAgg s b -> GroupAgg s (a, b)
gPair a b = (,) <$> a <*> b

gCount :: GroupAgg s Int
gCount = GroupAgg 0
  (\bf k gids -> Right $ runST $ do
     mv <- VPM.replicate k (0 :: Int)
     let !(Mask _ ws) = bfActive bf
         !nw = VP.length ws
         goW !wIdx
           | wIdx >= nw = V.generateM k (VPM.unsafeRead mv)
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
  (+) id

gCountWhere :: MaskExpr s -> GroupAgg s Int
gCountWhere me = GroupAgg 0
  (\bf k gids -> do
     Mask _ ws <- evalMask me bf
     Right $ runST $ do
       mv <- VPM.replicate k (0 :: Int)
       let !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = V.generateM k (VPM.unsafeRead mv)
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
  (+) id

gRate :: MaskExpr s -> GroupAgg s Double
gRate me =
  (\hit tot -> if tot == 0 then 0.0 else fromIntegral hit / fromIntegral tot)
    <$> gCountWhere me <*> gCount

gSum :: Expr s Double -> GroupAgg s Double
gSum expr = GroupAgg 0.0
  (\bf k gids -> do
     vals <- evalDouble expr bf
     Right $ runST $ do
       mv <- VPM.replicate k (0.0 :: Double)
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = V.generateM k (VPM.unsafeRead mv)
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
  (+) id

gSumInt64 :: Expr s Int64 -> GroupAgg s Int64
gSumInt64 expr = GroupAgg (0 :: Int64)
  (\bf k gids -> do
     vals <- evalInt64 expr bf
     Right $ runST $ do
       mv <- VPM.replicate k (0 :: Int64)
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = V.generateM k (VPM.unsafeRead mv)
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
  (+) id

gMean :: Expr s Double -> GroupAgg s (Maybe Double)
gMean expr =
  (\s n -> if n == 0 then Nothing else Just (s / fromIntegral n))
    <$> gSum expr <*> gCount

gVwap :: Expr s Double -> Expr s Int64 -> GroupAgg s (Maybe Double)
gVwap pxExpr qtyExpr = GroupAgg (0.0 :: Double, 0 :: Int64)
  (\bf k gids -> do
     pxs  <- evalDouble pxExpr bf
     qtys <- evalInt64 qtyExpr bf
     Right $ runST $ do
       mNum <- VPM.replicate k (0.0 :: Double)
       mDen <- VPM.replicate k (0 :: Int64)
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = V.generateM k (\i -> (,) <$> VPM.unsafeRead mNum i <*> VPM.unsafeRead mDen i)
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
  (\(!n1, !d1) (!n2, !d2) -> (n1 + n2, d1 + d2))
  (\(num, den) -> if den == 0 then Nothing else Just (num / fromIntegral den))

gMin :: Expr s Double -> GroupAgg s (Maybe Double)
gMin expr = GroupAgg Nothing
  (\bf k gids -> do
     vals <- evalDouble expr bf
     Right $ runST $ do
       mv <- VM.replicate k (Nothing :: Maybe Double)
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = V.unsafeFreeze mv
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
                           VM.unsafeWrite mv gid (Just (maybe x (min x) cur))
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0)
  (\a b -> case (a, b) of (Nothing, y) -> y; (x, Nothing) -> x; (Just x, Just y) -> Just (min x y))
  id

gMax :: Expr s Double -> GroupAgg s (Maybe Double)
gMax expr = GroupAgg Nothing
  (\bf k gids -> do
     vals <- evalDouble expr bf
     Right $ runST $ do
       mv <- VM.replicate k (Nothing :: Maybe Double)
       let !(Mask _ ws) = bfActive bf
           !nw = VP.length ws
           goW !wIdx
             | wIdx >= nw = V.unsafeFreeze mv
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
                           VM.unsafeWrite mv gid (Just (maybe x (max x) cur))
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0)
  (\a b -> case (a, b) of (Nothing, y) -> y; (x, Nothing) -> x; (Just x, Just y) -> Just (max x y))
  id

--------------------------------------------------------------------------------
-- 13. Streaming CSV & NDJSON Emitters (bare #labels, `as`, `.=`, Handle IO)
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

-- | Emit active rows as RFC 4180 CSV using @talos-csv@'s SIMD + Ryu encoder.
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
       Nothing (Just (concatMap outColCols cols))

emitCsv :: [OutCol s] -> Sink s BS.ByteString
emitCsv = toCsv

-- | Stream active rows as RFC 4180 CSV directly to a 'Handle' in constant memory!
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

-- | Optic-setter CSV emitter: streams out EVERY non-dropped column, passing
-- untouched CSV columns straight through as raw bytes without parsing or
-- re-escaping, and encoding only columns modified by @%~@/@.~@/@:=@!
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
  Nothing Nothing

emitEditedCsv :: Sink s BS.ByteString
emitEditedCsv = emitCsvAll

-- | Emit active rows as NDJSON (cross-format: stream CSV -> NDJSON or NDJSON -> NDJSON!).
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
  Nothing (Just (concatMap outColCols cols))

emitNdjson :: [OutCol s] -> Sink s BS.ByteString
emitNdjson = toNdjson

-- | Stream active rows as NDJSON directly to a 'Handle' in constant memory!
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

-- | Execute a pure 'Query' over a list of 4,096-row 'BatchFrame's, honoring
-- early short-circuiting from 'taking'.
runBatches :: Query s r -> [BatchFrame] -> Either QueryError r
runBatches (Query (Stage _ _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) batches =
  go st0 acc0 batches
  where
    go !_ !acc [] = Right (doneSink acc)
    go !st !acc (bf:rest) = do
      (st', bf', cont) <- stepStage st bf
      !acc' <- if maskNone (bfActive bf')
                 then Right acc
                 else stepSink acc (attachBatchMemo bf')
      if cont
        then go st' acc' rest
        else Right (doneSink acc')

-- | Execute a monadic 'QueryM' over a list of 4,096-row 'BatchFrame's.
runBatchesM :: Monad m => QueryM m s r -> [BatchFrame] -> m (Either QueryError r)
runBatchesM (QueryM (StageM st0 stepStage) (SinkM acc0 stepSink doneSink)) batches =
  go st0 acc0 batches
  where
    go !_ !acc [] = Right <$> doneSink acc
    go !st !acc (bf:rest) = do
      rSt <- stepStage st bf
      case rSt of
        Left err -> pure (Left err)
        Right (st', bf', cont) -> do
          rAcc <- if maskNone (bfActive bf')
                    then pure (Right acc)
                    else stepSink acc bf'
          case rAcc of
            Left err   -> pure (Left err)
            Right acc' ->
              if cont
                then go st' acc' rest
                else Right <$> doneSink acc'
