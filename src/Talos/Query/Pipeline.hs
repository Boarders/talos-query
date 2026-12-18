{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE FunctionalDependencies #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | Lawvere-style left-to-right diagrammatic query pipelines ('Stage', 'Sink',
-- 'Query'), multi-output fan-out ('&&&', 'partitionBy'), optic setters
-- ('overDouble', 'setText', 'dropCol'), APL masked reductions, fast raw-byte
-- hash @GROUP BY@ ('by'), and streaming CSV/NDJSON emitters.
module Talos.Query.Pipeline
  ( -- * Diagrammatic composition ('Pipe', '≫', '|>')
    Pipe(..)
  , (≫)
  , (|>)
  , Stage(..)
  , Sink(..)
  , Query(..)
  , query
  , queryUntyped
  , idStage
  , allRows
  , sinkQuery
    -- * Filtering, windowing & derived columns
  , where_
  , filtered
  , nonNull
  , taking
  , dropping
  , withDouble
  , withInt64
  , withText
  , withMask
    -- * Stateful streaming Mealy scans across batches
  , scanDouble
  , scanInt64
  , scanSegmentedDouble
    -- * Optic setters (preserve untouched columns verbatim as raw bytes!)
  , overDouble
  , overInt64
  , overText
  , setDouble
  , setInt64
  , setText
  , dropCol
    -- * Streaming O(1) hash-lookup joins
  , semiJoin
  , antiJoin
  , innerJoin
  , leftJoin
    -- * Composable single-pass Sinks & APL masked reductions
  , (&&&)
  , partitionBy
  , count
  , countWhere
  , rate
  , sumOf
  , sumWhere
  , sumInt64Of
  , meanOf
  , meanWhere
  , varianceOf
  , stdDevOf
  , minOf
  , maxOf
  , vwapOf
  , vwapWhere
  , topKOf
  , firstDouble
  , firstInt64
  , firstText
  , vectorDouble
  , vectorInt64
  , vectorText
  , compressDouble
    -- * Fast raw-byte hash GROUP BY ('by' & 'GroupAgg')
  , GroupAgg(..)
  , by
  , byHash
  , countBy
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
  , (.=)
  , emitCsv
  , emitEditedCsv
  , emitNdjson
    -- * Batch execution helper
  , runBatches
  ) where

import Control.Monad.ST (runST)
import Data.Bits (countTrailingZeros, shiftL, (.&.), (.|.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import qualified Data.HashMap.Strict as HM
import Data.Int (Int64)
import Data.Kind (Type)
import Data.List (sortBy)
import qualified Data.Map.Strict as M
import Data.Ord (Down(..))
import qualified Data.Talos.Csv.Encode as CEnc
import qualified Data.Talos.Csv.OnDemand as COD
import qualified Data.Talos.Csv.Options as COpts
import qualified Data.Talos.Encode as JEnc
import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(..), ColData(..), batchHeaders, csvRowRawCell
  , readColDouble, readColInt64, readColText
  )
import Talos.Query.Error (QueryError(..))
import Talos.Query.Expr
  ( Expr(..), MaskExpr(..), directColName, evalDouble, evalInt64, evalMask
  , evalText
  )
import Talos.Query.HashAgg
  ( assignCsvGroupIds, assignTextGroupIds, dictKeysText, dictSize
  , newRawKeyDict
  )
import Talos.Query.Join
  ( RefTable, applyInnerJoin, applyLeftJoin, probeSemiMask )
import Talos.Query.Mask
  ( Mask(..), maskAnd, maskAndNot, maskAny, maskCompressBoxed, maskCompressPrim
  , maskCount, maskDotDoubleInt64, maskFalse, maskMaxDouble, maskMinDouble
  , maskNone, maskSumDouble, maskSumInt64, maskTest, maskWelfordDouble
  , wordCountFor
  )
import Talos.Query.Scan (StatefulScan(..))
import Talos.Query.Schema (EmptySchema, RowProxy(..))
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word64)

--------------------------------------------------------------------------------
-- 1. Core Algebraic Types: Stage, Sink, Query & Lawvere Diagrammatic Pipe
--------------------------------------------------------------------------------

-- | A composable streaming transformation over 4,096-row 'BatchFrame's.
-- Tracks whether the stage is stateless (safe for multi-core parallel execution)
-- and supports early short-circuiting (@Bool = False@).
data Stage (s :: [Type]) = forall st. Stage
  !Bool                                                        -- ^ stateless / parallel-safe?
  !st                                                          -- ^ initial cross-batch state
  !(st -> BatchFrame -> Either QueryError (st, BatchFrame, Bool))

-- | Identity morphism on streams.
idStage :: Stage s
idStage = Stage True () (\() bf -> Right ((), bf, True))

-- | Readable alias for 'idStage' when starting a pipeline without filters.
allRows :: Stage s
allRows = idStage

-- | Diagrammatic left-to-right composition of two streaming stages.
composeStage :: Stage s -> Stage s -> Stage s
composeStage (Stage p1 s10 step1) (Stage p2 s20 step2) =
  Stage (p1 && p2) (s10, s20) $ \(!st1, !st2) bf -> do
    (st1', bf1, cont1) <- step1 st1 bf
    if maskNone (bfActive bf1)
      then Right ((st1', st2), bf1, cont1)
      else do
        (st2', bf2, cont2) <- step2 st2 bf1
        Right ((st1', st2'), bf2, cont1 && cont2)

instance Semigroup (Stage s) where
  (<>) = composeStage

instance Monoid (Stage s) where
  mempty = idStage

-- | A single-pass streaming terminal consumer with associative state merge
-- (enabling both single-pass 'Applicative' / '&&&' fan-out AND multi-core
-- parallel chunked execution!).
data Sink (s :: [Type]) r = forall acc. Sink
  !acc                                          -- ^ initial accumulator
  !(acc -> BatchFrame -> Either QueryError acc) -- ^ ingest one 4,096-row batch
  !(acc -> acc -> acc)                          -- ^ associative parallel merge
  !(acc -> r)                                   -- ^ finalize

instance Functor (Sink s) where
  {-# INLINE fmap #-}
  fmap f (Sink a0 step merge done) = Sink a0 step merge (f . done)

instance Applicative (Sink s) where
  {-# INLINE pure #-}
  pure r = Sink () (\() _ -> Right ()) (\() () -> ()) (\() -> r)
  {-# INLINE (<*>) #-}
  Sink f0 stepF mergeF doneF <*> Sink a0 stepA mergeA doneA =
    Sink (f0, a0)
         (\(!sf, !sa) bf -> do
            !sf' <- stepF sf bf
            !sa' <- stepA sa bf
            Right (sf', sa'))
         (\(!sf1, !sa1) (!sf2, !sa2) -> (mergeF sf1 sf2, mergeA sa1 sa2))
         (\(!sf, !sa) -> doneF sf (doneA sa))

-- | Lawvere product pairing: run two independent sinks in ONE streaming pass!
infixr 3 &&&
{-# INLINE (&&&) #-}
(&&&) :: Sink s a -> Sink s b -> Sink s (a, b)
s1 &&& s2 = (,) <$> s1 <*> s2

-- | Complete executable streaming query: a 'Stage' pipeline followed by a 'Sink'.
data Query (s :: [Type]) r = Query !(Stage s) !(Sink s r)

instance Functor (Query s) where
  fmap f (Query st sk) = Query st (fmap f sk)

-- | Lift a 'Sink' directly into a 'Query' with the identity stage.
sinkQuery :: Sink s r -> Query s r
sinkQuery = Query idStage

-- | Type-directed Lawvere diagrammatic composition:
-- * @Stage s ≫ Stage s -> Stage s@
-- * @Stage s ≫ Sink s r -> Query s r@
-- * @Stage s ≫ Query s r -> Query s r@
class Pipe a b c | a b -> c where
  pipe :: a -> b -> c

instance (s1 ~ s2) => Pipe (Stage s1) (Stage s2) (Stage s2) where
  {-# INLINE pipe #-}
  pipe = composeStage

instance (s1 ~ s2) => Pipe (Stage s1) (Sink s2 r) (Query s2 r) where
  {-# INLINE pipe #-}
  pipe = Query

instance (s1 ~ s2) => Pipe (Stage s1) (Query s2 r) (Query s2 r) where
  {-# INLINE pipe #-}
  pipe st1 (Query st2 sk) = Query (composeStage st1 st2) sk

-- | Lawvere diagrammatic composition (Unicode, right-associative).
infixr 1 ≫
{-# INLINE (≫) #-}
(≫) :: Pipe a b c => a -> b -> c
(≫) = pipe

-- | Left-to-right diagrammatic composition (ASCII alias for '≫').
infixr 1 |>
{-# INLINE (|>) #-}
(|>) :: Pipe a b c => a -> b -> c
(|>) = pipe

-- | Construct a schema-typed query with @OverloadedRecordDot@ access:
-- @query \@Trades $ \r -> where_ (r.exchange .== "IEX") ≫ count@.
{-# INLINE query #-}
query :: forall s r. (RowProxy s -> Query s r) -> Query s r
query f = f (RowProxy @s)

-- | Construct a completely dynamic / untyped query (@EmptySchema@).
{-# INLINE queryUntyped #-}
queryUntyped :: (RowProxy EmptySchema -> Query EmptySchema r) -> Query EmptySchema r
queryUntyped f = f RowProxy

--------------------------------------------------------------------------------
-- 2. Stage Combinators: Filter, Window, Derived Columns, Scans, Setters, Joins
--------------------------------------------------------------------------------

-- | Filter rows via a first-class 'MaskExpr' (pushes directly to raw bytes!).
where_ :: MaskExpr s -> Stage s
where_ me = Stage True () $ \() bf -> do
  m <- evalMask me bf
  Right ((), bf { bfActive = m }, True)

-- | Optic-flavored alias for 'where_'.
filtered :: MaskExpr s -> Stage s
filtered = where_

-- | Prism-style filter keeping only rows where the referenced column is non-null.
nonNull :: Expr s a -> Stage s
nonNull e = case directColName e of
  Just n  -> where_ (MNonEmpty n)
  Nothing -> idStage

-- | Short-circuiting limit: keep at most @n@ active rows across batches and
-- halt scanning immediately once satisfied.
taking :: Int -> Stage s
taking lim0 = Stage False (max 0 lim0) $ \remLim bf ->
  if remLim <= 0
    then Right (0, bf { bfActive = maskFalse (bfLen bf) }, False)
    else
      let !cnt = maskCount (bfActive bf)
      in if cnt <= remLim
           then let !rem' = remLim - cnt
                in Right (rem', bf, rem' > 0)
           else
             let !trimmed = takeFirstKMask remLim (bfActive bf)
             in Right (0, bf { bfActive = trimmed }, False)

-- | Skip the first @n@ active rows across batches.
dropping :: Int -> Stage s
dropping drp0 = Stage False (max 0 drp0) $ \remDrop bf ->
  if remDrop <= 0
    then Right (0, bf, True)
    else
      let !cnt = maskCount (bfActive bf)
      in if cnt <= remDrop
           then Right (remDrop - cnt, bf { bfActive = maskFalse (bfLen bf) }, True)
           else
             let !kept = dropFirstKMask remDrop (bfActive bf)
             in Right (0, bf { bfActive = kept }, True)

takeFirstKMask :: Int -> Mask -> Mask
takeFirstKMask k0 (Mask n ws) =
  let !nw = VP.length ws
  in Mask n $ runST $ do
       mw <- VPM.replicate nw (0 :: Word64)
       let go !wIdx !remK
             | wIdx >= nw || remK <= 0 = VP.unsafeFreeze mw
             | otherwise =
                 let !w0 = VP.unsafeIndex ws wIdx
                     !c  = popCount64 w0
                 in if c <= remK
                      then do
                        VPM.unsafeWrite mw wIdx w0
                        go (wIdx + 1) (remK - c)
                      else do
                        let !kept = keepLowBits remK w0
                        VPM.unsafeWrite mw wIdx kept
                        VP.unsafeFreeze mw
       go 0 k0
  where
    popCount64 w = maskCount (Mask 64 (VP.singleton w))
    keepLowBits !remK !w0 = goB remK w0 0
      where
        goB !r !w !acc
          | r <= 0 || w == 0 = acc
          | otherwise =
              let !bit = countTrailingZeros w
              in goB (r - 1) (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))

dropFirstKMask :: Int -> Mask -> Mask
dropFirstKMask k0 (Mask n ws) =
  let !nw = VP.length ws
  in Mask n $ runST $ do
       mw <- VPM.replicate nw (0 :: Word64)
       let go !wIdx !remD
             | wIdx >= nw = VP.unsafeFreeze mw
             | remD <= 0  = do
                 VPM.unsafeWrite mw wIdx (VP.unsafeIndex ws wIdx)
                 go (wIdx + 1) 0
             | otherwise =
                 let !w0 = VP.unsafeIndex ws wIdx
                     !c  = maskCount (Mask 64 (VP.singleton w0))
                 in if c <= remD
                      then go (wIdx + 1) (remD - c)
                      else do
                        let !remW = dropLowBits remD w0
                        VPM.unsafeWrite mw wIdx remW
                        go (wIdx + 1) 0
       go 0 k0
  where
    dropLowBits !remD !w0 = goB remD w0
      where
        goB !r !w
          | r <= 0 || w == 0 = w
          | otherwise        = goB (r - 1) (w .&. (w - 1))

-- | Compute and attach a derived @Double@ column to the batch.
withDouble :: T.Text -> Expr s Double -> Stage s
withDouble name expr = Stage True () $ \() bf -> do
  v <- evalDouble expr bf
  Right ((), bf { bfDerived = HM.insert name (ColDouble v) (bfDerived bf) }, True)

-- | Compute and attach a derived @Int64@ column to the batch.
withInt64 :: T.Text -> Expr s Int64 -> Stage s
withInt64 name expr = Stage True () $ \() bf -> do
  v <- evalInt64 expr bf
  Right ((), bf { bfDerived = HM.insert name (ColInt64 v) (bfDerived bf) }, True)

-- | Compute and attach a derived @Text@ column to the batch.
withText :: T.Text -> Expr s T.Text -> Stage s
withText name expr = Stage True () $ \() bf -> do
  v <- evalText expr bf
  Right ((), bf { bfDerived = HM.insert name (ColText v) (bfDerived bf) }, True)

-- | Materialize a 'MaskExpr' as a named 1-bit boolean column in the batch
-- (APL idiom: compute a mask once, reuse it across downstream stages/sinks!).
withMask :: T.Text -> MaskExpr s -> Stage s
withMask name me = Stage True () $ \() bf -> do
  m <- evalMask me bf
  Right ((), bf { bfDerived = HM.insert name (ColBool m) (bfDerived bf) }, True)

-- | Attach a stateful Mealy-machine scan over a @Double@ expression,
-- stepping only active rows and preserving state seamlessly across batches!
scanDouble :: T.Text -> Expr s Double -> StatefulScan Double Double -> Stage s
scanDouble name expr (StatefulScan s0 stepFn) = Stage False s0 $ \st0 bf -> do
  src <- evalDouble expr bf
  let !(Mask n activeWs) = bfActive bf
      !nw = VP.length activeWs
      (!stFinal, !outVec) = runST $ do
        mv <- VPM.replicate n (0.0 :: Double)
        let goW !wIdx !st
              | wIdx >= nw = do
                  v <- VP.unsafeFreeze mv
                  pure (st, v)
              | otherwise =
                  let !base = wIdx `shiftL` 6
                      !w0   = VP.unsafeIndex activeWs wIdx
                      goB !w !sCur
                        | w == 0    = goW (wIdx + 1) sCur
                        | otherwise = do
                            let !bit = countTrailingZeros w
                                !idx = base + bit
                                !(!sNext, !y) = stepFn sCur (VP.unsafeIndex src idx)
                            VPM.unsafeWrite mv idx y
                            goB (w .&. (w - 1)) sNext
                  in goB w0 st
        goW 0 st0
  Right (stFinal, bf { bfDerived = HM.insert name (ColDouble outVec) (bfDerived bf) }, True)

-- | Attach a stateful Mealy-machine scan over an @Int64@ expression.
scanInt64 :: T.Text -> Expr s Int64 -> StatefulScan Int64 Int64 -> Stage s
scanInt64 name expr (StatefulScan s0 stepFn) = Stage False s0 $ \st0 bf -> do
  src <- evalInt64 expr bf
  let !(Mask n activeWs) = bfActive bf
      !nw = VP.length activeWs
      (!stFinal, !outVec) = runST $ do
        mv <- VPM.replicate n (0 :: Int64)
        let goW !wIdx !st
              | wIdx >= nw = do
                  v <- VP.unsafeFreeze mv
                  pure (st, v)
              | otherwise =
                  let !base = wIdx `shiftL` 6
                      !w0   = VP.unsafeIndex activeWs wIdx
                      goB !w !sCur
                        | w == 0    = goW (wIdx + 1) sCur
                        | otherwise = do
                            let !bit = countTrailingZeros w
                                !idx = base + bit
                                !(!sNext, !y) = stepFn sCur (VP.unsafeIndex src idx)
                            VPM.unsafeWrite mv idx y
                            goB (w .&. (w - 1)) sNext
                  in goB w0 st
        goW 0 st0
  Right (stFinal, bf { bfDerived = HM.insert name (ColInt64 outVec) (bfDerived bf) }, True)

-- | Attach a segmented Mealy scan keyed by a @Text@ column (e.g. 'segmentedSumScan'
-- resetting whenever the partition key changes!).
scanSegmentedDouble
  :: T.Text
  -> Expr s T.Text
  -> Expr s Double
  -> StatefulScan (T.Text, Double) Double
  -> Stage s
scanSegmentedDouble name keyExpr valExpr (StatefulScan s0 stepFn) = Stage False s0 $ \st0 bf -> do
  ks <- evalText keyExpr bf
  vs <- evalDouble valExpr bf
  let !(Mask n activeWs) = bfActive bf
      !nw = VP.length activeWs
      (!stFinal, !outVec) = runST $ do
        mv <- VPM.replicate n (0.0 :: Double)
        let goW !wIdx !st
              | wIdx >= nw = do
                  v <- VP.unsafeFreeze mv
                  pure (st, v)
              | otherwise =
                  let !base = wIdx `shiftL` 6
                      !w0   = VP.unsafeIndex activeWs wIdx
                      goB !w !sCur
                        | w == 0    = goW (wIdx + 1) sCur
                        | otherwise = do
                            let !bit = countTrailingZeros w
                                !idx = base + bit
                                !(!sNext, !y) = stepFn sCur (V.unsafeIndex ks idx, VP.unsafeIndex vs idx)
                            VPM.unsafeWrite mv idx y
                            goB (w .&. (w - 1)) sNext
                  in goB w0 st
        goW 0 st0
  Right (stFinal, bf { bfDerived = HM.insert name (ColDouble outVec) (bfDerived bf) }, True)

-- Optic setters: mutate/overwrite/drop columns while untouched columns stay zero-copy!

overDouble :: T.Text -> (Double -> Double) -> Stage s
overDouble name f = withDouble name (EMapD f (EColDouble name))

overInt64 :: T.Text -> (Int64 -> Int64) -> Stage s
overInt64 name f = Stage True () $ \() bf -> do
  v <- readColInt64 name bf
  Right ((), bf { bfDerived = HM.insert name (ColInt64 (VP.map f v)) (bfDerived bf) }, True)

overText :: T.Text -> (T.Text -> T.Text) -> Stage s
overText name f = withText name (EMapT f (EColText name))

setDouble :: T.Text -> Double -> Stage s
setDouble name c = withDouble name (ELitDouble c)

setInt64 :: T.Text -> Int64 -> Stage s
setInt64 name c = withInt64 name (ELitInt64 c)

setText :: T.Text -> T.Text -> Stage s
setText name c = withText name (ELitText c)

dropCol :: T.Text -> Stage s
dropCol name = Stage True () $ \() bf ->
  Right ((), bf { bfDropped = HM.insert name () (bfDropped bf) }, True)

-- Streaming O(1) hash-lookup joins

semiJoin :: RefTable -> T.Text -> Stage s
semiJoin rt keyCol = Stage True () $ \() bf -> do
  hit <- probeSemiMask rt keyCol bf
  Right ((), bf { bfActive = hit }, True)

antiJoin :: RefTable -> T.Text -> Stage s
antiJoin rt keyCol = Stage True () $ \() bf -> do
  hit <- probeSemiMask rt keyCol bf
  Right ((), bf { bfActive = maskAndNot (bfActive bf) hit }, True)

innerJoin :: RefTable -> T.Text -> [(T.Text, T.Text)] -> Stage s
innerJoin rt keyCol colMap = Stage True () $ \() bf -> do
  bf' <- applyInnerJoin rt keyCol colMap bf
  Right ((), bf', True)

leftJoin :: RefTable -> T.Text -> [(T.Text, T.Text)] -> Stage s
leftJoin rt keyCol colMap = Stage True () $ \() bf -> do
  bf' <- applyLeftJoin rt keyCol colMap bf
  Right ((), bf', True)

--------------------------------------------------------------------------------
-- 3. Composable Single-Pass Sinks & APL Masked Reductions
--------------------------------------------------------------------------------

-- | Bitmask subobject split: routes rows matching @me@ into @s1@ and the
-- complement into @s2@ in ONE streaming pass!
partitionBy :: MaskExpr s -> Sink s a -> Sink s b -> Sink s (a, b)
partitionBy me (Sink a0 stepA mergeA doneA) (Sink b0 stepB mergeB doneB) =
  Sink (a0, b0)
       (\(!sa, !sb) bf -> do
          m <- evalMask me bf
          let !comp = maskAndNot (bfActive bf) m
          !sa' <- if maskAny m    then stepA sa (bf { bfActive = m })    else Right sa
          !sb' <- if maskAny comp then stepB sb (bf { bfActive = comp }) else Right sb
          Right (sa', sb'))
       (\(!a1, !b1) (!a2, !b2) -> (mergeA a1 a2, mergeB b1 b2))
       (\(!sa, !sb) -> (doneA sa, doneB sb))

-- | Count active rows (decodes ZERO columns!).
count :: Sink s Int
count = Sink 0 (\ !n bf -> Right (n + maskCount (bfActive bf))) (+) id

-- | Count active rows matching a sub-mask (APL @+/ m@).
countWhere :: MaskExpr s -> Sink s Int
countWhere me = Sink 0
  (\ !n bf -> do
     m <- evalMask me bf
     Right (n + maskCount m))
  (+) id

-- | Fraction of active rows satisfying @me@ (APL @(+/ m) ÷ ≢m@).
rate :: MaskExpr s -> Sink s Double
rate me =
  (\hit tot -> if tot == 0 then 0.0 else fromIntegral hit / fromIntegral tot)
    <$> countWhere me <*> count

-- | Sum a @Double@ expression over active rows (zero allocation on masked loop!).
sumOf :: Expr s Double -> Sink s Double
sumOf expr = Sink 0.0
  (\ !acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (acc + maskSumDouble (bfActive bf) v))
  (+) id

-- | Masked sum (APL @+/ m / e@): evaluates @me@ FIRST so @e@ only decodes on hits!
sumWhere :: MaskExpr s -> Expr s Double -> Sink s Double
sumWhere me expr = Sink 0.0
  (\ !acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         m <- evalMask me bf
         if maskNone m
           then Right acc
           else do
             v <- evalDouble expr (bf { bfActive = m })
             Right (acc + maskSumDouble m v))
  (+) id

-- | Sum an @Int64@ expression over active rows.
sumInt64Of :: Expr s Int64 -> Sink s Int64
sumInt64Of expr = Sink (0 :: Int64)
  (\ !acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalInt64 expr bf
         Right (acc + maskSumInt64 (bfActive bf) v))
  (+) id

-- | Exact single-pass mean of a @Double@ expression.
meanOf :: Expr s Double -> Sink s (Maybe Double)
meanOf expr =
  (\s n -> if n == 0 then Nothing else Just (s / fromIntegral n))
    <$> sumOf expr <*> count

-- | Masked mean (APL @(+/ m / e) ÷ (+/ m)@).
meanWhere :: MaskExpr s -> Expr s Double -> Sink s (Maybe Double)
meanWhere me expr =
  (\s n -> if n == 0 then Nothing else Just (s / fromIntegral n))
    <$> sumWhere me expr <*> countWhere me

-- | Parallel-mergeable Welford online variance (Chan's merge formula!).
mergeWelford :: (Int, Double, Double) -> (Int, Double, Double) -> (Int, Double, Double)
mergeWelford (0, _, _) b = b
mergeWelford a (0, _, _) = a
mergeWelford (n1, mu1, m21) (n2, mu2, m22) =
  let !n   = n1 + n2
      !del = mu2 - mu1
      !mu  = mu1 + del * (fromIntegral n2 / fromIntegral n)
      !m2  = m21 + m22 + del * del * (fromIntegral n1 * fromIntegral n2 / fromIntegral n)
  in (n, mu, m2)

varianceOf :: Expr s Double -> Sink s (Maybe Double)
varianceOf expr = Sink (0 :: Int, 0.0 :: Double, 0.0 :: Double)
  (\ !acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (mergeWelford acc (maskWelfordDouble (bfActive bf) v)))
  mergeWelford
  (\(n, _, m2) -> if n < 2 then Nothing else Just (m2 / fromIntegral (n - 1)))

stdDevOf :: Expr s Double -> Sink s (Maybe Double)
stdDevOf = fmap (fmap sqrt) . varianceOf

minOf :: Expr s Double -> Sink s (Maybe Double)
minOf expr = Sink Nothing
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (mergeMin acc (maskMinDouble (bfActive bf) v)))
  mergeMin id
  where
    mergeMin Nothing  b        = b
    mergeMin a        Nothing  = a
    mergeMin (Just a) (Just b) = Just (min a b)

maxOf :: Expr s Double -> Sink s (Maybe Double)
maxOf expr = Sink Nothing
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         Right (mergeMax acc (maskMaxDouble (bfActive bf) v)))
  mergeMax id
  where
    mergeMax Nothing  b        = b
    mergeMax a        Nothing  = a
    mergeMax (Just a) (Just b) = Just (max a b)

-- | Volume-Weighted Average Price via masked inner product ('maskDotDoubleInt64'):
-- @(+/ px * qty) / (+/ qty)@ in ONE pass with zero intermediate product array!
vwapOf :: Expr s Double -> Expr s Int64 -> Sink s (Maybe Double)
vwapOf pxExpr qtyExpr = Sink (0.0 :: Double, 0 :: Int64)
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

-- | Masked VWAP over rows matching @me@.
vwapWhere :: MaskExpr s -> Expr s Double -> Expr s Int64 -> Sink s (Maybe Double)
vwapWhere me pxExpr qtyExpr = Sink (0.0 :: Double, 0 :: Int64)
  (\(!num, !den) bf ->
     if maskNone (bfActive bf)
       then Right (num, den)
       else do
         m <- evalMask me bf
         if maskNone m
           then Right (num, den)
           else do
             let !bf' = bf { bfActive = m }
             px  <- evalDouble pxExpr bf'
             qty <- evalInt64 qtyExpr bf'
             Right (num + maskDotDoubleInt64 m px qty, den + maskSumInt64 m qty))
  (\(!n1, !d1) (!n2, !d2) -> (n1 + n2, d1 + d2))
  (\(num, den) -> if den == 0 then Nothing else Just (num / fromIntegral den))

topKOf :: Int -> Expr s Double -> Sink s [Double]
topKOf k expr = Sink []
  (\acc bf ->
     if k <= 0 || maskNone (bfActive bf)
       then Right acc
       else do
         v <- evalDouble expr bf
         let !comp = VP.toList (maskCompressPrim (bfActive bf) v)
         Right (take k (sortBy (\a b -> compare (Down a) (Down b)) (acc ++ comp))))
  (\a b -> take k (sortBy (\x y -> compare (Down x) (Down y)) (a ++ b)))
  id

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
  id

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
  id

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
  id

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

-- | APL @m / e@ across the stream: compress values matching @me@ into an unboxed vector.
compressDouble :: MaskExpr s -> Expr s Double -> Sink s (VP.Vector Double)
compressDouble me expr = Sink []
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
         m <- evalMask me bf
         if maskNone m
           then Right acc
           else do
             v <- evalDouble expr (bf { bfActive = m })
             Right (maskCompressPrim m v : acc))
  (\a b -> b ++ a)
  (VP.concat . reverse)

--------------------------------------------------------------------------------
-- 4. Fast Raw-Byte Hash GROUP BY ('by' & 'GroupAgg')
--------------------------------------------------------------------------------

-- | Vectorized per-group accumulator: updates a dense array indexed by 0-based
-- group IDs assigned by 'RawKeyDict' (zero 'T.Text' allocation per row on CSV!).
data GroupAgg (s :: [Type]) r = forall gacc. GroupAgg
  !gacc                                                              -- ^ empty group state
  !(BatchFrame -> Int -> VP.Vector Int -> Either QueryError (V.Vector gacc)) -- ^ per-batch dense group reduction
  !(gacc -> gacc -> gacc)                                            -- ^ associative merge across batches/cores
  !(gacc -> r)                                                       -- ^ finalize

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

-- | Pair two 'GroupAgg's (Lawvere product pairing inside 'by').
{-# INLINE gPair #-}
gPair :: GroupAgg s a -> GroupAgg s b -> GroupAgg s (a, b)
gPair a b = (,) <$> a <*> b

-- | Single-pass vectorized raw-byte hash @GROUP BY@ into an ordered 'M.Map'.
by :: Expr s T.Text -> GroupAgg s r -> Sink s (M.Map T.Text r)
by keyExpr gAgg = M.fromList . HM.toList <$> byHash keyExpr gAgg

-- | Single-pass vectorized raw-byte hash @GROUP BY@ into a 'HM.HashMap'.
-- Uses 'RawKeyDict' on direct CSV columns so group keys allocate ZERO 'T.Text'
-- values per row (only once per distinct group per batch!).
byHash :: Expr s T.Text -> GroupAgg s r -> Sink s (HM.HashMap T.Text r)
byHash keyExpr (GroupAgg _ batchReduce mergeG doneG) =
  Sink HM.empty stepBatch (HM.unionWith mergeG) (HM.map doneG)
  where
    stepBatch !accMap bf
      | maskNone (bfActive bf) = Right accMap
      | otherwise = do
          (keysVec, gidsVec) <- computeBatchGroups keyExpr bf
          let !numG = V.length keysVec
          if numG == 0
            then Right accMap
            else do
              perGroup <- batchReduce bf numG gidsVec
              let mergeInto !m !i
                    | i >= numG = m
                    | otherwise =
                        let !k = V.unsafeIndex keysVec i
                            !g = V.unsafeIndex perGroup i
                        in mergeInto (HM.insertWith (flip mergeG) k g m) (i + 1)
              Right (mergeInto accMap 0)

computeBatchGroups :: Expr s T.Text -> BatchFrame -> Either QueryError (V.Vector T.Text, VP.Vector Int)
computeBatchGroups keyExpr bf = case (keyExpr, bfSource bf) of
  (EColText name, CsvBatchSource{})
    | not (HM.member name (bfDerived bf)) ->
        runST $ do
          dict <- newRawKeyDict 32
          eGids <- assignCsvGroupIds dict name bf
          case eGids of
            Left err   -> pure (Left err)
            Right gids -> do
              ks <- dictKeysText dict
              pure (Right (ks, gids))
  _ -> do
    tv <- evalText keyExpr bf
    Right $ runST $ do
      dict <- newRawKeyDict 32
      gids <- assignTextGroupIds dict (bfActive bf) tv
      ks   <- dictKeysText dict
      pure (ks, gids)

-- | Frequency table per group key.
countBy :: Expr s T.Text -> Sink s (M.Map T.Text Int)
countBy keyExpr = by keyExpr gCount

-- Built-in vectorized GroupAgg primitives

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
-- 5. Streaming CSV & NDJSON Emitters (including zero-copy pass-through setters!)
--------------------------------------------------------------------------------

-- | An output column binding for 'emitCsv' and 'emitNdjson'.
data OutCol (s :: [Type])
  = OutDouble !T.Text !(Expr s Double)
  | OutInt64  !T.Text !(Expr s Int64)
  | OutText   !T.Text !(Expr s T.Text)

class EmitCol a where
  mkOutCol :: T.Text -> Expr s a -> OutCol s

instance EmitCol Double where mkOutCol = OutDouble
instance EmitCol Int64  where mkOutCol = OutInt64
instance EmitCol T.Text where mkOutCol = OutText

infix 4 .=
(.=) :: EmitCol a => T.Text -> Expr s a -> OutCol s
(.=) = mkOutCol

-- | Emit active rows as RFC 4180 CSV using @talos-csv@'s SIMD + Ryu encoder.
emitCsv :: [OutCol s] -> Sink s BS.ByteString
emitCsv cols =
  let !hdrRow = foldMap (CEnc.fieldE . outColName) cols
      !hdrB   = CEnc.encodeRowWith COpts.defaultCsvOptions hdrRow
  in Sink mempty
       (\acc bf ->
          if maskNone (bfActive bf)
            then Right acc
            else do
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
              Right (goW 0 acc))
       (<>)
       (\body -> LBS.toStrict (BB.toLazyByteString (hdrB <> body)))
  where
    outColName (OutDouble n _) = n
    outColName (OutInt64  n _) = n
    outColName (OutText   n _) = n

-- | Optic-setter CSV emitter: streams out EVERY non-dropped column, passing
-- untouched CSV columns straight through as raw bytes without parsing or
-- re-escaping, and encoding only columns modified by 'overDouble'/'setText'/'withDouble'!
emitEditedCsv :: Sink s BS.ByteString
emitEditedCsv = Sink (Nothing :: Maybe BB.Builder, mempty :: BB.Builder)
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

-- | Emit active rows as NDJSON (cross-format: stream CSV -> NDJSON or NDJSON -> NDJSON!).
emitNdjson :: [OutCol s] -> Sink s BS.ByteString
emitNdjson cols = Sink mempty
  (\acc bf ->
     if maskNone (bfActive bf)
       then Right acc
       else do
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
         Right (goW 0 acc))
  (<>)
  (LBS.toStrict . BB.toLazyByteString)

data EvaldOutCol
  = EvaldD !T.Text !(VP.Vector Double)
  | EvaldI !T.Text !(VP.Vector Int64)
  | EvaldT !T.Text !(V.Vector T.Text)

evalOutCol :: BatchFrame -> OutCol s -> Either QueryError EvaldOutCol
evalOutCol bf (OutDouble n e) = EvaldD n <$> evalDouble e bf
evalOutCol bf (OutInt64  n e) = EvaldI n <$> evalInt64  e bf
evalOutCol bf (OutText   n e) = EvaldT n <$> evalText   e bf

encodeCellAt :: Int -> EvaldOutCol -> CEnc.Row
encodeCellAt i (EvaldD _ v) = CEnc.fieldE (VP.unsafeIndex v i)
encodeCellAt i (EvaldI _ v) = CEnc.fieldE (VP.unsafeIndex v i)
encodeCellAt i (EvaldT _ v) = CEnc.fieldE (V.unsafeIndex v i)

encodeJsonLine :: Int -> [EvaldOutCol] -> BB.Builder
encodeJsonLine i cols =
  JEnc.toBuilder (JEnc.object (foldMap toField cols)) <> BB.char7 '\n'
  where
    toField (EvaldD k v) = k JEnc..= VP.unsafeIndex v i
    toField (EvaldI k v) = k JEnc..= VP.unsafeIndex v i
    toField (EvaldT k v) = k JEnc..= V.unsafeIndex v i

--------------------------------------------------------------------------------
-- 6. Batch Execution Driver
--------------------------------------------------------------------------------

-- | Execute a 'Query' over a list of 4,096-row 'BatchFrame's, honoring early
-- short-circuiting from 'taking'.
runBatches :: Query s r -> [BatchFrame] -> Either QueryError r
runBatches (Query (Stage _ st0 stepStage) (Sink acc0 stepSink _ doneSink)) batches =
  go st0 acc0 batches
  where
    go !_ !acc [] = Right (doneSink acc)
    go !st !acc (bf:rest) = do
      (st', bf', cont) <- stepStage st bf
      !acc' <- if maskNone (bfActive bf')
                 then Right acc
                 else stepSink acc bf'
      if cont
        then go st' acc' rest
        else Right (doneSink acc')
