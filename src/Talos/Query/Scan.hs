{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Stateful streaming scans (Mealy machines) that compose via 'Category'
-- and carry state across batch boundaries.
--
-- Modeled on Mealy machines (@st -> a -> (st, b)@) and APL prefix scans.
-- Bounded-lookbehind scans ('diff', 'lag', 'pctChange', 'rollingSum',
-- 'rollingMean', 'changed') track their exact lookbehind window so
-- 'Talos.Query.Exec.Csv.runCsvPar' can execute them in parallel across cores
-- with bit-exact warmup slices.
--
-- @
-- -- Step-to-step temperature change smoothed over a 3-reading window:
-- tempTrend :: StatefulScan Double Double
-- tempTrend = diff >>> rollingMean 3
--
-- -- Used inside a query:
-- from \@Log
--   ≫ #newGroup ≔ #group ⨟ changed
--   ≫ #dTemp    ≔ #temp  ⨟ diff ⨟ rollingMean 3
--   ≫ #cumDepth ≔ #step  ⨟ segmented #newGroup runSum
-- @
module Talos.Query.Scan
  ( -- * Core Mealy-machine streaming scan
    StatefulScan(..)
  , ResettableScan(..)
  , DoubleBatchKernel(..)
  , scanLookbehind
  , (>>>)
  , mapScan
  , lmapScan
  , runScanList
    -- * Built-in scans
  , runSum
  , runProd
  , runMax
  , runMin
  , runCount
  , runMean
  , lag
  , diff
  , pctChange
  , rollingSum
  , rollingMean
  , ewma
  , changed
  , segmentedScan
  ) where

import Control.Category (Category(..), (>>>))
import Control.Monad.ST (runST)
import Data.Bits (countTrailingZeros, shiftL, (.&.))
import Data.Int (Int64)
import qualified Data.Sequence as Seq
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Prelude hiding (id, (.))
import Talos.Query.Mask (Mask(..))

-- | Optional unboxed batch kernel for @Double -> Double@ scans, avoiding
-- per-row closure boxing and finger-tree allocations inside 4,096-row batches.
data DoubleBatchKernel st a b where
  NoBatchKernel :: DoubleBatchKernel st a b
  DoubleBatchKernel
    :: !(st -> Mask -> VP.Vector Double -> (st, VP.Vector Double))
    -> DoubleBatchKernel st Double Double

-- | A pure strict Mealy machine transforming a stream of @a@ into a stream of @b@.
-- Forms a 'Category', 'Functor', and 'Applicative'.
data StatefulScan a b = forall st. StatefulScan
  !(Maybe Int)                -- ^ bounded lookbehind rows ('Nothing' = unbounded)
  !st                         -- ^ pure initial state
  !(st -> a -> (st, b))       -- ^ scalar transition function
  !(DoubleBatchKernel st a b) -- ^ optional unboxed batch fast path

-- | Report the bounded lookbehind row count of a 'StatefulScan', or 'Nothing'
-- if its output depends on unbounded prefix history.
{-# INLINE scanLookbehind #-}
scanLookbehind :: StatefulScan a b -> Maybe Int
scanLookbehind (StatefulScan lb _ _ _) = lb

-- | A Mealy machine whose state can be reset to its initial value whenever a
-- boundary bitmask fires (used by 'Talos.Query.Expr.segmented').
data ResettableScan a b = forall st. ResettableScan !st !(st -> a -> (st, b))

instance Functor (StatefulScan a) where
  {-# INLINE fmap #-}
  fmap f (StatefulScan lb s0 step _) =
    StatefulScan lb s0 (\st a -> let (!st', !b) = step st a in (st', f b)) NoBatchKernel

instance Applicative (StatefulScan a) where
  {-# INLINE pure #-}
  pure b = StatefulScan (Just 0) () (\() _ -> ((), b)) NoBatchKernel
  {-# INLINE (<*>) #-}
  StatefulScan lbF sf0 stepF _ <*> StatefulScan lbA sa0 stepA _ =
    StatefulScan (max <$> lbF <*> lbA) (sf0, sa0)
      (\(!sf, !sa) a ->
         let (!sf', !f) = stepF sf a
             (!sa', !x) = stepA sa a
         in ((sf', sa'), f x))
      NoBatchKernel

instance Category StatefulScan where
  {-# INLINE id #-}
  id = StatefulScan (Just 0) () (\() a -> ((), a)) NoBatchKernel
  {-# INLINE (.) #-}
  StatefulScan lb2 s2 step2 bk2 . StatefulScan lb1 s1 step1 bk1 =
    let !lb = (+) <$> lb1 <*> lb2
        !bk = case (bk1, bk2) of
          (DoubleBatchKernel k1, DoubleBatchKernel k2) ->
            DoubleBatchKernel $ \(!st1, !st2) m v ->
              let (!st1', !v1) = k1 st1 m v
                  (!st2', !v2) = k2 st2 m v1
              in ((st1', st2'), v2)
          _ -> NoBatchKernel
    in StatefulScan lb (s1, s2)
         (\(!st1, !st2) a ->
            let (!st1', !b) = step1 st1 a
                (!st2', !c) = step2 st2 b
            in ((st1', st2'), c))
         bk

{-# INLINE mapScan #-}
mapScan :: (b -> c) -> StatefulScan a b -> StatefulScan a c
mapScan = fmap

{-# INLINE lmapScan #-}
lmapScan :: (a' -> a) -> StatefulScan a b -> StatefulScan a' b
lmapScan f (StatefulScan lb s0 step _) =
  StatefulScan lb s0 (\st a' -> step st (f a')) NoBatchKernel

runScanList :: StatefulScan a b -> [a] -> [b]
runScanList (StatefulScan _ s0 step _) = go s0
  where
    go !_  []     = []
    go !st (x:xs) =
      let (!st', !y) = step st x
      in y : go st' xs

-- | Lift any 'StatefulScan' into a 'ResettableScan' that resets to its initial
-- state whenever the boundary bit is 'True'.
{-# INLINE segmentedScan #-}
segmentedScan :: StatefulScan a b -> StatefulScan (Bool, a) b
segmentedScan (StatefulScan _ s0 step _) =
  StatefulScan Nothing s0 (\st (isReset, a) ->
    let !base = if isReset then s0 else st
    in step base a) NoBatchKernel

--------------------------------------------------------------------------------
-- Built-in Streaming Scans
--------------------------------------------------------------------------------

-- | Cumulative sum (APL @+\\@).
{-# INLINE runSum #-}
runSum :: Num a => StatefulScan a a
runSum = StatefulScan Nothing 0 (\acc x -> let !acc' = acc + x in (acc', acc')) NoBatchKernel

-- | Cumulative product (APL @×\\@).
{-# INLINE runProd #-}
runProd :: Num a => StatefulScan a a
runProd = StatefulScan Nothing 1 (\acc x -> let !acc' = acc * x in (acc', acc')) NoBatchKernel

-- | Running maximum (APL @⌈\\@).
{-# INLINE runMax #-}
runMax :: Ord a => StatefulScan a a
runMax = StatefulScan Nothing Nothing (\st x -> case st of
  Nothing -> (Just x, x)
  Just m  -> let !m' = max m x in (Just m', m')) NoBatchKernel

-- | Running minimum (APL @⌊\\@).
{-# INLINE runMin #-}
runMin :: Ord a => StatefulScan a a
runMin = StatefulScan Nothing Nothing (\st x -> case st of
  Nothing -> (Just x, x)
  Just m  -> let !m' = min m x in (Just m', m')) NoBatchKernel

-- | 1-based running counter.
{-# INLINE runCount #-}
runCount :: StatefulScan a Int64
runCount = StatefulScan Nothing (0 :: Int64) (\ !n _ ->
  let !n' = n + 1 in (n', n')) NoBatchKernel

-- | Online running mean.
{-# INLINE runMean #-}
runMean :: StatefulScan Double Double
runMean = StatefulScan Nothing (0 :: Int, 0.0 :: Double) (\(!n, !mu) x ->
  let !n'  = n + 1
      !mu' = mu + (x - mu) / fromIntegral n'
  in ((n', mu'), mu')) NoBatchKernel

-- | Lag by @k@ elements, emitting @fill@ for the leading @k@ rows.
lag :: a -> Int -> StatefulScan a a
lag fill k
  | k <= 0    = id
  | otherwise = StatefulScan (Just k) (Seq.replicate k fill) (\buf x ->
      case Seq.viewl buf of
        Seq.EmptyL   -> (Seq.empty, fill)
        old Seq.:< t -> (t Seq.|> x, old)) NoBatchKernel

-- | First difference: @x - prev@ (emitting @0@ on the first element).
-- Bounded lookbehind = 1 (parallelizable via 1-row slice warmup).
{-# INLINE [1] diff #-}
diff :: Num a => StatefulScan a a
diff = StatefulScan (Just 1) Nothing (\st x ->
  case st of
    Nothing   -> (Just x, 0)
    Just prev -> (Just x, x - prev)) NoBatchKernel

-- | Specialized unboxed batch first-difference for @Double@ (fused automatically
-- via 'diffD' or when composed with 'rollingMean' / 'rollingSum' / 'ewma').
diffDoubleBatch :: (Bool, Double) -> Mask -> VP.Vector Double -> ((Bool, Double), VP.Vector Double)
diffDoubleBatch (!hasPrev0, !prev0) (Mask n ws) v = runST $ do
  mv <- VPM.replicate n (0.0 :: Double)
  let !nw = VP.length ws
      goW !wIdx !hp !p
        | wIdx >= nw = ((hp, p),) <$> VP.unsafeFreeze mv
        | otherwise  =
            let !base = wIdx `shiftL` 6
                !w0   = VP.unsafeIndex ws wIdx
                goB !w !h !pr
                  | w == 0    = goW (wIdx + 1) h pr
                  | otherwise = do
                      let !bit = countTrailingZeros w
                          !idx = base + bit
                          !x   = VP.unsafeIndex v idx
                      VPM.unsafeWrite mv idx (if h then x - pr else 0.0)
                      goB (w .&. (w - 1)) True x
            in goB w0 hp p
  goW 0 hasPrev0 prev0

-- | Percentage change: @(x - prev) / prev@.
-- Bounded lookbehind = 1.
{-# INLINE pctChange #-}
pctChange :: StatefulScan Double Double
pctChange = StatefulScan (Just 1) (False, 0.0 :: Double)
  (\(!hp, !prev) x ->
     let !r = if not hp || prev == 0.0 then 0.0 else (x - prev) / prev
     in ((True, x), r))
  (DoubleBatchKernel $ \(!hp0, !p0) (Mask n ws) v -> runST $ do
     mv <- VPM.replicate n (0.0 :: Double)
     let !nw = VP.length ws
         goW !wIdx !hp !p
           | wIdx >= nw = ((hp, p),) <$> VP.unsafeFreeze mv
           | otherwise  =
               let !base = wIdx `shiftL` 6
                   !w0   = VP.unsafeIndex ws wIdx
                   goB !w !h !pr
                     | w == 0    = goW (wIdx + 1) h pr
                     | otherwise = do
                         let !bit = countTrailingZeros w
                             !idx = base + bit
                             !x   = VP.unsafeIndex v idx
                             !r   = if not h || pr == 0.0 then 0.0 else (x - pr) / pr
                         VPM.unsafeWrite mv idx r
                         goB (w .&. (w - 1)) True x
               in goB w0 hp p
     goW 0 hp0 p0)

-- | Immutable snapshot of a circular ring buffer for cross-batch rolling scans.
data RingState = RingState
  !(VP.Vector Double) -- ^ circular buffer of length w
  !Int                -- ^ write cursor (0 .. w-1)
  !Int                -- ^ current filled count (0 .. w)
  !Double             -- ^ running sum of elements in ring

emptyRing :: Int -> RingState
emptyRing w = RingState (VP.replicate w 0.0) 0 0 0.0

stepRingScalar :: Bool -> Int -> RingState -> Double -> (RingState, Double)
stepRingScalar !isMean !w (RingState vec pos filled s) !x =
  let !old     = if filled < w then 0.0 else VP.unsafeIndex vec pos
      !s'      = s + x - old
      !filled' = if filled < w then filled + 1 else w
      !pos'    = let !p = pos + 1 in if p >= w then 0 else p
      !vec'    = VP.modify (\mv -> VPM.unsafeWrite mv pos x) vec
      !out     = if isMean then s' / fromIntegral filled' else s'
  in (RingState vec' pos' filled' s', out)

-- | Zero-allocation in-place ST ring buffer over a 4,096-row batch!
stepRingBatch :: Bool -> Int -> RingState -> Mask -> VP.Vector Double -> (RingState, VP.Vector Double)
stepRingBatch !isMean !w (RingState vec0 pos0 filled0 s0) (Mask n ws) v = runST $ do
  ring <- VP.thaw vec0
  mv   <- VPM.replicate n (0.0 :: Double)
  let !nw   = VP.length ws
      !invW = 1.0 / fromIntegral w
      goW !wIdx !pos !filled !s
        | wIdx >= nw = do
            vec' <- VP.unsafeFreeze ring
            outV <- VP.unsafeFreeze mv
            pure (RingState vec' pos filled s, outV)
        | otherwise =
            let !base = wIdx `shiftL` 6
                !w0   = VP.unsafeIndex ws wIdx
                goB !bw !p !f !acc
                  | bw == 0   = goW (wIdx + 1) p f acc
                  | otherwise = do
                      let !bit = countTrailingZeros bw
                          !idx = base + bit
                          !x   = VP.unsafeIndex v idx
                      !acc' <- if f < w
                                 then pure (acc + x)
                                 else do
                                   !old <- VPM.unsafeRead ring p
                                   pure (acc + x - old)
                      VPM.unsafeWrite ring p x
                      let !f'  = if f < w then f + 1 else w
                          !p'  = let !np = p + 1 in if np >= w then 0 else np
                          !out = if isMean
                                   then if f' == w then acc' * invW else acc' / fromIntegral f'
                                   else acc'
                      VPM.unsafeWrite mv idx out
                      goB (bw .&. (bw - 1)) p' f' acc'
            in goB w0 pos filled s
  goW 0 pos0 filled0 s0

-- | O(1)-per-element sliding-window sum of width @w@ using an unboxed ring buffer.
-- Bounded lookbehind = @w - 1@.
rollingSum :: Int -> StatefulScan Double Double
rollingSum w
  | w <= 1    = StatefulScan (Just 0) () (\() x -> ((), x)) (DoubleBatchKernel $ \() _ v -> ((), v))
  | otherwise = StatefulScan (Just (w - 1)) (emptyRing w) (stepRingScalar False w) (DoubleBatchKernel (stepRingBatch False w))

-- | O(1)-per-element sliding-window moving average of width @w@ using an unboxed
-- ring buffer (zero per-row allocation inside batches).
-- Bounded lookbehind = @w - 1@.
rollingMean :: Int -> StatefulScan Double Double
rollingMean w
  | w <= 1    = StatefulScan (Just 0) () (\() x -> ((), x)) (DoubleBatchKernel $ \() _ v -> ((), v))
  | otherwise = StatefulScan (Just (w - 1)) (emptyRing w) (stepRingScalar True w) (DoubleBatchKernel (stepRingBatch True w))

-- | Exponentially Weighted Moving Average with smoothing factor @alpha@.
{-# INLINE ewma #-}
ewma :: Double -> StatefulScan Double Double
ewma !alpha =
  let !oneMinus = 1.0 - alpha
  in StatefulScan Nothing (False, 0.0 :: Double)
       (\(!hasV, !cur) x ->
          let !cur' = if hasV then alpha * x + oneMinus * cur else x
          in ((True, cur'), cur'))
       (DoubleBatchKernel $ \(!h0, !c0) (Mask n ws) v -> runST $ do
          mv <- VPM.replicate n (0.0 :: Double)
          let !nw = VP.length ws
              goW !wIdx !h !c
                | wIdx >= nw = ((h, c),) <$> VP.unsafeFreeze mv
                | otherwise  =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex ws wIdx
                        goB !bw !hv !cv
                          | bw == 0   = goW (wIdx + 1) hv cv
                          | otherwise = do
                              let !bit = countTrailingZeros bw
                                  !idx = base + bit
                                  !x   = VP.unsafeIndex v idx
                                  !cv' = if hv then alpha * x + oneMinus * cv else x
                              VPM.unsafeWrite mv idx cv'
                              goB (bw .&. (bw - 1)) True cv'
                    in goB w0 h c
          goW 0 h0 c0)

-- | Emits 'True' on the first row and whenever the value differs from the
-- previous row, producing a segment boundary mask.
-- Bounded lookbehind = 1.
{-# INLINE changed #-}
changed :: Eq a => StatefulScan a Bool
changed = StatefulScan (Just 1) Nothing (\mPrev !k ->
  case mPrev of
    Just prev | prev == k -> (Just k, False)
    _                     -> (Just k, True)) NoBatchKernel

-- | Specialized unboxed @Double -> Double@ first-difference scan (automatically
-- selected by 'diff' when used on @Double@ via 'RULES').
{-# NOINLINE diffDouble #-}
diffDouble :: StatefulScan Double Double
diffDouble = StatefulScan (Just 1) (False, 0.0 :: Double)
  (\(!hp, !prev) x -> ((True, x), if hp then x - prev else 0.0))
  (DoubleBatchKernel diffDoubleBatch)

{-# RULES
"talos-query/diff-Double" diff = diffDouble
  #-}
