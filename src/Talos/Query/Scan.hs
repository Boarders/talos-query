{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Stateful streaming scans (Mealy machines) composing via 'Category' and
-- carrying state across batch boundaries.
--
-- Bounded-lookbehind scans ('diff', 'lag', 'pctChange', 'rollingSum',
-- 'rollingMean', 'changed') record their exact lookbehind window so
-- 'Talos.Query.Exec.Csv.runCsvPar' can execute them in parallel across cores
-- using warmup slices.
module Talos.Query.Scan
  ( -- * Core Mealy-machine streaming scan
    StatefulScan(..)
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

-- $setup
-- >>> import Talos.Query.Scan

-- | Optional unboxed batch kernel for @Double -> Double@ scans, avoiding
-- per-row closure boxing and finger-tree allocations inside 4,096-row batches.
data DoubleBatchKernel st a b where
  NoBatchKernel :: DoubleBatchKernel st a b
  DoubleBatchKernel
    :: !(st -> Mask -> VP.Vector Double -> (st, VP.Vector Double))
    -> DoubleBatchKernel st Double Double

-- | A pure strict Mealy machine \((s_0, \delta)\) transforming an input stream
-- \((x_0, x_1, \dots)\) into \((y_0, y_1, \dots)\) via
-- \((s_{t+1}, y_t) = \delta(s_t, x_t)\). Forms a 'Category', 'Functor', and
-- 'Applicative'.
--
-- Invariants:
--
-- * When the lookbehind field is @Just k@, \(k \ge 0\) and output \(y_t\)
--   depends only on inputs \(x_{\max(0, t - k)}, \dots, x_t\), permitting
--   'Talos.Query.Config.ParallelLookbehind' warmup across parallel slices.
data StatefulScan a b = forall st. StatefulScan
  !(Maybe Int)                -- ^ bounded lookbehind \(k \ge 0\) ('Nothing' = unbounded)
  !st                         -- ^ pure initial state \(s_0\)
  !(st -> a -> (st, b))       -- ^ scalar transition function \(\delta\)
  !(DoubleBatchKernel st a b) -- ^ optional unboxed batch fast path

-- | Report the bounded lookbehind row count \(k \ge 0\) of @sc@, or 'Nothing'
-- if its output depends on unbounded prefix history.
--
-- >>> scanLookbehind (diff >>> rollingMean 3)
-- Just 3
-- >>> scanLookbehind (ewma 0.5)
-- Nothing
{-# INLINE scanLookbehind #-}
scanLookbehind
  :: StatefulScan a b -- ^ @sc@ — streaming scan
  -> Maybe Int
scanLookbehind (StatefulScan lb _ _ _) = lb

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

-- | Post-compose a pure function onto the output of @sc@ (alias for 'fmap').
--
-- >>> runScanList (mapScan (* 10) runSum) [1, 2, 3 :: Int]
-- [10,30,60]
{-# INLINE mapScan #-}
mapScan
  :: (b -> c)         -- ^ @f@ — output transform
  -> StatefulScan a b -- ^ @sc@ — inner scan
  -> StatefulScan a c
mapScan = fmap

-- | Pre-compose a pure function onto the input of @sc@ (contravariant map).
--
-- >>> runScanList (lmapScan (* 2) runSum) [1, 2, 3 :: Int]
-- [2,6,12]
{-# INLINE lmapScan #-}
lmapScan
  :: (a' -> a)        -- ^ @f@ — input transform
  -> StatefulScan a b -- ^ @sc@ — inner scan
  -> StatefulScan a' b
lmapScan f (StatefulScan lb s0 step _) =
  StatefulScan lb s0 (\st a' -> step st (f a')) NoBatchKernel

-- | Execute @sc@ over a plain Haskell list.
--
-- >>> runScanList (diff >>> rollingMean 2) [10.0, 12.0, 16.0, 18.0 :: Double]
-- [0.0,1.0,3.0,3.0]
runScanList
  :: StatefulScan a b -- ^ @sc@ — streaming scan
  -> [a]              -- ^ @xs@ — input sequence
  -> [b]
runScanList (StatefulScan _ s0 step _) = go s0
  where
    go !_  []     = []
    go !st (x:xs) =
      let (!st', !y) = step st x
      in y : go st' xs

-- | Lift @sc@ into a segmented @t'StatefulScan' (Bool, a) b@ that resets its
-- internal state to \(s_0\) whenever the boundary bit \(b_t = \mathrm{True}\)
-- before stepping \(x_t\). Lookbehind: 'Nothing' (unbounded).
--
-- >>> runScanList (segmentedScan runSum) [(True, 10), (False, 5), (True, 3), (False, 4 :: Int)]
-- [10,15,3,7]
{-# INLINE segmentedScan #-}
segmentedScan
  :: StatefulScan a b -- ^ @sc@ — inner scan
  -> StatefulScan (Bool, a) b
segmentedScan (StatefulScan _ s0 step _) =
  StatefulScan Nothing s0 (\st (isReset, a) ->
    let !base = if isReset then s0 else st
    in step base a) NoBatchKernel

--------------------------------------------------------------------------------
-- Built-in Streaming Scans
--------------------------------------------------------------------------------

-- | Cumulative sum (APL @+\\@): \(y_t = \sum_{j=0}^{t} x_j\).
-- Lookbehind: 'Nothing' (unbounded).
--
-- >>> runScanList runSum [1, 2, 3, 4 :: Int]
-- [1,3,6,10]
{-# INLINE runSum #-}
runSum :: Num a => StatefulScan a a
runSum = StatefulScan Nothing 0 (\acc x -> let !acc' = acc + x in (acc', acc')) NoBatchKernel

-- | Cumulative product (APL @×\\@): \(y_t = \prod_{j=0}^{t} x_j\).
-- Lookbehind: 'Nothing' (unbounded).
--
-- >>> runScanList runProd [2, 3, 4 :: Int]
-- [2,6,24]
{-# INLINE runProd #-}
runProd :: Num a => StatefulScan a a
runProd = StatefulScan Nothing 1 (\acc x -> let !acc' = acc * x in (acc', acc')) NoBatchKernel

-- | Running maximum (APL @⌈\\@): \(y_t = \max_{0 \le j \le t} x_j\).
-- Lookbehind: 'Nothing' (unbounded).
--
-- >>> runScanList runMax [3, 1, 5, 2 :: Int]
-- [3,3,5,5]
{-# INLINE runMax #-}
runMax :: Ord a => StatefulScan a a
runMax = StatefulScan Nothing Nothing (\st x -> case st of
  Nothing -> (Just x, x)
  Just m  -> let !m' = max m x in (Just m', m')) NoBatchKernel

-- | Running minimum (APL @⌊\\@): \(y_t = \min_{0 \le j \le t} x_j\).
-- Lookbehind: 'Nothing' (unbounded).
--
-- >>> runScanList runMin [3, 1, 5, 2 :: Int]
-- [3,1,1,1]
{-# INLINE runMin #-}
runMin :: Ord a => StatefulScan a a
runMin = StatefulScan Nothing Nothing (\st x -> case st of
  Nothing -> (Just x, x)
  Just m  -> let !m' = min m x in (Just m', m')) NoBatchKernel

-- | 1-based running counter: \(y_t = t + 1\).
-- Lookbehind: 'Nothing' (unbounded).
--
-- >>> runScanList runCount ["a", "b", "c" :: String]
-- [1,2,3]
{-# INLINE runCount #-}
runCount :: StatefulScan a Int64
runCount = StatefulScan Nothing (0 :: Int64) (\ !n _ ->
  let !n' = n + 1 in (n', n')) NoBatchKernel

-- | Online running mean: \(y_t = \frac{1}{t + 1} \sum_{j=0}^{t} x_j\).
-- Lookbehind: 'Nothing' (unbounded).
--
-- >>> runScanList runMean [2.0, 4.0, 6.0]
-- [2.0,3.0,4.0]
{-# INLINE runMean #-}
runMean :: StatefulScan Double Double
runMean = StatefulScan Nothing (0 :: Int, 0.0 :: Double) (\(!n, !mu) x ->
  let !n'  = n + 1
      !mu' = mu + (x - mu) / fromIntegral n'
  in ((n', mu'), mu')) NoBatchKernel

-- | Lag by @k@ elements: \(y_t = \mathrm{fill}\) for \(t < k\) and
-- \(y_t = x_{t-k}\) for \(t \ge k\) when \(k \ge 1\) (identity when \(k \le 0\)).
-- Bounded lookbehind: \(\max(0, k)\).
--
-- >>> runScanList (lag 0 2) [10, 20, 30, 40 :: Int]
-- [0,0,10,20]
lag
  :: a   -- ^ @fill@ — padding value for leading rows
  -> Int -- ^ @k@ — lag offset (\(k \ge 1\); \(k \le 0\) yields 'Control.Category.id')
  -> StatefulScan a a
lag fill k
  | k <= 0    = id
  | otherwise = StatefulScan (Just k) (Seq.replicate k fill) (\buf x ->
      case Seq.viewl buf of
        Seq.EmptyL   -> (Seq.empty, fill)
        old Seq.:< t -> (t Seq.|> x, old)) NoBatchKernel

-- | First difference: \(y_0 = 0\) and \(y_t = x_t - x_{t-1}\) for \(t \ge 1\).
-- Bounded lookbehind: \(1\) (parallelizable via 1-row slice warmup).
--
-- >>> runScanList diff [10, 13, 11, 20 :: Int]
-- [0,3,-2,9]
{-# INLINE [1] diff #-}
diff :: Num a => StatefulScan a a
diff = StatefulScan (Just 1) Nothing (\st x ->
  case st of
    Nothing   -> (Just x, 0)
    Just prev -> (Just x, x - prev)) NoBatchKernel

-- Specialized unboxed batch first-difference for @Double@ (fused automatically
-- via @RULES@ on 'diff' or when composed with 'rollingMean' / 'rollingSum' / 'ewma').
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

-- | Percentage change: \(y_0 = 0.0\), and for \(t \ge 1\),
-- \(y_t = \frac{x_t - x_{t-1}}{x_{t-1}}\) when \(x_{t-1} \ne 0.0\) (and \(0.0\)
-- otherwise). Bounded lookbehind: \(1\).
--
-- >>> runScanList pctChange [100.0, 110.0, 110.0]
-- [0.0,0.1,0.0]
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

-- Immutable snapshot of a circular ring buffer for cross-batch rolling scans.
data RingState = RingState
  !(VP.Vector Double)
  !Int
  !Int
  !Double

emptyRing :: Int -> RingState
emptyRing w = RingState (VP.replicate w 0.0) 0 0 0.0

sumVecPrefix :: VP.Vector Double -> Int -> Double
sumVecPrefix vec !lim = go 0 0.0 0.0
  where
    go !i !s !c
      | i >= lim  = s + c
      | otherwise =
          let !x = VP.unsafeIndex vec i
              !t = s + x
          in if isNaN t || isInfinite t
               then go (i + 1) t 0.0
               else
                 let !c' = if abs s >= abs x
                             then c + ((s - t) + x)
                             else c + ((x - t) + s)
                 in go (i + 1) t c'

stepRingScalar :: Bool -> Int -> RingState -> Double -> (RingState, Double)
stepRingScalar !isMean !w (RingState vec pos filled s) !x =
  let !old     = if filled < w then 0.0 else VP.unsafeIndex vec pos
      !filled' = if filled < w then filled + 1 else w
      !pos'    = let !p = pos + 1 in if p >= w then 0 else p
      !vec'    = VP.modify (\mv -> VPM.unsafeWrite mv pos x) vec
      !raw     = s + x - old
      !needReset =
        (filled' == w && pos' == 0)
        || isNaN raw || isInfinite raw
        || isNaN old || isInfinite old
        || max (abs s) (max (abs x) (abs old)) > 1e6 * max 1.0 (abs raw)
      !s'      = if needReset then sumVecPrefix vec' filled' else raw
      !out     = if isMean then s' / fromIntegral filled' else s'
  in (RingState vec' pos' filled' s', out)

-- In-place ST ring buffer over a 4,096-row batch.
stepRingBatch :: Bool -> Int -> RingState -> Mask -> VP.Vector Double -> (RingState, VP.Vector Double)
stepRingBatch !isMean !w (RingState vec0 pos0 filled0 s0) (Mask n ws) v = runST $ do
  ring <- VP.thaw vec0
  mv   <- VPM.replicate n (0.0 :: Double)
  let !nw   = VP.length ws
      !invW = 1.0 / fromIntegral w
      recomputeRing !lim = goR 0 0.0 0.0
        where
          goR !j !s !c
            | j >= lim  = pure (s + c)
            | otherwise = do
                !val <- VPM.unsafeRead ring j
                let !t = s + val
                if isNaN t || isInfinite t
                  then goR (j + 1) t 0.0
                  else
                    let !c' = if abs s >= abs val
                                then c + ((s - t) + val)
                                else c + ((val - t) + s)
                    in goR (j + 1) t c'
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
                      !old <- if f < w
                                then pure 0.0
                                else VPM.unsafeRead ring p
                      VPM.unsafeWrite ring p x
                      let !f'  = if f < w then f + 1 else w
                          !p'  = let !np = p + 1 in if np >= w then 0 else np
                          !raw = acc + x - old
                          !needReset =
                            (f' == w && p' == 0)
                            || isNaN raw || isInfinite raw
                            || isNaN old || isInfinite old
                            || max (abs acc) (max (abs x) (abs old)) > 1e6 * max 1.0 (abs raw)
                      !acc' <- if needReset then recomputeRing f' else pure raw
                      let !out = if isMean
                                   then if f' == w then acc' * invW else acc' / fromIntegral f'
                                   else acc'
                      VPM.unsafeWrite mv idx out
                      goB (bw .&. (bw - 1)) p' f' acc'
            in goB w0 pos filled s
  goW 0 pos0 filled0 s0

-- | \(O(1)\)-per-element sliding-window sum of width @w@ using an unboxed ring
-- buffer: \(y_i = \sum_{j=\max(0, i-w+1)}^{i} x_j\) for \(w \ge 1\) (identity
-- when \(w \le 1\)). Bounded lookbehind: \(\max(0, w - 1)\).
--
-- >>> runScanList (rollingSum 3) [1.0, 2.0, 3.0, 4.0]
-- [1.0,3.0,6.0,9.0]
rollingSum
  :: Int -- ^ @w@ — sliding window width (\(w \ge 1\); \(w \le 1\) yields identity)
  -> StatefulScan Double Double
rollingSum w
  | w <= 1    = StatefulScan (Just 0) () (\() x -> ((), x)) (DoubleBatchKernel $ \() _ v -> ((), v))
  | otherwise = StatefulScan (Just (w - 1)) (emptyRing w) (stepRingScalar False w) (DoubleBatchKernel (stepRingBatch False w))

-- | \(O(1)\)-per-element sliding-window moving average of width @w@ using an
-- unboxed ring buffer:
-- \(y_i = \frac{1}{\min(i+1, w)} \sum_{j=\max(0, i-w+1)}^{i} x_j\) for
-- \(w \ge 1\) (identity when \(w \le 1\)). Bounded lookbehind: \(\max(0, w - 1)\).
--
-- >>> runScanList (rollingMean 2) [10.0, 20.0, 30.0]
-- [10.0,15.0,25.0]
rollingMean
  :: Int -- ^ @w@ — sliding window width (\(w \ge 1\); \(w \le 1\) yields identity)
  -> StatefulScan Double Double
rollingMean w
  | w <= 1    = StatefulScan (Just 0) () (\() x -> ((), x)) (DoubleBatchKernel $ \() _ v -> ((), v))
  | otherwise = StatefulScan (Just (w - 1)) (emptyRing w) (stepRingScalar True w) (DoubleBatchKernel (stepRingBatch True w))

-- | Exponentially Weighted Moving Average with smoothing factor @alpha@ (\(\alpha\)):
-- \(y_0 = x_0,\; y_t = \alpha x_t + (1 - \alpha) y_{t-1}\) for \(t \ge 1\).
-- Lookbehind: 'Nothing' (unbounded).
--
-- __Preconditions:__
--
-- * Typically \(\alpha \in (0, 1]\) (arbitrary finite @Double@ values are accepted).
--
-- >>> runScanList (ewma 0.5) [10.0, 20.0, 20.0]
-- [10.0,15.0,17.5]
{-# INLINE ewma #-}
ewma
  :: Double -- ^ @alpha@ — smoothing factor \(\alpha\) (typically \(\alpha \in (0, 1]\))
  -> StatefulScan Double Double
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

-- | Segment boundary detector: \(y_0 = \mathrm{True}\) and
-- \(y_t = (x_t \ne x_{t-1})\) for \(t \ge 1\). Bounded lookbehind: \(1\).
--
-- >>> runScanList changed ["A", "A", "B", "B", "A" :: String]
-- [True,False,True,False,True]
{-# INLINE changed #-}
changed :: Eq a => StatefulScan a Bool
changed = StatefulScan (Just 1) Nothing (\mPrev !k ->
  case mPrev of
    Just prev | prev == k -> (Just k, False)
    _                     -> (Just k, True)) NoBatchKernel

-- Specialized unboxed @Double -> Double@ first-difference scan (automatically
-- selected by 'diff' when used on @Double@ via @RULES@).
{-# NOINLINE diffDouble #-}
diffDouble :: StatefulScan Double Double
diffDouble = StatefulScan (Just 1) (False, 0.0 :: Double)
  (\(!hp, !prev) x -> ((True, x), if hp then x - prev else 0.0))
  (DoubleBatchKernel diffDoubleBatch)

{-# RULES
"talos-query/diff-Double" diff = diffDouble
  #-}
