{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExistentialQuantification #-}

-- | Stateful streaming scans (Mealy machines) that compose diagrammatically
-- and preserve state seamlessly across 4,096-row vectorized batch boundaries.
--
-- Modeled on APL's scan (@\\@) and category-theoretic Mealy machines:
-- @st -> a -> (st, b)@.
--
-- == Example: Composed Corridor Temperature Trend (House of Leaves)
--
-- @
-- -- Step-to-step temperature drop smoothed over a 3-reading window:
-- tempTrend :: StatefulScan Double Double
-- tempTrend = diff ⨟ rollingMean 3
--
-- -- Used inside a query:
-- from \@CorridorLog
--   ≫ #newHall   ≔ #hallway ⨟ changed
--   ≫ #dTemp     ≔ #temp_c  ⨟ diff ⨟ rollingMean 3
--   ≫ #cumDepth  ≔ #step_ft ⨟ segmented #newHall runSum
-- @
module Talos.Query.Scan
  ( -- * Core Mealy-machine streaming scan
    StatefulScan(..)
  , ResettableScan(..)
  , (>>>)
  , mapScan
  , lmapScan
  , runScanList
    -- * Concise v2 scan names (plus legacy aliases)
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
    -- * Legacy aliases
  , runningSum
  , runningProd
  , runningMax
  , runningMin
  , runningCount
  , runningMean
  , lagScan
  , diffScan
  , pctChangeScan
  , rollingSumScan
  , rollingMeanScan
  , ewmaScan
  , segmentedSumScan
  , segmentedCountScan
  , changeMaskScan
  ) where

import Control.Category (Category(..), (>>>))
import Data.Int (Int64)
import qualified Data.Sequence as Seq
import Prelude hiding (id, (.))

-- | A pure strict Mealy machine transforming a stream of @a@ into a stream of @b@.
-- Forms a 'Category', 'Functor', and 'Applicative'.
data StatefulScan a b = forall st. StatefulScan !st !(st -> a -> (st, b))

-- | A Mealy machine whose state can be reset to its initial value whenever a
-- boundary bitmask fires (powers APL @segmented #newHall runSum@!).
data ResettableScan a b = forall st. ResettableScan !st !(st -> a -> (st, b))

instance Functor (StatefulScan a) where
  {-# INLINE fmap #-}
  fmap f (StatefulScan s0 step) =
    StatefulScan s0 $ \st a ->
      let (!st', !b) = step st a
      in (st', f b)

instance Applicative (StatefulScan a) where
  {-# INLINE pure #-}
  pure b = StatefulScan () (\() _ -> ((), b))
  {-# INLINE (<*>) #-}
  StatefulScan sf0 stepF <*> StatefulScan sa0 stepA =
    StatefulScan (sf0, sa0) $ \(!sf, !sa) a ->
      let (!sf', !f) = stepF sf a
          (!sa', !x) = stepA sa a
      in ((sf', sa'), f x)

instance Category StatefulScan where
  {-# INLINE id #-}
  id = StatefulScan () (\() a -> ((), a))
  {-# INLINE (.) #-}
  StatefulScan s2 step2 . StatefulScan s1 step1 =
    StatefulScan (s1, s2) $ \(!st1, !st2) a ->
      let (!st1', !b) = step1 st1 a
          (!st2', !c) = step2 st2 b
      in ((st1', st2'), c)

{-# INLINE mapScan #-}
mapScan :: (b -> c) -> StatefulScan a b -> StatefulScan a c
mapScan = fmap

{-# INLINE lmapScan #-}
lmapScan :: (a' -> a) -> StatefulScan a b -> StatefulScan a' b
lmapScan f (StatefulScan s0 step) =
  StatefulScan s0 (\st a' -> step st (f a'))

runScanList :: StatefulScan a b -> [a] -> [b]
runScanList (StatefulScan s0 step) = go s0
  where
    go !_  []     = []
    go !st (x:xs) =
      let (!st', !y) = step st x
      in y : go st' xs

-- | Lift a 'ResettableScan' to reset whenever the accompanying boundary 'Bool' is 'True'.
{-# INLINE segmentedScan #-}
segmentedScan :: StatefulScan a b -> StatefulScan (Bool, a) b
segmentedScan (StatefulScan s0 step) =
  StatefulScan s0 $ \st (!isBoundary, !x) ->
    let !base = if isBoundary then s0 else st
    in step base x

--------------------------------------------------------------------------------
-- Built-in APL-flavored streaming scans
--------------------------------------------------------------------------------

-- | APL @+\@: running sum.
{-# INLINE runSum #-}
runSum :: Num a => StatefulScan a a
runSum = StatefulScan 0 $ \ !acc x ->
  let !acc' = acc + x in (acc', acc')

-- | APL @×\@: running product.
{-# INLINE runProd #-}
runProd :: Num a => StatefulScan a a
runProd = StatefulScan 1 $ \ !acc x ->
  let !acc' = acc * x in (acc', acc')

-- | APL @⌈\@: running maximum.
{-# INLINE runMax #-}
runMax :: Ord a => StatefulScan a a
runMax = StatefulScan Nothing $ \st x ->
  case st of
    Nothing -> (Just x, x)
    Just m  -> let !m' = max m x in (Just m', m')

-- | APL @⌊\@: running minimum.
{-# INLINE runMin #-}
runMin :: Ord a => StatefulScan a a
runMin = StatefulScan Nothing $ \st x ->
  case st of
    Nothing -> (Just x, x)
    Just m  -> let !m' = min m x in (Just m', m')

-- | 1-based running counter.
{-# INLINE runCount #-}
runCount :: StatefulScan a Int64
runCount = StatefulScan (0 :: Int64) $ \ !n _ ->
  let !n' = n + 1 in (n', n')

-- | Online running mean.
{-# INLINE runMean #-}
runMean :: StatefulScan Double Double
runMean = StatefulScan (0 :: Int, 0.0 :: Double) $ \(!n, !mu) x ->
  let !n'  = n + 1
      !mu' = mu + (x - mu) / fromIntegral n'
  in ((n', mu'), mu')

-- | Lag by @k@ elements, emitting @fill@ for the leading @k@ rows.
lag :: a -> Int -> StatefulScan a a
lag fill k
  | k <= 0    = id
  | otherwise = StatefulScan (Seq.replicate k fill) $ \buf x ->
      case Seq.viewl buf of
        Seq.EmptyL   -> (Seq.empty, fill)
        old Seq.:< t -> (t Seq.|> x, old)

-- | First difference: @x - prev@ (emitting @0@ on the first element).
{-# INLINE diff #-}
diff :: Num a => StatefulScan a a
diff = StatefulScan Nothing $ \st x ->
  case st of
    Nothing   -> (Just x, 0)
    Just prev -> (Just x, x - prev)

-- | Percentage change: @(x - prev) / prev@.
{-# INLINE pctChange #-}
pctChange :: StatefulScan Double Double
pctChange = StatefulScan Nothing $ \st x ->
  case st of
    Nothing   -> (Just x, 0.0)
    Just prev ->
      let !r = if prev == 0.0 then 0.0 else (x - prev) / prev
      in (Just x, r)

-- | O(1)-per-element sliding-window sum of width @w@.
rollingSum :: Int -> StatefulScan Double Double
rollingSum w
  | w <= 1    = id
  | otherwise = StatefulScan (Seq.empty :: Seq.Seq Double, 0.0 :: Double) $ \(!buf, !s) x ->
      if Seq.length buf < w
        then let !s' = s + x in ((buf Seq.|> x, s'), s')
        else case Seq.viewl buf of
          Seq.EmptyL   -> ((Seq.singleton x, x), x)
          old Seq.:< t -> let !s' = s + x - old in ((t Seq.|> x, s'), s')

-- | O(1)-per-element sliding-window moving average of width @w@.
rollingMean :: Int -> StatefulScan Double Double
rollingMean w
  | w <= 1    = id
  | otherwise = StatefulScan (Seq.empty :: Seq.Seq Double, 0.0 :: Double) $ \(!buf, !s) x ->
      if Seq.length buf < w
        then
          let !s'   = s + x
              !buf' = buf Seq.|> x
          in ((buf', s'), s' / fromIntegral (Seq.length buf'))
        else case Seq.viewl buf of
          Seq.EmptyL   -> ((Seq.singleton x, x), x)
          old Seq.:< t ->
            let !s' = s + x - old
            in ((t Seq.|> x, s'), s' / fromIntegral w)

-- | Exponentially Weighted Moving Average with smoothing factor @alpha@.
{-# INLINE ewma #-}
ewma :: Double -> StatefulScan Double Double
ewma !alpha =
  let !oneMinus = 1.0 - alpha
  in StatefulScan Nothing $ \st x ->
       case st of
         Nothing  -> (Just x, x)
         Just cur ->
           let !cur' = alpha * x + oneMinus * cur
           in (Just cur', cur')

-- | Emits 'True' on the first row and whenever the value changes from the
-- previous row — producing an APL boundary bitmask (@#hallway ⨟ changed@)!
{-# INLINE changed #-}
changed :: Eq a => StatefulScan a Bool
changed = StatefulScan Nothing $ \mPrev !k ->
  case mPrev of
    Just prev | prev == k -> (Just k, False)
    _                     -> (Just k, True)

-- Backwards-compatible aliases
runningSum :: Num a => StatefulScan a a; runningSum = runSum
runningProd :: Num a => StatefulScan a a; runningProd = runProd
runningMax :: Ord a => StatefulScan a a; runningMax = runMax
runningMin :: Ord a => StatefulScan a a; runningMin = runMin
runningCount :: StatefulScan a Int64; runningCount = runCount
runningMean :: StatefulScan Double Double; runningMean = runMean
lagScan :: a -> Int -> StatefulScan a a; lagScan = lag
diffScan :: Num a => StatefulScan a a; diffScan = diff
pctChangeScan :: StatefulScan Double Double; pctChangeScan = pctChange
rollingSumScan :: Int -> StatefulScan Double Double; rollingSumScan = rollingSum
rollingMeanScan :: Int -> StatefulScan Double Double; rollingMeanScan = rollingMean
ewmaScan :: Double -> StatefulScan Double Double; ewmaScan = ewma
changeMaskScan :: Eq k => StatefulScan k Bool; changeMaskScan = changed

{-# INLINE segmentedSumScan #-}
segmentedSumScan :: Eq k => StatefulScan (k, Double) Double
segmentedSumScan = StatefulScan (Nothing, 0.0 :: Double) $ \(!mKey, !acc) (!k, !x) ->
  let !base = case mKey of
        Just prevK | prevK == k -> acc
        _                       -> 0.0
      !acc' = base + x
  in ((Just k, acc'), acc')

{-# INLINE segmentedCountScan #-}
segmentedCountScan :: Eq k => StatefulScan k Int64
segmentedCountScan = StatefulScan (Nothing, 0 :: Int64) $ \(!mKey, !acc) !k ->
  let !acc' = case mKey of
        Just prevK | prevK == k -> acc + 1
        _                       -> 1
  in ((Just k, acc'), acc')
