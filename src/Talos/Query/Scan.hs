{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE ExistentialQuantification #-}

-- | Stateful streaming scans (Mealy machines) that compose diagrammatically
-- via 'Control.Category.Category' (@>>>@) and preserve state seamlessly across
-- 4,096-row vectorized batch boundaries.
--
-- Modeled on APL's scan (@\\@) and category-theoretic Mealy machines:
-- @st -> a -> (st, b)@.
module Talos.Query.Scan
  ( -- * Core Mealy-machine streaming scan
    StatefulScan(..)
  , mapScan
  , lmapScan
  , runScanList
    -- * Built-in APL-flavored streaming scans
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

import Control.Category (Category(..))
import Data.Int (Int64)
import qualified Data.Sequence as Seq
import Prelude hiding (id, (.))

-- | A pure strict Mealy machine transforming a stream of @a@ into a stream of @b@.
--
-- Forms a 'Category' (diagrammatic composition @s1 >>> s2@), 'Functor', and
-- 'Applicative' (parallel fan-out on the same input stream).
data StatefulScan a b = forall st. StatefulScan !st !(st -> a -> (st, b))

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

-- | Post-map the output of a scan.
{-# INLINE mapScan #-}
mapScan :: (b -> c) -> StatefulScan a b -> StatefulScan a c
mapScan = fmap

-- | Pre-map the input of a scan (contravariant).
{-# INLINE lmapScan #-}
lmapScan :: (a' -> a) -> StatefulScan a b -> StatefulScan a' b
lmapScan f (StatefulScan s0 step) =
  StatefulScan s0 (\st a' -> step st (f a'))

-- | Execute a 'StatefulScan' over a plain list (handy for testing / oracles).
runScanList :: StatefulScan a b -> [a] -> [b]
runScanList (StatefulScan s0 step) = go s0
  where
    go !_  []     = []
    go !st (x:xs) =
      let (!st', !y) = step st x
      in y : go st' xs

--------------------------------------------------------------------------------
-- Built-in APL-flavored streaming scans
--------------------------------------------------------------------------------

-- | APL @+\@: running sum.
{-# INLINE runningSum #-}
runningSum :: Num a => StatefulScan a a
runningSum = StatefulScan 0 $ \ !acc x ->
  let !acc' = acc + x in (acc', acc')

-- | APL @×\@: running product.
{-# INLINE runningProd #-}
runningProd :: Num a => StatefulScan a a
runningProd = StatefulScan 1 $ \ !acc x ->
  let !acc' = acc * x in (acc', acc')

-- | APL @⌈\@: running maximum.
{-# INLINE runningMax #-}
runningMax :: Ord a => StatefulScan a a
runningMax = StatefulScan Nothing $ \st x ->
  case st of
    Nothing -> (Just x, x)
    Just m  -> let !m' = max m x in (Just m', m')

-- | APL @⌊\@: running minimum.
{-# INLINE runningMin #-}
runningMin :: Ord a => StatefulScan a a
runningMin = StatefulScan Nothing $ \st x ->
  case st of
    Nothing -> (Just x, x)
    Just m  -> let !m' = min m x in (Just m', m')

-- | 1-based running row counter (0, 1, 2, ... -> 1, 2, 3, ...).
{-# INLINE runningCount #-}
runningCount :: StatefulScan a Int64
runningCount = StatefulScan (0 :: Int64) $ \ !n _ ->
  let !n' = n + 1 in (n', n')

-- | Online running mean.
{-# INLINE runningMean #-}
runningMean :: StatefulScan Double Double
runningMean = StatefulScan (0 :: Int, 0.0 :: Double) $ \(!n, !mu) x ->
  let !n'  = n + 1
      !mu' = mu + (x - mu) / fromIntegral n'
  in ((n', mu'), mu')

-- | Lag by @k@ elements, emitting @fill@ for the first @k@ elements.
lagScan :: a -> Int -> StatefulScan a a
lagScan fill k
  | k <= 0    = id
  | otherwise = StatefulScan (Seq.replicate k fill) $ \buf x ->
      case Seq.viewl buf of
        Seq.EmptyL   -> (Seq.empty, fill)
        old Seq.:< t -> (t Seq.|> x, old)

-- | First difference: @x - prev@ (emitting @0@ for the first element).
{-# INLINE diffScan #-}
diffScan :: Num a => StatefulScan a a
diffScan = StatefulScan Nothing $ \st x ->
  case st of
    Nothing   -> (Just x, 0)
    Just prev -> (Just x, x - prev)

-- | Percentage change: @(x - prev) / prev@ (emitting @0.0@ when no prev or @prev == 0@).
{-# INLINE pctChangeScan #-}
pctChangeScan :: StatefulScan Double Double
pctChangeScan = StatefulScan Nothing $ \st x ->
  case st of
    Nothing   -> (Just x, 0.0)
    Just prev ->
      let !r = if prev == 0.0 then 0.0 else (x - prev) / prev
      in (Just x, r)

-- | O(1)-per-element sliding-window sum of width @w@.
rollingSumScan :: Int -> StatefulScan Double Double
rollingSumScan w
  | w <= 1    = id
  | otherwise = StatefulScan (Seq.empty :: Seq.Seq Double, 0.0 :: Double) $ \(!buf, !s) x ->
      if Seq.length buf < w
        then let !s' = s + x in ((buf Seq.|> x, s'), s')
        else case Seq.viewl buf of
          Seq.EmptyL   -> ((Seq.singleton x, x), x)
          old Seq.:< t -> let !s' = s + x - old in ((t Seq.|> x, s'), s')

-- | O(1)-per-element sliding-window moving average of width @w@.
rollingMeanScan :: Int -> StatefulScan Double Double
rollingMeanScan w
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
{-# INLINE ewmaScan #-}
ewmaScan :: Double -> StatefulScan Double Double
ewmaScan !alpha =
  let !oneMinus = 1.0 - alpha
  in StatefulScan Nothing $ \st x ->
       case st of
         Nothing  -> (Just x, x)
         Just cur ->
           let !cur' = alpha * x + oneMinus * cur
           in (Just cur', cur')

-- | Segmented running sum: resets to @0@ whenever the partition key @k@ changes
-- (classic APL/BQN partition-scan without sorting!).
{-# INLINE segmentedSumScan #-}
segmentedSumScan :: Eq k => StatefulScan (k, Double) Double
segmentedSumScan = StatefulScan (Nothing, 0.0 :: Double) $ \(!mKey, !acc) (!k, !x) ->
  let !base = case mKey of
        Just prevK | prevK == k -> acc
        _                       -> 0.0
      !acc' = base + x
  in ((Just k, acc'), acc')

-- | Segmented 1-based counter: resets to @1@ whenever the key @k@ changes.
{-# INLINE segmentedCountScan #-}
segmentedCountScan :: Eq k => StatefulScan k Int64
segmentedCountScan = StatefulScan (Nothing, 0 :: Int64) $ \(!mKey, !acc) !k ->
  let !acc' = case mKey of
        Just prevK | prevK == k -> acc + 1
        _                       -> 1
  in ((Just k, acc'), acc')

-- | Emits 'True' on the first element and whenever the key changes from the
-- previous element (produces segment boundary indicators!).
{-# INLINE changeMaskScan #-}
changeMaskScan :: Eq k => StatefulScan k Bool
changeMaskScan = StatefulScan Nothing $ \mPrev !k ->
  case mPrev of
    Just prev | prev == k -> (Just k, False)
    _                     -> (Just k, True)
