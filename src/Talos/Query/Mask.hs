{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | First-class packed bitmasks ('Mask') — subobjects of a 4,096-row columnar
-- batch — with APL / BQN / q-inspired bit-parallel operations and a shared
-- 'Boolean' lattice typeclass supporting both Unicode (@∧@, @∨@, @∖@, @¬@)
-- and ASCII (@.&@, @.|@, @.\\@, @neg@) operators.
--
-- A 4,096-row batch's active mask is just @64 x Word64 = 512 bytes@, fitting
-- cleanly inside L1 cache. All reductions walk ONLY active bits via hardware
-- @TZCNT@ (@countTrailingZeros@) + @w .&. (w - 1)@.
--
-- == Example: Subobject Algebra over a Toy Batch
--
-- @
-- let impossible = maskFromList [True, False, True, True]
--     cold       = maskFromList [True, True, False, True]
-- maskCount (impossible ∧ cold)   -- 2 (indices 0 and 3)
-- maskCount (impossible ∖ cold)   -- 1 (index 2)
-- maskWhere (impossible ∧ cold)   -- [0, 3]  (APL ⍸)
-- @
module Talos.Query.Mask
  ( -- * Shared Boolean / Subobject Lattice Typeclass
    Boolean(..)
  , (∧)
  , (∨)
  , (∖)
  , (¬)
  , (.&)
  , (.|)
  , (.\)
  , (.^)
  , neg
    -- * Packed bitmask representation
  , Mask(..)
  , wordCountFor
  , tailMaskFor
  , maskTrue
  , maskFalse
  , maskFromList
  , maskToList
  , maskTest
    -- * Concrete Mask operations
  , maskAnd
  , maskOr
  , maskXor
  , maskNot
  , maskAndNot
  , maskCount
  , maskAny
  , maskAll
  , maskNone
    -- * APL / q primitives: where (⍸), compress (/), select (?)
  , maskWhere
  , maskCompressPrim
  , maskCompressBoxed
  , maskSelectPrim
  , maskSelectBoxed
    -- * Vectorized numeric comparisons -> Mask
  , cmpDoubleEq
  , cmpDoubleNe
  , cmpDoubleLt
  , cmpDoubleLe
  , cmpDoubleGt
  , cmpDoubleGe
  , cmpDoubleBetween
  , cmpInt64Eq
  , cmpInt64Ne
  , cmpInt64Lt
  , cmpInt64Le
  , cmpInt64Gt
  , cmpInt64Ge
  , cmpInt64Between
    -- * Zero-allocation masked reductions (TZCNT active-bit loops)
  , maskSumDouble
  , maskSumInt64
  , maskDotDouble
  , maskDotDoubleInt64
  , maskMinDouble
  , maskMaxDouble
  , maskWelfordDouble
  , maskIndicatorDouble
    -- * Vectorized APL scans (\) over dense arrays
  , scanSumDouble
  , scanMaxDouble
  , segmentedScanSumDouble
  , rollingSumDouble
  , rollingMeanDouble
  , lagPrim
  , diffDouble
  , ewmaDouble
  ) where

import Control.DeepSeq (NFData(..))
import Control.Monad.ST (runST)
import Data.Bits
  ( complement, countTrailingZeros, popCount, shiftL, shiftR, testBit
  , (.&.), (.|.), xor
  )
import Data.Int (Int64)
import Data.Primitive.Types (Prim)
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word64)
import GHC.Generics (Generic)

--------------------------------------------------------------------------------
-- Boolean / Subobject Lattice Typeclass (Unicode + ASCII aliases)
--------------------------------------------------------------------------------

-- | Shared Boolean / subobject lattice interface implemented by both runtime
-- packed 'Mask's and symbolic 'Talos.Query.Expr.MaskExpr's.
class Boolean a where
  bAnd    :: a -> a -> a
  bOr     :: a -> a -> a
  bXor    :: a -> a -> a
  bAndNot :: a -> a -> a
  bNot    :: a -> a

infixr 3 ∧, .&
infixr 2 ∨, .|, .^
infixl 3 ∖, .\

-- | Subobject meet (AND — short-circuits raw-byte evaluation on 'MaskExpr'!).
{-# INLINE (∧) #-}
(∧) :: Boolean a => a -> a -> a
(∧) = bAnd

-- | Subobject join (OR).
{-# INLINE (∨) #-}
(∨) :: Boolean a => a -> a -> a
(∨) = bOr

-- | Subobject relative difference (@a ∖ b = a ∧ ¬b@).
{-# INLINE (∖) #-}
(∖) :: Boolean a => a -> a -> a
(∖) = bAndNot

-- | Subobject complement (prefix alias for 'neg'; use as @(¬) m@ or @neg m@).
{-# INLINE (¬) #-}
(¬) :: Boolean a => a -> a
(¬) = bNot

-- | ASCII alias for '∧' (AND).
{-# INLINE (.&) #-}
(.&) :: Boolean a => a -> a -> a
(.&) = bAnd

-- | ASCII alias for '∨' (OR).
{-# INLINE (.|) #-}
(.|) :: Boolean a => a -> a -> a
(.|) = bOr

-- | ASCII alias for '∖' (difference).
{-# INLINE (.\) #-}
(.\) :: Boolean a => a -> a -> a
(.\) = bAndNot

-- | Symmetric difference (XOR).
{-# INLINE (.^) #-}
(.^) :: Boolean a => a -> a -> a
(.^) = bXor

-- | ASCII alias for complement (NOT).
{-# INLINE neg #-}
neg :: Boolean a => a -> a
neg = bNot

instance Boolean Bool where
  bAnd    = (&&)
  bOr     = (||)
  bXor    = (/=)
  bAndNot a b = a && not b
  bNot    = not

instance Boolean Mask where
  bAnd    = maskAnd
  bOr     = maskOr
  bXor    = maskXor
  bAndNot = maskAndNot
  bNot    = maskNot

--------------------------------------------------------------------------------
-- Packed Bitmask Representation
--------------------------------------------------------------------------------

-- | A packed bitmask over @maskLen@ rows.
--
-- Invariant: every unused trailing bit in the final 'Word64' (indices
-- @>= maskLen@) is guaranteed to be @0@, so 'maskCount', 'maskAny',
-- 'maskWhere', and masked reductions never need per-bit bounds checks.
data Mask = Mask
  { maskLen   :: !Int
  , maskWords :: !(VP.Vector Word64)
  } deriving stock (Show, Eq, Generic)

instance NFData Mask where
  rnf (Mask n ws) = n `seq` ws `seq` ()

{-# INLINE wordCountFor #-}
wordCountFor :: Int -> Int
wordCountFor n
  | n <= 0    = 0
  | otherwise = (n + 63) `shiftR` 6

{-# INLINE tailMaskFor #-}
tailMaskFor :: Int -> Word64
tailMaskFor n =
  let !r = n .&. 63
  in if r == 0 then complement 0 else (1 `shiftL` r) - 1

maskTrue :: Int -> Mask
maskTrue n
  | n <= 0    = Mask 0 VP.empty
  | otherwise =
      let !nw = wordCountFor n
          !tm = tailMaskFor n
      in Mask n $ VP.generate nw $ \i ->
           if i == nw - 1 then tm else complement 0

maskFalse :: Int -> Mask
maskFalse n
  | n <= 0    = Mask 0 VP.empty
  | otherwise = Mask n (VP.replicate (wordCountFor n) 0)

maskFromList :: [Bool] -> Mask
maskFromList bs =
  let !v = V.fromList bs
      !n = V.length v
      !nw = wordCountFor n
  in Mask n $ VP.generate nw $ \wIdx ->
       let !base = wIdx `shiftL` 6
           !lim  = min 64 (n - base)
           go !k !acc
             | k >= lim  = acc
             | otherwise =
                 let !b = if V.unsafeIndex v (base + k) then 1 `shiftL` k else 0
                 in go (k + 1) (acc .|. b)
       in go 0 0

maskToList :: Mask -> [Bool]
maskToList m = [maskTest m i | i <- [0 .. maskLen m - 1]]

{-# INLINE maskTest #-}
maskTest :: Mask -> Int -> Bool
maskTest (Mask n ws) i
  | i < 0 || i >= n = False
  | otherwise       = testBit (VP.unsafeIndex ws (i `shiftR` 6)) (i .&. 63)

{-# INLINE maskAnd #-}
maskAnd :: Mask -> Mask -> Mask
maskAnd (Mask n1 w1) (Mask n2 w2) =
  let !n = min n1 n2
      !nw = wordCountFor n
      !tm = tailMaskFor n
  in Mask n $ VP.generate nw $ \i ->
       let !w = VP.unsafeIndex w1 i .&. VP.unsafeIndex w2 i
       in if i == nw - 1 then w .&. tm else w

{-# INLINE maskOr #-}
maskOr :: Mask -> Mask -> Mask
maskOr (Mask n1 w1) (Mask n2 w2) =
  let !n = min n1 n2
      !nw = wordCountFor n
      !tm = tailMaskFor n
  in Mask n $ VP.generate nw $ \i ->
       let !w = VP.unsafeIndex w1 i .|. VP.unsafeIndex w2 i
       in if i == nw - 1 then w .&. tm else w

{-# INLINE maskXor #-}
maskXor :: Mask -> Mask -> Mask
maskXor (Mask n1 w1) (Mask n2 w2) =
  let !n = min n1 n2
      !nw = wordCountFor n
      !tm = tailMaskFor n
  in Mask n $ VP.generate nw $ \i ->
       let !w = VP.unsafeIndex w1 i `xor` VP.unsafeIndex w2 i
       in if i == nw - 1 then w .&. tm else w

{-# INLINE maskAndNot #-}
maskAndNot :: Mask -> Mask -> Mask
maskAndNot (Mask n1 w1) (Mask n2 w2) =
  let !n = min n1 n2
      !nw = wordCountFor n
      !tm = tailMaskFor n
  in Mask n $ VP.generate nw $ \i ->
       let !w = VP.unsafeIndex w1 i .&. complement (VP.unsafeIndex w2 i)
       in if i == nw - 1 then w .&. tm else w

{-# INLINE maskNot #-}
maskNot :: Mask -> Mask
maskNot (Mask n ws)
  | n <= 0    = Mask 0 VP.empty
  | otherwise =
      let !nw = VP.length ws
          !tm = tailMaskFor n
      in Mask n $ VP.generate nw $ \i ->
           let !w = complement (VP.unsafeIndex ws i)
           in if i == nw - 1 then w .&. tm else w

{-# INLINE maskCount #-}
maskCount :: Mask -> Int
maskCount (Mask _ ws) = go 0 0
  where
    !nw = VP.length ws
    go !i !acc
      | i >= nw   = acc
      | otherwise = go (i + 1) (acc + popCount (VP.unsafeIndex ws i))

{-# INLINE maskAny #-}
maskAny :: Mask -> Bool
maskAny (Mask _ ws) = go 0
  where
    !nw = VP.length ws
    go !i
      | i >= nw                  = False
      | VP.unsafeIndex ws i /= 0 = True
      | otherwise                = go (i + 1)

{-# INLINE maskNone #-}
maskNone :: Mask -> Bool
maskNone = not . maskAny

{-# INLINE maskAll #-}
maskAll :: Mask -> Bool
maskAll m = maskCount m == maskLen m

maskWhere :: Mask -> VP.Vector Int
maskWhere m@(Mask _ ws) =
  let !cnt = maskCount m
  in if cnt == 0
       then VP.empty
       else runST $ do
         mv <- VPM.unsafeNew cnt
         let !nw = VP.length ws
             goW !wIdx !outIdx
               | wIdx >= nw = VP.unsafeFreeze mv
               | otherwise  =
                   let !base = wIdx `shiftL` 6
                       !w0   = VP.unsafeIndex ws wIdx
                       goB !w !o
                         | w == 0    = goW (wIdx + 1) o
                         | otherwise = do
                             let !bit = countTrailingZeros w
                             VPM.unsafeWrite mv o (base + bit)
                             goB (w .&. (w - 1)) (o + 1)
                   in goB w0 outIdx
         goW 0 0

{-# INLINE maskCompressPrim #-}
maskCompressPrim :: Prim a => Mask -> VP.Vector a -> VP.Vector a
maskCompressPrim m@(Mask _ ws) src =
  let !cnt = maskCount m
  in if cnt == 0
       then VP.empty
       else if cnt == maskLen m && cnt == VP.length src
         then src
         else runST $ do
           mv <- VPM.unsafeNew cnt
           let !nw = VP.length ws
               goW !wIdx !outIdx
                 | wIdx >= nw = VP.unsafeFreeze mv
                 | otherwise  =
                     let !base = wIdx `shiftL` 6
                         !w0   = VP.unsafeIndex ws wIdx
                         goB !w !o
                           | w == 0    = goW (wIdx + 1) o
                           | otherwise = do
                               let !bit = countTrailingZeros w
                               VPM.unsafeWrite mv o (VP.unsafeIndex src (base + bit))
                               goB (w .&. (w - 1)) (o + 1)
                     in goB w0 outIdx
           goW 0 0

maskCompressBoxed :: Mask -> V.Vector a -> V.Vector a
maskCompressBoxed m@(Mask _ ws) src =
  let !cnt = maskCount m
  in if cnt == 0
       then V.empty
       else if cnt == maskLen m && cnt == V.length src
         then src
         else runST $ do
           mv <- VM.unsafeNew cnt
           let !nw = VP.length ws
               goW !wIdx !outIdx
                 | wIdx >= nw = V.unsafeFreeze mv
                 | otherwise  =
                     let !base = wIdx `shiftL` 6
                         !w0   = VP.unsafeIndex ws wIdx
                         goB !w !o
                           | w == 0    = goW (wIdx + 1) o
                           | otherwise = do
                               let !bit = countTrailingZeros w
                               VM.unsafeWrite mv o (V.unsafeIndex src (base + bit))
                               goB (w .&. (w - 1)) (o + 1)
                     in goB w0 outIdx
           goW 0 0

{-# INLINE maskSelectPrim #-}
maskSelectPrim :: Prim a => Mask -> VP.Vector a -> VP.Vector a -> VP.Vector a
maskSelectPrim m a b =
  let !n = min (maskLen m) (min (VP.length a) (VP.length b))
  in VP.generate n $ \i ->
       if maskTest m i then VP.unsafeIndex a i else VP.unsafeIndex b i

maskSelectBoxed :: Mask -> V.Vector a -> V.Vector a -> V.Vector a
maskSelectBoxed m a b =
  let !n = min (maskLen m) (min (V.length a) (V.length b))
  in V.generate n $ \i ->
       if maskTest m i then V.unsafeIndex a i else V.unsafeIndex b i

{-# INLINE cmpPrimMask #-}
cmpPrimMask :: Prim a => (a -> Bool) -> VP.Vector a -> Mask
cmpPrimMask p src =
  let !n  = VP.length src
      !nw = wordCountFor n
  in Mask n $ VP.generate nw $ \wIdx ->
       let !base = wIdx `shiftL` 6
           !lim  = min 64 (n - base)
           go !k !acc
             | k >= lim  = acc
             | otherwise =
                 let !bit = if p (VP.unsafeIndex src (base + k)) then 1 `shiftL` k else 0
                 in go (k + 1) (acc .|. bit)
       in go 0 0

cmpDoubleEq, cmpDoubleNe, cmpDoubleLt, cmpDoubleLe, cmpDoubleGt, cmpDoubleGe
  :: Double -> VP.Vector Double -> Mask
cmpDoubleEq !v = cmpPrimMask (== v)
cmpDoubleNe !v = cmpPrimMask (/= v)
cmpDoubleLt !v = cmpPrimMask (< v)
cmpDoubleLe !v = cmpPrimMask (<= v)
cmpDoubleGt !v = cmpPrimMask (> v)
cmpDoubleGe !v = cmpPrimMask (>= v)

cmpDoubleBetween :: Double -> Double -> VP.Vector Double -> Mask
cmpDoubleBetween !lo !hi = cmpPrimMask (\x -> x >= lo && x <= hi)

cmpInt64Eq, cmpInt64Ne, cmpInt64Lt, cmpInt64Le, cmpInt64Gt, cmpInt64Ge
  :: Int64 -> VP.Vector Int64 -> Mask
cmpInt64Eq !v = cmpPrimMask (== v)
cmpInt64Ne !v = cmpPrimMask (/= v)
cmpInt64Lt !v = cmpPrimMask (< v)
cmpInt64Le !v = cmpPrimMask (<= v)
cmpInt64Gt !v = cmpPrimMask (> v)
cmpInt64Ge !v = cmpPrimMask (>= v)

cmpInt64Between :: Int64 -> Int64 -> VP.Vector Int64 -> Mask
cmpInt64Between !lo !hi = cmpPrimMask (\x -> x >= lo && x <= hi)

{-# INLINE maskSumDouble #-}
maskSumDouble :: Mask -> VP.Vector Double -> Double
maskSumDouble (Mask _ ws) src = goW 0 0.0
  where
    !nw = VP.length ws
    goW !wIdx !acc
      | wIdx >= nw = acc
      | otherwise  =
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex ws wIdx
              goB !w !s
                | w == 0    = goW (wIdx + 1) s
                | otherwise =
                    let !bit = countTrailingZeros w
                    in goB (w .&. (w - 1)) (s + VP.unsafeIndex src (base + bit))
          in goB w0 acc

{-# INLINE maskSumInt64 #-}
maskSumInt64 :: Mask -> VP.Vector Int64 -> Int64
maskSumInt64 (Mask _ ws) src = goW 0 0
  where
    !nw = VP.length ws
    goW !wIdx !acc
      | wIdx >= nw = acc
      | otherwise  =
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex ws wIdx
              goB !w !s
                | w == 0    = goW (wIdx + 1) s
                | otherwise =
                    let !bit = countTrailingZeros w
                    in goB (w .&. (w - 1)) (s + VP.unsafeIndex src (base + bit))
          in goB w0 acc

{-# INLINE maskDotDouble #-}
maskDotDouble :: Mask -> VP.Vector Double -> VP.Vector Double -> Double
maskDotDouble (Mask _ ws) a b = goW 0 0.0
  where
    !nw = VP.length ws
    goW !wIdx !acc
      | wIdx >= nw = acc
      | otherwise  =
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex ws wIdx
              goB !w !s
                | w == 0    = goW (wIdx + 1) s
                | otherwise =
                    let !bit = countTrailingZeros w
                        !idx = base + bit
                    in goB (w .&. (w - 1)) (s + VP.unsafeIndex a idx * VP.unsafeIndex b idx)
          in goB w0 acc

{-# INLINE maskDotDoubleInt64 #-}
maskDotDoubleInt64 :: Mask -> VP.Vector Double -> VP.Vector Int64 -> Double
maskDotDoubleInt64 (Mask _ ws) a b = goW 0 0.0
  where
    !nw = VP.length ws
    goW !wIdx !acc
      | wIdx >= nw = acc
      | otherwise  =
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex ws wIdx
              goB !w !s
                | w == 0    = goW (wIdx + 1) s
                | otherwise =
                    let !bit = countTrailingZeros w
                        !idx = base + bit
                    in goB (w .&. (w - 1)) (s + VP.unsafeIndex a idx * fromIntegral (VP.unsafeIndex b idx))
          in goB w0 acc

maskMinDouble :: Mask -> VP.Vector Double -> Maybe Double
maskMinDouble (Mask _ ws) src = goW 0 False 0.0
  where
    !nw = VP.length ws
    goW !wIdx !seen !cur
      | wIdx >= nw = if seen then Just cur else Nothing
      | otherwise  =
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex ws wIdx
              goB !w !s !c
                | w == 0    = goW (wIdx + 1) s c
                | otherwise =
                    let !bit = countTrailingZeros w
                        !x   = VP.unsafeIndex src (base + bit)
                        !c'  = if s then min c x else x
                    in goB (w .&. (w - 1)) True c'
          in goB w0 seen cur

maskMaxDouble :: Mask -> VP.Vector Double -> Maybe Double
maskMaxDouble (Mask _ ws) src = goW 0 False 0.0
  where
    !nw = VP.length ws
    goW !wIdx !seen !cur
      | wIdx >= nw = if seen then Just cur else Nothing
      | otherwise  =
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex ws wIdx
              goB !w !s !c
                | w == 0    = goW (wIdx + 1) s c
                | otherwise =
                    let !bit = countTrailingZeros w
                        !x   = VP.unsafeIndex src (base + bit)
                        !c'  = if s then max c x else x
                    in goB (w .&. (w - 1)) True c'
          in goB w0 seen cur

maskWelfordDouble :: Mask -> VP.Vector Double -> (Int, Double, Double)
maskWelfordDouble (Mask _ ws) src = goW 0 0 0.0 0.0
  where
    !nw = VP.length ws
    goW !wIdx !n !mean !m2
      | wIdx >= nw = (n, mean, m2)
      | otherwise  =
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex ws wIdx
              goB !w !k !mu !s2
                | w == 0    = goW (wIdx + 1) k mu s2
                | otherwise =
                    let !bit = countTrailingZeros w
                        !x   = VP.unsafeIndex src (base + bit)
                        !k'  = k + 1
                        !d1  = x - mu
                        !mu' = mu + d1 / fromIntegral k'
                        !d2  = x - mu'
                    in goB (w .&. (w - 1)) k' mu' (s2 + d1 * d2)
          in goB w0 n mean m2

maskIndicatorDouble :: Mask -> VP.Vector Double
maskIndicatorDouble m =
  VP.generate (maskLen m) (\i -> if maskTest m i then 1.0 else 0.0)

scanSumDouble :: VP.Vector Double -> VP.Vector Double
scanSumDouble src =
  let !n = VP.length src
  in if n == 0
       then VP.empty
       else runST $ do
         mv <- VPM.unsafeNew n
         let go !i !acc
               | i >= n    = VP.unsafeFreeze mv
               | otherwise = do
                   let !acc' = acc + VP.unsafeIndex src i
                   VPM.unsafeWrite mv i acc'
                   go (i + 1) acc'
         go 0 0.0

scanMaxDouble :: VP.Vector Double -> VP.Vector Double
scanMaxDouble src =
  let !n = VP.length src
  in if n == 0
       then VP.empty
       else runST $ do
         mv <- VPM.unsafeNew n
         let !x0 = VP.unsafeIndex src 0
         VPM.unsafeWrite mv 0 x0
         let go !i !cur
               | i >= n    = VP.unsafeFreeze mv
               | otherwise = do
                   let !cur' = max cur (VP.unsafeIndex src i)
                   VPM.unsafeWrite mv i cur'
                   go (i + 1) cur'
         go 1 x0

segmentedScanSumDouble :: Mask -> VP.Vector Double -> VP.Vector Double
segmentedScanSumDouble boundary src =
  let !n = min (maskLen boundary) (VP.length src)
  in if n == 0
       then VP.empty
       else runST $ do
         mv <- VPM.unsafeNew n
         let go !i !acc
               | i >= n    = VP.unsafeFreeze mv
               | otherwise = do
                   let !base = if maskTest boundary i then 0.0 else acc
                       !acc' = base + VP.unsafeIndex src i
                   VPM.unsafeWrite mv i acc'
                   go (i + 1) acc'
         go 0 0.0

rollingSumDouble :: Int -> VP.Vector Double -> VP.Vector Double
rollingSumDouble w src
  | w <= 1 || VP.null src = src
  | otherwise =
      let !n = VP.length src
      in runST $ do
        mv <- VPM.unsafeNew n
        let go !i !acc
              | i >= n    = VP.unsafeFreeze mv
              | otherwise = do
                  let !addX = VP.unsafeIndex src i
                      !subX = if i >= w then VP.unsafeIndex src (i - w) else 0.0
                      !acc' = acc + addX - subX
                  VPM.unsafeWrite mv i acc'
                  go (i + 1) acc'
        go 0 0.0

rollingMeanDouble :: Int -> VP.Vector Double -> VP.Vector Double
rollingMeanDouble w src
  | w <= 1 || VP.null src = src
  | otherwise =
      let !n = VP.length src
      in runST $ do
        mv <- VPM.unsafeNew n
        let go !i !acc
              | i >= n    = VP.unsafeFreeze mv
              | otherwise = do
                  let !addX = VP.unsafeIndex src i
                      !subX = if i >= w then VP.unsafeIndex src (i - w) else 0.0
                      !acc' = acc + addX - subX
                      !cnt  = min (i + 1) w
                  VPM.unsafeWrite mv i (acc' / fromIntegral cnt)
                  go (i + 1) acc'
        go 0 0.0

lagPrim :: Prim a => a -> Int -> VP.Vector a -> VP.Vector a
lagPrim fill k src
  | k <= 0    = src
  | otherwise =
      let !n = VP.length src
      in VP.generate n $ \i ->
           if i < k then fill else VP.unsafeIndex src (i - k)

diffDouble :: VP.Vector Double -> VP.Vector Double
diffDouble src =
  let !n = VP.length src
  in if n == 0
       then VP.empty
       else VP.generate n $ \i ->
         if i == 0 then 0.0 else VP.unsafeIndex src i - VP.unsafeIndex src (i - 1)

ewmaDouble :: Double -> VP.Vector Double -> VP.Vector Double
ewmaDouble !alpha src =
  let !n = VP.length src
  in if n == 0
       then VP.empty
       else runST $ do
         mv <- VPM.unsafeNew n
         let !x0 = VP.unsafeIndex src 0
         VPM.unsafeWrite mv 0 x0
         let !oneMinus = 1.0 - alpha
             go !i !cur
               | i >= n    = VP.unsafeFreeze mv
               | otherwise = do
                   let !cur' = alpha * VP.unsafeIndex src i + oneMinus * cur
                   VPM.unsafeWrite mv i cur'
                   go (i + 1) cur'
         go 1 x0
