{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE CPP #-}
{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE UnboxedTuples #-}
-- Work around GHC 10 -g2 DWARF SourceNote ticks wrapping shuffleWord8X16#
-- index literals (both local w32Block16# and inlined Data.Talos.Simd.Vec16).
{-# OPTIONS_GHC -g0 #-}

-- | Packed 64-bit row bitmasks — t'Mask' — with the shared 'Boolean' lattice
-- typeclass, 128-bit SIMD ('Word8X16#' \/ 'Word32X4#') vector comparisons,
-- masked reductions, and dense array scans.
--
-- A 4,096-row batch's active mask occupies @64 x Word64 = 512@ bytes.
-- All reductions iterate only set bits via @countTrailingZeros@ and
-- @w .&. (w - 1)@.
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
    -- * 128-bit GHC SIMD (Word8X16#) byte-column comparisons -> Mask
  , cmpWord8Eq
  , cmpWord8Ne
  , cmpWord8Lt
  , cmpWord8Le
  , cmpWord8Gt
  , cmpWord8Ge
  , maskCmpWord8Eq
  , maskCmpWord8Ne
  , maskCmpWord8Lt
  , maskCmpWord8Le
  , maskCmpWord8Gt
  , maskCmpWord8Ge
    -- * 128-bit GHC SIMD (Word32X4#) 32-bit unsigned column comparisons -> Mask
  , cmpWord32Eq
  , cmpWord32Ne
  , cmpWord32Lt
  , cmpWord32Le
  , cmpWord32Gt
  , cmpWord32Ge
  , maskCmpWord32Eq
  , maskCmpWord32Ne
  , maskCmpWord32Lt
  , maskCmpWord32Le
  , maskCmpWord32Gt
  , maskCmpWord32Ge
    -- * Masked reductions (TZCNT active-bit loops)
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
import Data.Primitive.ByteArray (ByteArray(..))
import Data.Primitive.Types (Prim)
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word8, Word32, Word64)
import GHC.Exts
import GHC.Generics (Generic)
import GHC.Prim
#if __GLASGOW_HASKELL__ >= 1000
import Data.Talos.Simd.Vec16
  ( bitMask16#, eqVec16#, finishSingleMask#, reduce4to16#
  , splat16#, splat16W8#
  )
import GHC.Word (Word32(..), Word64(..))
#else
import GHC.Word (Word8(..), Word32(..), Word64(..))

-- Editor-only shim (cabal.project.hls builds with GHC 9.14 for HLS, where
-- talos-simd builds with -f-simd and omits Vec16 SIMD exports). GHC 10 builds
-- import these primitives directly from Data.Talos.Simd.Vec16.
andWord8X16#, orWord8X16#, xorWord8X16# :: Word8X16# -> Word8X16# -> Word8X16#
andWord8X16# = lanewise8X16# andWord8#
orWord8X16#  = lanewise8X16# orWord8#
xorWord8X16# = lanewise8X16# xorWord8#

lanewise8X16# :: (Word8# -> Word8# -> Word8#) -> Word8X16# -> Word8X16# -> Word8X16#
lanewise8X16# f x y =
  case unpackWord8X16# x of
    (# a0, a1, a2, a3, a4, a5, a6, a7, a8, a9, a10, a11, a12, a13, a14, a15 #) ->
      case unpackWord8X16# y of
        (# b0, b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11, b12, b13, b14, b15 #) ->
          packWord8X16#
            (# f a0 b0, f a1 b1, f a2 b2, f a3 b3, f a4 b4, f a5 b5, f a6 b6, f a7 b7
             , f a8 b8, f a9 b9, f a10 b10, f a11 b11, f a12 b12, f a13 b13, f a14 b14, f a15 b15 #)

xorWord32X4# :: Word32X4# -> Word32X4# -> Word32X4#
xorWord32X4# x y =
  case unpackWord32X4# x of
    (# a0, a1, a2, a3 #) ->
      case unpackWord32X4# y of
        (# b0, b1, b2, b3 #) ->
          packWord32X4# (# xorWord32# a0 b0, xorWord32# a1 b1, xorWord32# a2 b2, xorWord32# a3 b3 #)

splat16# :: Word# -> Word8X16#
splat16# w = broadcastWord8X16# (wordToWord8# w)

splat16W8# :: Word8 -> Word8X16#
splat16W8# (W8# b#) = broadcastWord8X16# b#

bitMask16# :: (# #) -> Word8X16#
bitMask16# (# #) = packWord8X16#
  (# wordToWord8# 0x01##, wordToWord8# 0x02##, wordToWord8# 0x04##, wordToWord8# 0x08##
   , wordToWord8# 0x10##, wordToWord8# 0x20##, wordToWord8# 0x40##, wordToWord8# 0x80##
   , wordToWord8# 0x01##, wordToWord8# 0x02##, wordToWord8# 0x04##, wordToWord8# 0x08##
   , wordToWord8# 0x10##, wordToWord8# 0x20##, wordToWord8# 0x40##, wordToWord8# 0x80## #)

eqVec16# :: Word8X16# -> Word8X16# -> Word8X16# -> Word8X16#
eqVec16# vOne vTarget v =
  let !d = xorWord8X16# v vTarget
      !m = minWord8X16# d vOne
  in minusWord8X16# m vOne

pairOr# :: Word8X16# -> Word8X16# -> Word8X16#
pairOr# a b =
  orWord8X16#
    (shuffleWord8X16# a b (# 0#,2#,4#,6#,8#,10#,12#,14#, 16#,18#,20#,22#,24#,26#,28#,30# #))
    (shuffleWord8X16# a b (# 1#,3#,5#,7#,9#,11#,13#,15#, 17#,19#,21#,23#,25#,27#,29#,31# #))

reduce4to16# :: Word8X16# -> Word8X16# -> Word8X16# -> Word8X16# -> Word8X16# -> Word8X16#
reduce4to16# vBitMask m0 m1 m2 m3 =
  let !b0 = andWord8X16# m0 vBitMask
      !b1 = andWord8X16# m1 vBitMask
      !b2 = andWord8X16# m2 vBitMask
      !b3 = andWord8X16# m3 vBitMask
      !p0 = pairOr# b0 b1
      !p1 = pairOr# b2 b3
  in pairOr# p0 p1

finishSingleMask# :: Word8X16# -> Word64#
finishSingleMask# q =
  let !c = pairOr# q q
      !(# lo, _ #) = unpackWord64X2# (unsafeCoerce# c :: Word64X2#)
  in lo
#endif

--------------------------------------------------------------------------------
-- Boolean / Subobject Lattice Typeclass (Unicode + ASCII aliases)
--------------------------------------------------------------------------------

-- $setup
-- >>> import Data.Int (Int64)
-- >>> import qualified Data.Vector.Primitive as VP
-- >>> import Talos.Query.Mask

-- | Shared Boolean \/ subobject lattice interface implemented by both runtime
-- packed t'Mask's and symbolic @MaskExpr@s.
--
-- Lattice identities (for equal-length masks or symbolic predicates):
--
-- * Commutativity & associativity of \(\wedge\), \(\vee\), and \(\oplus\) ('.^').
-- * Absorption: \(a \wedge (a \vee b) = a\) and \(a \vee (a \wedge b) = a\).
-- * Distributivity: \(a \wedge (b \vee c) = (a \wedge b) \vee (a \wedge c)\).
-- * De Morgan's laws: \(\neg(a \wedge b) = \neg a \vee \neg b\) and
--   \(\neg(a \vee b) = \neg a \wedge \neg b\).
-- * Involution: \(\neg(\neg a) = a\).
-- * Derived operations: \(a \setminus b = a \wedge \neg b\) and
--   \(a \oplus b = (a \setminus b) \vee (b \setminus a)\).
--
-- >>> let a = maskFromList [True, True, False, False]
-- >>> let b = maskFromList [False, True, True, False]
-- >>> maskToList (a ∧ b)
-- [False,True,False,False]
-- >>> maskToList (a ∨ b)
-- [True,True,True,False]
-- >>> maskToList (a ∖ b)
-- [True,False,False,False]
-- >>> maskToList (a .^ b)
-- [True,False,True,False]
-- >>> maskToList (neg a)
-- [False,False,True,True]
class Boolean a where
  bAnd    :: a -> a -> a
  bOr     :: a -> a -> a
  bXor    :: a -> a -> a
  bAndNot :: a -> a -> a
  bNot    :: a -> a

infixr 3 ∧, .&
infixr 2 ∨, .|, .^
infixl 3 .\, ∖

-- | Subobject meet (AND; short-circuits raw-byte evaluation on @MaskExpr@).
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
-- Invariants:
--
-- * \(0 \le \mathrm{maskLen}\;m \le 64 \cdot \mathrm{VP.length}\;(\mathrm{maskWords}\;m)\).
-- * \(\mathrm{VP.length}\;(\mathrm{maskWords}\;m) = \mathrm{wordCountFor}\;(\mathrm{maskLen}\;m) = \lceil \mathrm{maskLen}\;m / 64 \rceil\).
-- * \(\forall i \ge \mathrm{maskLen}\;m.\; \mathrm{bit}_i(m) = 0\) (all unused
--   trailing bits in the final 'Word64' are \(0\)).
--
-- Prefer smart constructors ('maskTrue', 'maskFalse', 'maskFromList') when
-- constructing a t'Mask' to preserve these invariants.
data Mask = Mask
  { maskLen   :: !Int
    -- ^ Logical number of rows represented by this bitmask.
  , maskWords :: !(VP.Vector Word64)
    -- ^ Packed 64-bit little-endian bitset words (length @'wordCountFor' maskLen@).
  } deriving stock (Show, Eq, Generic)

instance NFData Mask where
  rnf (Mask n ws) = n `seq` ws `seq` ()

-- | Number of 'Word64' words required to store @n@ bits:
-- \(\lceil \max(0, n) / 64 \rceil\).
--
-- >>> (wordCountFor 0, wordCountFor 64, wordCountFor 65, wordCountFor 4096)
-- (0,1,2,64)
{-# INLINE wordCountFor #-}
wordCountFor
  :: Int -- ^ @n@ — logical bit count
  -> Int
wordCountFor n
  | n <= 0    = 0
  | otherwise = (n + 63) `shiftR` 6

-- | Bitmask covering the valid bits in the final 'Word64' for a mask of
-- logical length @n@.
--
-- __Preconditions:__
--
-- * \(0 \le n\) (when \(n \equiv 0 \pmod{64}\), returns @0xFFFFFFFFFFFFFFFF@).
--
-- >>> tailMaskFor 4
-- 15
{-# INLINE tailMaskFor #-}
tailMaskFor
  :: Int -- ^ @n@ — logical bit count
  -> Word64
tailMaskFor n =
  let !r = n .&. 63
  in if r == 0 then complement 0 else (1 `shiftL` r) - 1

-- | Construct a t'Mask' of length \(\max(0, n)\) with all bits set to 'True'.
maskTrue
  :: Int -- ^ @n@ — logical row count (clamped to \(0\) if \(n \le 0\))
  -> Mask
maskTrue n
  | n <= 0    = Mask 0 VP.empty
  | otherwise =
      let !nw = wordCountFor n
          !tm = tailMaskFor n
      in Mask n $ VP.generate nw $ \i ->
           if i == nw - 1 then tm else complement 0

-- | Construct a t'Mask' of length \(\max(0, n)\) with all bits set to 'False'.
maskFalse
  :: Int -- ^ @n@ — logical row count (clamped to \(0\) if \(n \le 0\))
  -> Mask
maskFalse n
  | n <= 0    = Mask 0 VP.empty
  | otherwise = Mask n (VP.replicate (wordCountFor n) 0)

-- | Pack a list of 'Bool's into a t'Mask'.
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

-- | Unpack a t'Mask' into a list of 'Bool's of length @maskLen m@.
maskToList
  :: Mask -- ^ @m@ — source bitmask
  -> [Bool]
maskToList m = [maskTest m i | i <- [0 .. maskLen m - 1]]

-- | Test bit @i@ of @m@. For \(0 \le i < \mathrm{maskLen}\;m\), returns bit
-- \(i\); returns 'False' when \(i < 0\) or \(i \ge \mathrm{maskLen}\;m\).
{-# INLINE maskTest #-}
maskTest
  :: Mask -- ^ @m@ — source bitmask
  -> Int  -- ^ @i@ — 0-based bit index (\(0 \le i < \mathrm{maskLen}\;m\))
  -> Bool
maskTest (Mask n ws) i
  | i < 0 || i >= n = False
  | otherwise       = testBit (VP.unsafeIndex ws (i `shiftR` 6)) (i .&. 63)

-- | Bitwise intersection (AND) of @a@ and @b@, with length
-- \(\min(\mathrm{maskLen}\;a, \mathrm{maskLen}\;b)\).
{-# INLINE maskAnd #-}
maskAnd
  :: Mask -- ^ @a@ — left bitmask
  -> Mask -- ^ @b@ — right bitmask
  -> Mask
maskAnd (Mask n1 w1) (Mask n2 w2) =
  let !n = min n1 n2
      !nw = wordCountFor n
      !tm = tailMaskFor n
  in Mask n $ VP.generate nw $ \i ->
       let !w = VP.unsafeIndex w1 i .&. VP.unsafeIndex w2 i
       in if i == nw - 1 then w .&. tm else w

-- | Bitwise union (OR) of @a@ and @b@, with length
-- \(\min(\mathrm{maskLen}\;a, \mathrm{maskLen}\;b)\).
{-# INLINE maskOr #-}
maskOr
  :: Mask -- ^ @a@ — left bitmask
  -> Mask -- ^ @b@ — right bitmask
  -> Mask
maskOr (Mask n1 w1) (Mask n2 w2) =
  let !n = min n1 n2
      !nw = wordCountFor n
      !tm = tailMaskFor n
  in Mask n $ VP.generate nw $ \i ->
       let !w = VP.unsafeIndex w1 i .|. VP.unsafeIndex w2 i
       in if i == nw - 1 then w .&. tm else w

-- | Bitwise symmetric difference (XOR) of @a@ and @b@, with length
-- \(\min(\mathrm{maskLen}\;a, \mathrm{maskLen}\;b)\).
{-# INLINE maskXor #-}
maskXor
  :: Mask -- ^ @a@ — left bitmask
  -> Mask -- ^ @b@ — right bitmask
  -> Mask
maskXor (Mask n1 w1) (Mask n2 w2) =
  let !n = min n1 n2
      !nw = wordCountFor n
      !tm = tailMaskFor n
  in Mask n $ VP.generate nw $ \i ->
       let !w = VP.unsafeIndex w1 i `xor` VP.unsafeIndex w2 i
       in if i == nw - 1 then w .&. tm else w

-- | Bitwise relative difference (@a .&. complement b@), with length
-- \(\min(\mathrm{maskLen}\;a, \mathrm{maskLen}\;b)\).
{-# INLINE maskAndNot #-}
maskAndNot
  :: Mask -- ^ @a@ — minuend bitmask
  -> Mask -- ^ @b@ — subtrahend bitmask
  -> Mask
maskAndNot (Mask n1 w1) (Mask n2 w2) =
  let !n = min n1 n2
      !nw = wordCountFor n
      !tm = tailMaskFor n
  in Mask n $ VP.generate nw $ \i ->
       let !w = VP.unsafeIndex w1 i .&. complement (VP.unsafeIndex w2 i)
       in if i == nw - 1 then w .&. tm else w

-- | Bitwise complement (NOT) of @m@, preserving the trailing-zero invariant
-- \(\forall i \ge \mathrm{maskLen}\;m.\; \mathrm{bit}_i(\neg m) = 0\).
{-# INLINE maskNot #-}
maskNot
  :: Mask -- ^ @m@ — source bitmask
  -> Mask
maskNot (Mask n ws)
  | n <= 0    = Mask 0 VP.empty
  | otherwise =
      let !nw = VP.length ws
          !tm = tailMaskFor n
      in Mask n $ VP.generate nw $ \i ->
           let !w = complement (VP.unsafeIndex ws i)
           in if i == nw - 1 then w .&. tm else w

-- | Count the number of set ('True') bits via @popCount@:
-- \(\sum_{i=0}^{\mathrm{maskLen}\;m - 1} \mathrm{bit}_i(m)\).
--
-- >>> maskCount (maskFromList [True, False, True, True])
-- 3
{-# INLINE maskCount #-}
maskCount
  :: Mask -- ^ @m@ — source bitmask
  -> Int
maskCount (Mask _ ws) = go 0 0
  where
    !nw = VP.length ws
    go !i !acc
      | i >= nw   = acc
      | otherwise = go (i + 1) (acc + popCount (VP.unsafeIndex ws i))

-- | Return 'True' iff at least one bit in @m@ is set.
{-# INLINE maskAny #-}
maskAny
  :: Mask -- ^ @m@ — source bitmask
  -> Bool
maskAny (Mask _ ws) = go 0
  where
    !nw = VP.length ws
    go !i
      | i >= nw                  = False
      | VP.unsafeIndex ws i /= 0 = True
      | otherwise                = go (i + 1)

-- | Return 'True' iff no bits in @m@ are set.
{-# INLINE maskNone #-}
maskNone
  :: Mask -- ^ @m@ — source bitmask
  -> Bool
maskNone = not . maskAny

-- | Return 'True' iff every bit in \([0, \mathrm{maskLen}\;m)\) is set.
{-# INLINE maskAll #-}
maskAll
  :: Mask -- ^ @m@ — source bitmask
  -> Bool
maskAll m = maskCount m == maskLen m

-- | APL /where/ (@⍸@): strictly ascending 0-based indices
-- \(0 \le i_0 < i_1 < \dots < i_{c-1} < \mathrm{maskLen}\;m\) of all set bits
-- in @m@, where \(c = \mathrm{maskCount}\;m\) and \(\mathrm{bit}_{i_j}(m) = 1\).
--
-- >>> maskWhere (maskFromList [False, True, False, True])
-- [1,3]
maskWhere
  :: Mask -- ^ @m@ — source bitmask
  -> VP.Vector Int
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
                   in if w0 == 0
                        then goW (wIdx + 1) outIdx
                        else if w0 == maxBound
                          then
                            let goD !bit !o
                                  | bit >= 64 = goW (wIdx + 1) o
                                  | otherwise = do
                                      VPM.unsafeWrite mv o (base + bit)
                                      goD (bit + 1) (o + 1)
                            in goD 0 outIdx
                          else
                            let goB !w !o
                                  | w == 0    = goW (wIdx + 1) o
                                  | otherwise = do
                                      let !bit = countTrailingZeros w
                                      VPM.unsafeWrite mv o (base + bit)
                                      goB (w .&. (w - 1)) (o + 1)
                            in goB w0 outIdx
         goW 0 0

-- | APL /compress/ (@/@) for unboxed primitive vectors: extract elements of
-- @src@ at indices where @m@ is 'True', preserving relative order.
--
-- Normally \(\mathrm{VP.length}\;\mathrm{src} \ge \mathrm{maskLen}\;m\); if
-- \(\mathrm{VP.length}\;\mathrm{src} < \mathrm{maskLen}\;m\), @m@ is clamped
-- to \(\mathrm{VP.length}\;\mathrm{src}\).
--
-- >>> maskCompressPrim (maskFromList [True, False, True]) (VP.fromList [10.0, 20.0, 30.0 :: Double])
-- [10.0,30.0]
{-# INLINE maskCompressPrim #-}
maskCompressPrim
  :: Prim a
  => Mask        -- ^ @m@ — selection bitmask
  -> VP.Vector a -- ^ @src@ — source primitive vector (\(\mathrm{VP.length}\;\mathrm{src} \ge \mathrm{maskLen}\;m\))
  -> VP.Vector a
maskCompressPrim m0 src
  | maskLen m0 > VP.length src = maskCompressPrim (maskAnd m0 (maskTrue (VP.length src))) src
  | otherwise =
      let m@(Mask _ ws) = m0
          !cnt = maskCount m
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
                         in if w0 == 0
                              then goW (wIdx + 1) outIdx
                              else if w0 == maxBound
                                then
                                  let goD !bit !o
                                        | bit >= 64 = goW (wIdx + 1) o
                                        | otherwise = do
                                            VPM.unsafeWrite mv o (VP.unsafeIndex src (base + bit))
                                            goD (bit + 1) (o + 1)
                                  in goD 0 outIdx
                                else
                                  let goB !w !o
                                        | w == 0    = goW (wIdx + 1) o
                                        | otherwise = do
                                            let !bit = countTrailingZeros w
                                            VPM.unsafeWrite mv o (VP.unsafeIndex src (base + bit))
                                            goB (w .&. (w - 1)) (o + 1)
                                  in goB w0 outIdx
               goW 0 0

-- | APL /compress/ (@/@) for boxed vectors: extract elements of @src@ at
-- indices where @m@ is 'True', preserving relative order.
--
-- Normally \(\mathrm{V.length}\;\mathrm{src} \ge \mathrm{maskLen}\;m\); if
-- \(\mathrm{V.length}\;\mathrm{src} < \mathrm{maskLen}\;m\), @m@ is clamped
-- to \(\mathrm{V.length}\;\mathrm{src}\).
maskCompressBoxed
  :: Mask       -- ^ @m@ — selection bitmask
  -> V.Vector a -- ^ @src@ — source boxed vector (\(\mathrm{V.length}\;\mathrm{src} \ge \mathrm{maskLen}\;m\))
  -> V.Vector a
maskCompressBoxed m0 src
  | maskLen m0 > V.length src = maskCompressBoxed (maskAnd m0 (maskTrue (V.length src))) src
  | otherwise =
      let m@(Mask _ ws) = m0
          !cnt = maskCount m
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
                         in if w0 == 0
                              then goW (wIdx + 1) outIdx
                              else if w0 == maxBound
                                then
                                  let goD !bit !o
                                        | bit >= 64 = goW (wIdx + 1) o
                                        | otherwise = do
                                            VM.unsafeWrite mv o (V.unsafeIndex src (base + bit))
                                            goD (bit + 1) (o + 1)
                                  in goD 0 outIdx
                                else
                                  let goB !w !o
                                        | w == 0    = goW (wIdx + 1) o
                                        | otherwise = do
                                            let !bit = countTrailingZeros w
                                            VM.unsafeWrite mv o (V.unsafeIndex src (base + bit))
                                            goB (w .&. (w - 1)) (o + 1)
                                  in goB w0 outIdx
               goW 0 0

-- | Element-wise conditional selection (@if m[i] then a[i] else b[i]@) on
-- unboxed primitive vectors, truncated to
-- \(\min(\mathrm{maskLen}\;m, \mathrm{VP.length}\;a, \mathrm{VP.length}\;b)\).
--
-- >>> maskSelectPrim (maskFromList [True, False, True]) (VP.fromList [1, 2, 3 :: Int64]) (VP.fromList [10, 20, 30])
-- [1,20,3]
{-# INLINE maskSelectPrim #-}
maskSelectPrim
  :: Prim a
  => Mask        -- ^ @m@ — selector bitmask
  -> VP.Vector a -- ^ @a@ — values selected where @m@ is 'True'
  -> VP.Vector a -- ^ @b@ — values selected where @m@ is 'False'
  -> VP.Vector a
maskSelectPrim m a b =
  let !n = min (maskLen m) (min (VP.length a) (VP.length b))
  in VP.generate n $ \i ->
       if maskTest m i then VP.unsafeIndex a i else VP.unsafeIndex b i

-- | Element-wise conditional selection (@if m[i] then a[i] else b[i]@) on
-- boxed vectors, truncated to
-- \(\min(\mathrm{maskLen}\;m, \mathrm{V.length}\;a, \mathrm{V.length}\;b)\).
maskSelectBoxed
  :: Mask       -- ^ @m@ — selector bitmask
  -> V.Vector a -- ^ @a@ — values selected where @m@ is 'True'
  -> V.Vector a -- ^ @b@ — values selected where @m@ is 'False'
  -> V.Vector a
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

-- | Vectorized @Double@ equality comparison (\(x_i = v\)) producing a t'Mask'.
cmpDoubleEq
  :: Double           -- ^ @v@ — comparison threshold
  -> VP.Vector Double -- ^ @src@ — input column vector
  -> Mask
cmpDoubleEq !v = cmpPrimMask (== v)

-- | Vectorized @Double@ inequality comparison (\(x_i \ne v\)) producing a t'Mask'.
cmpDoubleNe
  :: Double           -- ^ @v@ — comparison threshold
  -> VP.Vector Double -- ^ @src@ — input column vector
  -> Mask
cmpDoubleNe !v = cmpPrimMask (/= v)

-- | Vectorized @Double@ less-than comparison (\(x_i < v\)) producing a t'Mask'.
cmpDoubleLt
  :: Double           -- ^ @v@ — comparison threshold
  -> VP.Vector Double -- ^ @src@ — input column vector
  -> Mask
cmpDoubleLt !v = cmpPrimMask (< v)

-- | Vectorized @Double@ less-than-or-equal comparison (\(x_i \le v\)) producing a t'Mask'.
cmpDoubleLe
  :: Double           -- ^ @v@ — comparison threshold
  -> VP.Vector Double -- ^ @src@ — input column vector
  -> Mask
cmpDoubleLe !v = cmpPrimMask (<= v)

-- | Vectorized @Double@ greater-than comparison (\(x_i > v\)) producing a t'Mask'.
--
-- >>> maskToList (cmpDoubleGt 5.0 (VP.fromList [3.0, 5.0, 7.5]))
-- [False,False,True]
cmpDoubleGt
  :: Double           -- ^ @v@ — comparison threshold
  -> VP.Vector Double -- ^ @src@ — input column vector
  -> Mask
cmpDoubleGt !v = cmpPrimMask (> v)

-- | Vectorized @Double@ greater-than-or-equal comparison (\(x_i \ge v\)) producing a t'Mask'.
cmpDoubleGe
  :: Double           -- ^ @v@ — comparison threshold
  -> VP.Vector Double -- ^ @src@ — input column vector
  -> Mask
cmpDoubleGe !v = cmpPrimMask (>= v)

-- | Vectorized inclusive @Double@ range check (\(\mathrm{lo} \le x_i \le \mathrm{hi}\))
-- producing a t'Mask'.
--
-- >>> maskToList (cmpDoubleBetween 2.0 5.0 (VP.fromList [1.0, 2.0, 4.0, 6.0]))
-- [False,True,True,False]
cmpDoubleBetween
  :: Double           -- ^ @lo@ — inclusive lower bound
  -> Double           -- ^ @hi@ — inclusive upper bound
  -> VP.Vector Double -- ^ @src@ — input column vector
  -> Mask
cmpDoubleBetween !lo !hi = cmpPrimMask (\x -> x >= lo && x <= hi)

-- | Vectorized @Int64@ equality comparison (\(x_i = v\)) producing a t'Mask'.
cmpInt64Eq
  :: Int64           -- ^ @v@ — comparison threshold
  -> VP.Vector Int64 -- ^ @src@ — input column vector
  -> Mask
cmpInt64Eq !v = cmpPrimMask (== v)

-- | Vectorized @Int64@ inequality comparison (\(x_i \ne v\)) producing a t'Mask'.
cmpInt64Ne
  :: Int64           -- ^ @v@ — comparison threshold
  -> VP.Vector Int64 -- ^ @src@ — input column vector
  -> Mask
cmpInt64Ne !v = cmpPrimMask (/= v)

-- | Vectorized @Int64@ less-than comparison (\(x_i < v\)) producing a t'Mask'.
cmpInt64Lt
  :: Int64           -- ^ @v@ — comparison threshold
  -> VP.Vector Int64 -- ^ @src@ — input column vector
  -> Mask
cmpInt64Lt !v = cmpPrimMask (< v)

-- | Vectorized @Int64@ less-than-or-equal comparison (\(x_i \le v\)) producing a t'Mask'.
cmpInt64Le
  :: Int64           -- ^ @v@ — comparison threshold
  -> VP.Vector Int64 -- ^ @src@ — input column vector
  -> Mask
cmpInt64Le !v = cmpPrimMask (<= v)

-- | Vectorized @Int64@ greater-than comparison (\(x_i > v\)) producing a t'Mask'.
cmpInt64Gt
  :: Int64           -- ^ @v@ — comparison threshold
  -> VP.Vector Int64 -- ^ @src@ — input column vector
  -> Mask
cmpInt64Gt !v = cmpPrimMask (> v)

-- | Vectorized @Int64@ greater-than-or-equal comparison (\(x_i \ge v\)) producing a t'Mask'.
--
-- >>> maskToList (cmpInt64Ge 10 (VP.fromList [5, 10, 15]))
-- [False,True,True]
cmpInt64Ge
  :: Int64           -- ^ @v@ — comparison threshold
  -> VP.Vector Int64 -- ^ @src@ — input column vector
  -> Mask
cmpInt64Ge !v = cmpPrimMask (>= v)

-- | Vectorized inclusive @Int64@ range check (\(\mathrm{lo} \le x_i \le \mathrm{hi}\))
-- producing a t'Mask'.
cmpInt64Between
  :: Int64           -- ^ @lo@ — inclusive lower bound
  -> Int64           -- ^ @hi@ — inclusive upper bound
  -> VP.Vector Int64 -- ^ @src@ — input column vector
  -> Mask
cmpInt64Between !lo !hi = cmpPrimMask (\x -> x >= lo && x <= hi)

--------------------------------------------------------------------------------
-- 128-bit GHC SIMD (Word8X16#) Byte-Column Comparisons -> Mask
--
-- Processes 64 consecutive Word8 lanes (4 x 128-bit NEON/SSE vectors) directly
-- into ONE Word64 bitmask word via GHC's native Word8X16# primops.
--------------------------------------------------------------------------------

-- Unsigned lane-wise @v <= vTarget@: @min(v, vTarget) == v@ -> 0xFF/0x00.
{-# INLINE w8LeVec16# #-}
w8LeVec16# :: Word8X16# -> Word8X16# -> Word8X16# -> Word8X16#
w8LeVec16# vOne vTarget v =
  eqVec16# vOne v (minWord8X16# v vTarget)

-- Unsigned lane-wise @v >= vTarget@: @max(v, vTarget) == v@ -> 0xFF/0x00.
{-# INLINE w8GeVec16# #-}
w8GeVec16# :: Word8X16# -> Word8X16# -> Word8X16# -> Word8X16#
w8GeVec16# vOne vTarget v =
  eqVec16# vOne v (maxWord8X16# v vTarget)

{-# INLINE simdWord8MaskCore #-}
simdWord8MaskCore
  :: (Word8X16# -> Word8X16# -> Word8X16# -> Word8X16#)
  -> Bool
  -> (Word8 -> Bool)
  -> Word8
  -> Mask
  -> VP.Vector Word8
  -> Mask
simdWord8MaskCore vecCmp !invertOut scalarPred !t (Mask n activeWs) v@(VP.Vector (I# vOff#) (I# vLen#) (ByteArray ba#)) =
  let !vOne     = splat16# 1##
      !vTarget  = splat16W8# t
      !vBitMask = bitMask16# (# #)
      !effLen = min n (I# vLen#)
      !nw     = wordCountFor effLen
  in Mask effLen $ VP.generate nw $ \wIdx ->
       let !base@(I# base#) = wIdx `shiftL` 6
           !w0              = VP.unsafeIndex activeWs wIdx
       in if w0 == 0
            then 0
            else if base + 64 <= effLen
              then
                let !bo# = vOff# +# base#
                    !c0  = indexWord8ArrayAsWord8X16# ba# bo#
                    !c1  = indexWord8ArrayAsWord8X16# ba# (bo# +# 16#)
                    !c2  = indexWord8ArrayAsWord8X16# ba# (bo# +# 32#)
                    !c3  = indexWord8ArrayAsWord8X16# ba# (bo# +# 48#)
                    !m64 = W64# (finishSingleMask# (reduce4to16# vBitMask
                             (vecCmp vOne vTarget c0)
                             (vecCmp vOne vTarget c1)
                             (vecCmp vOne vTarget c2)
                             (vecCmp vOne vTarget c3)))
                in if invertOut then w0 .&. complement m64 else w0 .&. m64
              else
                let go !w !acc
                      | w == 0    = acc
                      | otherwise =
                          let !bit = countTrailingZeros w
                              !idx = base + bit
                              !acc' = if idx < effLen && scalarPred (VP.unsafeIndex v idx)
                                        then acc .|. (1 `shiftL` bit)
                                        else acc
                          in go (w .&. (w - 1)) acc'
                in go w0 0

-- | Masked 128-bit SIMD @Word8@ equality comparison (\(\mathrm{active}_i \land v_i = t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord8Eq
  :: Word8           -- ^ @t@ — comparison target byte
  -> Mask            -- ^ @active@ — active-row bitmask
  -> VP.Vector Word8 -- ^ @v@ — input byte vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord8Eq !t = simdWord8MaskCore eqVec16# False (== t) t

-- | Masked 128-bit SIMD @Word8@ inequality comparison (\(\mathrm{active}_i \land v_i \ne t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord8Ne
  :: Word8           -- ^ @t@ — comparison target byte
  -> Mask            -- ^ @active@ — active-row bitmask
  -> VP.Vector Word8 -- ^ @v@ — input byte vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord8Ne !t = simdWord8MaskCore eqVec16# True  (/= t) t

-- | Masked 128-bit SIMD @Word8@ less-than comparison (\(\mathrm{active}_i \land v_i < t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord8Lt
  :: Word8           -- ^ @t@ — comparison target byte
  -> Mask            -- ^ @active@ — active-row bitmask
  -> VP.Vector Word8 -- ^ @v@ — input byte vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord8Lt !t = simdWord8MaskCore w8GeVec16# True  (<  t) t

-- | Masked 128-bit SIMD @Word8@ less-than-or-equal comparison (\(\mathrm{active}_i \land v_i \le t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord8Le
  :: Word8           -- ^ @t@ — comparison target byte
  -> Mask            -- ^ @active@ — active-row bitmask
  -> VP.Vector Word8 -- ^ @v@ — input byte vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord8Le !t = simdWord8MaskCore w8LeVec16# False (<= t) t

-- | Masked 128-bit SIMD @Word8@ greater-than comparison (\(\mathrm{active}_i \land v_i > t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord8Gt
  :: Word8           -- ^ @t@ — comparison target byte
  -> Mask            -- ^ @active@ — active-row bitmask
  -> VP.Vector Word8 -- ^ @v@ — input byte vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord8Gt !t = simdWord8MaskCore w8LeVec16# True  (>  t) t

-- | Masked 128-bit SIMD @Word8@ greater-than-or-equal comparison (\(\mathrm{active}_i \land v_i \ge t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord8Ge
  :: Word8           -- ^ @t@ — comparison target byte
  -> Mask            -- ^ @active@ — active-row bitmask
  -> VP.Vector Word8 -- ^ @v@ — input byte vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord8Ge !t = simdWord8MaskCore w8GeVec16# False (>= t) t

-- | 128-bit SIMD @Word8@ equality comparison (\(v_i = t\)) producing a t'Mask'.
--
-- >>> maskCount (cmpWord8Eq 7 (VP.generate 128 (\i -> fromIntegral (i `mod` 16))))
-- 8
cmpWord8Eq
  :: Word8           -- ^ @t@ — comparison target byte
  -> VP.Vector Word8 -- ^ @v@ — input byte vector
  -> Mask
cmpWord8Eq !t v = maskCmpWord8Eq t (maskTrue (VP.length v)) v

-- | 128-bit SIMD @Word8@ inequality comparison (\(v_i \ne t\)) producing a t'Mask'.
cmpWord8Ne
  :: Word8           -- ^ @t@ — comparison target byte
  -> VP.Vector Word8 -- ^ @v@ — input byte vector
  -> Mask
cmpWord8Ne !t v = maskCmpWord8Ne t (maskTrue (VP.length v)) v

-- | 128-bit SIMD @Word8@ less-than comparison (\(v_i < t\)) producing a t'Mask'.
cmpWord8Lt
  :: Word8           -- ^ @t@ — comparison target byte
  -> VP.Vector Word8 -- ^ @v@ — input byte vector
  -> Mask
cmpWord8Lt !t v = maskCmpWord8Lt t (maskTrue (VP.length v)) v

-- | 128-bit SIMD @Word8@ less-than-or-equal comparison (\(v_i \le t\)) producing a t'Mask'.
cmpWord8Le
  :: Word8           -- ^ @t@ — comparison target byte
  -> VP.Vector Word8 -- ^ @v@ — input byte vector
  -> Mask
cmpWord8Le !t v = maskCmpWord8Le t (maskTrue (VP.length v)) v

-- | 128-bit SIMD @Word8@ greater-than comparison (\(v_i > t\)) producing a t'Mask'.
cmpWord8Gt
  :: Word8           -- ^ @t@ — comparison target byte
  -> VP.Vector Word8 -- ^ @v@ — input byte vector
  -> Mask
cmpWord8Gt !t v = maskCmpWord8Gt t (maskTrue (VP.length v)) v

-- | 128-bit SIMD @Word8@ greater-than-or-equal comparison (\(v_i \ge t\)) producing a t'Mask'.
cmpWord8Ge
  :: Word8           -- ^ @t@ — comparison target byte
  -> VP.Vector Word8 -- ^ @v@ — input byte vector
  -> Mask
cmpWord8Ge !t v = maskCmpWord8Ge t (maskTrue (VP.length v)) v

--------------------------------------------------------------------------------
-- 128-bit GHC SIMD (Word32X4#) Unsigned 32-Bit Column Comparisons -> Mask
--
-- Compares 4 Word32 lanes per 128-bit vector, narrows 16 lanes (4 vectors)
-- into one Word8X16# match mask via shuffleWord8X16#, and packs 64 lanes into
-- ONE Word64 bitmask word via reduce4to16# / finishSingleMask#.
--------------------------------------------------------------------------------

{-# INLINE w32EqVec4# #-}
w32EqVec4# :: Word32X4# -> Word32X4# -> Word32X4# -> Word32X4#
w32EqVec4# vOne vTarget v =
  let !d = xorWord32X4# v vTarget
      !m = minWord32X4# d vOne
  in minusWord32X4# m vOne

{-# INLINE w32LeVec4# #-}
w32LeVec4# :: Word32X4# -> Word32X4# -> Word32X4# -> Word32X4#
w32LeVec4# vOne vTarget v =
  w32EqVec4# vOne v (minWord32X4# v vTarget)

{-# INLINE w32GeVec4# #-}
w32GeVec4# :: Word32X4# -> Word32X4# -> Word32X4# -> Word32X4#
w32GeVec4# vOne vTarget v =
  w32EqVec4# vOne v (maxWord32X4# v vTarget)

{-# INLINE w32Block16# #-}
w32Block16#
  :: (Word32X4# -> Word32X4# -> Word32X4# -> Word32X4#)
  -> Word32X4#
  -> Word32X4#
  -> ByteArray#
  -> Int#
  -> Word8X16#
w32Block16# vecCmp vOne vTarget ba# elOff# =
  let !r0 = unsafeCoerce# (vecCmp vOne vTarget (indexWord32ArrayAsWord32X4# ba# elOff#))           :: Word8X16#
      !r1 = unsafeCoerce# (vecCmp vOne vTarget (indexWord32ArrayAsWord32X4# ba# (elOff# +# 4#)))   :: Word8X16#
      !r2 = unsafeCoerce# (vecCmp vOne vTarget (indexWord32ArrayAsWord32X4# ba# (elOff# +# 8#)))   :: Word8X16#
      !r3 = unsafeCoerce# (vecCmp vOne vTarget (indexWord32ArrayAsWord32X4# ba# (elOff# +# 12#)))  :: Word8X16#
      !p0 = shuffleWord8X16# r0 r1 (# 0#,4#,8#,12#, 16#,20#,24#,28#, 0#,0#,0#,0#, 0#,0#,0#,0# #)
      !p1 = shuffleWord8X16# r2 r3 (# 0#,4#,8#,12#, 16#,20#,24#,28#, 0#,0#,0#,0#, 0#,0#,0#,0# #)
  in shuffleWord8X16# p0 p1 (# 0#,1#,2#,3#,4#,5#,6#,7#, 16#,17#,18#,19#,20#,21#,22#,23# #)

{-# INLINE simdWord32MaskCore #-}
simdWord32MaskCore
  :: (Word32X4# -> Word32X4# -> Word32X4# -> Word32X4#)
  -> Bool
  -> (Word32 -> Bool)
  -> Word32
  -> Mask
  -> VP.Vector Word32
  -> Mask
simdWord32MaskCore vecCmp !invertOut scalarPred !(W32# t#) (Mask n activeWs) v@(VP.Vector (I# vOff#) (I# vLen#) (ByteArray ba#)) =
  let !vOne     = broadcastWord32X4# (wordToWord32# 1##)
      !vTarget  = broadcastWord32X4# t#
      !vBitMask = bitMask16# (# #)
      !effLen = min n (I# vLen#)
      !nw     = wordCountFor effLen
  in Mask effLen $ VP.generate nw $ \wIdx ->
       let !base@(I# base#) = wIdx `shiftL` 6
           !w0              = VP.unsafeIndex activeWs wIdx
       in if w0 == 0
            then 0
            else if base + 64 <= effLen && popCount w0 > 16
              then
                let !eo# = vOff# +# base#
                    !b0  = w32Block16# vecCmp vOne vTarget ba# eo#
                    !b1  = w32Block16# vecCmp vOne vTarget ba# (eo# +# 16#)
                    !b2  = w32Block16# vecCmp vOne vTarget ba# (eo# +# 32#)
                    !b3  = w32Block16# vecCmp vOne vTarget ba# (eo# +# 48#)
                    !m64 = W64# (finishSingleMask# (reduce4to16# vBitMask b0 b1 b2 b3))
                in if invertOut then w0 .&. complement m64 else w0 .&. m64
              else
                let go !w !acc
                      | w == 0    = acc
                      | otherwise =
                          let !bit = countTrailingZeros w
                              !idx = base + bit
                              !acc' = if idx < effLen && scalarPred (VP.unsafeIndex v idx)
                                        then acc .|. (1 `shiftL` bit)
                                        else acc
                          in go (w .&. (w - 1)) acc'
                in go w0 0

-- | Masked 128-bit SIMD @Word32@ equality comparison (\(\mathrm{active}_i \land v_i = t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord32Eq
  :: Word32           -- ^ @t@ — comparison target word
  -> Mask             -- ^ @active@ — active-row bitmask
  -> VP.Vector Word32 -- ^ @v@ — input word vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord32Eq !t = simdWord32MaskCore w32EqVec4# False (== t) t

-- | Masked 128-bit SIMD @Word32@ inequality comparison (\(\mathrm{active}_i \land v_i \ne t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord32Ne
  :: Word32           -- ^ @t@ — comparison target word
  -> Mask             -- ^ @active@ — active-row bitmask
  -> VP.Vector Word32 -- ^ @v@ — input word vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord32Ne !t = simdWord32MaskCore w32EqVec4# True  (/= t) t

-- | Masked 128-bit SIMD @Word32@ less-than comparison (\(\mathrm{active}_i \land v_i < t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord32Lt
  :: Word32           -- ^ @t@ — comparison target word
  -> Mask             -- ^ @active@ — active-row bitmask
  -> VP.Vector Word32 -- ^ @v@ — input word vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord32Lt !t = simdWord32MaskCore w32GeVec4# True  (<  t) t

-- | Masked 128-bit SIMD @Word32@ less-than-or-equal comparison (\(\mathrm{active}_i \land v_i \le t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord32Le
  :: Word32           -- ^ @t@ — comparison target word
  -> Mask             -- ^ @active@ — active-row bitmask
  -> VP.Vector Word32 -- ^ @v@ — input word vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord32Le !t = simdWord32MaskCore w32LeVec4# False (<= t) t

-- | Masked 128-bit SIMD @Word32@ greater-than comparison (\(\mathrm{active}_i \land v_i > t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord32Gt
  :: Word32           -- ^ @t@ — comparison target word
  -> Mask             -- ^ @active@ — active-row bitmask
  -> VP.Vector Word32 -- ^ @v@ — input word vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord32Gt !t = simdWord32MaskCore w32LeVec4# True  (>  t) t

-- | Masked 128-bit SIMD @Word32@ greater-than-or-equal comparison (\(\mathrm{active}_i \land v_i \ge t\)),
-- with length \(\min(\mathrm{maskLen}\;\mathrm{active}, \mathrm{VP.length}\;v)\).
maskCmpWord32Ge
  :: Word32           -- ^ @t@ — comparison target word
  -> Mask             -- ^ @active@ — active-row bitmask
  -> VP.Vector Word32 -- ^ @v@ — input word vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;\mathrm{active}\))
  -> Mask
maskCmpWord32Ge !t = simdWord32MaskCore w32GeVec4# False (>= t) t

-- | 128-bit SIMD @Word32@ equality comparison (\(v_i = t\)) producing a t'Mask'.
cmpWord32Eq
  :: Word32           -- ^ @t@ — comparison target word
  -> VP.Vector Word32 -- ^ @v@ — input word vector
  -> Mask
cmpWord32Eq !t v = maskCmpWord32Eq t (maskTrue (VP.length v)) v

-- | 128-bit SIMD @Word32@ inequality comparison (\(v_i \ne t\)) producing a t'Mask'.
cmpWord32Ne
  :: Word32           -- ^ @t@ — comparison target word
  -> VP.Vector Word32 -- ^ @v@ — input word vector
  -> Mask
cmpWord32Ne !t v = maskCmpWord32Ne t (maskTrue (VP.length v)) v

-- | 128-bit SIMD @Word32@ less-than comparison (\(v_i < t\)) producing a t'Mask'.
cmpWord32Lt
  :: Word32           -- ^ @t@ — comparison target word
  -> VP.Vector Word32 -- ^ @v@ — input word vector
  -> Mask
cmpWord32Lt !t v = maskCmpWord32Lt t (maskTrue (VP.length v)) v

-- | 128-bit SIMD @Word32@ less-than-or-equal comparison (\(v_i \le t\)) producing a t'Mask'.
cmpWord32Le
  :: Word32           -- ^ @t@ — comparison target word
  -> VP.Vector Word32 -- ^ @v@ — input word vector
  -> Mask
cmpWord32Le !t v = maskCmpWord32Le t (maskTrue (VP.length v)) v

-- | 128-bit SIMD @Word32@ greater-than comparison (\(v_i > t\)) producing a t'Mask'.
cmpWord32Gt
  :: Word32           -- ^ @t@ — comparison target word
  -> VP.Vector Word32 -- ^ @v@ — input word vector
  -> Mask
cmpWord32Gt !t v = maskCmpWord32Gt t (maskTrue (VP.length v)) v

-- | 128-bit SIMD @Word32@ greater-than-or-equal comparison (\(v_i \ge t\)) producing a t'Mask'.
--
-- >>> maskCount (cmpWord32Ge 100 (VP.generate 128 fromIntegral))
-- 28
cmpWord32Ge
  :: Word32           -- ^ @t@ — comparison target word
  -> VP.Vector Word32 -- ^ @v@ — input word vector
  -> Mask
cmpWord32Ge !t v = maskCmpWord32Ge t (maskTrue (VP.length v)) v

--------------------------------------------------------------------------------
-- Masked Reductions (TZCNT active-bit loops)
--------------------------------------------------------------------------------

-- | Sum @Double@ elements at indices where @m@ is set:
-- \(\sum_{i : \mathrm{bit}_i(m) = 1} \mathrm{src}_i\). Clamps @m@ to
-- \(\mathrm{VP.length}\;\mathrm{src}\) if longer.
--
-- >>> maskSumDouble (maskFromList [True, False, True]) (VP.fromList [1.5, 99.0, 2.5])
-- 4.0
{-# INLINE maskSumDouble #-}
maskSumDouble
  :: Mask             -- ^ @m@ — active-row bitmask
  -> VP.Vector Double -- ^ @src@ — input values
  -> Double
maskSumDouble m0 src
  | maskLen m0 > VP.length src = maskSumDouble (maskAnd m0 (maskTrue (VP.length src))) src
  | otherwise =
      let Mask _ ws = m0
          !nw = VP.length ws
          goW !wIdx !acc
            | wIdx >= nw = acc
            | otherwise  =
                let !base = wIdx `shiftL` 6
                    !w0   = VP.unsafeIndex ws wIdx
                in if w0 == 0
                     then goW (wIdx + 1) acc
                     else if w0 == maxBound
                       then
                         let goD !bit !s
                               | bit >= 64 = goW (wIdx + 1) s
                               | otherwise = goD (bit + 1) (s + VP.unsafeIndex src (base + bit))
                         in goD 0 acc
                       else
                         let goB !w !s
                               | w == 0    = goW (wIdx + 1) s
                               | otherwise =
                                   let !bit = countTrailingZeros w
                                   in goB (w .&. (w - 1)) (s + VP.unsafeIndex src (base + bit))
                         in goB w0 acc
      in goW 0 0.0

-- | Sum @Int64@ elements at indices where @m@ is set:
-- \(\sum_{i : \mathrm{bit}_i(m) = 1} \mathrm{src}_i\). Clamps @m@ to
-- \(\mathrm{VP.length}\;\mathrm{src}\) if longer.
{-# INLINE maskSumInt64 #-}
maskSumInt64
  :: Mask            -- ^ @m@ — active-row bitmask
  -> VP.Vector Int64 -- ^ @src@ — input values
  -> Int64
maskSumInt64 m0 src
  | maskLen m0 > VP.length src = maskSumInt64 (maskAnd m0 (maskTrue (VP.length src))) src
  | otherwise =
      let Mask _ ws = m0
          !nw = VP.length ws
          goW !wIdx !acc
            | wIdx >= nw = acc
            | otherwise  =
                let !base = wIdx `shiftL` 6
                    !w0   = VP.unsafeIndex ws wIdx
                in if w0 == 0
                     then goW (wIdx + 1) acc
                     else if w0 == maxBound
                       then
                         let goD !bit !s0 !s1 !s2 !s3
                               | bit >= 64 = goW (wIdx + 1) (acc + s0 + s1 + s2 + s3)
                               | otherwise =
                                   goD (bit + 4)
                                     (s0 + VP.unsafeIndex src (base + bit))
                                     (s1 + VP.unsafeIndex src (base + bit + 1))
                                     (s2 + VP.unsafeIndex src (base + bit + 2))
                                     (s3 + VP.unsafeIndex src (base + bit + 3))
                         in goD 0 0 0 0 0
                       else
                         let goB !w !s
                               | w == 0    = goW (wIdx + 1) s
                               | otherwise =
                                   let !bit = countTrailingZeros w
                                   in goB (w .&. (w - 1)) (s + VP.unsafeIndex src (base + bit))
                         in goB w0 acc
      in goW 0 0

-- | Masked inner product \(\sum_{i : \mathrm{bit}_i(m) = 1} a_i \cdot b_i\)
-- over two @Double@ vectors. Clamps @m@ to \(\min(\mathrm{VP.length}\;a, \mathrm{VP.length}\;b)\).
{-# INLINE maskDotDouble #-}
maskDotDouble
  :: Mask             -- ^ @m@ — active-row bitmask
  -> VP.Vector Double -- ^ @a@ — left operand vector
  -> VP.Vector Double -- ^ @b@ — right operand vector
  -> Double
maskDotDouble m0 a b
  | maskLen m0 > min (VP.length a) (VP.length b) =
      maskDotDouble (maskAnd m0 (maskTrue (min (VP.length a) (VP.length b)))) a b
  | otherwise =
      let Mask _ ws = m0
          !nw = VP.length ws
          goW !wIdx !acc
            | wIdx >= nw = acc
            | otherwise  =
                let !base = wIdx `shiftL` 6
                    !w0   = VP.unsafeIndex ws wIdx
                in if w0 == 0
                     then goW (wIdx + 1) acc
                     else if w0 == maxBound
                       then
                         let goD !bit !s
                               | bit >= 64 = goW (wIdx + 1) s
                               | otherwise =
                                   let !idx = base + bit
                                   in goD (bit + 1) (s + VP.unsafeIndex a idx * VP.unsafeIndex b idx)
                         in goD 0 acc
                       else
                         let goB !w !s
                               | w == 0    = goW (wIdx + 1) s
                               | otherwise =
                                   let !bit = countTrailingZeros w
                                       !idx = base + bit
                                   in goB (w .&. (w - 1)) (s + VP.unsafeIndex a idx * VP.unsafeIndex b idx)
                         in goB w0 acc
      in goW 0 0.0

-- | Masked inner product \(\sum_{i : \mathrm{bit}_i(m) = 1} a_i \cdot \mathrm{fromIntegral}\;b_i\)
-- (used by VWAP). Clamps @m@ to \(\min(\mathrm{VP.length}\;a, \mathrm{VP.length}\;b)\).
--
-- >>> maskDotDoubleInt64 (maskFromList [True, False, True]) (VP.fromList [10.0, 99.0, 20.0]) (VP.fromList [2, 5, 3])
-- 80.0
{-# INLINE maskDotDoubleInt64 #-}
maskDotDoubleInt64
  :: Mask             -- ^ @m@ — active-row bitmask
  -> VP.Vector Double -- ^ @a@ — price\/weight vector
  -> VP.Vector Int64  -- ^ @b@ — quantity vector
  -> Double
maskDotDoubleInt64 m0 a b
  | maskLen m0 > min (VP.length a) (VP.length b) =
      maskDotDoubleInt64 (maskAnd m0 (maskTrue (min (VP.length a) (VP.length b)))) a b
  | otherwise =
      let Mask _ ws = m0
          !nw = VP.length ws
          goW !wIdx !acc
            | wIdx >= nw = acc
            | otherwise  =
                let !base = wIdx `shiftL` 6
                    !w0   = VP.unsafeIndex ws wIdx
                in if w0 == 0
                     then goW (wIdx + 1) acc
                     else if w0 == maxBound
                       then
                         let goD !bit !s
                               | bit >= 64 = goW (wIdx + 1) s
                               | otherwise =
                                   let !idx = base + bit
                                   in goD (bit + 1) (s + VP.unsafeIndex a idx * fromIntegral (VP.unsafeIndex b idx))
                         in goD 0 acc
                       else
                         let goB !w !s
                               | w == 0    = goW (wIdx + 1) s
                               | otherwise =
                                   let !bit = countTrailingZeros w
                                       !idx = base + bit
                                   in goB (w .&. (w - 1)) (s + VP.unsafeIndex a idx * fromIntegral (VP.unsafeIndex b idx))
                         in goB w0 acc
      in goW 0 0.0

-- | Minimum non-@NaN@ @Double@ value over active indices of @m@:
-- \(\min \{ \mathrm{src}_i \mid \mathrm{bit}_i(m) = 1,\; \mathrm{src}_i \text{ not NaN} \}\)
-- ('Nothing' if no non-@NaN@ active values exist; clamps @m@ to
-- \(\mathrm{VP.length}\;\mathrm{src}\) if longer).
maskMinDouble
  :: Mask             -- ^ @m@ — active-row bitmask
  -> VP.Vector Double -- ^ @src@ — input values (\(\mathrm{VP.length}\;\mathrm{src} \ge \mathrm{maskLen}\;m\))
  -> Maybe Double
maskMinDouble m0 src
  | maskLen m0 > VP.length src = maskMinDouble (maskAnd m0 (maskTrue (VP.length src))) src
  | otherwise =
      let Mask _ ws = m0
          !nw = VP.length ws
          goW !wIdx !seen !cur
            | wIdx >= nw = if seen then Just cur else Nothing
            | otherwise  =
                let !base = wIdx `shiftL` 6
                    !w0   = VP.unsafeIndex ws wIdx
                in if w0 == 0
                     then goW (wIdx + 1) seen cur
                     else if w0 == maxBound
                       then
                         let goD !bit !s !c
                               | bit >= 64 = goW (wIdx + 1) s c
                               | otherwise =
                                   let !x = VP.unsafeIndex src (base + bit)
                                   in if isNaN x
                                        then goD (bit + 1) s c
                                        else
                                          let !c' = if s then (if x < c then x else c) else x
                                          in goD (bit + 1) True c'
                         in goD 0 seen cur
                       else
                         let goB !w !s !c
                               | w == 0    = goW (wIdx + 1) s c
                               | otherwise =
                                   let !bit = countTrailingZeros w
                                       !x   = VP.unsafeIndex src (base + bit)
                                   in if isNaN x
                                        then goB (w .&. (w - 1)) s c
                                        else
                                          let !c' = if s then (if x < c then x else c) else x
                                          in goB (w .&. (w - 1)) True c'
                         in goB w0 seen cur
      in goW 0 False 0.0

-- | Maximum non-@NaN@ @Double@ value over active indices of @m@:
-- \(\max \{ \mathrm{src}_i \mid \mathrm{bit}_i(m) = 1,\; \mathrm{src}_i \text{ not NaN} \}\)
-- ('Nothing' if no non-@NaN@ active values exist; clamps @m@ to
-- \(\mathrm{VP.length}\;\mathrm{src}\) if longer).
maskMaxDouble
  :: Mask             -- ^ @m@ — active-row bitmask
  -> VP.Vector Double -- ^ @src@ — input values (\(\mathrm{VP.length}\;\mathrm{src} \ge \mathrm{maskLen}\;m\))
  -> Maybe Double
maskMaxDouble m0 src
  | maskLen m0 > VP.length src = maskMaxDouble (maskAnd m0 (maskTrue (VP.length src))) src
  | otherwise =
      let Mask _ ws = m0
          !nw = VP.length ws
          goW !wIdx !seen !cur
            | wIdx >= nw = if seen then Just cur else Nothing
            | otherwise  =
                let !base = wIdx `shiftL` 6
                    !w0   = VP.unsafeIndex ws wIdx
                in if w0 == 0
                     then goW (wIdx + 1) seen cur
                     else if w0 == maxBound
                       then
                         let goD !bit !s !c
                               | bit >= 64 = goW (wIdx + 1) s c
                               | otherwise =
                                   let !x = VP.unsafeIndex src (base + bit)
                                   in if isNaN x
                                        then goD (bit + 1) s c
                                        else
                                          let !c' = if s then (if x > c then x else c) else x
                                          in goD (bit + 1) True c'
                         in goD 0 seen cur
                       else
                         let goB !w !s !c
                               | w == 0    = goW (wIdx + 1) s c
                               | otherwise =
                                   let !bit = countTrailingZeros w
                                       !x   = VP.unsafeIndex src (base + bit)
                                   in if isNaN x
                                        then goB (w .&. (w - 1)) s c
                                        else
                                          let !c' = if s then (if x > c then x else c) else x
                                          in goB (w .&. (w - 1)) True c'
                         in goB w0 seen cur
      in goW 0 False 0.0

-- | Single-pass Welford online statistics @(n, mean, m2)@ over active
-- elements of @src@, where
-- \(M_2 = \sum_{i : \mathrm{bit}_i(m) = 1} (\mathrm{src}_i - \bar{x})^2\).
-- Clamps @m@ to \(\mathrm{VP.length}\;\mathrm{src}\) if longer.
--
-- >>> maskWelfordDouble (maskTrue 3) (VP.fromList [2.0, 4.0, 6.0])
-- (3,4.0,8.0)
maskWelfordDouble
  :: Mask             -- ^ @m@ — active-row bitmask
  -> VP.Vector Double -- ^ @src@ — input values (\(\mathrm{VP.length}\;\mathrm{src} \ge \mathrm{maskLen}\;m\))
  -> (Int, Double, Double)
maskWelfordDouble m0 src
  | maskLen m0 > VP.length src = maskWelfordDouble (maskAnd m0 (maskTrue (VP.length src))) src
  | otherwise =
      let Mask _ ws = m0
          !nw = VP.length ws
          goW !wIdx !n !mean !m2
            | wIdx >= nw = (n, mean, m2)
            | otherwise  =
                let !base = wIdx `shiftL` 6
                    !w0   = VP.unsafeIndex ws wIdx
                in if w0 == 0
                     then goW (wIdx + 1) n mean m2
                     else if w0 == maxBound
                       then
                         let goD !bit !k !mu !s2
                               | bit >= 64 = goW (wIdx + 1) k mu s2
                               | otherwise =
                                   let !x   = VP.unsafeIndex src (base + bit)
                                       !k'  = k + 1
                                       !d1  = x - mu
                                       !mu' = mu + d1 / fromIntegral k'
                                       !d2  = x - mu'
                                   in goD (bit + 1) k' mu' (s2 + d1 * d2)
                         in goD 0 n mean m2
                       else
                         let goB !w !k !mu !s2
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
      in goW 0 0 0.0 0.0

-- | Convert a t'Mask' into a @0.0@ \/ @1.0@ @Double@ indicator vector of length @maskLen m@.
--
-- >>> maskIndicatorDouble (maskFromList [True, False, True])
-- [1.0,0.0,1.0]
maskIndicatorDouble
  :: Mask -- ^ @m@ — input bitmask
  -> VP.Vector Double
maskIndicatorDouble m =
  VP.generate (maskLen m) (\i -> if maskTest m i then 1.0 else 0.0)

--------------------------------------------------------------------------------
-- Vectorized APL Scans (\) over Dense Arrays
--------------------------------------------------------------------------------

-- | Inclusive prefix sum (APL @+\\@) over @src@:
-- \(y_i = \sum_{j=0}^{i} \mathrm{src}_j\).
--
-- >>> scanSumDouble (VP.fromList [1.0, 2.0, 3.0, 4.0])
-- [1.0,3.0,6.0,10.0]
scanSumDouble
  :: VP.Vector Double -- ^ @src@ — input values
  -> VP.Vector Double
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

-- | Inclusive prefix maximum (APL @⌈\\@) over @src@:
-- \(y_i = \max_{0 \le j \le i} \mathrm{src}_j\).
scanMaxDouble
  :: VP.Vector Double -- ^ @src@ — input values
  -> VP.Vector Double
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

-- | Segmented prefix sum resetting to @0.0@ at every 'True' bit of @boundary@,
-- truncated to \(\min(\mathrm{maskLen}\;\mathrm{boundary}, \mathrm{VP.length}\;\mathrm{src})\).
--
-- >>> segmentedScanSumDouble (maskFromList [True, False, True, False]) (VP.fromList [10.0, 5.0, 3.0, 4.0])
-- [10.0,15.0,3.0,7.0]
segmentedScanSumDouble
  :: Mask             -- ^ @boundary@ — segment start bitmask
  -> VP.Vector Double -- ^ @src@ — input values
  -> VP.Vector Double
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

-- | \(O(n)\) sliding-window sum of width @w@ over @src@:
-- \(y_i = \sum_{j=\max(0, i-w+1)}^{i} \mathrm{src}_j\) for \(w \ge 1\)
-- (returns @src@ unchanged when \(w \le 1\)).
-- Periodically recomputes the window sum on wrap-around, non-finite values, or
-- large-magnitude cancellations to prevent floating-point drift and @NaN@\/@Inf@ poisoning.
rollingSumDouble
  :: Int              -- ^ @w@ — sliding window width (\(w \ge 1\); \(w \le 1\) returns @src@)
  -> VP.Vector Double -- ^ @src@ — input values
  -> VP.Vector Double
rollingSumDouble w src
  | w <= 1 || VP.null src = src
  | otherwise =
      let !n = VP.length src
          recompute !hi = goR (max 0 (hi - w + 1)) 0.0 0.0
            where
              goR !j !s !c
                | j > hi    = s + c
                | otherwise =
                    let !x = VP.unsafeIndex src j
                        !t = s + x
                    in if isNaN t || isInfinite t
                         then goR (j + 1) t 0.0
                         else
                           let !c' = if abs s >= abs x
                                       then c + ((s - t) + x)
                                       else c + ((x - t) + s)
                           in goR (j + 1) t c'
      in runST $ do
        mv <- VPM.unsafeNew n
        let go !i !acc !sinceReset
              | i >= n    = VP.unsafeFreeze mv
              | otherwise = do
                  let !addX = VP.unsafeIndex src i
                      !subX = if i >= w then VP.unsafeIndex src (i - w) else 0.0
                      !raw  = acc + addX - subX
                      !needReset =
                        sinceReset >= w
                        || isNaN raw || isInfinite raw
                        || isNaN subX || isInfinite subX
                        || max (abs acc) (max (abs addX) (abs subX)) > 1e6 * max 1.0 (abs raw)
                      !acc' = if needReset then recompute i else raw
                      !sr'  = if needReset then 0 else sinceReset + 1
                  VPM.unsafeWrite mv i acc'
                  go (i + 1) acc' sr'
        go 0 0.0 0

-- | \(O(n)\) sliding-window moving average of width @w@ over @src@:
-- \(y_i = \frac{1}{\min(i+1, w)} \sum_{j=\max(0, i-w+1)}^{i} \mathrm{src}_j\)
-- for \(w \ge 1\) (returns @src@ unchanged when \(w \le 1\)).
-- Periodically recomputes the window sum on wrap-around, non-finite values, or
-- large-magnitude cancellations to prevent floating-point drift and @NaN@\/@Inf@ poisoning.
--
-- >>> rollingMeanDouble 2 (VP.fromList [10.0, 20.0, 30.0])
-- [10.0,15.0,25.0]
rollingMeanDouble
  :: Int              -- ^ @w@ — sliding window width (\(w \ge 1\); \(w \le 1\) returns @src@)
  -> VP.Vector Double -- ^ @src@ — input values
  -> VP.Vector Double
rollingMeanDouble w src
  | w <= 1 || VP.null src = src
  | otherwise =
      let !n = VP.length src
          recompute !hi = goR (max 0 (hi - w + 1)) 0.0 0.0
            where
              goR !j !s !c
                | j > hi    = s + c
                | otherwise =
                    let !x = VP.unsafeIndex src j
                        !t = s + x
                    in if isNaN t || isInfinite t
                         then goR (j + 1) t 0.0
                         else
                           let !c' = if abs s >= abs x
                                       then c + ((s - t) + x)
                                       else c + ((x - t) + s)
                           in goR (j + 1) t c'
      in runST $ do
        mv <- VPM.unsafeNew n
        let go !i !acc !sinceReset
              | i >= n    = VP.unsafeFreeze mv
              | otherwise = do
                  let !addX = VP.unsafeIndex src i
                      !subX = if i >= w then VP.unsafeIndex src (i - w) else 0.0
                      !raw  = acc + addX - subX
                      !needReset =
                        sinceReset >= w
                        || isNaN raw || isInfinite raw
                        || isNaN subX || isInfinite subX
                        || max (abs acc) (max (abs addX) (abs subX)) > 1e6 * max 1.0 (abs raw)
                      !acc' = if needReset then recompute i else raw
                      !sr'  = if needReset then 0 else sinceReset + 1
                      !cnt  = min (i + 1) w
                  VPM.unsafeWrite mv i (acc' / fromIntegral cnt)
                  go (i + 1) acc' sr'
        go 0 0.0 0

-- | Shift @src@ forward by @k@ positions: \(y_i = \mathrm{fill}\) for \(i < k\)
-- and \(y_i = \mathrm{src}_{i-k}\) for \(i \ge k\) (returns @src@ unchanged when \(k \le 0\)).
lagPrim
  :: Prim a
  => a           -- ^ @fill@ — padding value for leading slots
  -> Int         -- ^ @k@ — lag offset (\(k \ge 1\); \(k \le 0\) returns @src@)
  -> VP.Vector a -- ^ @src@ — input vector
  -> VP.Vector a
lagPrim fill k src
  | k <= 0    = src
  | otherwise =
      let !n = VP.length src
      in VP.generate n $ \i ->
           if i < k then fill else VP.unsafeIndex src (i - k)

-- | First-difference vector: \(y_0 = 0.0\) and
-- \(y_i = \mathrm{src}_i - \mathrm{src}_{i-1}\) for \(i \ge 1\).
--
-- >>> diffDouble (VP.fromList [10.0, 12.5, 11.0])
-- [0.0,2.5,-1.5]
diffDouble
  :: VP.Vector Double -- ^ @src@ — input values
  -> VP.Vector Double
diffDouble src =
  let !n = VP.length src
  in if n == 0
       then VP.empty
       else VP.generate n $ \i ->
         if i == 0 then 0.0 else VP.unsafeIndex src i - VP.unsafeIndex src (i - 1)

-- | Exponentially Weighted Moving Average with smoothing factor @alpha@ (\(\alpha\))
-- over @src@:
-- \(y_0 = \mathrm{src}_0,\; y_t = \alpha \cdot \mathrm{src}_t + (1 - \alpha) \cdot y_{t-1}\)
-- for \(t \ge 1\).
--
-- __Preconditions:__
--
-- * Typically \(\alpha \in (0, 1]\) (arbitrary finite @Double@ values are accepted).
--
-- >>> ewmaDouble 0.5 (VP.fromList [10.0, 20.0, 20.0])
-- [10.0,15.0,17.5]
ewmaDouble
  :: Double           -- ^ @alpha@ — smoothing factor \(\alpha\) (typically \(\alpha \in (0, 1]\))
  -> VP.Vector Double -- ^ @src@ — input values
  -> VP.Vector Double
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
