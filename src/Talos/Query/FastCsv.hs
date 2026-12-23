{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE CPP #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE UnboxedSums #-}
{-# LANGUAGE UnboxedTuples #-}
-- Work around GHC 10 -g2 DWARF SourceNote ticks wrapping shuffleWord8X16#
-- index literals inlined from Data.Talos.Simd.Vec16.
{-# OPTIONS_GHC -g0 #-}

-- | Projected 128-bit SIMD CSV scanner ('Word8X16#') and direct @Addr#@ field
-- decoders (internal module).
--
-- Used by "Talos.Query.Exec.Csv" when a query's required columns are statically
-- known, supporting quote-free slices ('scanProjectedSlice') and RFC 4180
-- quoted slices ('scanProjectedQuotedSlice').
module Talos.Query.FastCsv
  ( -- * Projected batch source descriptor
    ProjChunk(..)
    -- * Direct Addr# field decoders (unquoted slices)
  , eqAddrShort#
  , hasPrefixAddrShort#
  , isNullAddr#
  , parseInt64Addr#
  , parseDoubleAddr#
  , parseBoolAddr#
  , decodeTextAddr#
  , hashAddr#
  , eqShortAddr#
  , copyAddrToShort#
    -- * Zero-copy SIMD projected batch streaming
  , countQuotesSimd
  , scanProjectedSlice
  , scanProjectedQuotedSlice
  ) where

import Control.Monad.ST (ST)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Internal as BSI
import qualified Data.ByteString.Short as SBS
import Data.ByteString.Short.Internal (ShortByteString(..))
import qualified Data.HashMap.Strict as HM
import Data.Int (Int32)
import Data.Primitive.ByteArray
  ( ByteArray(..), MutableByteArray(..), newByteArray, unsafeFreezeByteArray )
import qualified Data.Talos.Csv.Error as CsvE
import Data.Talos.Csv.Internal.Number (parseDoubleSlice#)
import qualified Data.Talos.Csv.Options as COpts
import Data.Talos.Simd.BitLogic
  ( fastPopCnt64#, prefixXor#, validBlockMask#, w64# )
import Data.Talos.Simd.Bytes (eqRawSliceAddr#)
import Data.Talos.Simd.Utf8
  ( pattern Utf8Accept#, pattern Utf8Reject#, stepUtf8# )
#if __GLASGOW_HASKELL__ >= 1000
import Data.Talos.Simd.Vec16
  ( anyHighBit4x16#, bitMask16#, eqVec16#, finishPairMasks#, finishSingleMask#
  , reduce4to16#, splat16#, splat16W8#
  )
#endif
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word8, Word64)
import Foreign.ForeignPtr (ForeignPtr, withForeignPtr)
import GHC.Exts
import GHC.Int (Int64(..))
import GHC.IO (IO(..))
import GHC.ST (ST(..))
import GHC.Word (Word8(..), Word64(..))
import Talos.Query.Config (StepFlow(..))
import Talos.Query.Error (QueryError(..))

-- | Compact batch representation of up to @pcStride@ unquoted CSV rows
-- containing only the @K@ columns referenced by the query.
data ProjChunk = ProjChunk
  { pcForeign :: !(ForeignPtr Word8)      -- ^ keeps backing ByteString alive
  , pcBase    :: !Addr#                   -- ^ pointer to slice byte 0
  , pcColMap  :: !(HM.HashMap T.Text Int) -- ^ colName -> projected slot 0..K-1
  , pcStarts  :: !(VP.Vector Int32)       -- ^ flat [slot * stride + row] start offsets (-1 = missing)
  , pcEnds    :: !(VP.Vector Int32)       -- ^ flat [slot * stride + row] end offsets (-1 = missing)
  , pcStride  :: !Int                     -- ^ batch stride (columnar SOA layout)
  , pcRows    :: !Int                     -- ^ number of rows in this batch (<= pcStride)
  , pcOpts    :: !COpts.CsvOptions        -- ^ CSV dialect options (e.g. ragged-row policy)
  }

--------------------------------------------------------------------------------
-- 1. Direct Addr# Zero-Copy Field Decoders (Quote-Free Fast Path)
--------------------------------------------------------------------------------

{-# INLINE eqAddrShort# #-}
eqAddrShort# :: SBS.ShortByteString -> Addr# -> Int# -> Int# -> Bool
eqAddrShort# (SBS kba#) base# s# e# =
  eqRawSliceAddr# kba# 0# (sizeofByteArray# kba#) (plusAddr# base# s#) (e# -# s#)

{-# INLINE hasPrefixAddrShort# #-}
hasPrefixAddrShort# :: SBS.ShortByteString -> Addr# -> Int# -> Int# -> Bool
hasPrefixAddrShort# (SBS kba#) base# s# e# =
  let !klen# = sizeofByteArray# kba#
  in if isTrue# ((e# -# s#) <# klen#)
       then False
       else eqRawSliceAddr# kba# 0# klen# (plusAddr# base# s#) klen#

{-# INLINE isNullAddr# #-}
isNullAddr# :: Addr# -> Int# -> Int# -> Bool
isNullAddr# _ s# e# = isTrue# (s# >=# e#)

{-# INLINE hashAddr# #-}
hashAddr# :: Addr# -> Int# -> Int# -> Word64
hashAddr# base# s# e# = go s# 14695981039346656037##
  where
    go p# h#
      | isTrue# (p# >=# e#) = W64# (wordToWord64# h#)
      | otherwise =
          let !b#  = word8ToWord# (indexWord8OffAddr# base# p#)
              !h1# = xor# h# b#
              !h2# = timesWord# h1# 1099511628211##
          in go (p# +# 1#) h2#

{-# INLINE eqShortAddr# #-}
eqShortAddr# :: SBS.ShortByteString -> Addr# -> Int# -> Int# -> Bool
eqShortAddr# = eqAddrShort#

copyAddrToShort# :: Addr# -> Int# -> Int# -> ST s SBS.ShortByteString
copyAddrToShort# base# s# e# = do
  let !len# = e# -# s#
  mba@(MutableByteArray mba#) <- newByteArray (I# len#)
  ST $ \st ->
    let !st1 = copyAddrToByteArray# (plusAddr# base# s#) mba# 0# len# st
    in (# st1, () #)
  ByteArray frozen# <- unsafeFreezeByteArray mba
  pure (SBS frozen#)

{-# INLINE decodeTextAddr# #-}
decodeTextAddr# :: Addr# -> Int# -> Int# -> T.Text
decodeTextAddr# base# s# e#
  | isTrue# (e# <=# s#) = T.empty
  | otherwise =
      let !len# = e# -# s#
      in TE.decodeUtf8Lenient $ BSI.unsafeCreate (I# len#) $ \(Ptr dst#) -> IO $ \st ->
           (# copyAddrToAddr# (plusAddr# base# s#) dst# len# st, () #)

-- | Fast direct @Int64@ parser on unquoted @Addr#@ slice.
-- Uses a zero-overflow-check fast path for \(\le 18\) digits and an exact
-- 'Word64' range check matching @talos-csv@'s @parseInt64Slice#@ for 19+ digits.
{-# INLINE parseInt64Addr# #-}
parseInt64Addr# :: Addr# -> Int# -> Int# -> (# CsvE.CsvError | Int64# #)
parseInt64Addr# base# s# e#
  | isTrue# (s# >=# e#) = (# CsvE.InvalidNumber (I# s#) "Int64" | #)
  | otherwise =
      let !b0# = word2Int# (word8ToWord# (indexWord8OffAddr# base# s#))
          !(# neg#, p0# #) =
            if isTrue# (b0# ==# 0x2D#) then (# 1#, s# +# 1# #) -- '-'
            else if isTrue# (b0# ==# 0x2B#) then (# 0#, s# +# 1# #) -- '+'
            else (# 0#, s# #)
      in if isTrue# (p0# >=# e#)
           then (# CsvE.InvalidNumber (I# s#) "Int64" | #)
           else if isTrue# (e# -# p0# <=# 18#)
             then if isTrue# (neg# /=# 0#)
                    then goNegFast p0# (intToInt64# 0#)
                    else goPosFast p0# (intToInt64# 0#)
             else parseInt64AddrSlow# base# s# p0# e# neg#
  where
    goPosFast p# acc#
      | isTrue# (p# >=# e#) = (# | acc# #)
      | otherwise =
          let !d# = word2Int# (word8ToWord# (indexWord8OffAddr# base# p#)) -# 48#
          in if isTrue# (d# >=# 0#) && isTrue# (d# <=# 9#)
               then goPosFast (p# +# 1#) (plusInt64# (timesInt64# acc# (intToInt64# 10#)) (intToInt64# d#))
               else (# CsvE.InvalidNumber (I# s#) "Int64" | #)
    goNegFast p# acc#
      | isTrue# (p# >=# e#) = (# | acc# #)
      | otherwise =
          let !d# = word2Int# (word8ToWord# (indexWord8OffAddr# base# p#)) -# 48#
          in if isTrue# (d# >=# 0#) && isTrue# (d# <=# 9#)
               then goNegFast (p# +# 1#) (subInt64# (timesInt64# acc# (intToInt64# 10#)) (intToInt64# d#))
               else (# CsvE.InvalidNumber (I# s#) "Int64" | #)

{-# NOINLINE parseInt64AddrSlow# #-}
parseInt64AddrSlow# :: Addr# -> Int# -> Int# -> Int# -> Int# -> (# CsvE.CsvError | Int64# #)
parseInt64AddrSlow# base# s# p0# e# neg# = skipLeadingZeros p0#
  where
    skipLeadingZeros p#
      | isTrue# (p# >=# e#) = (# | intToInt64# 0# #)
      | otherwise =
          let !d# = word2Int# (word8ToWord# (indexWord8OffAddr# base# p#)) -# 48#
          in if isTrue# (d# ==# 0#)
               then skipLeadingZeros (p# +# 1#)
               else if isTrue# (d# >=# 1#) && isTrue# (d# <=# 9#)
                 then go (p# +# 1#) (fromIntegral (I# d#) :: Word64) 1#
                 else (# CsvE.InvalidNumber (I# s#) "Int64" | #)

    go p# !acc !nDigits#
      | isTrue# (p# >=# e#) =
          if isTrue# (neg# /=# 0#)
            then if acc <= 9223372036854775808
                   then let !(I64# r#) = negate (fromIntegral acc) in (# | r# #)
                   else (# CsvE.InvalidNumber (I# s#) "Int64" | #)
            else if acc <= 9223372036854775807
                   then let !(I64# r#) = fromIntegral acc in (# | r# #)
                   else (# CsvE.InvalidNumber (I# s#) "Int64" | #)
      | otherwise =
          let !d# = word2Int# (word8ToWord# (indexWord8OffAddr# base# p#)) -# 48#
          in if isTrue# (d# >=# 0#) && isTrue# (d# <=# 9#)
               then
                 if isTrue# (nDigits# >=# 19#)
                   then (# CsvE.InvalidNumber (I# s#) "Int64" | #)
                   else if isTrue# (nDigits# ==# 18#) && acc > 922337203685477580
                     then (# CsvE.InvalidNumber (I# s#) "Int64" | #)
                     else go (p# +# 1#) (acc * 10 + fromIntegral (I# d#)) (nDigits# +# 1#)
               else (# CsvE.InvalidNumber (I# s#) "Int64" | #)

-- Exact IEEE-754 powers of 10 from 10^0 .. 10^22 (all 23 are exact in Double).
pow10Table :: VP.Vector Double
pow10Table = VP.fromList
  [ 1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,  1e10, 1e11
  , 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22
  ]
{-# NOINLINE pow10Table #-}

-- | Fast Clinger-exact IEEE-754 @Double@ parser directly on an @Addr#@ slice.
-- Handles \(\le 15\) significant digits and \(\le 22\) fractional digits inline,
-- falling back to @talos-csv@'s Eisel-Lemire 'parseDoubleSlice#' for scientific
-- notation or \(> 15\) digits.
{-# INLINE parseDoubleAddr# #-}
parseDoubleAddr# :: Addr# -> Int# -> Int# -> (# CsvE.CsvError | Double# #)
parseDoubleAddr# base# s# e#
  | isTrue# (s# >=# e#) = (# CsvE.InvalidNumber (I# s#) "Double" | #)
  | otherwise =
      let !b0# = word2Int# (word8ToWord# (indexWord8OffAddr# base# s#))
          !(# neg#, p0# #) =
            if isTrue# (b0# ==# 0x2D#) then (# 1#, s# +# 1# #)
            else if isTrue# (b0# ==# 0x2B#) then (# 0#, s# +# 1# #)
            else (# 0#, s# #)
      in goInt p0# 0## 0# neg#
  where
    goInt p# !mant# !ndig# neg#
      | isTrue# (p# >=# e#) =
          if isTrue# (ndig# ==# 0#) || isTrue# (ndig# ># 15#)
            then fallbackDouble# base# s# e#
            else
              let !d# = word2Double# mant#
              in (# | if isTrue# (neg# /=# 0#) then negateDouble# d# else d# #)
      | otherwise =
          let !c# = word2Int# (word8ToWord# (indexWord8OffAddr# base# p#))
              !d# = c# -# 48#
          in if isTrue# (d# >=# 0#) && isTrue# (d# <=# 9#)
               then goInt (p# +# 1#) (plusWord# (timesWord# mant# 10##) (int2Word# d#)) (ndig# +# 1#) neg#
               else if isTrue# (c# ==# 0x2E#) -- '.'
                 then goFrac (p# +# 1#) mant# ndig# 0# neg#
                 else fallbackDouble# base# s# e#

    goFrac p# !mant# !ndig# !frac# neg#
      | isTrue# (p# >=# e#) =
          if isTrue# (ndig# ==# 0#) || isTrue# (ndig# ># 15#) || isTrue# (frac# ># 22#)
            then fallbackDouble# base# s# e#
            else
              let !scale# = case frac# of
                    0# -> 1.0##
                    1# -> 10.0##
                    2# -> 100.0##
                    3# -> 1000.0##
                    4# -> 10000.0##
                    _  -> case VP.unsafeIndex pow10Table (I# frac#) of D# s -> s
                  !val# = (word2Double# mant#) /## scale#
              in (# | if isTrue# (neg# /=# 0#) then negateDouble# val# else val# #)
      | otherwise =
          let !c# = word2Int# (word8ToWord# (indexWord8OffAddr# base# p#))
              !d# = c# -# 48#
          in if isTrue# (d# >=# 0#) && isTrue# (d# <=# 9#)
               then goFrac (p# +# 1#) (plusWord# (timesWord# mant# 10##) (int2Word# d#)) (ndig# +# 1#) (frac# +# 1#) neg#
               else fallbackDouble# base# s# e#

{-# NOINLINE fallbackDouble# #-}
fallbackDouble# :: Addr# -> Int# -> Int# -> (# CsvE.CsvError | Double# #)
fallbackDouble# base# s# e# =
  let !len# = e# -# s#
      !(ByteArray ba#) = runST_copy base# s# len#
  in parseDoubleSlice# ba# 0# len#
  where
    runST_copy a# off# l# =
      case runRW# (\st0 ->
        case newByteArray# l# st0 of
          (# st1, mba# #) ->
            let !st2 = copyAddrToByteArray# (plusAddr# a# off#) mba# 0# l# st1
            in case unsafeFreezeByteArray# mba# st2 of
                 (# _, ba# #) -> ByteArray ba#) of
        ba -> ba

{-# INLINE parseBoolAddr# #-}
parseBoolAddr# :: Addr# -> Int# -> Int# -> (# CsvE.CsvError | Bool #)
parseBoolAddr# base# s# e# =
  let !len# = e# -# s#
  in case len# of
       1# ->
         case word2Int# (word8ToWord# (indexWord8OffAddr# base# s#)) of
           0x31# -> (# | True #)  -- '1'
           0x30# -> (# | False #) -- '0'
           _     -> (# CsvE.InvalidBool (I# s#) | #)
       4# ->
         let !c0 = orI# (word2Int# (word8ToWord# (indexWord8OffAddr# base# s#))) 0x20#
             !c1 = orI# (word2Int# (word8ToWord# (indexWord8OffAddr# base# (s# +# 1#)))) 0x20#
             !c2 = orI# (word2Int# (word8ToWord# (indexWord8OffAddr# base# (s# +# 2#)))) 0x20#
             !c3 = orI# (word2Int# (word8ToWord# (indexWord8OffAddr# base# (s# +# 3#)))) 0x20#
         in if isTrue# (c0 ==# 0x74#) && isTrue# (c1 ==# 0x72#)
            && isTrue# (c2 ==# 0x75#) && isTrue# (c3 ==# 0x65#)
              then (# | True #)
              else (# CsvE.InvalidBool (I# s#) | #)
       5# ->
         let !c0 = orI# (word2Int# (word8ToWord# (indexWord8OffAddr# base# s#))) 0x20#
             !c1 = orI# (word2Int# (word8ToWord# (indexWord8OffAddr# base# (s# +# 1#)))) 0x20#
             !c2 = orI# (word2Int# (word8ToWord# (indexWord8OffAddr# base# (s# +# 2#)))) 0x20#
             !c3 = orI# (word2Int# (word8ToWord# (indexWord8OffAddr# base# (s# +# 3#)))) 0x20#
             !c4 = orI# (word2Int# (word8ToWord# (indexWord8OffAddr# base# (s# +# 4#)))) 0x20#
         in if isTrue# (c0 ==# 0x66#) && isTrue# (c1 ==# 0x61#)
            && isTrue# (c2 ==# 0x6C#) && isTrue# (c3 ==# 0x73#) && isTrue# (c4 ==# 0x65#)
              then (# | False #)
              else (# CsvE.InvalidBool (I# s#) | #)
       _  -> (# CsvE.InvalidBool (I# s#) | #)

{-# NOINLINE validateUtf8AddrRange# #-}
validateUtf8AddrRange# :: Addr# -> Int# -> Int# -> Int# -> (# Int#, Int# #)
validateUtf8AddrRange# base# p0# end# st0# = go p0# st0#
  where
    go p# st#
      | isTrue# (p# >=# end#) = (# st#, -1# #)
      | otherwise =
          let !b#   = word2Int# (word8ToWord# (indexWord8OffAddr# base# p#))
              !st'# = stepUtf8# st# b#
          in if isTrue# (st'# ==# Utf8Reject#)
               then (# Utf8Reject#, p# #)
               else go (p# +# 1#) st'#

--------------------------------------------------------------------------------
-- 2. 128-Bit SIMD Projected CSV Scanner
--------------------------------------------------------------------------------

#if __GLASGOW_HASKELL__ < 1000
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

finishPairMasks# :: Word8X16# -> Word8X16# -> (# Word64#, Word64# #)
finishPairMasks# qA qB =
  let !combined = pairOr# qA qB
  in unpackWord64X2# (unsafeCoerce# combined :: Word64X2#)

finishSingleMask# :: Word8X16# -> Word64#
finishSingleMask# qA =
  let !(# lo, _ #) = finishPairMasks# qA qA
  in lo

anyHighBit4x16# :: Word8X16# -> Word8X16# -> Word8X16# -> Word8X16# -> Word64#
anyHighBit4x16# c0 c1 c2 c3 =
  let !allOr = orWord8X16# (orWord8X16# c0 c1) (orWord8X16# c2 c3)
      !(# lo, hi #) = unpackWord64X2# (unsafeCoerce# allOr :: Word64X2#)
  in and64# (or64# lo hi) (w64# 0x8080808080808080)
#endif

-- | Count occurrences of a byte (e.g. quote @0x22@) in a 'BS.ByteString' using
-- 128-bit SIMD (@Word8X16#@ + 'fastPopCnt64#'). Used for O(1) RFC 4180 quote-parity
-- calculation at parallel slice boundaries.
countQuotesSimd :: Word8 -> BS.ByteString -> Int
countQuotesSimd quoteW8 bs
  | BS.null bs = 0
  | otherwise = BSI.accursedUnutterablePerformIO $ do
      let !(BSI.BS fptr bsLen) = bs
          !(I# rawLen#) = bsLen
      withForeignPtr fptr $ \(Ptr baseAddr#) -> do
        let !vOne     = splat16# 1##
            !vQuote   = splat16W8# quoteW8
            !vBitMask = bitMask16# (# #)
            !(W8# qW8#) = quoteW8
            go64 bo# acc#
              | isTrue# (bo# +# 64# <=# rawLen#) =
                  let !c0 = indexWord8OffAddrAsWord8X16# baseAddr# bo#
                      !c1 = indexWord8OffAddrAsWord8X16# baseAddr# (bo# +# 16#)
                      !c2 = indexWord8OffAddrAsWord8X16# baseAddr# (bo# +# 32#)
                      !c3 = indexWord8OffAddrAsWord8X16# baseAddr# (bo# +# 48#)
                      !qM = finishSingleMask# $ reduce4to16# vBitMask
                              (eqVec16# vOne vQuote c0) (eqVec16# vOne vQuote c1)
                              (eqVec16# vOne vQuote c2) (eqVec16# vOne vQuote c3)
                  in go64 (bo# +# 64#) (acc# +# fastPopCnt64# qM)
              | otherwise = goTail bo# acc#
            goTail p# acc#
              | isTrue# (p# >=# rawLen#) = pure (I# acc#)
              | isTrue# (eqWord8# (indexWord8OffAddr# baseAddr# p#) qW8#) =
                  goTail (p# +# 1#) (acc# +# 1#)
              | otherwise = goTail (p# +# 1#) acc#
        go64 0# 0#

-- | Stream a quote-free CSV 'BS.ByteString' slice directly from its pinned
-- 'ForeignPtr' in t'ProjChunk' batches containing only the projected columns,
-- invoking @onBatch@ for each batch.
--
-- Reuses one compact @(starts, ends)@ buffer per worker thread and skips runs
-- of unprojected columns via @POPCNT@ and newline jumps.
scanProjectedSlice
  :: forall st acc. COpts.CsvOptions
  -> HM.HashMap T.Text Int          -- ^ colName -> projected slot 0..K-1
  -> VP.Vector Int                  -- ^ colToSlot[colIdx] = slot (>=0) or -1, len = maxCol+1
  -> VP.Vector Int                  -- ^ nextNeeded[colIdx] = smallest needed col >= colIdx
  -> Int                            -- ^ K = number of projected columns
  -> Int                            -- ^ batchSize (e.g. 4096)
  -> BS.ByteString                  -- ^ quote-free CSV body slice
  -> st
  -> acc
  -> (st -> acc -> ProjChunk -> Either QueryError (st, acc, StepFlow))
  -> IO (Either QueryError (st, acc, StepFlow))
scanProjectedSlice opts colMap colToSlot nextNeeded numProj batchSize bs st0 acc0 onBatch
  | BS.null bs = pure (Right (st0, acc0, Continue))
  | otherwise = do
      let !(BSI.BS fptr bsLen) = bs
          !maxCol  = VP.length colToSlot - 1
          !bufLen  = max 1 (numProj * batchSize)
          !delimW8 = COpts.csvDelimiter opts
          !valUtf8 = COpts.csvValidateUtf8 opts
      mStarts <- VPM.unsafeNew bufLen
      mEnds   <- VPM.unsafeNew bufLen
      -- Single 64-byte tail buffer for the final <64 bytes of the slice.
      tailArr <- VPM.replicate 64 (0x20 :: Word8)
      withForeignPtr fptr $ \(Ptr baseAddr#) -> do
        let !vOne     = splat16# 1##
            !vDelim   = splat16W8# delimW8
            !vLf      = splat16# 0x0A##
            !vBitMask = bitMask16# (# #)
            !(I# rawLen#) = bsLen

            flushBatch !nRows !st !acc = do
              fStarts <- VP.unsafeFreeze mStarts
              fEnds   <- VP.unsafeFreeze mEnds
              let !pc = ProjChunk fptr baseAddr# colMap fStarts fEnds batchSize nRows opts
              pure (onBatch st acc pc)

            -- Write (fieldStart, fieldEnd) into columnar SOA slot if col is projected
            {-# INLINE recordCell #-}
            recordCell !row !col !fStart !fEnd =
              if col <= maxCol
                then let !slot = VP.unsafeIndex colToSlot col
                     in if slot >= 0
                          then do
                            let !off = slot * batchSize + row
                            VPM.unsafeWrite mStarts off (fromIntegral fStart)
                            VPM.unsafeWrite mEnds   off (fromIntegral fEnd)
                          else pure ()
                else pure ()

            -- Write (-1, -1) sentinel into unwritten projected slots on ragged short rows
            {-# INLINE fillMissingSlots #-}
            fillMissingSlots !row !fromCol = goF fromCol
              where
                goF !c
                  | c > maxCol = pure ()
                  | otherwise  = do
                      let !slot = VP.unsafeIndex colToSlot c
                      if slot >= 0
                        then do
                          let !off = slot * batchSize + row
                          VPM.unsafeWrite mStarts off (-1)
                          VPM.unsafeWrite mEnds   off (-1)
                        else pure ()
                      goF (c + 1)

            -- Main 64-byte SIMD block loop.
            goBlock :: Int -> Int# -> Int -> Int -> Int -> st -> acc -> IO (Either QueryError (st, acc, StepFlow))
            goBlock !byteOff !utf8St# !row !col !fStart !st !acc
              | byteOff >= bsLen =
                  if valUtf8 && isTrue# (utf8St# /=# Utf8Accept#)
                    then pure (Left (CsvSourceError (CsvE.ScanFailure (CsvE.InvalidUtf8 (max 0 (bsLen - 1))))))
                    else if fStart < bsLen
                      then do
                        recordCell row col fStart bsLen
                        fillMissingSlots row (col + 1)
                        let !row' = row + 1
                        eRes <- flushBatch row' st acc
                        case eRes of
                          Left err             -> pure (Left err)
                          Right (st', a', c')  -> pure (Right (st', a', c'))
                      else if row > 0
                        then do
                          eRes <- flushBatch row st acc
                          case eRes of
                            Left err             -> pure (Left err)
                            Right (st', a', c')  -> pure (Right (st', a', c'))
                        else pure (Right (st, acc, Continue))
              | otherwise = do
                  let !(I# bo#) = byteOff
                  !(W64# dMask#, W64# lMask#, I# utf8Next#, I# utf8Err#) <-
                    if isTrue# (bo# +# 64# <=# rawLen#)
                      then do
                        let !c0 = indexWord8OffAddrAsWord8X16# baseAddr# bo#
                            !c1 = indexWord8OffAddrAsWord8X16# baseAddr# (bo# +# 16#)
                            !c2 = indexWord8OffAddrAsWord8X16# baseAddr# (bo# +# 32#)
                            !c3 = indexWord8OffAddrAsWord8X16# baseAddr# (bo# +# 48#)
                            !(# uSt#, uErr# #) =
                              if not valUtf8
                                then (# Utf8Accept#, -1# #)
                                else if isTrue# (utf8St# ==# Utf8Accept#)
                                        && isTrue# (eqWord64# (anyHighBit4x16# c0 c1 c2 c3) (w64# 0))
                                  then (# Utf8Accept#, -1# #)
                                  else validateUtf8AddrRange# baseAddr# bo# (bo# +# 64#) utf8St#
                            !qD = reduce4to16# vBitMask
                                    (eqVec16# vOne vDelim c0) (eqVec16# vOne vDelim c1)
                                    (eqVec16# vOne vDelim c2) (eqVec16# vOne vDelim c3)
                            !qL = reduce4to16# vBitMask
                                    (eqVec16# vOne vLf c0) (eqVec16# vOne vLf c1)
                                    (eqVec16# vOne vLf c2) (eqVec16# vOne vLf c3)
                            !(# dRaw, lRaw #) = finishPairMasks# qD qL
                        pure (W64# dRaw, W64# lRaw, I# uSt#, I# uErr#)
                      else do
                        -- Final <64 bytes: copy into 64-byte space-padded tail buffer
                        let !remBytes = bsLen - byteOff
                            copyTail !i
                              | i >= remBytes = fillPad i
                              | otherwise = do
                                  let !(I# i#) = i
                                      !b = W8# (indexWord8OffAddr# baseAddr# (bo# +# i#))
                                  VPM.unsafeWrite tailArr i b
                                  copyTail (i + 1)
                            fillPad !i
                              | i >= 64   = pure ()
                              | otherwise = VPM.unsafeWrite tailArr i 0x20 >> fillPad (i + 1)
                        copyTail 0
                        VP.Vector _ _ (ByteArray tba#) <- VP.unsafeFreeze tailArr
                        let !c0 = indexWord8ArrayAsWord8X16# tba# 0#
                            !c1 = indexWord8ArrayAsWord8X16# tba# 16#
                            !c2 = indexWord8ArrayAsWord8X16# tba# 32#
                            !c3 = indexWord8ArrayAsWord8X16# tba# 48#
                            !(# uSt#, uErr# #) =
                              if not valUtf8
                                then (# Utf8Accept#, -1# #)
                                else if isTrue# (utf8St# ==# Utf8Accept#)
                                        && isTrue# (eqWord64# (anyHighBit4x16# c0 c1 c2 c3) (w64# 0))
                                  then (# Utf8Accept#, -1# #)
                                  else validateUtf8AddrRange# baseAddr# bo# rawLen# utf8St#
                            !vm = validBlockMask# bo# rawLen#
                            !qD = reduce4to16# vBitMask
                                    (eqVec16# vOne vDelim c0) (eqVec16# vOne vDelim c1)
                                    (eqVec16# vOne vDelim c2) (eqVec16# vOne vDelim c3)
                            !qL = reduce4to16# vBitMask
                                    (eqVec16# vOne vLf c0) (eqVec16# vOne vLf c1)
                                    (eqVec16# vOne vLf c2) (eqVec16# vOne vLf c3)
                            !(# dRaw, lRaw #) = finishPairMasks# qD qL
                        pure (W64# (and64# dRaw vm), W64# (and64# lRaw vm), I# uSt#, I# uErr#)

                  if isTrue# (utf8Err# >=# 0#)
                    then pure (Left (CsvSourceError (CsvE.ScanFailure (CsvE.InvalidUtf8 (I# utf8Err#)))))
                    else if isTrue# (eqWord64# lMask# (w64# 0))
                      then
                        if col > maxCol
                          -- Past last needed column and no newline: skip 64 bytes in one branch.
                          then goBlock (byteOff + 64) utf8Next# row col fStart st acc
                          else
                            let !nCommas = I# (fastPopCnt64# dMask#)
                                !nextN   = VP.unsafeIndex nextNeeded col
                            in if col + nCommas < nextN
                                 -- Every comma in this 64B block precedes the next needed column;
                                 -- advance column counter via POPCNT and skip the block.
                                 then goBlock (byteOff + 64) utf8Next# row (col + nCommas) fStart st acc
                                 else popDelimOnly byteOff utf8Next# dMask# row col fStart st acc
                      else
                        -- Block contains at least one '\n': walk structurals (skipping post-maxCol runs).
                        popStructurals byteOff utf8Next# (or64# dMask# lMask#) lMask# row col fStart st acc

            -- Inner loop when lMask == 0 (no newlines in this 64B block).
            popDelimOnly !byteOff !utf8Next# !dMask# !row !col !fStart !st !acc
              | isTrue# (eqWord64# dMask# (w64# 0)) =
                  goBlock (byteOff + 64) utf8Next# row col fStart st acc
              | col > maxCol =
                  -- Already passed last needed col and no '\n' in block: done with block.
                  goBlock (byteOff + 64) utf8Next# row col fStart st acc
              | otherwise = do
                  let !bit# = word2Int# (ctz64# dMask#)
                      !pos  = byteOff + I# bit#
                      !rem# = and64# dMask# (subWord64# dMask# (w64# 1))
                  recordCell row col fStart pos
                  popDelimOnly byteOff utf8Next# rem# row (col + 1) (pos + 1) st acc

            -- Inner loop when lMask /= 0 (at least one '\n' in this 64B block).
            popStructurals !byteOff !utf8Next# !sMask# !lMask# !row !col !fStart !st !acc
              | isTrue# (eqWord64# sMask# (w64# 0)) =
                  goBlock (byteOff + 64) utf8Next# row col fStart st acc
              | col > maxCol =
                  -- Past maxCol: jump directly to the next '\n' (skipping trailing commas).
                  if isTrue# (eqWord64# lMask# (w64# 0))
                    then goBlock (byteOff + 64) utf8Next# row col fStart st acc
                    else do
                      let !nlBit#  = word2Int# (ctz64# lMask#)
                          !nlPos   = byteOff + I# nlBit#
                          !lRem#   = and64# lMask# (subWord64# lMask# (w64# 1))
                          !afterM# = if isTrue# (nlBit# >=# 63#)
                                       then w64# 0
                                       else not64# (subWord64# (uncheckedShiftL64# (w64# 1) (nlBit# +# 1#)) (w64# 1))
                          !sRem#   = and64# sMask# afterM#
                          !(I# nlPos#) = nlPos
                          !isBlank = col == 0 && COpts.csvSkipBlankLines opts &&
                                       (nlPos == fStart
                                        || (nlPos == fStart + 1
                                            && isTrue# (eqWord8# (indexWord8OffAddr# baseAddr# (nlPos# -# 1#)) (wordToWord8# 0x0D##))))
                      if isBlank
                        then popStructurals byteOff utf8Next# sRem# lRem# row 0 (nlPos + 1) st acc
                        else do
                          let !row' = row + 1
                          if row' >= batchSize
                            then do
                              eRes <- flushBatch row' st acc
                              case eRes of
                                Left err -> pure (Left err)
                                Right (!st', !acc', Continue) -> popStructurals byteOff utf8Next# sRem# lRem# 0 0 (nlPos + 1) st' acc'
                                Right (!st', !acc', Stop)     -> pure (Right (st', acc', Stop))
                            else popStructurals byteOff utf8Next# sRem# lRem# row' 0 (nlPos + 1) st acc
              | otherwise = do
                  let !bit#  = word2Int# (ctz64# sMask#)
                      !pos   = byteOff + I# bit#
                      !bitM# = uncheckedShiftL64# (w64# 1) bit#
                      !sRem# = and64# sMask# (subWord64# sMask# (w64# 1))
                      !isLf  = isTrue# (neWord64# (and64# lMask# bitM#) (w64# 0))
                  if isLf
                    then do
                      -- Strip optional '\r' before '\n'
                      let !(I# pos#) = pos
                          !endPos = if pos > fStart && isTrue# (eqWord8# (indexWord8OffAddr# baseAddr# (pos# -# 1#)) (wordToWord8# 0x0D##))
                                      then pos - 1
                                      else pos
                          !lRem# = xor64# lMask# bitM#
                      if col == 0 && endPos == fStart && COpts.csvSkipBlankLines opts
                        then popStructurals byteOff utf8Next# sRem# lRem# row 0 (pos + 1) st acc
                        else do
                          recordCell row col fStart endPos
                          fillMissingSlots row (col + 1)
                          let !row' = row + 1
                          if row' >= batchSize
                            then do
                              eRes <- flushBatch row' st acc
                              case eRes of
                                Left err -> pure (Left err)
                                Right (!st', !acc', Continue) -> popStructurals byteOff utf8Next# sRem# lRem# 0 0 (pos + 1) st' acc'
                                Right (!st', !acc', Stop)     -> pure (Right (st', acc', Stop))
                            else popStructurals byteOff utf8Next# sRem# lRem# row' 0 (pos + 1) st acc
                    else do
                      recordCell row col fStart pos
                      popStructurals byteOff utf8Next# sRem# lMask# row (col + 1) (pos + 1) st acc

        goBlock 0 Utf8Accept# 0 0 0 st0 acc0

-- | Quote-aware zero-copy 128-bit SIMD projected CSV scanner.
--
-- Tracks exact RFC 4180 quote state via 64-bit prefix-XOR so quoted fields in
-- unprojected columns (including embedded commas, escaped @""@, and embedded
-- newlines) are skipped cleanly at full SIMD speed.
--
-- Returns @Right Nothing@ if any *projected* column cell contains a quote byte
-- or if the slice ends with an unclosed quote, allowing the caller to fall back
-- cleanly to the full RFC 4180 parser for that slice only.
scanProjectedQuotedSlice
  :: forall st acc. COpts.CsvOptions
  -> Word8                          -- ^ quote byte (e.g. 0x22)
  -> HM.HashMap T.Text Int          -- ^ colName -> projected slot 0..K-1
  -> VP.Vector Int                  -- ^ colToSlot[colIdx] = slot (>=0) or -1, len = maxCol+1
  -> VP.Vector Int                  -- ^ nextNeeded[colIdx] = smallest needed col >= colIdx
  -> Int                            -- ^ K = number of projected columns
  -> Int                            -- ^ batchSize (e.g. 4096)
  -> BS.ByteString                  -- ^ CSV body slice starting at inQuote == 0
  -> st
  -> acc
  -> (st -> acc -> ProjChunk -> Either QueryError (st, acc, StepFlow))
  -> IO (Either QueryError (Maybe (st, acc, StepFlow)))
scanProjectedQuotedSlice opts quoteW8 colMap colToSlot nextNeeded numProj batchSize bs st0 acc0 onBatch
  | BS.null bs = pure (Right (Just (st0, acc0, Continue)))
  | otherwise = do
      let !(BSI.BS fptr bsLen) = bs
          !maxCol  = VP.length colToSlot - 1
          !bufLen  = max 1 (numProj * batchSize)
          !delimW8 = COpts.csvDelimiter opts
          !valUtf8 = COpts.csvValidateUtf8 opts
          !(W8# qW8#) = quoteW8
      mStarts <- VPM.unsafeNew bufLen
      mEnds   <- VPM.unsafeNew bufLen
      tailArr <- VPM.replicate 64 (0x20 :: Word8)
      withForeignPtr fptr $ \(Ptr baseAddr#) -> do
        let !vOne     = splat16# 1##
            !vDelim   = splat16W8# delimW8
            !vLf      = splat16# 0x0A##
            !vQuote   = splat16W8# quoteW8
            !vBitMask = bitMask16# (# #)
            !(I# rawLen#) = bsLen

            flushBatch !nRows !st !acc = do
              fStarts <- VP.unsafeFreeze mStarts
              fEnds   <- VP.unsafeFreeze mEnds
              let !pc = ProjChunk fptr baseAddr# colMap fStarts fEnds batchSize nRows opts
              pure (onBatch st acc pc)

            {-# INLINE spanHasQuote #-}
            spanHasQuote !(I# s#) !(I# e#) = go s#
              where
                go p#
                  | isTrue# (p# >=# e#) = False
                  | isTrue# (eqWord8# (indexWord8OffAddr# baseAddr# p#) qW8#) = True
                  | otherwise = go (p# +# 1#)

            -- Returns True if a projected cell contained a quote byte (triggering slice fallback)
            {-# INLINE recordCellQ #-}
            recordCellQ !blockOff !qMask# !row !col !fStart !fEnd =
              if col <= maxCol
                then let !slot = VP.unsafeIndex colToSlot col
                     in if slot >= 0
                          then
                            let !hasQ =
                                  if isTrue# (eqWord64# qMask# (w64# 0)) && fStart >= blockOff
                                    then False
                                    else spanHasQuote fStart fEnd
                            in if hasQ
                                 then pure True
                                 else do
                                   let !off = slot * batchSize + row
                                   VPM.unsafeWrite mStarts off (fromIntegral fStart)
                                   VPM.unsafeWrite mEnds   off (fromIntegral fEnd)
                                   pure False
                          else pure False
                else pure False

            {-# INLINE fillMissingSlotsQ #-}
            fillMissingSlotsQ !row !fromCol = goF fromCol
              where
                goF !c
                  | c > maxCol = pure ()
                  | otherwise  = do
                      let !slot = VP.unsafeIndex colToSlot c
                      if slot >= 0
                        then do
                          let !off = slot * batchSize + row
                          VPM.unsafeWrite mStarts off (-1)
                          VPM.unsafeWrite mEnds   off (-1)
                        else pure ()
                      goF (c + 1)

            goBlock :: Int -> Word64# -> Int# -> Int -> Int -> Int -> st -> acc
                    -> IO (Either QueryError (Maybe (st, acc, StepFlow)))
            goBlock !byteOff !carry# !utf8St# !row !col !fStart !st !acc
              | byteOff >= bsLen =
                  if isTrue# (neWord64# carry# (w64# 0))
                    then pure (Right Nothing) -- unclosed quote -> defer to strict parser
                    else if valUtf8 && isTrue# (utf8St# /=# Utf8Accept#)
                      then pure (Left (CsvSourceError (CsvE.ScanFailure (CsvE.InvalidUtf8 (max 0 (bsLen - 1))))))
                      else if fStart < bsLen
                        then do
                          bailed <- recordCellQ byteOff (w64# 1) row col fStart bsLen
                          if bailed
                            then pure (Right Nothing)
                            else do
                              fillMissingSlotsQ row (col + 1)
                              eRes <- flushBatch (row + 1) st acc
                              case eRes of
                                Left err -> pure (Left err)
                                Right r  -> pure (Right (Just r))
                        else if row > 0
                          then do
                            eRes <- flushBatch row st acc
                            case eRes of
                              Left err -> pure (Left err)
                              Right r  -> pure (Right (Just r))
                          else pure (Right (Just (st, acc, Continue)))
              | otherwise = do
                  let !(I# bo#) = byteOff
                  !(W64# dRaw#, W64# lRaw#, W64# qRaw#, I# utf8Next#, I# utf8Err#) <-
                    if isTrue# (bo# +# 64# <=# rawLen#)
                      then do
                        let !c0 = indexWord8OffAddrAsWord8X16# baseAddr# bo#
                            !c1 = indexWord8OffAddrAsWord8X16# baseAddr# (bo# +# 16#)
                            !c2 = indexWord8OffAddrAsWord8X16# baseAddr# (bo# +# 32#)
                            !c3 = indexWord8OffAddrAsWord8X16# baseAddr# (bo# +# 48#)
                            !(# uSt#, uErr# #) =
                              if not valUtf8
                                then (# Utf8Accept#, -1# #)
                                else if isTrue# (utf8St# ==# Utf8Accept#)
                                        && isTrue# (eqWord64# (anyHighBit4x16# c0 c1 c2 c3) (w64# 0))
                                  then (# Utf8Accept#, -1# #)
                                  else validateUtf8AddrRange# baseAddr# bo# (bo# +# 64#) utf8St#
                            !qD = reduce4to16# vBitMask
                                    (eqVec16# vOne vDelim c0) (eqVec16# vOne vDelim c1)
                                    (eqVec16# vOne vDelim c2) (eqVec16# vOne vDelim c3)
                            !qL = reduce4to16# vBitMask
                                    (eqVec16# vOne vLf c0) (eqVec16# vOne vLf c1)
                                    (eqVec16# vOne vLf c2) (eqVec16# vOne vLf c3)
                            !qQ = reduce4to16# vBitMask
                                    (eqVec16# vOne vQuote c0) (eqVec16# vOne vQuote c1)
                                    (eqVec16# vOne vQuote c2) (eqVec16# vOne vQuote c3)
                            !(# dM, lM #) = finishPairMasks# qD qL
                            !qM           = finishSingleMask# qQ
                        pure (W64# dM, W64# lM, W64# qM, I# uSt#, I# uErr#)
                      else do
                        let !remBytes = bsLen - byteOff
                            copyTail !i
                              | i >= remBytes = fillPad i
                              | otherwise = do
                                  let !(I# i#) = i
                                      !b = W8# (indexWord8OffAddr# baseAddr# (bo# +# i#))
                                  VPM.unsafeWrite tailArr i b
                                  copyTail (i + 1)
                            fillPad !i
                              | i >= 64   = pure ()
                              | otherwise = VPM.unsafeWrite tailArr i 0x20 >> fillPad (i + 1)
                        copyTail 0
                        VP.Vector _ _ (ByteArray tba#) <- VP.unsafeFreeze tailArr
                        let !c0 = indexWord8ArrayAsWord8X16# tba# 0#
                            !c1 = indexWord8ArrayAsWord8X16# tba# 16#
                            !c2 = indexWord8ArrayAsWord8X16# tba# 32#
                            !c3 = indexWord8ArrayAsWord8X16# tba# 48#
                            !(# uSt#, uErr# #) =
                              if not valUtf8
                                then (# Utf8Accept#, -1# #)
                                else if isTrue# (utf8St# ==# Utf8Accept#)
                                        && isTrue# (eqWord64# (anyHighBit4x16# c0 c1 c2 c3) (w64# 0))
                                  then (# Utf8Accept#, -1# #)
                                  else validateUtf8AddrRange# baseAddr# bo# rawLen# utf8St#
                            !vm = validBlockMask# bo# rawLen#
                            !qD = reduce4to16# vBitMask
                                    (eqVec16# vOne vDelim c0) (eqVec16# vOne vDelim c1)
                                    (eqVec16# vOne vDelim c2) (eqVec16# vOne vDelim c3)
                            !qL = reduce4to16# vBitMask
                                    (eqVec16# vOne vLf c0) (eqVec16# vOne vLf c1)
                                    (eqVec16# vOne vLf c2) (eqVec16# vOne vLf c3)
                            !qQ = reduce4to16# vBitMask
                                    (eqVec16# vOne vQuote c0) (eqVec16# vOne vQuote c1)
                                    (eqVec16# vOne vQuote c2) (eqVec16# vOne vQuote c3)
                            !(# dM, lM #) = finishPairMasks# qD qL
                            !qM           = finishSingleMask# qQ
                        pure (W64# (and64# dM vm), W64# (and64# lM vm), W64# (and64# qM vm), I# uSt#, I# uErr#)

                  if isTrue# (utf8Err# >=# 0#)
                    then pure (Left (CsvSourceError (CsvE.ScanFailure (CsvE.InvalidUtf8 (I# utf8Err#)))))
                    else
                      let !inQ#      = xor64# (prefixXor# qRaw#) carry#
                          !nextCarry = if isTrue# (neWord64# (and64# inQ# (uncheckedShiftL64# (w64# 1) 63#)) (w64# 0))
                                         then not64# (w64# 0)
                                         else w64# 0
                          !notInQ#   = not64# inQ#
                          !dMask#    = and64# dRaw# notInQ#
                          !lMask#    = and64# lRaw# notInQ#
                      in if isTrue# (eqWord64# lMask# (w64# 0))
                           then
                             if col > maxCol
                               then goBlock (byteOff + 64) nextCarry utf8Next# row col fStart st acc
                               else
                                 let !nCommas = I# (fastPopCnt64# dMask#)
                                     !nextN   = VP.unsafeIndex nextNeeded col
                                 in if col + nCommas < nextN
                                      then goBlock (byteOff + 64) nextCarry utf8Next# row (col + nCommas) fStart st acc
                                      else popDelimOnlyQ byteOff nextCarry utf8Next# qRaw# dMask# row col fStart st acc
                           else
                             popStructuralsQ byteOff nextCarry utf8Next# qRaw# (or64# dMask# lMask#) lMask# row col fStart st acc

            popDelimOnlyQ !byteOff !nextCarry !utf8Next# !qRaw# !dMask# !row !col !fStart !st !acc
              | isTrue# (eqWord64# dMask# (w64# 0)) =
                  goBlock (byteOff + 64) nextCarry utf8Next# row col fStart st acc
              | col > maxCol =
                  goBlock (byteOff + 64) nextCarry utf8Next# row col fStart st acc
              | otherwise = do
                  let !bit# = word2Int# (ctz64# dMask#)
                      !pos  = byteOff + I# bit#
                      !rem# = and64# dMask# (subWord64# dMask# (w64# 1))
                  bailed <- recordCellQ byteOff qRaw# row col fStart pos
                  if bailed
                    then pure (Right Nothing)
                    else popDelimOnlyQ byteOff nextCarry utf8Next# qRaw# rem# row (col + 1) (pos + 1) st acc

            popStructuralsQ !byteOff !nextCarry !utf8Next# !qRaw# !sMask# !lMask# !row !col !fStart !st !acc
              | isTrue# (eqWord64# sMask# (w64# 0)) =
                  goBlock (byteOff + 64) nextCarry utf8Next# row col fStart st acc
              | col > maxCol =
                  if isTrue# (eqWord64# lMask# (w64# 0))
                    then goBlock (byteOff + 64) nextCarry utf8Next# row col fStart st acc
                    else do
                      let !nlBit#  = word2Int# (ctz64# lMask#)
                          !nlPos   = byteOff + I# nlBit#
                          !lRem#   = and64# lMask# (subWord64# lMask# (w64# 1))
                          !afterM# = if isTrue# (nlBit# >=# 63#)
                                       then w64# 0
                                       else not64# (subWord64# (uncheckedShiftL64# (w64# 1) (nlBit# +# 1#)) (w64# 1))
                          !sRem#   = and64# sMask# afterM#
                          !(I# nlPos#) = nlPos
                          !isBlank = col == 0 && COpts.csvSkipBlankLines opts &&
                                       (nlPos == fStart
                                        || (nlPos == fStart + 1
                                            && isTrue# (eqWord8# (indexWord8OffAddr# baseAddr# (nlPos# -# 1#)) (wordToWord8# 0x0D##))))
                      if isBlank
                        then popStructuralsQ byteOff nextCarry utf8Next# qRaw# sRem# lRem# row 0 (nlPos + 1) st acc
                        else do
                          let !row' = row + 1
                          if row' >= batchSize
                            then do
                              eRes <- flushBatch row' st acc
                              case eRes of
                                Left err -> pure (Left err)
                                Right (!st', !acc', Continue) -> popStructuralsQ byteOff nextCarry utf8Next# qRaw# sRem# lRem# 0 0 (nlPos + 1) st' acc'
                                Right (!st', !acc', Stop)     -> pure (Right (Just (st', acc', Stop)))
                            else popStructuralsQ byteOff nextCarry utf8Next# qRaw# sRem# lRem# row' 0 (nlPos + 1) st acc
              | otherwise = do
                  let !bit#  = word2Int# (ctz64# sMask#)
                      !pos   = byteOff + I# bit#
                      !bitM# = uncheckedShiftL64# (w64# 1) bit#
                      !sRem# = and64# sMask# (subWord64# sMask# (w64# 1))
                      !isLf  = isTrue# (neWord64# (and64# lMask# bitM#) (w64# 0))
                  if isLf
                    then do
                      let !(I# pos#) = pos
                          !endPos = if pos > fStart && isTrue# (eqWord8# (indexWord8OffAddr# baseAddr# (pos# -# 1#)) (wordToWord8# 0x0D##))
                                      then pos - 1
                                      else pos
                          !lRem# = xor64# lMask# bitM#
                      if col == 0 && endPos == fStart && COpts.csvSkipBlankLines opts
                        then popStructuralsQ byteOff nextCarry utf8Next# qRaw# sRem# lRem# row 0 (pos + 1) st acc
                        else do
                          bailed <- recordCellQ byteOff qRaw# row col fStart endPos
                          if bailed
                            then pure (Right Nothing)
                            else do
                              fillMissingSlotsQ row (col + 1)
                              let !row' = row + 1
                              if row' >= batchSize
                                then do
                                  eRes <- flushBatch row' st acc
                                  case eRes of
                                    Left err -> pure (Left err)
                                    Right (!st', !acc', Continue) -> popStructuralsQ byteOff nextCarry utf8Next# qRaw# sRem# lRem# 0 0 (pos + 1) st' acc'
                                    Right (!st', !acc', Stop)     -> pure (Right (Just (st', acc', Stop)))
                                else popStructuralsQ byteOff nextCarry utf8Next# qRaw# sRem# lRem# row' 0 (pos + 1) st acc
                    else do
                      bailed <- recordCellQ byteOff qRaw# row col fStart pos
                      if bailed
                        then pure (Right Nothing)
                        else popStructuralsQ byteOff nextCarry utf8Next# qRaw# sRem# lMask# row (col + 1) (pos + 1) st acc

        goBlock 0 (w64# 0) Utf8Accept# 0 0 0 st0 acc0
