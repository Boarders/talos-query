{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE UnboxedSums #-}
{-# LANGUAGE UnboxedTuples #-}

-- | Fast raw-byte open-addressed hash table for vectorized @GROUP BY@ and
-- streaming hash-lookup joins.
--
-- Instead of decoding a new 'T.Text' and traversing a @Data.Map@ tree for
-- every single row, 'RawKeyMap' hashes raw @(ByteArray#, start#, end#)@ CSV
-- slices directly (FNV-1a 64-bit) into a power-of-two linear-probing table and
-- compares against stored 'SBS.ShortByteString' keys with zero allocation.
-- A 'T.Text' key is only materialized **once per distinct group**!
module Talos.Query.HashAgg
  ( -- * Raw-byte dictionary assigning dense 0-based group IDs
    RawKeyDict(..)
  , newRawKeyDict
  , internRawSlice#
  , internTextKey
  , lookupRawSlice#
  , lookupTextKey
  , dictSize
  , dictKeysShort
  , dictKeysText
    -- * Batch group-ID assignment (assigns dense Int group IDs per active row)
  , assignCsvGroupIds
  , assignTextGroupIds
  ) where

import Control.Monad.ST (ST)
import Data.Bits (countTrailingZeros, shiftL, xor, (.&.))
import qualified Data.ByteString.Short as SBS
import Data.ByteString.Short.Internal (ShortByteString(..))
import qualified Data.HashMap.Strict as HM
import Data.Int (Int32)
import Data.Primitive.ByteArray
  ( ByteArray(..), MutableByteArray(..), copyByteArray, newByteArray
  , unsafeFreezeByteArray
  )
import qualified Data.Talos.Csv.Internal.Buffer as CBuf
import Data.Talos.Csv.Internal.Field (decodeFieldText#, prepareField#)
import qualified Data.Talos.Csv.Internal.Scan as CScan
import qualified Data.Talos.Csv.OnDemand as COD
import qualified Data.Talos.Csv.Options as COpts
import Talos.Query.Batch (BatchFrame(..), BatchSource(..), csvColIndexOf)
import Talos.Query.Error (QueryError(..))
import Talos.Query.FastCsv (ProjChunk(..), copyAddrToShort#, eqShortAddr#, hashAddr#)
import Talos.Query.Mask (Mask(..))
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word64)
import GHC.Exts
import GHC.Int (Int32(..))
import GHC.ST (ST(..))
import GHC.Word (Word64(..))

-- | Mutable open-addressed dictionary mapping distinct raw UTF-8 byte slices
-- to dense @0..k-1@ integer group IDs.
data RawKeyDict s = RawKeyDict
  { rkdCap    :: !(VPM.MVector s Int)            -- ^ slot 0: capacity (power of 2), slot 1: count
  , rkdSlots  :: !(VM.MVector s (VPM.MVector s Int))       -- ^ hash table: -1 = empty, >=0 = group ID
  , rkdHashes :: !(VM.MVector s (VPM.MVector s Word64))    -- ^ cached 64-bit hash per slot
  , rkdKeys   :: !(VM.MVector s (VM.MVector s SBS.ShortByteString)) -- ^ dense array of keys by group ID
  }

newRawKeyDict :: Int -> ST s (RawKeyDict s)
newRawKeyDict initCap0 = do
  let !cap = nextPow2 (max 16 initCap0)
  meta <- VPM.unsafeNew 2
  VPM.unsafeWrite meta 0 cap
  VPM.unsafeWrite meta 1 0
  slots  <- VPM.replicate cap (-1)
  hashes <- VPM.replicate cap (0 :: Word64)
  keys   <- VM.unsafeNew cap
  sRef <- VM.replicate 1 slots
  hRef <- VM.replicate 1 hashes
  kRef <- VM.replicate 1 keys
  pure (RawKeyDict meta sRef hRef kRef)

nextPow2 :: Int -> Int
nextPow2 n = go 16
  where
    go !p | p >= n    = p
          | otherwise = go (p `shiftL` 1)

{-# INLINE dictSize #-}
dictSize :: RawKeyDict s -> ST s Int
dictSize d = VPM.unsafeRead (rkdCap d) 1

dictKeysShort :: RawKeyDict s -> ST s (V.Vector SBS.ShortByteString)
dictKeysShort d = do
  !cnt <- VPM.unsafeRead (rkdCap d) 1
  keys <- VM.unsafeRead (rkdKeys d) 0
  V.generateM cnt (VM.unsafeRead keys)

dictKeysText :: RawKeyDict s -> ST s (V.Vector T.Text)
dictKeysText d = do
  !cnt <- VPM.unsafeRead (rkdCap d) 1
  keys <- VM.unsafeRead (rkdKeys d) 0
  V.generateM cnt $ \i -> do
    sbs <- VM.unsafeRead keys i
    pure (TE.decodeUtf8 (SBS.fromShort sbs))

-- | Fast 64-bit FNV-1a hash directly over @(ByteArray#, start#, end#)@ with zero allocation.
{-# INLINE hashSlice# #-}
hashSlice# :: ByteArray# -> Int# -> Int# -> Word64
hashSlice# ba s# e# = go s# 14695981039346656037##
  where
    go p# h#
      | isTrue# (p# >=# e#) = W64# (wordToWord64# h#)
      | otherwise =
          let !b# = word8ToWord# (indexWord8Array# ba p#)
              !h1# = xor# h# b#
              !h2# = timesWord# h1# 1099511628211##
          in go (p# +# 1#) h2#

{-# INLINE hashShort #-}
hashShort :: SBS.ShortByteString -> Word64
hashShort (SBS ba#) = hashSlice# ba# 0# (sizeofByteArray# ba#)

-- | Exact raw-byte equality between a stored 'SBS.ShortByteString' and a raw slice.
{-# INLINE eqShortRaw# #-}
eqShortRaw# :: SBS.ShortByteString -> ByteArray# -> Int# -> Int# -> Bool
eqShortRaw# (SBS kba#) ba# s# e# =
  let !len# = e# -# s#
      !klen# = sizeofByteArray# kba#
  in if isTrue# (len# /=# klen#)
       then False
       else isTrue# (compareByteArrays# kba# 0# ba# s# len# ==# 0#)

-- | Copy a raw slice into a 'SBS.ShortByteString' (only called ONCE per new group!).
copySliceToShort# :: ByteArray# -> Int# -> Int# -> ST s SBS.ShortByteString
copySliceToShort# ba# s# e# = do
  let !len = I# (e# -# s#)
  mba <- newByteArray len
  copyByteArray mba 0 (ByteArray ba#) (I# s#) len
  ByteArray frozen# <- unsafeFreezeByteArray mba
  pure (SBS frozen#)

growDict :: RawKeyDict s -> ST s ()
growDict d = do
  !oldCap <- VPM.unsafeRead (rkdCap d) 0
  !cnt    <- VPM.unsafeRead (rkdCap d) 1
  let !newCap  = oldCap `shiftL` 1
      !newMask = newCap - 1
  oldKeys <- VM.unsafeRead (rkdKeys d) 0
  newSlots  <- VPM.replicate newCap (-1)
  newHashes <- VPM.replicate newCap (0 :: Word64)
  newKeys   <- VM.unsafeNew newCap
  let reinsert !gid
        | gid >= cnt = pure ()
        | otherwise  = do
            !k <- VM.unsafeRead oldKeys gid
            VM.unsafeWrite newKeys gid k
            let !h = hashShort k
                probe !slot = do
                  !cur <- VPM.unsafeRead newSlots slot
                  if cur < 0
                    then do
                      VPM.unsafeWrite newSlots slot gid
                      VPM.unsafeWrite newHashes slot h
                    else probe ((slot + 1) .&. newMask)
            probe (fromIntegral h .&. newMask)
            reinsert (gid + 1)
  reinsert 0
  VPM.unsafeWrite (rkdCap d) 0 newCap
  VM.unsafeWrite (rkdSlots d) 0 newSlots
  VM.unsafeWrite (rkdHashes d) 0 newHashes
  VM.unsafeWrite (rkdKeys d) 0 newKeys

-- | Intern a raw unescaped CSV slice @(ba#, s#, e#)@ into 'RawKeyDict',
-- returning its dense 0-based group ID. Allocates ZERO bytes on cache hits!
{-# INLINE internRawSlice# #-}
internRawSlice# :: RawKeyDict s -> ByteArray# -> Int# -> Int# -> ST s Int
internRawSlice# d ba# s# e# = do
  !cap <- VPM.unsafeRead (rkdCap d) 0
  !cnt <- VPM.unsafeRead (rkdCap d) 1
  if cnt * 2 >= cap
    then growDict d >> internRawSlice# d ba# s# e#
    else do
      slots  <- VM.unsafeRead (rkdSlots d) 0
      hashes <- VM.unsafeRead (rkdHashes d) 0
      keys   <- VM.unsafeRead (rkdKeys d) 0
      let !h    = hashSlice# ba# s# e#
          !mask = cap - 1
          probe !slot = do
            !gid <- VPM.unsafeRead slots slot
            if gid < 0
              then do
                !k <- copySliceToShort# ba# s# e#
                VM.unsafeWrite keys cnt k
                VPM.unsafeWrite slots slot cnt
                VPM.unsafeWrite hashes slot h
                VPM.unsafeWrite (rkdCap d) 1 (cnt + 1)
                pure cnt
              else do
                !sh <- VPM.unsafeRead hashes slot
                if sh == h
                  then do
                    !k <- VM.unsafeRead keys gid
                    if eqShortRaw# k ba# s# e#
                      then pure gid
                      else probe ((slot + 1) .&. mask)
                  else probe ((slot + 1) .&. mask)
      probe (fromIntegral h .&. mask)

-- | Lookup a raw unescaped slice without inserting (used by streaming hash joins!).
{-# INLINE lookupRawSlice# #-}
lookupRawSlice# :: RawKeyDict s -> ByteArray# -> Int# -> Int# -> ST s Int
lookupRawSlice# d ba# s# e# = do
  !cap   <- VPM.unsafeRead (rkdCap d) 0
  slots  <- VM.unsafeRead (rkdSlots d) 0
  hashes <- VM.unsafeRead (rkdHashes d) 0
  keys   <- VM.unsafeRead (rkdKeys d) 0
  let !h    = hashSlice# ba# s# e#
      !mask = cap - 1
      probe !slot = do
        !gid <- VPM.unsafeRead slots slot
        if gid < 0
          then pure (-1)
          else do
            !sh <- VPM.unsafeRead hashes slot
            if sh == h
              then do
                !k <- VM.unsafeRead keys gid
                if eqShortRaw# k ba# s# e#
                  then pure gid
                  else probe ((slot + 1) .&. mask)
              else probe ((slot + 1) .&. mask)
  probe (fromIntegral h .&. mask)

-- | Intern a 'T.Text' key (used for NDJSON / derived columns / quoted-escaped CSV).
{-# INLINE internTextKey #-}
internTextKey :: RawKeyDict s -> T.Text -> ST s Int
internTextKey d t =
  let !(SBS ba#) = SBS.toShort (TE.encodeUtf8 t)
  in internRawSlice# d ba# 0# (sizeofByteArray# ba#)

-- | Lookup a 'T.Text' key without inserting.
{-# INLINE lookupTextKey #-}
lookupTextKey :: RawKeyDict s -> T.Text -> ST s Int
lookupTextKey d t =
  let !(SBS ba#) = SBS.toShort (TE.encodeUtf8 t)
  in lookupRawSlice# d ba# 0# (sizeofByteArray# ba#)

-- | Intern a raw unquoted @Addr#@ CSV slice into 'RawKeyDict' (ZERO allocation on hits!).
{-# INLINE internRawAddr# #-}
internRawAddr# :: RawKeyDict s -> Addr# -> Int# -> Int# -> ST s Int
internRawAddr# d base# s# e# = do
  !cap <- VPM.unsafeRead (rkdCap d) 0
  !cnt <- VPM.unsafeRead (rkdCap d) 1
  if cnt * 2 >= cap
    then growDict d >> internRawAddr# d base# s# e#
    else do
      slots  <- VM.unsafeRead (rkdSlots d) 0
      hashes <- VM.unsafeRead (rkdHashes d) 0
      keys   <- VM.unsafeRead (rkdKeys d) 0
      let !h    = hashAddr# base# s# e#
          !mask = cap - 1
          probe !slot = do
            !gid <- VPM.unsafeRead slots slot
            if gid < 0
              then do
                !k <- copyAddrToShort# base# s# e#
                VM.unsafeWrite keys cnt k
                VPM.unsafeWrite slots slot cnt
                VPM.unsafeWrite hashes slot h
                VPM.unsafeWrite (rkdCap d) 1 (cnt + 1)
                pure cnt
              else do
                !sh <- VPM.unsafeRead hashes slot
                if sh == h
                  then do
                    !k <- VM.unsafeRead keys gid
                    if eqShortAddr# k base# s# e#
                      then pure gid
                      else probe ((slot + 1) .&. mask)
                  else probe ((slot + 1) .&. mask)
      probe (fromIntegral h .&. mask)

-- | Assign dense 0-based group IDs for every active row in a CSV batch,
-- hashing raw bytes directly with ZERO 'T.Text' allocation on existing keys!
assignCsvGroupIds
  :: RawKeyDict s
  -> T.Text
  -> BatchFrame
  -> ST s (Either QueryError (VP.Vector Int))
assignCsvGroupIds dict colName bf =
  case bfSource bf of
    CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
      case HM.lookup colName colMap of
        Nothing -> pure (Left (MissingField colName))
        Just slot -> do
          let !slotOff = slot * stride
              !(Mask n activeWs) = bfActive bf
              !nw = VP.length activeWs
          mv <- VPM.unsafeNew n
          let goW !wIdx
                | wIdx >= nw = Right <$> VP.unsafeFreeze mv
                | otherwise  =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w
                          | w == 0    = goW (wIdx + 1)
                          | otherwise = do
                              let !bit = countTrailingZeros w
                                  !idx = base + bit
                                  !off = slotOff + idx
                                  !(I32# s32#) = VP.unsafeIndex starts off
                                  !(I32# e32#) = VP.unsafeIndex ends   off
                              !gid <- internRawAddr# dict base# (int32ToInt# s32#) (int32ToInt# e32#)
                              VPM.unsafeWrite mv idx gid
                              goB (w .&. (w - 1))
                    in goB w0
          goW 0
    CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs ->
      case csvColIndexOf hm colName of
        Left err -> pure (Left err)
        Right (I# colIdx#) -> do
          let !hq# = if hasQ then 1# else 0#
              !(Mask n activeWs) = bfActive bf
              !nw = VP.length activeWs
          mv <- VPM.replicate n (-1 :: Int)
          let goW !wIdx
                | wIdx >= nw = Right <$> VP.unsafeFreeze mv
                | otherwise  =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w
                          | w == 0    = goW (wIdx + 1)
                          | otherwise = do
                              let !bit = countTrailingZeros w
                                  !idx = base + bit
                                  !(I# r#) = VP.unsafeIndex rowIdxs idx
                                  !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                              if isTrue# (colIdx# >=# nC#)
                                then pure (Left (MissingField colName))
                                else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                     in case prepareField# ba s# e# hq# opts of
                                          (# err | #) -> pure (Left (CsvSourceError err))
                                          (# | (# inS, inE, _, hasEsc #) #) ->
                                            if isTrue# (hasEsc ==# 0#)
                                              then do
                                                !gid <- internRawSlice# dict ba inS inE
                                                VPM.unsafeWrite mv idx gid
                                                goB (w .&. (w - 1))
                                              else
                                                -- Rare path: escaped "" inside group key
                                                case decodeFieldText# ba s# e# hq# opts of
                                                  (# err | #) -> pure (Left (CsvSourceError err))
                                                  (# | tx #)  -> do
                                                    !gid <- internTextKey dict tx
                                                    VPM.unsafeWrite mv idx gid
                                                    goB (w .&. (w - 1))
                    in goB w0
          goW 0
    _ -> pure (Left (CustomQueryError "assignCsvGroupIds called on non-CSV source"))

-- | Assign dense 0-based group IDs from a materialized 'V.Vector T.Text' across active bits.
assignTextGroupIds :: RawKeyDict s -> Mask -> V.Vector T.Text -> ST s (VP.Vector Int)
assignTextGroupIds dict (Mask n activeWs) tv = do
  let !nw = VP.length activeWs
  mv <- VPM.replicate n (-1 :: Int)
  let goW !wIdx
        | wIdx >= nw = VP.unsafeFreeze mv
        | otherwise  =
            let !base = wIdx `shiftL` 6
                !w0   = VP.unsafeIndex activeWs wIdx
                goB !w
                  | w == 0    = goW (wIdx + 1)
                  | otherwise = do
                      let !bit = countTrailingZeros w
                          !idx = base + bit
                      !gid <- internTextKey dict (V.unsafeIndex tv idx)
                      VPM.unsafeWrite mv idx gid
                      goB (w .&. (w - 1))
            in goB w0
  goW 0
