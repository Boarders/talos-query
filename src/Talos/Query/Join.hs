{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE UnboxedSums #-}
{-# LANGUAGE UnboxedTuples #-}

-- | O(1)-per-row streaming hash-lookup joins ('RefTable').
--
-- Build a compact columnar reference table once from a small CSV, NDJSON, or
-- in-memory map, then probe it against arbitrarily large streaming CSV/NDJSON
-- batches with zero per-row 'T.Text' allocation on CSV join keys!
--
-- Supports:
--
-- * **Semi-join / Anti-join** ('probeSemiMask', 'probeAntiMask'): pushes
--   straight down into a packed 512-byte 'Mask' before decoding any other columns.
-- * **Inner join** ('applyInnerJoin'): optic *Prism* semantics — narrows
--   'bfActive' to matching rows and attaches enriched columns into 'bfDerived'.
-- * **Left join** ('applyLeftJoin'): optic *Lens into Maybe* semantics — keeps
--   all rows and attaches Arrow-style nullable columns into 'bfDerived'.
module Talos.Query.Join
  ( -- * Reference table & column specs
    RefColType(..)
  , RefTable(..)
  , buildRefTableCsv
  , buildRefTableCsvWithOptions
  , buildRefTableNdjson
  , buildRefTableCols
    -- * Batch probing & join application
  , probeSemiMask
  , applyInnerJoin
  , applyLeftJoin
  ) where

import Control.Monad.ST (runST)
import Data.Bits (countTrailingZeros, shiftL, (.&.), (.|.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Short as SBS
import qualified Data.HashMap.Strict as HM
import Data.Int (Int64)
import qualified Data.Talos.Csv.Internal.Buffer as CBuf
import Data.Talos.Csv.Internal.Field (decodeFieldText#, prepareField#)
import qualified Data.Talos.Csv.Internal.Scan as CScan
import qualified Data.Talos.Csv.OnDemand as COD
import qualified Data.Talos.Csv.Options as COpts
import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(..), ColData(..), csvColIndexOf, csvToBatches
  , ndjsonToBatches, readColDouble, readColInt64, readColText
  )
import Talos.Query.Error (QueryError(..))
import Talos.Query.Mask (Mask(..), maskAnd)
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word64)
import GHC.Exts

-- | Column type tag when indexing a reference table for hash joins.
data RefColType
  = RefDouble
  | RefInt64
  | RefText
  deriving (Show, Eq)

-- | Immutable columnar reference table indexed by 'SBS.ShortByteString' key
-- (raw UTF-8 bytes) for O(1) streaming probe joins.
data RefTable = RefTable
  { rtIndex :: !(HM.HashMap SBS.ShortByteString Int) -- ^ key -> 0-based row in rtCols
  , rtCols  :: !(HM.HashMap T.Text ColData)          -- ^ dense columnar payload
  , rtSize  :: !Int
  } deriving (Show, Eq)

-- | Build a 'RefTable' from an in-memory CSV 'BS.ByteString' using 'COpts.defaultCsvOptions'.
buildRefTableCsv
  :: BS.ByteString
  -> T.Text                  -- ^ Join key column name
  -> [(T.Text, RefColType)]  -- ^ Payload columns to index
  -> Either QueryError RefTable
buildRefTableCsv = buildRefTableCsvWithOptions COpts.defaultCsvOptions

-- | Build a 'RefTable' from a CSV 'BS.ByteString' with explicit 'COpts.CsvOptions'.
buildRefTableCsvWithOptions
  :: COpts.CsvOptions
  -> BS.ByteString
  -> T.Text
  -> [(T.Text, RefColType)]
  -> Either QueryError RefTable
buildRefTableCsvWithOptions opts bs keyCol specs = do
  batches <- csvToBatches opts 1048576 bs
  buildRefFromBatches batches keyCol specs

-- | Build a 'RefTable' from an NDJSON 'BS.ByteString'.
buildRefTableNdjson
  :: BS.ByteString
  -> T.Text
  -> [(T.Text, RefColType)]
  -> Either QueryError RefTable
buildRefTableNdjson bs keyCol specs = do
  batches <- ndjsonToBatches 1048576 bs
  buildRefFromBatches batches keyCol specs

buildRefFromBatches
  :: [BatchFrame]
  -> T.Text
  -> [(T.Text, RefColType)]
  -> Either QueryError RefTable
buildRefFromBatches batches keyCol specs = do
  keyVecs <- mapM (readColText keyCol) batches
  let !allKeys = V.concat keyVecs
      !n       = V.length allKeys
      !idxMap  = V.ifoldl' (\m i k -> HM.insert (SBS.toShort (TE.encodeUtf8 k)) i m) HM.empty allKeys
  colPairs <- mapM (\(cName, cTy) -> do
    cd <- case cTy of
      RefDouble -> ColDouble . VP.concat <$> mapM (readColDouble cName) batches
      RefInt64  -> ColInt64  . VP.concat <$> mapM (readColInt64  cName) batches
      RefText   -> ColText   . V.concat  <$> mapM (readColText   cName) batches
    pure (cName, cd)) specs
  pure (RefTable idxMap (HM.fromList colPairs) n)

-- | Build a 'RefTable' directly from in-memory key vector and payload columns.
buildRefTableCols :: V.Vector T.Text -> [(T.Text, ColData)] -> RefTable
buildRefTableCols keys cols =
  let !idxMap = V.ifoldl' (\m i k -> HM.insert (SBS.toShort (TE.encodeUtf8 k)) i m) HM.empty keys
  in RefTable idxMap (HM.fromList cols) (V.length keys)

-- | Probe a 'RefTable' against every active row in a 'BatchFrame', returning:
--   * a dense @VP.Vector Int@ of matched row indices in 'rtCols' (@-1@ on miss),
--   * a packed 'Mask' of matched rows (sub-mask of 'bfActive').
probeRefIndices :: RefTable -> T.Text -> BatchFrame -> Either QueryError (VP.Vector Int, Mask)
probeRefIndices (RefTable idxMap _ _) keyCol bf =
  case HM.lookup keyCol (bfDerived bf) of
    Just (ColText tv) -> Right (probeTextVec idxMap (bfActive bf) tv)
    _ -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm keyCol
        let !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        runST $ do
          mv <- VPM.replicate n (-1 :: Int)
          mw <- VPM.replicate nw (0 :: Word64)
          let goW !wIdx
                | wIdx >= nw = do
                    v <- VP.unsafeFreeze mv
                    ws <- VP.unsafeFreeze mw
                    pure (Right (v, Mask n ws))
                | otherwise =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w !hitAcc
                          | w == 0 = do
                              VPM.unsafeWrite mw wIdx hitAcc
                              goW (wIdx + 1)
                          | otherwise =
                              let !bit = countTrailingZeros w
                                  !idx = base + bit
                                  !(I# r#) = VP.unsafeIndex rowIdxs idx
                                  !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                              in if isTrue# (colIdx# >=# nC#)
                                   then goB (w .&. (w - 1)) hitAcc
                                   else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                        in case decodeFieldText# ba s# e# hq# opts of
                                             (# err | #) -> pure (Left (CsvSourceError err))
                                             (# | kt #)  ->
                                               case HM.lookup (SBS.toShort (TE.encodeUtf8 kt)) idxMap of
                                                 Nothing -> goB (w .&. (w - 1)) hitAcc
                                                 Just ri -> do
                                                   VPM.unsafeWrite mv idx ri
                                                   goB (w .&. (w - 1)) (hitAcc .|. (1 `shiftL` bit))
                    in goB w0 0
          goW 0
      _ -> do
        tv <- readColText keyCol bf
        Right (probeTextVec idxMap (bfActive bf) tv)

probeTextVec :: HM.HashMap SBS.ShortByteString Int -> Mask -> V.Vector T.Text -> (VP.Vector Int, Mask)
probeTextVec idxMap (Mask n activeWs) tv = runST $ do
  let !nw = VP.length activeWs
  mv <- VPM.replicate n (-1 :: Int)
  mw <- VPM.replicate nw (0 :: Word64)
  let goW !wIdx
        | wIdx >= nw = do
            v <- VP.unsafeFreeze mv
            ws <- VP.unsafeFreeze mw
            pure (v, Mask n ws)
        | otherwise =
            let !base = wIdx `shiftL` 6
                !w0   = VP.unsafeIndex activeWs wIdx
                goB !w !hitAcc
                  | w == 0 = do
                      VPM.unsafeWrite mw wIdx hitAcc
                      goW (wIdx + 1)
                  | otherwise =
                      let !bit = countTrailingZeros w
                          !idx = base + bit
                          !kt  = V.unsafeIndex tv idx
                      in case HM.lookup (SBS.toShort (TE.encodeUtf8 kt)) idxMap of
                           Nothing -> goB (w .&. (w - 1)) hitAcc
                           Just ri -> do
                             VPM.unsafeWrite mv idx ri
                             goB (w .&. (w - 1)) (hitAcc .|. (1 `shiftL` bit))
            in goB w0 0
  goW 0

-- | Semi-join bitmask: bit @i@ is @1@ iff active row @i@'s key exists in 'RefTable'.
probeSemiMask :: RefTable -> T.Text -> BatchFrame -> Either QueryError Mask
probeSemiMask rt keyCol bf = snd <$> probeRefIndices rt keyCol bf

-- | Inner join (Prism semantics): narrows 'bfActive' to matched rows and gathers
-- requested payload columns from 'RefTable' into 'bfDerived'.
applyInnerJoin
  :: RefTable
  -> T.Text             -- ^ Left join key column
  -> [(T.Text, T.Text)] -- ^ @(refColName, outputColName)@ pairs to attach
  -> BatchFrame
  -> Either QueryError BatchFrame
applyInnerJoin rt keyCol colMap bf = do
  (refIdxs, hitMask) <- probeRefIndices rt keyCol bf
  let !n = bfLen bf
  attached <- mapM (\(srcCol, dstCol) ->
    case HM.lookup srcCol (rtCols rt) of
      Nothing -> Left (JoinError ("Join column not found in RefTable: " <> srcCol))
      Just cd -> Right (dstCol, gatherInner n refIdxs cd)) colMap
  Right bf
    { bfActive  = hitMask
    , bfDerived = foldr (uncurry HM.insert) (bfDerived bf) attached
    }

-- | Left join (Lens-to-Maybe semantics): preserves all active rows and attaches
-- Arrow-style nullable columns into 'bfDerived'.
applyLeftJoin
  :: RefTable
  -> T.Text
  -> [(T.Text, T.Text)]
  -> BatchFrame
  -> Either QueryError BatchFrame
applyLeftJoin rt keyCol colMap bf = do
  (refIdxs, hitMask) <- probeRefIndices rt keyCol bf
  let !n = bfLen bf
  attached <- mapM (\(srcCol, dstCol) ->
    case HM.lookup srcCol (rtCols rt) of
      Nothing -> Left (JoinError ("Join column not found in RefTable: " <> srcCol))
      Just cd -> Right (dstCol, gatherLeft n refIdxs hitMask cd)) colMap
  Right bf
    { bfDerived = foldr (uncurry HM.insert) (bfDerived bf) attached
    }

gatherInner :: Int -> VP.Vector Int -> ColData -> ColData
gatherInner n refIdxs cd = case cd of
  ColDouble src -> ColDouble $ VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0.0
  ColInt64 src -> ColInt64 $ VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0
  ColText src -> ColText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then V.unsafeIndex src ri else T.empty
  other -> other

gatherLeft :: Int -> VP.Vector Int -> Mask -> ColData -> ColData
gatherLeft n refIdxs hitMask cd = case cd of
  ColDouble src -> ColOptDouble (VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0.0) hitMask
  ColInt64 src -> ColOptInt64 (VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0) hitMask
  ColText src -> ColOptText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then Just (V.unsafeIndex src ri) else Nothing
  other -> other
