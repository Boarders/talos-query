{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE UnboxedSums #-}
{-# LANGUAGE UnboxedTuples #-}

-- | 4,096-row columnar batch representation ('BatchFrame') with late
-- materialization and packed bitmask selection ('Mask').
--
-- Unifies three backing sources behind one vectorized columnar engine:
--
-- * 'CsvBatchSource': zero-copy slice of rows from @talos-csv@'s 'PaddedBuffer'
--   + 'CsvIndex'. Predicates evaluate directly on raw @ByteArray#@ slices
--   across active bits of 'bfActive' via @TZCNT@, producing 512-byte 'Mask's
--   with zero 'T.Text' allocation.
-- * 'NdjsonBatchSource': slice of documents from @talos@'s single-scan
--   'StructuralIndex', decoding only requested fields/paths into dense arrays.
-- * 'MemBatchSource': pure in-memory columnar table (ideal for testing & small
--   computed tables).
module Talos.Query.Batch
  ( -- * Batch sizing & column storage
    defaultBatchSize
  , ColData(..)
  , BatchSource(..)
  , BatchFrame(..)
  , mkBatchFrame
  , attachBatchMemo
  , zoomBatchFrame
  , batchHeaders
    -- * Constructing batches from CSV, NDJSON, and memory
  , csvToBatches
  , ndjsonToBatches
  , memBatch
    -- * Masked column extraction (late materialization — only active bits!)
  , readColDouble
  , readColInt64
  , readColWord8
  , readColWord32
  , readColText
  , readColBool
  , readColOptDouble
  , readColOptInt64
  , readColOptText
  , readJsonPathDouble
  , readJsonPathInt64
  , readJsonPathText
  , readJsonPathBool
    -- * Fast raw-byte predicate -> Mask evaluation (zero Text allocation!)
  , CmpOp(..)
  , evalEqTextMask
  , evalInTextMask
  , evalPrefixTextMask
  , evalNonEmptyMask
  , evalInt64Mask
  , evalInt64MaskCaching
  , evalInt64CmpMask
  , evalInt64CmpMaskCaching
  , evalInt64VecCmp
  , evalInt64BinCmp
  , evalDoubleMask
  , evalDoubleCmpMask
  , evalDoubleVecCmp
  , evalDoubleBinCmp
  , evalWord8CmpMask
  , evalWord8VecCmp
  , evalWord8BinCmp
  , evalWord32CmpMask
  , evalWord32VecCmp
  , evalWord32BinCmp
  , evalBoolMask
    -- * Raw CSV cell formatting (for zero-copy pass-through setters!)
  , csvRowRawCell
  , csvCellTextAt
  , csvColIndexOf
  ) where

import Control.Monad.ST (runST)
import Data.Bits (countTrailingZeros, shiftL, (.&.), (.|.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Short as SBS
import qualified Data.HashMap.Strict as HM
import Data.Int (Int32, Int64)
import qualified Data.Talos.Decode as JsonD
import qualified Data.Talos.Error as JsonE
import qualified Data.Talos.Internal.Buffer as JBuf
import qualified Data.Talos.Internal.Scan as JScan
import qualified Data.Talos.OnDemand as JOD
import qualified Data.Talos.Query as JQ
import qualified Data.Talos.Csv.Error as CsvE
import qualified Data.Talos.Csv.Internal.Buffer as CBuf
import Data.Talos.Csv.Internal.Field
  ( decodeFieldText#, eqSliceShort#, hasPrefixSliceShort#, isNullSlice#
  , prepareField#
  )
import Data.Talos.Csv.Internal.Number
  ( parseBoolSlice#, parseDoubleSlice#, parseInt64Slice# )
import qualified Data.Talos.Csv.Internal.Scan as CScan
import qualified Data.Talos.Csv.OnDemand as COD
import qualified Data.Talos.Csv.Options as COpts
import Talos.Query.Error (QueryError(..))
import Talos.Query.Mask
  ( Mask(..), cmpDoubleEq, cmpInt64Eq, maskAnd, maskCmpWord8Eq, maskCmpWord8Ge
  , maskCmpWord8Gt, maskCmpWord8Le, maskCmpWord8Lt, maskCmpWord8Ne
  , maskCmpWord32Eq, maskCmpWord32Ge, maskCmpWord32Gt, maskCmpWord32Le
  , maskCmpWord32Lt, maskCmpWord32Ne, maskFalse, maskNot, maskTest, maskTrue
  , wordCountFor
  )
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word8, Word32, Word64)
import GHC.Exts
import GHC.Int (Int32(..), Int64(..))
import Talos.Query.FastCsv
  ( ProjChunk(..), decodeTextAddr#, eqAddrShort#, hasPrefixAddrShort#
  , isNullAddr#, parseBoolAddr#, parseDoubleAddr#, parseInt64Addr#
  )

-- | Default columnar batch size: 4,096 rows = 64 x Word64 = 512 bytes per 'Mask',
-- 32 KB per unboxed 'Double'/'Int64' column (L1/L2 cache resident!).
defaultBatchSize :: Int
defaultBatchSize = 4096

-- | Dense columnar payload for materialized or derived columns.
data ColData
  = ColDouble    !(VP.Vector Double)
  | ColInt64     !(VP.Vector Int64)
  | ColWord8     !(VP.Vector Word8)
  | ColWord32    !(VP.Vector Word32)
  | ColText      !(V.Vector T.Text)
  | ColBool      !Mask
  | ColOptDouble !(VP.Vector Double) !Mask -- ^ Arrow-style values + validity bitmap
  | ColOptInt64  !(VP.Vector Int64)  !Mask
  | ColOptText   !(V.Vector (Maybe T.Text))
  deriving (Show, Eq)

-- | Underlying format-specific backing store for a 'BatchFrame'.
data BatchSource
  = CsvBatchSource
      { cbsOpts    :: !COpts.CsvOptions
      , cbsBuf     :: !CBuf.PaddedBuffer
      , cbsIdx     :: !CScan.CsvIndex
      , cbsHeader  :: !COD.HeaderMap
      , cbsRowIdxs :: !(VP.Vector Int) -- ^ 0-based row indices into 'cbsIdx'
      }
  | CsvProjSource !ProjChunk
  | NdjsonBatchSource
      { nbsBuf       :: !JBuf.PaddedBuffer
      , nbsIdx       :: !JScan.StructuralIndex
      , nbsDocStarts :: !(VP.Vector Int) -- ^ token indices of each JSON doc in 'nbsIdx'
      }
  | MemBatchSource
      { mbsHeaders :: ![T.Text]
      , mbsCols    :: !(HM.HashMap T.Text ColData)
      }

-- | Pure lazy per-batch memoization table (exploits GHC thunk sharing so a column
-- read multiple times by an 'Applicative' 'Sink' or 'GroupAgg' is parsed ONLY ONCE!).
data BatchMemo = BatchMemo
  { bmDoubles :: !(HM.HashMap T.Text (Either QueryError (VP.Vector Double)))
  , bmInt64s  :: !(HM.HashMap T.Text (Either QueryError (VP.Vector Int64)))
  }

-- | One 4,096-row vectorized batch flowing through the query pipeline.
data BatchFrame = BatchFrame
  { bfLen        :: !Int
  , bfActive     :: !Mask
  , bfSource     :: !BatchSource
  , bfDerived    :: !(HM.HashMap T.Text ColData)
  , bfDropped    :: !(HM.HashMap T.Text ())
  , bfJsonPrefix :: ![T.Text] -- ^ Active JSON object focus prefix (empty outside 'zoom')
  , bfMemo       :: !(Maybe BatchMemo)
  }

-- | Construct a fresh 'BatchFrame' with all rows active and empty overlays.
{-# INLINE mkBatchFrame #-}
mkBatchFrame :: Int -> BatchSource -> BatchFrame
mkBatchFrame n src = BatchFrame n (maskTrue n) src HM.empty HM.empty [] Nothing

-- | Attach lazy per-column memoization thunks for the current active mask.
-- Columns never requested are never forced; columns read multiple times (e.g.
-- @#price@ in both @vwap@ and @rate (#price .> 300)@) are parsed ONCE!
attachBatchMemo :: BatchFrame -> BatchFrame
attachBatchMemo bf = case bfSource bf of
  CsvProjSource (ProjChunk _ _ colMap _ _ _ _) ->
    let !bfRaw = bf { bfMemo = Nothing }
        !mD = HM.mapWithKey (\k _ -> readColDouble k bfRaw) colMap
        !mI = HM.mapWithKey (\k _ -> readColInt64  k bfRaw) colMap
    in bf { bfMemo = Just (BatchMemo mD mI) }
  CsvBatchSource _ _ _ hm _ ->
    let !bfRaw = bf { bfMemo = Nothing }
        !cols  = V.toList (COD.headerColumns hm)
        !mD    = HM.fromList [(k, readColDouble k bfRaw) | k <- cols]
        !mI    = HM.fromList [(k, readColInt64  k bfRaw) | k <- cols]
    in bf { bfMemo = Just (BatchMemo mD mI) }
  _ -> bf

-- | Focus a 'BatchFrame' into a nested JSON object field (used by @zoom #col@).
{-# INLINE zoomBatchFrame #-}
zoomBatchFrame :: T.Text -> BatchFrame -> BatchFrame
zoomBatchFrame seg bf = bf { bfJsonPrefix = bfJsonPrefix bf ++ [seg], bfDerived = HM.empty, bfMemo = Nothing }

-- | Return the ordered column names of a 'BatchFrame' (excluding dropped columns,
-- appending newly added derived columns).
batchHeaders :: BatchFrame -> [T.Text]
batchHeaders bf =
  let base = case bfSource bf of
        CsvBatchSource _ _ _ hm _ -> V.toList (COD.headerColumns hm)
        CsvProjSource pc          -> HM.keys (pcColMap pc)
        NdjsonBatchSource{}       -> []
        MemBatchSource hs _       -> hs
      kept = filter (\h -> not (HM.member h (bfDropped bf))) base
      baseSet = HM.fromList [(h, ()) | h <- base]
      added = [k | k <- HM.keys (bfDerived bf), not (HM.member k baseSet), not (HM.member k (bfDropped bf))]
  in kept ++ added

-- | Build an in-memory 'BatchFrame' from a list of named columns (for tests / REPL).
memBatch :: Int -> [(T.Text, ColData)] -> BatchFrame
memBatch n cols = BatchFrame
  { bfLen        = n
  , bfActive     = maskTrue n
  , bfSource     = MemBatchSource (map fst cols) (HM.fromList cols)
  , bfDerived    = HM.empty
  , bfDropped    = HM.empty
  , bfJsonPrefix = []
  , bfMemo       = Nothing
  }

--------------------------------------------------------------------------------
-- Chunking CSV & NDJSON into 4,096-row BatchFrames
--------------------------------------------------------------------------------

-- | Index a CSV 'BS.ByteString' once via Stage 1 SIMD and partition its data
-- rows into 4,096-row 'BatchFrame's.
csvToBatches :: COpts.CsvOptions -> Int -> BS.ByteString -> Either QueryError [BatchFrame]
csvToBatches opts bSize bs =
  let !pb@(CBuf.PaddedBuffer ba (I# rawLen#) _) = CBuf.fromByteStringRaw (COpts.csvStripUtf8Bom opts) bs
  in case CScan.indexCsvBuffer CScan.defaultBackend (CScan.scanConfigFromOptions True opts) pb of
       Left err -> Left (CsvSourceError (CsvE.ScanFailure err))
       Right idx@(CScan.CsvIndex dOffs _ rowEnds (I# nRows#) _) ->
         case COD.findFirstDataRow opts pb idx 0 of
           Nothing -> Left (CsvSourceError CsvE.MissingHeader)
           Just hdrRow ->
             case COD.parseHeaderRow opts pb idx hdrRow of
               Left err -> Left (CsvSourceError err)
               Right hm ->
                 let !startRow = hdrRow + 1
                     -- Collect all non-skipped row indices into a flat unboxed vector
                     !allRows = collectDataRows opts ba dOffs rowEnds rawLen# startRow (I# nRows#)
                     !total   = VP.length allRows
                     !step    = max 1 bSize
                     mkBatches !off
                       | off >= total = []
                       | otherwise =
                           let !len  = min step (total - off)
                               !slice = VP.slice off len allRows
                               !src   = CsvBatchSource opts pb idx hm slice
                               !bf    = mkBatchFrame len src
                           in bf : mkBatches (off + len)
                 in Right (mkBatches 0)

collectDataRows
  :: COpts.CsvOptions
  -> ByteArray#
  -> ByteArray#
  -> ByteArray#
  -> Int#
  -> Int
  -> Int
  -> VP.Vector Int
collectDataRows opts ba dOffs rowEnds rawLen# startRow nRows
  | startRow >= nRows = VP.empty
  | otherwise =
      -- Fast path: when skipBlankLines is False and commentChar is Nothing, every row is kept!
      if not (COpts.csvSkipBlankLines opts) && COpts.csvCommentChar opts == Nothing
        then VP.generate (nRows - startRow) (+ startRow)
        else runST $ do
          let !cap = nRows - startRow
          mv <- VPM.unsafeNew cap
          let go !r !o
                | r >= nRows = VP.unsafeFreeze (VPM.unsafeSlice 0 o mv)
                | otherwise  =
                    let !(I# r#) = r
                        !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                    in if COD.isSkippedRow# opts ba dOffs dS# nC# rawLen#
                         then go (r + 1) o
                         else do
                           VPM.unsafeWrite mv o r
                           go (r + 1) (o + 1)
          go startRow 0

-- | Index an NDJSON 'BS.ByteString' once via @talos@'s Stage 1 SIMD scanner
-- and partition its documents into 4,096-row 'BatchFrame's.
ndjsonToBatches :: Int -> BS.ByteString -> Either QueryError [BatchFrame]
ndjsonToBatches bSize bs
  | BS.null bs = Right []
  | otherwise  =
      let !pb = JBuf.fromByteString bs
      in case JScan.indexBuffer JScan.defaultBackend pb of
           Left JsonE.EmptyInput -> Right []
           Left err              -> Left (JsonSourceError (JsonE.ScanFailure err))
           Right idx@(JScan.StructuralIndex _ total) ->
             case collectNdjsonDocStarts pb idx total of
               Left err -> Left (JsonSourceError err)
               Right docStarts ->
                 let !nDocs = VP.length docStarts
                     !step  = max 1 bSize
                     mkBatches !off
                       | off >= nDocs = []
                       | otherwise =
                           let !len   = min step (nDocs - off)
                               !slice = VP.slice off len docStarts
                               !src   = NdjsonBatchSource pb idx slice
                               !bf    = mkBatchFrame len src
                           in bf : mkBatches (off + len)
                 in Right (mkBatches 0)

decodeJsonCell :: JOD.Decoder a -> BS.ByteString -> Either JsonE.JsonError a
decodeJsonCell dec jbs =
  let !pb = JBuf.fromByteString jbs
  in case JScan.indexBuffer JScan.defaultBackend pb of
       Left err  -> Left (JsonE.ScanFailure err)
       Right idx -> snd <$> JOD.runDecoderAt JOD.defaultMaxDepth pb idx 0 dec

-- | Walk top-level JSON documents in one pass using @talos@'s 'skipValue',
-- recording each document's starting structural token index.
collectNdjsonDocStarts
  :: JBuf.PaddedBuffer
  -> JScan.StructuralIndex
  -> Int
  -> Either JsonE.JsonError (VP.Vector Int)
collectNdjsonDocStarts pb idx total = go 0 []
  where
    go !tok !acc
      | tok >= total = Right (VP.fromList (reverse acc))
      | otherwise    =
          case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok JOD.skipValue of
            Left err          -> Left err
            Right (nextTok, _) -> go nextTok (tok : acc)

--------------------------------------------------------------------------------
-- CSV column index helper
--------------------------------------------------------------------------------

{-# INLINE csvColIndexOf #-}
csvColIndexOf :: COD.HeaderMap -> T.Text -> Either QueryError Int
csvColIndexOf hm name =
  case COD.lookupHeader hm name of
    Nothing  -> Left (MissingField name)
    Just idx -> Right idx

-- | Look up raw cell bytes for a CSV row (used by zero-copy pass-through setters).
{-# INLINE csvRowRawCell #-}
csvRowRawCell :: BatchSource -> Int -> Int -> BS.ByteString
csvRowRawCell (CsvBatchSource _ pb@(CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ _) _ rowIdxs) rowInBatch (I# colIdx#) =
  let !(I# r#) = VP.unsafeIndex rowIdxs rowInBatch
      !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
  in if isTrue# (colIdx# <# 0#) || isTrue# (colIdx# >=# nC#)
       then BS.empty
       else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
            in CBuf.sliceToByteString pb (I# s#) (I# e#)
csvRowRawCell _ _ _ = BS.empty

-- | Decode a single CSV cell as 'T.Text' at @(rowInBatch, colIdx)@.
{-# INLINE csvCellTextAt #-}
csvCellTextAt :: BatchSource -> Int -> Int -> Either QueryError T.Text
csvCellTextAt (CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) _ rowIdxs) rowInBatch (I# colIdx#) =
  let !(I# r#) = VP.unsafeIndex rowIdxs rowInBatch
      !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
      !hq# = if hasQ then 1# else 0#
  in if isTrue# (colIdx# <# 0#) || isTrue# (colIdx# >=# nC#)
       then Right T.empty
       else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
            in case decodeFieldText# ba s# e# hq# opts of
                 (# err | #) -> Left (CsvSourceError err)
                 (# | t #)   -> Right t
csvCellTextAt _ _ _ = Right T.empty

--------------------------------------------------------------------------------
-- Fast Raw-Byte Predicate -> Mask Evaluation (walks ONLY active bits via TZCNT!)
--------------------------------------------------------------------------------

-- | Evaluate @col == target@ across active rows of a 'BatchFrame', returning a
-- sub-mask of 'bfActive'. Zero 'T.Text' allocation on CSV sources!
evalEqTextMask :: T.Text -> T.Text -> BatchFrame -> Either QueryError Mask
evalEqTextMask colName target bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColText tv) -> Right (evalTextVecMask (== target) (bfActive bf) tv)
    Just (ColOptText tv) -> Right (evalOptTextVecMask (== target) (bfActive bf) tv)
    Just _ -> Left (TypeMismatch colName "Expected Text column")
    Nothing | not (null (bfJsonPrefix bf)) -> do
      tv <- readJsonPathText (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
      Right (evalTextVecMask (== target) (bfActive bf) tv)
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !shortTgt = SBS.toShort (TE.encodeUtf8 target)
            !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        Right $ Mask n $ VP.generate nw $ \wIdx ->
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex activeWs wIdx
              go !w !acc
                | w == 0    = acc
                | otherwise =
                    let !bit = countTrailingZeros w
                        !(I# r#) = VP.unsafeIndex rowIdxs (base + bit)
                        !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                        !hit =
                          if isTrue# (colIdx# >=# nC#)
                            then False
                            else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                 in eqSliceShort# shortTgt ba s# e# hq# opts
                        !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                    in go (w .&. (w - 1)) acc'
          in go w0 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff  = slot * stride
                !shortTgt = SBS.toShort (TE.encodeUtf8 target)
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in Right $ Mask n $ VP.generate nw $ \wIdx ->
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     go !w !acc
                       | w == 0    = acc
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !off = slotOff + base + bit
                               !(I32# s32#) = VP.unsafeIndex starts off
                               !(I32# e32#) = VP.unsafeIndex ends   off
                               !hit = eqAddrShort# shortTgt base# (int32ToInt# s32#) (int32ToInt# e32#)
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      NdjsonBatchSource pb idx docStarts -> do
        tv <- extractNdjsonText [colName] (bfActive bf) pb idx docStarts
        Right (evalTextVecMask (== target) (bfActive bf) tv)
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing            -> Left (MissingField colName)
        Just (ColText tv)  -> Right (evalTextVecMask (== target) (bfActive bf) tv)
        Just _             -> Left (TypeMismatch colName "Expected Text column")

-- | Evaluate @col `elem` targets@ across active rows with zero 'T.Text' allocation on CSV.
evalInTextMask :: T.Text -> [T.Text] -> BatchFrame -> Either QueryError Mask
evalInTextMask colName targets bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColText tv)    -> Right (evalTextVecMask (`elem` targets) (bfActive bf) tv)
    Just (ColOptText tv) -> Right (evalOptTextVecMask (`elem` targets) (bfActive bf) tv)
    Just _               -> Left (TypeMismatch colName "Expected Text column")
    Nothing | not (null (bfJsonPrefix bf)) -> do
      tv <- readJsonPathText (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
      Right (evalTextVecMask (`elem` targets) (bfActive bf) tv)
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !shortTgts = map (SBS.toShort . TE.encodeUtf8) targets
            !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
            matchAny _ _ _ []     = False
            matchAny ba# s# e# (t:ts) = eqSliceShort# t ba# s# e# hq# opts || matchAny ba# s# e# ts
        Right $ Mask n $ VP.generate nw $ \wIdx ->
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex activeWs wIdx
              go !w !acc
                | w == 0    = acc
                | otherwise =
                    let !bit = countTrailingZeros w
                        !(I# r#) = VP.unsafeIndex rowIdxs (base + bit)
                        !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                        !hit =
                          if isTrue# (colIdx# >=# nC#)
                            then False
                            else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                 in matchAny ba s# e# shortTgts
                        !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                    in go (w .&. (w - 1)) acc'
          in go w0 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff   = slot * stride
                !shortTgts = map (SBS.toShort . TE.encodeUtf8) targets
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
                matchAny _ _ [] = False
                matchAny s# e# (t:ts) = eqAddrShort# t base# s# e# || matchAny s# e# ts
            in Right $ Mask n $ VP.generate nw $ \wIdx ->
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     go !w !acc
                       | w == 0    = acc
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !off = slotOff + base + bit
                               !(I32# s32#) = VP.unsafeIndex starts off
                               !(I32# e32#) = VP.unsafeIndex ends   off
                               !hit = matchAny (int32ToInt# s32#) (int32ToInt# e32#) shortTgts
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      NdjsonBatchSource pb idx docStarts -> do
        tv <- extractNdjsonText [colName] (bfActive bf) pb idx docStarts
        Right (evalTextVecMask (`elem` targets) (bfActive bf) tv)
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing           -> Left (MissingField colName)
        Just (ColText tv) -> Right (evalTextVecMask (`elem` targets) (bfActive bf) tv)
        Just _            -> Left (TypeMismatch colName "Expected Text column")

-- | Evaluate @prefix `T.isPrefixOf` col@ with zero 'T.Text' allocation on CSV.
evalPrefixTextMask :: T.Text -> T.Text -> BatchFrame -> Either QueryError Mask
evalPrefixTextMask colName pfx bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColText tv)    -> Right (evalTextVecMask (pfx `T.isPrefixOf`) (bfActive bf) tv)
    Just (ColOptText tv) -> Right (evalOptTextVecMask (pfx `T.isPrefixOf`) (bfActive bf) tv)
    Just _               -> Left (TypeMismatch colName "Expected Text column")
    Nothing | not (null (bfJsonPrefix bf)) -> do
      tv <- readJsonPathText (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
      Right (evalTextVecMask (pfx `T.isPrefixOf`) (bfActive bf) tv)
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !shortPfx = SBS.toShort (TE.encodeUtf8 pfx)
            !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        Right $ Mask n $ VP.generate nw $ \wIdx ->
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex activeWs wIdx
              go !w !acc
                | w == 0    = acc
                | otherwise =
                    let !bit = countTrailingZeros w
                        !(I# r#) = VP.unsafeIndex rowIdxs (base + bit)
                        !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                        !hit =
                          if isTrue# (colIdx# >=# nC#)
                            then False
                            else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                 in hasPrefixSliceShort# shortPfx ba s# e# hq# opts
                        !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                    in go (w .&. (w - 1)) acc'
          in go w0 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff  = slot * stride
                !shortPfx = SBS.toShort (TE.encodeUtf8 pfx)
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in Right $ Mask n $ VP.generate nw $ \wIdx ->
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     go !w !acc
                       | w == 0    = acc
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !off = slotOff + base + bit
                               !(I32# s32#) = VP.unsafeIndex starts off
                               !(I32# e32#) = VP.unsafeIndex ends   off
                               !hit = hasPrefixAddrShort# shortPfx base# (int32ToInt# s32#) (int32ToInt# e32#)
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      NdjsonBatchSource pb idx docStarts -> do
        tv <- extractNdjsonText [colName] (bfActive bf) pb idx docStarts
        Right (evalTextVecMask (pfx `T.isPrefixOf`) (bfActive bf) tv)
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing           -> Left (MissingField colName)
        Just (ColText tv) -> Right (evalTextVecMask (pfx `T.isPrefixOf`) (bfActive bf) tv)
        Just _            -> Left (TypeMismatch colName "Expected Text column")

-- | Evaluate non-null / non-empty check across active rows.
evalNonEmptyMask :: T.Text -> BatchFrame -> Either QueryError Mask
evalNonEmptyMask colName bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColOptDouble _ v) -> Right (maskAnd (bfActive bf) v)
    Just (ColOptInt64  _ v) -> Right (maskAnd (bfActive bf) v)
    Just (ColOptText tv)    -> Right (evalMaybeVecMask (bfActive bf) tv)
    Just (ColText tv)       -> Right (evalTextVecMask (not . T.null) (bfActive bf) tv)
    Just _                  -> Right (bfActive bf)
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs ->
        case COD.lookupHeader hm colName of
          Nothing -> Right (maskFalse (bfLen bf))
          Just (I# colIdx#) ->
            let !hq# = if hasQ then 1# else 0#
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in Right $ Mask n $ VP.generate nw $ \wIdx ->
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     go !w !acc
                       | w == 0    = acc
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !(I# r#) = VP.unsafeIndex rowIdxs (base + bit)
                               !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                               !hit =
                                 if isTrue# (colIdx# >=# nC#)
                                   then False
                                   else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                        in not (isNullSlice# ba s# e# hq# opts)
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Right (maskFalse (bfLen bf))
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in Right $ Mask n $ VP.generate nw $ \wIdx ->
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     go !w !acc
                       | w == 0    = acc
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !off = slotOff + base + bit
                               !(I32# s32#) = VP.unsafeIndex starts off
                               !(I32# e32#) = VP.unsafeIndex ends   off
                               !hit = not (isNullAddr# base# (int32ToInt# s32#) (int32ToInt# e32#))
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      NdjsonBatchSource pb idx docStarts -> do
        tv <- extractNdjsonOptText [colName] (bfActive bf) pb idx docStarts
        Right (evalMaybeVecMask (bfActive bf) tv)
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing                 -> Right (maskFalse (bfLen bf))
        Just (ColOptDouble _ v) -> Right (maskAnd (bfActive bf) v)
        Just (ColOptInt64  _ v) -> Right (maskAnd (bfActive bf) v)
        Just (ColOptText tv)    -> Right (evalMaybeVecMask (bfActive bf) tv)
        Just (ColText tv)       -> Right (evalTextVecMask (not . T.null) (bfActive bf) tv)
        Just _                  -> Right (bfActive bf)

-- | Evaluate an @Int64 -> Bool@ predicate on a direct column while simultaneously
-- caching the parsed 'VP.Vector Int64' (avoiding double-parsing when downstream
-- sinks like 'vwap' or 'sumInt64Of' aggregate the same filtered column!).
evalInt64MaskCaching :: T.Text -> (Int64 -> Bool) -> BatchFrame -> Either QueryError (Mask, Maybe (VP.Vector Int64))
evalInt64MaskCaching colName p bf =
  case HM.lookup colName (bfDerived bf) of
    Just _  -> (\m -> (m, Nothing)) <$> evalInt64Mask colName p bf
    Nothing -> case bfSource bf of
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in Right $ runST $ do
                 mv <- VPM.unsafeNew n
                 mw <- VPM.replicate nw (0 :: Word64)
                 let goW !wIdx
                       | wIdx >= nw = do
                           v  <- VP.unsafeFreeze mv
                           ws <- VP.unsafeFreeze mw
                           pure (Mask n ws, Just v)
                       | otherwise =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w !acc
                                 | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1)
                                 | otherwise = do
                                     let !bit = countTrailingZeros w
                                         !idx = base + bit
                                         !off = slotOff + idx
                                         !(I32# s32#) = VP.unsafeIndex starts off
                                         !(I32# e32#) = VP.unsafeIndex ends   off
                                     case parseInt64Addr# base# (int32ToInt# s32#) (int32ToInt# e32#) of
                                       (# _ | #) -> goB (w .&. (w - 1)) acc
                                       (# | i# #) -> do
                                         let !val = I64# i#
                                         VPM.unsafeWrite mv idx val
                                         let !acc' = if p val then acc .|. (1 `shiftL` bit) else acc
                                         goB (w .&. (w - 1)) acc'
                           in goB w0 0
                 goW 0
      _ -> (\m -> (m, Nothing)) <$> evalInt64Mask colName p bf

-- | Evaluate an @Int64 -> Bool@ predicate directly on raw CSV bytes across
-- active bits (zero intermediate 'VP.Vector' allocation!).
{-# INLINE evalInt64Mask #-}
evalInt64Mask :: T.Text -> (Int64 -> Bool) -> BatchFrame -> Either QueryError Mask
evalInt64Mask colName p bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColInt64 v) -> Right (evalPrimVecMask p (bfActive bf) v)
    Just (ColOptInt64 v valid) -> Right (evalPrimVecMask p (maskAnd (bfActive bf) valid) v)
    Just _ -> Left (TypeMismatch colName "Expected Int64 column")
    Nothing | not (null (bfJsonPrefix bf)) -> do
      v <- readJsonPathInt64 (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
      Right (evalPrimVecMask p (bfActive bf) v)
    Nothing | Just memo <- bfMemo bf, Just ev <- HM.lookup colName (bmInt64s memo) -> do
      v <- ev
      Right (evalPrimVecMask p (bfActive bf) v)
    Nothing -> case bfSource bf of
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in Right $ Mask n $ VP.generate nw $ \wIdx ->
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     go !w !acc
                       | w == 0    = acc
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !off = slotOff + base + bit
                               !(I32# s32#) = VP.unsafeIndex starts off
                               !(I32# e32#) = VP.unsafeIndex ends   off
                               !hit = case parseInt64Addr# base# (int32ToInt# s32#) (int32ToInt# e32#) of
                                        (# _ | #)  -> False
                                        (# | i# #) -> p (I64# i#)
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        Right $ Mask n $ VP.generate nw $ \wIdx ->
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex activeWs wIdx
              go !w !acc
                | w == 0    = acc
                | otherwise =
                    let !bit = countTrailingZeros w
                        !(I# r#) = VP.unsafeIndex rowIdxs (base + bit)
                        !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                        !hit =
                          if isTrue# (colIdx# >=# nC#)
                            then False
                            else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                 in case prepareField# ba s# e# hq# opts of
                                      (# _ | #) -> False
                                      (# | (# inS, inE, _, hasEsc #) #) ->
                                        if isTrue# (hasEsc /=# 0#)
                                          then False
                                          else case parseInt64Slice# ba inS inE of
                                            (# _ | #)  -> False
                                            (# | i# #) -> p (I64# i#)
                        !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                    in go (w .&. (w - 1)) acc'
          in go w0 0
      NdjsonBatchSource pb idx docStarts -> do
        v <- extractNdjsonInt64 [colName] (bfActive bf) pb idx docStarts
        Right (evalPrimVecMask p (bfActive bf) v)
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing           -> Left (MissingField colName)
        Just (ColInt64 v) -> Right (evalPrimVecMask p (bfActive bf) v)
        Just _            -> Left (TypeMismatch colName "Expected Int64 column")

-- | Evaluate a @Double -> Bool@ predicate directly on raw CSV bytes across
-- active bits (Eisel-Lemire directly on slice, zero intermediate array!).
{-# INLINE evalDoubleMask #-}
evalDoubleMask :: T.Text -> (Double -> Bool) -> BatchFrame -> Either QueryError Mask
evalDoubleMask colName p bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColDouble v) -> Right (evalPrimVecMask p (bfActive bf) v)
    Just (ColOptDouble v valid) -> Right (evalPrimVecMask p (maskAnd (bfActive bf) valid) v)
    Just _ -> Left (TypeMismatch colName "Expected Double column")
    Nothing | not (null (bfJsonPrefix bf)) -> do
      v <- readJsonPathDouble (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
      Right (evalPrimVecMask p (bfActive bf) v)
    Nothing | Just memo <- bfMemo bf, Just ev <- HM.lookup colName (bmDoubles memo) -> do
      v <- ev
      Right (evalPrimVecMask p (bfActive bf) v)
    Nothing -> case bfSource bf of
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in Right $ Mask n $ VP.generate nw $ \wIdx ->
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     go !w !acc
                       | w == 0    = acc
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !off = slotOff + base + bit
                               !(I32# s32#) = VP.unsafeIndex starts off
                               !(I32# e32#) = VP.unsafeIndex ends   off
                               !hit = case parseDoubleAddr# base# (int32ToInt# s32#) (int32ToInt# e32#) of
                                        (# _ | #)  -> False
                                        (# | d# #) -> p (D# d#)
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        Right $ Mask n $ VP.generate nw $ \wIdx ->
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex activeWs wIdx
              go !w !acc
                | w == 0    = acc
                | otherwise =
                    let !bit = countTrailingZeros w
                        !(I# r#) = VP.unsafeIndex rowIdxs (base + bit)
                        !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                        !hit =
                          if isTrue# (colIdx# >=# nC#)
                            then False
                            else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                 in case prepareField# ba s# e# hq# opts of
                                      (# _ | #) -> False
                                      (# | (# inS, inE, _, hasEsc #) #) ->
                                        if isTrue# (hasEsc /=# 0#)
                                          then False
                                          else case parseDoubleSlice# ba inS inE of
                                            (# _ | #)  -> False
                                            (# | d# #) -> p (D# d#)
                        !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                    in go (w .&. (w - 1)) acc'
          in go w0 0
      NdjsonBatchSource pb idx docStarts -> do
        v <- extractNdjsonDouble [colName] (bfActive bf) pb idx docStarts
        Right (evalPrimVecMask p (bfActive bf) v)
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing            -> Left (MissingField colName)
        Just (ColDouble v) -> Right (evalPrimVecMask p (bfActive bf) v)
        Just _             -> Left (TypeMismatch colName "Expected Double column")

-- | Evaluate a @Bool@ column as a 'Mask' across active bits.
evalBoolMask :: T.Text -> BatchFrame -> Either QueryError Mask
evalBoolMask colName bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColBool m) -> Right (maskAnd (bfActive bf) m)
    Just _           -> Left (TypeMismatch colName "Expected Bool column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      readJsonPathBool (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        Right $ Mask n $ VP.generate nw $ \wIdx ->
          let !base = wIdx `shiftL` 6
              !w0   = VP.unsafeIndex activeWs wIdx
              go !w !acc
                | w == 0    = acc
                | otherwise =
                    let !bit = countTrailingZeros w
                        !(I# r#) = VP.unsafeIndex rowIdxs (base + bit)
                        !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                        !hit =
                          if isTrue# (colIdx# >=# nC#)
                            then False
                            else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                 in case prepareField# ba s# e# hq# opts of
                                      (# _ | #) -> False
                                      (# | (# inS, inE, _, hasEsc #) #) ->
                                        if isTrue# (hasEsc /=# 0#)
                                          then False
                                          else case parseBoolSlice# ba inS inE of
                                            (# _ | #) -> False
                                            (# | b #) -> b
                        !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                    in go (w .&. (w - 1)) acc'
          in go w0 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in Right $ Mask n $ VP.generate nw $ \wIdx ->
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     go !w !acc
                       | w == 0    = acc
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !off = slotOff + base + bit
                               !(I32# s32#) = VP.unsafeIndex starts off
                               !(I32# e32#) = VP.unsafeIndex ends   off
                               !hit = case parseBoolAddr# base# (int32ToInt# s32#) (int32ToInt# e32#) of
                                        (# _ | #) -> False
                                        (# | b #) -> b
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      NdjsonBatchSource pb idx docStarts -> do
        m <- extractNdjsonBool [colName] (bfActive bf) pb idx docStarts
        Right (maskAnd (bfActive bf) m)
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing          -> Left (MissingField colName)
        Just (ColBool m) -> Right (maskAnd (bfActive bf) m)
        Just _           -> Left (TypeMismatch colName "Expected Bool column")

{-# INLINE evalTextVecMask #-}
evalTextVecMask :: (T.Text -> Bool) -> Mask -> V.Vector T.Text -> Mask
evalTextVecMask p (Mask n activeWs) tv =
  Mask n $ VP.generate (VP.length activeWs) $ \wIdx ->
    let !base = wIdx `shiftL` 6
        !w0   = VP.unsafeIndex activeWs wIdx
    in if w0 == 0
         then 0
         else if w0 == maxBound
           then
             let goDense !bit !acc
                   | bit >= 64 = acc
                   | otherwise =
                       let !b = if p (V.unsafeIndex tv (base + bit))
                                  then (1 :: Word64) `shiftL` bit
                                  else 0
                       in goDense (bit + 1) (acc .|. b)
             in goDense 0 0
           else
             let go !w !acc
                   | w == 0    = acc
                   | otherwise =
                       let !bit = countTrailingZeros w
                           !acc' = if p (V.unsafeIndex tv (base + bit))
                                     then acc .|. (1 `shiftL` bit)
                                     else acc
                       in go (w .&. (w - 1)) acc'
             in go w0 0

evalOptTextVecMask :: (T.Text -> Bool) -> Mask -> V.Vector (Maybe T.Text) -> Mask
evalOptTextVecMask p (Mask n activeWs) tv =
  Mask n $ VP.generate (VP.length activeWs) $ \wIdx ->
    let !base = wIdx `shiftL` 6
        !w0   = VP.unsafeIndex activeWs wIdx
        go !w !acc
          | w == 0    = acc
          | otherwise =
              let !bit = countTrailingZeros w
                  !hit = case V.unsafeIndex tv (base + bit) of
                           Just t  -> p t
                           Nothing -> False
                  !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
              in go (w .&. (w - 1)) acc'
    in go w0 0

evalMaybeVecMask :: Mask -> V.Vector (Maybe a) -> Mask
evalMaybeVecMask (Mask n activeWs) tv =
  Mask n $ VP.generate (VP.length activeWs) $ \wIdx ->
    let !base = wIdx `shiftL` 6
        !w0   = VP.unsafeIndex activeWs wIdx
        go !w !acc
          | w == 0    = acc
          | otherwise =
              let !bit = countTrailingZeros w
                  !acc' = case V.unsafeIndex tv (base + bit) of
                            Just _  -> acc .|. (1 `shiftL` bit)
                            Nothing -> acc
              in go (w .&. (w - 1)) acc'
    in go w0 0

-- | Structured scalar comparison operator for specialized zero-closure
-- vectorized filtering on 'MemBatchSource' and materialized columns.
data CmpOp = CmpEq | CmpNe | CmpLt | CmpLe | CmpGt | CmpGe
  deriving (Show, Eq)

{-# INLINE evalPrimVecMaskFast #-}
evalPrimVecMaskFast :: VP.Prim a => (a -> Bool) -> Mask -> VP.Vector a -> Mask
evalPrimVecMaskFast p (Mask n activeWs) v =
  Mask n $ VP.generate (VP.length activeWs) $ \wIdx ->
    let !base = wIdx `shiftL` 6
        !w0   = VP.unsafeIndex activeWs wIdx
    in if w0 == 0
         then 0
         else if w0 == maxBound
           then
             let goDense !bit !acc
                   | bit >= 64 = acc
                   | otherwise =
                       let !b = if p (VP.unsafeIndex v (base + bit))
                                  then (1 :: Word64) `shiftL` bit
                                  else 0
                       in goDense (bit + 1) (acc .|. b)
             in goDense 0 0
           else
             let go !w !acc
                   | w == 0    = acc
                   | otherwise =
                       let !bit = countTrailingZeros w
                           !acc' = if p (VP.unsafeIndex v (base + bit))
                                     then acc .|. (1 `shiftL` bit)
                                     else acc
                       in go (w .&. (w - 1)) acc'
             in go w0 0

-- | Specialized zero-closure 'Int64' vector comparison against a scalar literal.
evalInt64VecCmp :: CmpOp -> Int64 -> Mask -> VP.Vector Int64 -> Mask
evalInt64VecCmp op !t m v = case op of
  CmpEq -> evalPrimVecMaskFast (== t) m v
  CmpNe -> evalPrimVecMaskFast (/= t) m v
  CmpLt -> evalPrimVecMaskFast (<  t) m v
  CmpLe -> evalPrimVecMaskFast (<= t) m v
  CmpGt -> evalPrimVecMaskFast (>  t) m v
  CmpGe -> evalPrimVecMaskFast (>= t) m v

-- | Specialized zero-closure 'Double' vector comparison against a scalar literal.
evalDoubleVecCmp :: CmpOp -> Double -> Mask -> VP.Vector Double -> Mask
evalDoubleVecCmp op !t m v = case op of
  CmpEq -> evalPrimVecMaskFast (== t) m v
  CmpNe -> evalPrimVecMaskFast (/= t) m v
  CmpLt -> evalPrimVecMaskFast (<  t) m v
  CmpLe -> evalPrimVecMaskFast (<= t) m v
  CmpGt -> evalPrimVecMaskFast (>  t) m v
  CmpGe -> evalPrimVecMaskFast (>= t) m v

-- | 128-bit GHC SIMD ('Word8X16#') byte-column comparison against a scalar literal.
evalWord8VecCmp :: CmpOp -> Word8 -> Mask -> VP.Vector Word8 -> Mask
evalWord8VecCmp op !t m v = case op of
  CmpEq -> maskCmpWord8Eq t m v
  CmpNe -> maskCmpWord8Ne t m v
  CmpLt -> maskCmpWord8Lt t m v
  CmpLe -> maskCmpWord8Le t m v
  CmpGt -> maskCmpWord8Gt t m v
  CmpGe -> maskCmpWord8Ge t m v

-- | Specialized zero-closure column-vs-column comparison for primitive vectors.
{-# INLINE evalBinPrimVecMaskFast #-}
evalBinPrimVecMaskFast :: VP.Prim a => (a -> a -> Bool) -> Mask -> VP.Vector a -> VP.Vector a -> Mask
evalBinPrimVecMaskFast p (Mask n activeWs) v1 v2 =
  Mask n $ VP.generate (VP.length activeWs) $ \wIdx ->
    let !base = wIdx `shiftL` 6
        !w0   = VP.unsafeIndex activeWs wIdx
    in if w0 == 0
         then 0
         else if w0 == maxBound
           then
             let goDense !bit !acc
                   | bit >= 64 = acc
                   | otherwise =
                       let !idx = base + bit
                           !b   = if p (VP.unsafeIndex v1 idx) (VP.unsafeIndex v2 idx)
                                    then (1 :: Word64) `shiftL` bit
                                    else 0
                       in goDense (bit + 1) (acc .|. b)
             in goDense 0 0
           else
             let go !w !acc
                   | w == 0    = acc
                   | otherwise =
                       let !bit = countTrailingZeros w
                           !idx = base + bit
                           !acc' = if p (VP.unsafeIndex v1 idx) (VP.unsafeIndex v2 idx)
                                     then acc .|. (1 `shiftL` bit)
                                     else acc
                       in go (w .&. (w - 1)) acc'
             in go w0 0

evalInt64BinCmp :: CmpOp -> Mask -> VP.Vector Int64 -> VP.Vector Int64 -> Mask
evalInt64BinCmp op m v1 v2 = case op of
  CmpEq -> evalBinPrimVecMaskFast (==) m v1 v2
  CmpNe -> evalBinPrimVecMaskFast (/=) m v1 v2
  CmpLt -> evalBinPrimVecMaskFast (<)  m v1 v2
  CmpLe -> evalBinPrimVecMaskFast (<=) m v1 v2
  CmpGt -> evalBinPrimVecMaskFast (>)  m v1 v2
  CmpGe -> evalBinPrimVecMaskFast (>=) m v1 v2

evalDoubleBinCmp :: CmpOp -> Mask -> VP.Vector Double -> VP.Vector Double -> Mask
evalDoubleBinCmp op m v1 v2 = case op of
  CmpEq -> evalBinPrimVecMaskFast (==) m v1 v2
  CmpNe -> evalBinPrimVecMaskFast (/=) m v1 v2
  CmpLt -> evalBinPrimVecMaskFast (<)  m v1 v2
  CmpLe -> evalBinPrimVecMaskFast (<=) m v1 v2
  CmpGt -> evalBinPrimVecMaskFast (>)  m v1 v2
  CmpGe -> evalBinPrimVecMaskFast (>=) m v1 v2

evalWord8BinCmp :: CmpOp -> Mask -> VP.Vector Word8 -> VP.Vector Word8 -> Mask
evalWord8BinCmp op m v1 v2 = case op of
  CmpEq -> evalBinPrimVecMaskFast (==) m v1 v2
  CmpNe -> evalBinPrimVecMaskFast (/=) m v1 v2
  CmpLt -> evalBinPrimVecMaskFast (<)  m v1 v2
  CmpLe -> evalBinPrimVecMaskFast (<=) m v1 v2
  CmpGt -> evalBinPrimVecMaskFast (>)  m v1 v2
  CmpGe -> evalBinPrimVecMaskFast (>=) m v1 v2

-- | 128-bit GHC SIMD ('Word32X4#') unsigned 32-bit column comparison.
evalWord32VecCmp :: CmpOp -> Word32 -> Mask -> VP.Vector Word32 -> Mask
evalWord32VecCmp op !t m v = case op of
  CmpEq -> maskCmpWord32Eq t m v
  CmpNe -> maskCmpWord32Ne t m v
  CmpLt -> maskCmpWord32Lt t m v
  CmpLe -> maskCmpWord32Le t m v
  CmpGt -> maskCmpWord32Gt t m v
  CmpGe -> maskCmpWord32Ge t m v

evalWord32BinCmp :: CmpOp -> Mask -> VP.Vector Word32 -> VP.Vector Word32 -> Mask
evalWord32BinCmp op m v1 v2 = case op of
  CmpEq -> evalBinPrimVecMaskFast (==) m v1 v2
  CmpNe -> evalBinPrimVecMaskFast (/=) m v1 v2
  CmpLt -> evalBinPrimVecMaskFast (<)  m v1 v2
  CmpLe -> evalBinPrimVecMaskFast (<=) m v1 v2
  CmpGt -> evalBinPrimVecMaskFast (>)  m v1 v2
  CmpGe -> evalBinPrimVecMaskFast (>=) m v1 v2

-- | 128-bit SIMD 'Word32' column comparison mask evaluation.
evalWord32CmpMask :: T.Text -> CmpOp -> Word32 -> BatchFrame -> Either QueryError Mask
evalWord32CmpMask colName op !t bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColWord32 v) -> Right (evalWord32VecCmp op t (bfActive bf) v)
    Just _             -> Left (TypeMismatch colName "Expected Word32 column")
    Nothing -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing            -> Left (MissingField colName)
        Just (ColWord32 v) -> Right (evalWord32VecCmp op t (bfActive bf) v)
        Just _             -> Left (TypeMismatch colName "Expected Word32 column")
      _ -> Left (TypeMismatch colName "Word32 columns are supported on MemBatchSource / derived columns")

-- | Read a dense 'Word32' column from a 'BatchFrame'.
readColWord32 :: T.Text -> BatchFrame -> Either QueryError (VP.Vector Word32)
readColWord32 colName bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColWord32 v) -> Right v
    Just _             -> Left (TypeMismatch colName "Expected Word32 column")
    Nothing -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing            -> Left (MissingField colName)
        Just (ColWord32 v) -> Right v
        Just _             -> Left (TypeMismatch colName "Expected Word32 column")
      _ -> Left (TypeMismatch colName "Word32 columns are supported on MemBatchSource / derived columns")

-- | 128-bit SIMD 'Word8' column comparison mask evaluation.
evalWord8CmpMask :: T.Text -> CmpOp -> Word8 -> BatchFrame -> Either QueryError Mask
evalWord8CmpMask colName op !t bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColWord8 v) -> Right (evalWord8VecCmp op t (bfActive bf) v)
    Just _            -> Left (TypeMismatch colName "Expected Word8 column")
    Nothing -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing           -> Left (MissingField colName)
        Just (ColWord8 v) -> Right (evalWord8VecCmp op t (bfActive bf) v)
        Just _            -> Left (TypeMismatch colName "Expected Word8 column")
      _ -> Left (TypeMismatch colName "Word8 columns are supported on MemBatchSource / derived columns")

-- | Read a dense 'Word8' column from a 'BatchFrame'.
readColWord8 :: T.Text -> BatchFrame -> Either QueryError (VP.Vector Word8)
readColWord8 colName bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColWord8 v) -> Right v
    Just _            -> Left (TypeMismatch colName "Expected Word8 column")
    Nothing -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing           -> Left (MissingField colName)
        Just (ColWord8 v) -> Right v
        Just _            -> Left (TypeMismatch colName "Expected Word8 column")
      _ -> Left (TypeMismatch colName "Word8 columns are supported on MemBatchSource / derived columns")

-- | Specialized scalar 'Int64' comparison mask evaluation (zero closure calls
-- on 'MemBatchSource' / materialized columns, specializing CSV loops too).
evalInt64CmpMask :: T.Text -> CmpOp -> Int64 -> BatchFrame -> Either QueryError Mask
evalInt64CmpMask colName op !t bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColInt64 v)          -> Right (evalInt64VecCmp op t (bfActive bf) v)
    Just (ColOptInt64 v valid) -> Right (evalInt64VecCmp op t (maskAnd (bfActive bf) valid) v)
    Just _                     -> Left (TypeMismatch colName "Expected Int64 column")
    Nothing | not (null (bfJsonPrefix bf)) -> do
      v <- readJsonPathInt64 (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
      Right (evalInt64VecCmp op t (bfActive bf) v)
    Nothing | Just memo <- bfMemo bf, Just ev <- HM.lookup colName (bmInt64s memo) -> do
      v <- ev
      Right (evalInt64VecCmp op t (bfActive bf) v)
    Nothing -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing           -> Left (MissingField colName)
        Just (ColInt64 v) -> Right (evalInt64VecCmp op t (bfActive bf) v)
        Just _            -> Left (TypeMismatch colName "Expected Int64 column")
      NdjsonBatchSource pb idx docStarts -> do
        v <- extractNdjsonInt64 [colName] (bfActive bf) pb idx docStarts
        Right (evalInt64VecCmp op t (bfActive bf) v)
      _ -> case op of
        CmpEq -> evalInt64Mask colName (== t) bf
        CmpNe -> evalInt64Mask colName (/= t) bf
        CmpLt -> evalInt64Mask colName (<  t) bf
        CmpLe -> evalInt64Mask colName (<= t) bf
        CmpGt -> evalInt64Mask colName (>  t) bf
        CmpGe -> evalInt64Mask colName (>= t) bf

-- | Specialized caching variant of 'evalInt64CmpMask' for 'keep' stages.
evalInt64CmpMaskCaching
  :: T.Text -> CmpOp -> Int64 -> BatchFrame
  -> Either QueryError (Mask, Maybe (VP.Vector Int64))
evalInt64CmpMaskCaching colName op !t bf =
  case bfSource bf of
    MemBatchSource _ _ -> do
      m <- evalInt64CmpMask colName op t bf
      Right (m, Nothing)
    _ -> case HM.lookup colName (bfDerived bf) of
      Just _ -> do
        m <- evalInt64CmpMask colName op t bf
        Right (m, Nothing)
      Nothing -> case op of
        CmpEq -> evalInt64MaskCaching colName (== t) bf
        CmpNe -> evalInt64MaskCaching colName (/= t) bf
        CmpLt -> evalInt64MaskCaching colName (<  t) bf
        CmpLe -> evalInt64MaskCaching colName (<= t) bf
        CmpGt -> evalInt64MaskCaching colName (>  t) bf
        CmpGe -> evalInt64MaskCaching colName (>= t) bf

-- | Specialized scalar 'Double' comparison mask evaluation.
evalDoubleCmpMask :: T.Text -> CmpOp -> Double -> BatchFrame -> Either QueryError Mask
evalDoubleCmpMask colName op !t bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColDouble v)          -> Right (evalDoubleVecCmp op t (bfActive bf) v)
    Just (ColOptDouble v valid) -> Right (evalDoubleVecCmp op t (maskAnd (bfActive bf) valid) v)
    Just _                      -> Left (TypeMismatch colName "Expected Double column")
    Nothing | not (null (bfJsonPrefix bf)) -> do
      v <- readJsonPathDouble (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
      Right (evalDoubleVecCmp op t (bfActive bf) v)
    Nothing | Just memo <- bfMemo bf, Just ev <- HM.lookup colName (bmDoubles memo) -> do
      v <- ev
      Right (evalDoubleVecCmp op t (bfActive bf) v)
    Nothing -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing            -> Left (MissingField colName)
        Just (ColDouble v) -> Right (evalDoubleVecCmp op t (bfActive bf) v)
        Just _             -> Left (TypeMismatch colName "Expected Double column")
      NdjsonBatchSource pb idx docStarts -> do
        v <- extractNdjsonDouble [colName] (bfActive bf) pb idx docStarts
        Right (evalDoubleVecCmp op t (bfActive bf) v)
      _ -> case op of
        CmpEq -> evalDoubleMask colName (== t) bf
        CmpNe -> evalDoubleMask colName (/= t) bf
        CmpLt -> evalDoubleMask colName (<  t) bf
        CmpLe -> evalDoubleMask colName (<= t) bf
        CmpGt -> evalDoubleMask colName (>  t) bf
        CmpGe -> evalDoubleMask colName (>= t) bf

{-# INLINE evalPrimVecMask #-}
evalPrimVecMask :: VP.Prim a => (a -> Bool) -> Mask -> VP.Vector a -> Mask
evalPrimVecMask p (Mask n activeWs) v =
  Mask n $ VP.generate (VP.length activeWs) $ \wIdx ->
    let !base = wIdx `shiftL` 6
        !w0   = VP.unsafeIndex activeWs wIdx
        go !w !acc
          | w == 0    = acc
          | otherwise =
              let !bit = countTrailingZeros w
                  !acc' = if p (VP.unsafeIndex v (base + bit)) then acc .|. (1 `shiftL` bit) else acc
              in go (w .&. (w - 1)) acc'
    in go w0 0

--------------------------------------------------------------------------------
-- Masked Column Materialization (only active rows are decoded!)
--------------------------------------------------------------------------------

readColDouble :: T.Text -> BatchFrame -> Either QueryError (VP.Vector Double)
readColDouble colName bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColDouble v) -> Right v
    Just _             -> Left (TypeMismatch colName "Expected Double column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      readJsonPathDouble (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
    Nothing | Just memo <- bfMemo bf, Just ev <- HM.lookup colName (bmDoubles memo) -> ev
    Nothing -> case bfSource bf of
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mv <- VPM.unsafeNew n
                 let goW !wIdx
                       | wIdx >= nw = Right <$> VP.unsafeFreeze mv
                       | otherwise  =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w
                                 | w == 0    = goW (wIdx + 1)
                                 | otherwise =
                                     let !bit = countTrailingZeros w
                                         !idx = base + bit
                                         !off = slotOff + idx
                                         !(I32# s32#) = VP.unsafeIndex starts off
                                         !(I32# e32#) = VP.unsafeIndex ends   off
                                     in case parseDoubleAddr# base# (int32ToInt# s32#) (int32ToInt# e32#) of
                                          (# err | #) -> pure (Left (CsvSourceError err))
                                          (# | d# #)  -> do
                                            VPM.unsafeWrite mv idx (D# d#)
                                            goB (w .&. (w - 1))
                           in goB w0
                 goW 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        runST $ do
          mv <- VPM.replicate n (0.0 :: Double)
          let goW !wIdx
                | wIdx >= nw = Right <$> VP.unsafeFreeze mv
                | otherwise  =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w
                          | w == 0    = goW (wIdx + 1)
                          | otherwise =
                              let !bit = countTrailingZeros w
                                  !idx = base + bit
                                  !(I# r#) = VP.unsafeIndex rowIdxs idx
                                  !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                              in if isTrue# (colIdx# >=# nC#)
                                   then pure (Left (MissingField colName))
                                   else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                        in case prepareField# ba s# e# hq# opts of
                                             (# err | #) -> pure (Left (CsvSourceError err))
                                             (# | (# inS, inE, _, hasEsc #) #) ->
                                               if isTrue# (hasEsc /=# 0#)
                                                 then pure (Left (TypeMismatch colName "Escaped quote inside Double"))
                                                 else case parseDoubleSlice# ba inS inE of
                                                   (# err | #) -> pure (Left (CsvSourceError err))
                                                   (# | d# #)  -> do
                                                     VPM.unsafeWrite mv idx (D# d#)
                                                     goB (w .&. (w - 1))
                    in goB w0
          goW 0
      NdjsonBatchSource pb idx docStarts ->
        extractNdjsonDouble [colName] (bfActive bf) pb idx docStarts
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing            -> Left (MissingField colName)
        Just (ColDouble v) -> Right v
        Just _             -> Left (TypeMismatch colName "Expected Double column")

readColInt64 :: T.Text -> BatchFrame -> Either QueryError (VP.Vector Int64)
readColInt64 colName bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColInt64 v) -> Right v
    Just _            -> Left (TypeMismatch colName "Expected Int64 column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      readJsonPathInt64 (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
    Nothing | Just memo <- bfMemo bf, Just ev <- HM.lookup colName (bmInt64s memo) -> ev
    Nothing -> case bfSource bf of
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mv <- VPM.unsafeNew n
                 let goW !wIdx
                       | wIdx >= nw = Right <$> VP.unsafeFreeze mv
                       | otherwise  =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w
                                 | w == 0    = goW (wIdx + 1)
                                 | otherwise =
                                     let !bit = countTrailingZeros w
                                         !idx = base + bit
                                         !off = slotOff + idx
                                         !(I32# s32#) = VP.unsafeIndex starts off
                                         !(I32# e32#) = VP.unsafeIndex ends   off
                                     in case parseInt64Addr# base# (int32ToInt# s32#) (int32ToInt# e32#) of
                                          (# err | #) -> pure (Left (CsvSourceError err))
                                          (# | i# #)  -> do
                                            VPM.unsafeWrite mv idx (I64# i#)
                                            goB (w .&. (w - 1))
                           in goB w0
                 goW 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        runST $ do
          mv <- VPM.replicate n (0 :: Int64)
          let goW !wIdx
                | wIdx >= nw = Right <$> VP.unsafeFreeze mv
                | otherwise  =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w
                          | w == 0    = goW (wIdx + 1)
                          | otherwise =
                              let !bit = countTrailingZeros w
                                  !idx = base + bit
                                  !(I# r#) = VP.unsafeIndex rowIdxs idx
                                  !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                              in if isTrue# (colIdx# >=# nC#)
                                   then pure (Left (MissingField colName))
                                   else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                        in case prepareField# ba s# e# hq# opts of
                                             (# err | #) -> pure (Left (CsvSourceError err))
                                             (# | (# inS, inE, _, hasEsc #) #) ->
                                               if isTrue# (hasEsc /=# 0#)
                                                 then pure (Left (TypeMismatch colName "Escaped quote inside Int64"))
                                                 else case parseInt64Slice# ba inS inE of
                                                   (# err | #) -> pure (Left (CsvSourceError err))
                                                   (# | i# #)  -> do
                                                     VPM.unsafeWrite mv idx (I64# i#)
                                                     goB (w .&. (w - 1))
                    in goB w0
          goW 0
      NdjsonBatchSource pb idx docStarts ->
        extractNdjsonInt64 [colName] (bfActive bf) pb idx docStarts
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing           -> Left (MissingField colName)
        Just (ColInt64 v) -> Right v
        Just _            -> Left (TypeMismatch colName "Expected Int64 column")

readColText :: T.Text -> BatchFrame -> Either QueryError (V.Vector T.Text)
readColText colName bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColText v) -> Right v
    Just _           -> Left (TypeMismatch colName "Expected Text column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      readJsonPathText (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
    Nothing -> case bfSource bf of
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mv <- VM.replicate n T.empty
                 let goW !wIdx
                       | wIdx >= nw = Right <$> V.unsafeFreeze mv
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
                                         !t = decodeTextAddr# base# (int32ToInt# s32#) (int32ToInt# e32#)
                                     VM.unsafeWrite mv idx t
                                     goB (w .&. (w - 1))
                           in goB w0
                 goW 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        runST $ do
          mv <- VM.replicate n T.empty
          let goW !wIdx
                | wIdx >= nw = Right <$> V.unsafeFreeze mv
                | otherwise  =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w
                          | w == 0    = goW (wIdx + 1)
                          | otherwise =
                              let !bit = countTrailingZeros w
                                  !idx = base + bit
                                  !(I# r#) = VP.unsafeIndex rowIdxs idx
                                  !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                              in if isTrue# (colIdx# >=# nC#)
                                   then pure (Left (MissingField colName))
                                   else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                        in case decodeFieldText# ba s# e# hq# opts of
                                             (# err | #) -> pure (Left (CsvSourceError err))
                                             (# | t #)   -> do
                                               VM.unsafeWrite mv idx t
                                               goB (w .&. (w - 1))
                    in goB w0
          goW 0
      NdjsonBatchSource pb idx docStarts ->
        extractNdjsonText [colName] (bfActive bf) pb idx docStarts
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing          -> Left (MissingField colName)
        Just (ColText v) -> Right v
        Just _           -> Left (TypeMismatch colName "Expected Text column")

readColBool :: T.Text -> BatchFrame -> Either QueryError Mask
readColBool = evalBoolMask

readColOptDouble :: T.Text -> BatchFrame -> Either QueryError (VP.Vector Double, Mask)
readColOptDouble colName bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColOptDouble v m) -> Right (v, m)
    Just (ColDouble v)      -> Right (v, bfActive bf)
    Just _                  -> Left (TypeMismatch colName "Expected Maybe Double column")
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs ->
        case COD.lookupHeader hm colName of
          Nothing -> Right (VP.replicate (bfLen bf) 0.0, maskFalse (bfLen bf))
          Just (I# colIdx#) ->
            let !hq# = if hasQ then 1# else 0#
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mv <- VPM.replicate n (0.0 :: Double)
                 mw <- VPM.replicate nw (0 :: Word64)
                 let goW !wIdx
                       | wIdx >= nw = do
                           v <- VP.unsafeFreeze mv
                           ws <- VP.unsafeFreeze mw
                           pure (Right (v, Mask n ws))
                       | otherwise =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w !validAcc
                                 | w == 0 = do
                                     VPM.unsafeWrite mw wIdx validAcc
                                     goW (wIdx + 1)
                                 | otherwise =
                                     let !bit = countTrailingZeros w
                                         !idx = base + bit
                                         !(I# r#) = VP.unsafeIndex rowIdxs idx
                                         !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                                     in if isTrue# (colIdx# >=# nC#)
                                          then goB (w .&. (w - 1)) validAcc
                                          else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                               in if isNullSlice# ba s# e# hq# opts
                                                    then goB (w .&. (w - 1)) validAcc
                                                    else case prepareField# ba s# e# hq# opts of
                                                      (# err | #) -> pure (Left (CsvSourceError err))
                                                      (# | (# inS, inE, _, _ #) #) ->
                                                        case parseDoubleSlice# ba inS inE of
                                                          (# err | #) -> pure (Left (CsvSourceError err))
                                                          (# | d# #)  -> do
                                                            VPM.unsafeWrite mv idx (D# d#)
                                                            goB (w .&. (w - 1)) (validAcc .|. (1 `shiftL` bit))
                           in goB w0 0
                 goW 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Right (VP.replicate (bfLen bf) 0.0, maskFalse (bfLen bf))
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mv <- VPM.replicate n (0.0 :: Double)
                 mw <- VPM.replicate nw (0 :: Word64)
                 let goW !wIdx
                       | wIdx >= nw = do
                           v <- VP.unsafeFreeze mv
                           ws <- VP.unsafeFreeze mw
                           pure (Right (v, Mask n ws))
                       | otherwise =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w !validAcc
                                 | w == 0 = VPM.unsafeWrite mw wIdx validAcc >> goW (wIdx + 1)
                                 | otherwise =
                                     let !bit = countTrailingZeros w
                                         !idx = base + bit
                                         !off = slotOff + idx
                                         !(I32# s32#) = VP.unsafeIndex starts off
                                         !(I32# e32#) = VP.unsafeIndex ends   off
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     in if isNullAddr# base# s# e#
                                          then goB (w .&. (w - 1)) validAcc
                                          else case parseDoubleAddr# base# s# e# of
                                            (# err | #) -> pure (Left (CsvSourceError err))
                                            (# | d# #)  -> do
                                              VPM.unsafeWrite mv idx (D# d#)
                                              goB (w .&. (w - 1)) (validAcc .|. (1 `shiftL` bit))
                           in goB w0 0
                 goW 0
      NdjsonBatchSource pb idx docStarts -> do
        (v, m) <- extractNdjsonOptDouble [colName] (bfActive bf) pb idx docStarts
        Right (v, m)
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing                 -> Right (VP.replicate (bfLen bf) 0.0, maskFalse (bfLen bf))
        Just (ColOptDouble v m) -> Right (v, m)
        Just (ColDouble v)      -> Right (v, bfActive bf)
        Just _                  -> Left (TypeMismatch colName "Expected Maybe Double column")

readColOptInt64 :: T.Text -> BatchFrame -> Either QueryError (VP.Vector Int64, Mask)
readColOptInt64 colName bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColOptInt64 v m) -> Right (v, m)
    Just (ColInt64 v)      -> Right (v, bfActive bf)
    Just _                 -> Left (TypeMismatch colName "Expected Maybe Int64 column")
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs ->
        case COD.lookupHeader hm colName of
          Nothing -> Right (VP.replicate (bfLen bf) 0, maskFalse (bfLen bf))
          Just (I# colIdx#) ->
            let !hq# = if hasQ then 1# else 0#
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mv <- VPM.replicate n (0 :: Int64)
                 mw <- VPM.replicate nw (0 :: Word64)
                 let goW !wIdx
                       | wIdx >= nw = do
                           v <- VP.unsafeFreeze mv
                           ws <- VP.unsafeFreeze mw
                           pure (Right (v, Mask n ws))
                       | otherwise =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w !validAcc
                                 | w == 0 = do
                                     VPM.unsafeWrite mw wIdx validAcc
                                     goW (wIdx + 1)
                                 | otherwise =
                                     let !bit = countTrailingZeros w
                                         !idx = base + bit
                                         !(I# r#) = VP.unsafeIndex rowIdxs idx
                                         !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                                     in if isTrue# (colIdx# >=# nC#)
                                          then goB (w .&. (w - 1)) validAcc
                                          else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                               in if isNullSlice# ba s# e# hq# opts
                                                    then goB (w .&. (w - 1)) validAcc
                                                    else case prepareField# ba s# e# hq# opts of
                                                      (# err | #) -> pure (Left (CsvSourceError err))
                                                      (# | (# inS, inE, _, _ #) #) ->
                                                        case parseInt64Slice# ba inS inE of
                                                          (# err | #) -> pure (Left (CsvSourceError err))
                                                          (# | i# #)  -> do
                                                            VPM.unsafeWrite mv idx (I64# i#)
                                                            goB (w .&. (w - 1)) (validAcc .|. (1 `shiftL` bit))
                           in goB w0 0
                 goW 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Right (VP.replicate (bfLen bf) 0, maskFalse (bfLen bf))
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mv <- VPM.replicate n (0 :: Int64)
                 mw <- VPM.replicate nw (0 :: Word64)
                 let goW !wIdx
                       | wIdx >= nw = do
                           v <- VP.unsafeFreeze mv
                           ws <- VP.unsafeFreeze mw
                           pure (Right (v, Mask n ws))
                       | otherwise =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w !validAcc
                                 | w == 0 = VPM.unsafeWrite mw wIdx validAcc >> goW (wIdx + 1)
                                 | otherwise =
                                     let !bit = countTrailingZeros w
                                         !idx = base + bit
                                         !off = slotOff + idx
                                         !(I32# s32#) = VP.unsafeIndex starts off
                                         !(I32# e32#) = VP.unsafeIndex ends   off
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     in if isNullAddr# base# s# e#
                                          then goB (w .&. (w - 1)) validAcc
                                          else case parseInt64Addr# base# s# e# of
                                            (# err | #) -> pure (Left (CsvSourceError err))
                                            (# | i# #)  -> do
                                              VPM.unsafeWrite mv idx (I64# i#)
                                              goB (w .&. (w - 1)) (validAcc .|. (1 `shiftL` bit))
                           in goB w0 0
                 goW 0
      NdjsonBatchSource pb idx docStarts -> do
        (v, m) <- extractNdjsonOptInt64 [colName] (bfActive bf) pb idx docStarts
        Right (v, m)
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing                -> Right (VP.replicate (bfLen bf) 0, maskFalse (bfLen bf))
        Just (ColOptInt64 v m) -> Right (v, m)
        Just (ColInt64 v)      -> Right (v, bfActive bf)
        Just _                 -> Left (TypeMismatch colName "Expected Maybe Int64 column")

readColOptText :: T.Text -> BatchFrame -> Either QueryError (V.Vector (Maybe T.Text))
readColOptText colName bf =
  case HM.lookup colName (bfDerived bf) of
    Just (ColOptText v) -> Right v
    Just (ColText v)    -> Right (V.map Just v)
    Just _              -> Left (TypeMismatch colName "Expected Maybe Text column")
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs ->
        case COD.lookupHeader hm colName of
          Nothing -> Right (V.replicate (bfLen bf) Nothing)
          Just (I# colIdx#) ->
            let !hq# = if hasQ then 1# else 0#
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mv <- VM.replicate n Nothing
                 let goW !wIdx
                       | wIdx >= nw = Right <$> V.unsafeFreeze mv
                       | otherwise  =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w
                                 | w == 0    = goW (wIdx + 1)
                                 | otherwise =
                                     let !bit = countTrailingZeros w
                                         !idx = base + bit
                                         !(I# r#) = VP.unsafeIndex rowIdxs idx
                                         !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                                     in if isTrue# (colIdx# >=# nC#)
                                          then goB (w .&. (w - 1))
                                          else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                               in if isNullSlice# ba s# e# hq# opts
                                                    then goB (w .&. (w - 1))
                                                    else case decodeFieldText# ba s# e# hq# opts of
                                                      (# err | #) -> pure (Left (CsvSourceError err))
                                                      (# | t #)   -> do
                                                        VM.unsafeWrite mv idx (Just t)
                                                        goB (w .&. (w - 1))
                           in goB w0
                 goW 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup colName colMap of
          Nothing -> Right (V.replicate (bfLen bf) Nothing)
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mv <- VM.replicate n Nothing
                 let goW !wIdx
                       | wIdx >= nw = Right <$> V.unsafeFreeze mv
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
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     if isNullAddr# base# s# e#
                                       then goB (w .&. (w - 1))
                                       else do
                                         VM.unsafeWrite mv idx (Just (decodeTextAddr# base# s# e#))
                                         goB (w .&. (w - 1))
                           in goB w0
                 goW 0
      NdjsonBatchSource pb idx docStarts ->
        extractNdjsonOptText [colName] (bfActive bf) pb idx docStarts
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing             -> Right (V.replicate (bfLen bf) Nothing)
        Just (ColOptText v) -> Right v
        Just (ColText v)    -> Right (V.map Just v)
        Just _              -> Left (TypeMismatch colName "Expected Maybe Text column")

--------------------------------------------------------------------------------
-- Nested JSON Paths (NDJSON documents AND JSON-embedded-inside-CSV cells!)
--------------------------------------------------------------------------------

readJsonPathDouble :: [T.Text] -> BatchFrame -> Either QueryError (VP.Vector Double)
readJsonPathDouble path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
  NdjsonBatchSource pb idx docStarts ->
    extractNdjsonDouble path (bfActive bf) pb idx docStarts
  CsvBatchSource{} -> case path of
    [colName] -> readColDouble colName bf
    (colName : subPath) -> do
      rawJsonTexts <- readColText colName bf
      let !(Mask n activeWs) = bfActive bf
          !dec = JQ.runObjectQuery (JQ.fieldPath @Double subPath)
      runST $ do
        mv <- VPM.replicate n (0.0 :: Double)
        let !nw = VP.length activeWs
            goW !wIdx
              | wIdx >= nw = Right <$> VP.unsafeFreeze mv
              | otherwise  =
                  let !base = wIdx `shiftL` 6
                      !w0   = VP.unsafeIndex activeWs wIdx
                      goB !w
                        | w == 0    = goW (wIdx + 1)
                        | otherwise =
                            let !bit = countTrailingZeros w
                                !idx = base + bit
                                !jbs = TE.encodeUtf8 (V.unsafeIndex rawJsonTexts idx)
                            in case decodeJsonCell dec jbs of
                                 Left err -> pure (Left (JsonSourceError err))
                                 Right v  -> do
                                   VPM.unsafeWrite mv idx v
                                   goB (w .&. (w - 1))
                  in goB w0
        goW 0
    []        -> Left (CustomQueryError "Empty JSON path")
  CsvProjSource{} -> case path of
    [colName] -> readColDouble colName bf
    (colName : subPath) -> do
      rawJsonTexts <- readColText colName bf
      let !(Mask n activeWs) = bfActive bf
          !dec = JQ.runObjectQuery (JQ.fieldPath @Double subPath)
      runST $ do
        mv <- VPM.replicate n (0.0 :: Double)
        let !nw = VP.length activeWs
            goW !wIdx
              | wIdx >= nw = Right <$> VP.unsafeFreeze mv
              | otherwise  =
                  let !base = wIdx `shiftL` 6
                      !w0   = VP.unsafeIndex activeWs wIdx
                      goB !w
                        | w == 0    = goW (wIdx + 1)
                        | otherwise =
                            let !bit = countTrailingZeros w
                                !idx = base + bit
                                !jbs = TE.encodeUtf8 (V.unsafeIndex rawJsonTexts idx)
                            in case decodeJsonCell dec jbs of
                                 Left err -> pure (Left (JsonSourceError err))
                                 Right v  -> do
                                   VPM.unsafeWrite mv idx v
                                   goB (w .&. (w - 1))
                  in goB w0
        goW 0
    []        -> Left (CustomQueryError "Empty JSON path")
  MemBatchSource{} -> case path of
    [colName] -> readColDouble colName bf
    _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")

readJsonPathInt64 :: [T.Text] -> BatchFrame -> Either QueryError (VP.Vector Int64)
readJsonPathInt64 path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
  NdjsonBatchSource pb idx docStarts ->
    extractNdjsonInt64 path (bfActive bf) pb idx docStarts
  CsvBatchSource{} -> case path of
    [colName] -> readColInt64 colName bf
    (colName : subPath) -> do
      rawJsonTexts <- readColText colName bf
      let !(Mask n activeWs) = bfActive bf
          !dec = JQ.runObjectQuery (JQ.fieldPath @Int64 subPath)
      runST $ do
        mv <- VPM.replicate n (0 :: Int64)
        let !nw = VP.length activeWs
            goW !wIdx
              | wIdx >= nw = Right <$> VP.unsafeFreeze mv
              | otherwise  =
                  let !base = wIdx `shiftL` 6
                      !w0   = VP.unsafeIndex activeWs wIdx
                      goB !w
                        | w == 0    = goW (wIdx + 1)
                        | otherwise =
                            let !bit = countTrailingZeros w
                                !idx = base + bit
                                !jbs = TE.encodeUtf8 (V.unsafeIndex rawJsonTexts idx)
                            in case decodeJsonCell dec jbs of
                                 Left err -> pure (Left (JsonSourceError err))
                                 Right v  -> do
                                   VPM.unsafeWrite mv idx v
                                   goB (w .&. (w - 1))
                  in goB w0
        goW 0
    []        -> Left (CustomQueryError "Empty JSON path")
  MemBatchSource{} -> case path of
    [colName] -> readColInt64 colName bf
    _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")
  CsvProjSource{} -> case path of
    [colName] -> readColInt64 colName bf
    _         -> Left (CustomQueryError "Nested JSON paths require full CSV source")

readJsonPathText :: [T.Text] -> BatchFrame -> Either QueryError (V.Vector T.Text)
readJsonPathText path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
  NdjsonBatchSource pb idx docStarts ->
    extractNdjsonText path (bfActive bf) pb idx docStarts
  CsvBatchSource{} -> case path of
    [colName] -> readColText colName bf
    (colName : subPath) -> do
      rawJsonTexts <- readColText colName bf
      let !(Mask n activeWs) = bfActive bf
          !dec = JQ.runObjectQuery (JQ.fieldPath @T.Text subPath)
      runST $ do
        mv <- VM.replicate n T.empty
        let !nw = VP.length activeWs
            goW !wIdx
              | wIdx >= nw = Right <$> V.unsafeFreeze mv
              | otherwise  =
                  let !base = wIdx `shiftL` 6
                      !w0   = VP.unsafeIndex activeWs wIdx
                      goB !w
                        | w == 0    = goW (wIdx + 1)
                        | otherwise =
                            let !bit = countTrailingZeros w
                                !idx = base + bit
                                !jbs = TE.encodeUtf8 (V.unsafeIndex rawJsonTexts idx)
                            in case decodeJsonCell dec jbs of
                                 Left err -> pure (Left (JsonSourceError err))
                                 Right v  -> do
                                   VM.unsafeWrite mv idx v
                                   goB (w .&. (w - 1))
                  in goB w0
        goW 0
    []        -> Left (CustomQueryError "Empty JSON path")
  MemBatchSource{} -> case path of
    [colName] -> readColText colName bf
    _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")
  CsvProjSource{} -> case path of
    [colName] -> readColText colName bf
    _         -> Left (CustomQueryError "Nested JSON paths require full CSV source")

readJsonPathBool :: [T.Text] -> BatchFrame -> Either QueryError Mask
readJsonPathBool path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
    NdjsonBatchSource pb idx docStarts -> do
      m <- extractNdjsonBool path (bfActive bf) pb idx docStarts
      Right (maskAnd (bfActive bf) m)
    CsvBatchSource{} -> case path of
      [colName] -> evalBoolMask colName (bf { bfJsonPrefix = [] })
      (colName : subPath) -> do
        rawJsonTexts <- readColText colName (bf { bfJsonPrefix = [] })
        let !(Mask n activeWs) = bfActive bf
            !dec = JQ.runObjectQuery (JQ.fieldPath @Bool subPath)
            !nw  = VP.length activeWs
        runST $ do
          mw <- VPM.replicate nw (0 :: Word64)
          let goW !wIdx
                | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
                | otherwise  =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w !acc
                          | w == 0 = do
                              VPM.unsafeWrite mw wIdx acc
                              goW (wIdx + 1)
                          | otherwise =
                              let !bit = countTrailingZeros w
                                  !idx = base + bit
                                  !jbs = TE.encodeUtf8 (V.unsafeIndex rawJsonTexts idx)
                              in case decodeJsonCell dec jbs of
                                   Left err -> pure (Left (JsonSourceError err))
                                   Right b  ->
                                     let !acc' = if b then acc .|. (1 `shiftL` bit) else acc
                                     in goB (w .&. (w - 1)) acc'
                    in goB w0 0
          goW 0
      [] -> Left (CustomQueryError "Empty JSON path")
    MemBatchSource{} -> case path of
      [colName] -> evalBoolMask colName (bf { bfJsonPrefix = [] })
      _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")
    CsvProjSource{} -> case path of
      [colName] -> evalBoolMask colName (bf { bfJsonPrefix = [] })
      _         -> Left (CustomQueryError "Nested JSON paths require full CSV source")

--------------------------------------------------------------------------------
-- NDJSON column extractors via talos ObjectQuery (masked — only active rows!)
--------------------------------------------------------------------------------

extractNdjsonDouble
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (VP.Vector Double)
extractNdjsonDouble path (Mask n activeWs) pb idx docStarts =
  let !dec = JQ.runObjectQuery (JQ.fieldPath @Double path)
      !nw  = VP.length activeWs
  in runST $ do
       mv <- VPM.replicate n (0.0 :: Double)
       let goW !wIdx
             | wIdx >= nw = Right <$> VP.unsafeFreeze mv
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !i   = base + bit
                               !tok = VP.unsafeIndex docStarts i
                           in case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                                Left err     -> pure (Left (JsonSourceError err))
                                Right (_, v) -> do
                                  VPM.unsafeWrite mv i v
                                  goB (w .&. (w - 1))
                 in goB w0
       goW 0

extractNdjsonInt64
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (VP.Vector Int64)
extractNdjsonInt64 path (Mask n activeWs) pb idx docStarts =
  let !dec = JQ.runObjectQuery (JQ.fieldPath @Int64 path)
      !nw  = VP.length activeWs
  in runST $ do
       mv <- VPM.replicate n (0 :: Int64)
       let goW !wIdx
             | wIdx >= nw = Right <$> VP.unsafeFreeze mv
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !i   = base + bit
                               !tok = VP.unsafeIndex docStarts i
                           in case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                                Left err     -> pure (Left (JsonSourceError err))
                                Right (_, v) -> do
                                  VPM.unsafeWrite mv i v
                                  goB (w .&. (w - 1))
                 in goB w0
       goW 0

extractNdjsonText
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (V.Vector T.Text)
extractNdjsonText path (Mask n activeWs) pb idx docStarts =
  let !dec = JQ.runObjectQuery (JQ.fieldPath @T.Text path)
      !nw  = VP.length activeWs
  in runST $ do
       mv <- VM.replicate n T.empty
       let goW !wIdx
             | wIdx >= nw = Right <$> V.unsafeFreeze mv
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !i   = base + bit
                               !tok = VP.unsafeIndex docStarts i
                           in case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                                Left err     -> pure (Left (JsonSourceError err))
                                Right (_, v) -> do
                                  VM.unsafeWrite mv i v
                                  goB (w .&. (w - 1))
                 in goB w0
       goW 0

extractNdjsonBool
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError Mask
extractNdjsonBool path (Mask n activeWs) pb idx docStarts =
  let !dec = JQ.runObjectQuery (JQ.fieldPath @Bool path)
      !nw  = VP.length activeWs
  in runST $ do
       mw <- VPM.replicate nw (0 :: Word64)
       let goW !wIdx
             | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     goB !w !acc
                       | w == 0 = do
                           VPM.unsafeWrite mw wIdx acc
                           goW (wIdx + 1)
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !i   = base + bit
                               !tok = VP.unsafeIndex docStarts i
                           in case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                                Left err     -> pure (Left (JsonSourceError err))
                                Right (_, b) ->
                                  let !acc' = if b then acc .|. (1 `shiftL` bit) else acc
                                  in goB (w .&. (w - 1)) acc'
                 in goB w0 0
       goW 0

extractNdjsonOptDouble
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (VP.Vector Double, Mask)
extractNdjsonOptDouble path (Mask n activeWs) pb idx docStarts =
  let !dec = JQ.runObjectQuery (JQ.fieldOptPath @Double path)
      !nw  = VP.length activeWs
  in runST $ do
       mv <- VPM.replicate n (0.0 :: Double)
       mw <- VPM.replicate nw (0 :: Word64)
       let goW !wIdx
             | wIdx >= nw = do
                 v <- VP.unsafeFreeze mv
                 ws <- VP.unsafeFreeze mw
                 pure (Right (v, Mask n ws))
             | otherwise =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     goB !w !acc
                       | w == 0 = do
                           VPM.unsafeWrite mw wIdx acc
                           goW (wIdx + 1)
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !i   = base + bit
                               !tok = VP.unsafeIndex docStarts i
                           in case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                                Left err          -> pure (Left (JsonSourceError err))
                                Right (_, Nothing) -> goB (w .&. (w - 1)) acc
                                Right (_, Just v)  -> do
                                  VPM.unsafeWrite mv i v
                                  goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                 in goB w0 0
       goW 0

extractNdjsonOptInt64
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (VP.Vector Int64, Mask)
extractNdjsonOptInt64 path (Mask n activeWs) pb idx docStarts =
  let !dec = JQ.runObjectQuery (JQ.fieldOptPath @Int64 path)
      !nw  = VP.length activeWs
  in runST $ do
       mv <- VPM.replicate n (0 :: Int64)
       mw <- VPM.replicate nw (0 :: Word64)
       let goW !wIdx
             | wIdx >= nw = do
                 v <- VP.unsafeFreeze mv
                 ws <- VP.unsafeFreeze mw
                 pure (Right (v, Mask n ws))
             | otherwise =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     goB !w !acc
                       | w == 0 = do
                           VPM.unsafeWrite mw wIdx acc
                           goW (wIdx + 1)
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !i   = base + bit
                               !tok = VP.unsafeIndex docStarts i
                           in case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                                Left err          -> pure (Left (JsonSourceError err))
                                Right (_, Nothing) -> goB (w .&. (w - 1)) acc
                                Right (_, Just v)  -> do
                                  VPM.unsafeWrite mv i v
                                  goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                 in goB w0 0
       goW 0

extractNdjsonOptText
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (V.Vector (Maybe T.Text))
extractNdjsonOptText path (Mask n activeWs) pb idx docStarts =
  let !dec = JQ.runObjectQuery (JQ.fieldOptPath @T.Text path)
      !nw  = VP.length activeWs
  in runST $ do
       mv <- VM.replicate n Nothing
       let goW !wIdx
             | wIdx >= nw = Right <$> V.unsafeFreeze mv
             | otherwise  =
                 let !base = wIdx `shiftL` 6
                     !w0   = VP.unsafeIndex activeWs wIdx
                     goB !w
                       | w == 0    = goW (wIdx + 1)
                       | otherwise =
                           let !bit = countTrailingZeros w
                               !i   = base + bit
                               !tok = VP.unsafeIndex docStarts i
                           in case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                                Left err      -> pure (Left (JsonSourceError err))
                                Right (_, mv') -> do
                                  VM.unsafeWrite mv i mv'
                                  goB (w .&. (w - 1))
                 in goB w0
       goW 0
