{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE UnboxedSums #-}
{-# LANGUAGE UnboxedTuples #-}

-- | Columnar batch representation — t'BatchFrame' — with late materialization
-- and packed bitmask selection — t'Mask' — unifying CSV ('CsvBatchSource',
-- 'CsvProjSource'), NDJSON ('NdjsonBatchSource'), and in-memory tables
-- ('MemBatchSource').
module Talos.Query.Batch
  ( -- * Batch sizing & column storage
    defaultBatchSize
  , ColData(..)
  , BatchSource(..)
  , BatchFrame(..)
  , mkBatchFrame
  , setActiveMask
  , attachBatchMemo
  , zoomBatchFrame
  , batchHeaders
    -- * Constructing batches from CSV, NDJSON, and memory
  , csvToBatches
  , collectDataRows
  , ndjsonToBatches
  , ndjsonToBatchesWith
  , memBatch
    -- * Masked column extraction (late materialization over active bits)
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
  , readJsonPathOptDouble
  , readJsonPathOptInt64
  , readJsonPathOptText
    -- * Raw-byte predicate -> Mask evaluation
  , CmpOp(..)
  , evalEqTextMask
  , evalInTextMask
  , evalPrefixTextMask
  , evalDictText32Mask
  , evalDictText8Mask
  , evalEqJsonPathMask
  , evalInJsonPathMask
  , evalPrefixJsonPathMask
  , evalNonEmptyMask
  , evalNonEmptyJsonPath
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
    -- * Raw CSV cell formatting (pass-through setters)
  , csvRowRawCell
  , csvCellTextAt
  , csvColIndexOf
  ) where

import Control.DeepSeq (NFData(..))
import Control.Monad.ST (runST)
import Data.Bits (countTrailingZeros, shiftL, (.&.), (.|.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Short as SBS
import qualified Data.ByteString.Short.Internal as SBSI
import qualified Data.HashMap.Strict as HM
import Data.Int (Int64)
import Data.List (sortBy)
import Data.Ord (comparing)
import qualified Data.Talos.Error as JsonE
import qualified Data.Talos.Internal.Buffer as JBuf
import Data.Talos.Internal.Number (isJsonDelimiter#)
import qualified Data.Talos.Internal.Scan as JScan
import Data.Talos.Internal.String (eqRawSliceAddr#, eqRawSliceByteArray#)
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
  ( Mask(..), maskAnd, maskCmpWord8Eq, maskCmpWord8Ge
  , maskCmpWord8Gt, maskCmpWord8Le, maskCmpWord8Lt, maskCmpWord8Ne
  , maskCmpWord32Eq, maskCmpWord32Ge, maskCmpWord32Gt, maskCmpWord32Le
  , maskCmpWord32Lt, maskCmpWord32Ne, maskFalse, maskOr, maskTrue
  )
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word8, Word32, Word64)
import GHC.Exts
import GHC.Generics (Generic)
import GHC.Int (Int32(..), Int64(..))
import Talos.Query.FastCsv
  ( ProjChunk(..), decodeTextAddr#, eqAddrShort#, hasPrefixAddrShort#
  , isNullAddr#, parseBoolAddr#, parseDoubleAddr#, parseInt64Addr#
  )

-- $setup
-- >>> :set -XOverloadedStrings
-- >>> import qualified Data.ByteString as BS
-- >>> import qualified Data.Talos.Csv.Options as COpts
-- >>> import qualified Data.Vector as V
-- >>> import qualified Data.Vector.Primitive as VP
-- >>> import Talos.Query.Batch
-- >>> import Talos.Query.Mask (maskToList)

-- | Default columnar batch size: @4096@ rows (@64 x Word64 = 512@ bytes per
-- t'Mask', @32 KiB@ per unboxed @Double@\/@Int64@ column).
defaultBatchSize :: Int
defaultBatchSize = 4096

-- | Dense columnar payload for materialized or derived columns.
--
-- Invariants for dictionary-encoded text columns:
--
-- * 'ColDictText' @codes dict@: every active code \(c \in \mathrm{codes}\)
--   satisfies \(0 \le c < \mathrm{V.length}\;\mathrm{dict}\).
-- * 'ColDictText8' @codes dict@: every active code \(c \in \mathrm{codes}\)
--   satisfies \(0 \le c < \mathrm{V.length}\;\mathrm{dict}\) (typically
--   \(\mathrm{V.length}\;\mathrm{dict} \le 256\)).
data ColData
  = ColDouble    !(VP.Vector Double)
  | ColInt64     !(VP.Vector Int64)
  | ColWord8     !(VP.Vector Word8)
  | ColWord32    !(VP.Vector Word32)
  | ColText      !(V.Vector T.Text)
  | ColDictText  !(VP.Vector Word32) !(V.Vector T.Text) -- ^ Dictionary-encoded text: @(codes, dictionary)@
  | ColDictText8 !(VP.Vector Word8)  !(V.Vector T.Text) -- ^ Compact 8-bit dictionary-encoded text: @(codes, dictionary)@
  | ColBool      !Mask
  | ColOptDouble !(VP.Vector Double) !Mask -- ^ Arrow-style values + validity bitmap
  | ColOptInt64  !(VP.Vector Int64)  !Mask
  | ColOptText   !(V.Vector (Maybe T.Text))
  deriving stock (Show, Eq, Generic)

instance NFData ColData where
  rnf (ColDouble v)        = v `seq` ()
  rnf (ColInt64 v)         = v `seq` ()
  rnf (ColWord8 v)         = v `seq` ()
  rnf (ColWord32 v)        = v `seq` ()
  rnf (ColText v)          = rnf v
  rnf (ColDictText c d)    = c `seq` rnf d
  rnf (ColDictText8 c d)   = c `seq` rnf d
  rnf (ColBool m)          = rnf m
  rnf (ColOptDouble v m)   = v `seq` rnf m
  rnf (ColOptInt64 v m)    = v `seq` rnf m
  rnf (ColOptText v)       = rnf v

-- | Underlying format-specific backing store for a t'BatchFrame'.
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

-- Pure lazy per-batch memoization table (exploits GHC thunk sharing so a column
-- read multiple times by an Applicative Sink or GroupAgg is parsed ONLY ONCE).
data BatchMemo = BatchMemo
  { bmDoubles :: !(HM.HashMap T.Text (Either QueryError (VP.Vector Double)))
  , bmInt64s  :: !(HM.HashMap T.Text (Either QueryError (VP.Vector Int64)))
  }

-- | One vectorized batch (default @4096@ rows) flowing through the query pipeline.
--
-- Invariants:
--
-- * \(0 \le \mathrm{bfLen}\) (at most \(\max(64, \mathrm{rcBatchSize})\) for
--   batches constructed by the execution backends).
-- * \(\mathrm{maskLen}\;\mathrm{bfActive} = \mathrm{bfLen}\).
-- * Every materialized vector @col@ in 'bfDerived' (and in 'mbsCols' for
--   'MemBatchSource') satisfies \(\mathrm{length}(\mathrm{col}) \ge \mathrm{bfLen}\),
--   and every 'ColBool' or validity bitmap satisfies \(\mathrm{maskLen}\;m = \mathrm{bfLen}\).
-- * For 'CsvBatchSource', \(\mathrm{VP.length}\;\mathrm{cbsRowIdxs} \ge \mathrm{bfLen}\);
--   for 'NdjsonBatchSource', \(\mathrm{VP.length}\;\mathrm{nbsDocStarts} \ge \mathrm{bfLen}\).
data BatchFrame = BatchFrame
  { bfLen        :: !Int
    -- ^ Logical number of rows in this batch.
  , bfActive     :: !Mask
    -- ^ Packed active-row selection bitmask (\(\mathrm{maskLen}\;\mathrm{bfActive} = \mathrm{bfLen}\)).
  , bfSource     :: !BatchSource
    -- ^ Backing format-specific column store.
  , bfDerived    :: !(HM.HashMap T.Text ColData)
    -- ^ Overlay of derived, joined, or optic-edited columns.
  , bfDropped    :: !(HM.HashMap T.Text ())
    -- ^ Set of column names removed by 'Talos.Query.Pipeline.omit'.
  , bfJsonPrefix :: ![T.Text]
    -- ^ Active JSON object focus prefix (empty outside 'Talos.Query.Pipeline.zoom').
  , bfMemo       :: !(Maybe BatchMemo)
    -- ^ Optional lazy per-batch column decode memo table.
  }

-- | Construct a fresh t'BatchFrame' with all @len@ rows active and empty overlays.
--
-- __Preconditions:__
--
-- * \(0 \le \mathrm{len}\)
-- * For 'MemBatchSource', every column vector @col@ in 'mbsCols' satisfies
--   \(\mathrm{length}(\mathrm{col}) \ge \mathrm{len}\).
-- * For 'CsvBatchSource', \(\mathrm{VP.length}\;\mathrm{cbsRowIdxs} \ge \mathrm{len}\).
-- * For 'NdjsonBatchSource', \(\mathrm{VP.length}\;\mathrm{nbsDocStarts} \ge \mathrm{len}\).
{-# INLINE mkBatchFrame #-}
mkBatchFrame
  :: Int         -- ^ @len@ — number of rows in the batch
  -> BatchSource -- ^ @src@ — backing column source
  -> BatchFrame
mkBatchFrame n src = BatchFrame n (maskTrue n) src HM.empty HM.empty [] Nothing

-- | Narrow or replace the active-row bitmask of @bf@, invalidating any cached
-- 'bfMemo' thunks computed under a wider mask.
--
-- __Preconditions:__
--
-- * \(\mathrm{maskLen}\;m = \mathrm{bfLen}\;\mathrm{bf}\).
{-# INLINE setActiveMask #-}
setActiveMask
  :: Mask       -- ^ @m@ — replacement active-row bitmask
  -> BatchFrame -- ^ @bf@ — batch frame to update
  -> BatchFrame
setActiveMask m bf = bf { bfActive = m, bfMemo = Nothing }

-- | Attach lazy per-column memoization thunks for the current active mask.
-- Columns never requested are not forced; columns read multiple times in one
-- batch are decoded once.
attachBatchMemo :: BatchFrame -> BatchFrame
attachBatchMemo bf = case bfSource bf of
  CsvProjSource (ProjChunk _ _ colMap _ _ _ _ _) ->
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

-- | Focus @bf@ into a nested JSON object field @seg@ (used by @zoom@).
{-# INLINE zoomBatchFrame #-}
zoomBatchFrame
  :: T.Text     -- ^ @seg@ — JSON object field name to append to 'bfJsonPrefix'
  -> BatchFrame -- ^ @bf@ — source batch frame
  -> BatchFrame
zoomBatchFrame seg bf = bf { bfJsonPrefix = bfJsonPrefix bf ++ [seg], bfDerived = HM.empty, bfMemo = Nothing }

-- | Return the ordered column names of @bf@ (excluding dropped columns and
-- appending newly added derived columns).
--
-- >>> batchHeaders (memBatch 2 [("x", ColDouble (VP.fromList [1.0, 2.0])), ("tag", ColText (V.fromList ["a", "b"]))])
-- ["x","tag"]
batchHeaders
  :: BatchFrame -- ^ @bf@ — batch frame
  -> [T.Text]
batchHeaders bf =
  let base = case bfSource bf of
        CsvBatchSource _ _ _ hm _ -> V.toList (COD.headerColumns hm)
        CsvProjSource pc          -> map fst (sortBy (comparing snd) (HM.toList (pcColMap pc)))
        NdjsonBatchSource{}       -> []
        MemBatchSource hs _       -> hs
      kept = filter (\h -> not (HM.member h (bfDropped bf))) base
      baseSet = HM.fromList [(h, ()) | h <- base]
      added = [k | k <- HM.keys (bfDerived bf), not (HM.member k baseSet), not (HM.member k (bfDropped bf))]
  in kept ++ added

-- | Build an in-memory t'BatchFrame' from a list of named columns.
--
-- __Preconditions:__
--
-- * \(0 \le \mathrm{len}\)
-- * For every @(_, col)@ in @cols@, \(\mathrm{length}(\mathrm{col}) \ge \mathrm{len}\).
--
-- >>> let bf = memBatch 3 [("x", ColDouble (VP.fromList [1.0, 2.0, 3.0]))]
-- >>> readColDouble "x" bf
-- Right [1.0,2.0,3.0]
memBatch
  :: Int                 -- ^ @len@ — number of rows in the batch
  -> [(T.Text, ColData)] -- ^ @cols@ — named columnar payloads
  -> BatchFrame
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
-- Chunking CSV & NDJSON into BatchFrames
--------------------------------------------------------------------------------

-- | Index a CSV 'BS.ByteString' via Stage 1 SIMD scanning and partition its
-- data rows into t'BatchFrame's of size \(\max(1, \mathrm{bSize})\).
--
-- >>> fmap (map bfLen) (csvToBatches COpts.defaultCsvOptions 2 ("a,b\n1,2\n3,4\n5,6\n" :: BS.ByteString))
-- Right [2,1]
csvToBatches
  :: COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> Int              -- ^ @bSize@ — rows per batch (clamped to \(\ge 1\))
  -> BS.ByteString    -- ^ @bs@ — raw CSV bytes
  -> Either QueryError [BatchFrame]
csvToBatches opts bSize bs =
  let !pb = CBuf.fromByteStringRaw (COpts.csvStripUtf8Bom opts) bs
  in case CScan.indexCsvBuffer CScan.defaultBackend (CScan.scanConfigFromOptions True opts) pb of
       Left err -> Left (CsvSourceError (CsvE.ScanFailure err))
       Right idx ->
         case COD.findFirstDataRow opts pb idx 0 of
           Nothing -> Left (CsvSourceError CsvE.MissingHeader)
           Just hdrRow ->
             case COD.parseHeaderRow opts pb idx hdrRow of
               Left err -> Left (CsvSourceError err)
               Right hm -> do
                 let !startRow = hdrRow + 1
                 allRows <- collectDataRows opts (COD.headerCount hm) pb idx startRow
                 let !total = VP.length allRows
                     !step  = max 1 bSize
                     mkBatches !off
                       | off >= total = []
                       | otherwise =
                           let !len   = min step (total - off)
                               !slice = VP.slice off len allRows
                               !src   = CsvBatchSource opts pb idx hm slice
                               !bf    = mkBatchFrame len src
                           in bf : mkBatches (off + len)
                 Right (mkBatches 0)

-- | Collect 0-based row indices of all non-skipped data rows in
-- \([\mathrm{startRow}, \mathrm{ciRowCount}\;\mathrm{idx})\) according to
-- 'COpts.csvSkipBlankLines' and 'COpts.csvCommentChar', enforcing
-- 'COpts.StrictColumnCount' against @expectedCols@ when configured.
collectDataRows
  :: COpts.CsvOptions  -- ^ @opts@ — CSV dialect options
  -> Int               -- ^ @expectedCols@ — expected column count (header width)
  -> CBuf.PaddedBuffer -- ^ @pb@ — backing CSV buffer
  -> CScan.CsvIndex    -- ^ @idx@ — Stage 1 structural index
  -> Int               -- ^ @startRow@ — first 0-based data row index
  -> Either QueryError (VP.Vector Int)
collectDataRows opts expectedCols (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds (I# nRows#) _) startRow
  | startRow >= I# nRows# = Right VP.empty
  | otherwise =
      let !nRows = I# nRows#
          !strictCols = COpts.csvRaggedRows opts == COpts.StrictColumnCount
      in if not (COpts.csvSkipBlankLines opts)
            && COpts.csvCommentChar opts == Nothing
            && not strictCols
           then Right (VP.generate (nRows - startRow) (+ startRow))
           else runST $ do
             let !cap = nRows - startRow
             mv <- VPM.unsafeNew cap
             let go !r !o
                   | r >= nRows = Right <$> VP.unsafeFreeze (VPM.unsafeSlice 0 o mv)
                   | otherwise  =
                       let !(I# r#) = r
                           !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                       in if COD.isSkippedRow# opts ba dOffs dS# nC# rawLen#
                            then go (r + 1) o
                            else if strictCols && I# nC# /= expectedCols
                              then pure (Left (CsvSourceError (CsvE.ColumnCountMismatch expectedCols (I# nC#))))
                              else do
                                VPM.unsafeWrite mv o r
                                go (r + 1) (o + 1)
             go startRow 0

-- | Index an NDJSON 'BS.ByteString' via @talos@'s Stage 1 NDJSON SIMD scanner
-- ('JScan.indexNdjsonBuffer') and partition its documents into t'BatchFrame's
-- of size \(\max(1, \mathrm{bSize})\).
--
-- >>> fmap (map bfLen) (ndjsonToBatches 2 ("{\"x\":1}\n{\"x\":2}\n{\"x\":3}\n" :: BS.ByteString))
-- Right [2,1]
ndjsonToBatches
  :: Int           -- ^ @bSize@ — rows per batch (clamped to \(\ge 1\))
  -> BS.ByteString -- ^ @bs@ — raw NDJSON bytes
  -> Either QueryError [BatchFrame]
ndjsonToBatches bSize bs
  | BS.null bs = Right []
  | otherwise  =
      let !pb = JBuf.fromByteString bs
      in case JScan.indexNdjsonBuffer JScan.defaultBackend pb of
           Left JsonE.EmptyInput -> Right []
           Left err              -> Left (JsonSourceError (JsonE.ScanFailure err))
           Right ni              -> sliceNdjsonIndexBatches bSize pb ni

-- | Index an NDJSON 'BS.ByteString' using a reusable 'JScan.NdjsonWorkspace'
-- and partition its documents into t'BatchFrame's of size \(\max(1, \mathrm{bSize})\).
--
-- __Preconditions:__
--
-- * Returned t'BatchFrame's share @ws@'s backing structural index array and must
--   be fully consumed before @ws@ is reused for a subsequent chunk.
ndjsonToBatchesWith
  :: JScan.NdjsonWorkspace -- ^ @ws@ — reusable per-worker Stage 1 NDJSON workspace
  -> Int                   -- ^ @bSize@ — rows per batch (clamped to \(\ge 1\))
  -> BS.ByteString         -- ^ @bs@ — raw NDJSON bytes
  -> IO (Either QueryError [BatchFrame])
ndjsonToBatchesWith ws bSize bs
  | BS.null bs = pure (Right [])
  | otherwise  = do
      let !pb = JBuf.fromByteString bs
      eNi <- JScan.indexNdjsonBufferWith JScan.defaultBackend ws pb
      pure $ case eNi of
        Left JsonE.EmptyInput -> Right []
        Left err              -> Left (JsonSourceError (JsonE.ScanFailure err))
        Right ni              -> sliceNdjsonIndexBatches bSize pb ni

sliceNdjsonIndexBatches
  :: Int -> JBuf.PaddedBuffer -> JScan.NdjsonIndex -> Either QueryError [BatchFrame]
sliceNdjsonIndexBatches bSize pb ni@(JScan.NdjsonIndex idx _ _) =
  case ndjsonIndexToDocStarts pb ni of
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

-- Convert a Stage-1 'JScan.NdjsonIndex' into per-document start token indices
-- in O(niDocCount), checking that each line's first and last structural tokens
-- form a plausible single-line JSON value. Falls back to 'fastDocStarts' on
-- malformed or multi-line JSON so exact 'JsonE.JsonError' diagnostics and
-- multi-line concatenated JSON support are preserved.
ndjsonIndexToDocStarts
  :: JBuf.PaddedBuffer
  -> JScan.NdjsonIndex
  -> Either JsonE.JsonError (VP.Vector Int)
ndjsonIndexToDocStarts pb@(JBuf.PaddedBuffer ba _ _) (JScan.NdjsonIndex idx@(JScan.StructuralIndex offs total) docBa docCnt)
  | docCnt <= 0 = Right VP.empty
  | otherwise =
      case runST $ do
             mv <- VPM.unsafeNew docCnt
             let !(I# n#) = docCnt
                 go !k#
                   | isTrue# (k# >=# n#) = Just <$> VP.unsafeFreeze mv
                   | otherwise =
                       let !s# = word2Int# (word32ToWord# (indexWord32Array# docBa k#))
                           !e# = word2Int# (word32ToWord# (indexWord32Array# docBa (k# +# 1#)))
                       in if isTrue# (s# >=# e#)
                            then pure Nothing
                            else
                              let !bFirst# = jTokByte# ba offs s#
                                  !bLast#  = jTokByte# ba offs (e# -# 1#)
                                  !ok =
                                    if isTrue# (bFirst# ==# 0x7B#)
                                      then isTrue# (e# >=# s# +# 2#) && isTrue# (bLast# ==# 0x7D#)
                                      else if isTrue# (bFirst# ==# 0x5B#)
                                        then isTrue# (e# >=# s# +# 2#) && isTrue# (bLast# ==# 0x5D#)
                                        else isTrue# (e# ==# s# +# 1#)
                                             && isTrue# (bFirst# /=# 0x7D#)
                                             && isTrue# (bFirst# /=# 0x5D#)
                                             && isTrue# (bFirst# /=# 0x2C#)
                                             && isTrue# (bFirst# /=# 0x3A#)
                              in if ok
                                   then do
                                     VPM.unsafeWrite mv (I# k#) (I# s#)
                                     go (k# +# 1#)
                                   else pure Nothing
             go 0# of
        Just v  -> Right v
        Nothing -> fastDocStarts pb idx total

decodeJsonCell :: JOD.Decoder a -> BS.ByteString -> Either JsonE.JsonError a
decodeJsonCell dec jbs =
  let !pb = JBuf.fromByteString jbs
  in case JScan.indexBuffer JScan.defaultBackend pb of
       Left err  -> Left (JsonE.ScanFailure err)
       Right idx -> snd <$> JOD.runDecoderAt JOD.defaultMaxDepth pb idx 0 dec

{-# INLINE jTokOff# #-}
jTokOff# :: ByteArray# -> Int# -> Int#
jTokOff# offs i = word2Int# (word32ToWord# (indexWord32Array# offs i))

{-# INLINE jTokByte# #-}
jTokByte# :: ByteArray# -> ByteArray# -> Int# -> Int#
jTokByte# ba offs i = word2Int# (word8ToWord# (indexWord8Array# ba (jTokOff# offs i)))

-- Walk top-level JSON documents in a tight unboxed depth-tracking loop over
-- 'JScan.siOffsets', writing token indices directly into a mutable primitive
-- vector. Falls back to 'collectNdjsonDocStartsSlow' on malformed JSON or
-- nesting depth exceeding 64 so exact 'JsonE.JsonError' diagnostics are preserved.
fastDocStarts
  :: JBuf.PaddedBuffer
  -> JScan.StructuralIndex
  -> Int
  -> Either JsonE.JsonError (VP.Vector Int)
fastDocStarts pb@(JBuf.PaddedBuffer ba _ _) idx@(JScan.StructuralIndex offs (I# total#)) total
  | total <= 0 = Right VP.empty
  | otherwise  =
      case runST (goInit (max 64 (total `quot` 8))) of
        Nothing -> collectNdjsonDocStartsSlow pb idx total
        Just v  -> Right v
  where
    goInit !initCap = do
      mv0 <- VPM.unsafeNew initCap
      loop 0# 0# (wordToWord64# 0##) 0 initCap mv0

    loop !t# !depth# !bitStk !o !cap !mv
      | isTrue# (t# >=# total#) =
          if isTrue# (depth# ==# 0#)
            then Just <$> VP.unsafeFreeze (VPM.unsafeSlice 0 o mv)
            else pure Nothing
      | isTrue# (depth# ==# 0#) =
          let !b# = jTokByte# ba offs t#
          in if isTrue# (b# ==# 0x7B#) -- '{'
               then pushDoc t# 1# (wordToWord64# 1##) o cap mv
               else if isTrue# (b# ==# 0x5B#) -- '['
                 then pushDoc t# 1# (wordToWord64# 0##) o cap mv
                 else if isTrue# (b# ==# 0x7D#) || isTrue# (b# ==# 0x5D#)
                      || isTrue# (b# ==# 0x2C#) || isTrue# (b# ==# 0x3A#)
                   then pure Nothing
                   else pushDoc t# 0# (wordToWord64# 0##) o cap mv
      | otherwise =
          let !b# = jTokByte# ba offs t#
          in case b# of
               0x7B# -> -- '{'
                 if isTrue# (depth# >=# 64#)
                   then pure Nothing
                   else loop (t# +# 1#) (depth# +# 1#)
                             (or64# (uncheckedShiftL64# bitStk 1#) (wordToWord64# 1##))
                             o cap mv
               0x5B# -> -- '['
                 if isTrue# (depth# >=# 64#)
                   then pure Nothing
                   else loop (t# +# 1#) (depth# +# 1#)
                             (uncheckedShiftL64# bitStk 1#)
                             o cap mv
               0x7D# -> -- '}'
                 if isTrue# (eqWord64# (and64# bitStk (wordToWord64# 1##)) (wordToWord64# 1##))
                   then loop (t# +# 1#) (depth# -# 1#) (uncheckedShiftRL64# bitStk 1#) o cap mv
                   else pure Nothing
               0x5D# -> -- ']'
                 if isTrue# (eqWord64# (and64# bitStk (wordToWord64# 1##)) (wordToWord64# 0##))
                   then loop (t# +# 1#) (depth# -# 1#) (uncheckedShiftRL64# bitStk 1#) o cap mv
                   else pure Nothing
               _ -> loop (t# +# 1#) depth# bitStk o cap mv

    pushDoc !t# !nextDepth# !nextStk !o !cap !mv
      | o < cap = do
          VPM.unsafeWrite mv o (I# t#)
          loop (t# +# 1#) nextDepth# nextStk (o + 1) cap mv
      | otherwise = do
          mv' <- VPM.unsafeGrow mv cap
          VPM.unsafeWrite mv' o (I# t#)
          loop (t# +# 1#) nextDepth# nextStk (o + 1) (cap * 2) mv'

-- Fallback document-start collector using @talos@'s 'JOD.skipValue' so
-- malformed JSON and deep nesting (> 64) preserve exact 'JsonE.JsonError' diagnostics.
collectNdjsonDocStartsSlow
  :: JBuf.PaddedBuffer
  -> JScan.StructuralIndex
  -> Int
  -> Either JsonE.JsonError (VP.Vector Int)
collectNdjsonDocStartsSlow pb idx total = go 0 []
  where
    go !tok !acc
      | tok >= total = Right (VP.fromList (reverse acc))
      | otherwise    =
          case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok JOD.skipValue of
            Left err           -> Left err
            Right (nextTok, _) -> go nextTok (tok : acc)

-- True iff every byte in @sbs@ can appear unescaped in a JSON string (no '"',
-- '\\', or control character < 0x20).
isPlainJsonBytes :: SBS.ShortByteString -> Bool
isPlainJsonBytes (SBSI.SBS ba#) = go 0#
  where
    !len# = sizeofByteArray# ba#
    go !i#
      | isTrue# (i# >=# len#) = True
      | otherwise =
          let !b# = word2Int# (word8ToWord# (indexWord8Array# ba# i#))
          in if isTrue# (b# ==# 0x22#) || isTrue# (b# ==# 0x5C#) || isTrue# (b# <# 0x20#)
               then False
               else go (i# +# 1#)

-- Scan raw JSON string contents starting at @p0#@ (byte immediately after the
-- opening '"') until closing '"' or '\\'. Returns 1# if '\\' is seen, 0# if clean.
-- Safe because Stage 1 verified every JSON string is closed within the buffer.
{-# INLINE hasBackslashBeforeQuote# #-}
hasBackslashBeforeQuote# :: ByteArray# -> Int# -> Int#
hasBackslashBeforeQuote# ba = go
  where
    go !p# =
      let !b# = word2Int# (word8ToWord# (indexWord8Array# ba p#))
      in if isTrue# (b# ==# 0x22#)
           then 0#
           else if isTrue# (b# ==# 0x5C#)
             then 1#
             else go (p# +# 1#)

{-# INLINE isExactNullAt# #-}
isExactNullAt# :: ByteArray# -> Int# -> Bool
isExactNullAt# ba off# =
  eqRawSliceAddr# ba off# 4# "null"# 4#
  && isJsonDelimiter# (word2Int# (word8ToWord# (indexWord8Array# ba (off# +# 4#))))

-- Skip one JSON value starting at token @vTok#@.
-- Returns next token index (>= 0#), or -2# on malformed structure / EOF / depth > 64.
{-# INLINE skipValFast# #-}
skipValFast# :: ByteArray# -> ByteArray# -> Int# -> Int# -> Int#
skipValFast# ba offs total# vTok#
  | isTrue# (vTok# >=# total#) = -2#
  | otherwise =
      let !b# = jTokByte# ba offs vTok#
      in if isTrue# (b# ==# 0x7B#) -- '{'
           then goContainer (vTok# +# 1#) 1# (wordToWord64# 1##)
           else if isTrue# (b# ==# 0x5B#) -- '['
             then goContainer (vTok# +# 1#) 1# (wordToWord64# 0##)
             else if isTrue# (b# ==# 0x2C#) || isTrue# (b# ==# 0x3A#)
                  || isTrue# (b# ==# 0x5D#) || isTrue# (b# ==# 0x7D#)
               then -2#
               else vTok# +# 1#
  where
    goContainer !t# !depth# !bitStk
      | isTrue# (depth# ==# 0#) = t#
      | isTrue# (t# >=# total#) = -2#
      | otherwise =
          let !c# = jTokByte# ba offs t#
          in case c# of
               0x7B# ->
                 if isTrue# (depth# >=# 64#)
                   then -2#
                   else goContainer (t# +# 1#) (depth# +# 1#)
                          (or64# (uncheckedShiftL64# bitStk 1#) (wordToWord64# 1##))
               0x5B# ->
                 if isTrue# (depth# >=# 64#)
                   then -2#
                   else goContainer (t# +# 1#) (depth# +# 1#)
                          (uncheckedShiftL64# bitStk 1#)
               0x7D# ->
                 if isTrue# (eqWord64# (and64# bitStk (wordToWord64# 1##)) (wordToWord64# 1##))
                   then goContainer (t# +# 1#) (depth# -# 1#) (uncheckedShiftRL64# bitStk 1#)
                   else -2#
               0x5D# ->
                 if isTrue# (eqWord64# (and64# bitStk (wordToWord64# 1##)) (wordToWord64# 0##))
                   then goContainer (t# +# 1#) (depth# -# 1#) (uncheckedShiftRL64# bitStk 1#)
                   else -2#
               _ -> goContainer (t# +# 1#) depth# bitStk

-- Early-exit object key lookup for a pre-validated plain UTF-8 key @keyBa#@
-- (no '"', '\\', or control chars).
--
-- Return values:
--   * >= 0# : value token index immediately after the matching key's ':'
--   * -1#   : key is genuinely absent in a clean unescaped object
--   * -2#   : escaped key encountered, non-object token, or malformed syntax
findKeyFast#
  :: ByteArray# -> ByteArray# -> Int# -> Int# -> ByteArray# -> Int# -> Int#
findKeyFast# ba offs total# objTok# keyBa# keyLen#
  | isTrue# (objTok# >=# total#) = -2#
  | isTrue# (jTokByte# ba offs objTok# /=# 0x7B#) = -2#
  | otherwise =
      let !t1# = objTok# +# 1#
      in if isTrue# (t1# >=# total#)
           then -2#
           else if isTrue# (jTokByte# ba offs t1# ==# 0x7D#)
             then -1#
             else goKey t1#
  where
    goKey !t#
      | isTrue# (t# +# 2# >=# total#) = -2#
      | otherwise =
          let !kp#       = jTokOff# offs t#
              !kb#       = word2Int# (word8ToWord# (indexWord8Array# ba kp#))
              !colonTok# = t# +# 1#
              !colonOff# = jTokOff# offs colonTok#
              !cb#       = word2Int# (word8ToWord# (indexWord8Array# ba colonOff#))
          in if isTrue# (kb# /=# 0x22#) || isTrue# (cb# /=# 0x3A#)
               then -2#
               else
                 let !closePos# = kp# +# 1# +# keyLen#
                     !valTok#   = t# +# 2#
                 in if isTrue# (closePos# <# colonOff#)
                       && isTrue# (word2Int# (word8ToWord# (indexWord8Array# ba closePos#)) ==# 0x22#)
                       && eqRawSliceByteArray# ba (kp# +# 1#) keyLen# keyBa# keyLen#
                      then valTok#
                      else if isTrue# (hasBackslashBeforeQuote# ba (kp# +# 1#) /=# 0#)
                        then -2#
                        else
                          let !sepTok# = skipValFast# ba offs total# valTok#
                          in if isTrue# (sepTok# <# 0#) || isTrue# (sepTok# >=# total#)
                               then -2#
                               else case jTokByte# ba offs sepTok# of
                                 0x2C# -> goKey (sepTok# +# 1#)
                                 0x7D# -> -1#
                                 _     -> -2#

-- Early-exit nested object path lookup for a non-empty list of pre-validated
-- plain UTF-8 keys. Returns value token index (>= 0#), -1# (absent), or -2# (fallback).
findPathFast#
  :: ByteArray# -> ByteArray# -> Int# -> Int# -> [SBS.ShortByteString] -> Int#
findPathFast# _  _    _      _     []       = -2#
findPathFast# ba offs total# tok0# (k0:ks0) = go tok0# k0 ks0
  where
    go !tok# (SBSI.SBS keyBa#) rest =
      let !vTok# = findKeyFast# ba offs total# tok# keyBa# (sizeofByteArray# keyBa#)
      in case rest of
           [] -> vTok#
           (kNext:ksNext)
             | isTrue# (vTok# <# 0#) -> vTok#
             | otherwise             -> go vTok# kNext ksNext

-- Compare JSON string starting at @vp#@ (where @ba[vp#] == '"'@) against
-- pre-validated plain UTF-8 target @tgtBa#@.
-- Returns: 1# (match), 0# (clean non-match), -1# (contains '\\', fallback to decodeText).
{-# INLINE eqJsonStringAt# #-}
eqJsonStringAt# :: ByteArray# -> Int# -> Int# -> ByteArray# -> Int# -> Int#
eqJsonStringAt# ba vp# nextBound# tgtBa# tgtLen# =
  let !closePos# = vp# +# 1# +# tgtLen#
  in if isTrue# (closePos# <# nextBound#)
        && isTrue# (word2Int# (word8ToWord# (indexWord8Array# ba closePos#)) ==# 0x22#)
        && eqRawSliceByteArray# ba (vp# +# 1#) tgtLen# tgtBa# tgtLen#
       then 1#
       else if isTrue# (hasBackslashBeforeQuote# ba (vp# +# 1#) /=# 0#)
         then -1#
         else 0#

-- Check whether JSON string starting at @vp#@ (where @ba[vp#] == '"'@) starts
-- with pre-validated plain UTF-8 prefix @pfxBa#@.
-- Returns: 1# (prefix match), 0# (clean non-match), -1# (contains '\\', fallback to decodeText).
{-# INLINE hasPrefixJsonStringAt# #-}
hasPrefixJsonStringAt# :: ByteArray# -> Int# -> Int# -> ByteArray# -> Int# -> Int#
hasPrefixJsonStringAt# ba vp# nextBound# pfxBa# pfxLen# =
  let !endPfx# = vp# +# 1# +# pfxLen#
  in if isTrue# (endPfx# <# nextBound#)
        && eqRawSliceByteArray# ba (vp# +# 1#) pfxLen# pfxBa# pfxLen#
       then 1#
       else if isTrue# (hasBackslashBeforeQuote# ba (vp# +# 1#) /=# 0#)
         then -1#
         else 0#

--------------------------------------------------------------------------------
-- CSV column index helper
--------------------------------------------------------------------------------

-- | Look up the 0-based column index of @name@ in a CSV 'COD.HeaderMap'.
{-# INLINE csvColIndexOf #-}
csvColIndexOf
  :: COD.HeaderMap -- ^ @hm@ — parsed CSV header map
  -> T.Text        -- ^ @name@ — column name
  -> Either QueryError Int
csvColIndexOf hm name =
  case COD.lookupHeader hm name of
    Nothing  -> Left (MissingField name)
    Just idx -> Right idx

-- | Look up raw cell bytes for a CSV row (used by pass-through setters).
-- Returns 'BS.empty' for non-'CsvBatchSource' sources or out-of-range @colIdx@.
--
-- __Preconditions:__
--
-- * For 'CsvBatchSource', \(0 \le \mathrm{rowInBatch} < \mathrm{VP.length}\;\mathrm{cbsRowIdxs}\).
{-# INLINE csvRowRawCell #-}
csvRowRawCell
  :: BatchSource -- ^ @src@ — backing batch source
  -> Int         -- ^ @rowInBatch@ — 0-based row index within the batch
  -> Int         -- ^ @colIdx@ — 0-based CSV column index
  -> BS.ByteString
csvRowRawCell (CsvBatchSource _ pb@(CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ _) _ rowIdxs) rowInBatch (I# colIdx#) =
  let !(I# r#) = VP.unsafeIndex rowIdxs rowInBatch
      !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
  in if isTrue# (colIdx# <# 0#) || isTrue# (colIdx# >=# nC#)
       then BS.empty
       else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
            in CBuf.sliceToByteString pb (I# s#) (I# e#)
csvRowRawCell _ _ _ = BS.empty

-- | Decode a single CSV cell as 'T.Text' at @(rowInBatch, colIdx)@.
--
-- __Preconditions:__
--
-- * For 'CsvBatchSource', \(0 \le \mathrm{rowInBatch} < \mathrm{VP.length}\;\mathrm{cbsRowIdxs}\).
{-# INLINE csvCellTextAt #-}
csvCellTextAt
  :: BatchSource -- ^ @src@ — backing batch source
  -> Int         -- ^ @rowInBatch@ — 0-based row index within the batch
  -> Int         -- ^ @colIdx@ — 0-based CSV column index
  -> Either QueryError T.Text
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
-- Raw-Byte Predicate -> Mask Evaluation (walks active bits via TZCNT)
--------------------------------------------------------------------------------

-- | Evaluate @colName == target@ across active rows of @bf@, returning a
-- sub-mask of 'bfActive' without allocating 'T.Text' on CSV or NDJSON sources.
--
-- >>> let Right [bf] = csvToBatches COpts.defaultCsvOptions 64 ("sym\nAAPL\nNVDA\nAAPL\n" :: BS.ByteString)
-- >>> fmap maskToList (evalEqTextMask "sym" "AAPL" bf)
-- Right [True,False,True]
evalEqTextMask
  :: T.Text     -- ^ @colName@ — target text column name
  -> T.Text     -- ^ @target@ — literal value to match
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalEqTextMask colName target bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColText tv)            -> Right (evalTextVecMask (== target) (bfActive bf) tv)
    Just (ColDictText codes d)   -> evalDictText32Mask colName (== target) (bfActive bf) codes d
    Just (ColDictText8 codes d)  -> evalDictText8Mask  colName (== target) (bfActive bf) codes d
    Just (ColOptText tv)         -> Right (evalOptTextVecMask (== target) (bfActive bf) tv)
    Just _                       -> Left (TypeMismatch colName "Expected Text column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      evalEqJsonPathMask (bfJsonPrefix bf ++ [colName]) target (bf { bfJsonPrefix = [] })
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !shortTgt = SBS.toShort (TE.encodeUtf8 target)
            !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
            !missHit   = allowMiss && T.null target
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
                            then missHit
                            else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                 in eqSliceShort# shortTgt ba s# e# hq# opts
                        !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                    in go (w .&. (w - 1)) acc'
          in go w0 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff   = slot * stride
                !shortTgt  = SBS.toShort (TE.encodeUtf8 target)
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
                !missHit   = allowMiss && T.null target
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
                               !s# = int32ToInt# s32#
                               !e# = int32ToInt# e32#
                               !hit = if isTrue# (s# <# 0#)
                                        then missHit
                                        else eqAddrShort# shortTgt base# s# e#
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      NdjsonBatchSource pb idx docStarts ->
        evalNdjsonEqPath [colName] target (bfActive bf) pb idx docStarts
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing                     -> Left (MissingField colName)
        Just (ColText tv)           -> Right (evalTextVecMask (== target) (bfActive bf) tv)
        Just (ColDictText codes d)  -> evalDictText32Mask colName (== target) (bfActive bf) codes d
        Just (ColDictText8 codes d) -> evalDictText8Mask  colName (== target) (bfActive bf) codes d
        Just (ColOptText tv)        -> Right (evalOptTextVecMask (== target) (bfActive bf) tv)
        Just _                      -> Left (TypeMismatch colName "Expected Text column")

-- | Evaluate @colName \`elem\` targets@ across active rows without 'T.Text' allocation on CSV or NDJSON.
evalInTextMask
  :: T.Text     -- ^ @colName@ — target text column name
  -> [T.Text]   -- ^ @targets@ — literal values to match
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalInTextMask colName targets bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColText tv)           -> Right (evalTextVecMask (`elem` targets) (bfActive bf) tv)
    Just (ColDictText codes d)  -> evalDictText32Mask colName (`elem` targets) (bfActive bf) codes d
    Just (ColDictText8 codes d) -> evalDictText8Mask  colName (`elem` targets) (bfActive bf) codes d
    Just (ColOptText tv)        -> Right (evalOptTextVecMask (`elem` targets) (bfActive bf) tv)
    Just _                      -> Left (TypeMismatch colName "Expected Text column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      evalInJsonPathMask (bfJsonPrefix bf ++ [colName]) targets (bf { bfJsonPrefix = [] })
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !shortTgts = map (SBS.toShort . TE.encodeUtf8) targets
            !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
            !missHit   = allowMiss && (T.empty `elem` targets)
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
                            then missHit
                            else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                 in matchAny ba s# e# shortTgts
                        !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                    in go (w .&. (w - 1)) acc'
          in go w0 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff   = slot * stride
                !shortTgts = map (SBS.toShort . TE.encodeUtf8) targets
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
                !missHit   = allowMiss && (T.empty `elem` targets)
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
                               !s# = int32ToInt# s32#
                               !e# = int32ToInt# e32#
                               !hit = if isTrue# (s# <# 0#)
                                        then missHit
                                        else matchAny s# e# shortTgts
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      NdjsonBatchSource pb idx docStarts ->
        evalNdjsonInPath [colName] targets (bfActive bf) pb idx docStarts
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing                     -> Left (MissingField colName)
        Just (ColText tv)           -> Right (evalTextVecMask (`elem` targets) (bfActive bf) tv)
        Just (ColDictText codes d)  -> evalDictText32Mask colName (`elem` targets) (bfActive bf) codes d
        Just (ColDictText8 codes d) -> evalDictText8Mask  colName (`elem` targets) (bfActive bf) codes d
        Just (ColOptText tv)        -> Right (evalOptTextVecMask (`elem` targets) (bfActive bf) tv)
        Just _                      -> Left (TypeMismatch colName "Expected Text column")

-- | Evaluate @pfx \`T.isPrefixOf\` colName@ across active rows without 'T.Text' allocation on CSV or NDJSON.
evalPrefixTextMask
  :: T.Text     -- ^ @colName@ — target text column name
  -> T.Text     -- ^ @pfx@ — literal UTF-8 prefix
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalPrefixTextMask colName pfx bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColText tv)           -> Right (evalTextVecMask (pfx `T.isPrefixOf`) (bfActive bf) tv)
    Just (ColDictText codes d)  -> evalDictText32Mask colName (pfx `T.isPrefixOf`) (bfActive bf) codes d
    Just (ColDictText8 codes d) -> evalDictText8Mask  colName (pfx `T.isPrefixOf`) (bfActive bf) codes d
    Just (ColOptText tv)        -> Right (evalOptTextVecMask (pfx `T.isPrefixOf`) (bfActive bf) tv)
    Just _                      -> Left (TypeMismatch colName "Expected Text column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      evalPrefixJsonPathMask (bfJsonPrefix bf ++ [colName]) pfx (bf { bfJsonPrefix = [] })
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !shortPfx  = SBS.toShort (TE.encodeUtf8 pfx)
            !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
            !missHit   = allowMiss && T.null pfx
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
                            then missHit
                            else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                 in hasPrefixSliceShort# shortPfx ba s# e# hq# opts
                        !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                    in go (w .&. (w - 1)) acc'
          in go w0 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff   = slot * stride
                !shortPfx  = SBS.toShort (TE.encodeUtf8 pfx)
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
                !missHit   = allowMiss && T.null pfx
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
                               !s# = int32ToInt# s32#
                               !e# = int32ToInt# e32#
                               !hit = if isTrue# (s# <# 0#)
                                        then missHit
                                        else hasPrefixAddrShort# shortPfx base# s# e#
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      NdjsonBatchSource pb idx docStarts ->
        evalNdjsonPrefixPath [colName] pfx (bfActive bf) pb idx docStarts
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing                     -> Left (MissingField colName)
        Just (ColText tv)           -> Right (evalTextVecMask (pfx `T.isPrefixOf`) (bfActive bf) tv)
        Just (ColDictText codes d)  -> evalDictText32Mask colName (pfx `T.isPrefixOf`) (bfActive bf) codes d
        Just (ColDictText8 codes d) -> evalDictText8Mask  colName (pfx `T.isPrefixOf`) (bfActive bf) codes d
        Just (ColOptText tv)        -> Right (evalOptTextVecMask (pfx `T.isPrefixOf`) (bfActive bf) tv)
        Just _                      -> Left (TypeMismatch colName "Expected Text column")

-- | Evaluate a text predicate @predFn@ over a 32-bit dictionary-encoded column
-- ('ColDictText'). Tests @predFn@ once per entry of @dict@ (\(O(D)\)) and
-- dispatches matching codes through 128-bit SIMD 'maskCmpWord32Eq' (for
-- \(1 \dots 4\) hits) or an unboxed byte lookup table (for \(> 4\) hits).
--
-- __Preconditions:__
--
-- * \(\mathrm{VP.length}\;\mathrm{codes} \ge \mathrm{maskLen}\;\mathrm{active}\)
-- * Every active code \(c \in \mathrm{codes}\) satisfies
--   \(0 \le c < \mathrm{V.length}\;\mathrm{dict}\).
--
-- >>> let d = V.fromList ["AAPL", "NVDA", "MSFT"]
-- >>> let bf = memBatch 4 [("sym", ColDictText (VP.fromList [0, 1, 0, 2]) d)]
-- >>> fmap maskToList (evalEqTextMask "sym" "AAPL" bf)
-- Right [True,False,True,False]
evalDictText32Mask
  :: T.Text            -- ^ @colName@ — column name for diagnostics
  -> (T.Text -> Bool)  -- ^ @predFn@ — predicate evaluated once per dictionary entry
  -> Mask              -- ^ @active@ — active-row bitmask
  -> VP.Vector Word32  -- ^ @codes@ — per-row 32-bit dictionary codes
  -> V.Vector T.Text   -- ^ @dict@ — dictionary of text entries
  -> Either QueryError Mask
evalDictText32Mask colName predFn active@(Mask n activeWs) codes dict
  | VP.length codes < n =
      Left (CustomQueryError ("Dictionary code vector shorter than batch in column: " <> colName))
  | otherwise =
      let !dLen = V.length dict
          collect !i !cnt !acc
            | i >= dLen = (cnt, reverse acc)
            | predFn (V.unsafeIndex dict i) =
                let !acc' = if cnt < 4 then fromIntegral i : acc else acc
                in collect (i + 1) (cnt + 1) acc'
            | otherwise = collect (i + 1) cnt acc
          !(matchCount, smallHits) = collect 0 (0 :: Int) []
      in if matchCount == 0
           then Right (maskFalse n)
           else if matchCount == dLen && dLen > 0
             then Right active
             else case smallHits of
               [c0]             | matchCount == 1 -> Right (maskCmpWord32Eq c0 active codes)
               [c0, c1]         | matchCount == 2 ->
                 Right (maskOr (maskCmpWord32Eq c0 active codes)
                               (maskCmpWord32Eq c1 active codes))
               [c0, c1, c2]     | matchCount == 3 ->
                 Right (maskOr (maskOr (maskCmpWord32Eq c0 active codes)
                                       (maskCmpWord32Eq c1 active codes))
                               (maskCmpWord32Eq c2 active codes))
               [c0, c1, c2, c3] | matchCount == 4 ->
                 Right (maskOr (maskOr (maskCmpWord32Eq c0 active codes)
                                       (maskCmpWord32Eq c1 active codes))
                               (maskOr (maskCmpWord32Eq c2 active codes)
                                       (maskCmpWord32Eq c3 active codes)))
               _ ->
                 let !hitTbl = VP.generate dLen (\i -> if predFn (V.unsafeIndex dict i) then (1 :: Word8) else 0)
                     !nw = VP.length activeWs
                 in runST $ do
                      mw <- VPM.replicate nw (0 :: Word64)
                      let goW !wIdx
                            | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
                            | otherwise  =
                                let !base = wIdx `shiftL` 6
                                    !w0   = VP.unsafeIndex activeWs wIdx
                                    goB !w !acc
                                      | w == 0    = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1)
                                      | otherwise =
                                          let !bit = countTrailingZeros w
                                              !c   = fromIntegral (VP.unsafeIndex codes (base + bit)) :: Int
                                          in if c < 0 || c >= dLen
                                               then pure (Left (CustomQueryError
                                                 ("Dictionary code out of bounds in column: " <> colName)))
                                               else
                                                 let !acc' = if VP.unsafeIndex hitTbl c /= 0
                                                               then acc .|. (1 `shiftL` bit)
                                                               else acc
                                                 in goB (w .&. (w - 1)) acc'
                                in goB w0 0
                      goW 0

-- | Evaluate a text predicate @predFn@ over an 8-bit dictionary-encoded column
-- ('ColDictText8'). Tests @predFn@ once per entry of @dict@ (\(O(D)\)) and
-- dispatches matching codes through 128-bit SIMD 'maskCmpWord8Eq' (for
-- \(1 \dots 4\) hits) or an unboxed byte lookup table (for \(> 4\) hits).
--
-- __Preconditions:__
--
-- * \(\mathrm{VP.length}\;\mathrm{codes} \ge \mathrm{maskLen}\;\mathrm{active}\)
-- * Every active code \(c \in \mathrm{codes}\) satisfies
--   \(0 \le c < \mathrm{V.length}\;\mathrm{dict}\).
--
-- >>> let d = V.fromList ["AAPL", "NVDA", "MSFT"]
-- >>> let bf = memBatch 4 [("sym", ColDictText8 (VP.fromList [0, 1, 0, 2]) d)]
-- >>> fmap maskToList (evalPrefixTextMask "sym" "N" bf)
-- Right [False,True,False,False]
evalDictText8Mask
  :: T.Text           -- ^ @colName@ — column name for diagnostics
  -> (T.Text -> Bool) -- ^ @predFn@ — predicate evaluated once per dictionary entry
  -> Mask             -- ^ @active@ — active-row bitmask
  -> VP.Vector Word8  -- ^ @codes@ — per-row 8-bit dictionary codes
  -> V.Vector T.Text  -- ^ @dict@ — dictionary of text entries
  -> Either QueryError Mask
evalDictText8Mask colName predFn active@(Mask n activeWs) codes dict
  | VP.length codes < n =
      Left (CustomQueryError ("Dictionary code vector shorter than batch in column: " <> colName))
  | otherwise =
      let !dLen = min 256 (V.length dict)
          collect !i !cnt !acc
            | i >= dLen = (cnt, reverse acc)
            | predFn (V.unsafeIndex dict i) =
                let !acc' = if cnt < 4 then fromIntegral i : acc else acc
                in collect (i + 1) (cnt + 1) acc'
            | otherwise = collect (i + 1) cnt acc
          !(matchCount, smallHits) = collect 0 (0 :: Int) []
      in if matchCount == 0
           then Right (maskFalse n)
           else if matchCount == dLen && dLen > 0
             then Right active
             else case smallHits of
               [c0]             | matchCount == 1 -> Right (maskCmpWord8Eq c0 active codes)
               [c0, c1]         | matchCount == 2 ->
                 Right (maskOr (maskCmpWord8Eq c0 active codes)
                               (maskCmpWord8Eq c1 active codes))
               [c0, c1, c2]     | matchCount == 3 ->
                 Right (maskOr (maskOr (maskCmpWord8Eq c0 active codes)
                                       (maskCmpWord8Eq c1 active codes))
                               (maskCmpWord8Eq c2 active codes))
               [c0, c1, c2, c3] | matchCount == 4 ->
                 Right (maskOr (maskOr (maskCmpWord8Eq c0 active codes)
                                       (maskCmpWord8Eq c1 active codes))
                               (maskOr (maskCmpWord8Eq c2 active codes)
                                       (maskCmpWord8Eq c3 active codes)))
               _ ->
                 let !hitTbl = VP.generate dLen (\i -> if predFn (V.unsafeIndex dict i) then (1 :: Word8) else 0)
                     !nw = VP.length activeWs
                 in runST $ do
                      mw <- VPM.replicate nw (0 :: Word64)
                      let goW !wIdx
                            | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
                            | otherwise  =
                                let !base = wIdx `shiftL` 6
                                    !w0   = VP.unsafeIndex activeWs wIdx
                                    goB !w !acc
                                      | w == 0    = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1)
                                      | otherwise =
                                          let !bit = countTrailingZeros w
                                              !c   = fromIntegral (VP.unsafeIndex codes (base + bit)) :: Int
                                          in if c >= dLen
                                               then pure (Left (CustomQueryError
                                                 ("Dictionary code out of bounds in column: " <> colName)))
                                               else
                                                 let !acc' = if VP.unsafeIndex hitTbl c /= 0
                                                               then acc .|. (1 `shiftL` bit)
                                                               else acc
                                                 in goB (w .&. (w - 1)) acc'
                                in goB w0 0
                      goW 0

-- | Evaluate @path == target@ for a nested JSON path across active rows of @bf@,
-- comparing raw UTF-8 bytes directly on 'NdjsonBatchSource' without allocating 'T.Text'.
evalEqJsonPathMask
  :: [T.Text]   -- ^ @path@ — JSON object key path segments
  -> T.Text     -- ^ @target@ — literal value to match
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalEqJsonPathMask path0 target bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
       NdjsonBatchSource pb idx docStarts ->
         evalNdjsonEqPath path target (bfActive bf) pb idx docStarts
       _ -> do
         tv <- readJsonPathText path (bf { bfJsonPrefix = [] })
         Right (evalTextVecMask (== target) (bfActive bf) tv)

-- | Evaluate @path \`elem\` targets@ for a nested JSON path across active rows
-- of @bf@, comparing raw UTF-8 bytes directly on 'NdjsonBatchSource'.
evalInJsonPathMask
  :: [T.Text]   -- ^ @path@ — JSON object key path segments
  -> [T.Text]   -- ^ @targets@ — literal values to match
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalInJsonPathMask path0 targets bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
       NdjsonBatchSource pb idx docStarts ->
         evalNdjsonInPath path targets (bfActive bf) pb idx docStarts
       _ -> do
         tv <- readJsonPathText path (bf { bfJsonPrefix = [] })
         Right (evalTextVecMask (`elem` targets) (bfActive bf) tv)

-- | Evaluate @pfx \`T.isPrefixOf\` path@ for a nested JSON path across active
-- rows of @bf@, comparing raw UTF-8 bytes directly on 'NdjsonBatchSource'.
evalPrefixJsonPathMask
  :: [T.Text]   -- ^ @path@ — JSON object key path segments
  -> T.Text     -- ^ @pfx@ — literal UTF-8 prefix
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalPrefixJsonPathMask path0 pfx bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
       NdjsonBatchSource pb idx docStarts ->
         evalNdjsonPrefixPath path pfx (bfActive bf) pb idx docStarts
       _ -> do
         tv <- readJsonPathText path (bf { bfJsonPrefix = [] })
         Right (evalTextVecMask (pfx `T.isPrefixOf`) (bfActive bf) tv)

evalNdjsonEqPath
  :: [T.Text] -> T.Text -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError Mask
evalNdjsonEqPath path target active@(Mask n activeWs) pb@(JBuf.PaddedBuffer ba (I# rawLen#) _) idx@(JScan.StructuralIndex offs (I# total#)) docStarts =
  let !sbsPath = map (SBS.toShort . TE.encodeUtf8) path
      !tgtSbs@(SBSI.SBS tgtBa#) = SBS.toShort (TE.encodeUtf8 target)
      !tgtLen# = sizeofByteArray# tgtBa#
      !canFast = not (null sbsPath) && all isPlainJsonBytes sbsPath && isPlainJsonBytes tgtSbs
      !fallbackDec = JQ.runObjectQuery (JQ.fieldPath @T.Text path)
      !nw = VP.length activeWs
  in if not canFast
       then do
         tv <- extractNdjsonText path active pb idx docStarts
         Right (evalTextVecMask (== target) active tv)
       else runST $ do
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
                                 !(I# tok#) = VP.unsafeIndex docStarts i
                                 !valTok# = findPathFast# ba offs total# tok# sbsPath
                             in if isTrue# (valTok# >=# 0#)
                                  then
                                    let !vp# = jTokOff# offs valTok#
                                        !vb# = word2Int# (word8ToWord# (indexWord8Array# ba vp#))
                                    in if isTrue# (vb# ==# 0x22#)
                                         then
                                           let !nextBound# = if isTrue# (valTok# +# 1# <# total#)
                                                               then jTokOff# offs (valTok# +# 1#)
                                                               else rawLen#
                                               !cmp# = eqJsonStringAt# ba vp# nextBound# tgtBa# tgtLen#
                                           in if isTrue# (cmp# ==# 1#)
                                                then goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                                                else if isTrue# (cmp# ==# 0#)
                                                  then goB (w .&. (w - 1)) acc
                                                  else case JOD.runDecoderAt JOD.defaultMaxDepth pb idx (I# valTok#) JOD.decodeText of
                                                    Right (_, t) ->
                                                      let !acc' = if t == target then acc .|. (1 `shiftL` bit) else acc
                                                      in goB (w .&. (w - 1)) acc'
                                                    Left _ -> fallbackRow (I# tok#) bit w acc
                                         else fallbackRow (I# tok#) bit w acc
                                  else fallbackRow (I# tok#) bit w acc
                       fallbackRow !tok !bit !w !acc =
                         case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok fallbackDec of
                           Left err     -> pure (Left (JsonSourceError err))
                           Right (_, t) ->
                             let !acc' = if t == target then acc .|. (1 `shiftL` bit) else acc
                             in goB (w .&. (w - 1)) acc'
                   in goB w0 0
         goW 0

evalNdjsonInPath
  :: [T.Text] -> [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError Mask
evalNdjsonInPath path targets active@(Mask n activeWs) pb@(JBuf.PaddedBuffer ba (I# rawLen#) _) idx@(JScan.StructuralIndex offs (I# total#)) docStarts =
  let !sbsPath  = map (SBS.toShort . TE.encodeUtf8) path
      !sbsTgts  = map (SBS.toShort . TE.encodeUtf8) targets
      !canFast  = not (null sbsPath) && all isPlainJsonBytes sbsPath && all isPlainJsonBytes sbsTgts
      !fallbackDec = JQ.runObjectQuery (JQ.fieldPath @T.Text path)
      !nw = VP.length activeWs
      matchAnyRaw _ _ [] = False
      matchAnyRaw vp# nextBound# (SBSI.SBS tBa# : ts) =
        let !tLen# = sizeofByteArray# tBa#
            !closePos# = vp# +# 1# +# tLen#
        in (isTrue# (closePos# <# nextBound#)
            && isTrue# (word2Int# (word8ToWord# (indexWord8Array# ba closePos#)) ==# 0x22#)
            && eqRawSliceByteArray# ba (vp# +# 1#) tLen# tBa# tLen#)
           || matchAnyRaw vp# nextBound# ts
  in if not canFast
       then do
         tv <- extractNdjsonText path active pb idx docStarts
         Right (evalTextVecMask (`elem` targets) active tv)
       else runST $ do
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
                                 !(I# tok#) = VP.unsafeIndex docStarts i
                                 !valTok# = findPathFast# ba offs total# tok# sbsPath
                             in if isTrue# (valTok# >=# 0#)
                                  then
                                    let !vp# = jTokOff# offs valTok#
                                        !vb# = word2Int# (word8ToWord# (indexWord8Array# ba vp#))
                                    in if isTrue# (vb# ==# 0x22#)
                                         then
                                           let !nextBound# = if isTrue# (valTok# +# 1# <# total#)
                                                               then jTokOff# offs (valTok# +# 1#)
                                                               else rawLen#
                                           in if matchAnyRaw vp# nextBound# sbsTgts
                                                then goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                                                else if isTrue# (hasBackslashBeforeQuote# ba (vp# +# 1#) ==# 0#)
                                                  then goB (w .&. (w - 1)) acc
                                                  else case JOD.runDecoderAt JOD.defaultMaxDepth pb idx (I# valTok#) JOD.decodeText of
                                                    Right (_, t) ->
                                                      let !acc' = if t `elem` targets then acc .|. (1 `shiftL` bit) else acc
                                                      in goB (w .&. (w - 1)) acc'
                                                    Left _ -> fallbackRow (I# tok#) bit w acc
                                         else fallbackRow (I# tok#) bit w acc
                                  else fallbackRow (I# tok#) bit w acc
                       fallbackRow !tok !bit !w !acc =
                         case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok fallbackDec of
                           Left err     -> pure (Left (JsonSourceError err))
                           Right (_, t) ->
                             let !acc' = if t `elem` targets then acc .|. (1 `shiftL` bit) else acc
                             in goB (w .&. (w - 1)) acc'
                   in goB w0 0
         goW 0

evalNdjsonPrefixPath
  :: [T.Text] -> T.Text -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError Mask
evalNdjsonPrefixPath path pfx active@(Mask n activeWs) pb@(JBuf.PaddedBuffer ba (I# rawLen#) _) idx@(JScan.StructuralIndex offs (I# total#)) docStarts =
  let !sbsPath = map (SBS.toShort . TE.encodeUtf8) path
      !pfxSbs@(SBSI.SBS pfxBa#) = SBS.toShort (TE.encodeUtf8 pfx)
      !pfxLen# = sizeofByteArray# pfxBa#
      !canFast = not (null sbsPath) && all isPlainJsonBytes sbsPath && isPlainJsonBytes pfxSbs
      !fallbackDec = JQ.runObjectQuery (JQ.fieldPath @T.Text path)
      !nw = VP.length activeWs
  in if not canFast
       then do
         tv <- extractNdjsonText path active pb idx docStarts
         Right (evalTextVecMask (pfx `T.isPrefixOf`) active tv)
       else runST $ do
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
                                 !(I# tok#) = VP.unsafeIndex docStarts i
                                 !valTok# = findPathFast# ba offs total# tok# sbsPath
                             in if isTrue# (valTok# >=# 0#)
                                  then
                                    let !vp# = jTokOff# offs valTok#
                                        !vb# = word2Int# (word8ToWord# (indexWord8Array# ba vp#))
                                    in if isTrue# (vb# ==# 0x22#)
                                         then
                                           let !nextBound# = if isTrue# (valTok# +# 1# <# total#)
                                                               then jTokOff# offs (valTok# +# 1#)
                                                               else rawLen#
                                               !cmp# = hasPrefixJsonStringAt# ba vp# nextBound# pfxBa# pfxLen#
                                           in if isTrue# (cmp# ==# 1#)
                                                then goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                                                else if isTrue# (cmp# ==# 0#)
                                                  then goB (w .&. (w - 1)) acc
                                                  else case JOD.runDecoderAt JOD.defaultMaxDepth pb idx (I# valTok#) JOD.decodeText of
                                                    Right (_, t) ->
                                                      let !acc' = if pfx `T.isPrefixOf` t then acc .|. (1 `shiftL` bit) else acc
                                                      in goB (w .&. (w - 1)) acc'
                                                    Left _ -> fallbackRow (I# tok#) bit w acc
                                         else fallbackRow (I# tok#) bit w acc
                                  else fallbackRow (I# tok#) bit w acc
                       fallbackRow !tok !bit !w !acc =
                         case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok fallbackDec of
                           Left err     -> pure (Left (JsonSourceError err))
                           Right (_, t) ->
                             let !acc' = if pfx `T.isPrefixOf` t then acc .|. (1 `shiftL` bit) else acc
                             in goB (w .&. (w - 1)) acc'
                   in goB w0 0
         goW 0

-- | Evaluate a non-null \/ non-empty check on @colName@ across active rows of @bf@.
evalNonEmptyMask
  :: T.Text     -- ^ @colName@ — column name to check
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalNonEmptyMask colName bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Right (maskFalse (bfLen bf))
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColOptDouble _ v)     -> Right (maskAnd (bfActive bf) v)
    Just (ColOptInt64  _ v)     -> Right (maskAnd (bfActive bf) v)
    Just (ColOptText tv)        -> Right (evalMaybeVecMask (bfActive bf) tv)
    Just (ColText tv)           -> Right (evalTextVecMask (not . T.null) (bfActive bf) tv)
    Just (ColDictText codes d)  -> evalDictText32Mask colName (not . T.null) (bfActive bf) codes d
    Just (ColDictText8 codes d) -> evalDictText8Mask  colName (not . T.null) (bfActive bf) codes d
    Just _                      -> Right (bfActive bf)
    Nothing | not (null (bfJsonPrefix bf)) ->
      evalNonEmptyJsonPath (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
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
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ _) ->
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
                               !s# = int32ToInt# s32#
                               !e# = int32ToInt# e32#
                               !hit = isTrue# (s# >=# 0#) && not (isNullAddr# base# s# e#)
                               !acc' = if hit then acc .|. (1 `shiftL` bit) else acc
                           in go (w .&. (w - 1)) acc'
                 in go w0 0
      NdjsonBatchSource pb idx docStarts ->
        extractNdjsonNonEmpty [colName] (bfActive bf) pb idx docStarts
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing                     -> Right (maskFalse (bfLen bf))
        Just (ColOptDouble _ v)     -> Right (maskAnd (bfActive bf) v)
        Just (ColOptInt64  _ v)     -> Right (maskAnd (bfActive bf) v)
        Just (ColOptText tv)        -> Right (evalMaybeVecMask (bfActive bf) tv)
        Just (ColText tv)           -> Right (evalTextVecMask (not . T.null) (bfActive bf) tv)
        Just (ColDictText codes d)  -> evalDictText32Mask colName (not . T.null) (bfActive bf) codes d
        Just (ColDictText8 codes d) -> evalDictText8Mask  colName (not . T.null) (bfActive bf) codes d
        Just _                      -> Right (bfActive bf)

-- | Evaluate a non-null \/ non-empty check for a nested JSON @path@ across
-- active rows (works on NDJSON and JSON-embedded-in-CSV sources).
evalNonEmptyJsonPath
  :: [T.Text]   -- ^ @path@ — JSON object key path segments
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalNonEmptyJsonPath path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
    NdjsonBatchSource pb idx docStarts ->
      extractNdjsonNonEmpty path (bfActive bf) pb idx docStarts
    CsvBatchSource{} -> evalNonEmptyJsonInCsv path bf
    CsvProjSource{}  -> evalNonEmptyJsonInCsv path bf
    MemBatchSource{} -> case path of
      [colName] -> evalNonEmptyMask colName (bf { bfJsonPrefix = [] })
      _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")

nonNullJsonValDec :: JOD.Decoder Bool
nonNullJsonValDec = do
  ty <- JOD.peekType
  case ty of
    JOD.JNull   -> False <$ JOD.decodeNull
    JOD.JString -> not . T.null <$> JOD.decodeText
    _           -> True <$ JOD.skipValue

extractNdjsonNonEmpty
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError Mask
extractNdjsonNonEmpty path (Mask n activeWs) pb@(JBuf.PaddedBuffer ba _ _) idx@(JScan.StructuralIndex offs (I# total#)) docStarts =
  let !sbsPath  = map (SBS.toShort . TE.encodeUtf8) path
      !canFast  = not (null sbsPath) && all isPlainJsonBytes sbsPath
      !dec      = JQ.runObjectQuery (JQ.fieldOptPathWith path nonNullJsonValDec)
      !nw       = VP.length activeWs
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
                               !(I# tok#) = VP.unsafeIndex docStarts i
                           in if not canFast
                                then fallbackRow (I# tok#) bit w acc
                                else
                                  let !valTok# = findPathFast# ba offs total# tok# sbsPath
                                  in if isTrue# (valTok# ==# -1#)
                                       then goB (w .&. (w - 1)) acc
                                       else if isTrue# (valTok# >=# 0#)
                                         then
                                           let !vp# = jTokOff# offs valTok#
                                               !vb# = word2Int# (word8ToWord# (indexWord8Array# ba vp#))
                                           in case vb# of
                                                0x6E# -> -- 'n' ("null")
                                                  if isExactNullAt# ba vp#
                                                    then goB (w .&. (w - 1)) acc
                                                    else fallbackRow (I# tok#) bit w acc
                                                0x22# -> -- '"'
                                                  if isTrue# (word2Int# (word8ToWord# (indexWord8Array# ba (vp# +# 1#))) ==# 0x22#)
                                                    then goB (w .&. (w - 1)) acc
                                                    else goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                                                0x7B# -> goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit)) -- '{'
                                                0x5B# -> goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit)) -- '['
                                                0x74# -> goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit)) -- 't'
                                                0x66# -> goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit)) -- 'f'
                                                0x2D# -> goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit)) -- '-'
                                                _ | isTrue# (vb# >=# 0x30#) && isTrue# (vb# <=# 0x39#) ->
                                                    goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                                                  | otherwise -> fallbackRow (I# tok#) bit w acc
                                         else fallbackRow (I# tok#) bit w acc
                     fallbackRow !tok !bit !w !acc =
                       case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                         Left err             -> pure (Left (JsonSourceError err))
                         Right (_, Just True) -> goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                         Right (_, _)         -> goB (w .&. (w - 1)) acc
                 in goB w0 0
       goW 0

evalNonEmptyJsonInCsv :: [T.Text] -> BatchFrame -> Either QueryError Mask
evalNonEmptyJsonInCsv path bf = case path of
  []        -> Left (CustomQueryError "Empty JSON path")
  [colName] -> evalNonEmptyMask colName (bf { bfJsonPrefix = [] })
  (colName : subPath) -> do
    rawJsonTexts <- readColText colName (bf { bfJsonPrefix = [] })
    let !(Mask n activeWs) = bfActive bf
        !dec = JQ.runObjectQuery (JQ.fieldOptPathWith subPath nonNullJsonValDec)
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
                              !txt = V.unsafeIndex rawJsonTexts idx
                          in if T.null txt
                               then goB (w .&. (w - 1)) acc
                               else case decodeJsonCell dec (TE.encodeUtf8 txt) of
                                 Left err          -> pure (Left (JsonSourceError err))
                                 Right (Just True) -> goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                                 Right _           -> goB (w .&. (w - 1)) acc
                in goB w0 0
      goW 0

-- | Evaluate an @Int64 -> Bool@ predicate on @colName@ while optionally caching
-- the parsed 'VP.Vector' @Int64@ for reuse by downstream sinks.
evalInt64MaskCaching
  :: T.Text          -- ^ @colName@ — target @Int64@ column name
  -> (Int64 -> Bool) -- ^ @p@ — scalar predicate
  -> BatchFrame      -- ^ @bf@ — input batch frame
  -> Either QueryError (Mask, Maybe (VP.Vector Int64))
evalInt64MaskCaching colName p bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just _  -> (\m -> (m, Nothing)) <$> evalInt64Mask colName p bf
    Nothing -> case bfSource bf of
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff   = slot * stride
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mv <- VPM.unsafeNew n
                 mw <- VPM.replicate nw (0 :: Word64)
                 let goW !wIdx
                       | wIdx >= nw = do
                           v  <- VP.unsafeFreeze mv
                           ws <- VP.unsafeFreeze mw
                           pure (Right (Mask n ws, Just v))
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
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     if isTrue# (s# <# 0#)
                                       then pure $ if allowMiss
                                         then Left (CsvSourceError (CsvE.InvalidNumber 0 "Int64"))
                                         else Left (MissingField colName)
                                       else case parseInt64Addr# base# s# e# of
                                         (# err | #) -> pure (Left (CsvSourceError err))
                                         (# | i# #) -> do
                                           let !val = I64# i#
                                           VPM.unsafeWrite mv idx val
                                           let !acc' = if p val then acc .|. (1 `shiftL` bit) else acc
                                           goB (w .&. (w - 1)) acc'
                           in goB w0 0
                 goW 0
      _ -> (\m -> (m, Nothing)) <$> evalInt64Mask colName p bf

-- | Evaluate an @Int64 -> Bool@ predicate across active rows of @bf@
-- (evaluating directly on raw CSV bytes without allocating an intermediate
-- 'VP.Vector', and supporting NDJSON, in-memory, and derived columns).
{-# INLINE evalInt64Mask #-}
evalInt64Mask
  :: T.Text          -- ^ @colName@ — target @Int64@ column name
  -> (Int64 -> Bool) -- ^ @p@ — scalar predicate
  -> BatchFrame      -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalInt64Mask colName p bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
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
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff   = slot * stride
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mw <- VPM.replicate nw (0 :: Word64)
                 let goW !wIdx
                       | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
                       | otherwise =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w !acc
                                 | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1)
                                 | otherwise =
                                     let !bit = countTrailingZeros w
                                         !off = slotOff + base + bit
                                         !(I32# s32#) = VP.unsafeIndex starts off
                                         !(I32# e32#) = VP.unsafeIndex ends   off
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     in if isTrue# (s# <# 0#)
                                          then pure $ if allowMiss
                                            then Left (CsvSourceError (CsvE.InvalidNumber 0 "Int64"))
                                            else Left (MissingField colName)
                                          else case parseInt64Addr# base# s# e# of
                                            (# err | #) -> pure (Left (CsvSourceError err))
                                            (# | i# #)  ->
                                              let !acc' = if p (I64# i#) then acc .|. (1 `shiftL` bit) else acc
                                              in goB (w .&. (w - 1)) acc'
                           in goB w0 0
                 goW 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        runST $ do
          mw <- VPM.replicate nw (0 :: Word64)
          let goW !wIdx
                | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
                | otherwise =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w !acc
                          | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1)
                          | otherwise =
                              let !bit = countTrailingZeros w
                                  !(I# r#) = VP.unsafeIndex rowIdxs (base + bit)
                                  !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                              in if isTrue# (colIdx# >=# nC#)
                                   then pure $ if allowMiss
                                     then Left (CsvSourceError (CsvE.InvalidNumber 0 "Int64"))
                                     else Left (MissingField colName)
                                   else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                        in case prepareField# ba s# e# hq# opts of
                                             (# err | #) -> pure (Left (CsvSourceError err))
                                             (# | (# inS, inE, _, hasEsc #) #) ->
                                               if isTrue# (hasEsc /=# 0#)
                                                 then pure (Left (TypeMismatch colName "Escaped quote inside Int64"))
                                                 else case parseInt64Slice# ba inS inE of
                                                   (# err | #) -> pure (Left (CsvSourceError err))
                                                   (# | i# #)  ->
                                                     let !acc' = if p (I64# i#) then acc .|. (1 `shiftL` bit) else acc
                                                     in goB (w .&. (w - 1)) acc'
                    in goB w0 0
          goW 0
      NdjsonBatchSource pb idx docStarts -> do
        v <- extractNdjsonInt64 [colName] (bfActive bf) pb idx docStarts
        Right (evalPrimVecMask p (bfActive bf) v)
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing                    -> Left (MissingField colName)
        Just (ColInt64 v)          -> Right (evalPrimVecMask p (bfActive bf) v)
        Just (ColOptInt64 v valid) -> Right (evalPrimVecMask p (maskAnd (bfActive bf) valid) v)
        Just _                     -> Left (TypeMismatch colName "Expected Int64 column")

-- | Evaluate a @Double -> Bool@ predicate across active rows of @bf@
-- (evaluating directly on raw CSV bytes without allocating an intermediate
-- array, and supporting NDJSON, in-memory, and derived columns).
{-# INLINE evalDoubleMask #-}
evalDoubleMask
  :: T.Text           -- ^ @colName@ — target @Double@ column name
  -> (Double -> Bool) -- ^ @p@ — scalar predicate
  -> BatchFrame       -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalDoubleMask colName p bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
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
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff   = slot * stride
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mw <- VPM.replicate nw (0 :: Word64)
                 let goW !wIdx
                       | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
                       | otherwise =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w !acc
                                 | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1)
                                 | otherwise =
                                     let !bit = countTrailingZeros w
                                         !off = slotOff + base + bit
                                         !(I32# s32#) = VP.unsafeIndex starts off
                                         !(I32# e32#) = VP.unsafeIndex ends   off
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     in if isTrue# (s# <# 0#)
                                          then pure $ if allowMiss
                                            then Left (CsvSourceError (CsvE.InvalidNumber 0 "Double"))
                                            else Left (MissingField colName)
                                          else case parseDoubleAddr# base# s# e# of
                                            (# err | #) -> pure (Left (CsvSourceError err))
                                            (# | d# #)  ->
                                              let !acc' = if p (D# d#) then acc .|. (1 `shiftL` bit) else acc
                                              in goB (w .&. (w - 1)) acc'
                           in goB w0 0
                 goW 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        runST $ do
          mw <- VPM.replicate nw (0 :: Word64)
          let goW !wIdx
                | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
                | otherwise =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w !acc
                          | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1)
                          | otherwise =
                              let !bit = countTrailingZeros w
                                  !(I# r#) = VP.unsafeIndex rowIdxs (base + bit)
                                  !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                              in if isTrue# (colIdx# >=# nC#)
                                   then pure $ if allowMiss
                                     then Left (CsvSourceError (CsvE.InvalidNumber 0 "Double"))
                                     else Left (MissingField colName)
                                   else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                        in case prepareField# ba s# e# hq# opts of
                                             (# err | #) -> pure (Left (CsvSourceError err))
                                             (# | (# inS, inE, _, hasEsc #) #) ->
                                               if isTrue# (hasEsc /=# 0#)
                                                 then pure (Left (TypeMismatch colName "Escaped quote inside Double"))
                                                 else case parseDoubleSlice# ba inS inE of
                                                   (# err | #) -> pure (Left (CsvSourceError err))
                                                   (# | d# #)  ->
                                                     let !acc' = if p (D# d#) then acc .|. (1 `shiftL` bit) else acc
                                                     in goB (w .&. (w - 1)) acc'
                    in goB w0 0
          goW 0
      NdjsonBatchSource pb idx docStarts -> do
        v <- extractNdjsonDouble [colName] (bfActive bf) pb idx docStarts
        Right (evalPrimVecMask p (bfActive bf) v)
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing                     -> Left (MissingField colName)
        Just (ColDouble v)          -> Right (evalPrimVecMask p (bfActive bf) v)
        Just (ColOptDouble v valid) -> Right (evalPrimVecMask p (maskAnd (bfActive bf) valid) v)
        Just _                      -> Left (TypeMismatch colName "Expected Double column")

-- | Evaluate a @Bool@ column @colName@ as a t'Mask' across active bits of @bf@.
evalBoolMask
  :: T.Text     -- ^ @colName@ — target @Bool@ column name
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalBoolMask colName bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColBool m) -> Right (maskAnd (bfActive bf) m)
    Just _           -> Left (TypeMismatch colName "Expected Bool column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      readJsonPathBool (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
    Nothing -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        runST $ do
          mw <- VPM.replicate nw (0 :: Word64)
          let goW !wIdx
                | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
                | otherwise =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w !acc
                          | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1)
                          | otherwise =
                              let !bit = countTrailingZeros w
                                  !(I# r#) = VP.unsafeIndex rowIdxs (base + bit)
                                  !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                              in if isTrue# (colIdx# >=# nC#)
                                   then pure $ if allowMiss
                                     then Left (CsvSourceError (CsvE.InvalidBool 0))
                                     else Left (MissingField colName)
                                   else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                        in case prepareField# ba s# e# hq# opts of
                                             (# err | #) -> pure (Left (CsvSourceError err))
                                             (# | (# inS, inE, _, hasEsc #) #) ->
                                               if isTrue# (hasEsc /=# 0#)
                                                 then pure (Left (TypeMismatch colName "Escaped quote inside Bool"))
                                                 else case parseBoolSlice# ba inS inE of
                                                   (# err | #) -> pure (Left (CsvSourceError err))
                                                   (# | b #)   ->
                                                     let !acc' = if b then acc .|. (1 `shiftL` bit) else acc
                                                     in goB (w .&. (w - 1)) acc'
                    in goB w0 0
          goW 0
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff   = slot * stride
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mw <- VPM.replicate nw (0 :: Word64)
                 let goW !wIdx
                       | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
                       | otherwise =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w !acc
                                 | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1)
                                 | otherwise =
                                     let !bit = countTrailingZeros w
                                         !off = slotOff + base + bit
                                         !(I32# s32#) = VP.unsafeIndex starts off
                                         !(I32# e32#) = VP.unsafeIndex ends   off
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     in if isTrue# (s# <# 0#)
                                          then pure $ if allowMiss
                                            then Left (CsvSourceError (CsvE.InvalidBool 0))
                                            else Left (MissingField colName)
                                          else case parseBoolAddr# base# s# e# of
                                            (# err | #) -> pure (Left (CsvSourceError err))
                                            (# | b #)   ->
                                              let !acc' = if b then acc .|. (1 `shiftL` bit) else acc
                                              in goB (w .&. (w - 1)) acc'
                           in goB w0 0
                 goW 0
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
  deriving stock (Show, Eq, Generic)

instance NFData CmpOp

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

-- | Specialized scalar 'Int64' vector comparison against literal @t@ over
-- active bits of @m@.
--
-- __Preconditions:__
--
-- * \(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;m\).
evalInt64VecCmp
  :: CmpOp           -- ^ @op@ — comparison operator
  -> Int64           -- ^ @t@ — right-hand scalar literal
  -> Mask            -- ^ @m@ — active-row bitmask
  -> VP.Vector Int64 -- ^ @v@ — input column vector
  -> Mask
evalInt64VecCmp op !t m v = case op of
  CmpEq -> evalPrimVecMaskFast (== t) m v
  CmpNe -> evalPrimVecMaskFast (/= t) m v
  CmpLt -> evalPrimVecMaskFast (<  t) m v
  CmpLe -> evalPrimVecMaskFast (<= t) m v
  CmpGt -> evalPrimVecMaskFast (>  t) m v
  CmpGe -> evalPrimVecMaskFast (>= t) m v

-- | Specialized scalar 'Double' vector comparison against literal @t@ over
-- active bits of @m@.
--
-- __Preconditions:__
--
-- * \(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;m\).
evalDoubleVecCmp
  :: CmpOp            -- ^ @op@ — comparison operator
  -> Double           -- ^ @t@ — right-hand scalar literal
  -> Mask             -- ^ @m@ — active-row bitmask
  -> VP.Vector Double -- ^ @v@ — input column vector
  -> Mask
evalDoubleVecCmp op !t m v = case op of
  CmpEq -> evalPrimVecMaskFast (== t) m v
  CmpNe -> evalPrimVecMaskFast (/= t) m v
  CmpLt -> evalPrimVecMaskFast (<  t) m v
  CmpLe -> evalPrimVecMaskFast (<= t) m v
  CmpGt -> evalPrimVecMaskFast (>  t) m v
  CmpGe -> evalPrimVecMaskFast (>= t) m v

-- | 128-bit GHC SIMD ('Word8X16#') byte-column comparison against literal @t@
-- over active bits of @m@ (truncated to \(\min(\mathrm{maskLen}\;m, \mathrm{VP.length}\;v)\)).
evalWord8VecCmp
  :: CmpOp           -- ^ @op@ — comparison operator
  -> Word8           -- ^ @t@ — right-hand scalar literal
  -> Mask            -- ^ @m@ — active-row bitmask
  -> VP.Vector Word8 -- ^ @v@ — input byte vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;m\))
  -> Mask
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

-- | Column-vs-column 'Int64' comparison of @v1@ and @v2@ across active bits of @m@.
--
-- __Preconditions:__
--
-- * \(\mathrm{VP.length}\;\mathrm{v1} \ge \mathrm{maskLen}\;m\) and \(\mathrm{VP.length}\;\mathrm{v2} \ge \mathrm{maskLen}\;m\).
evalInt64BinCmp
  :: CmpOp           -- ^ @op@ — comparison operator
  -> Mask            -- ^ @m@ — active-row bitmask
  -> VP.Vector Int64 -- ^ @v1@ — left operand vector
  -> VP.Vector Int64 -- ^ @v2@ — right operand vector
  -> Mask
evalInt64BinCmp op m v1 v2 = case op of
  CmpEq -> evalBinPrimVecMaskFast (==) m v1 v2
  CmpNe -> evalBinPrimVecMaskFast (/=) m v1 v2
  CmpLt -> evalBinPrimVecMaskFast (<)  m v1 v2
  CmpLe -> evalBinPrimVecMaskFast (<=) m v1 v2
  CmpGt -> evalBinPrimVecMaskFast (>)  m v1 v2
  CmpGe -> evalBinPrimVecMaskFast (>=) m v1 v2

-- | Column-vs-column 'Double' comparison of @v1@ and @v2@ across active bits of @m@.
--
-- __Preconditions:__
--
-- * \(\mathrm{VP.length}\;\mathrm{v1} \ge \mathrm{maskLen}\;m\) and \(\mathrm{VP.length}\;\mathrm{v2} \ge \mathrm{maskLen}\;m\).
evalDoubleBinCmp
  :: CmpOp            -- ^ @op@ — comparison operator
  -> Mask             -- ^ @m@ — active-row bitmask
  -> VP.Vector Double -- ^ @v1@ — left operand vector
  -> VP.Vector Double -- ^ @v2@ — right operand vector
  -> Mask
evalDoubleBinCmp op m v1 v2 = case op of
  CmpEq -> evalBinPrimVecMaskFast (==) m v1 v2
  CmpNe -> evalBinPrimVecMaskFast (/=) m v1 v2
  CmpLt -> evalBinPrimVecMaskFast (<)  m v1 v2
  CmpLe -> evalBinPrimVecMaskFast (<=) m v1 v2
  CmpGt -> evalBinPrimVecMaskFast (>)  m v1 v2
  CmpGe -> evalBinPrimVecMaskFast (>=) m v1 v2

-- | Column-vs-column 'Word8' comparison of @v1@ and @v2@ across active bits of @m@.
--
-- __Preconditions:__
--
-- * \(\mathrm{VP.length}\;\mathrm{v1} \ge \mathrm{maskLen}\;m\) and \(\mathrm{VP.length}\;\mathrm{v2} \ge \mathrm{maskLen}\;m\).
evalWord8BinCmp
  :: CmpOp           -- ^ @op@ — comparison operator
  -> Mask            -- ^ @m@ — active-row bitmask
  -> VP.Vector Word8 -- ^ @v1@ — left operand vector
  -> VP.Vector Word8 -- ^ @v2@ — right operand vector
  -> Mask
evalWord8BinCmp op m v1 v2 = case op of
  CmpEq -> evalBinPrimVecMaskFast (==) m v1 v2
  CmpNe -> evalBinPrimVecMaskFast (/=) m v1 v2
  CmpLt -> evalBinPrimVecMaskFast (<)  m v1 v2
  CmpLe -> evalBinPrimVecMaskFast (<=) m v1 v2
  CmpGt -> evalBinPrimVecMaskFast (>)  m v1 v2
  CmpGe -> evalBinPrimVecMaskFast (>=) m v1 v2

-- | 128-bit GHC SIMD ('Word32X4#') unsigned 32-bit column comparison against
-- literal @t@ over active bits of @m@ (truncated to
-- \(\min(\mathrm{maskLen}\;m, \mathrm{VP.length}\;v)\)).
evalWord32VecCmp
  :: CmpOp            -- ^ @op@ — comparison operator
  -> Word32           -- ^ @t@ — right-hand scalar literal
  -> Mask             -- ^ @m@ — active-row bitmask
  -> VP.Vector Word32 -- ^ @v@ — input word vector (\(\mathrm{VP.length}\;v \ge \mathrm{maskLen}\;m\))
  -> Mask
evalWord32VecCmp op !t m v = case op of
  CmpEq -> maskCmpWord32Eq t m v
  CmpNe -> maskCmpWord32Ne t m v
  CmpLt -> maskCmpWord32Lt t m v
  CmpLe -> maskCmpWord32Le t m v
  CmpGt -> maskCmpWord32Gt t m v
  CmpGe -> maskCmpWord32Ge t m v

-- | Column-vs-column 'Word32' comparison of @v1@ and @v2@ across active bits of @m@.
--
-- __Preconditions:__
--
-- * \(\mathrm{VP.length}\;\mathrm{v1} \ge \mathrm{maskLen}\;m\) and \(\mathrm{VP.length}\;\mathrm{v2} \ge \mathrm{maskLen}\;m\).
evalWord32BinCmp
  :: CmpOp            -- ^ @op@ — comparison operator
  -> Mask             -- ^ @m@ — active-row bitmask
  -> VP.Vector Word32 -- ^ @v1@ — left operand vector
  -> VP.Vector Word32 -- ^ @v2@ — right operand vector
  -> Mask
evalWord32BinCmp op m v1 v2 = case op of
  CmpEq -> evalBinPrimVecMaskFast (==) m v1 v2
  CmpNe -> evalBinPrimVecMaskFast (/=) m v1 v2
  CmpLt -> evalBinPrimVecMaskFast (<)  m v1 v2
  CmpLe -> evalBinPrimVecMaskFast (<=) m v1 v2
  CmpGt -> evalBinPrimVecMaskFast (>)  m v1 v2
  CmpGe -> evalBinPrimVecMaskFast (>=) m v1 v2

-- | 128-bit SIMD 'Word32' column comparison mask evaluation on @bf@.
evalWord32CmpMask
  :: T.Text     -- ^ @colName@ — target @Word32@ column name
  -> CmpOp      -- ^ @op@ — comparison operator
  -> Word32     -- ^ @t@ — right-hand scalar literal
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalWord32CmpMask colName op !t bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColWord32 v) -> Right (evalWord32VecCmp op t (bfActive bf) v)
    Just _             -> Left (TypeMismatch colName "Expected Word32 column")
    Nothing -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing            -> Left (MissingField colName)
        Just (ColWord32 v) -> Right (evalWord32VecCmp op t (bfActive bf) v)
        Just _             -> Left (TypeMismatch colName "Expected Word32 column")
      _ -> Left (TypeMismatch colName "Word32 columns are supported on MemBatchSource / derived columns")

-- | Read a dense 'Word32' column from @bf@ ('MemBatchSource' or derived columns only).
readColWord32
  :: T.Text     -- ^ @colName@ — column name
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Word32)
readColWord32 colName bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColWord32 v) -> Right v
    Just _             -> Left (TypeMismatch colName "Expected Word32 column")
    Nothing -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing            -> Left (MissingField colName)
        Just (ColWord32 v) -> Right v
        Just _             -> Left (TypeMismatch colName "Expected Word32 column")
      _ -> Left (TypeMismatch colName "Word32 columns are supported on MemBatchSource / derived columns")

-- | 128-bit SIMD 'Word8' column comparison mask evaluation on @bf@.
--
-- >>> let bf = memBatch 4 [("z", ColWord8 (VP.fromList [1, 2, 1, 3]))]
-- >>> fmap maskToList (evalWord8CmpMask "z" CmpEq 1 bf)
-- Right [True,False,True,False]
evalWord8CmpMask
  :: T.Text     -- ^ @colName@ — target @Word8@ column name
  -> CmpOp      -- ^ @op@ — comparison operator
  -> Word8      -- ^ @t@ — right-hand scalar literal
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalWord8CmpMask colName op !t bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColWord8 v) -> Right (evalWord8VecCmp op t (bfActive bf) v)
    Just _            -> Left (TypeMismatch colName "Expected Word8 column")
    Nothing -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing           -> Left (MissingField colName)
        Just (ColWord8 v) -> Right (evalWord8VecCmp op t (bfActive bf) v)
        Just _            -> Left (TypeMismatch colName "Expected Word8 column")
      _ -> Left (TypeMismatch colName "Word8 columns are supported on MemBatchSource / derived columns")

-- | Read a dense 'Word8' column from @bf@ ('MemBatchSource' or derived columns only).
readColWord8
  :: T.Text     -- ^ @colName@ — column name
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Word8)
readColWord8 colName bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColWord8 v) -> Right v
    Just _            -> Left (TypeMismatch colName "Expected Word8 column")
    Nothing -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing           -> Left (MissingField colName)
        Just (ColWord8 v) -> Right v
        Just _            -> Left (TypeMismatch colName "Expected Word8 column")
      _ -> Left (TypeMismatch colName "Word8 columns are supported on MemBatchSource / derived columns")

-- | Specialized scalar 'Int64' comparison mask evaluation on @bf@.
--
-- >>> let Right [bf] = csvToBatches COpts.defaultCsvOptions 64 ("qty\n50\n100\n250\n" :: BS.ByteString)
-- >>> fmap maskToList (evalInt64CmpMask "qty" CmpGe 100 bf)
-- Right [False,True,True]
evalInt64CmpMask
  :: T.Text     -- ^ @colName@ — target @Int64@ column name
  -> CmpOp      -- ^ @op@ — comparison operator
  -> Int64      -- ^ @t@ — right-hand scalar literal
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalInt64CmpMask colName op !t bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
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
        Nothing                    -> Left (MissingField colName)
        Just (ColInt64 v)          -> Right (evalInt64VecCmp op t (bfActive bf) v)
        Just (ColOptInt64 v valid) -> Right (evalInt64VecCmp op t (maskAnd (bfActive bf) valid) v)
        Just _                     -> Left (TypeMismatch colName "Expected Int64 column")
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

-- | Specialized caching variant of 'evalInt64CmpMask' for @keep@ stages.
evalInt64CmpMaskCaching
  :: T.Text     -- ^ @colName@ — target @Int64@ column name
  -> CmpOp      -- ^ @op@ — comparison operator
  -> Int64      -- ^ @t@ — right-hand scalar literal
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (Mask, Maybe (VP.Vector Int64))
evalInt64CmpMaskCaching colName op !t bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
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

-- | Specialized scalar 'Double' comparison mask evaluation on @bf@.
evalDoubleCmpMask
  :: T.Text     -- ^ @colName@ — target @Double@ column name
  -> CmpOp      -- ^ @op@ — comparison operator
  -> Double     -- ^ @t@ — right-hand scalar literal
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
evalDoubleCmpMask colName op !t bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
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
        Nothing                     -> Left (MissingField colName)
        Just (ColDouble v)          -> Right (evalDoubleVecCmp op t (bfActive bf) v)
        Just (ColOptDouble v valid) -> Right (evalDoubleVecCmp op t (maskAnd (bfActive bf) valid) v)
        Just _                      -> Left (TypeMismatch colName "Expected Double column")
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
-- Masked Column Materialization (only active rows are decoded)
--------------------------------------------------------------------------------

-- | Read a dense @Double@ column across active rows of @bf@.
readColDouble
  :: T.Text     -- ^ @colName@ — column name
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Double)
readColDouble colName bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColDouble v) -> Right v
    Just _             -> Left (TypeMismatch colName "Expected Double column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      readJsonPathDouble (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
    Nothing | Just memo <- bfMemo bf, Just ev <- HM.lookup colName (bmDoubles memo) -> ev
    Nothing -> case bfSource bf of
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff   = slot * stride
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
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
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     in if isTrue# (s# <# 0#)
                                          then pure $ if allowMiss
                                            then Left (CsvSourceError (CsvE.InvalidNumber 0 "Double"))
                                            else Left (MissingField colName)
                                          else case parseDoubleAddr# base# s# e# of
                                            (# err | #) -> pure (Left (CsvSourceError err))
                                            (# | d# #)  -> do
                                              VPM.unsafeWrite mv idx (D# d#)
                                              goB (w .&. (w - 1))
                           in goB w0
                 goW 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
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
                                   then pure $ if allowMiss
                                     then Left (CsvSourceError (CsvE.InvalidNumber 0 "Double"))
                                     else Left (MissingField colName)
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

-- | Read a dense @Int64@ column across active rows of @bf@.
readColInt64
  :: T.Text     -- ^ @colName@ — column name
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Int64)
readColInt64 colName bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColInt64 v) -> Right v
    Just _            -> Left (TypeMismatch colName "Expected Int64 column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      readJsonPathInt64 (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
    Nothing | Just memo <- bfMemo bf, Just ev <- HM.lookup colName (bmInt64s memo) -> ev
    Nothing -> case bfSource bf of
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff   = slot * stride
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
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
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     in if isTrue# (s# <# 0#)
                                          then pure $ if allowMiss
                                            then Left (CsvSourceError (CsvE.InvalidNumber 0 "Int64"))
                                            else Left (MissingField colName)
                                          else case parseInt64Addr# base# s# e# of
                                            (# err | #) -> pure (Left (CsvSourceError err))
                                            (# | i# #)  -> do
                                              VPM.unsafeWrite mv idx (I64# i#)
                                              goB (w .&. (w - 1))
                           in goB w0
                 goW 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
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
                                   then pure $ if allowMiss
                                     then Left (CsvSourceError (CsvE.InvalidNumber 0 "Int64"))
                                     else Left (MissingField colName)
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

-- | Read a dense 'T.Text' column across active rows of @bf@.
readColText
  :: T.Text     -- ^ @colName@ — column name
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (V.Vector T.Text)
readColText colName bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) = Left (MissingField colName)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColText v)            -> Right v
    Just (ColDictText codes d)  -> materializeDictText32 colName (bfActive bf) codes d
    Just (ColDictText8 codes d) -> materializeDictText8  colName (bfActive bf) codes d
    Just _                      -> Left (TypeMismatch colName "Expected Text column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      readJsonPathText (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
    Nothing -> case bfSource bf of
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup colName colMap of
          Nothing -> Left (MissingField colName)
          Just slot ->
            let !slotOff   = slot * stride
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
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
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     if isTrue# (s# <# 0#)
                                       then if allowMiss
                                         then do
                                           VM.unsafeWrite mv idx T.empty
                                           goB (w .&. (w - 1))
                                         else pure (Left (MissingField colName))
                                       else do
                                         let !t = decodeTextAddr# base# s# e#
                                         VM.unsafeWrite mv idx t
                                         goB (w .&. (w - 1))
                           in goB w0
                 goW 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm colName
        let !hq# = if hasQ then 1# else 0#
            !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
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
                                   then if allowMiss
                                     then do
                                       VM.unsafeWrite mv idx T.empty
                                       goB (w .&. (w - 1))
                                     else pure (Left (MissingField colName))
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
        Nothing                     -> Left (MissingField colName)
        Just (ColText v)            -> Right v
        Just (ColDictText codes d)  -> materializeDictText32 colName (bfActive bf) codes d
        Just (ColDictText8 codes d) -> materializeDictText8  colName (bfActive bf) codes d
        Just _                      -> Left (TypeMismatch colName "Expected Text column")

materializeDictText32 :: T.Text -> Mask -> VP.Vector Word32 -> V.Vector T.Text -> Either QueryError (V.Vector T.Text)
materializeDictText32 colName (Mask n activeWs) codes dict
  | VP.length codes < n =
      Left (CustomQueryError ("Dictionary code vector shorter than batch in column: " <> colName))
  | otherwise =
      let !dLen = V.length dict
          !nw   = VP.length activeWs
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
                                   !c   = fromIntegral (VP.unsafeIndex codes idx) :: Int
                               if c < 0 || c >= dLen
                                 then pure (Left (CustomQueryError
                                   ("Dictionary code out of bounds in column: " <> colName)))
                                 else do
                                   VM.unsafeWrite mv idx (V.unsafeIndex dict c)
                                   goB (w .&. (w - 1))
                     in goB w0
           goW 0

materializeDictText8 :: T.Text -> Mask -> VP.Vector Word8 -> V.Vector T.Text -> Either QueryError (V.Vector T.Text)
materializeDictText8 colName (Mask n activeWs) codes dict
  | VP.length codes < n =
      Left (CustomQueryError ("Dictionary code vector shorter than batch in column: " <> colName))
  | otherwise =
      let !dLen = V.length dict
          !nw   = VP.length activeWs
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
                                   !c   = fromIntegral (VP.unsafeIndex codes idx) :: Int
                               if c >= dLen
                                 then pure (Left (CustomQueryError
                                   ("Dictionary code out of bounds in column: " <> colName)))
                                 else do
                                   VM.unsafeWrite mv idx (V.unsafeIndex dict c)
                                   goB (w .&. (w - 1))
                     in goB w0
           goW 0

-- | Read a @Bool@ column as a packed t'Mask' across active rows of @bf@.
readColBool
  :: T.Text     -- ^ @colName@ — column name
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
readColBool = evalBoolMask

-- | Read an optional @Maybe Double@ column as @(values, validityMask)@.
readColOptDouble
  :: T.Text     -- ^ @colName@ — column name
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Double, Mask)
readColOptDouble colName bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) =
      Right (VP.replicate (bfLen bf) 0.0, maskFalse (bfLen bf))
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColOptDouble v m) -> Right (v, m)
    Just (ColDouble v)      -> Right (v, bfActive bf)
    Just _                  -> Left (TypeMismatch colName "Expected Maybe Double column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      readJsonPathOptDouble (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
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
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ _) ->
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
                                     in if isTrue# (s# <# 0#) || isNullAddr# base# s# e#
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

-- | Read an optional @Maybe Int64@ column as @(values, validityMask)@.
readColOptInt64
  :: T.Text     -- ^ @colName@ — column name
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Int64, Mask)
readColOptInt64 colName bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) =
      Right (VP.replicate (bfLen bf) 0, maskFalse (bfLen bf))
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColOptInt64 v m) -> Right (v, m)
    Just (ColInt64 v)      -> Right (v, bfActive bf)
    Just _                 -> Left (TypeMismatch colName "Expected Maybe Int64 column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      readJsonPathOptInt64 (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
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
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ _) ->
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
                                     in if isTrue# (s# <# 0#) || isNullAddr# base# s# e#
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

-- | Read an optional @Maybe T.Text@ column across active rows of @bf@.
readColOptText
  :: T.Text     -- ^ @colName@ — column name
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (V.Vector (Maybe T.Text))
readColOptText colName bf
  | null (bfJsonPrefix bf) && HM.member colName (bfDropped bf) =
      Right (V.replicate (bfLen bf) Nothing)
  | otherwise =
  case HM.lookup colName (bfDerived bf) of
    Just (ColOptText v)         -> Right v
    Just (ColText v)            -> Right (V.map Just v)
    Just (ColDictText codes d)  -> V.map Just <$> materializeDictText32 colName (bfActive bf) codes d
    Just (ColDictText8 codes d) -> V.map Just <$> materializeDictText8  colName (bfActive bf) codes d
    Just _                      -> Left (TypeMismatch colName "Expected Maybe Text column")
    Nothing | not (null (bfJsonPrefix bf)) ->
      readJsonPathOptText (bfJsonPrefix bf ++ [colName]) (bf { bfJsonPrefix = [] })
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
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ _) ->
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
                                     if isTrue# (s# <# 0#) || isNullAddr# base# s# e#
                                       then goB (w .&. (w - 1))
                                       else do
                                         VM.unsafeWrite mv idx (Just (decodeTextAddr# base# s# e#))
                                         goB (w .&. (w - 1))
                           in goB w0
                 goW 0
      NdjsonBatchSource pb idx docStarts ->
        extractNdjsonOptText [colName] (bfActive bf) pb idx docStarts
      MemBatchSource _ cols -> case HM.lookup colName cols of
        Nothing                     -> Right (V.replicate (bfLen bf) Nothing)
        Just (ColOptText v)         -> Right v
        Just (ColText v)            -> Right (V.map Just v)
        Just (ColDictText codes d)  -> V.map Just <$> materializeDictText32 colName (bfActive bf) codes d
        Just (ColDictText8 codes d) -> V.map Just <$> materializeDictText8  colName (bfActive bf) codes d
        Just _                      -> Left (TypeMismatch colName "Expected Maybe Text column")

--------------------------------------------------------------------------------
-- Nested JSON Paths (NDJSON documents and JSON-embedded-in-CSV cells)
--------------------------------------------------------------------------------

-- | Read a nested JSON @Double@ path (from NDJSON or JSON-embedded-in-CSV).
readJsonPathDouble
  :: [T.Text]   -- ^ @path@ — JSON object key path segments
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Double)
readJsonPathDouble path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
  NdjsonBatchSource pb idx docStarts ->
    extractNdjsonDouble path (bfActive bf) pb idx docStarts
  CsvBatchSource{} -> readJsonInCsvDouble path bf
  CsvProjSource{}  -> readJsonInCsvDouble path bf
  MemBatchSource{} -> case path of
    [colName] -> readColDouble colName (bf { bfJsonPrefix = [] })
    _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")

readJsonInCsvDouble :: [T.Text] -> BatchFrame -> Either QueryError (VP.Vector Double)
readJsonInCsvDouble path bf = case path of
  [colName] -> readColDouble colName (bf { bfJsonPrefix = [] })
  (colName : subPath) -> do
    rawJsonTexts <- readColText colName (bf { bfJsonPrefix = [] })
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
  [] -> Left (CustomQueryError "Empty JSON path")

-- | Read a nested JSON @Int64@ path (from NDJSON or JSON-embedded-in-CSV).
readJsonPathInt64
  :: [T.Text]   -- ^ @path@ — JSON object key path segments
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Int64)
readJsonPathInt64 path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
  NdjsonBatchSource pb idx docStarts ->
    extractNdjsonInt64 path (bfActive bf) pb idx docStarts
  CsvBatchSource{} -> readJsonInCsvInt64 path bf
  CsvProjSource{}  -> readJsonInCsvInt64 path bf
  MemBatchSource{} -> case path of
    [colName] -> readColInt64 colName (bf { bfJsonPrefix = [] })
    _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")

readJsonInCsvInt64 :: [T.Text] -> BatchFrame -> Either QueryError (VP.Vector Int64)
readJsonInCsvInt64 path bf = case path of
  [colName] -> readColInt64 colName (bf { bfJsonPrefix = [] })
  (colName : subPath) -> do
    rawJsonTexts <- readColText colName (bf { bfJsonPrefix = [] })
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
  [] -> Left (CustomQueryError "Empty JSON path")

-- | Read a nested JSON 'T.Text' path (from NDJSON or JSON-embedded-in-CSV).
--
-- >>> let Right [bf] = ndjsonToBatches 64 ("{\"meta\":{\"author\":\"Zampano\"}}\n{\"meta\":{\"author\":\"Truant\"}}\n" :: BS.ByteString)
-- >>> readJsonPathText ["meta", "author"] bf
-- Right ["Zampano","Truant"]
readJsonPathText
  :: [T.Text]   -- ^ @path@ — JSON object key path segments
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (V.Vector T.Text)
readJsonPathText path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
  NdjsonBatchSource pb idx docStarts ->
    extractNdjsonText path (bfActive bf) pb idx docStarts
  CsvBatchSource{} -> readJsonInCsvText path bf
  CsvProjSource{}  -> readJsonInCsvText path bf
  MemBatchSource{} -> case path of
    [colName] -> readColText colName (bf { bfJsonPrefix = [] })
    _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")

readJsonInCsvText :: [T.Text] -> BatchFrame -> Either QueryError (V.Vector T.Text)
readJsonInCsvText path bf = case path of
  [colName] -> readColText colName (bf { bfJsonPrefix = [] })
  (colName : subPath) -> do
    rawJsonTexts <- readColText colName (bf { bfJsonPrefix = [] })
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
  [] -> Left (CustomQueryError "Empty JSON path")

-- | Read a nested JSON @Bool@ path as a packed t'Mask' (from NDJSON or JSON-embedded-in-CSV).
readJsonPathBool
  :: [T.Text]   -- ^ @path@ — JSON object key path segments
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
readJsonPathBool path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
    NdjsonBatchSource pb idx docStarts -> do
      m <- extractNdjsonBool path (bfActive bf) pb idx docStarts
      Right (maskAnd (bfActive bf) m)
    CsvBatchSource{} -> readJsonInCsvBool path bf
    CsvProjSource{}  -> readJsonInCsvBool path bf
    MemBatchSource{} -> case path of
      [colName] -> evalBoolMask colName (bf { bfJsonPrefix = [] })
      _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")

readJsonInCsvBool :: [T.Text] -> BatchFrame -> Either QueryError Mask
readJsonInCsvBool path bf = case path of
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

-- | Read an optional nested JSON @Maybe Double@ path (from NDJSON or JSON-embedded-in-CSV).
readJsonPathOptDouble
  :: [T.Text]   -- ^ @path@ — JSON object key path segments
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Double, Mask)
readJsonPathOptDouble path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
    NdjsonBatchSource pb idx docStarts ->
      extractNdjsonOptDouble path (bfActive bf) pb idx docStarts
    CsvBatchSource{} -> readJsonInCsvOptDouble path bf
    CsvProjSource{}  -> readJsonInCsvOptDouble path bf
    MemBatchSource{} -> case path of
      [colName] -> readColOptDouble colName (bf { bfJsonPrefix = [] })
      _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")

readJsonInCsvOptDouble :: [T.Text] -> BatchFrame -> Either QueryError (VP.Vector Double, Mask)
readJsonInCsvOptDouble path bf = case path of
  [colName] -> readColOptDouble colName (bf { bfJsonPrefix = [] })
  (colName : subPath) -> do
    rawJsonTexts <- readColText colName (bf { bfJsonPrefix = [] })
    let !(Mask n activeWs) = bfActive bf
        !dec = JQ.runObjectQuery (JQ.fieldOptPath @Double subPath)
        !nw  = VP.length activeWs
    runST $ do
      mv <- VPM.replicate n (0.0 :: Double)
      mw <- VPM.replicate nw (0 :: Word64)
      let goW !wIdx
            | wIdx >= nw = do
                v  <- VP.unsafeFreeze mv
                ws <- VP.unsafeFreeze mw
                pure (Right (v, Mask n ws))
            | otherwise  =
                let !base = wIdx `shiftL` 6
                    !w0   = VP.unsafeIndex activeWs wIdx
                    goB !w !acc
                      | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1)
                      | otherwise =
                          let !bit = countTrailingZeros w
                              !idx = base + bit
                              !txt = V.unsafeIndex rawJsonTexts idx
                          in if T.null txt
                               then goB (w .&. (w - 1)) acc
                               else case decodeJsonCell dec (TE.encodeUtf8 txt) of
                                 Left err      -> pure (Left (JsonSourceError err))
                                 Right Nothing -> goB (w .&. (w - 1)) acc
                                 Right (Just v) -> do
                                   VPM.unsafeWrite mv idx v
                                   goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                in goB w0 0
      goW 0
  [] -> Left (CustomQueryError "Empty JSON path")

-- | Read an optional nested JSON @Maybe Int64@ path (from NDJSON or JSON-embedded-in-CSV).
readJsonPathOptInt64
  :: [T.Text]   -- ^ @path@ — JSON object key path segments
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Int64, Mask)
readJsonPathOptInt64 path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
    NdjsonBatchSource pb idx docStarts ->
      extractNdjsonOptInt64 path (bfActive bf) pb idx docStarts
    CsvBatchSource{} -> readJsonInCsvOptInt64 path bf
    CsvProjSource{}  -> readJsonInCsvOptInt64 path bf
    MemBatchSource{} -> case path of
      [colName] -> readColOptInt64 colName (bf { bfJsonPrefix = [] })
      _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")

readJsonInCsvOptInt64 :: [T.Text] -> BatchFrame -> Either QueryError (VP.Vector Int64, Mask)
readJsonInCsvOptInt64 path bf = case path of
  [colName] -> readColOptInt64 colName (bf { bfJsonPrefix = [] })
  (colName : subPath) -> do
    rawJsonTexts <- readColText colName (bf { bfJsonPrefix = [] })
    let !(Mask n activeWs) = bfActive bf
        !dec = JQ.runObjectQuery (JQ.fieldOptPath @Int64 subPath)
        !nw  = VP.length activeWs
    runST $ do
      mv <- VPM.replicate n (0 :: Int64)
      mw <- VPM.replicate nw (0 :: Word64)
      let goW !wIdx
            | wIdx >= nw = do
                v  <- VP.unsafeFreeze mv
                ws <- VP.unsafeFreeze mw
                pure (Right (v, Mask n ws))
            | otherwise  =
                let !base = wIdx `shiftL` 6
                    !w0   = VP.unsafeIndex activeWs wIdx
                    goB !w !acc
                      | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1)
                      | otherwise =
                          let !bit = countTrailingZeros w
                              !idx = base + bit
                              !txt = V.unsafeIndex rawJsonTexts idx
                          in if T.null txt
                               then goB (w .&. (w - 1)) acc
                               else case decodeJsonCell dec (TE.encodeUtf8 txt) of
                                 Left err      -> pure (Left (JsonSourceError err))
                                 Right Nothing -> goB (w .&. (w - 1)) acc
                                 Right (Just v) -> do
                                   VPM.unsafeWrite mv idx v
                                   goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                in goB w0 0
      goW 0
  [] -> Left (CustomQueryError "Empty JSON path")

-- | Read an optional nested JSON @Maybe T.Text@ path (from NDJSON or JSON-embedded-in-CSV).
readJsonPathOptText
  :: [T.Text]   -- ^ @path@ — JSON object key path segments
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError (V.Vector (Maybe T.Text))
readJsonPathOptText path0 bf =
  let !path = if null (bfJsonPrefix bf) then path0 else bfJsonPrefix bf ++ path0
  in case bfSource bf of
    NdjsonBatchSource pb idx docStarts ->
      extractNdjsonOptText path (bfActive bf) pb idx docStarts
    CsvBatchSource{} -> readJsonInCsvOptText path bf
    CsvProjSource{}  -> readJsonInCsvOptText path bf
    MemBatchSource{} -> case path of
      [colName] -> readColOptText colName (bf { bfJsonPrefix = [] })
      _         -> Left (CustomQueryError "Nested JSON paths not supported on MemBatchSource")

readJsonInCsvOptText :: [T.Text] -> BatchFrame -> Either QueryError (V.Vector (Maybe T.Text))
readJsonInCsvOptText path bf = case path of
  [colName] -> readColOptText colName (bf { bfJsonPrefix = [] })
  (colName : subPath) -> do
    rawJsonTexts <- readColText colName (bf { bfJsonPrefix = [] })
    let !(Mask n activeWs) = bfActive bf
        !dec = JQ.runObjectQuery (JQ.fieldOptPath @T.Text subPath)
        !nw  = VP.length activeWs
    runST $ do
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
                              !txt = V.unsafeIndex rawJsonTexts idx
                          in if T.null txt
                               then goB (w .&. (w - 1))
                               else case decodeJsonCell dec (TE.encodeUtf8 txt) of
                                 Left err -> pure (Left (JsonSourceError err))
                                 Right mv' -> do
                                   VM.unsafeWrite mv idx mv'
                                   goB (w .&. (w - 1))
                in goB w0
      goW 0
  [] -> Left (CustomQueryError "Empty JSON path")

--------------------------------------------------------------------------------
-- NDJSON column extractors via early-exit path walker + talos On-Demand fallback
--------------------------------------------------------------------------------

extractNdjsonDouble
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (VP.Vector Double)
extractNdjsonDouble path (Mask n activeWs) pb@(JBuf.PaddedBuffer ba _ _) idx@(JScan.StructuralIndex offs (I# total#)) docStarts =
  let !sbsPath = map (SBS.toShort . TE.encodeUtf8) path
      !canFast = not (null sbsPath) && all isPlainJsonBytes sbsPath
      !dec     = JQ.runObjectQuery (JQ.fieldPath @Double path)
      !nw      = VP.length activeWs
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
                               !(I# tok#) = VP.unsafeIndex docStarts i
                           in if canFast
                                then
                                  let !valTok# = findPathFast# ba offs total# tok# sbsPath
                                  in if isTrue# (valTok# >=# 0#)
                                       then case JOD.runDecoderAt JOD.defaultMaxDepth pb idx (I# valTok#) JOD.decodeDouble of
                                         Right (_, v) -> do
                                           VPM.unsafeWrite mv i v
                                           goB (w .&. (w - 1))
                                         Left _ -> fallbackRow (I# tok#) i w
                                       else fallbackRow (I# tok#) i w
                                else fallbackRow (I# tok#) i w
                     fallbackRow !tok !i !w =
                       case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                         Left err     -> pure (Left (JsonSourceError err))
                         Right (_, v) -> do
                           VPM.unsafeWrite mv i v
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0

extractNdjsonInt64
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (VP.Vector Int64)
extractNdjsonInt64 path (Mask n activeWs) pb@(JBuf.PaddedBuffer ba _ _) idx@(JScan.StructuralIndex offs (I# total#)) docStarts =
  let !sbsPath = map (SBS.toShort . TE.encodeUtf8) path
      !canFast = not (null sbsPath) && all isPlainJsonBytes sbsPath
      !dec     = JQ.runObjectQuery (JQ.fieldPath @Int64 path)
      !nw      = VP.length activeWs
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
                               !(I# tok#) = VP.unsafeIndex docStarts i
                           in if canFast
                                then
                                  let !valTok# = findPathFast# ba offs total# tok# sbsPath
                                  in if isTrue# (valTok# >=# 0#)
                                       then case JOD.runDecoderAt JOD.defaultMaxDepth pb idx (I# valTok#) JOD.decodeInt64 of
                                         Right (_, v) -> do
                                           VPM.unsafeWrite mv i v
                                           goB (w .&. (w - 1))
                                         Left _ -> fallbackRow (I# tok#) i w
                                       else fallbackRow (I# tok#) i w
                                else fallbackRow (I# tok#) i w
                     fallbackRow !tok !i !w =
                       case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                         Left err     -> pure (Left (JsonSourceError err))
                         Right (_, v) -> do
                           VPM.unsafeWrite mv i v
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0

extractNdjsonText
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (V.Vector T.Text)
extractNdjsonText path (Mask n activeWs) pb@(JBuf.PaddedBuffer ba _ _) idx@(JScan.StructuralIndex offs (I# total#)) docStarts =
  let !sbsPath = map (SBS.toShort . TE.encodeUtf8) path
      !canFast = not (null sbsPath) && all isPlainJsonBytes sbsPath
      !dec     = JQ.runObjectQuery (JQ.fieldPath @T.Text path)
      !nw      = VP.length activeWs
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
                               !(I# tok#) = VP.unsafeIndex docStarts i
                           in if canFast
                                then
                                  let !valTok# = findPathFast# ba offs total# tok# sbsPath
                                  in if isTrue# (valTok# >=# 0#)
                                       then case JOD.runDecoderAt JOD.defaultMaxDepth pb idx (I# valTok#) JOD.decodeText of
                                         Right (_, v) -> do
                                           VM.unsafeWrite mv i v
                                           goB (w .&. (w - 1))
                                         Left _ -> fallbackRow (I# tok#) i w
                                       else fallbackRow (I# tok#) i w
                                else fallbackRow (I# tok#) i w
                     fallbackRow !tok !i !w =
                       case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                         Left err     -> pure (Left (JsonSourceError err))
                         Right (_, v) -> do
                           VM.unsafeWrite mv i v
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0

extractNdjsonBool
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError Mask
extractNdjsonBool path (Mask n activeWs) pb@(JBuf.PaddedBuffer ba _ _) idx@(JScan.StructuralIndex offs (I# total#)) docStarts =
  let !sbsPath = map (SBS.toShort . TE.encodeUtf8) path
      !canFast = not (null sbsPath) && all isPlainJsonBytes sbsPath
      !dec     = JQ.runObjectQuery (JQ.fieldPath @Bool path)
      !nw      = VP.length activeWs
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
                               !(I# tok#) = VP.unsafeIndex docStarts i
                           in if canFast
                                then
                                  let !valTok# = findPathFast# ba offs total# tok# sbsPath
                                  in if isTrue# (valTok# >=# 0#)
                                       then case JOD.runDecoderAt JOD.defaultMaxDepth pb idx (I# valTok#) JOD.decodeBool of
                                         Right (_, b) ->
                                           let !acc' = if b then acc .|. (1 `shiftL` bit) else acc
                                           in goB (w .&. (w - 1)) acc'
                                         Left _ -> fallbackRow (I# tok#) bit w acc
                                       else fallbackRow (I# tok#) bit w acc
                                else fallbackRow (I# tok#) bit w acc
                     fallbackRow !tok !bit !w !acc =
                       case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                         Left err     -> pure (Left (JsonSourceError err))
                         Right (_, b) ->
                           let !acc' = if b then acc .|. (1 `shiftL` bit) else acc
                           in goB (w .&. (w - 1)) acc'
                 in goB w0 0
       goW 0

extractNdjsonOptDouble
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (VP.Vector Double, Mask)
extractNdjsonOptDouble path (Mask n activeWs) pb@(JBuf.PaddedBuffer ba _ _) idx@(JScan.StructuralIndex offs (I# total#)) docStarts =
  let !sbsPath = map (SBS.toShort . TE.encodeUtf8) path
      !canFast = not (null sbsPath) && all isPlainJsonBytes sbsPath
      !dec     = JQ.runObjectQuery (JQ.fieldOptPath @Double path)
      !nw      = VP.length activeWs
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
                               !(I# tok#) = VP.unsafeIndex docStarts i
                           in if not canFast
                                then fallbackRow (I# tok#) i bit w acc
                                else
                                  let !valTok# = findPathFast# ba offs total# tok# sbsPath
                                  in if isTrue# (valTok# ==# -1#)
                                       then goB (w .&. (w - 1)) acc
                                       else if isTrue# (valTok# >=# 0#)
                                         then
                                           let !vp# = jTokOff# offs valTok#
                                               !vb# = word2Int# (word8ToWord# (indexWord8Array# ba vp#))
                                           in if isTrue# (vb# ==# 0x6E#)
                                                then if isExactNullAt# ba vp#
                                                       then goB (w .&. (w - 1)) acc
                                                       else fallbackRow (I# tok#) i bit w acc
                                                else case JOD.runDecoderAt JOD.defaultMaxDepth pb idx (I# valTok#) JOD.decodeDouble of
                                                  Right (_, v) -> do
                                                    VPM.unsafeWrite mv i v
                                                    goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                                                  Left _ -> fallbackRow (I# tok#) i bit w acc
                                         else fallbackRow (I# tok#) i bit w acc
                     fallbackRow !tok !i !bit !w !acc =
                       case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                         Left err           -> pure (Left (JsonSourceError err))
                         Right (_, Nothing) -> goB (w .&. (w - 1)) acc
                         Right (_, Just v)  -> do
                           VPM.unsafeWrite mv i v
                           goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                 in goB w0 0
       goW 0

extractNdjsonOptInt64
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (VP.Vector Int64, Mask)
extractNdjsonOptInt64 path (Mask n activeWs) pb@(JBuf.PaddedBuffer ba _ _) idx@(JScan.StructuralIndex offs (I# total#)) docStarts =
  let !sbsPath = map (SBS.toShort . TE.encodeUtf8) path
      !canFast = not (null sbsPath) && all isPlainJsonBytes sbsPath
      !dec     = JQ.runObjectQuery (JQ.fieldOptPath @Int64 path)
      !nw      = VP.length activeWs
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
                               !(I# tok#) = VP.unsafeIndex docStarts i
                           in if not canFast
                                then fallbackRow (I# tok#) i bit w acc
                                else
                                  let !valTok# = findPathFast# ba offs total# tok# sbsPath
                                  in if isTrue# (valTok# ==# -1#)
                                       then goB (w .&. (w - 1)) acc
                                       else if isTrue# (valTok# >=# 0#)
                                         then
                                           let !vp# = jTokOff# offs valTok#
                                               !vb# = word2Int# (word8ToWord# (indexWord8Array# ba vp#))
                                           in if isTrue# (vb# ==# 0x6E#)
                                                then if isExactNullAt# ba vp#
                                                       then goB (w .&. (w - 1)) acc
                                                       else fallbackRow (I# tok#) i bit w acc
                                                else case JOD.runDecoderAt JOD.defaultMaxDepth pb idx (I# valTok#) JOD.decodeInt64 of
                                                  Right (_, v) -> do
                                                    VPM.unsafeWrite mv i v
                                                    goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                                                  Left _ -> fallbackRow (I# tok#) i bit w acc
                                         else fallbackRow (I# tok#) i bit w acc
                     fallbackRow !tok !i !bit !w !acc =
                       case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                         Left err           -> pure (Left (JsonSourceError err))
                         Right (_, Nothing) -> goB (w .&. (w - 1)) acc
                         Right (_, Just v)  -> do
                           VPM.unsafeWrite mv i v
                           goB (w .&. (w - 1)) (acc .|. (1 `shiftL` bit))
                 in goB w0 0
       goW 0

extractNdjsonOptText
  :: [T.Text] -> Mask -> JBuf.PaddedBuffer -> JScan.StructuralIndex -> VP.Vector Int
  -> Either QueryError (V.Vector (Maybe T.Text))
extractNdjsonOptText path (Mask n activeWs) pb@(JBuf.PaddedBuffer ba _ _) idx@(JScan.StructuralIndex offs (I# total#)) docStarts =
  let !sbsPath = map (SBS.toShort . TE.encodeUtf8) path
      !canFast = not (null sbsPath) && all isPlainJsonBytes sbsPath
      !dec     = JQ.runObjectQuery (JQ.fieldOptPath @T.Text path)
      !nw      = VP.length activeWs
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
                               !(I# tok#) = VP.unsafeIndex docStarts i
                           in if not canFast
                                then fallbackRow (I# tok#) i w
                                else
                                  let !valTok# = findPathFast# ba offs total# tok# sbsPath
                                  in if isTrue# (valTok# ==# -1#)
                                       then goB (w .&. (w - 1))
                                       else if isTrue# (valTok# >=# 0#)
                                         then
                                           let !vp# = jTokOff# offs valTok#
                                               !vb# = word2Int# (word8ToWord# (indexWord8Array# ba vp#))
                                           in if isTrue# (vb# ==# 0x6E#)
                                                then if isExactNullAt# ba vp#
                                                       then goB (w .&. (w - 1))
                                                       else fallbackRow (I# tok#) i w
                                                else case JOD.runDecoderAt JOD.defaultMaxDepth pb idx (I# valTok#) JOD.decodeText of
                                                  Right (_, v) -> do
                                                    VM.unsafeWrite mv i (Just v)
                                                    goB (w .&. (w - 1))
                                                  Left _ -> fallbackRow (I# tok#) i w
                                         else fallbackRow (I# tok#) i w
                     fallbackRow !tok !i !w =
                       case JOD.runDecoderAt JOD.defaultMaxDepth pb idx tok dec of
                         Left err       -> pure (Left (JsonSourceError err))
                         Right (_, mv') -> do
                           VM.unsafeWrite mv i mv'
                           goB (w .&. (w - 1))
                 in goB w0
       goW 0
