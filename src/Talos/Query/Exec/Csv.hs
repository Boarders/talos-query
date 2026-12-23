{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}

-- | CSV execution backend for @talos-query@: single-core in-memory execution
-- ('runCsv', 'runCsvWithConfig'), bounded-memory file streaming ('runCsvFile',
-- 'runCsvFileM'), and multi-core parallel execution ('runCsvParallel',
-- 'runCsvPar') with quote-parity slicing and 'Talos.Query.Config.ParallelLookbehind' warmup.
module Talos.Query.Exec.Csv
  ( runCsv
  , runCsvWithOptions
  , runCsvWithConfig
  , runCsvFile
  , runCsvFileWithOptions
  , runCsvFileWithConfig
  , runCsvFileM
  , runCsvFileWithOptionsM
  , runCsvFileWithConfigM
  , runCsvParallel
  , runCsvPar
  , runCsvParallelWithOptions
  , runCsvParallelWithConfig
  ) where

import Control.Concurrent (forkOn, getNumCapabilities, newEmptyMVar, putMVar, takeMVar)
import Control.Exception (evaluate)
import Control.Monad.Catch (MonadMask, bracket)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.Bits ((.&.))
import qualified Data.ByteString as BS
import qualified Data.HashMap.Strict as HM
import Data.Int (Int32)
import Data.List (sortBy)
import qualified Data.Talos.Csv.Error as CsvE
import qualified Data.Talos.Csv.Internal.Buffer as CBuf
import qualified Data.Talos.Csv.Internal.Scan as CScan
import qualified Data.Talos.Csv.OnDemand as COD
import qualified Data.Talos.Csv.Options as COpts
import qualified Data.Text as T
import qualified Data.Vector.Primitive as VP
import Data.Word (Word8)
import GHC.Exts (Int(..), indexWord32Array#, word2Int#, word32ToWord#, (-#))
import GHC.IO (unsafeDupablePerformIO)
import System.IO (Handle, IOMode(..), hClose, openBinaryFile, withBinaryFile)
import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(..), attachBatchMemo, collectDataRows
  , csvToBatches, mkBatchFrame
  )
import Talos.Query.Config
  ( ColProjection(..), RunConfig(..), StageMeta(..), StepFlow(..)
  , defaultRunConfig, parallelismLookbehind
  )
import Talos.Query.Error (QueryError(..))
import Talos.Query.FastCsv
  ( ProjChunk(..), countQuotesSimd, scanProjectedQuotedSlice, scanProjectedSlice )
import Talos.Query.Internal.Pipeline
  ( Query(..), QueryM(..), Sink(..), SinkM(..), Stage(..), StageM(..)
  , parallelTreeMerge, sliceFromBoundsWithStart, splitOffsetsOnNewlines
  )
import Talos.Query.Mask (maskNone)
import Talos.Query.Pipeline (queryNeededCols, runBatches)

-- $setup
-- >>> :set -XDataKinds -XOverloadedLabels -XOverloadedStrings -XTypeApplications -XTypeOperators
-- >>> import qualified Data.ByteString as BS
-- >>> import Data.Int (Int64)
-- >>> import qualified Data.Talos.Csv.Options as COpts
-- >>> import Data.Text (Text)
-- >>> import Talos.Query.Config (RunConfig(..), defaultRunConfig)
-- >>> import Talos.Query.Exec.Csv
-- >>> import Talos.Query.Expr ((.>))
-- >>> import Talos.Query.Pipeline ((≫), count, from, keep, sumInt64Of)
-- >>> import Talos.Query.Schema (type (:::))
-- >>> type Row = '["sym" ::: Text, "qty" ::: Int64]

--------------------------------------------------------------------------------
-- Projected Zero-Copy Fast-Path Plan
--------------------------------------------------------------------------------

data ProjPlan = ProjPlan
  !(HM.HashMap T.Text Int)
  !(VP.Vector Int)
  !(VP.Vector Int)
  !Int

buildProjPlan :: COD.HeaderMap -> [T.Text] -> ProjPlan
buildProjPlan hm reqCols =
  let !uniq  = HM.keys (HM.fromList [(c, ()) | c <- reqCols])
      !found = sortBy (\(_, i) (_, j) -> compare i j)
                 [(c, idx) | c <- uniq, Just idx <- [COD.lookupHeader hm c]]
      !k     = length found
      !cMap  = HM.fromList [(c, slot) | (slot, (c, _)) <- zip [0..] found]
      !maxC  = if null found then -1 else maximum (map snd found)
      !c2s   = VP.generate (maxC + 1) $ \ci ->
                 case [slot | (slot, (_, idx)) <- zip [0..] found, idx == ci] of
                   (s:_) -> s
                   []    -> -1
      !nextN = VP.generate (maxC + 1) $ \ci ->
                 case [idx | (_, idx) <- found, idx >= ci] of
                   (nxt:_) -> nxt
                   []      -> maxC + 1
  in ProjPlan cMap c2s nextN k

{-# INLINE canUseFastProj #-}
canUseFastProj :: RunConfig -> COpts.CsvOptions -> Bool
canUseFastProj cfg opts =
  rcProjectedFastPath cfg
  && not (COpts.csvTrimWhitespace opts)
  && COpts.csvCommentChar opts == Nothing
  && COpts.csvNullValues opts == [BS.empty]
  && COpts.csvRaggedRows opts /= COpts.StrictColumnCount
  && COpts.csvMaxRowBytes opts == Nothing

{-# INLINE fitsInt32 #-}
fitsInt32 :: BS.ByteString -> Bool
fitsInt32 bs = BS.length bs <= fromIntegral (maxBound :: Int32)

-- | Skip leading blank lines (when 'COpts.csvSkipBlankLines') and leading
-- comment lines (when 'COpts.csvCommentChar') before the CSV header row.
skipLeadingSkippedLines :: COpts.CsvOptions -> BS.ByteString -> BS.ByteString
skipLeadingSkippedLines opts bs = go 0
  where
    !len      = BS.length bs
    !skipBlk  = COpts.csvSkipBlankLines opts
    !mComment = COpts.csvCommentChar opts
    go !p
      | p >= len = BS.empty
      | skipBlk && BS.index bs p == 0x0A = go (p + 1)
      | skipBlk && BS.index bs p == 0x0D && p + 1 < len && BS.index bs (p + 1) == 0x0A = go (p + 2)
      | Just cc <- mComment, BS.index bs p == cc =
          case BS.elemIndex 0x0A (BS.drop p bs) of
            Nothing  -> BS.empty
            Just rel -> go (p + rel + 1)
      | otherwise = BS.drop p bs

-- | Read the initial chunk from @h@, buffering up to 3 bytes if needed when
-- 'COpts.csvStripUtf8Bom' is enabled so a UTF-8 BOM split across pipe\/FIFO
-- reads is stripped reliably.
readInitialChunk :: Handle -> Int -> Bool -> IO (BS.ByteString, Bool)
readInitialChunk h chunkBytes stripBom
  | not stripBom = do
      raw <- BS.hGetSome h chunkBytes
      pure (raw, BS.null raw)
  | otherwise = go 0 []
  where
    go !accLen !revChunks = do
      raw <- BS.hGetSome h chunkBytes
      if BS.null raw
        then
          let !combined = BS.concat (reverse revChunks)
          in pure (CBuf.stripBomBS combined, True)
        else
          let !newLen = accLen + BS.length raw
              !chunks' = raw : revChunks
          in if newLen < 3
               then go newLen chunks'
               else
                 let !combined = case chunks' of
                                   [single] -> single
                                   _        -> BS.concat (reverse chunks')
                 in pure (CBuf.stripBomBS combined, False)

{-# INLINE checkMaxRowBytes #-}
checkMaxRowBytes :: COpts.CsvOptions -> Int -> Either QueryError ()
checkMaxRowBytes opts !n = case COpts.csvMaxRowBytes opts of
  Just lim | n > lim -> Left (CsvSourceError (CsvE.ScanFailure (CsvE.RowTooLarge n)))
  _                  -> Right ()

checkIndexedRowSizes :: COpts.CsvOptions -> CScan.CsvIndex -> Either QueryError ()
checkIndexedRowSizes opts (CScan.CsvIndex dOffs _ rowEnds (I# nRows#) _) =
  case COpts.csvMaxRowBytes opts of
    Nothing  -> Right ()
    Just lim -> go 0 0
      where
        !nRows = I# nRows#
        go !r !rowStart
          | r >= nRows = Right ()
          | otherwise  =
              let !(I# r#) = r
                  !dIdx#   = word2Int# (word32ToWord# (indexWord32Array# rowEnds r#))
                  !rowEnd  = I# (word2Int# (word32ToWord# (indexWord32Array# dOffs dIdx#)))
                  !rowLen  = rowEnd - rowStart
              in if rowLen > lim
                   then Left (CsvSourceError (CsvE.ScanFailure (CsvE.RowTooLarge rowLen)))
                   else go (r + 1) (rowEnd + 1)

{-# INLINE runProjectedChunk #-}
runProjectedChunk
  :: Int
  -> COpts.CsvOptions
  -> ProjPlan
  -> BS.ByteString
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> IO (Either QueryError (st, acc, StepFlow))
runProjectedChunk batchSz opts (ProjPlan cMap c2s nextN k) body st0 stepStage acc0 stepSink =
  scanProjectedSlice opts cMap c2s nextN k (max 64 batchSz) body st0 acc0 $ \st acc pc -> do
    let !bf = mkBatchFrame (pcRows pc) (CsvProjSource pc)
    (st', bf', flow) <- stepStage st bf
    !acc' <- stepSink acc (if maskNone (bfActive bf') then bf' else attachBatchMemo bf')
    Right (st', acc', flow)

{-# INLINE runProjectedQuotedChunk #-}
runProjectedQuotedChunk
  :: Int
  -> COpts.CsvOptions
  -> Word8
  -> ProjPlan
  -> BS.ByteString
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> IO (Either QueryError (Maybe (st, acc, StepFlow)))
runProjectedQuotedChunk batchSz opts quoteW8 (ProjPlan cMap c2s nextN k) body st0 stepStage acc0 stepSink =
  scanProjectedQuotedSlice opts quoteW8 cMap c2s nextN k (max 64 batchSz) body st0 acc0 $ \st acc pc -> do
    let !bf = mkBatchFrame (pcRows pc) (CsvProjSource pc)
    (st', bf', flow) <- stepStage st bf
    !acc' <- stepSink acc (if maskNone (bfActive bf') then bf' else attachBatchMemo bf')
    Right (st', acc', flow)

--------------------------------------------------------------------------------
-- Single-Core In-Memory Execution ('runCsv')
--------------------------------------------------------------------------------

-- | Execute @q@ over an in-memory CSV 'BS.ByteString' using 'defaultRunConfig'
-- and 'COpts.defaultCsvOptions'.
--
-- >>> runCsv (from @Row ≫ keep (#qty .> 10) ≫ sumInt64Of #qty) ("sym,qty\nA,5\nB,20\nC,30\n" :: BS.ByteString)
-- Right 50
{-# INLINE runCsv #-}
runCsv
  :: Query s r     -- ^ @q@ — query to execute
  -> BS.ByteString -- ^ @bs@ — raw CSV bytes
  -> Either QueryError r
runCsv = runCsvWithConfig defaultRunConfig COpts.defaultCsvOptions

-- | Execute @q@ over an in-memory CSV 'BS.ByteString' with explicit 'COpts.CsvOptions'.
--
-- >>> let tsv = COpts.defaultCsvOptions { COpts.csvDelimiter = 0x09 }
-- >>> runCsvWithOptions tsv (from @Row ≫ sumInt64Of #qty) ("sym\tqty\nA\t10\nB\t25\n" :: BS.ByteString)
-- Right 35
{-# INLINE runCsvWithOptions #-}
runCsvWithOptions
  :: COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> Query s r        -- ^ @q@ — query to execute
  -> BS.ByteString    -- ^ @bs@ — raw CSV bytes
  -> Either QueryError r
runCsvWithOptions = runCsvWithConfig defaultRunConfig

-- | Execute @q@ over an in-memory CSV 'BS.ByteString' with explicit @cfg@
-- (batch size clamped to \(\max(64, \mathrm{rcBatchSize}\;\mathrm{cfg})\)) and
-- 'COpts.CsvOptions'.
{-# INLINE runCsvWithConfig #-}
runCsvWithConfig
  :: RunConfig        -- ^ @cfg@ — execution tuning parameters
  -> COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> Query s r        -- ^ @q@ — query to execute
  -> BS.ByteString    -- ^ @bs@ — raw CSV bytes
  -> Either QueryError r
runCsvWithConfig cfg opts q@(Query (Stage _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) bs
  | canUseFastProj cfg opts
  , NeedCols reqCols <- queryNeededCols q
  , BS.length bs >= rcMinFastPathBytes cfg
  , fitsInt32 bs =
      let !bsBom   = if COpts.csvStripUtf8Bom opts then CBuf.stripBomBS bs else bs
          !bsClean = skipLeadingSkippedLines opts bsBom
      in case BS.elemIndex 0x0A bsClean of
           Nothing -> fallback
           Just hdrEnd ->
             let !hdrLine = BS.take (hdrEnd + 1) bsClean
                 !body    = BS.drop (hdrEnd + 1) bsClean
                 !hdrOddQ = case COpts.csvQuote opts of
                              Nothing -> False
                              Just qb -> odd (countQuotesSimd qb hdrLine)
             in if hdrOddQ
                  then fallback
                  else
                    let !hdrPB = CBuf.fromByteStringRaw False hdrLine
                    in case CScan.indexCsvBuffer CScan.defaultBackend (CScan.scanConfigFromOptions True opts) hdrPB of
                         Left e -> Left (CsvSourceError (CsvE.ScanFailure e))
                         Right hdrIdx -> case COD.parseHeaderRow opts hdrPB hdrIdx 0 of
                           Left e   -> Left (CsvSourceError e)
                           Right hm ->
                             let !plan = buildProjPlan hm reqCols
                             in case COpts.csvQuote opts of
                                  Nothing -> runUnquoted opts plan body
                                  Just qb ->
                                    if not (BS.elem qb body)
                                      then runUnquoted (opts { COpts.csvQuote = Nothing }) plan body
                                      else if COpts.csvQuoteMode opts == COpts.StrictQuotes
                                        then fallback
                                        else case unsafeDupablePerformIO (runProjectedQuotedChunk (rcBatchSize cfg) opts qb plan body st0 stepStage acc0 stepSink) of
                                               Left err               -> Left err
                                               Right (Just (_, a, _)) -> Right (doneSink a)
                                               Right Nothing          -> fallback
  | otherwise = fallback
  where
    runUnquoted optsNoQ plan body =
      case unsafeDupablePerformIO (runProjectedChunk (rcBatchSize cfg) optsNoQ plan body st0 stepStage acc0 stepSink) of
        Left err        -> Left err
        Right (_, a, _) -> Right (doneSink a)
    fallback = do
      batches <- csvToBatches opts (max 64 (rcBatchSize cfg)) bs
      runBatches q batches

--------------------------------------------------------------------------------
-- Bounded-Memory File Streaming ('runCsvFile', 'runCsvFileM')
--------------------------------------------------------------------------------

-- | Stream @q@ over a CSV file in bounded memory using 'defaultRunConfig'
-- and 'COpts.defaultCsvOptions'.
--
-- __Preconditions:__
--
-- * @path@ exists and is readable.
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading @path@ fails.
{-# INLINE runCsvFile #-}
runCsvFile
  :: Query s r -- ^ @q@ — query to execute
  -> FilePath  -- ^ @path@ — path to the CSV file
  -> IO (Either QueryError r)
runCsvFile = runCsvFileWithConfig defaultRunConfig COpts.defaultCsvOptions

-- | Stream @q@ over a CSV file in bounded memory with explicit 'COpts.CsvOptions'.
--
-- __Preconditions:__
--
-- * @path@ exists and is readable.
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading @path@ fails.
{-# INLINE runCsvFileWithOptions #-}
runCsvFileWithOptions
  :: COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> Query s r        -- ^ @q@ — query to execute
  -> FilePath         -- ^ @path@ — path to the CSV file
  -> IO (Either QueryError r)
runCsvFileWithOptions = runCsvFileWithConfig defaultRunConfig

-- | Stream @q@ over a CSV file in bounded memory with explicit @cfg@
-- (chunk size clamped to \(\max(65536, \mathrm{rcFileChunkBytes}\;\mathrm{cfg})\),
-- batch size clamped to \(\max(64, \mathrm{rcBatchSize}\;\mathrm{cfg})\)) and
-- 'COpts.CsvOptions'. Quote-free chunks use the projected SIMD scanner; if a
-- chunk contains quotes, execution switches to the full RFC 4180 scanner.
--
-- __Preconditions:__
--
-- * @path@ exists and is readable.
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading @path@ fails.
runCsvFileWithConfig
  :: RunConfig        -- ^ @cfg@ — execution tuning parameters
  -> COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> Query s r        -- ^ @q@ — query to execute
  -> FilePath         -- ^ @path@ — path to the CSV file
  -> IO (Either QueryError r)
runCsvFileWithConfig cfg opts q@(Query (Stage _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) path =
  withBinaryFile path ReadMode $ \h -> do
    let !chunkBytes = max 65536 (rcFileChunkBytes cfg)
        !batchSz    = max 64 (rcBatchSize cfg)
        !proj       = if canUseFastProj cfg opts then queryNeededCols q else NeedAllCols
    case proj of
      NeedCols reqCols -> streamFileFast h chunkBytes batchSz opts reqCols st0 stepStage acc0 stepSink doneSink
      NeedAllCols -> do
        ws <- CScan.newScanWorkspace chunkBytes
        streamFileFull h ws chunkBytes batchSz opts True 0 [] Nothing st0 stepStage acc0 stepSink doneSink

streamFileFast
  :: Handle
  -> Int
  -> Int
  -> COpts.CsvOptions
  -> [T.Text]
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> (acc -> r)
  -> IO (Either QueryError r)
streamFileFast h chunkBytes batchSz opts reqCols st0 stepStage acc0 stepSink doneSink =
  go True 0 [] Nothing st0 acc0
  where
    !optsNoQ = opts { COpts.csvQuote = Nothing }
    hasQuote bs = case COpts.csvQuote opts of
      Nothing -> False
      Just qb -> BS.elem qb bs

    flattenCarry revChunks chunk0 = case revChunks of
      [] -> chunk0
      _  -> BS.concat (reverse (if BS.null chunk0 then revChunks else chunk0 : revChunks))

    go isFirst !carryLen !carryRev mState !st !acc = do
      (!chunk0, !isEof) <-
        if isFirst
          then readInitialChunk h chunkBytes (COpts.csvStripUtf8Bom opts)
          else do
            raw <- BS.hGetSome h chunkBytes
            pure (raw, BS.null raw)
      if isEof && carryLen == 0 && BS.null chunk0
        then case mState of
          Nothing -> pure (Left (CsvSourceError CsvE.MissingHeader))
          Just _  -> pure (Right (doneSink acc))
        else if not isEof && not (BS.elem 0x0A chunk0) && not (hasQuote chunk0)
          then
            let !carryLen' = carryLen + BS.length chunk0
                !carryRev' = if BS.null chunk0 then carryRev else chunk0 : carryRev
            in go False carryLen' carryRev' mState st acc
          else do
            let !buf = flattenCarry carryRev chunk0
            if BS.null buf
              then if isEof
                then case mState of
                  Nothing -> pure (Left (CsvSourceError CsvE.MissingHeader))
                  Just _  -> pure (Right (doneSink acc))
                else go False 0 [] mState st acc
              else if hasQuote buf || not (fitsInt32 buf)
                then do
                  -- Hand off to full RFC 4180 scanner when a quote or >2GiB line is encountered.
                  ws <- CScan.newScanWorkspace chunkBytes
                  let !mHdr = fst <$> mState
                  streamFileFullFromBuf h ws chunkBytes batchSz opts buf isEof mHdr st stepStage acc stepSink doneSink
                else case mState of
                  Nothing ->
                    let !bufTrim = skipLeadingSkippedLines opts buf
                    in if BS.null bufTrim
                         then if isEof
                           then pure (Left (CsvSourceError CsvE.MissingHeader))
                           else go False 0 [] Nothing st acc
                         else case BS.elemIndex 0x0A bufTrim of
                           Nothing
                             | not isEof -> go False (BS.length bufTrim) [bufTrim] Nothing st acc
                             | otherwise -> do
                                 ws <- CScan.newScanWorkspace chunkBytes
                                 streamFileFullFromBuf h ws chunkBytes batchSz opts bufTrim True Nothing st stepStage acc stepSink doneSink
                           Just hdrEnd ->
                             let !hdrLine = BS.take (hdrEnd + 1) bufTrim
                                 !restBuf = BS.drop (hdrEnd + 1) bufTrim
                                 !hdrPB   = CBuf.fromByteStringRaw False hdrLine
                             in case CScan.indexCsvBuffer CScan.defaultBackend (CScan.scanConfigFromOptions True optsNoQ) hdrPB of
                                  Left e -> pure (Left (CsvSourceError (CsvE.ScanFailure e)))
                                  Right hdrIdx -> case COD.parseHeaderRow optsNoQ hdrPB hdrIdx 0 of
                                    Left e   -> pure (Left (CsvSourceError e))
                                    Right hm ->
                                      let !plan = buildProjPlan hm reqCols
                                      in processBody restBuf isEof hm plan st acc
                  Just (hm, plan) ->
                    processBody buf isEof hm plan st acc

    processBody buf isEof hm plan !st !acc
      | BS.null buf =
          if isEof
            then pure (Right (doneSink acc))
            else go False 0 [] (Just (hm, plan)) st acc
      | otherwise =
          let (!toScan, !nextCarry) =
                if isEof
                  then (buf, BS.empty)
                  else case BS.elemIndexEnd 0x0A buf of
                    Nothing  -> (BS.empty, buf)
                    Just idx -> (BS.take (idx + 1) buf, BS.drop (idx + 1) buf)
              !ncLen = BS.length nextCarry
              !ncRev = if ncLen == 0 then [] else [nextCarry]
          in if BS.null toScan
               then go False ncLen ncRev (Just (hm, plan)) st acc
               else do
                 eRes <- scanProjectedSlice optsNoQ (planMap plan) (planC2S plan) (planNext plan) (planK plan)
                           batchSz toScan st acc $ \s a pc -> do
                             let !bf = mkBatchFrame (pcRows pc) (CsvProjSource pc)
                             (s', bf', flow) <- stepStage s bf
                             !a' <- stepSink a (if maskNone (bfActive bf') then bf' else attachBatchMemo bf')
                             Right (s', a', flow)
                 case eRes of
                   Left err       -> pure (Left err)
                   Right (st', acc', flow)
                     | flow == Stop || isEof -> pure (Right (doneSink acc'))
                     | otherwise             -> go False ncLen ncRev (Just (hm, plan)) st' acc'

    planMap  (ProjPlan m _ _ _) = m
    planC2S  (ProjPlan _ c _ _) = c
    planNext (ProjPlan _ _ n _) = n
    planK    (ProjPlan _ _ _ k) = k

streamFileFull
  :: Handle -> CScan.ScanWorkspace -> Int -> Int -> COpts.CsvOptions
  -> Bool -> Int -> [BS.ByteString] -> Maybe COD.HeaderMap
  -> st -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc -> (acc -> BatchFrame -> Either QueryError acc) -> (acc -> r)
  -> IO (Either QueryError r)
streamFileFull h ws chunkBytes batchSz opts isFirst !carryLen !carryRev mHdr !st stepStage !acc stepSink doneSink = do
  (!chunk0, !isEof) <-
    if isFirst
      then readInitialChunk h chunkBytes (COpts.csvStripUtf8Bom opts)
      else do
        raw <- BS.hGetSome h chunkBytes
        pure (raw, BS.null raw)
  if isEof && carryLen == 0 && BS.null chunk0
    then case mHdr of
      Nothing -> pure (Left (CsvSourceError CsvE.MissingHeader))
      Just _  -> pure (Right (doneSink acc))
    else if not isEof && not (BS.elem 0x0A chunk0)
      then
        let !carryLen' = carryLen + BS.length chunk0
            !carryRev' = if BS.null chunk0 then carryRev else chunk0 : carryRev
        in case checkMaxRowBytes opts carryLen' of
             Left err -> pure (Left err)
             Right () -> streamFileFull h ws chunkBytes batchSz opts False carryLen' carryRev' mHdr st stepStage acc stepSink doneSink
      else do
        pb <- case carryRev of
                []       -> pure (CBuf.fromByteStringRaw False chunk0)
                [single] -> CBuf.fromByteStringPair single chunk0
                _        -> pure (CBuf.fromByteStringRaw False (BS.concat (reverse (if BS.null chunk0 then carryRev else chunk0 : carryRev))))
        streamFileStepPB h ws chunkBytes batchSz opts pb isEof mHdr st stepStage acc stepSink doneSink

streamFileFullFromBuf
  :: Handle -> CScan.ScanWorkspace -> Int -> Int -> COpts.CsvOptions
  -> BS.ByteString -> Bool -> Maybe COD.HeaderMap
  -> st -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc -> (acc -> BatchFrame -> Either QueryError acc) -> (acc -> r)
  -> IO (Either QueryError r)
streamFileFullFromBuf h ws chunkBytes batchSz opts buf isEof mHdr !st stepStage !acc stepSink doneSink = do
  let !pb = CBuf.fromByteStringRaw False buf
  streamFileStepPB h ws chunkBytes batchSz opts pb isEof mHdr st stepStage acc stepSink doneSink

streamFileStepPB
  :: Handle -> CScan.ScanWorkspace -> Int -> Int -> COpts.CsvOptions
  -> CBuf.PaddedBuffer -> Bool -> Maybe COD.HeaderMap
  -> st -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc -> (acc -> BatchFrame -> Either QueryError acc) -> (acc -> r)
  -> IO (Either QueryError r)
streamFileStepPB h ws chunkBytes batchSz opts pb isEof mHdr !st stepStage !acc stepSink doneSink = do
  eIdx <- CScan.indexCsvBufferWith CScan.defaultBackend (CScan.scanConfigFromOptions isEof opts) ws pb
  case eIdx of
    Left err -> pure (Left (CsvSourceError (CsvE.ScanFailure err)))
    Right idx ->
      let !nRows = CScan.ciRowCount idx
      in if nRows == 0 && not isEof
           then case checkMaxRowBytes opts (CBuf.pbLen pb) of
             Left err -> pure (Left err)
             Right () ->
               let !c = CBuf.sliceToByteString pb 0 (CBuf.pbLen pb)
               in streamFileFull h ws chunkBytes batchSz opts False (BS.length c) [c] mHdr st stepStage acc stepSink doneSink
           else case checkIndexedRowSizes opts idx of
             Left err -> pure (Left err)
             Right () ->
               let !nextCarry =
                     if isEof || nRows == 0
                       then BS.empty
                       else
                         let !lastRowEnd = lastRowEndOffset idx
                         in CBuf.sliceToByteString pb (lastRowEnd + 1) (CBuf.pbLen pb)
                   !ncLen = BS.length nextCarry
                   !ncRev = if ncLen == 0 then [] else [nextCarry]
               in case checkMaxRowBytes opts ncLen of
                 Left err -> pure (Left err)
                 Right () -> case mHdr of
                   Nothing -> case COD.findFirstDataRow opts pb idx 0 of
                     Nothing
                       | not isEof -> streamFileFull h ws chunkBytes batchSz opts False ncLen ncRev Nothing st stepStage acc stepSink doneSink
                       | otherwise -> pure (Left (CsvSourceError CsvE.MissingHeader))
                     Just hr -> case COD.parseHeaderRow opts pb idx hr of
                       Left e   -> pure (Left (CsvSourceError e))
                       Right hm -> runRows hm (hr + 1) nextCarry ncLen ncRev
                   Just hm -> runRows hm 0 nextCarry ncLen ncRev
      where
        runRows hm startRow _ ncLen ncRev =
          case collectDataRows opts (COD.headerCount hm) pb idx startRow of
            Left err      -> pure (Left err)
            Right rowIdxs ->
              let !batches = sliceBatches batchSz opts pb idx hm rowIdxs
              in case feedChunkBatches stepStage stepSink st acc batches of
                   Left err -> pure (Left err)
                   Right (st', acc', flow)
                     | flow == Stop || isEof -> pure (Right (doneSink acc'))
                     | otherwise             -> streamFileFull h ws chunkBytes batchSz opts False ncLen ncRev (Just hm) st' stepStage acc' stepSink doneSink

lastRowEndOffset :: CScan.CsvIndex -> Int
lastRowEndOffset (CScan.CsvIndex dOffs _ rowEnds (I# nRows#) _) =
  let !lastD# = word2Int# (word32ToWord# (indexWord32Array# rowEnds (nRows# -# 1#)))
  in I# (word2Int# (word32ToWord# (indexWord32Array# dOffs lastD#)))

sliceBatches :: Int -> COpts.CsvOptions -> CBuf.PaddedBuffer -> CScan.CsvIndex -> COD.HeaderMap -> VP.Vector Int -> [BatchFrame]
sliceBatches batchSz opts pb idx hm allRows = go 0
  where
    !total = VP.length allRows
    !step  = max 64 batchSz
    go !off
      | off >= total = []
      | otherwise    =
          let !len = min step (total - off)
              !sl  = VP.slice off len allRows
              !src = CsvBatchSource opts pb idx hm sl
          in mkBatchFrame len src : go (off + len)

feedChunkBatches
  :: (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> st
  -> acc
  -> [BatchFrame]
  -> Either QueryError (st, acc, StepFlow)
feedChunkBatches stepStage stepSink = go
  where
    go !st !acc [] = Right (st, acc, Continue)
    go !st !acc (bf:rest) = do
      (st', bf', flow) <- stepStage st bf
      !acc' <- stepSink acc (if maskNone (bfActive bf') then bf' else attachBatchMemo bf')
      case flow of
        Continue -> go st' acc' rest
        Stop     -> Right (st', acc', Stop)

-- | Stream a monadic @qm@ over a CSV file in bounded memory using
-- 'defaultRunConfig' and 'COpts.defaultCsvOptions'.
--
-- __Preconditions:__
--
-- * @path@ exists and is readable.
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading @path@ fails,
-- or any exception raised by user monadic actions in @qm@. The file handle is
-- closed on exception via 'bracket'.
runCsvFileM
  :: (MonadIO m, MonadMask m)
  => QueryM m s r -- ^ @qm@ — monadic query to execute
  -> FilePath     -- ^ @path@ — path to the CSV file
  -> m (Either QueryError r)
runCsvFileM = runCsvFileWithConfigM defaultRunConfig COpts.defaultCsvOptions

-- | Stream a monadic @qm@ over a CSV file in bounded memory with explicit
-- 'COpts.CsvOptions'.
--
-- __Preconditions:__
--
-- * @path@ exists and is readable.
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading @path@ fails,
-- or any exception raised by user monadic actions in @qm@. The file handle is
-- closed on exception via 'bracket'.
runCsvFileWithOptionsM
  :: (MonadIO m, MonadMask m)
  => COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> QueryM m s r     -- ^ @qm@ — monadic query to execute
  -> FilePath         -- ^ @path@ — path to the CSV file
  -> m (Either QueryError r)
runCsvFileWithOptionsM = runCsvFileWithConfigM defaultRunConfig

-- | Stream a monadic @qm@ over a CSV file in bounded memory with explicit
-- @cfg@ (chunk size clamped to \(\max(65536, \mathrm{rcFileChunkBytes}\;\mathrm{cfg})\),
-- batch size clamped to \(\max(64, \mathrm{rcBatchSize}\;\mathrm{cfg})\)) and
-- 'COpts.CsvOptions'.
--
-- __Preconditions:__
--
-- * @path@ exists and is readable.
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading @path@ fails,
-- or any exception raised by user monadic actions in @qm@. The file handle is
-- closed on exception via 'bracket'.
runCsvFileWithConfigM
  :: (MonadIO m, MonadMask m)
  => RunConfig        -- ^ @cfg@ — execution tuning parameters
  -> COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> QueryM m s r     -- ^ @qm@ — monadic query to execute
  -> FilePath         -- ^ @path@ — path to the CSV file
  -> m (Either QueryError r)
runCsvFileWithConfigM cfg opts (QueryM (StageM st0 stepStage) (SinkM acc0 stepSink doneSink)) path =
  let !chunkBytes = max 65536 (rcFileChunkBytes cfg)
      !batchSz    = max 64 (rcBatchSize cfg)
  in bracket (liftIO (openBinaryFile path ReadMode)) (liftIO . hClose) $ \h -> do
       ws <- liftIO (CScan.newScanWorkspace chunkBytes)
       go h ws chunkBytes batchSz True 0 [] Nothing st0 acc0
  where
    go h ws chunkBytes batchSz isFirst !carryLen !carryRev mHdr !st !acc = do
      (!chunk0, !isEof) <- liftIO $
        if isFirst
          then readInitialChunk h chunkBytes (COpts.csvStripUtf8Bom opts)
          else do
            raw <- BS.hGetSome h chunkBytes
            pure (raw, BS.null raw)
      if isEof && carryLen == 0 && BS.null chunk0
        then case mHdr of
          Nothing -> pure (Left (CsvSourceError CsvE.MissingHeader))
          Just _  -> Right <$> doneSink acc
        else if not isEof && not (BS.elem 0x0A chunk0)
          then
            let !carryLen' = carryLen + BS.length chunk0
                !carryRev' = if BS.null chunk0 then carryRev else chunk0 : carryRev
            in case checkMaxRowBytes opts carryLen' of
                 Left err -> pure (Left err)
                 Right () -> go h ws chunkBytes batchSz False carryLen' carryRev' mHdr st acc
          else do
            pb <- liftIO $ case carryRev of
                    []       -> pure (CBuf.fromByteStringRaw False chunk0)
                    [single] -> CBuf.fromByteStringPair single chunk0
                    _        -> pure (CBuf.fromByteStringRaw False (BS.concat (reverse (if BS.null chunk0 then carryRev else chunk0 : carryRev))))
            eIdx <- liftIO (CScan.indexCsvBufferWith CScan.defaultBackend (CScan.scanConfigFromOptions isEof opts) ws pb)
            case eIdx of
              Left err -> pure (Left (CsvSourceError (CsvE.ScanFailure err)))
              Right idx ->
                let !nRows = CScan.ciRowCount idx
                in if nRows == 0 && not isEof
                     then case checkMaxRowBytes opts (CBuf.pbLen pb) of
                       Left err -> pure (Left err)
                       Right () ->
                         let !c = CBuf.sliceToByteString pb 0 (CBuf.pbLen pb)
                         in go h ws chunkBytes batchSz False (BS.length c) [c] mHdr st acc
                     else case checkIndexedRowSizes opts idx of
                       Left err -> pure (Left err)
                       Right () ->
                         let !nextCarry =
                               if isEof || nRows == 0
                                 then BS.empty
                                 else
                                   let !lastRowEnd = lastRowEndOffset idx
                                   in CBuf.sliceToByteString pb (lastRowEnd + 1) (CBuf.pbLen pb)
                             !ncLen = BS.length nextCarry
                             !ncRev = if ncLen == 0 then [] else [nextCarry]
                         in case checkMaxRowBytes opts ncLen of
                           Left err -> pure (Left err)
                           Right () -> case mHdr of
                             Nothing -> case COD.findFirstDataRow opts pb idx 0 of
                               Nothing
                                 | not isEof -> go h ws chunkBytes batchSz False ncLen ncRev Nothing st acc
                                 | otherwise -> pure (Left (CsvSourceError CsvE.MissingHeader))
                               Just hr -> case COD.parseHeaderRow opts pb idx hr of
                                 Left e   -> pure (Left (CsvSourceError e))
                                 Right hm -> runRowsM hm (hr + 1) ncLen ncRev pb idx isEof
                             Just hm -> runRowsM hm 0 ncLen ncRev pb idx isEof
      where
        runRowsM hm startRow ncLen ncRev pb idx eof =
          case collectDataRows opts (COD.headerCount hm) pb idx startRow of
            Left err      -> pure (Left err)
            Right rowIdxs -> do
              let !batches = sliceBatches batchSz opts pb idx hm rowIdxs
              eStep <- feedChunkBatchesM stepStage stepSink st acc batches
              case eStep of
                Left err -> pure (Left err)
                Right (st', acc', flow)
                  | flow == Stop || eof -> Right <$> doneSink acc'
                  | otherwise           -> go h ws chunkBytes batchSz False ncLen ncRev (Just hm) st' acc'

feedChunkBatchesM
  :: Monad m
  => (st -> BatchFrame -> m (Either QueryError (st, BatchFrame, StepFlow)))
  -> (acc -> BatchFrame -> m (Either QueryError acc))
  -> st
  -> acc
  -> [BatchFrame]
  -> m (Either QueryError (st, acc, StepFlow))
feedChunkBatchesM stepStage stepSink = go
  where
    go !st !acc [] = pure (Right (st, acc, Continue))
    go !st !acc (bf:rest) = do
      rSt <- stepStage st bf
      case rSt of
        Left err -> pure (Left err)
        Right (st', bf', flow) -> do
          rAcc <- if maskNone (bfActive bf')
                    then pure (Right acc)
                    else stepSink acc bf'
          case rAcc of
            Left err   -> pure (Left err)
            Right acc' -> case flow of
              Continue -> go st' acc' rest
              Stop     -> pure (Right (st', acc', Stop))

--------------------------------------------------------------------------------
-- Multi-core parallel CSV execution
--------------------------------------------------------------------------------

-- | Short alias for 'runCsvParallel'.
--
-- >>> runCsvPar (from @Row ≫ count) ("sym,qty\nA,1\nB,2\nC,3\n" :: BS.ByteString)
-- Right 3
{-# INLINE runCsvPar #-}
runCsvPar
  :: Query s r     -- ^ @q@ — query to execute
  -> BS.ByteString -- ^ @bs@ — raw CSV bytes
  -> IO (Either QueryError r)
runCsvPar = runCsvParallel

-- | Execute @q@ in parallel across GHC capabilities (@+RTS -N@) using
-- 'defaultRunConfig' and 'COpts.defaultCsvOptions'. Falls back to sequential
-- execution when @q@ is 'Talos.Query.Config.SequentialOnly' or when the input
-- is smaller than two worker slices.
{-# INLINE runCsvParallel #-}
runCsvParallel
  :: Query s r     -- ^ @q@ — query to execute
  -> BS.ByteString -- ^ @bs@ — raw CSV bytes
  -> IO (Either QueryError r)
runCsvParallel = runCsvParallelWithConfig defaultRunConfig COpts.defaultCsvOptions

-- | Execute @q@ in parallel across GHC capabilities (@+RTS -N@) with explicit
-- 'COpts.CsvOptions'.
{-# INLINE runCsvParallelWithOptions #-}
runCsvParallelWithOptions
  :: COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> Query s r        -- ^ @q@ — query to execute
  -> BS.ByteString    -- ^ @bs@ — raw CSV bytes
  -> IO (Either QueryError r)
runCsvParallelWithOptions = runCsvParallelWithConfig defaultRunConfig

-- | Execute @q@ in parallel with explicit @cfg@ and 'COpts.CsvOptions'.
-- Worker count is bounded by
-- \(\min(\mathrm{capLimit}, \max(1, \lfloor \mathrm{BS.length}\;\mathrm{bs} / \max(1, \mathrm{rcMinParallelBytes}\;\mathrm{cfg}) \rfloor))\).
{-# INLINE runCsvParallelWithConfig #-}
runCsvParallelWithConfig
  :: RunConfig        -- ^ @cfg@ — execution tuning parameters
  -> COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> Query s r        -- ^ @q@ — query to execute
  -> BS.ByteString    -- ^ @bs@ — raw CSV bytes
  -> IO (Either QueryError r)
runCsvParallelWithConfig cfg opts q@(Query (Stage meta st0 stepStage) (Sink acc0 stepSink mergeSink doneSink _ _)) bs = do
  caps <- getNumCapabilities
  let !capLimit  = maybe caps (min caps . max 1) (rcMaxThreads cfg)
      !minSlice  = max 1 (rcMinParallelBytes cfg)
      !nWorkers  = min capLimit (max 1 (BS.length bs `div` minSlice))
  case parallelismLookbehind (smParallel meta) of
    Nothing -> pure (runCsvWithConfig cfg opts q bs)
    Just !lookbehind
      | nWorkers <= 1 -> pure (runCsvWithConfig cfg opts q bs)
      | otherwise -> do
          let !bsBom   = if COpts.csvStripUtf8Bom opts then CBuf.stripBomBS bs else bs
              !bsClean = skipLeadingSkippedLines opts bsBom
          case BS.elemIndex 0x0A bsClean of
            Nothing -> pure (runCsvWithConfig cfg opts q bs)
            Just hdrEnd ->
              let !hdrLine   = BS.take (hdrEnd + 1) bsClean
                  !body      = BS.drop (hdrEnd + 1) bsClean
                  !batchSz   = max 64 (rcBatchSize cfg)
                  !allowFast = canUseFastProj cfg opts
              in runFullParallelCsv cfg batchSz allowFast lookbehind opts q bs bsClean hdrLine body nWorkers st0 stepStage acc0 stepSink mergeSink doneSink

runFullParallelCsv
  :: RunConfig
  -> Int
  -> Bool
  -> Int
  -> COpts.CsvOptions
  -> Query s r
  -> BS.ByteString
  -> BS.ByteString
  -> BS.ByteString
  -> BS.ByteString
  -> Int
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> (acc -> acc -> acc)
  -> (acc -> r)
  -> IO (Either QueryError r)
runFullParallelCsv cfg !batchSz !allowFast !lookbehind opts q origBs bsClean hdrLine body nWorkers st0 stepStage acc0 stepSink mergeSink doneSink = do
  let !hdrOddQ = case COpts.csvQuote opts of
                   Nothing -> False
                   Just qb -> odd (countQuotesSimd qb hdrLine)
  if hdrOddQ
    then if lookbehind > 0
           then pure (runCsvWithConfig cfg opts q origBs)
           else runStage2ParallelCsv batchSz opts bsClean nWorkers st0 stepStage acc0 stepSink mergeSink doneSink
    else do
      let !hdrPB = CBuf.fromByteStringRaw False hdrLine
      case CScan.indexCsvBuffer CScan.defaultBackend (CScan.scanConfigFromOptions True opts) hdrPB of
        Left e -> pure (Left (CsvSourceError (CsvE.ScanFailure e)))
        Right hdrIdx -> case COD.parseHeaderRow opts hdrPB hdrIdx 0 of
          Left e -> pure (Left (CsvSourceError e))
          Right hm -> do
            let !mProj = if allowFast
                           then case queryNeededCols q of
                                  NeedCols reqCols -> Just (buildProjPlan hm reqCols)
                                  NeedAllCols      -> Nothing
                           else Nothing
                !rawBounds = splitOffsetsOnNewlines nWorkers body
                !rawSlices = sliceFromBoundsWithStart body rawBounds
            case COpts.csvQuote opts of
              Nothing ->
                runParallelSlicesUnquoted batchSz lookbehind opts hm mProj body rawSlices st0 stepStage acc0 stepSink mergeSink doneSink
              Just qb -> do
                -- Fast optimistic single-pass: each worker checks `BS.elem qb sl`.
                -- On unquoted files (0 quotes), this does one pass over RAM.
                -- On quoted files, `BS.elem` finds a quote quickly and switches to
                -- the exact RFC 4180 quote-parity parallel path.
                mvars <- mapM (\(wid, (startOff, sl)) -> do
                  mv <- newEmptyMVar
                  _ <- forkOn wid $ do
                    if BS.elem qb sl
                      then putMVar mv Nothing
                      else do
                        let !optsNoQ = opts { COpts.csvQuote = Nothing }
                        res <- runOneUnquotedWorker batchSz lookbehind optsNoQ hm mProj body startOff sl st0 stepStage acc0 stepSink
                        case res of
                          Left err -> putMVar mv (Just (Left err))
                          Right a  -> do
                            !a' <- evaluate a
                            putMVar mv (Just (Right a'))
                  pure mv) (zip [0..] rawSlices)
                results <- mapM takeMVar mvars
                if any (== Nothing) (map (fmap (const ())) results)
                  then
                    if lookbehind > 0
                      then
                        -- Bounded-lookbehind scans on quoted CSVs fall back cleanly to sequential
                        pure (runCsvWithConfig cfg opts q origBs)
                      else do
                        -- Exact RFC 4180 quote-parity parallel pass across all slices.
                        let !plainSlices = map snd rawSlices
                        qVars <- mapM (\(wid, sl) -> do
                          mv <- newEmptyMVar
                          _ <- forkOn wid $ do
                            let !qc = countQuotesSimd qb sl
                            putMVar mv qc
                          pure mv) (zip [0..] plainSlices)
                        qCounts <- mapM takeMVar qVars
                        let !totalQ = sum qCounts
                        if odd totalQ
                          then runStage2ParallelCsv batchSz opts bsClean nWorkers st0 stepStage acc0 stepSink mergeSink doneSink
                          else do
                            let !safeBounds = adjustBoundsForQuoteParity qb body rawBounds qCounts
                                !safeSlices = sliceFromBounds body safeBounds
                                !mProjQ     = if COpts.csvQuoteMode opts == COpts.StrictQuotes then Nothing else mProj
                            runParallelSlicesQuoted batchSz opts qb hm mProjQ safeSlices st0 stepStage acc0 stepSink mergeSink doneSink
                  else do
                    let eAccs = [e | Just e <- results]
                    case sequence eAccs of
                      Left err   -> pure (Left err)
                      Right accs -> do
                        !merged <- parallelTreeMerge mergeSink acc0 accs
                        pure (Right (doneSink merged))

runOneUnquotedWorker
  :: Int -> Int -> COpts.CsvOptions -> COD.HeaderMap -> Maybe ProjPlan
  -> BS.ByteString -> Int -> BS.ByteString
  -> st -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc -> (acc -> BatchFrame -> Either QueryError acc)
  -> IO (Either QueryError acc)
runOneUnquotedWorker !batchSz !lookbehind opts hm mProj body startOff sl st0 stepStage acc0 stepSink = do
  eStWarm <- if lookbehind <= 0 || startOff <= 0
    then pure (Right st0)
    else do
      let !warmSlice = takeLastKLines opts lookbehind body startOff
          !noopSink  = \() _ -> Right ()
      case mProj of
        Just plan | fitsInt32 warmSlice ->
          fmap (\(s, (), _) -> s) <$> runProjectedChunk batchSz opts plan warmSlice st0 stepStage () noopSink
        _ -> runSliceStreamingStageOnly batchSz opts hm warmSlice st0 stepStage
  case eStWarm of
    Left err     -> pure (Left err)
    Right stWarm ->
      case mProj of
        Just plan | fitsInt32 sl ->
          fmap (\(_, a, _) -> a) <$> runProjectedChunk batchSz opts plan sl stWarm stepStage acc0 stepSink
        _ -> runSliceStreaming batchSz opts hm sl stWarm stepStage acc0 stepSink

runParallelSlicesUnquoted
  :: Int -> Int -> COpts.CsvOptions -> COD.HeaderMap -> Maybe ProjPlan
  -> BS.ByteString -> [(Int, BS.ByteString)]
  -> st -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc -> (acc -> BatchFrame -> Either QueryError acc)
  -> (acc -> acc -> acc) -> (acc -> r)
  -> IO (Either QueryError r)
runParallelSlicesUnquoted !batchSz !lookbehind opts hm mProj body slices st0 stepStage acc0 stepSink mergeSink doneSink = do
  mvars <- mapM (\(wid, (startOff, sl)) -> do
    mv <- newEmptyMVar
    _ <- forkOn wid $ do
      res <- runOneUnquotedWorker batchSz lookbehind opts hm mProj body startOff sl st0 stepStage acc0 stepSink
      case res of
        Left err -> putMVar mv (Left err)
        Right a  -> do
          !a' <- evaluate a
          putMVar mv (Right a')
    pure mv) (zip [0..] slices)
  results <- mapM takeMVar mvars
  case sequence results of
    Left err   -> pure (Left err)
    Right accs -> do
      !merged <- parallelTreeMerge mergeSink acc0 accs
      pure (Right (doneSink merged))

runParallelSlicesQuoted
  :: Int -> COpts.CsvOptions -> Word8 -> COD.HeaderMap -> Maybe ProjPlan -> [BS.ByteString]
  -> st -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc -> (acc -> BatchFrame -> Either QueryError acc)
  -> (acc -> acc -> acc) -> (acc -> r)
  -> IO (Either QueryError r)
runParallelSlicesQuoted !batchSz opts qb hm mProj slices st0 stepStage acc0 stepSink mergeSink doneSink = do
  mvars <- mapM (\(wid, sl) -> do
    mv <- newEmptyMVar
    _ <- forkOn wid $ do
      res <- case mProj of
               Just plan | fitsInt32 sl -> do
                 eQ <- runProjectedQuotedChunk batchSz opts qb plan sl st0 stepStage acc0 stepSink
                 case eQ of
                   Left err               -> pure (Left err)
                   Right (Just (_, a, _)) -> pure (Right a)
                   Right Nothing          -> runSliceStreaming batchSz opts hm sl st0 stepStage acc0 stepSink
               _ -> runSliceStreaming batchSz opts hm sl st0 stepStage acc0 stepSink
      case res of
        Left err -> putMVar mv (Left err)
        Right a  -> do
          !a' <- evaluate a
          putMVar mv (Right a')
    pure mv) (zip [0..] slices)
  results <- mapM takeMVar mvars
  case sequence results of
    Left err   -> pure (Left err)
    Right accs -> do
      !merged <- parallelTreeMerge mergeSink acc0 accs
      pure (Right (doneSink merged))

-- Extract the @k@ non-skipped (non-blank, non-comment) complete lines
-- immediately preceding byte offset @endOff@ in an unquoted CSV body (used to
-- warm up ParallelLookbehind scans).
takeLastKLines :: COpts.CsvOptions -> Int -> BS.ByteString -> Int -> BS.ByteString
takeLastKLines opts k body endOff
  | k <= 0 || endOff <= 0 = BS.empty
  | otherwise =
      -- endOff is right after a '\n' (at endOff - 1); walk backward line by line.
      let !startPos = go k (endOff - 1)
      in BS.take (endOff - startPos) (BS.drop startPos body)
  where
    !skipBlk  = COpts.csvSkipBlankLines opts
    !mComment = COpts.csvCommentChar opts
    findPrevNl !p
      | p < 0                   = -1
      | BS.index body p == 0x0A = p
      | otherwise               = findPrevNl (p - 1)
    isSkippedLine !s !e =
      let !e' = if e > s && BS.index body (e - 1) == 0x0D then e - 1 else e
      in (skipBlk && e' == s)
         || case mComment of
              Just cc -> e' > s && BS.index body s == cc
              Nothing -> False
    go !remL !lineEnd
      | remL <= 0 || lineEnd <= 0 = lineEnd
      | otherwise =
          let !prevNl    = findPrevNl (lineEnd - 1)
              !lineStart = prevNl + 1
              !rem'      = if isSkippedLine lineStart lineEnd then remL else remL - 1
          in if rem' <= 0 || lineStart == 0
               then lineStart
               else go rem' prevNl

runSliceStreamingStageOnly
  :: Int -> COpts.CsvOptions -> COD.HeaderMap -> BS.ByteString
  -> st -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> IO (Either QueryError st)
runSliceStreamingStageOnly batchSz opts hm slice st0 stepStage
  | BS.null slice = pure (Right st0)
  | otherwise = do
      ws <- CScan.newScanWorkspace (BS.length slice)
      let !pb = CBuf.fromByteStringRaw False slice
      eIdx <- CScan.indexCsvBufferWith CScan.defaultBackend (CScan.scanConfigFromOptions True opts) ws pb
      case eIdx of
        Left e -> pure (Left (CsvSourceError (CsvE.ScanFailure e)))
        Right idx ->
          case collectDataRows opts (COD.headerCount hm) pb idx 0 of
            Left err      -> pure (Left err)
            Right rowIdxs ->
              let !batches = sliceBatches batchSz opts pb idx hm rowIdxs
                  noop _ _ = Right ()
              in pure $ case feedChunkBatches stepStage noop st0 () batches of
                   Left err          -> Left err
                   Right (st', _, _) -> Right st'

sliceFromBounds :: BS.ByteString -> [Int] -> [BS.ByteString]
sliceFromBounds bs = go
  where
    go (a:b:rest)
      | b > a     = BS.take (b - a) (BS.drop a bs) : go (b:rest)
      | otherwise = go (b:rest)
    go _ = []

-- Adjust tentative newline split offsets whenever an incoming quote parity is
-- odd (meaning the split landed on a newline inside a multiline quoted field).
adjustBoundsForQuoteParity :: Word8 -> BS.ByteString -> [Int] -> [Int] -> [Int]
adjustBoundsForQuoteParity qb bs bounds qCounts =
  case bounds of
    (0:rest) -> 0 : go 0 0 rest qCounts
    other    -> other
  where
    !len = BS.length bs
    go _ _ [] _ = []
    go _ _ [endOff] _ = [endOff]
    go !parIn !prevB (b:bsRest) (qc:qRest) =
      let !parAtB = (parIn + qc) .&. 1
      in if b <= prevB
           then go parAtB prevB bsRest qRest
           else
             let !b' = if parAtB == 0
                         then b
                         else advanceToQuoteSafeNewline qb bs b len
             in b' : go parAtB b' bsRest qRest
    go _ _ bsRest _ = bsRest

-- Starting at offset @pos@ with inQuote == True, advance to the byte right
-- after the first @'\n'@ where inQuote == False (or @len@).
advanceToQuoteSafeNewline :: Word8 -> BS.ByteString -> Int -> Int -> Int
advanceToQuoteSafeNewline qb bs startPos len = go True startPos
  where
    go !inQ !p
      | p >= len  = len
      | otherwise =
          let !c = BS.index bs p
          in if c == qb
               then go (not inQ) (p + 1)
               else if c == 0x0A && not inQ
                      then p + 1
                      else go inQ (p + 1)

runSliceStreaming
  :: Int
  -> COpts.CsvOptions
  -> COD.HeaderMap
  -> BS.ByteString
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> IO (Either QueryError acc)
runSliceStreaming batchSz opts hm slice st0 stepStage acc0 stepSink
  | BS.null slice = pure (Right acc0)
  | otherwise = do
      let !subSize = 512 * 1024
          !hasQuoteOpt = COpts.csvQuote opts /= Nothing
      ws <- CScan.newScanWorkspace (if hasQuoteOpt then BS.length slice else min subSize (BS.length slice))
      let go !remBs !st !acc
            | BS.null remBs = pure (Right acc)
            | otherwise =
                let (!chunk, !rest) =
                      if hasQuoteOpt || BS.length remBs <= subSize
                        then (remBs, BS.empty)
                        else case BS.elemIndex 0x0A (BS.drop subSize remBs) of
                          Nothing  -> (remBs, BS.empty)
                          Just off ->
                            let !cut = subSize + off + 1
                            in (BS.take cut remBs, BS.drop cut remBs)
                    !pb = CBuf.fromByteStringRaw False chunk
                in do
                  eIdx <- CScan.indexCsvBufferWith CScan.defaultBackend (CScan.scanConfigFromOptions True opts) ws pb
                  case eIdx of
                    Left e -> pure (Left (CsvSourceError (CsvE.ScanFailure e)))
                    Right idx ->
                      case collectDataRows opts (COD.headerCount hm) pb idx 0 of
                        Left err      -> pure (Left err)
                        Right rowIdxs ->
                          let !batches = sliceBatches batchSz opts pb idx hm rowIdxs
                          in case feedChunkBatches stepStage stepSink st acc batches of
                               Left err                      -> pure (Left err)
                               Right (!st', !acc', Continue) -> go rest st' acc'
                               Right (_, !acc', Stop)        -> pure (Right acc')
      go slice st0 acc0

runStage2ParallelCsv
  :: Int
  -> COpts.CsvOptions
  -> BS.ByteString
  -> Int
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> (acc -> acc -> acc)
  -> (acc -> r)
  -> IO (Either QueryError r)
runStage2ParallelCsv batchSz opts bs caps st0 stepStage acc0 stepSink mergeSink doneSink =
  case csvToBatches opts batchSz bs of
    Left err -> pure (Left err)
    Right batches -> do
      let !groups = splitListInto caps batches
      mvars <- mapM (\(wid, grp) -> do
        mv <- newEmptyMVar
        _ <- forkOn wid $ do
          let !res = case feedChunkBatches stepStage stepSink st0 acc0 grp of
                       Left e          -> Left e
                       Right (_, a, _) -> Right a
          _ <- evaluate res
          putMVar mv res
        pure mv) (zip [0..] groups)
      results <- mapM takeMVar mvars
      pure $ do
        accs <- sequence results
        Right (doneSink (foldl mergeSink acc0 accs))

splitListInto :: Int -> [a] -> [[a]]
splitListInto k xs
  | k <= 1    = [xs]
  | otherwise =
      let !n = length xs
          !sz = max 1 ((n + k - 1) `div` k)
          chunk [] = []
          chunk ys = let (a, b) = splitAt sz ys in a : chunk b
      in chunk xs
