{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}

-- | CSV execution backend for @talos-query@:
--
-- * 'runCsv' \/ 'runCsvWithConfig': in-memory vectorized bitmask execution.
--   Uses the zero-copy projected 128-bit SIMD scanner ("Talos.Query.FastCsv")
--   on quote-free CSVs when the query's required columns are statically known.
-- * 'runCsvFile' \/ 'runCsvFileWithConfig': bounded-memory streaming over
--   arbitrarily large CSV files, using the projected SIMD scanner on quote-free
--   chunks and handing off to full RFC 4180 scanning if quotes appear.
-- * 'runCsvParallel' \/ 'runCsvParallelWithConfig': multi-core parallel
--   vectorized CSV execution across GHC capabilities (@+RTS -N@).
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
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.Bits ((.&.))
import qualified Data.ByteString as BS
import qualified Data.HashMap.Strict as HM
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
  ( BatchFrame(..), BatchSource(..), attachBatchMemo, csvToBatches
  , mkBatchFrame
  )
import Talos.Query.Config
  ( ColProjection(..), RunConfig(..), StageMeta(..), StepFlow(..)
  , defaultRunConfig, parallelismLookbehind
  )
import Talos.Query.Error (QueryError(..))
import Talos.Query.FastCsv
  ( ProjChunk(..), countQuotesSimd, scanProjectedQuotedSlice, scanProjectedSlice )
import Talos.Query.Mask (maskNone)
import Talos.Query.Pipeline
  ( Query(..), QueryM(..), Sink(..), SinkM(..), Stage(..), StageM(..)
  , queryNeededCols, runBatches
  )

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
  && (COpts.csvNullValues opts == [BS.empty] || null (COpts.csvNullValues opts))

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
    !acc' <- if maskNone (bfActive bf')
               then Right acc
               else stepSink acc (attachBatchMemo bf')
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
    !acc' <- if maskNone (bfActive bf')
               then Right acc
               else stepSink acc (attachBatchMemo bf')
    Right (st', acc', flow)

--------------------------------------------------------------------------------
-- Single-Core In-Memory Execution ('runCsv')
--------------------------------------------------------------------------------

-- | Execute a 'Query' over an in-memory CSV 'BS.ByteString' using 'defaultRunConfig'.
{-# INLINE runCsv #-}
runCsv :: Query s r -> BS.ByteString -> Either QueryError r
runCsv = runCsvWithConfig defaultRunConfig COpts.defaultCsvOptions

-- | Execute a 'Query' over an in-memory CSV 'BS.ByteString' with explicit 'COpts.CsvOptions'.
{-# INLINE runCsvWithOptions #-}
runCsvWithOptions :: COpts.CsvOptions -> Query s r -> BS.ByteString -> Either QueryError r
runCsvWithOptions = runCsvWithConfig defaultRunConfig

-- | Execute a 'Query' over an in-memory CSV 'BS.ByteString' with explicit 'RunConfig'
-- and 'COpts.CsvOptions'. Marked @INLINE@ so 'defaultRunConfig' constant-folds away.
{-# INLINE runCsvWithConfig #-}
runCsvWithConfig :: RunConfig -> COpts.CsvOptions -> Query s r -> BS.ByteString -> Either QueryError r
runCsvWithConfig cfg opts q@(Query (Stage _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) bs
  | canUseFastProj cfg opts
  , NeedCols reqCols <- queryNeededCols q
  , BS.length bs >= rcMinFastPathBytes cfg =
      let !bsClean = if COpts.csvStripUtf8Bom opts then CBuf.stripBomBS bs else bs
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
                                      else case unsafeDupablePerformIO (runProjectedQuotedChunk (rcBatchSize cfg) opts qb plan body st0 stepStage acc0 stepSink) of
                                             Left err              -> Left err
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

{-# INLINE runCsvFile #-}
runCsvFile :: Query s r -> FilePath -> IO (Either QueryError r)
runCsvFile = runCsvFileWithConfig defaultRunConfig COpts.defaultCsvOptions

{-# INLINE runCsvFileWithOptions #-}
runCsvFileWithOptions :: COpts.CsvOptions -> Query s r -> FilePath -> IO (Either QueryError r)
runCsvFileWithOptions = runCsvFileWithConfig defaultRunConfig

-- | Stream a 'Query' over a CSV file in bounded memory with explicit 'RunConfig'.
-- Quote-free chunks run through the projected SIMD scanner; if any chunk
-- contains quotes, execution hands off to the full RFC 4180 scanner.
runCsvFileWithConfig :: RunConfig -> COpts.CsvOptions -> Query s r -> FilePath -> IO (Either QueryError r)
runCsvFileWithConfig cfg opts q@(Query (Stage _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) path =
  withBinaryFile path ReadMode $ \h -> do
    let !chunkBytes = max 65536 (rcFileChunkBytes cfg)
        !batchSz    = max 64 (rcBatchSize cfg)
        !proj       = if canUseFastProj cfg opts then queryNeededCols q else NeedAllCols
    case proj of
      NeedCols reqCols -> streamFileFast h chunkBytes batchSz opts reqCols st0 stepStage acc0 stepSink doneSink
      NeedAllCols -> do
        ws <- CScan.newScanWorkspace chunkBytes
        streamFileFull h ws chunkBytes batchSz opts True BS.empty Nothing st0 stepStage acc0 stepSink doneSink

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
  go True BS.empty Nothing st0 acc0
  where
    !optsNoQ = opts { COpts.csvQuote = Nothing }
    hasQuote bs = case COpts.csvQuote opts of
      Nothing -> False
      Just qb -> BS.elem qb bs

    go isFirst carry mState !st !acc = do
      raw <- BS.hGetSome h chunkBytes
      let !chunk0 = if isFirst && COpts.csvStripUtf8Bom opts then CBuf.stripBomBS raw else raw
          !isEof  = BS.null raw
          !buf    = if BS.null carry then chunk0 else carry <> chunk0
      if BS.null buf
        then case mState of
          Nothing -> pure (Left (CsvSourceError CsvE.MissingHeader))
          Just _  -> pure (Right (doneSink acc))
        else if hasQuote buf
          then do
            -- Seamless handoff to full RFC 4180 scanner when a quote is encountered!
            ws <- CScan.newScanWorkspace chunkBytes
            let !mHdr = fst <$> mState
            streamFileFullFromBuf h ws chunkBytes batchSz opts buf isEof mHdr st stepStage acc stepSink doneSink
          else case mState of
            Nothing -> case BS.elemIndex 0x0A buf of
              Nothing
                | not isEof -> go False buf Nothing st acc
                | otherwise -> do
                    ws <- CScan.newScanWorkspace chunkBytes
                    streamFileFullFromBuf h ws chunkBytes batchSz opts buf True Nothing st stepStage acc stepSink doneSink
              Just hdrEnd ->
                let !hdrLine = BS.take (hdrEnd + 1) buf
                    !restBuf = BS.drop (hdrEnd + 1) buf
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
            else go False BS.empty (Just (hm, plan)) st acc
      | otherwise =
          let (!toScan, !nextCarry) =
                if isEof
                  then (buf, BS.empty)
                  else case BS.elemIndexEnd 0x0A buf of
                    Nothing  -> (BS.empty, buf)
                    Just idx -> (BS.take (idx + 1) buf, BS.drop (idx + 1) buf)
          in if BS.null toScan
               then go False nextCarry (Just (hm, plan)) st acc
               else do
                 eRes <- scanProjectedSlice optsNoQ (planMap plan) (planC2S plan) (planNext plan) (planK plan)
                           batchSz toScan st acc $ \s a pc -> do
                             let !bf = mkBatchFrame (pcRows pc) (CsvProjSource pc)
                             (s', bf', flow) <- stepStage s bf
                             !a' <- if maskNone (bfActive bf')
                                      then Right a
                                      else stepSink a (attachBatchMemo bf')
                             Right (s', a', flow)
                 case eRes of
                   Left err       -> pure (Left err)
                   Right (st', acc', flow)
                     | flow == Stop || isEof -> pure (Right (doneSink acc'))
                     | otherwise             -> go False nextCarry (Just (hm, plan)) st' acc'

    planMap  (ProjPlan m _ _ _) = m
    planC2S  (ProjPlan _ c _ _) = c
    planNext (ProjPlan _ _ n _) = n
    planK    (ProjPlan _ _ _ k) = k

streamFileFull
  :: Handle -> CScan.ScanWorkspace -> Int -> Int -> COpts.CsvOptions
  -> Bool -> BS.ByteString -> Maybe COD.HeaderMap
  -> st -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc -> (acc -> BatchFrame -> Either QueryError acc) -> (acc -> r)
  -> IO (Either QueryError r)
streamFileFull h ws chunkBytes batchSz opts isFirst carry mHdr !st stepStage !acc stepSink doneSink = do
  raw <- BS.hGetSome h chunkBytes
  let !chunk0 = if isFirst && COpts.csvStripUtf8Bom opts then CBuf.stripBomBS raw else raw
      !isEof  = BS.null raw
  if isEof && BS.null carry
    then case mHdr of
      Nothing -> pure (Left (CsvSourceError CsvE.MissingHeader))
      Just _  -> pure (Right (doneSink acc))
    else do
      pb <- if BS.null carry
              then pure (CBuf.fromByteStringRaw False chunk0)
              else CBuf.fromByteStringPair carry chunk0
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
           then streamFileFull h ws chunkBytes batchSz opts False (CBuf.sliceToByteString pb 0 (CBuf.pbLen pb)) mHdr st stepStage acc stepSink doneSink
           else
             let (!eHdr, !startRow) = case mHdr of
                   Just hm -> (Right hm, 0)
                   Nothing -> case COD.findFirstDataRow opts pb idx 0 of
                     Nothing -> (Left (CsvSourceError CsvE.MissingHeader), 0)
                     Just hr -> case COD.parseHeaderRow opts pb idx hr of
                       Left e   -> (Left (CsvSourceError e), 0)
                       Right hm -> (Right hm, hr + 1)
             in case eHdr of
                  Left err -> pure (Left err)
                  Right hm ->
                    let !nextCarry =
                          if isEof || nRows == 0
                            then BS.empty
                            else
                              let !lastRowEnd = lastRowEndOffset idx
                              in CBuf.sliceToByteString pb (lastRowEnd + 1) (CBuf.pbLen pb)
                        !rowIdxs = VP.generate (max 0 (nRows - startRow)) (+ startRow)
                        !batches = sliceBatches batchSz opts pb idx hm rowIdxs
                    in case feedChunkBatches stepStage stepSink st acc batches of
                         Left err -> pure (Left err)
                         Right (st', acc', flow)
                           | flow == Stop || isEof -> pure (Right (doneSink acc'))
                           | otherwise             -> streamFileFull h ws chunkBytes batchSz opts False nextCarry (Just hm) st' stepStage acc' stepSink doneSink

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
      !acc' <- if maskNone (bfActive bf')
                 then Right acc
                 else stepSink acc (attachBatchMemo bf')
      case flow of
        Continue -> go st' acc' rest
        Stop     -> Right (st', acc', Stop)

runCsvFileM :: MonadIO m => QueryM m s r -> FilePath -> m (Either QueryError r)
runCsvFileM = runCsvFileWithConfigM defaultRunConfig COpts.defaultCsvOptions

runCsvFileWithOptionsM
  :: MonadIO m => COpts.CsvOptions -> QueryM m s r -> FilePath -> m (Either QueryError r)
runCsvFileWithOptionsM = runCsvFileWithConfigM defaultRunConfig

runCsvFileWithConfigM
  :: MonadIO m => RunConfig -> COpts.CsvOptions -> QueryM m s r -> FilePath -> m (Either QueryError r)
runCsvFileWithConfigM cfg opts (QueryM (StageM st0 stepStage) (SinkM acc0 stepSink doneSink)) path = do
  let !chunkBytes = max 65536 (rcFileChunkBytes cfg)
      !batchSz    = max 64 (rcBatchSize cfg)
  h <- liftIO (openBinaryFile path ReadMode)
  ws <- liftIO (CScan.newScanWorkspace chunkBytes)
  res <- go h ws chunkBytes batchSz True BS.empty Nothing st0 acc0
  liftIO (hClose h)
  pure res
  where
    go h ws chunkBytes batchSz isFirst carry mHdr !st !acc = do
      raw <- liftIO (BS.hGetSome h chunkBytes)
      let !chunk0 = if isFirst && COpts.csvStripUtf8Bom opts then CBuf.stripBomBS raw else raw
          !isEof  = BS.null raw
      if isEof && BS.null carry
        then case mHdr of
          Nothing -> pure (Left (CsvSourceError CsvE.MissingHeader))
          Just _  -> Right <$> doneSink acc
        else do
          pb <- liftIO $ if BS.null carry
                  then pure (CBuf.fromByteStringRaw False chunk0)
                  else CBuf.fromByteStringPair carry chunk0
          eIdx <- liftIO (CScan.indexCsvBufferWith CScan.defaultBackend (CScan.scanConfigFromOptions isEof opts) ws pb)
          case eIdx of
            Left err -> pure (Left (CsvSourceError (CsvE.ScanFailure err)))
            Right idx ->
              let !nRows = CScan.ciRowCount idx
              in if nRows == 0 && not isEof
                   then go h ws chunkBytes batchSz False (CBuf.sliceToByteString pb 0 (CBuf.pbLen pb)) mHdr st acc
                   else
                     let (!eHdr, !startRow) = case mHdr of
                           Just hm -> (Right hm, 0)
                           Nothing -> case COD.findFirstDataRow opts pb idx 0 of
                             Nothing -> (Left (CsvSourceError CsvE.MissingHeader), 0)
                             Just hr -> case COD.parseHeaderRow opts pb idx hr of
                               Left e   -> (Left (CsvSourceError e), 0)
                               Right hm -> (Right hm, hr + 1)
                     in case eHdr of
                          Left err -> pure (Left err)
                          Right hm -> do
                            let !nextCarry =
                                  if isEof || nRows == 0
                                    then BS.empty
                                    else
                                      let !lastRowEnd = lastRowEndOffset idx
                                      in CBuf.sliceToByteString pb (lastRowEnd + 1) (CBuf.pbLen pb)
                                !rowIdxs = VP.generate (max 0 (nRows - startRow)) (+ startRow)
                                !batches = sliceBatches batchSz opts pb idx hm rowIdxs
                            eStep <- feedChunkBatchesM stepStage stepSink st acc batches
                            case eStep of
                              Left err -> pure (Left err)
                              Right (st', acc', flow)
                                | flow == Stop || isEof -> Right <$> doneSink acc'
                                | otherwise             -> go h ws chunkBytes batchSz False nextCarry (Just hm) st' acc'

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
-- Multi-core parallel CSV execution (zero-copy projected SIMD across all cores!)
--------------------------------------------------------------------------------

-- | Concise alias for 'runCsvParallel'.
{-# INLINE runCsvPar #-}
runCsvPar :: Query s r -> BS.ByteString -> IO (Either QueryError r)
runCsvPar = runCsvParallel

-- | Execute a 'Query' in **parallel across all GHC capabilities** (@+RTS -N@).
{-# INLINE runCsvParallel #-}
runCsvParallel :: Query s r -> BS.ByteString -> IO (Either QueryError r)
runCsvParallel = runCsvParallelWithConfig defaultRunConfig COpts.defaultCsvOptions

{-# INLINE runCsvParallelWithOptions #-}
runCsvParallelWithOptions :: COpts.CsvOptions -> Query s r -> BS.ByteString -> IO (Either QueryError r)
runCsvParallelWithOptions = runCsvParallelWithConfig defaultRunConfig

-- | Execute a 'Query' in parallel with explicit 'RunConfig' and 'COpts.CsvOptions'.
{-# INLINE runCsvParallelWithConfig #-}
runCsvParallelWithConfig :: RunConfig -> COpts.CsvOptions -> Query s r -> BS.ByteString -> IO (Either QueryError r)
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
          let !bsClean = if COpts.csvStripUtf8Bom opts then CBuf.stripBomBS bs else bs
          case BS.elemIndex 0x0A bsClean of
            Nothing -> pure (runCsvWithConfig cfg opts q bs)
            Just hdrEnd ->
              let !hdrLine   = BS.take (hdrEnd + 1) bsClean
                  !body      = BS.drop (hdrEnd + 1) bsClean
                  !batchSz   = max 64 (rcBatchSize cfg)
                  !allowFast = canUseFastProj cfg opts
              in runFullParallelCsv batchSz allowFast lookbehind opts q bsClean hdrLine body nWorkers st0 stepStage acc0 stepSink mergeSink doneSink

runFullParallelCsv
  :: Int
  -> Bool
  -> Int
  -> COpts.CsvOptions
  -> Query s r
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
runFullParallelCsv !batchSz !allowFast !lookbehind opts q bsClean hdrLine body nWorkers st0 stepStage acc0 stepSink mergeSink doneSink = do
  let !hdrOddQ = case COpts.csvQuote opts of
                   Nothing -> False
                   Just qb -> odd (countQuotesSimd qb hdrLine)
  if hdrOddQ
    then if lookbehind > 0
           then pure (runCsvWithConfig (defaultRunConfig { rcBatchSize = batchSz }) opts q bsClean)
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
                -- On unquoted files (0 quotes), this does ONE single RAM pass!
                -- On quoted files, `BS.elem` finds a quote in nanoseconds and triggers
                -- the exact RFC 4180 quote-parity parallel path!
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
                        pure (runCsvWithConfig (defaultRunConfig { rcBatchSize = batchSz }) opts q bsClean)
                      else do
                        -- Exact RFC 4180 quote-parity parallel pass across all slices!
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
                            runParallelSlicesQuoted batchSz opts qb hm mProj safeSlices st0 stepStage acc0 stepSink mergeSink doneSink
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
      let !warmSlice = takeLastKLines lookbehind body startOff
          !noopSink  = \() _ -> Right ()
      case mProj of
        Just plan -> fmap (\(s, (), _) -> s) <$> runProjectedChunk batchSz opts plan warmSlice st0 stepStage () noopSink
        Nothing   -> runSliceStreamingStageOnly batchSz opts hm warmSlice st0 stepStage
  case eStWarm of
    Left err     -> pure (Left err)
    Right stWarm ->
      case mProj of
        Just plan -> fmap (\(_, a, _) -> a) <$> runProjectedChunk batchSz opts plan sl stWarm stepStage acc0 stepSink
        Nothing   -> runSliceStreaming batchSz opts hm sl stWarm stepStage acc0 stepSink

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
               Just plan -> do
                 eQ <- runProjectedQuotedChunk batchSz opts qb plan sl st0 stepStage acc0 stepSink
                 case eQ of
                   Left err               -> pure (Left err)
                   Right (Just (_, a, _)) -> pure (Right a)
                   Right Nothing          -> runSliceStreaming batchSz opts hm sl st0 stepStage acc0 stepSink
               Nothing -> runSliceStreaming batchSz opts hm sl st0 stepStage acc0 stepSink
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

-- | Parallel binary-tree reduction for associative 'Sink' merges so heavy
-- final merges (such as high-cardinality 'byHash' snapshots & map unions)
-- execute across all cores instead of sequentially on one thread.
parallelTreeMerge :: (acc -> acc -> acc) -> acc -> [acc] -> IO acc
parallelTreeMerge _ acc0 []  = pure acc0
parallelTreeMerge _ _    [x] = pure x
parallelTreeMerge merge acc0 xs
  | length xs <= 2 = pure (foldl1 merge xs)
  | otherwise = do
      let pairs = pairUp xs
      mvars <- mapM (\(wid, p) -> do
        mv <- newEmptyMVar
        _ <- forkOn wid $ case p of
          Left single -> putMVar mv single
          Right (a, b) -> do
            !c <- evaluate (merge a b)
            putMVar mv c
        pure mv) (zip [0..] pairs)
      nextLevel <- mapM takeMVar mvars
      case nextLevel of
        []    -> pure acc0
        (x:_) -> parallelTreeMerge merge x nextLevel
  where
    pairUp []       = []
    pairUp [a]      = [Left a]
    pairUp (a:b:rs) = Right (a, b) : pairUp rs

-- | Extract the @k@ complete lines immediately preceding byte offset @endOff@
-- in an unquoted CSV body (used to warm up 'ParallelLookbehind' scans).
takeLastKLines :: Int -> BS.ByteString -> Int -> BS.ByteString
takeLastKLines k body endOff
  | k <= 0 || endOff <= 0 = BS.empty
  | otherwise =
      -- endOff is right after a '\n' (at endOff - 1); walk backward k more '\n's.
      let !startPos = go k (endOff - 2)
      in BS.take (endOff - startPos) (BS.drop startPos body)
  where
    go !remL !p
      | p < 0     = 0
      | BS.index body p == 0x0A =
          if remL <= 1
            then p + 1
            else go (remL - 1) (p - 1)
      | otherwise = go remL (p - 1)

sliceFromBoundsWithStart :: BS.ByteString -> [Int] -> [(Int, BS.ByteString)]
sliceFromBoundsWithStart bs = go
  where
    go (a:b:rest)
      | b > a     = (a, BS.take (b - a) (BS.drop a bs)) : go (b:rest)
      | otherwise = go (b:rest)
    go _ = []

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
          let !nRows   = CScan.ciRowCount idx
              !rowIdxs = VP.generate nRows id
              !batches = sliceBatches batchSz opts pb idx hm rowIdxs
              noop _ _ = Right ()
          in pure $ case feedChunkBatches stepStage noop st0 () batches of
               Left err        -> Left err
               Right (st', _, _) -> Right st'

splitOffsetsOnNewlines :: Int -> BS.ByteString -> [Int]
splitOffsetsOnNewlines k bs
  | k <= 1 || BS.null bs = [0, BS.length bs]
  | otherwise = 0 : go k 0
  where
    !len = BS.length bs
    go 1 _ = [len]
    go !n !off
      | off >= len = []
      | otherwise  =
          let !remLen = len - off
              !target = off + remLen `div` n
          in if target >= len
               then [len]
               else case BS.elemIndex 0x0A (BS.drop target bs) of
                      Nothing  -> [len]
                      Just rel ->
                        let !cut = target + rel + 1
                        in cut : go (n - 1) cut

sliceFromBounds :: BS.ByteString -> [Int] -> [BS.ByteString]
sliceFromBounds bs = go
  where
    go (a:b:rest)
      | b > a     = BS.take (b - a) (BS.drop a bs) : go (b:rest)
      | otherwise = go (b:rest)
    go _ = []

-- | Adjust tentative newline split offsets whenever an incoming quote parity is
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
                      let !nRows = CScan.ciRowCount idx
                          !rowIdxs = VP.generate nRows id
                          !batches = sliceBatches batchSz opts pb idx hm rowIdxs
                      in case feedChunkBatches stepStage stepSink st acc batches of
                           Left err                -> pure (Left err)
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
