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
import GHC.Exts (Int(..), indexWord32Array#, word2Int#, word32ToWord#, (-#))
import GHC.IO (unsafeDupablePerformIO)
import System.IO (Handle, IOMode(..), hClose, openBinaryFile, withBinaryFile)
import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(..), attachBatchMemo, csvToBatches
  , mkBatchFrame
  )
import Talos.Query.Config
  ( ColProjection(..), Parallelism(..), RunConfig(..), StageMeta(..)
  , StepFlow(..), defaultRunConfig
  )
import Talos.Query.Error (QueryError(..))
import Talos.Query.FastCsv (ProjChunk(..), scanProjectedSlice)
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
          !hasQ = case COpts.csvQuote opts of
                    Nothing -> False
                    Just qb -> BS.elem qb bsClean
      in if hasQ
           then fallback
           else case BS.elemIndex 0x0A bsClean of
             Nothing -> fallback
             Just hdrEnd ->
               let !optsNoQ = opts { COpts.csvQuote = Nothing }
                   !hdrLine = BS.take (hdrEnd + 1) bsClean
                   !body    = BS.drop (hdrEnd + 1) bsClean
                   !hdrPB   = CBuf.fromByteStringRaw False hdrLine
               in case CScan.indexCsvBuffer CScan.defaultBackend (CScan.scanConfigFromOptions True optsNoQ) hdrPB of
                    Left e -> Left (CsvSourceError (CsvE.ScanFailure e))
                    Right hdrIdx -> case COD.parseHeaderRow optsNoQ hdrPB hdrIdx 0 of
                      Left e   -> Left (CsvSourceError e)
                      Right hm ->
                        let !plan = buildProjPlan hm reqCols
                        in case unsafeDupablePerformIO (runProjectedChunk (rcBatchSize cfg) optsNoQ plan body st0 stepStage acc0 stepSink) of
                             Left err        -> Left err
                             Right (_, a, _) -> Right (doneSink a)
  | otherwise = fallback
  where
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
  if smParallel meta == SequentialOnly || nWorkers <= 1
    then pure (runCsvWithConfig cfg opts q bs)
    else do
      let !bsClean = if COpts.csvStripUtf8Bom opts then CBuf.stripBomBS bs else bs
      case BS.elemIndex 0x0A bsClean of
        Nothing -> pure (runCsvWithConfig cfg opts q bs)
        Just hdrEnd ->
          let !hdrLine   = BS.take (hdrEnd + 1) bsClean
              !body      = BS.drop (hdrEnd + 1) bsClean
              !batchSz   = max 64 (rcBatchSize cfg)
              !allowFast = canUseFastProj cfg opts
          in runFullParallelCsv batchSz allowFast opts q bsClean hdrLine body nWorkers st0 stepStage acc0 stepSink mergeSink doneSink

runFullParallelCsv
  :: Int
  -> Bool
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
runFullParallelCsv !batchSz !allowFast opts q bsClean hdrLine body nWorkers st0 stepStage acc0 stepSink mergeSink doneSink = do
  let !hdrPB = CBuf.fromByteStringRaw False hdrLine
  case CScan.indexCsvBuffer CScan.defaultBackend (CScan.scanConfigFromOptions True opts) hdrPB of
    Left e -> pure (Left (CsvSourceError (CsvE.ScanFailure e)))
    Right hdrIdx -> case COD.parseHeaderRow opts hdrPB hdrIdx 0 of
      Left e -> pure (Left (CsvSourceError e))
      Right hm -> do
        let !slices = splitByteStringOnNewlines nWorkers body
            !checkQuotes = COpts.csvQuote opts /= Nothing
            !mProj = if allowFast
                       then case queryNeededCols q of
                              NeedCols reqCols -> Just (buildProjPlan hm reqCols)
                              NeedAllCols      -> Nothing
                       else Nothing
        mvars <- mapM (\(wid, sl) -> do
          mv <- newEmptyMVar
          _ <- forkOn wid $ do
            let !hasQ = case COpts.csvQuote opts of
                          Nothing -> False
                          Just qb -> checkQuotes && BS.elem qb sl
            if hasQ
              then putMVar mv Nothing
              else do
                let !optsNoQ = opts { COpts.csvQuote = Nothing }
                res <- case mProj of
                         Just plan -> fmap (\(_, a, _) -> a) <$> runProjectedChunk batchSz optsNoQ plan sl st0 stepStage acc0 stepSink
                         Nothing   -> runSliceStreaming batchSz optsNoQ hm sl st0 stepStage acc0 stepSink
                case res of
                  Left err -> putMVar mv (Just (Left err))
                  Right a  -> do
                    !a' <- evaluate a
                    putMVar mv (Just (Right a'))
          pure mv) (zip [0..] slices)
        results <- mapM takeMVar mvars
        if any (== Nothing) (map (fmap (const ())) results)
          then runStage2ParallelCsv batchSz opts bsClean nWorkers st0 stepStage acc0 stepSink mergeSink doneSink
          else pure $ do
            let eAccs = [e | Just e <- results]
            accs <- sequence eAccs
            let !merged = foldl mergeSink acc0 accs
            Right (doneSink merged)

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
      ws <- CScan.newScanWorkspace (min subSize (BS.length slice))
      let go !remBs !st !acc
            | BS.null remBs = pure (Right acc)
            | otherwise =
                let (!chunk, !rest) =
                      if BS.length remBs <= subSize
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

splitByteStringOnNewlines :: Int -> BS.ByteString -> [BS.ByteString]
splitByteStringOnNewlines k bs
  | k <= 1 || BS.null bs = [bs]
  | otherwise = go k bs
  where
    go 1 remBs = [remBs]
    go !n remBs
      | BS.null remBs = []
      | otherwise =
          let !target = BS.length remBs `div` n
              !after  = BS.drop target remBs
          in case BS.elemIndex 0x0A after of
               Nothing  -> [remBs]
               Just off ->
                 let !cut = target + off + 1
                 in BS.take cut remBs : go (n - 1) (BS.drop cut remBs)

splitListInto :: Int -> [a] -> [[a]]
splitListInto k xs
  | k <= 1    = [xs]
  | otherwise =
      let !n = length xs
          !sz = max 1 ((n + k - 1) `div` k)
          chunk [] = []
          chunk ys = let (a, b) = splitAt sz ys in a : chunk b
      in chunk xs
