{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}

-- | CSV execution backend for @talos-query@:
--
-- * 'runCsv' / 'runCsvWithOptions': in-memory 4,096-row vectorized bitmask
--   execution. Automatically uses the zero-copy projected 128-bit SIMD scanner
--   ("Talos.Query.FastCsv") on quote-free CSVs (zero memcpy, L1\/L2-resident
--   projected column offsets, skipping unreferenced columns via @POPCNT@!).
-- * 'runCsvFile' / 'runCsvFileWithOptions': bounded-memory streaming over
--   arbitrarily large CSV files (1 MiB IO chunks, reusing one Stage 1 workspace).
-- * 'runCsvParallel' / 'runCsvParallelWithOptions': **multi-core parallel**
--   vectorized CSV execution across all GHC capabilities (@+RTS -N@), splitting
--   on quote-safe row boundaries and merging associative 'Sink' accumulators!
module Talos.Query.Exec.Csv
  ( runCsv
  , runCsvWithOptions
  , runCsvFile
  , runCsvFileWithOptions
  , runCsvFileM
  , runCsvFileWithOptionsM
  , runCsvParallel
  , runCsvPar
  , runCsvParallelWithOptions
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
import System.IO (IOMode(..), hClose, openBinaryFile, withBinaryFile)
import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(..), attachBatchMemo, csvToBatches
  , defaultBatchSize, mkBatchFrame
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

canUseFastProj :: COpts.CsvOptions -> Bool
canUseFastProj opts =
  not (COpts.csvTrimWhitespace opts)
  && COpts.csvCommentChar opts == Nothing
  && (COpts.csvNullValues opts == [BS.empty] || null (COpts.csvNullValues opts))

runProjectedChunk
  :: COpts.CsvOptions
  -> ProjPlan
  -> BS.ByteString
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, Bool))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> IO (Either QueryError acc)
runProjectedChunk opts (ProjPlan cMap c2s nextN k) body st0 stepStage acc0 stepSink = do
  eRes <- scanProjectedSlice opts cMap c2s nextN k defaultBatchSize body st0 acc0 $ \st acc pc -> do
    let !bf = mkBatchFrame (pcRows pc) (CsvProjSource pc)
    (st', bf', cont) <- stepStage st bf
    !acc' <- if maskNone (bfActive bf')
               then Right acc
               else stepSink acc (attachBatchMemo bf')
    Right (st', acc', cont)
  pure (snd <$> eRes)

--------------------------------------------------------------------------------
-- Single-Core In-Memory Execution ('runCsv')
--------------------------------------------------------------------------------

-- | Execute a 'Query' over an in-memory CSV 'BS.ByteString' in 4,096-row
-- vectorized bitmask batches.
runCsv :: Query s r -> BS.ByteString -> Either QueryError r
runCsv = runCsvWithOptions COpts.defaultCsvOptions

-- | Execute a 'Query' over an in-memory CSV 'BS.ByteString' with explicit 'COpts.CsvOptions'.
--
-- For quote-free CSVs with statically known projected columns, automatically
-- runs the zero-copy projected 128-bit SIMD scanner ("Talos.Query.FastCsv")
-- with ZERO full-file copy and ZERO 30-column index allocation!
runCsvWithOptions :: COpts.CsvOptions -> Query s r -> BS.ByteString -> Either QueryError r
runCsvWithOptions opts q@(Query (Stage _ _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) bs
  | canUseFastProj opts
  , Just reqCols <- queryNeededCols q
  , BS.length bs >= 4096 =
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
                        in case unsafeDupablePerformIO (runProjectedChunk optsNoQ plan body st0 stepStage acc0 stepSink) of
                             Left err -> Left err
                             Right a  -> Right (doneSink a)
  | otherwise = fallback
  where
    fallback = do
      batches <- csvToBatches opts defaultBatchSize bs
      runBatches q batches

--------------------------------------------------------------------------------
-- Bounded-Memory File Streaming ('runCsvFile', 'runCsvFileM')
--------------------------------------------------------------------------------

runCsvFile :: Query s r -> FilePath -> IO (Either QueryError r)
runCsvFile = runCsvFileWithOptions COpts.defaultCsvOptions

runCsvFileWithOptions :: COpts.CsvOptions -> Query s r -> FilePath -> IO (Either QueryError r)
runCsvFileWithOptions opts (Query (Stage _ _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) path =
  withBinaryFile path ReadMode $ \h -> do
    ws <- CScan.newScanWorkspace (1024 * 1024)
    go h ws True BS.empty Nothing st0 acc0
  where
    chunkBytes = 1024 * 1024
    go h ws isFirst carry mHdr !st !acc = do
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
          eIdx <- CScan.indexCsvBufferWith CScan.defaultBackend (CScan.scanConfigFromOptions isEof opts) ws pb
          case eIdx of
            Left err -> pure (Left (CsvSourceError (CsvE.ScanFailure err)))
            Right idx ->
              let !nRows = CScan.ciRowCount idx
              in if nRows == 0 && not isEof
                   then go h ws False (CBuf.sliceToByteString pb 0 (CBuf.pbLen pb)) mHdr st acc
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
                                !batches = sliceBatches opts pb idx hm rowIdxs
                            in case feedChunkBatches stepStage stepSink st acc batches of
                                 Left err -> pure (Left err)
                                 Right (st', acc', cont)
                                   | not cont || isEof -> pure (Right (doneSink acc'))
                                   | otherwise         -> go h ws False nextCarry (Just hm) st' acc'

lastRowEndOffset :: CScan.CsvIndex -> Int
lastRowEndOffset (CScan.CsvIndex dOffs _ rowEnds (I# nRows#) _) =
  let !lastD# = word2Int# (word32ToWord# (indexWord32Array# rowEnds (nRows# -# 1#)))
  in I# (word2Int# (word32ToWord# (indexWord32Array# dOffs lastD#)))

sliceBatches :: COpts.CsvOptions -> CBuf.PaddedBuffer -> CScan.CsvIndex -> COD.HeaderMap -> VP.Vector Int -> [BatchFrame]
sliceBatches opts pb idx hm allRows = go 0
  where
    !total = VP.length allRows
    go !off
      | off >= total = []
      | otherwise    =
          let !len = min defaultBatchSize (total - off)
              !sl  = VP.slice off len allRows
              !src = CsvBatchSource opts pb idx hm sl
          in mkBatchFrame len src : go (off + len)

feedChunkBatches
  :: (st -> BatchFrame -> Either QueryError (st, BatchFrame, Bool))
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> st
  -> acc
  -> [BatchFrame]
  -> Either QueryError (st, acc, Bool)
feedChunkBatches stepStage stepSink = go
  where
    go !st !acc [] = Right (st, acc, True)
    go !st !acc (bf:rest) = do
      (st', bf', cont) <- stepStage st bf
      !acc' <- if maskNone (bfActive bf')
                 then Right acc
                 else stepSink acc (attachBatchMemo bf')
      if cont then go st' acc' rest else Right (st', acc', False)

runCsvFileM :: MonadIO m => QueryM m s r -> FilePath -> m (Either QueryError r)
runCsvFileM = runCsvFileWithOptionsM COpts.defaultCsvOptions

runCsvFileWithOptionsM
  :: MonadIO m => COpts.CsvOptions -> QueryM m s r -> FilePath -> m (Either QueryError r)
runCsvFileWithOptionsM opts (QueryM (StageM st0 stepStage) (SinkM acc0 stepSink doneSink)) path = do
  h <- liftIO (openBinaryFile path ReadMode)
  ws <- liftIO (CScan.newScanWorkspace (1024 * 1024))
  res <- go h ws True BS.empty Nothing st0 acc0
  liftIO (hClose h)
  pure res
  where
    chunkBytes = 1024 * 1024
    go h ws isFirst carry mHdr !st !acc = do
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
                   then go h ws False (CBuf.sliceToByteString pb 0 (CBuf.pbLen pb)) mHdr st acc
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
                                !batches = sliceBatches opts pb idx hm rowIdxs
                            eStep <- feedChunkBatchesM stepStage stepSink st acc batches
                            case eStep of
                              Left err -> pure (Left err)
                              Right (st', acc', cont)
                                | not cont || isEof -> Right <$> doneSink acc'
                                | otherwise         -> go h ws False nextCarry (Just hm) st' acc'

feedChunkBatchesM
  :: Monad m
  => (st -> BatchFrame -> m (Either QueryError (st, BatchFrame, Bool)))
  -> (acc -> BatchFrame -> m (Either QueryError acc))
  -> st
  -> acc
  -> [BatchFrame]
  -> m (Either QueryError (st, acc, Bool))
feedChunkBatchesM stepStage stepSink = go
  where
    go !st !acc [] = pure (Right (st, acc, True))
    go !st !acc (bf:rest) = do
      rSt <- stepStage st bf
      case rSt of
        Left err -> pure (Left err)
        Right (st', bf', cont) -> do
          rAcc <- if maskNone (bfActive bf')
                    then pure (Right acc)
                    else stepSink acc bf'
          case rAcc of
            Left err   -> pure (Left err)
            Right acc' -> if cont then go st' acc' rest else pure (Right (st', acc', False))

--------------------------------------------------------------------------------
-- Multi-core parallel CSV execution (zero-copy projected SIMD across all cores!)
--------------------------------------------------------------------------------

-- | Concise alias for 'runCsvParallel'.
runCsvPar :: Query s r -> BS.ByteString -> IO (Either QueryError r)
runCsvPar = runCsvParallel

-- | Execute a 'Query' in **parallel across all GHC capabilities** (@+RTS -N@).
runCsvParallel :: Query s r -> BS.ByteString -> IO (Either QueryError r)
runCsvParallel = runCsvParallelWithOptions COpts.defaultCsvOptions

runCsvParallelWithOptions :: COpts.CsvOptions -> Query s r -> BS.ByteString -> IO (Either QueryError r)
runCsvParallelWithOptions opts q@(Query (Stage isStateless _ st0 stepStage) (Sink acc0 stepSink mergeSink doneSink _ _)) bs = do
  caps <- getNumCapabilities
  let !nWorkers = min caps (max 1 (BS.length bs `div` (512 * 1024)))
  if not isStateless || nWorkers <= 1
    then pure (runCsvWithOptions opts q bs)
    else do
      let !bsClean = if COpts.csvStripUtf8Bom opts then CBuf.stripBomBS bs else bs
      case BS.elemIndex 0x0A bsClean of
        Nothing -> pure (runCsvWithOptions opts q bs)
        Just hdrEnd ->
          let !hdrLine = BS.take (hdrEnd + 1) bsClean
              !body    = BS.drop (hdrEnd + 1) bsClean
          in runFullParallelCsv opts q bsClean hdrLine body nWorkers st0 stepStage acc0 stepSink mergeSink doneSink

runFullParallelCsv
  :: COpts.CsvOptions
  -> Query s r
  -> BS.ByteString
  -> BS.ByteString
  -> BS.ByteString
  -> Int
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, Bool))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> (acc -> acc -> acc)
  -> (acc -> r)
  -> IO (Either QueryError r)
runFullParallelCsv opts q bsClean hdrLine body nWorkers st0 stepStage acc0 stepSink mergeSink doneSink = do
  let !hdrPB = CBuf.fromByteStringRaw False hdrLine
  case CScan.indexCsvBuffer CScan.defaultBackend (CScan.scanConfigFromOptions True opts) hdrPB of
    Left e -> pure (Left (CsvSourceError (CsvE.ScanFailure e)))
    Right hdrIdx -> case COD.parseHeaderRow opts hdrPB hdrIdx 0 of
      Left e -> pure (Left (CsvSourceError e))
      Right hm -> do
        let !slices = splitByteStringOnNewlines nWorkers body
            !checkQuotes = COpts.csvQuote opts /= Nothing
            !mProj = if canUseFastProj opts
                       then buildProjPlan hm <$> queryNeededCols q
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
                         Just plan -> runProjectedChunk optsNoQ plan sl st0 stepStage acc0 stepSink
                         Nothing   -> runSliceStreaming optsNoQ hm sl st0 stepStage acc0 stepSink
                case res of
                  Left err -> putMVar mv (Just (Left err))
                  Right a  -> do
                    !a' <- evaluate a
                    putMVar mv (Just (Right a'))
          pure mv) (zip [0..] slices)
        results <- mapM takeMVar mvars
        if any (== Nothing) (map (fmap (const ())) results)
          then runStage2ParallelCsv opts bsClean nWorkers st0 stepStage acc0 stepSink mergeSink doneSink
          else pure $ do
            let eAccs = [e | Just e <- results]
            accs <- sequence eAccs
            let !merged = foldl mergeSink acc0 accs
            Right (doneSink merged)

runSliceStreaming
  :: COpts.CsvOptions
  -> COD.HeaderMap
  -> BS.ByteString
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, Bool))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> IO (Either QueryError acc)
runSliceStreaming opts hm slice st0 stepStage acc0 stepSink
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
                          !batches = sliceBatches opts pb idx hm rowIdxs
                      in case feedChunkBatches stepStage stepSink st acc batches of
                           Left err              -> pure (Left err)
                           Right (!st', !acc', !cont)
                             | cont      -> go rest st' acc'
                             | otherwise -> pure (Right acc')
      go slice st0 acc0

runStage2ParallelCsv
  :: COpts.CsvOptions
  -> BS.ByteString
  -> Int
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, Bool))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> (acc -> acc -> acc)
  -> (acc -> r)
  -> IO (Either QueryError r)
runStage2ParallelCsv opts bs caps st0 stepStage acc0 stepSink mergeSink doneSink =
  case csvToBatches opts defaultBatchSize bs of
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
