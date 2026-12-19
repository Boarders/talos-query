{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}

-- | CSV execution backend for @talos-query@:
--
-- * 'runCsv' / 'runCsvWithOptions': in-memory 4,096-row vectorized bitmask execution.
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
import qualified Data.Talos.Csv.Error as CsvE
import qualified Data.Talos.Csv.Internal.Buffer as CBuf
import qualified Data.Talos.Csv.Internal.Scan as CScan
import qualified Data.Talos.Csv.OnDemand as COD
import qualified Data.Talos.Csv.Options as COpts
import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(..), csvToBatches, defaultBatchSize, mkBatchFrame )
import Talos.Query.Error (QueryError(..))
import Talos.Query.Mask (maskNone)
import Talos.Query.Pipeline
  ( Query(..), QueryM(..), Sink(..), SinkM(..), Stage(..), StageM(..)
  , runBatches
  )
import qualified Data.Vector.Primitive as VP
import GHC.Exts (Int(..), indexWord32Array#, word2Int#, word32ToWord#, (-#))
import System.IO (IOMode(..), hClose, openBinaryFile, withBinaryFile)

-- | Execute a 'Query' over an in-memory CSV 'BS.ByteString' in 4,096-row
-- vectorized bitmask batches.
runCsv :: Query s r -> BS.ByteString -> Either QueryError r
runCsv = runCsvWithOptions COpts.defaultCsvOptions

-- | Execute a 'Query' over an in-memory CSV 'BS.ByteString' with explicit 'COpts.CsvOptions'.
runCsvWithOptions :: COpts.CsvOptions -> Query s r -> BS.ByteString -> Either QueryError r
runCsvWithOptions opts q bs = do
  batches <- csvToBatches opts defaultBatchSize bs
  runBatches q batches

-- | Stream a 'Query' over a CSV file in **bounded memory** (reading 1 MiB chunks,
-- cutting strictly on unquoted newline boundaries, and processing 4,096-row
-- vectorized batches).
runCsvFile :: Query s r -> FilePath -> IO (Either QueryError r)
runCsvFile = runCsvFileWithOptions COpts.defaultCsvOptions

-- | Bounded-memory file streaming with explicit 'COpts.CsvOptions'.
runCsvFileWithOptions :: COpts.CsvOptions -> Query s r -> FilePath -> IO (Either QueryError r)
runCsvFileWithOptions opts (Query (Stage _ st0 stepStage) (Sink acc0 stepSink _ doneSink _)) path =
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
                 else stepSink acc bf'
      if cont then go st' acc' rest else Right (st', acc', False)

-- | Stream a monadic 'QueryM' over a CSV file in bounded memory (1 MiB IO
-- chunks, 4,096-row vectorized batches, monadic effects at batch boundaries).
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
-- Multi-core parallel CSV execution (splits Stage 1 + Stage 2 across all cores!)
--------------------------------------------------------------------------------

-- | Concise alias for 'runCsvParallel'.
runCsvPar :: Query s r -> BS.ByteString -> IO (Either QueryError r)
runCsvPar = runCsvParallel

-- | Execute a 'Query' in **parallel across all GHC capabilities** (@+RTS -N@).
--
-- For stateless stages (e.g. 'keep', ':=', '%~', '⋈')
-- paired with any 'Sink', splits the input CSV into @numCaps@
-- line-aligned chunks (when unquoted / fast-split safe, or splits indexed
-- batches across workers when quotes are present), runs each slice independently
-- on its own OS thread, and merges the associative 'Sink' accumulators!
--
-- Automatically falls back to sequential 'runCsvWithOptions' for small inputs
-- (< 256 KB), single-core RTS, or stateful stages (scans, 'taking').
runCsvParallel :: Query s r -> BS.ByteString -> IO (Either QueryError r)
runCsvParallel = runCsvParallelWithOptions COpts.defaultCsvOptions

runCsvParallelWithOptions :: COpts.CsvOptions -> Query s r -> BS.ByteString -> IO (Either QueryError r)
runCsvParallelWithOptions opts q@(Query (Stage isStateless st0 stepStage) (Sink acc0 stepSink mergeSink doneSink _)) bs = do
  caps <- getNumCapabilities
  let !nWorkers = min caps (min 12 (max 1 (BS.length bs `div` (2 * 1024 * 1024))))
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

-- | Full Stage 1 + Stage 2 parallelism:
-- Splits the CSV body at '\n' boundaries into @nWorkers@ pinned OS workers
-- ('forkOn'), each streaming its slice in 1 MiB L2-cache-resident sub-chunks
-- reusing a single 'ScanWorkspace'. If any worker encounters quote characters
-- (where a naive '\n' split could theoretically land inside a multi-line quoted
-- cell), cleanly falls back to 'runStage2ParallelCsv' with zero incorrect results.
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
runFullParallelCsv opts _q bsClean hdrLine body nWorkers st0 stepStage acc0 stepSink mergeSink doneSink = do
  let !hdrPB = CBuf.fromByteStringRaw False hdrLine
  case CScan.indexCsvBuffer CScan.defaultBackend (CScan.scanConfigFromOptions True opts) hdrPB of
    Left e -> pure (Left (CsvSourceError (CsvE.ScanFailure e)))
    Right hdrIdx -> case COD.parseHeaderRow opts hdrPB hdrIdx 0 of
      Left e -> pure (Left (CsvSourceError e))
      Right hm -> do
        let !slices = splitByteStringOnNewlines nWorkers body
            !checkQuotes = COpts.csvQuote opts /= Nothing
        mvars <- mapM (\(wid, sl) -> do
          mv <- newEmptyMVar
          _ <- forkOn wid $ do
            -- Fast per-worker quote check (runs in parallel across all cores!)
            let !hasQ = case COpts.csvQuote opts of
                          Nothing -> False
                          Just qb -> checkQuotes && BS.elem qb sl
            if hasQ
              then putMVar mv Nothing
              else do
                res <- runSliceStreaming opts hm sl st0 stepStage acc0 stepSink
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

-- | Stream a worker's CSV slice in 1 MiB line-aligned sub-chunks reusing ONE
-- 'ScanWorkspace' so Stage 1 buffers stay hot in L2/L3 cache!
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
      let !subSize = 1024 * 1024
      ws <- CScan.newScanWorkspace (min subSize (BS.length slice))
      let go !remBs !acc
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
                      in case feedChunkBatches stepStage stepSink st0 acc batches of
                           Left err           -> pure (Left err)
                           Right (_, !acc', _) -> go rest acc'
      go slice acc0

-- | Stage 2 parallel execution when quotes exist in the CSV (runs one Stage 1
-- SIMD scan, then distributes 4,096-row BatchFrames across all cores!).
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
