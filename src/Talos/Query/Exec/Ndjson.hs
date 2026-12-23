{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}

-- | NDJSON execution backend for @talos-query@ backed by @talos@'s structural
-- scanner and early-exit On-Demand path walker: single-core L2-chunked
-- in-memory execution ('runNdjson', 'runNdjsonWithConfig'), bounded-memory
-- file streaming ('runNdjsonFile', 'runNdjsonFileM'), and multi-core parallel
-- execution ('runNdjsonPar', 'runNdjsonParWithConfig') with newline slicing
-- and 'Talos.Query.Config.ParallelLookbehind' warmup.
module Talos.Query.Exec.Ndjson
  ( runNdjson
  , runNdjsonWithConfig
  , runNdjsonPar
  , runNdjsonParWithConfig
  , runNdjsonFile
  , runNdjsonFileWithConfig
  , runNdjsonFileM
  , runNdjsonFileWithConfigM
  ) where

import Control.Concurrent (forkOn, getNumCapabilities, newEmptyMVar, putMVar, takeMVar)
import Control.Exception (SomeException, evaluate, throwIO, try)
import Control.Monad.Catch (MonadMask, bracket)
import Control.Monad.IO.Class (MonadIO, liftIO)
import qualified Data.ByteString as BS
import qualified Data.Talos.Internal.Scan as JScan
import GHC.IO (unsafeDupablePerformIO)
import System.IO (IOMode(..), hClose, openBinaryFile, withBinaryFile)
import Talos.Query.Batch (BatchFrame(..), ndjsonToBatchesWith)
import Talos.Query.Config
  ( RunConfig(..), StageMeta(..), StepFlow(..), defaultRunConfig
  , parallelismLookbehind
  )
import Talos.Query.Error (QueryError)
import Talos.Query.Internal.Pipeline
  ( Query(..), QueryM(..), Sink(..), SinkM(..), Stage(..), StageM(..)
  , parallelTreeMerge, sliceFromBoundsWithStart, splitOffsetsOnNewlines
  )
import Talos.Query.Mask (maskNone)

-- $setup
-- >>> :set -XDataKinds -XOverloadedLabels -XOverloadedStrings -XTypeApplications -XTypeOperators
-- >>> import qualified Data.ByteString as BS
-- >>> import Data.Text (Text)
-- >>> import Talos.Query.Config (RunConfig(..), defaultRunConfig)
-- >>> import Talos.Query.Exec.Ndjson
-- >>> import Talos.Query.Expr ((.>))
-- >>> import Talos.Query.Pipeline ((≫), count, from, keep, mean)
-- >>> import Talos.Query.Schema (type (:::))
-- >>> type Reading = '["room" ::: Text, "temp" ::: Double]

--------------------------------------------------------------------------------
-- Single-Core L2-Chunked In-Memory Execution ('runNdjson')
--------------------------------------------------------------------------------

-- | Execute @q@ over an in-memory NDJSON 'BS.ByteString' using 'defaultRunConfig'.
--
-- >>> runNdjson (from @Reading ≫ keep (#temp .> 0.0) ≫ mean #temp) ("{\"room\":\"A\",\"temp\":10.0}\n{\"room\":\"B\",\"temp\":-5.0}\n{\"room\":\"C\",\"temp\":20.0}\n" :: BS.ByteString)
-- Right (Just 15.0)
{-# INLINE runNdjson #-}
runNdjson
  :: Query s r     -- ^ @q@ — query to execute
  -> BS.ByteString -- ^ @bs@ — raw NDJSON bytes
  -> Either QueryError r
runNdjson = runNdjsonWithConfig defaultRunConfig

-- | Execute @q@ over an in-memory NDJSON 'BS.ByteString' with explicit @cfg@
-- (chunk size clamped to \(\max(65536, \mathrm{rcFileChunkBytes}\;\mathrm{cfg})\),
-- batch size clamped to \(\max(64, \mathrm{rcBatchSize}\;\mathrm{cfg})\)).
--
-- Buffers larger than the chunk size are sliced lazily at @0x0A@ (@'\n'@)
-- boundaries into zero-copy slices processed through a single reusable
-- 'JScan.NdjsonWorkspace' so the padded buffer and structural index stay
-- L2-cache-resident.
runNdjsonWithConfig
  :: RunConfig     -- ^ @cfg@ — execution tuning parameters
  -> Query s r     -- ^ @q@ — query to execute
  -> BS.ByteString -- ^ @bs@ — raw NDJSON bytes
  -> Either QueryError r
runNdjsonWithConfig cfg (Query (Stage _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) bs
  | BS.null bs = Right (doneSink acc0)
  | otherwise  =
      let !chunkBytes = max 65536 (rcFileChunkBytes cfg)
          !batchSz    = max 64 (rcBatchSize cfg)
      in case unsafeDupablePerformIO $ do
                ws <- JScan.newNdjsonWorkspace (min chunkBytes (BS.length bs))
                runNdjsonSliceWithWs ws chunkBytes batchSz bs st0 stepStage acc0 stepSink of
           Left err        -> Left err
           Right (_, a, _) -> Right (doneSink a)

--------------------------------------------------------------------------------
-- Multi-Core Parallel Execution ('runNdjsonPar', 'runNdjsonParWithConfig')
--------------------------------------------------------------------------------

-- | Execute @q@ in parallel across GHC capabilities (@+RTS -N@) over an
-- in-memory NDJSON 'BS.ByteString' using 'defaultRunConfig'. Falls back to
-- sequential execution when @q@ is 'Talos.Query.Config.SequentialOnly' or
-- when the input is smaller than two worker slices.
--
-- >>> runNdjsonPar (from @Reading ≫ count) ("{\"room\":\"A\",\"temp\":1.0}\n{\"room\":\"B\",\"temp\":2.0}\n" :: BS.ByteString)
-- Right 2
{-# INLINE runNdjsonPar #-}
runNdjsonPar
  :: Query s r     -- ^ @q@ — query to execute
  -> BS.ByteString -- ^ @bs@ — raw NDJSON bytes
  -> IO (Either QueryError r)
runNdjsonPar = runNdjsonParWithConfig defaultRunConfig

-- | Execute @q@ in parallel across GHC capabilities (@+RTS -N@) with explicit
-- @cfg@. Worker count is bounded by
-- \(\min(\mathrm{capLimit}, \max(1, \lfloor \mathrm{BS.length}\;\mathrm{bs} / \max(1, \mathrm{rcMinParallelBytes}\;\mathrm{cfg}) \rfloor))\).
--
-- Slices are split on @0x0A@ (@'\n'@) boundaries (RFC 8259 forbids unescaped
-- newlines inside JSON strings), processed per worker with L2-resident
-- chunking and 'Talos.Query.Config.ParallelLookbehind' warmup when required,
-- and merged in exact left-to-right order via a parallel binary-tree reduction.
runNdjsonParWithConfig
  :: RunConfig     -- ^ @cfg@ — execution tuning parameters
  -> Query s r     -- ^ @q@ — query to execute
  -> BS.ByteString -- ^ @bs@ — raw NDJSON bytes
  -> IO (Either QueryError r)
runNdjsonParWithConfig cfg q@(Query (Stage meta st0 stepStage) (Sink acc0 stepSink mergeSink doneSink _ _)) bs = do
  caps <- getNumCapabilities
  let !capLimit = maybe caps (min caps . max 1) (rcMaxThreads cfg)
      !minSlice = max 1 (rcMinParallelBytes cfg)
      !nWorkers = min capLimit (max 1 (BS.length bs `div` minSlice))
  case parallelismLookbehind (smParallel meta) of
    Nothing -> pure (runNdjsonWithConfig cfg q bs)
    Just !lookbehind
      | nWorkers <= 1 || BS.null bs -> pure (runNdjsonWithConfig cfg q bs)
      | otherwise ->
          let !bounds     = splitOffsetsOnNewlines nWorkers bs
              !slices     = sliceFromBoundsWithStart bs bounds
              !chunkBytes = max 65536 (rcFileChunkBytes cfg)
              !batchSz    = max 64 (rcBatchSize cfg)
          in case slices of
               []  -> pure (Right (doneSink acc0))
               [_] -> pure (runNdjsonWithConfig cfg q bs)
               _   -> do
                 mvars <- mapM (\(wid, (startOff, sl)) -> do
                   mv <- newEmptyMVar
                   _ <- forkOn wid $ do
                     res <- try @SomeException $ do
                       eAcc <- runOneNdjsonWorker chunkBytes batchSz lookbehind bs startOff sl st0 stepStage acc0 stepSink
                       case eAcc of
                         Left err -> pure (Left err)
                         Right a  -> Right <$> evaluate a
                     putMVar mv res
                   pure mv) (zip [0..] slices)
                 rawResults <- mapM takeMVar mvars
                 results <- mapM (either throwIO pure) rawResults
                 case sequence results of
                   Left err   -> pure (Left err)
                   Right accs -> do
                     !merged <- parallelTreeMerge mergeSink acc0 accs
                     pure (Right (doneSink merged))

runOneNdjsonWorker
  :: Int
  -> Int
  -> Int
  -> BS.ByteString
  -> Int
  -> BS.ByteString
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> IO (Either QueryError acc)
runOneNdjsonWorker !chunkBytes !batchSz !lookbehind fullBs !startOff sl st0 stepStage acc0 stepSink = do
  ws <- JScan.newNdjsonWorkspace (min chunkBytes (BS.length sl))
  eStWarm <- if lookbehind <= 0 || startOff <= 0
    then pure (Right st0)
    else do
      let !warmSlice = takeLastKNonEmptyLines lookbehind fullBs startOff
          !noopSink  = \() _ -> Right ()
      eW <- runNdjsonSliceWithWs ws chunkBytes batchSz warmSlice st0 stepStage () noopSink
      pure $ case eW of
        Left err           -> Left err
        Right (stW, (), _) -> Right stW
  case eStWarm of
    Left err     -> pure (Left err)
    Right stWarm -> do
      eRes <- runNdjsonSliceWithWs ws chunkBytes batchSz sl stWarm stepStage acc0 stepSink
      pure $ case eRes of
        Left err        -> Left err
        Right (_, a, _) -> Right a

runNdjsonSliceWithWs
  :: JScan.NdjsonWorkspace
  -> Int
  -> Int
  -> BS.ByteString
  -> st
  -> (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> acc
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> IO (Either QueryError (st, acc, StepFlow))
runNdjsonSliceWithWs ws !chunkBytes !batchSz slice st0 stepStage acc0 stepSink =
  go slice st0 acc0
  where
    go !remBs !st !acc
      | BS.null remBs = pure (Right (st, acc, Continue))
      | otherwise =
          let (!chunk, !rest) =
                if BS.length remBs <= chunkBytes
                  then (remBs, BS.empty)
                  else case BS.elemIndex 0x0A (BS.drop chunkBytes remBs) of
                    Nothing  -> (remBs, BS.empty)
                    Just rel ->
                      let !cut = chunkBytes + rel + 1
                      in (BS.take cut remBs, BS.drop cut remBs)
          in do
            eBatches <- ndjsonToBatchesWith ws batchSz chunk
            case eBatches of
              Left err -> pure (Left err)
              Right batches -> case feedBatches stepStage stepSink st acc batches of
                Left err                      -> pure (Left err)
                Right (!st', !acc', Continue) -> go rest st' acc'
                Right (!st', !acc', Stop)     -> pure (Right (st', acc', Stop))

-- Extract the last @k@ non-empty (containing at least one non-whitespace byte)
-- complete lines immediately preceding byte offset @endOff@ (which lies right
-- after a @0x0A@ newline) for 'Talos.Query.Config.ParallelLookbehind' warmup.
takeLastKNonEmptyLines :: Int -> BS.ByteString -> Int -> BS.ByteString
takeLastKNonEmptyLines k bs endOff
  | k <= 0 || endOff <= 0 = BS.empty
  | otherwise =
      let !startPos = go k (endOff - 1)
      in BS.take (endOff - startPos) (BS.drop startPos bs)
  where
    findPrevNl !p
      | p < 0                 = -1
      | BS.index bs p == 0x0A = p
      | otherwise             = findPrevNl (p - 1)
    isWhitespaceOnly !s !e = check s
      where
        check !i
          | i >= e    = True
          | otherwise =
              let !c = BS.index bs i
              in (c == 0x20 || c == 0x09 || c == 0x0D || c == 0x0A) && check (i + 1)
    go !remL !lineEnd
      | remL <= 0 || lineEnd <= 0 = lineEnd
      | otherwise =
          let !prevNl    = findPrevNl (lineEnd - 1)
              !lineStart = prevNl + 1
              !rem'      = if isWhitespaceOnly lineStart lineEnd then remL else remL - 1
          in if rem' <= 0 || lineStart == 0
               then lineStart
               else go rem' prevNl

--------------------------------------------------------------------------------
-- Bounded-Memory File Streaming ('runNdjsonFile', 'runNdjsonFileM')
--------------------------------------------------------------------------------

-- | Stream @q@ over an NDJSON file in bounded memory using 'defaultRunConfig'.
--
-- __Preconditions:__
--
-- * @path@ exists and is readable.
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading @path@ fails.
{-# INLINE runNdjsonFile #-}
runNdjsonFile
  :: Query s r -- ^ @q@ — query to execute
  -> FilePath  -- ^ @path@ — path to the NDJSON file
  -> IO (Either QueryError r)
runNdjsonFile = runNdjsonFileWithConfig defaultRunConfig

-- | Stream @q@ over an NDJSON file in bounded memory with explicit @cfg@
-- (chunk size clamped to \(\max(65536, \mathrm{rcFileChunkBytes}\;\mathrm{cfg})\),
-- batch size clamped to \(\max(64, \mathrm{rcBatchSize}\;\mathrm{cfg})\)).
--
-- __Preconditions:__
--
-- * @path@ exists and is readable.
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading @path@ fails.
runNdjsonFileWithConfig
  :: RunConfig -- ^ @cfg@ — execution tuning parameters
  -> Query s r -- ^ @q@ — query to execute
  -> FilePath  -- ^ @path@ — path to the NDJSON file
  -> IO (Either QueryError r)
runNdjsonFileWithConfig cfg (Query (Stage _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) path =
  withBinaryFile path ReadMode $ \h -> do
    ws <- JScan.newNdjsonWorkspace chunkBytes
    go h ws [] st0 acc0
  where
    !chunkBytes = max 65536 (rcFileChunkBytes cfg)
    !batchSz    = max 64 (rcBatchSize cfg)
    go h ws carryRev !st !acc = do
      raw <- BS.hGetSome h chunkBytes
      let !isEof = BS.null raw
      if isEof && null carryRev
        then pure (Right (doneSink acc))
        else if not isEof && not (BS.elem 0x0A raw)
          then go h ws (raw : carryRev) st acc
          else
            let !buf = case carryRev of
                  [] -> raw
                  _  -> BS.concat (reverse (if BS.null raw then carryRev else raw : carryRev))
            in if BS.null buf
                 then pure (Right (doneSink acc))
                 else
                   let (!toProcess, !nextCarryRev) =
                         if isEof
                           then (buf, [])
                           else case BS.elemIndexEnd 0x0A buf of
                             Nothing  -> (BS.empty, [buf])
                             Just idx ->
                               let !remC = BS.drop (idx + 1) buf
                               in (BS.take (idx + 1) buf, if BS.null remC then [] else [remC])
                   in if BS.null toProcess && not isEof
                        then go h ws nextCarryRev st acc
                        else do
                          eBatches <- ndjsonToBatchesWith ws batchSz toProcess
                          case eBatches of
                            Left err -> pure (Left err)
                            Right batches -> case feedBatches stepStage stepSink st acc batches of
                              Left err -> pure (Left err)
                              Right (st', acc', flow)
                                | flow == Stop || isEof -> pure (Right (doneSink acc'))
                                | otherwise             -> go h ws nextCarryRev st' acc'

-- | Stream a monadic @qm@ over an NDJSON file in bounded memory using
-- 'defaultRunConfig'.
--
-- __Preconditions:__
--
-- * @path@ exists and is readable.
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading @path@ fails,
-- or any exception raised by user monadic actions in @qm@. The file handle is
-- closed on exception via 'bracket'.
{-# INLINE runNdjsonFileM #-}
runNdjsonFileM
  :: (MonadIO m, MonadMask m)
  => QueryM m s r -- ^ @qm@ — monadic query to execute
  -> FilePath     -- ^ @path@ — path to the NDJSON file
  -> m (Either QueryError r)
runNdjsonFileM = runNdjsonFileWithConfigM defaultRunConfig

-- | Stream a monadic @qm@ over an NDJSON file in bounded memory with explicit
-- @cfg@ (chunk size clamped to \(\max(65536, \mathrm{rcFileChunkBytes}\;\mathrm{cfg})\),
-- batch size clamped to \(\max(64, \mathrm{rcBatchSize}\;\mathrm{cfg})\)).
--
-- __Preconditions:__
--
-- * @path@ exists and is readable.
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading @path@ fails,
-- or any exception raised by user monadic actions in @qm@. The file handle is
-- closed on exception via 'bracket'.
runNdjsonFileWithConfigM
  :: (MonadIO m, MonadMask m)
  => RunConfig    -- ^ @cfg@ — execution tuning parameters
  -> QueryM m s r -- ^ @qm@ — monadic query to execute
  -> FilePath     -- ^ @path@ — path to the NDJSON file
  -> m (Either QueryError r)
runNdjsonFileWithConfigM cfg (QueryM (StageM st0 stepStage) (SinkM acc0 stepSink doneSink)) path =
  bracket (liftIO (openBinaryFile path ReadMode)) (liftIO . hClose) $ \h -> do
    ws <- liftIO (JScan.newNdjsonWorkspace chunkBytes)
    go h ws [] st0 acc0
  where
    !chunkBytes = max 65536 (rcFileChunkBytes cfg)
    !batchSz    = max 64 (rcBatchSize cfg)
    go h ws carryRev !st !acc = do
      raw <- liftIO (BS.hGetSome h chunkBytes)
      let !isEof = BS.null raw
      if isEof && null carryRev
        then Right <$> doneSink acc
        else if not isEof && not (BS.elem 0x0A raw)
          then go h ws (raw : carryRev) st acc
          else
            let !buf = case carryRev of
                  [] -> raw
                  _  -> BS.concat (reverse (if BS.null raw then carryRev else raw : carryRev))
            in if BS.null buf
                 then Right <$> doneSink acc
                 else
                   let (!toProcess, !nextCarryRev) =
                         if isEof
                           then (buf, [])
                           else case BS.elemIndexEnd 0x0A buf of
                             Nothing  -> (BS.empty, [buf])
                             Just idx ->
                               let !remC = BS.drop (idx + 1) buf
                               in (BS.take (idx + 1) buf, if BS.null remC then [] else [remC])
                   in if BS.null toProcess && not isEof
                        then go h ws nextCarryRev st acc
                        else do
                          eBatches <- liftIO (ndjsonToBatchesWith ws batchSz toProcess)
                          case eBatches of
                            Left err -> pure (Left err)
                            Right batches -> do
                              eStep <- feedBatchesM stepStage stepSink st acc batches
                              case eStep of
                                Left err -> pure (Left err)
                                Right (st', acc', flow)
                                  | flow == Stop || isEof -> Right <$> doneSink acc'
                                  | otherwise             -> go h ws nextCarryRev st' acc'

feedBatches
  :: (st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow))
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> st
  -> acc
  -> [BatchFrame]
  -> Either QueryError (st, acc, StepFlow)
feedBatches stepStage stepSink = go
  where
    go !st !acc [] = Right (st, acc, Continue)
    go !st !acc (bf:rest) = do
      (st', bf', flow) <- stepStage st bf
      !acc' <- stepSink acc bf'
      case flow of
        Continue -> go st' acc' rest
        Stop     -> Right (st', acc', Stop)

feedBatchesM
  :: Monad m
  => (st -> BatchFrame -> m (Either QueryError (st, BatchFrame, StepFlow)))
  -> (acc -> BatchFrame -> m (Either QueryError acc))
  -> st
  -> acc
  -> [BatchFrame]
  -> m (Either QueryError (st, acc, StepFlow))
feedBatchesM stepStage stepSink = go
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
