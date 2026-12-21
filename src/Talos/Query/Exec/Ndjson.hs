{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE OverloadedStrings #-}

-- | NDJSON execution backend for @talos-query@ powered by @talos@'s pure-Haskell
-- SIMD scanner and On-Demand 'ObjectQuery' engine.
module Talos.Query.Exec.Ndjson
  ( runNdjson
  , runNdjsonWithConfig
  , runNdjsonFile
  , runNdjsonFileWithConfig
  , runNdjsonFileM
  , runNdjsonFileWithConfigM
  ) where

import Control.Monad.IO.Class (MonadIO, liftIO)
import qualified Data.ByteString as BS
import System.IO (IOMode(..), hClose, openBinaryFile, withBinaryFile)
import Talos.Query.Batch (BatchFrame(..), ndjsonToBatches)
import Talos.Query.Config (RunConfig(..), StepFlow(..), defaultRunConfig)
import Talos.Query.Error (QueryError)
import Talos.Query.Mask (maskNone)
import Talos.Query.Pipeline
  ( Query(..), QueryM(..), Sink(..), SinkM(..), Stage(..), StageM(..)
  , runBatches
  )

-- | Execute a 'Query' over an in-memory NDJSON 'BS.ByteString' using 'defaultRunConfig'.
{-# INLINE runNdjson #-}
runNdjson :: Query s r -> BS.ByteString -> Either QueryError r
runNdjson = runNdjsonWithConfig defaultRunConfig

{-# INLINE runNdjsonWithConfig #-}
runNdjsonWithConfig :: RunConfig -> Query s r -> BS.ByteString -> Either QueryError r
runNdjsonWithConfig cfg q bs = do
  batches <- ndjsonToBatches (max 64 (rcBatchSize cfg)) bs
  runBatches q batches

-- | Stream a 'Query' over an NDJSON file in bounded memory using 'defaultRunConfig'.
{-# INLINE runNdjsonFile #-}
runNdjsonFile :: Query s r -> FilePath -> IO (Either QueryError r)
runNdjsonFile = runNdjsonFileWithConfig defaultRunConfig

runNdjsonFileWithConfig :: RunConfig -> Query s r -> FilePath -> IO (Either QueryError r)
runNdjsonFileWithConfig cfg (Query (Stage _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) path =
  withBinaryFile path ReadMode $ \h -> go h BS.empty st0 acc0
  where
    !chunkBytes = max 65536 (rcFileChunkBytes cfg)
    !batchSz    = max 64 (rcBatchSize cfg)
    go h carry !st !acc = do
      raw <- BS.hGetSome h chunkBytes
      let !isEof = BS.null raw
          !buf   = if BS.null carry then raw else carry <> raw
      if BS.null buf
        then pure (Right (doneSink acc))
        else
          let (!toProcess, !nextCarry) =
                if isEof
                  then (buf, BS.empty)
                  else case BS.elemIndexEnd 0x0A buf of
                    Nothing  -> (BS.empty, buf)
                    Just idx -> (BS.take (idx + 1) buf, BS.drop (idx + 1) buf)
          in if BS.null toProcess && not isEof
               then go h nextCarry st acc
               else case ndjsonToBatches batchSz toProcess of
                 Left err -> pure (Left err)
                 Right batches -> case feedBatches stepStage stepSink st acc batches of
                   Left err -> pure (Left err)
                   Right (st', acc', flow)
                     | flow == Stop || isEof -> pure (Right (doneSink acc'))
                     | otherwise             -> go h nextCarry st' acc'

-- | Stream a monadic 'QueryM' over an NDJSON file in bounded memory.
{-# INLINE runNdjsonFileM #-}
runNdjsonFileM :: MonadIO m => QueryM m s r -> FilePath -> m (Either QueryError r)
runNdjsonFileM = runNdjsonFileWithConfigM defaultRunConfig

runNdjsonFileWithConfigM :: MonadIO m => RunConfig -> QueryM m s r -> FilePath -> m (Either QueryError r)
runNdjsonFileWithConfigM cfg (QueryM (StageM st0 stepStage) (SinkM acc0 stepSink doneSink)) path = do
  h <- liftIO (openBinaryFile path ReadMode)
  res <- go h BS.empty st0 acc0
  liftIO (hClose h)
  pure res
  where
    !chunkBytes = max 65536 (rcFileChunkBytes cfg)
    !batchSz    = max 64 (rcBatchSize cfg)
    go h carry !st !acc = do
      raw <- liftIO (BS.hGetSome h chunkBytes)
      let !isEof = BS.null raw
          !buf   = if BS.null carry then raw else carry <> raw
      if BS.null buf
        then Right <$> doneSink acc
        else
          let (!toProcess, !nextCarry) =
                if isEof
                  then (buf, BS.empty)
                  else case BS.elemIndexEnd 0x0A buf of
                    Nothing  -> (BS.empty, buf)
                    Just idx -> (BS.take (idx + 1) buf, BS.drop (idx + 1) buf)
          in if BS.null toProcess && not isEof
               then go h nextCarry st acc
               else case ndjsonToBatches batchSz toProcess of
                 Left err -> pure (Left err)
                 Right batches -> do
                   eStep <- feedBatchesM stepStage stepSink st acc batches
                   case eStep of
                     Left err -> pure (Left err)
                     Right (st', acc', flow)
                       | flow == Stop || isEof -> Right <$> doneSink acc'
                       | otherwise             -> go h nextCarry st' acc'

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
      !acc' <- if maskNone (bfActive bf')
                 then Right acc
                 else stepSink acc bf'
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
