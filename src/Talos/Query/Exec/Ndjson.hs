{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE OverloadedStrings #-}

-- | NDJSON execution backend for @talos-query@ powered by @talos@'s pure-Haskell
-- SIMD scanner and On-Demand 'ObjectQuery' engine.
--
-- Runs the **exact same 'Query' values** as "Talos.Query.Exec.Csv",
-- including gradual schemas, APL bitmask expressions, stateful scans, hash
-- joins, grouped aggregations, nested JSON paths (@.:@ / 'zoom'), and
-- cross-format emitters ('toCsv' / 'toNdjson').
module Talos.Query.Exec.Ndjson
  ( runNdjson
  , runNdjsonFile
  , runNdjsonFileM
  ) where

import Control.Monad.IO.Class (MonadIO, liftIO)
import qualified Data.ByteString as BS
import System.IO (IOMode(..), hClose, openBinaryFile, withBinaryFile)
import Talos.Query.Batch (BatchFrame(..), defaultBatchSize, ndjsonToBatches)
import Talos.Query.Error (QueryError)
import Talos.Query.Mask (maskNone)
import Talos.Query.Pipeline
  ( Query(..), QueryM(..), Sink(..), SinkM(..), Stage(..), StageM(..)
  , runBatches
  )

-- | Execute a 'Query' over an in-memory NDJSON 'BS.ByteString' in 4,096-row
-- vectorized bitmask batches.
runNdjson :: Query s r -> BS.ByteString -> Either QueryError r
runNdjson q bs = do
  batches <- ndjsonToBatches defaultBatchSize bs
  runBatches q batches

-- | Stream a 'Query' over an NDJSON file in bounded memory (1 MiB chunks split
-- on newline boundaries, 4,096-row batches).
runNdjsonFile :: Query s r -> FilePath -> IO (Either QueryError r)
runNdjsonFile (Query (Stage _ _ st0 stepStage) (Sink acc0 stepSink _ doneSink _ _)) path =
  withBinaryFile path ReadMode $ \h -> go h BS.empty st0 acc0
  where
    chunkBytes = 1024 * 1024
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
               else case ndjsonToBatches defaultBatchSize toProcess of
                 Left err -> pure (Left err)
                 Right batches -> case feedBatches stepStage stepSink st acc batches of
                   Left err -> pure (Left err)
                   Right (st', acc', cont)
                     | not cont || isEof -> pure (Right (doneSink acc'))
                     | otherwise         -> go h nextCarry st' acc'

-- | Stream a monadic 'QueryM' over an NDJSON file in bounded memory.
runNdjsonFileM :: MonadIO m => QueryM m s r -> FilePath -> m (Either QueryError r)
runNdjsonFileM (QueryM (StageM st0 stepStage) (SinkM acc0 stepSink doneSink)) path = do
  h <- liftIO (openBinaryFile path ReadMode)
  res <- go h BS.empty st0 acc0
  liftIO (hClose h)
  pure res
  where
    chunkBytes = 1024 * 1024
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
               else case ndjsonToBatches defaultBatchSize toProcess of
                 Left err -> pure (Left err)
                 Right batches -> do
                   eStep <- feedBatchesM stepStage stepSink st acc batches
                   case eStep of
                     Left err -> pure (Left err)
                     Right (st', acc', cont)
                       | not cont || isEof -> Right <$> doneSink acc'
                       | otherwise         -> go h nextCarry st' acc'

feedBatches
  :: (st -> BatchFrame -> Either QueryError (st, BatchFrame, Bool))
  -> (acc -> BatchFrame -> Either QueryError acc)
  -> st
  -> acc
  -> [BatchFrame]
  -> Either QueryError (st, acc, Bool)
feedBatches stepStage stepSink = go
  where
    go !st !acc [] = Right (st, acc, True)
    go !st !acc (bf:rest) = do
      (st', bf', cont) <- stepStage st bf
      !acc' <- if maskNone (bfActive bf')
                 then Right acc
                 else stepSink acc bf'
      if cont then go st' acc' rest else Right (st', acc', False)

feedBatchesM
  :: Monad m
  => (st -> BatchFrame -> m (Either QueryError (st, BatchFrame, Bool)))
  -> (acc -> BatchFrame -> m (Either QueryError acc))
  -> st
  -> acc
  -> [BatchFrame]
  -> m (Either QueryError (st, acc, Bool))
feedBatchesM stepStage stepSink = go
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
