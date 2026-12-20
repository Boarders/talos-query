{-# LANGUAGE OverloadedStrings #-}

-- | Unified typed data 'Source's and single-entry execution ('run' / 'runWith' /
-- 'runM' / 'runWithM').
--
-- Write a 'Query' ONCE — then point 'run' (or 'runWith' with a tuned 'RunConfig')
-- at whichever 'Source' you have:
--
-- * @csvBytes raw@ / @csvBytesWith opts raw@ (in-memory CSV)
-- * @csvPar raw@ / @csvParWith opts raw@ (multi-core parallel CSV across @+RTS -N@)
-- * @csvFile path@ / @csvFileWith opts path@ (constant-memory file streaming)
-- * @ndjsonBytes raw@ (in-memory NDJSON)
-- * @ndjsonFile path@ (constant-memory NDJSON file streaming)
-- * @memSource batches@ (in-memory columnar batches)
--
-- == Tuning Execution via 'RunConfig'
--
-- @
-- let cfg = defaultRunConfig { rcBatchSize = 8192, rcMaxThreads = Just 8 }
-- res <- runWith cfg (csvPar bigCsv) corridorReport
-- @
module Talos.Query.Source
  ( -- * Typed streaming sources
    Source(..)
  , csvBytes
  , csvBytesWith
  , csvPar
  , csvParWith
  , csvFile
  , csvFileWith
  , ndjsonBytes
  , ndjsonFile
  , memSource
    -- * Execution configuration (re-exported from "Talos.Query.Config")
  , RunConfig(..)
  , defaultRunConfig
    -- * Unified execution entry points
  , run
  , runWith
  , runM
  , runWithM
  , runMem
  ) where

import Control.Monad.IO.Class (MonadIO)
import qualified Data.ByteString as BS
import qualified Data.Talos.Csv.Options as COpts
import Talos.Query.Batch (BatchFrame, csvToBatches, ndjsonToBatches)
import Talos.Query.Config (RunConfig(..), defaultRunConfig)
import Talos.Query.Error (QueryError)
import Talos.Query.Exec.Csv
  ( runCsvFileWithConfig, runCsvFileWithConfigM, runCsvParallelWithConfig
  , runCsvWithConfig
  )
import Talos.Query.Exec.Ndjson
  ( runNdjsonFileWithConfig, runNdjsonFileWithConfigM, runNdjsonWithConfig )
import Talos.Query.Pipeline (Query, QueryM, runBatches, runBatchesM)

-- | A format-tagged data source for unified execution via 'run' or 'runWith'.
data Source
  = CsvBytes    !COpts.CsvOptions !BS.ByteString
  | CsvPar      !COpts.CsvOptions !BS.ByteString
  | CsvFile     !COpts.CsvOptions !FilePath
  | NdjsonBytes !BS.ByteString
  | NdjsonFile  !FilePath
  | MemSource   ![BatchFrame]

{-# INLINE csvBytes #-}
csvBytes :: BS.ByteString -> Source
csvBytes = CsvBytes COpts.defaultCsvOptions

{-# INLINE csvBytesWith #-}
csvBytesWith :: COpts.CsvOptions -> BS.ByteString -> Source
csvBytesWith = CsvBytes

{-# INLINE csvPar #-}
csvPar :: BS.ByteString -> Source
csvPar = CsvPar COpts.defaultCsvOptions

{-# INLINE csvParWith #-}
csvParWith :: COpts.CsvOptions -> BS.ByteString -> Source
csvParWith = CsvPar

{-# INLINE csvFile #-}
csvFile :: FilePath -> Source
csvFile = CsvFile COpts.defaultCsvOptions

{-# INLINE csvFileWith #-}
csvFileWith :: COpts.CsvOptions -> FilePath -> Source
csvFileWith = CsvFile

{-# INLINE ndjsonBytes #-}
ndjsonBytes :: BS.ByteString -> Source
ndjsonBytes = NdjsonBytes

{-# INLINE ndjsonFile #-}
ndjsonFile :: FilePath -> Source
ndjsonFile = NdjsonFile

{-# INLINE memSource #-}
memSource :: [BatchFrame] -> Source
memSource = MemSource

-- | Execute any pure 'Query' against any typed 'Source' using 'defaultRunConfig'
-- (inlined away at compile time for zero overhead).
{-# INLINE run #-}
run :: Source -> Query s r -> IO (Either QueryError r)
run = runWith defaultRunConfig

-- | Execute any pure 'Query' against any typed 'Source' with explicit 'RunConfig'.
{-# INLINE runWith #-}
runWith :: RunConfig -> Source -> Query s r -> IO (Either QueryError r)
runWith cfg src q = case src of
  CsvBytes opts bs -> pure (runCsvWithConfig cfg opts q bs)
  CsvPar   opts bs -> runCsvParallelWithConfig cfg opts q bs
  CsvFile  opts fp -> runCsvFileWithConfig cfg opts q fp
  NdjsonBytes   bs -> pure (runNdjsonWithConfig cfg q bs)
  NdjsonFile    fp -> runNdjsonFileWithConfig cfg q fp
  MemSource     bs -> pure (runBatches q bs)

-- | Execute any batch-effectful 'QueryM' using 'defaultRunConfig'.
{-# INLINE runM #-}
runM :: MonadIO m => Source -> QueryM m s r -> m (Either QueryError r)
runM = runWithM defaultRunConfig

-- | Execute any batch-effectful 'QueryM' with explicit 'RunConfig'.
{-# INLINE runWithM #-}
runWithM :: MonadIO m => RunConfig -> Source -> QueryM m s r -> m (Either QueryError r)
runWithM cfg src qm =
  let !batchSz = max 64 (rcBatchSize cfg)
  in case src of
    CsvBytes opts bs -> case csvToBatches opts batchSz bs of
      Left err      -> pure (Left err)
      Right batches -> runBatchesM qm batches
    CsvPar opts bs -> case csvToBatches opts batchSz bs of
      Left err      -> pure (Left err)
      Right batches -> runBatchesM qm batches
    CsvFile opts fp -> runCsvFileWithConfigM cfg opts qm fp
    NdjsonBytes bs  -> case ndjsonToBatches batchSz bs of
      Left err      -> pure (Left err)
      Right batches -> runBatchesM qm batches
    NdjsonFile fp   -> runNdjsonFileWithConfigM cfg qm fp
    MemSource  bs   -> runBatchesM qm bs

-- | Pure execution alias for in-memory 'BatchFrame's.
{-# INLINE runMem #-}
runMem :: Query s r -> [BatchFrame] -> Either QueryError r
runMem = runBatches
