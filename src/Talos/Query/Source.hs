{-# LANGUAGE OverloadedStrings #-}

-- | Unified typed data 'Source's and single-entry execution ('run' / 'runM').
--
-- Write a 'Query' ONCE — then point 'run' at whichever 'Source' you have:
--
-- * @csvBytes raw@ / @csvBytesWith opts raw@ (in-memory CSV)
-- * @csvPar raw@ / @csvParWith opts raw@ (multi-core parallel CSV across @+RTS -N@)
-- * @csvFile path@ / @csvFileWith opts path@ (constant-memory file streaming)
-- * @ndjsonBytes raw@ (in-memory NDJSON)
-- * @ndjsonFile path@ (constant-memory NDJSON file streaming)
-- * @memSource batches@ (in-memory columnar batches)
--
-- == Example: Same Query Across CSV, Parallel CSV, and NDJSON
--
-- @
-- let q = from \@CorridorLog ≫ keep (#interior_ft .> #exterior_ft) ≫ by #hallway count
-- r1 <- run (csvBytes    rawCsv)  q
-- r2 <- run (csvPar      bigCsv)  q
-- r3 <- run (ndjsonBytes rawJson) q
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
    -- * Unified execution entry points
  , run
  , runM
  , runMem
  ) where

import Control.Monad.IO.Class (MonadIO)
import qualified Data.ByteString as BS
import qualified Data.Talos.Csv.Options as COpts
import Talos.Query.Batch
  ( BatchFrame, csvToBatches, defaultBatchSize, ndjsonToBatches )
import Talos.Query.Error (QueryError)
import Talos.Query.Exec.Csv
  ( runCsvFileWithOptions, runCsvFileWithOptionsM, runCsvParallelWithOptions
  , runCsvWithOptions
  )
import Talos.Query.Exec.Ndjson (runNdjson, runNdjsonFile, runNdjsonFileM)
import Talos.Query.Pipeline (Query, QueryM, runBatches, runBatchesM)

-- | A format-tagged data source for unified execution via 'run' or 'runM'.
data Source
  = CsvBytes    !COpts.CsvOptions !BS.ByteString
  | CsvPar      !COpts.CsvOptions !BS.ByteString
  | CsvFile     !COpts.CsvOptions !FilePath
  | NdjsonBytes !BS.ByteString
  | NdjsonFile  !FilePath
  | MemSource   ![BatchFrame]

-- | In-memory RFC 4180 CSV source.
{-# INLINE csvBytes #-}
csvBytes :: BS.ByteString -> Source
csvBytes = CsvBytes COpts.defaultCsvOptions

-- | In-memory CSV/DSV source with custom 'COpts.CsvOptions' (e.g. TSV, pipe-delimited).
{-# INLINE csvBytesWith #-}
csvBytesWith :: COpts.CsvOptions -> BS.ByteString -> Source
csvBytesWith = CsvBytes

-- | Multi-core parallel in-memory CSV source (splits Stage 1 + Stage 2 across @+RTS -N@).
{-# INLINE csvPar #-}
csvPar :: BS.ByteString -> Source
csvPar = CsvPar COpts.defaultCsvOptions

-- | Multi-core parallel CSV/DSV source with custom 'COpts.CsvOptions'.
{-# INLINE csvParWith #-}
csvParWith :: COpts.CsvOptions -> BS.ByteString -> Source
csvParWith = CsvPar

-- | Bounded-memory streaming CSV file source (1 MiB IO chunks).
{-# INLINE csvFile #-}
csvFile :: FilePath -> Source
csvFile = CsvFile COpts.defaultCsvOptions

-- | Bounded-memory streaming CSV/DSV file source with custom 'COpts.CsvOptions'.
{-# INLINE csvFileWith #-}
csvFileWith :: COpts.CsvOptions -> FilePath -> Source
csvFileWith = CsvFile

-- | In-memory NDJSON source.
{-# INLINE ndjsonBytes #-}
ndjsonBytes :: BS.ByteString -> Source
ndjsonBytes = NdjsonBytes

-- | Bounded-memory streaming NDJSON file source.
{-# INLINE ndjsonFile #-}
ndjsonFile :: FilePath -> Source
ndjsonFile = NdjsonFile

-- | Pure in-memory 'BatchFrame' list source.
{-# INLINE memSource #-}
memSource :: [BatchFrame] -> Source
memSource = MemSource

-- | Execute any pure 'Query' against any typed 'Source'.
run :: Source -> Query s r -> IO (Either QueryError r)
run src q = case src of
  CsvBytes opts bs -> pure (runCsvWithOptions opts q bs)
  CsvPar   opts bs -> runCsvParallelWithOptions opts q bs
  CsvFile  opts fp -> runCsvFileWithOptions opts q fp
  NdjsonBytes   bs -> pure (runNdjson q bs)
  NdjsonFile    fp -> runNdjsonFile q fp
  MemSource     bs -> pure (runBatches q bs)

-- | Execute any batch-effectful 'QueryM' (e.g. streaming directly to a 'Handle'
-- with 'writeCsvHandle' / 'writeNdjsonHandle' or observing batches with 'tapBatchM')
-- against any typed 'Source'.
runM :: MonadIO m => Source -> QueryM m s r -> m (Either QueryError r)
runM src qm = case src of
  CsvBytes opts bs -> case csvToBatches opts defaultBatchSize bs of
    Left err      -> pure (Left err)
    Right batches -> runBatchesM qm batches
  CsvPar opts bs -> case csvToBatches opts defaultBatchSize bs of
    Left err      -> pure (Left err)
    Right batches -> runBatchesM qm batches
  CsvFile opts fp -> runCsvFileWithOptionsM opts qm fp
  NdjsonBytes bs  -> case ndjsonToBatches defaultBatchSize bs of
    Left err      -> pure (Left err)
    Right batches -> runBatchesM qm batches
  NdjsonFile fp   -> runNdjsonFileM qm fp
  MemSource  bs   -> runBatchesM qm bs

-- | Pure execution alias for in-memory 'BatchFrame's.
{-# INLINE runMem #-}
runMem :: Query s r -> [BatchFrame] -> Either QueryError r
runMem = runBatches
