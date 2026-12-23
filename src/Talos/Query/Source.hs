{-# LANGUAGE OverloadedStrings #-}

-- | Unified format-tagged data 'Source' constructors and execution entry
-- points ('run', 'runWith', 'runM', 'runWithM', 'runMem') across in-memory
-- CSV, parallel CSV, streaming CSV\/NDJSON files, in-memory NDJSON, parallel
-- NDJSON, and in-memory columnar batches.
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
  , ndjsonPar
  , ndjsonFile
  , memSource
    -- * CSV dialect options (re-exported from "Data.Talos.Csv.Options")
  , COpts.CsvOptions(..)
  , COpts.defaultCsvOptions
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

import Control.Monad.Catch (MonadMask)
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
  ( runNdjsonFileWithConfig, runNdjsonFileWithConfigM, runNdjsonParWithConfig
  , runNdjsonWithConfig
  )
import Talos.Query.Pipeline (Query, QueryM, runBatches, runBatchesM)

-- $setup
-- >>> :set -XDataKinds -XOverloadedLabels -XOverloadedStrings -XTypeApplications -XTypeOperators
-- >>> import qualified Data.ByteString as BS
-- >>> import Data.IORef (modifyIORef', newIORef, readIORef)
-- >>> import Data.Text (Text)
-- >>> import qualified Data.Vector.Primitive as VP
-- >>> import Talos.Query.Batch (BatchFrame(..), ColData(..), memBatch)
-- >>> import Talos.Query.Mask (maskCount)
-- >>> import Talos.Query.Pipeline ((≫), count, from, sumOf, tapBatchM)
-- >>> import Talos.Query.Schema (type (:::))
-- >>> import Talos.Query.Source
-- >>> type Sample = '["x" ::: Double]

-- | A format-tagged data source for unified execution via 'run' or 'runWith'.
data Source
  = CsvBytes    !COpts.CsvOptions !BS.ByteString
    -- ^ In-memory CSV executed on a single core.
  | CsvPar      !COpts.CsvOptions !BS.ByteString
    -- ^ In-memory CSV executed in parallel across GHC capabilities (@+RTS -N@).
  | CsvFile     !COpts.CsvOptions !FilePath
    -- ^ Bounded-memory streaming CSV file source.
  | NdjsonBytes !BS.ByteString
    -- ^ In-memory NDJSON source executed on a single core.
  | NdjsonPar   !BS.ByteString
    -- ^ In-memory NDJSON source executed in parallel across GHC capabilities (@+RTS -N@).
  | NdjsonFile  !FilePath
    -- ^ Bounded-memory streaming NDJSON file source.
  | MemSource   ![BatchFrame]
    -- ^ Pre-built in-memory columnar t'BatchFrame's.

instance Show Source where
  showsPrec d src = showParen (d > 10) $ case src of
    CsvBytes _ bs  -> showString "CsvBytes (<" . shows (BS.length bs) . showString " bytes>)"
    CsvPar _ bs    -> showString "CsvPar (<" . shows (BS.length bs) . showString " bytes>)"
    CsvFile _ fp   -> showString "CsvFile " . showsPrec 11 fp
    NdjsonBytes bs -> showString "NdjsonBytes (<" . shows (BS.length bs) . showString " bytes>)"
    NdjsonPar bs   -> showString "NdjsonPar (<" . shows (BS.length bs) . showString " bytes>)"
    NdjsonFile fp  -> showString "NdjsonFile " . showsPrec 11 fp
    MemSource bfs  -> showString "MemSource (<" . shows (length bfs) . showString " batches>)"

-- | Construct a single-core in-memory CSV 'Source' with 'COpts.defaultCsvOptions'.
{-# INLINE csvBytes #-}
csvBytes :: BS.ByteString -> Source
csvBytes = CsvBytes COpts.defaultCsvOptions

-- | Construct a single-core in-memory CSV 'Source' with explicit 'COpts.CsvOptions'.
{-# INLINE csvBytesWith #-}
csvBytesWith
  :: COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> BS.ByteString    -- ^ @bs@ — raw CSV bytes
  -> Source
csvBytesWith = CsvBytes

-- | Construct a multi-core parallel in-memory CSV 'Source' with 'COpts.defaultCsvOptions'.
{-# INLINE csvPar #-}
csvPar :: BS.ByteString -> Source
csvPar = CsvPar COpts.defaultCsvOptions

-- | Construct a multi-core parallel in-memory CSV 'Source' with explicit 'COpts.CsvOptions'.
{-# INLINE csvParWith #-}
csvParWith
  :: COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> BS.ByteString    -- ^ @bs@ — raw CSV bytes
  -> Source
csvParWith = CsvPar

-- | Construct a bounded-memory streaming CSV file 'Source' with 'COpts.defaultCsvOptions'.
{-# INLINE csvFile #-}
csvFile :: FilePath -> Source
csvFile = CsvFile COpts.defaultCsvOptions

-- | Construct a bounded-memory streaming CSV file 'Source' with explicit 'COpts.CsvOptions'.
{-# INLINE csvFileWith #-}
csvFileWith
  :: COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> FilePath         -- ^ @path@ — path to the CSV file
  -> Source
csvFileWith = CsvFile

-- | Construct a single-core in-memory NDJSON 'Source'.
{-# INLINE ndjsonBytes #-}
ndjsonBytes :: BS.ByteString -> Source
ndjsonBytes = NdjsonBytes

-- | Construct a multi-core parallel in-memory NDJSON 'Source'.
{-# INLINE ndjsonPar #-}
ndjsonPar :: BS.ByteString -> Source
ndjsonPar = NdjsonPar

-- | Construct a bounded-memory streaming NDJSON file 'Source'.
{-# INLINE ndjsonFile #-}
ndjsonFile :: FilePath -> Source
ndjsonFile = NdjsonFile

-- | Construct an in-memory columnar 'Source' from pre-built t'BatchFrame's.
{-# INLINE memSource #-}
memSource :: [BatchFrame] -> Source
memSource = MemSource

-- | Execute @q@ against @src@ using 'defaultRunConfig'.
--
-- __Preconditions:__
--
-- * For 'CsvFile' and 'NdjsonFile' sources, the referenced path exists and is readable.
-- * For 'MemSource', every column vector @col@ in each @bf@ satisfies
--   \(\mathrm{length}(\mathrm{col}) \ge \mathrm{bfLen}\;\mathrm{bf}\).
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading a file-backed @src@ fails.
--
-- >>> run (csvBytes ("x\n1.5\n2.5\n" :: BS.ByteString)) (from @Sample ≫ sumOf #x)
-- Right 4.0
-- >>> run (ndjsonBytes ("{\"x\":1.5}\n{\"x\":2.5}\n" :: BS.ByteString)) (from @Sample ≫ sumOf #x)
-- Right 4.0
{-# INLINE run #-}
run
  :: Source    -- ^ @src@ — input data source
  -> Query s r -- ^ @q@ — query to execute
  -> IO (Either QueryError r)
run = runWith defaultRunConfig

-- | Execute @q@ against @src@ with explicit execution configuration @cfg@.
--
-- __Preconditions:__
--
-- * For 'CsvFile' and 'NdjsonFile' sources, the referenced path exists and is readable.
-- * For 'MemSource', every column vector @col@ in each @bf@ satisfies
--   \(\mathrm{length}(\mathrm{col}) \ge \mathrm{bfLen}\;\mathrm{bf}\).
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading a file-backed @src@ fails.
--
-- >>> let cfg = defaultRunConfig { rcBatchSize = 128 }
-- >>> runWith cfg (csvPar ("x\n10.0\n20.0\n" :: BS.ByteString)) (from @Sample ≫ sumOf #x)
-- Right 30.0
{-# INLINE runWith #-}
runWith
  :: RunConfig -- ^ @cfg@ — execution tuning parameters
  -> Source    -- ^ @src@ — input data source
  -> Query s r -- ^ @q@ — query to execute
  -> IO (Either QueryError r)
runWith cfg src q = case src of
  CsvBytes opts bs -> pure (runCsvWithConfig cfg opts q bs)
  CsvPar   opts bs -> runCsvParallelWithConfig cfg opts q bs
  CsvFile  opts fp -> runCsvFileWithConfig cfg opts q fp
  NdjsonBytes   bs -> pure (runNdjsonWithConfig cfg q bs)
  NdjsonPar     bs -> runNdjsonParWithConfig cfg q bs
  NdjsonFile    fp -> runNdjsonFileWithConfig cfg q fp
  MemSource     bs -> pure (runBatches q bs)

-- | Execute a batch-effectful @qm@ against @src@ using 'defaultRunConfig'.
-- 'CsvPar' and 'NdjsonPar' sources execute sequentially in batch order under
-- 'runM' to preserve deterministic monadic effect ordering.
--
-- __Preconditions:__
--
-- * For 'CsvFile' and 'NdjsonFile' sources, the referenced path exists and is readable.
-- * For 'MemSource', every column vector @col@ in each @bf@ satisfies
--   \(\mathrm{length}(\mathrm{col}) \ge \mathrm{bfLen}\;\mathrm{bf}\).
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading a file-backed @src@ fails,
-- or any exception raised by user monadic actions in @qm@. File handles are closed
-- on exception via 'Control.Monad.Catch.bracket'.
--
-- >>> :{
-- do ref <- newIORef (0 :: Int)
--    res <- runM (csvBytes ("x\n1.0\n2.0\n" :: BS.ByteString))
--             (from @Sample ≫ tapBatchM (\bf -> modifyIORef' ref (+ maskCount (bfActive bf))) ≫ count)
--    seen <- readIORef ref
--    pure (res, seen)
-- :}
-- (Right 2,2)
{-# INLINE runM #-}
runM
  :: (MonadIO m, MonadMask m)
  => Source       -- ^ @src@ — input data source
  -> QueryM m s r -- ^ @qm@ — monadic query to execute
  -> m (Either QueryError r)
runM = runWithM defaultRunConfig

-- | Execute a batch-effectful @qm@ against @src@ with explicit configuration @cfg@.
-- 'CsvPar' and 'NdjsonPar' sources execute sequentially in batch order under
-- 'runWithM' to preserve deterministic monadic effect ordering.
--
-- __Preconditions:__
--
-- * For 'CsvFile' and 'NdjsonFile' sources, the referenced path exists and is readable.
-- * For 'MemSource', every column vector @col@ in each @bf@ satisfies
--   \(\mathrm{length}(\mathrm{col}) \ge \mathrm{bfLen}\;\mathrm{bf}\).
--
-- __Throws:__ 'System.IO.Error.IOError' if opening or reading a file-backed @src@ fails,
-- or any exception raised by user monadic actions in @qm@. File handles are closed
-- on exception via 'Control.Monad.Catch.bracket'.
{-# INLINE runWithM #-}
runWithM
  :: (MonadIO m, MonadMask m)
  => RunConfig    -- ^ @cfg@ — execution tuning parameters
  -> Source       -- ^ @src@ — input data source
  -> QueryM m s r -- ^ @qm@ — monadic query to execute
  -> m (Either QueryError r)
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
    NdjsonPar bs    -> case ndjsonToBatches batchSz bs of
      Left err      -> pure (Left err)
      Right batches -> runBatchesM qm batches
    NdjsonFile fp   -> runNdjsonFileWithConfigM cfg qm fp
    MemSource  bs   -> runBatchesM qm bs

-- | Pure execution helper over in-memory t'BatchFrame's.
--
-- __Preconditions:__
--
-- * Every column vector @col@ in each @bf@ of @batches@ satisfies
--   \(\mathrm{length}(\mathrm{col}) \ge \mathrm{bfLen}\;\mathrm{bf}\).
--
-- >>> runMem (from @Sample ≫ sumOf #x) [memBatch 3 [("x", ColDouble (VP.fromList [1.0, 2.0, 3.0]))]]
-- Right 6.0
{-# INLINE runMem #-}
runMem
  :: Query s r    -- ^ @q@ — query to execute
  -> [BatchFrame] -- ^ @batches@ — input columnar batch frames
  -> Either QueryError r
runMem = runBatches
