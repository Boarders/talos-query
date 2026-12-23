{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | Verifies that the Quick Taste example in README.md compiles verbatim and
-- produces exact expected results across @csvBytes@, @csvPar@, @csvFile@,
-- @ndjsonBytes@, @ndjsonPar@, @ndjsonFile@, and @runWith cfg@ ('RunConfig').
module Main (main) where

import qualified Data.ByteString as BS
import qualified Data.Map.Strict as M
import System.Exit (exitFailure)
import System.IO (hClose)
import System.IO.Temp (withSystemTempFile)
import Talos.Query.Prelude

--------------------------------------------------------------------------------
-- Verbatim Quick Taste from README.md
--------------------------------------------------------------------------------

type CorridorLog =
  '[ "hallway"     ::: Text
   , "interior_ft" ::: Double
   , "exterior_ft" ::: Double
   , "temp_c"      ::: Double
   ]

-- Schema evolves at compile time: #delta_ft (Double) and #impossible (Bool Mask)
-- come into scope downstream; `split` runs both partitions in a single pass inside `by`.
anomalyReport :: Query CorridorLog (Map Text ((Int, Maybe Double), (Int, Maybe Double)))
anomalyReport =
  from @CorridorLog
    ≫ #delta_ft   ≔ #interior_ft - #exterior_ft
    ≫ #impossible ≔ #delta_ft .> 0.025       -- > 5/16 of an inch
    ≫ by #hallway (split #impossible (count &&& mean #temp_c))

--------------------------------------------------------------------------------
-- Fixtures & Assertions
--------------------------------------------------------------------------------

csvHeader :: BS.ByteString
csvHeader = "hallway,interior_ft,exterior_ft,temp_c\n"

csvRows :: [BS.ByteString]
csvRows =
  [ "FiveAndAHalf,28.030,28.000,12.0\n"
  , "FiveAndAHalf,28.040,28.000,8.0\n"
  , "FiveAndAHalf,28.000,28.000,14.0\n"
  , "SpiralStaircase,142.500,28.000,-4.0\n"
  , "SpiralStaircase,198.250,28.000,-6.0\n"
  , "SpiralStaircase,28.000,28.000,10.0\n"
  , "GreatHall,610.000,28.000,-10.0\n"
  , "GreatHall,612.750,28.000,-12.0\n"
  ]

rawCsv :: BS.ByteString
rawCsv = csvHeader <> BS.concat csvRows

ndjsonRows :: [BS.ByteString]
ndjsonRows =
  [ "{\"hallway\":\"FiveAndAHalf\",\"interior_ft\":28.03,\"exterior_ft\":28.0,\"temp_c\":12.0}\n"
  , "{\"hallway\":\"FiveAndAHalf\",\"interior_ft\":28.04,\"exterior_ft\":28.0,\"temp_c\":8.0}\n"
  , "{\"hallway\":\"FiveAndAHalf\",\"interior_ft\":28.0,\"exterior_ft\":28.0,\"temp_c\":14.0}\n"
  , "{\"hallway\":\"SpiralStaircase\",\"interior_ft\":142.5,\"exterior_ft\":28.0,\"temp_c\":-4.0}\n"
  , "{\"hallway\":\"SpiralStaircase\",\"interior_ft\":198.25,\"exterior_ft\":28.0,\"temp_c\":-6.0}\n"
  , "{\"hallway\":\"SpiralStaircase\",\"interior_ft\":28.0,\"exterior_ft\":28.0,\"temp_c\":10.0}\n"
  , "{\"hallway\":\"GreatHall\",\"interior_ft\":610.0,\"exterior_ft\":28.0,\"temp_c\":-10.0}\n"
  , "{\"hallway\":\"GreatHall\",\"interior_ft\":612.75,\"exterior_ft\":28.0,\"temp_c\":-12.0}\n"
  ]

rawJson :: BS.ByteString
rawJson = BS.concat ndjsonRows

expectedFor :: Int -> Either QueryError (Map Text ((Int, Maybe Double), (Int, Maybe Double)))
expectedFor mult = Right $ M.fromList
  [ ("FiveAndAHalf",    ((2 * mult, Just 10.0), (1 * mult, Just 14.0)))
  , ("GreatHall",       ((2 * mult, Just (-11.0)), (0, Nothing)))
  , ("SpiralStaircase", ((2 * mult, Just (-5.0)), (1 * mult, Just 10.0)))
  ]

assertEq :: (Eq a, Show a) => String -> a -> a -> IO ()
assertEq lbl expected actual
  | expected == actual = putStrLn ("  OK: " ++ lbl)
  | otherwise = do
      putStrLn ("  FAIL: " ++ lbl)
      putStrLn ("    expected: " ++ show expected)
      putStrLn ("    actual:   " ++ show actual)
      exitFailure

main :: IO ()
main = do
  putStrLn "Running README.md Quick Taste examples..."

  -- Build scaled CSV & NDJSON inputs large enough to exercise projected fast
  -- path and multi-worker parallel slicing.
  let reps      = 200
      bigCsv    = csvHeader <> BS.concat (replicate reps (BS.concat csvRows))
      bigNdjson = BS.concat (replicate reps (BS.concat ndjsonRows))

  -- 1. Single-core in-memory CSV
  r1 <- run (csvBytes rawCsv) anomalyReport
  assertEq "run (csvBytes rawCsv) anomalyReport" (expectedFor 1) r1

  -- 2. Multi-core parallel CSV (defaultRunConfig)
  r2 <- run (csvPar bigCsv) anomalyReport
  assertEq "run (csvPar bigCsv) anomalyReport" (expectedFor reps) r2

  -- 3. Bounded-memory streaming CSV file
  r3 <- withSystemTempFile "talos_query_readme.csv" $ \fp h -> do
    BS.hPut h bigCsv
    hClose h
    run (csvFile fp) anomalyReport
  assertEq "run (csvFile path) anomalyReport" (expectedFor reps) r3

  -- 4. Single-core in-memory NDJSON
  r4 <- run (ndjsonBytes rawJson) anomalyReport
  assertEq "run (ndjsonBytes rawJson) anomalyReport" (expectedFor 1) r4

  -- 5. Multi-core parallel NDJSON
  r5 <- run (ndjsonPar bigNdjson) anomalyReport
  assertEq "run (ndjsonPar bigNdjson) anomalyReport" (expectedFor reps) r5

  -- 6. Bounded-memory streaming NDJSON file
  r6 <- withSystemTempFile "talos_query_readme.ndjson" $ \fp h -> do
    BS.hPut h bigNdjson
    hClose h
    run (ndjsonFile fp) anomalyReport
  assertEq "run (ndjsonFile path) anomalyReport" (expectedFor reps) r6

  -- 7. Explicit RunConfig verbatim from README.md
  let cfg = defaultRunConfig { rcBatchSize = 8192, rcMaxThreads = Just 8 }
  r7 <- runWith cfg (csvPar bigCsv) anomalyReport
  assertEq "runWith cfg (csvPar bigCsv) anomalyReport" (expectedFor reps) r7

  -- 8. Explicit RunConfig forcing multi-worker slicing on both CSV and NDJSON
  let parCfg = defaultRunConfig
        { rcBatchSize        = 128
        , rcMaxThreads       = Just 4
        , rcMinParallelBytes = 4096
        }
  r8 <- runWith parCfg (csvPar bigCsv) anomalyReport
  assertEq "runWith parCfg (csvPar bigCsv) anomalyReport" (expectedFor reps) r8

  r9 <- runWith parCfg (ndjsonPar bigNdjson) anomalyReport
  assertEq "runWith parCfg (ndjsonPar bigNdjson) anomalyReport" (expectedFor reps) r9

  putStrLn "All 9 README.md Quick Taste assertions passed!"
