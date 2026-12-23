{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | Runnable examples for @talos-query@ covering CSV, NDJSON, Mealy scans,
-- conditional optic setters, hash joins, nested JSON lenses, file streaming,
-- and 128-bit SIMD @Word8@\/@Word32@ queries.
module Main (main) where

import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as BS8
import Data.IORef (modifyIORef', newIORef, readIORef)
import qualified Data.Map.Strict as M
import qualified Data.Vector.Primitive as VP
import System.Exit (exitFailure)
import System.IO (hClose)
import System.IO.Temp (withSystemTempFile)
import Talos.Query.Prelude

--------------------------------------------------------------------------------
-- Schemas
--------------------------------------------------------------------------------

type FootnoteSchema =
  '[ "author"     ::: Text
   , "unreliable" ::: Bool
   , "depth"      ::: Int64
   ]

-- | Measurements taken inside the house on Ash Tree Lane.
type CorridorLog =
  '[ "hallway"     ::: Text
   , "explorer"    ::: Text
   , "interior_ft" ::: Double
   , "exterior_ft" ::: Double
   , "temp_c"      ::: Double
   , "steps"       ::: Int64
   , "status"      ::: Text
   , "note"        ::: Maybe Text
   ]

-- | Same readings in NDJSON carrying nested Zampano / Truant footnotes.
type FootnotedLog =
  '[ "hallway"     ::: Text
   , "interior_ft" ::: Double
   , "exterior_ft" ::: Double
   , "temp_c"      ::: Double
   , "footnote"    ::: Json FootnoteSchema
   ]

-- | Library of Babel hexagonal gallery catalog.
type HexCatalog =
  '[ "hex_id"   ::: Text
   , "shelf"    ::: Text
   , "coherent" ::: Double
   ]

type BabelSighting =
  '[ "hex_id"    ::: Text
   , "librarian" ::: Text
   , "pages"     ::: Int64
   ]

-- | Compact in-memory columnar event schema using Word8 / Word32 SIMD lanes.
type SensorEvent =
  '[ "zone"   ::: Word8
   , "sensor" ::: Word32
   , "temp_c" ::: Double
   ]

--------------------------------------------------------------------------------
-- Sample Datasets
--------------------------------------------------------------------------------

corridorCsv :: BS.ByteString
corridorCsv = BS.intercalate "\n"
  [ "hallway,explorer,interior_ft,exterior_ft,temp_c,steps,status,note"
  , "FiveAndAHalf,Navidson,28.026,28.000,12.4,40,raw,first tape"
  , "FiveAndAHalf,Navidson,28.040,28.000,9.1,55,raw,wall shifted"
  , "FiveAndAHalf,Holloway,28.000,28.000,14.0,30,raw,"
  , "SpiralStaircase,Holloway,142.500,28.000,-3.2,210,raw,still descending"
  , "SpiralStaircase,Reston,198.250,28.000,-6.8,340,raw,echo lasts 12s"
  , "SpiralStaircase,Wax,28.000,28.000,11.5,15,raw,"
  , "GreatHall,Navidson,610.000,28.000,-11.0,900,raw,ceiling unseen"
  , "GreatHall,Navidson,612.750,28.000,-12.5,920,raw,compass spins"
  ]

corridorNdjson :: BS.ByteString
corridorNdjson = BS.intercalate "\n"
  [ "{\"hallway\":\"FiveAndAHalf\",\"interior_ft\":28.04,\"exterior_ft\":28.0,\"temp_c\":9.1,\"footnote\":{\"author\":\"Zampano\",\"unreliable\":false,\"depth\":2}}"
  , "{\"hallway\":\"SpiralStaircase\",\"interior_ft\":198.25,\"exterior_ft\":28.0,\"temp_c\":-6.8,\"footnote\":{\"author\":\"Truant\",\"unreliable\":true,\"depth\":4}}"
  , "{\"hallway\":\"GreatHall\",\"interior_ft\":610.0,\"exterior_ft\":28.0,\"temp_c\":-11.0,\"footnote\":{\"author\":\"Zampano\",\"unreliable\":false,\"depth\":5}}"
  , "{\"hallway\":\"GreatHall\",\"interior_ft\":612.75,\"exterior_ft\":28.0,\"temp_c\":-12.5,\"footnote\":{\"author\":\"Editors\",\"unreliable\":false,\"depth\":3}}"
  ]

babelCatalogCsv :: BS.ByteString
babelCatalogCsv = BS.intercalate "\n"
  [ "hex_id,shelf,coherent"
  , "HEX-4A,Crimson,0.92"
  , "HEX-9F,Vindications,0.14"
  , "HEX-0Z,Apocrypha,0.67"
  ]

babelSightingsCsv :: BS.ByteString
babelSightingsCsv = BS.intercalate "\n"
  [ "hex_id,librarian,pages"
  , "HEX-4A,Borges,410"
  , "HEX-9F,Purifier,410"
  , "HEX-UNKNOWN,Wanderer,410"
  , "HEX-0Z,Borges,410"
  , "HEX-4A,Inquisitor,410"
  ]

must :: Show e => Either e a -> IO a
must (Right a) = pure a
must (Left e)  = putStrLn ("ERROR: " ++ show e) >> exitFailure

main :: IO ()
main = do
  putStrLn "=== 1. House of Leaves: 5/16-Inch Spatial Anomaly & Subobject Split ==="
  -- Schema evolves at compile time: #delta_ft (Double) and #impossible (Bool mask)
  -- come into scope downstream; `split` runs both partitions in a single pass
  -- inside `by #hallway` using the dense RawKeyDict kernel.
  let anomalyQuery :: Query CorridorLog (M.Map Text ((Int, Maybe Double), (Int, Maybe Double)))
      anomalyQuery =
        from @CorridorLog
          ≫ #delta_ft   ≔ #interior_ft - #exterior_ft
          ≫ #impossible ≔ #delta_ft .> 0.025
          ≫ by #hallway (split #impossible (count &&& mean #temp_c))
  print =<< must =<< run (csvBytes corridorCsv) anomalyQuery

  putStrLn "\n=== 2. Fused Mealy Scans & ParallelLookbehind (`csvPar` + `RunConfig`) ==="
  let scanQuery :: Query CorridorLog BS.ByteString
      scanQuery =
        from @CorridorLog
          ≫ #newHall    ≔ #hallway ⨟ changed
          ≫ #smooth_dT  ≔ #temp_c  ⨟ diff ⨟ rollingMean 2
          ≫ #seg_steps  ≔ #steps   ⨟ segmented #newHall runSum
          ≫ toCsv [#hallway `as` "corridor", #explorer, #smooth_dT, #seg_steps]
  BS8.putStrLn =<< must =<< run (csvBytes corridorCsv) scanQuery

  let lookbehindQuery :: Query CorridorLog (Maybe Double)
      lookbehindQuery =
        from @CorridorLog
          ≫ #smooth_dT ≔ #temp_c ⨟ diff ⨟ rollingMean 2
          ≫ mean #smooth_dT
      cfg = defaultRunConfig { rcBatchSize = 64, rcMaxThreads = Just 2, rcMinParallelBytes = 128 }
  putStr ("Lookbehind parallelism = " ++ show (queryParallelism lookbehindQuery) ++ ", csvPar mean dTemp: ")
  print =<< must =<< runWith cfg (csvPar corridorCsv) lookbehindQuery

  putStrLn "\n=== 3. Conditional Masked Optic Setters (↓ on Stage) & Raw-Byte Pass-Through ==="
  let editQuery :: Query CorridorLog BS.ByteString
      editQuery =
        from @CorridorLog
          ≫ #impossible ≔ #interior_ft .> #exterior_ft
          ≫ amend
              [ #impossible ↓ (#temp_c %~ subtract 1.0)
              , #impossible ↓ (#status .~ "anomalous")
              , neg #impossible ↓ (#status .~ "euclidean")
              ]
          ≫ omit #note
          ≫ omit #impossible
          ≫ emitCsvAll
  BS8.putStrLn =<< must =<< run (csvBytes corridorCsv) editQuery

  putStrLn "=== 4. Library of Babel: Schema-Typed Joins (⋈, ⟕, enrichWith/pick) & Hash-Set (∈) ==="
  catalog  <- must (indexCsv @HexCatalog #hex_id babelCatalogCsv)
  canonSet <- must (indexKeysCsv #hex_id babelCatalogCsv)

  let babelInnerQuery :: Query BabelSighting (M.Map Text (Int, Maybe Double))
      babelInnerQuery =
        from @BabelSighting
          ≫ #hex_id ⋈ catalog
          ≫ by #shelf (count &&& mean #coherent)
  putStr "Inner join (⋈) by #shelf (count, mean coherent): "
  print =<< must =<< run (csvBytes babelSightingsCsv) babelInnerQuery

  let babelLeftQuery :: Query BabelSighting (M.Map Text (Int, Maybe Double))
      babelLeftQuery =
        from @BabelSighting
          ≫ #hex_id ⟕ catalog
          ≫ #shelf_lbl ≔ coalesceText "Uncataloged" #shelf
          ≫ #coh_val   ≔ coalesceDouble 0.0 #coherent
          ≫ by #shelf_lbl (count &&& mean #coh_val)
  putStr "Left join (⟕) with coalesceText/coalesceDouble: "
  print =<< must =<< run (csvBytes babelSightingsCsv) babelLeftQuery

  let babelPickQuery :: Query BabelSighting (M.Map Text (Int, Maybe Double))
      babelPickQuery =
        from @BabelSighting
          ≫ enrichWith #hex_id catalog (pick #shelf <+> pickAs #coherent #clarity)
          ≫ by #shelf (count &&& mean #clarity)
  putStr "Selective join (enrichWith + pick/pickAs): "
  print =<< must =<< run (csvBytes babelSightingsCsv) babelPickQuery

  let babelSetQuery :: Query BabelSighting (Int, Int)
      babelSetQuery =
        from @BabelSighting
          ≫ (countWhere (#hex_id ∈ canonSet) &&& countWhere (neg (#hex_id ∈ canonSet)))
  putStr "Canonical vs Uncataloged sightings via (∈): "
  print =<< must =<< run (csvBytes babelSightingsCsv) babelSetQuery

  putStrLn "\n=== 5. Nested JSON Footnotes: Path Stepping (.:) & Lens `zoom` ==="
  let footnoteAuthors :: Query FootnotedLog (M.Map Text (Int, Maybe Double))
      footnoteAuthors =
        from @FootnotedLog
          ≫ keep (neg (#footnote .: #unreliable))
          ≫ by (#footnote .: #author) (count &&& mean #temp_c)
  putStr "Reliable footnote authors via (.:): "
  print =<< must =<< run (ndjsonBytes corridorNdjson) footnoteAuthors

  let zoomedFootnotes :: Query FootnotedLog (M.Map Text Int)
      zoomedFootnotes =
        from @FootnotedLog
          ≫ zoom #footnote (keep (#depth .>= 3) ≫ by #author count)
  putStr "Deep footnotes (depth >= 3) via `zoom #footnote`: "
  print =<< must =<< run (ndjsonBytes corridorNdjson) zoomedFootnotes

  putStrLn "\n=== 6. Gradual Exploration (`fromAny`) + Cross-Format CSV -> NDJSON ==="
  let dynamicNdjson :: Query AnySchema BS.ByteString
      dynamicNdjson =
        fromAny
          ≫ keep (text #hallway .== "GreatHall" ∧ has #note)
          ≫ toNdjson ["hallway" .= text #hallway, "temp_c" .= double #temp_c]
  BS8.putStrLn =<< must =<< run (csvBytes corridorCsv) dynamicNdjson

  putStrLn "=== 7. Plan-Time Config (`QueryPlan`), File Streaming (`csvFile`/`ndjsonFile`), & `SinkM` ==="
  let makePlan :: QueryPlan Double CorridorLog (M.Map Text Int)
      makePlan = askPlan $ \minDelta ->
        from @CorridorLog
          ≫ keep ((#interior_ft - #exterior_ft) .> lit minDelta)
          ≫ countBy #explorer
  putStr "Plan-configured anomalies (delta > 100ft): "
  print =<< must =<< run (csvBytes corridorCsv) (runPlan 100.0 makePlan)

  -- Stream CSV -> NDJSON and CSV -> CSV via temp files (cleaned up automatically)
  withSystemTempFile "talos_corridors.csv" $ \inCsvPath hInCsv -> do
    BS.hPut hInCsv corridorCsv
    hClose hInCsv
    withSystemTempFile "talos_out.ndjson" $ \outNdjPath hOutNdj -> do
      seenRef <- newIORef (0 :: Int)
      let streamNdj :: QueryM IO CorridorLog Int
          streamNdj =
            from @CorridorLog
              ≫ keep (#interior_ft .> #exterior_ft)
              ≫ tapBatchM (\bf -> modifyIORef' seenRef (+ maskCount (bfActive bf)))
              ≫ writeNdjsonHandle hOutNdj [#hallway, #explorer, #temp_c]
      written <- must =<< runM (csvFile inCsvPath) streamNdj
      hClose hOutNdj
      tapped <- readIORef seenRef
      -- Read back the streamed NDJSON file with `ndjsonFile`.
      reCount <- must =<< run (ndjsonFile outNdjPath) (fromAny ≫ count)
      putStrLn ("csvFile -> writeNdjsonHandle: wrote " ++ show written
                ++ " rows (tapped " ++ show tapped ++ ", ndjsonFile re-read " ++ show reCount ++ ")")

    withSystemTempFile "talos_out.csv" $ \outCsvPath hOutCsv -> do
      let streamCsv :: QueryM IO CorridorLog Int
          streamCsv =
            from @CorridorLog
              ≫ keep (#temp_c .< 0.0)
              ≫ writeCsvHandle hOutCsv [#hallway `as` "corridor", #temp_c]
      written <- must =<< runM (csvFile inCsvPath) streamCsv
      hClose hOutCsv
      reMean <- must =<< run (csvFile outCsvPath) (fromAny ≫ mean (double #temp_c))
      putStrLn ("csvFile -> writeCsvHandle: wrote " ++ show written
                ++ " sub-zero rows (mean temp_c = " ++ show reMean ++ ")")

  putStrLn "\n=== 8. 128-bit SIMD Word8/Word32 (`memSource`) & Dense 256-Slot `byWord8` ==="
  let sensorBatch = memBatch 6
        [ ("zone",   ColWord8  (VP.fromList [1, 1, 2, 2, 2, 3]))
        , ("sensor", ColWord32 (VP.fromList [101, 205, 102, 309, 410, 512]))
        , ("temp_c", ColDouble (VP.fromList [12.4, 9.1, -3.2, -6.8, -11.0, 14.0]))
        ]
      qSimd :: Query SensorEvent (M.Map Word8 Int, M.Map Word8 (Int, Maybe Double))
      qSimd =
        from @SensorEvent
          ≫ keep (#zone .<= 2 ∧ #sensor .>= 100)
          ≫ (countByWord8 #zone &&& byWord8 #zone (count &&& mean #temp_c))
  putStr "Word8X16# + Word32X4# SIMD filter & dense byWord8: "
  print =<< must =<< run (memSource [sensorBatch]) qSimd
