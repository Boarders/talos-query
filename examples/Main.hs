{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | Runnable showcase of @talos-query@ v2 inspired by:
--
-- * Mark Z. Danielewski's /House of Leaves/ (the Navidson House corridors that
--   measure 5\/16 of an inch larger on the inside than the outside, Zampano's
--   footnotes, and Johnny Truant's unreliable annotations),
-- * Jorge Luis Borges's /The Library of Babel/ (hexagonal galleries, catalog
--   joins, and canonical hex sets),
-- * F. William Lawvere's diagrammatic categorical composition (@≫@, @&&&@, @↓@).
module Main (main) where

import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as BS8
import qualified Data.Map.Strict as M
import System.Exit (exitFailure)
import System.IO (IOMode(..), withBinaryFile)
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
  putStrLn "=== 1. House of Leaves: 5/16-Inch Spatial Anomaly & APL Subobject Split ==="
  -- Schema evolves cleanly: #delta_ft (Double) and #impossible (Bool bitmask!)
  -- come into scope downstream; `split` runs ONE pass for BOTH partitions
  -- inside `by #hallway` using the zero-allocation RawKeyDict kernel!
  let anomalyQuery :: Query CorridorLog (M.Map Text ((Int, Maybe Double), (Int, Maybe Double)))
      anomalyQuery =
        from @CorridorLog
          ≫ #delta_ft   ≔ #interior_ft - #exterior_ft
          ≫ #impossible ≔ #delta_ft .> 0.025
          ≫ by #hallway (split #impossible (count &&& mean #temp_c))
  print =<< must =<< run (csvBytes corridorCsv) anomalyQuery

  putStrLn "\n=== 2. Fused Mealy Scans: Hallway Boundaries, Smoothed dTemp & Segmented Depth ==="
  let scanQuery :: Query CorridorLog BS.ByteString
      scanQuery =
        from @CorridorLog
          ≫ #newHall    ≔ #hallway ⨟ changed
          ≫ #smooth_dT  ≔ #temp_c  ⨟ diff ⨟ rollingMean 2
          ≫ #seg_steps  ≔ #steps   ⨟ segmented #newHall runSum
          ≫ toCsv [#hallway `as` "corridor", #explorer, #smooth_dT, #seg_steps]
  BS8.putStrLn =<< must =<< run (csvBytes corridorCsv) scanQuery

  putStrLn "=== 3. Conditional Masked Optic Setters (↓ on Stage) & Zero-Copy Pass-Through ==="
  -- Only rows where interior > exterior have #temp_c calibrated and #status tagged;
  -- untouched columns stream out verbatim as raw CSV bytes, and #note is omitted!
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

  putStrLn "=== 4. Library of Babel: Schema-Typed Joins (⋈, ⟕) & Hash-Set Membership (∈) ==="
  catalog  <- must (indexCsv @HexCatalog #hex_id babelCatalogCsv)
  canonSet <- must (indexKeysCsv #hex_id babelCatalogCsv)

  let babelJoinQuery :: Query BabelSighting (M.Map Text (Int, Maybe Double))
      babelJoinQuery =
        from @BabelSighting
          ≫ #hex_id ⋈ catalog
          ≫ by #shelf (count &&& mean #coherent)
  putStr "Inner join by #shelf (count, mean coherent): "
  print =<< must =<< run (csvBytes babelSightingsCsv) babelJoinQuery

  let babelSetQuery :: Query BabelSighting (Int, Int)
      babelSetQuery =
        from @BabelSighting
          ≫ (countWhere (#hex_id ∈ canonSet) &&& countWhere (neg (#hex_id ∈ canonSet)))
  putStr "Canonical vs Uncataloged sightings via (∈): "
  print =<< must =<< run (csvBytes babelSightingsCsv) babelSetQuery

  putStrLn "\n=== 5. Nested JSON Footnotes: Path Stepping (.:) & Lens `zoom` ==="
  -- Direct path stepping (#footnote .: #author)
  let footnoteAuthors :: Query FootnotedLog (M.Map Text (Int, Maybe Double))
      footnoteAuthors =
        from @FootnotedLog
          ≫ keep (neg (#footnote .: #unreliable))
          ≫ by (#footnote .: #author) (count &&& mean #temp_c)
  putStr "Reliable footnote authors via (.:): "
  print =<< must =<< run (ndjsonBytes corridorNdjson) footnoteAuthors

  -- Focusing an entire sub-query into #footnote via `zoom`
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

  putStrLn "=== 7. Plan-Time Config (`QueryPlan`) + Batch-Effectful Streaming (`SinkM`) ==="
  let makePlan :: QueryPlan Double CorridorLog (M.Map Text Int)
      makePlan = askPlan $ \minDelta ->
        from @CorridorLog
          ≫ keep ((#interior_ft - #exterior_ft) .> lit minDelta)
          ≫ countBy #explorer
  putStr "Plan-configured anomalies (delta > 100ft): "
  print =<< must =<< run (csvBytes corridorCsv) (runPlan 100.0 makePlan)

  withBinaryFile "/tmp/talos_house_of_leaves.ndjson" WriteMode $ \h -> do
    let streamOut :: QueryM IO CorridorLog Int
        streamOut =
          from @CorridorLog
            ≫ keep (#interior_ft .> #exterior_ft)
            ≫ writeNdjsonHandle h [#hallway, #explorer, #temp_c]
    written <- must =<< runM (csvBytes corridorCsv) streamOut
    putStrLn ("Streamed " ++ show written ++ " anomalous corridor rows directly to Handle!")
