{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | Showcase of @talos-query@: APL bitmask algebra + Lawvere categorical
-- pipelines + gradually typed schemas + unified CSV & NDJSON execution.
--
-- Run with: @cabal run talos-query-examples@
module Main (main) where

import qualified Control.Category as Cat
import qualified Data.ByteString as BS
import qualified Data.Map.Strict as M
import Talos.Query.Prelude
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector.Primitive as VP
import System.Exit (exitFailure)
import Text.Printf (printf)

--------------------------------------------------------------------------------
-- Gradually Typed Schema: known columns are compile-time checked via r.col,
-- while any extra columns remain accessible dynamically via (r .@ "col")!
--------------------------------------------------------------------------------

type TradeSchema =
  '[ "exchange" ::: Text
   , "symbol"   ::: Text
   , "price"    ::: Double
   , "fee"      ::: Double
   , "qty"      ::: Int64
   , "currency" ::: Text
   ]

sampleCsv :: BS.ByteString
sampleCsv = BS.intercalate "\n"
  [ "exchange,symbol,price,fee,qty,currency,trader,note"
  , "IEX,AAPL,185.00,0.02,10000,USD,T1,block"
  , "IEX,AAPL,190.00,0.02,5000,USD,T2,"
  , "NASDAQ,AAPL,188.50,0.03,2000,USD,T1,retail"
  , "IEX,NVDA,140.00,0.01,9000,USD,T3,block"
  , "NYSE,NVDA,142.00,0.02,12000,USD,T2,algo"
  , "IEX,MSFT,410.00,0.05,8500,USD,T1,block"
  , "NASDAQ,MSFT,412.00,0.04,1500,USD,T4,"
  , "IEX,MSFT,415.00,0.05,3000,USD,T3,close"
  ]

sampleNdjson :: BS.ByteString
sampleNdjson = BS.intercalate "\n"
  [ "{\"exchange\":\"IEX\",\"symbol\":\"AAPL\",\"price\":185.00,\"fee\":0.02,\"qty\":10000,\"currency\":\"USD\"}"
  , "{\"exchange\":\"IEX\",\"symbol\":\"AAPL\",\"price\":190.00,\"fee\":0.02,\"qty\":5000,\"currency\":\"USD\"}"
  , "{\"exchange\":\"NASDAQ\",\"symbol\":\"AAPL\",\"price\":188.50,\"fee\":0.03,\"qty\":2000,\"currency\":\"USD\"}"
  , "{\"exchange\":\"IEX\",\"symbol\":\"NVDA\",\"price\":140.00,\"fee\":0.01,\"qty\":9000,\"currency\":\"USD\"}"
  , "{\"exchange\":\"NYSE\",\"symbol\":\"NVDA\",\"price\":142.00,\"fee\":0.02,\"qty\":12000,\"currency\":\"USD\"}"
  , "{\"exchange\":\"IEX\",\"symbol\":\"MSFT\",\"price\":410.00,\"fee\":0.05,\"qty\":8500,\"currency\":\"USD\"}"
  , "{\"exchange\":\"NASDAQ\",\"symbol\":\"MSFT\",\"price\":412.00,\"fee\":0.04,\"qty\":1500,\"currency\":\"USD\"}"
  , "{\"exchange\":\"IEX\",\"symbol\":\"MSFT\",\"price\":415.00,\"fee\":0.05,\"qty\":3000,\"currency\":\"USD\"}"
  ]

instrumentsCsv :: BS.ByteString
instrumentsCsv = BS.intercalate "\n"
  [ "symbol,sector,beta"
  , "AAPL,Tech,1.20"
  , "NVDA,Semis,1.75"
  , "MSFT,Tech,0.95"
  ]

jsonInCsv :: BS.ByteString
jsonInCsv = BS.intercalate "\n"
  [ "id,payload"
  , "1,\"{\"\"user\"\":{\"\"tier\"\":\"\"pro\"\",\"\"region\"\":\"\"US\"\"},\"\"latency_ms\"\":12.5}\""
  , "2,\"{\"\"user\"\":{\"\"tier\"\":\"\"free\"\",\"\"region\"\":\"\"EU\"\"},\"\"latency_ms\"\":48.0}\""
  , "3,\"{\"\"user\"\":{\"\"tier\"\":\"\"pro\"\",\"\"region\"\":\"\"US\"\"},\"\"latency_ms\"\":15.5}\""
  , "4,\"{\"\"user\"\":{\"\"tier\"\":\"\"pro\"\",\"\"region\"\":\"\"EU\"\"},\"\"latency_ms\"\":22.0}\""
  ]

mustRight :: Show e => String -> Either e a -> IO a
mustRight _ (Right a) = pure a
mustRight lbl (Left e) = putStrLn ("ERROR [" ++ lbl ++ "]: " ++ show e) >> exitFailure

main :: IO ()
main = do
  putStrLn "=================================================================="
  putStrLn "  talos-query: APL + Category Theory + Gradual Typing Showcase"
  putStrLn "==================================================================\n"

  ------------------------------------------------------------------------------
  -- Example 1: Lawvere Diagrammatic Composition + Gradual Typing
  --   r.exchange, r.qty, r.price are compile-time checked via TradeSchema,
  --   while (r .@ "note") accesses an undeclared column dynamically!
  ------------------------------------------------------------------------------
  let q1 = query @TradeSchema $ \r ->
        where_ (r.exchange .== "IEX" .& isPresent (r .@ "note" :: Expr TradeSchema Text))
        ≫ by r.symbol (gCount `gPair` gVwap r.price r.qty)
  r1 <- mustRight "Ex1" (runCsv q1 sampleCsv)
  putStrLn "1. Lawvere Diagrammatic + Gradual Typing (IEX trades with non-empty note):"
  print (M.toList r1)

  ------------------------------------------------------------------------------
  -- Example 2: APL Subobject / Bitmask Algebra (Multi-Slice KPIs in ONE Pass!)
  --   Define masks once as Boolean subobjects (iex, big, hi) and combine with
  --   meet (.&), difference (.\), symmetric diff (.^), popcount, & masked VWAP!
  ------------------------------------------------------------------------------
  let q2 = query @TradeSchema $ \r ->
        let iex  = r.exchange .== "IEX"
            big  = r.qty .>= 8000
            hi   = r.price .> 180.0
            notional = r.price * asDouble r.qty
        in allRows
           ≫ ( (,,,,) <$> countWhere (iex .& big)          -- +/ (iex ∧ big)
                      <*> countWhere (iex .\ big)          -- +/ (iex \ big)
                      <*> rate (iex .& hi)                 -- (+/ iex∧hi) ÷ n
                      <*> vwapWhere (iex .& big) r.price r.qty
                      <*> sumOf (indicator (iex .& big) * notional) -- APL boolean-as-0/1!
             )
  (cBoth, cIexOnly, rIexHi, vwapBigIex, indNotional) <- mustRight "Ex2" (runCsv q2 sampleCsv)
  putStrLn "\n2. APL Bitmask Subobject Algebra (5 KPIs in ONE pass, zero GROUP BY):"
  printf "   |IEX & big| = %d, |IEX \\ big| = %d, rate(IEX & >180) = %.2f\n" cBoth cIexOnly rIexHi
  printf "   VWAP(IEX & big) = %s, indicator notional = $%.2f\n" (show vwapBigIex) indNotional

  ------------------------------------------------------------------------------
  -- Example 3: Lawvere Product Pairing (&&&) & Subobject Split (partitionBy)
  --   Route high-notional vs regular trades into independent sinks in ONE pass,
  --   AND simultaneously fan-out an overall summary!
  ------------------------------------------------------------------------------
  let q3 = query @TradeSchema $ \r ->
        let bigOrder = r.price * asDouble r.qty .>= 1500000.0
        in allRows
           ≫ ( (partitionBy bigOrder
                  (count &&& sumOf (r.price * asDouble r.qty))
                  (count &&& sumOf (r.price * asDouble r.qty)))
               &&& by r.exchange gCount
             )
  ((hiStats, loStats), exchCounts) <- mustRight "Ex3" (runCsv q3 sampleCsv)
  putStrLn "\n3. Lawvere Fan-out (&&&) + Subobject Split (partitionBy) in ONE pass:"
  printf "   Big orders (>= $1.5M): %s\n   Regular orders:        %s\n   By exchange:           %s\n"
    (show hiStats) (show loStats) (show (M.toList exchCounts))

  ------------------------------------------------------------------------------
  -- Example 4: Category-Theoretic Mealy Machines (StatefulScan)
  --   Compose diffScan >>> rollingMeanScan 2 via Control.Category.(>>>), plus
  --   segmented APL running sum resetting whenever symbol changes!
  ------------------------------------------------------------------------------
  let smoothDelta :: StatefulScan Double Double
      smoothDelta = diffScan Cat.>>> rollingMeanScan 2

      q4 = query @TradeSchema $ \r ->
        where_ (r.exchange .== "IEX")
        ≫ scanDouble "smooth_dpx" r.price smoothDelta
        ≫ scanDouble "ewma_px"    r.price (ewmaScan 0.5)
        ≫ scanSegmentedDouble "seg_notional" r.symbol (r.price * asDouble r.qty) segmentedSumScan
        ≫ emitCsv
            [ "symbol"       .= r.symbol
            , "price"        .= r.price
            , "smooth_dpx"   .= colD "smooth_dpx"
            , "ewma_px"      .= colD "ewma_px"
            , "seg_notional" .= colD "seg_notional"
            ]
  r4 <- mustRight "Ex4" (runCsv q4 sampleCsv)
  putStrLn "\n4. Composed Mealy Scans (diff >>> rollingMean 2, EWMA, segmentedSum):"
  putStr (T.unpack (TE.decodeUtf8 r4))

  ------------------------------------------------------------------------------
  -- Example 5: Optic Setters with Zero-Copy Raw-Byte Pass-Through
  --   Transform price (+5%), overwrite currency, drop trader — untouched
  --   columns pass straight through as raw bytes!
  ------------------------------------------------------------------------------
  let q5 = query @TradeSchema $ \r ->
        where_ (r.exchange .== "IEX")
        ≫ overDouble "price" (* 1.05)
        ≫ setText "currency" "EUR"
        ≫ dropCol "trader"
        ≫ taking 3
        ≫ emitEditedCsv
  r5 <- mustRight "Ex5" (runCsv q5 sampleCsv)
  putStrLn "\n5. Optic Setters (overDouble + setText + dropCol, pass-through CSV):"
  putStr (T.unpack (TE.decodeUtf8 r5))

  ------------------------------------------------------------------------------
  -- Example 6: Streaming O(1) Hash-Lookup Inner Join (Prism) -> Grouped Sector Beta
  ------------------------------------------------------------------------------
  refTbl <- mustRight "RefTable" $
    buildRefTableCsv instrumentsCsv "symbol" [("sector", RefText), ("beta", RefDouble)]
  let q6 = query @TradeSchema $ \r ->
        innerJoin refTbl "symbol" [("sector", "sector"), ("beta", "beta")]
        ≫ by (colT "sector")
            ( (,,) <$> gCount
                   <*> gSum (r.price * asDouble r.qty)
                   <*> gMean (colD "beta")
            )
  r6 <- mustRight "Ex6" (runCsv q6 sampleCsv)
  putStrLn "\n6. Streaming Hash-Lookup Inner Join (trades ⋈ instruments -> by sector):"
  print (M.toList r6)

  ------------------------------------------------------------------------------
  -- Example 7: One Query, Two Formats (CSV == NDJSON) + Nested JSON-in-CSV!
  ------------------------------------------------------------------------------
  let unifiedQ = query @TradeSchema $ \r ->
        where_ (r.exchange .== "IEX" .& r.qty .>= 5000)
        ≫ by r.symbol ( (,,) <$> gCount <*> gVwap r.price r.qty <*> gRate (r.price .> 180.0) )
  resCsv    <- mustRight "Ex7 CSV"    (runCsv unifiedQ sampleCsv)
  resNdjson <- mustRight "Ex7 NDJSON" (runNdjson unifiedQ sampleNdjson)
  if resCsv /= resNdjson
    then putStrLn "MISMATCH between CSV and NDJSON!" >> exitFailure
    else pure ()

  -- Cross-format streaming: CSV -> NDJSON
  asNdjson <- mustRight "Ex7 CSV->NDJSON" $
    runCsv (query @TradeSchema $ \r ->
              where_ (r.exchange .== "IEX")
              ≫ taking 2
              ≫ emitNdjson ["sym" .= r.symbol, "notional" .= (r.price * asDouble r.qty)])
           sampleCsv

  -- Nested JSON embedded inside a CSV cell!
  let nestedQ = queryUntyped $ \_ ->
        where_ (jPath @Text ["payload", "user", "tier"] .== "pro")
        ≫ by (jPath @Text ["payload", "user", "region"])
             (gCount `gPair` gMean (jPath @Double ["payload", "latency_ms"]))
  resNested <- mustRight "Ex7 JSON-in-CSV" (runCsv nestedQ jsonInCsv)

  putStrLn "\n7. Unified CSV & NDJSON + Cross-Format Emit + Nested JSON-in-CSV:"
  printf "   CSV == NDJSON exact match: %s\n" (show (M.toList resCsv))
  putStrLn "   CSV -> NDJSON (first 2 IEX rows):"
  putStr (T.unpack (TE.decodeUtf8 asNdjson))
  printf "   JSON-in-CSV (pro tier latency by region): %s\n" (show (M.toList resNested))
