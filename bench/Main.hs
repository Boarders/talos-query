{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | Throughput benchmark for @talos-query@'s 4,096-row vectorized bitmask
-- execution engine (single-core AND multi-core parallel across @+RTS -N@).
--
-- Run with: @cabal bench talos-query-bench@
module Main (main) where

import Control.Concurrent (getNumCapabilities)
import Control.DeepSeq (NFData, force, rnf)
import Control.Exception (evaluate)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import Data.IORef (newIORef, readIORef)
import qualified Data.Map.Strict as M
import Talos.Query.Prelude
import qualified Data.Text as T
import qualified Data.Vector as V
import GHC.Clock (getMonotonicTimeNSec)
import System.Exit (exitFailure)
import Text.Printf (printf)

type TradeSchema =
  '[ "id"       ::: Int64
   , "exchange" ::: Text
   , "symbol"   ::: Text
   , "price"    ::: Double
   , "fee"      ::: Double
   , "qty"      ::: Int64
   ]

mkWideCsv :: Int -> BS.ByteString
mkWideCsv nRows = LBS.toStrict . BB.toLazyByteString $
  hdr <> go 0
  where
    hdr =
      BB.byteString
        "id,ts,region,exchange,account,desk,trader,symbol,isin,cusip,\
        \side,order_type,tif,venue,broker,price,bid,ask,spread,mid,\
        \fee,rebate,currency,qty,filled_qty,leaves_qty,status,flags,tag,note\n"
    exchanges = V.fromList ["NASDAQ", "NYSE", "BATS", "ARCA", "EDGX", "MEMX", "IEX", "MIAX"] :: V.Vector BS.ByteString
    symbols   = V.fromList ["AAPL", "NVDA", "MSFT", "GOOG", "AMZN", "META", "TSLA", "AVGO"] :: V.Vector BS.ByteString
    go !i
      | i >= nRows = mempty
      | otherwise =
          let !exch  = exchanges V.! (i `mod` 8)
              !sym   = symbols   V.! ((i * 7 + i `div` 8) `mod` 8)
              !prc   = fromIntegral (10000 + (i * 37) `mod` 50000) / 100.0 :: Double
              !qty   = fromIntegral (100 + (i * 173) `mod` 9900) :: Int64
          in BB.intDec i <> BB.char7 ','
          <> BB.intDec (1700000000 + i) <> BB.byteString ",US-EAST,"
          <> BB.byteString exch <> BB.byteString ",ACC00192,EQ-PROP,TRD42,"
          <> BB.byteString sym <> BB.byteString ",US0378331005,037833100,"
          <> BB.byteString "BUY,LIMIT,DAY,LIT,BRK9,"
          <> BB.doubleDec prc <> BB.byteString ",188.45,188.55,0.10,188.50,"
          <> BB.byteString "0.003,0.001,USD,"
          <> BB.int64Dec qty <> BB.byteString ",100,0,FILLED,0x01,alpha,standard note\n"
          <> go (i + 1)

mkNdjson :: Int -> BS.ByteString
mkNdjson nRows = LBS.toStrict . BB.toLazyByteString $ go 0
  where
    exchanges = V.fromList ["NASDAQ", "NYSE", "BATS", "ARCA", "EDGX", "MEMX", "IEX", "MIAX"] :: V.Vector BS.ByteString
    symbols   = V.fromList ["AAPL", "NVDA", "MSFT", "GOOG", "AMZN", "META", "TSLA", "AVGO"] :: V.Vector BS.ByteString
    go !i
      | i >= nRows = mempty
      | otherwise =
          let !exch = exchanges V.! (i `mod` 8)
              !sym  = symbols   V.! ((i * 7 + i `div` 8) `mod` 8)
              !prc  = fromIntegral (10000 + (i * 37) `mod` 50000) / 100.0 :: Double
              !qty  = fromIntegral (100 + (i * 173) `mod` 9900) :: Int64
          in BB.byteString "{\"id\":" <> BB.intDec i
          <> BB.byteString ",\"exchange\":\"" <> BB.byteString exch
          <> BB.byteString "\",\"symbol\":\"" <> BB.byteString sym
          <> BB.byteString "\",\"price\":" <> BB.doubleDec prc
          <> BB.byteString ",\"fee\":0.003,\"qty\":" <> BB.int64Dec qty
          <> BB.byteString "}\n"
          <> go (i + 1)

refCsv :: BS.ByteString
refCsv = BS.intercalate "\n"
  [ "symbol,sector,beta"
  , "AAPL,Tech,1.20"
  , "NVDA,Semis,1.75"
  , "MSFT,Tech,0.95"
  , "GOOG,Tech,1.10"
  , "AMZN,Retail,1.30"
  , "META,Social,1.40"
  , "TSLA,Auto,2.10"
  , "AVGO,Semis,1.35"
  ]

mustRight :: Show e => String -> Either e a -> IO a
mustRight _ (Right a) = pure a
mustRight lbl (Left e) = putStrLn ("ERROR [" ++ lbl ++ "]: " ++ show e) >> exitFailure

bench :: NFData b => String -> Int -> Int -> a -> (a -> IO b) -> IO ()
bench label byteLen iters input act = do
  ref <- newIORef input
  _ <- evaluate . force =<< (act =<< readIORef ref)
  _ <- evaluate . force =<< (act =<< readIORef ref)
  let runOnce = do
        t0 <- getMonotonicTimeNSec
        let loop 0 = pure ()
            loop !k = do
              !x <- readIORef ref
              !v <- act x
              _ <- evaluate (rnf v)
              loop (k - 1)
        loop iters
        t1 <- getMonotonicTimeNSec
        pure (fromIntegral (t1 - t0) / 1e9 :: Double)
  best <- minimum <$> sequence [runOnce, runOnce, runOnce, runOnce, runOnce]
  let mbps = (fromIntegral byteLen * fromIntegral iters) / (best * 1e6)
      ms   = (best / fromIntegral iters) * 1000.0
  printf "  %-54s %9.1f MB/s  (%6.3f ms)\n" label mbps ms

main :: IO ()
main = do
  caps <- getNumCapabilities
  let !csv80k  = mkWideCsv 80000
      !len80k  = BS.length csv80k
      !csv320k = mkWideCsv 320000
      !len320k = BS.length csv320k
      !ndj40k  = mkNdjson 40000
      !lenNdj  = BS.length ndj40k

  refTbl <- mustRight "Ref" $
    buildRefTableCsv refCsv "symbol" [("sector", RefText), ("beta", RefDouble)]

  printf "talos-query vectorized bitmask benchmark (pure Haskell +simd, %d CPU caps)\n" caps
  printf "Datasets: 80k wide CSV = %.2f MB | 320k wide CSV = %.2f MB | 40k NDJSON = %.2f MB\n\n"
    (fromIntegral len80k  / 1e6 :: Double)
    (fromIntegral len320k / 1e6 :: Double)
    (fromIntegral lenNdj  / 1e6 :: Double)

  let qSelective = query @TradeSchema $ \r ->
        where_ (r.exchange .== "IEX" .& r.qty .>= 8000)
        ≫ (count &&& sumInt64Of r.qty &&& meanOf (r.price - r.fee))

      qAplMasks = query @TradeSchema $ \r ->
        let iex = r.exchange .== "IEX"
            big = r.qty .>= 8000
            hi  = r.price .> 300.0
        in allRows
           ≫ ( (,,,) <$> countWhere (iex .& big)
                     <*> countWhere (iex .\ big)
                     <*> vwapWhere (iex .& big) r.price r.qty
                     <*> rate (iex .& hi)
             )

      qGroupVwap = query @TradeSchema $ \r ->
        where_ (r.qty .>= 5000)
        ≫ by r.exchange ( (,,) <$> gCount <*> gVwap r.price r.qty <*> gRate (r.price .> 300.0) )

      qJoinGroup = query @TradeSchema $ \r ->
        where_ (r.exchange .== "IEX")
        ≫ innerJoin refTbl "symbol" [("sector", "sector")]
        ≫ by (colT "sector") (gCount `gPair` gVwap r.price r.qty)

      qScan = query @TradeSchema $ \r ->
        where_ (r.exchange .== "IEX")
        ≫ scanDouble "ewma" r.price (ewmaScan 0.1)
        ≫ scanDouble "rm20" r.price (rollingMeanScan 20)
        ≫ (meanOf (colD "ewma") &&& maxOf (colD "rm20"))

  -- Verify sequential == parallel agreement first (exact Ints, 1e-11 for IEEE-754 sums)!
  (c1s, (q1s, Just m1s)) <- mustRight "s1" (runCsv qSelective csv80k)
  (c1p, (q1p, Just m1p)) <- mustRight "p1" =<< runCsvParallel qSelective csv80k
  s3 <- mustRight "s3" (runCsv qGroupVwap csv80k)
  p3 <- mustRight "p3" =<< runCsvParallel qGroupVwap csv80k
  let closeD a b = abs (a - b) <= 1e-10 * max 1.0 (abs a)
      grpOk = M.keys s3 == M.keys p3 && all (\k ->
        case (s3 M.! k, p3 M.! k) of
          ((cs, Just vs, rs), (cp, Just vp, rp)) -> cs == cp && closeD vs vp && closeD rs rp
          _                                      -> False) (M.keys s3)
  if c1s /= c1p || q1s /= q1p || not (closeD m1s m1p) || not grpOk
    then putStrLn ("PARALLEL MISMATCH: " ++ show ((c1s, q1s, m1s), (c1p, q1p, m1p))) >> exitFailure
    else pure ()

  putStrLn "=== Single-Core Vectorized Bitmask Engine (4,096-row batches, 80k rows / 30 cols) ==="
  bench "1. Selective Bitmask Pushdown (IEX & qty>=8000)"         len80k 10 csv80k (mustRight "b1" . runCsv qSelective)
  bench "2. APL Multi-Mask Pivot KPIs (4 masks, 1 pass)"         len80k 10 csv80k (mustRight "b2" . runCsv qAplMasks)
  bench "3. Raw-Byte Hash GROUP BY exchange + VWAP + rate"       len80k 10 csv80k (mustRight "b3" . runCsv qGroupVwap)
  bench "4. Streaming Hash Join (trades ⋈ instruments) + GROUP"  len80k 10 csv80k (mustRight "b4" . runCsv qJoinGroup)
  bench "5. Stateful Mealy Scans (EWMA + RollingMean 20)"        len80k 10 csv80k (mustRight "b5" . runCsv qScan)

  printf "\n=== Multi-Core Parallel Bitmask Engine (%d caps, 320k rows / 30 cols, %.1f MB) ===\n"
    caps (fromIntegral len320k / 1e6 :: Double)
  bench "1p. Parallel Selective Pushdown (IEX & qty>=8000)"      len320k 5 csv320k (\x -> mustRight "p1" =<< runCsvParallel qSelective x)
  bench "2p. Parallel APL Multi-Mask Pivot KPIs (4 masks)"       len320k 5 csv320k (\x -> mustRight "p2" =<< runCsvParallel qAplMasks x)
  bench "3p. Parallel Raw-Byte Hash GROUP BY + VWAP + rate"      len320k 5 csv320k (\x -> mustRight "p3" =<< runCsvParallel qGroupVwap x)
  bench "4p. Parallel Hash Join + GROUP BY sector"               len320k 5 csv320k (\x -> mustRight "p4" =<< runCsvParallel qJoinGroup x)

  putStrLn "\n=== Unified NDJSON Engine (exact same Query over talos JSON, 40k docs) ==="
  bench "N1. NDJSON Selective Pushdown (IEX & qty>=8000)"        lenNdj 5 ndj40k (mustRight "n1" . runNdjson qSelective)
  bench "N2. NDJSON Raw-Byte Hash GROUP BY + VWAP + rate"        lenNdj 5 ndj40k (mustRight "n2" . runNdjson qGroupVwap)
