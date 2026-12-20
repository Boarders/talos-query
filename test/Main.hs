{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

module Main (main) where

import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import Data.IORef (modifyIORef', newIORef, readIORef)
import qualified Data.Map.Strict as M
import qualified Data.Text as T
import qualified Data.Vector.Primitive as VP
import Hedgehog hiding (diff)
import qualified Hedgehog.Gen as Gen
import qualified Hedgehog.Range as Range
import System.IO (IOMode(..), withBinaryFile)
import Talos.Query.Prelude
import Test.Tasty
import Test.Tasty.Hedgehog (testProperty)
import Test.Tasty.HUnit (assertBool, assertEqual, testCase)

type RowS =
  '[ "exchange" ::: Text
   , "symbol"   ::: Text
   , "price"    ::: Double
   , "qty"      ::: Int64
   ]

type InstS =
  '[ "symbol" ::: Text
   , "sector" ::: Text
   , "beta"   ::: Double
   ]

type FootnoteS =
  '[ "author"     ::: Text
   , "unreliable" ::: Bool
   , "depth"      ::: Int64
   ]

type CorridorS =
  '[ "hallway"     ::: Text
   , "interior_ft" ::: Double
   , "exterior_ft" ::: Double
   , "temp_c"      ::: Double
   , "footnote"    ::: Json FootnoteS
   ]

--------------------------------------------------------------------------------
-- 1. Bitmask Algebra & APL Primitives Oracle Properties
--------------------------------------------------------------------------------

prop_maskBooleanLaws :: Property
prop_maskBooleanLaws = property $ do
  n  <- forAll $ Gen.choice
          [ Gen.element [0, 1, 2, 63, 64, 65, 127, 128, 129, 4095, 4096]
          , Gen.int (Range.linear 0 300)
          ]
  b1 <- forAll $ Gen.list (Range.singleton n) Gen.bool
  b2 <- forAll $ Gen.list (Range.singleton n) Gen.bool
  let m1 = maskFromList b1
      m2 = maskFromList b2
  -- Exact round-trip & count
  maskToList m1 === b1
  maskCount m1 === length (filter id b1)
  -- Shared Boolean lattice class (Unicode ∧/∨/∖ + neg)
  maskToList (m1 ∧ m2)   === zipWith (&&) b1 b2
  maskToList (m1 ∨ m2)   === zipWith (||) b1 b2
  maskToList (m1 .^ m2)  === zipWith (/=) b1 b2
  maskToList (m1 ∖ m2)   === zipWith (\x y -> x && not y) b1 b2
  maskToList (neg m1)    === map not b1
  -- De Morgan's law
  neg (m1 ∧ m2) === (neg m1 ∨ neg m2)
  neg (m1 ∨ m2) === (neg m1 ∧ neg m2)
  -- APL where (⍸)
  VP.toList (maskWhere m1) === [i | (i, True) <- zip [0..] b1]

prop_maskCompressAndReductions :: Property
prop_maskCompressAndReductions = property $ do
  n  <- forAll $ Gen.int (Range.linear 0 260)
  bs <- forAll $ Gen.list (Range.singleton n) Gen.bool
  xs <- forAll $ Gen.list (Range.singleton n) (Gen.double (Range.linearFrac (-100) 100))
  qs <- forAll $ Gen.list (Range.singleton n) (Gen.int64 (Range.linear 1 1000))
  let m  = maskFromList bs
      vx = VP.fromList xs
      vq = VP.fromList qs
      activeX = [x | (True, x) <- zip bs xs]
      activeQ = [q | (True, q) <- zip bs qs]
  VP.toList (maskCompressPrim m vx) === activeX
  maskSumInt64 m vq === sum activeQ
  let diffSum = abs (maskSumDouble m vx - sum activeX)
  assert (diffSum <= 1e-9 * max 1.0 (sum (map abs activeX)))
  let expectedDot = sum [x * fromIntegral q | (True, x, q) <- zip3 bs xs qs]
      diffDot     = abs (maskDotDoubleInt64 m vx vq - expectedDot)
  assert (diffDot <= 1e-8 * max 1.0 (abs expectedDot))

--------------------------------------------------------------------------------
-- 2. Unified CSV == Parallel CSV == NDJSON == Reference Oracle (v2 DSL)
--------------------------------------------------------------------------------

mkPairInputs :: [(Text, Text, Double, Int64)] -> (BS.ByteString, BS.ByteString)
mkPairInputs rows =
  let csvB = BB.byteString "exchange,symbol,price,qty\n"
          <> foldMap (\(e, s, p, q) ->
               BB.stringUtf8 (T.unpack e) <> BB.char7 ','
               <> BB.stringUtf8 (T.unpack s) <> BB.char7 ','
               <> BB.doubleDec p <> BB.char7 ','
               <> BB.int64Dec q <> BB.char7 '\n') rows
      ndjB = foldMap (\(e, s, p, q) ->
               BB.byteString "{\"exchange\":\"" <> BB.stringUtf8 (T.unpack e)
               <> BB.byteString "\",\"symbol\":\"" <> BB.stringUtf8 (T.unpack s)
               <> BB.byteString "\",\"price\":" <> BB.doubleDec p
               <> BB.byteString ",\"qty\":" <> BB.int64Dec q
               <> BB.byteString "}\n") rows
  in (LBS.toStrict (BB.toLazyByteString csvB), LBS.toStrict (BB.toLazyByteString ndjB))

prop_csvNdjsonAndOracleAgree :: Property
prop_csvNdjsonAndOracleAgree = property $ do
  n <- forAll $ Gen.int (Range.linear 1 250)
  rows <- forAll $ Gen.list (Range.singleton n) $ do
    e <- Gen.element ["IEX", "NASDAQ", "NYSE", "BATS"]
    s <- Gen.element ["AAPL", "NVDA", "MSFT", "GOOG"]
    p <- (\k -> fromIntegral k / 10.0) <$> Gen.int (Range.linear 100 5000)
    q <- Gen.int64 (Range.linear 100 10000)
    pure (e, s, p, q)
  let (csvBS, ndjBS) = mkPairInputs rows
      q = from @RowS
        ≫ keep (#exchange `oneOf` ["IEX", "NYSE"] ∧ #qty .>= 3000)
        ≫ ( (count &&& sumInt64Of #qty &&& rate (#price .> 200.0))
            &&& by #symbol (count &&& sumInt64Of #qty)
          )
      filteredRef = [(e, s, p, q') | (e, s, p, q') <- rows, e `elem` ["IEX", "NYSE"], q' >= 3000]
      refCnt = length filteredRef
      refQty = sum [q' | (_, _, _, q') <- filteredRef]
      refRate = if refCnt == 0 then 0.0 else fromIntegral (length [() | (_, _, p, _) <- filteredRef, p > 200.0]) / fromIntegral refCnt
      refGrp = M.fromListWith (\(c1, q1) (c2, q2) -> (c1 + c2, q1 + q2))
                 [(s, (1, q')) | (_, s, _, q') <- filteredRef]
      expected = ((refCnt, (refQty, refRate)), refGrp)
  rCsv <- evalIO (run (csvBytes csvBS) q)
  rNdj <- evalIO (run (ndjsonBytes ndjBS) q)
  rCsv === Right expected
  rNdj === Right expected

prop_parallelMatchesSequential :: Property
prop_parallelMatchesSequential = withTests 10 $ property $ do
  let mkRow i =
        let e = ["IEX", "NASDAQ", "NYSE", "BATS"] !! (i `mod` 4)
            s = ["AAPL", "NVDA", "MSFT", "GOOG"] !! ((i * 3) `mod` 4)
            p = fromIntegral (1000 + (i * 17) `mod` 4000) / 10.0 :: Double
            qty = fromIntegral (100 + (i * 97) `mod` 9900) :: Int64
        in (e, s, p, qty)
      (csvBS, _) = mkPairInputs (map mkRow [0 .. 14999])
      q = from @RowS
        ≫ keep (#exchange .== "IEX" ∧ #qty .>= 5000)
        ≫ ( (count &&& sumInt64Of #qty &&& mean #price)
            &&& by #symbol (count &&& sumInt64Of #qty)
          )
  seqRes <- evalIO (run (csvBytes csvBS) q)
  parRes <- evalIO (run (csvPar   csvBS) q)
  parRes === seqRes

prop_fastProjMatchesFullConfig :: Property
prop_fastProjMatchesFullConfig = property $ do
  n <- forAll $ Gen.int (Range.linear 1 300)
  bsz <- forAll $ Gen.element [64, 128, 512, 4096]
  rows <- forAll $ Gen.list (Range.singleton n) $ do
    e <- Gen.element ["IEX", "NASDAQ", "NYSE", "BATS"]
    s <- Gen.element ["AAPL", "NVDA", "MSFT", "GOOG"]
    p <- (\k -> fromIntegral k / 100.0) <$> Gen.int (Range.linear 100 50000)
    q <- Gen.int64 (Range.linear (-1000) 10000)
    pure (e, s, p, q)
  let (csvBS, _) = mkPairInputs rows
      q = from @RowS
        ≫ keep (#exchange .== "IEX" ∧ #qty .>= 0)
        ≫ ( (count &&& sumInt64Of #qty &&& mean #price)
            &&& by #symbol (count &&& sumOf #price)
          )
      cfgFast   = defaultRunConfig { rcProjectedFastPath = True,  rcMinFastPathBytes = 0, rcBatchSize = bsz }
      cfgFull   = defaultRunConfig { rcProjectedFastPath = False, rcBatchSize = bsz }
      cfgSmallB = defaultRunConfig { rcProjectedFastPath = True,  rcMinFastPathBytes = 0, rcBatchSize = 64 }
  rFast <- evalIO (runWith cfgFast (csvBytes csvBS) q)
  rFull <- evalIO (runWith cfgFull (csvBytes csvBS) q)
  -- At the same batch size, projected SIMD fast path must match full RFC 4180 bit-for-bit
  -- (including exact IEEE-754 Double parsing & summation order!).
  rFast === rFull
  -- Across different batch sizes, exact integer counts & sums must match bit-for-bit.
  let qExact = from @RowS ≫ keep (#exchange .== "IEX" ∧ #qty .>= 0) ≫ by #symbol (count &&& sumInt64Of #qty)
  rE1 <- evalIO (runWith cfgFast   (csvBytes csvBS) qExact)
  rE2 <- evalIO (runWith cfgSmallB (csvBytes csvBS) qExact)
  rE1 === rE2

--------------------------------------------------------------------------------
-- 3. v2 DSL Feature Tests (Scans, Split, Masked Setters, Joins, Zoom, SinkM)
--------------------------------------------------------------------------------

unitTests :: TestTree
unitTests = testGroup "Unit Tests (v2 DSL: Scans, Split, Masked Setters, Joins, Zoom, SinkM)"
  [ testCase "Fused Mealy scan (⨟) & segmented scan across boundaries" $ do
      let xs = [10.0, 15.0, 12.0, 20.0, 25.0] :: [Double]
          out = runScanList (diff >>> runSum) xs
      assertEqual "diff >>> runSum" [0.0, 5.0, 2.0, 10.0, 15.0] out

      let csvBS = "exchange,symbol,price,qty\nIEX,AAPL,10,1\nIEX,AAPL,14,1\nIEX,NVDA,100,1\nIEX,NVDA,120,1\n"
          q = from @RowS
            ≫ #newSym ≔ #symbol ⨟ changed
            ≫ #dPx    ≔ #price  ⨟ diff ⨟ rollingMean 2
            ≫ #segSum ≔ #price  ⨟ segmented #newSym runSum
            ≫ (vectorDouble #segSum &&& vectorDouble #dPx)
      case runCsv q csvBS of
        Left e -> assertBool (show e) False
        Right (segV, _) ->
          assertEqual "segmented runSum resets at NVDA" [10.0, 24.0, 100.0, 220.0] (VP.toList segV)

  , testCase "taking & dropping short-circuit accurately across batch boundaries" $ do
      let rows = [(if even i then "IEX" else "NYSE", "AAPL", fromIntegral i, 100) | i <- [0 :: Int .. 5000]]
          (csvBS, _) = mkPairInputs rows
          q = from @RowS
            ≫ keep (#exchange .== "IEX")
            ≫ dropping 10
            ≫ taking 5
            ≫ vectorDouble #price
      case runCsv q csvBS of
        Left e  -> assertBool (show e) False
        Right v -> assertEqual "dropped 10, took 5" [20.0, 22.0, 24.0, 26.0, 28.0] (VP.toList v)

  , testCase "Unified split & ↓ inside `by` (fast dense GroupAgg path!)" $ do
      let csvBS = "exchange,symbol,price,qty\nIEX,AAPL,100,10\nIEX,AAPL,200,50\nNYSE,AAPL,300,20\nIEX,NVDA,400,5\n"
          q = from @RowS
            ≫ mask #iex (#exchange .== "IEX")
            ≫ mask #big (#qty .>= 20)
            ≫ by #symbol (split (#iex ∧ #big) (count &&& sumOf #price))
      assertEqual "split inside by"
        (Right (M.fromList [("AAPL", ((1, 200.0), (2, 400.0))), ("NVDA", ((0, 0.0), (1, 400.0)))]))
        (runCsv q csvBS)

  , testCase "Conditional masked optic setters (#iex ↓ (#price %~ ...)) + omit + emitCsvAll" $ do
      let csvBS = "exchange,symbol,price,qty\nIEX,AAPL,100.0,10\nNYSE,NVDA,200.0,20\n"
          q = from @RowS
            ≫ mask #iex (#exchange .== "IEX")
            ≫ amend
                [ #iex ↓ (#price %~ (* 1.5))
                , #iex ↓ (#exchange .~ "LIT")
                ]
            ≫ omit #qty
            ≫ omit #iex
            ≫ emitCsvAll
      case runCsv q csvBS of
        Left e    -> assertBool (show e) False
        Right out -> do
          let checkQ = fromAny ≫ (vectorText (text #exchange) &&& vectorDouble (double #price))
          assertEqual "only IEX row modified, NYSE untouched"
            (Right (["LIT", "NYSE"], [150.0, 200.0]))
            ((\(ex, px) -> (foldr (:) [] ex, VP.toList px)) <$> runCsv checkQ out)

  , testCase "Schema-typed joins (indexCsv, ⋈, ⟕, enrichWith) & hash-set (∈)" $ do
      let trades = "exchange,symbol,price,qty\nIEX,AAPL,100,10\nIEX,UNKNOWN,50,5\nIEX,NVDA,200,20\n"
          refCsv = "symbol,sector,beta\nAAPL,Tech,1.2\nNVDA,Semis,1.75\n"
      case (indexCsv @InstS #symbol refCsv, indexKeysCsv #symbol refCsv) of
        (Right rt, Right ks) -> do
          let qInSet = from @RowS ≫ (countWhere (#symbol ∈ ks) &&& countWhere (neg (#symbol ∈ ks)))
              qInner = from @RowS ≫ #symbol ⋈ rt ≫ by #sector (count &&& mean #beta)
              qPick  = from @RowS ≫ enrichWith #symbol rt (pickAs #sector #sec) ≫ countBy #sec
              qLeft  = from @RowS ≫ #symbol ⟕ rt ≫ (count &&& countWhere (has #sector))
          assertEqual "∈ KeySet" (Right (2, 1)) (runCsv qInSet trades)
          assertEqual "⋈ inner join"
            (Right (M.fromList [("Semis", (1, Just 1.75)), ("Tech", (1, Just 1.2))]))
            (runCsv qInner trades)
          assertEqual "enrichWith pickAs"
            (Right (M.fromList [("Semis", 1), ("Tech", 1)]))
            (runCsv qPick trades)
          assertEqual "⟕ left join" (Right (3, 2)) (runCsv qLeft trades)
        err -> assertBool ("Index failed: " ++ show err) False

  , testCase "Nested JSON path stepping (.:) & `zoom` lens" $ do
      let ndj = BS.intercalate "\n"
            [ "{\"hallway\":\"Five\",\"interior_ft\":28.04,\"exterior_ft\":28.0,\"temp_c\":9.0,\"footnote\":{\"author\":\"Zampano\",\"unreliable\":false,\"depth\":2}}"
            , "{\"hallway\":\"Stair\",\"interior_ft\":198.0,\"exterior_ft\":28.0,\"temp_c\":-6.0,\"footnote\":{\"author\":\"Truant\",\"unreliable\":true,\"depth\":4}}"
            , "{\"hallway\":\"Hall\",\"interior_ft\":610.0,\"exterior_ft\":28.0,\"temp_c\":-11.0,\"footnote\":{\"author\":\"Zampano\",\"unreliable\":false,\"depth\":5}}"
            ]
          qStep = from @CorridorS
            ≫ keep (#interior_ft .> #exterior_ft ∧ neg (#footnote .: #unreliable))
            ≫ by (#footnote .: #author) count
          qZoom = from @CorridorS
            ≫ zoom #footnote (keep (#depth .>= 4) ≫ by #author count)
      assertEqual "(.:) path step + col-vs-col" (Right (M.fromList [("Zampano", 2)])) (runNdjson qStep ndj)
      assertEqual "zoom #footnote" (Right (M.fromList [("Truant", 1), ("Zampano", 1)])) (runNdjson qZoom ndj)

  , testCase "Batch-effectful StageM/SinkM (`tapBatchM` + `writeCsvHandle` + `runM`)" $ do
      let csvBS = "exchange,symbol,price,qty\nIEX,AAPL,100,10\nNYSE,NVDA,200,20\nIEX,MSFT,300,30\n"
      ref <- newIORef (0 :: Int)
      let tmpPath = "/tmp/talos_query_v2_test_out.csv"
      nWritten <- withBinaryFile tmpPath WriteMode $ \h -> do
        let qm :: QueryM IO RowS Int
            qm = from @RowS
              ≫ keep (#exchange .== "IEX")
              ≫ tapBatchM (\bf -> modifyIORef' ref (+ maskCount (bfActive bf)))
              ≫ writeCsvHandle h [#symbol `as` "sym", #price]
        runM (csvBytes csvBS) qm
      tapped <- readIORef ref
      assertEqual "written rows" (Right 2) nWritten
      assertEqual "tapped rows" 2 tapped
      outBytes <- BS.readFile tmpPath
      let checkQ = fromAny ≫ (count &&& sumOf (double #price))
      assertEqual "re-read streamed file" (Right (2, 400.0)) (runCsv checkQ outBytes)

  , testCase "RunConfig tuning + csvFile fast path, quote handoff & taking short-circuit" $ do
      let rows = [(if even i then "IEX" else "NYSE", "AAPL", fromIntegral i + 0.5, fromIntegral i) | i <- [0 :: Int .. 4000]]
          (plainBS, _) = mkPairInputs rows
          -- Quoted row appended after >64 KiB of quote-free rows to force mid-file handoff!
          quotedBS = plainBS <> "\"IEX\",\"AAPL\",999.5,4001\n"
          plainPath  = "/tmp/talos_query_cfg_plain.csv"
          quotedPath = "/tmp/talos_query_cfg_quoted.csv"
      BS.writeFile plainPath plainBS
      BS.writeFile quotedPath quotedBS
      let q = from @RowS ≫ keep (#exchange .== "IEX") ≫ (count &&& sumInt64Of #qty)
          qTake = from @RowS ≫ keep (#exchange .== "IEX") ≫ taking 5 ≫ vectorDouble #price
          cfgFile = defaultRunConfig { rcFileChunkBytes = 65536, rcBatchSize = 128 }
          cfgPar2 = defaultRunConfig { rcMaxThreads = Just 2, rcMinParallelBytes = 1024 }
      rPlain  <- runWith cfgFile (csvFile plainPath) q
      rQuoted <- runWith cfgFile (csvFile quotedPath) q
      rTake   <- runWith cfgFile (csvFile plainPath) qTake
      rPar2   <- runWith cfgPar2 (csvPar plainBS) q
      rMem    <- run (csvBytes plainBS) q
      rMemQ   <- run (csvBytes quotedBS) q
      assertEqual "csvFile fast path matches in-memory" rMem rPlain
      assertEqual "csvFile quote handoff matches in-memory" rMemQ rQuoted
      assertEqual "csvPar rcMaxThreads=2 matches sequential" rMem rPar2
      case rTake of
        Left e  -> assertBool (show e) False
        Right v -> assertEqual "csvFile taking 5 short-circuit" [0.5, 2.5, 4.5, 6.5, 8.5] (VP.toList v)
  ]

main :: IO ()
main = defaultMain $ testGroup "talos-query v2 test suite"
  [ testGroup "Hedgehog Bitmask & Cross-Format Properties"
      [ testProperty "Bitmask Boolean lattice (∧/∨/∖/neg) & APL where (⍸) laws" prop_maskBooleanLaws
      , testProperty "Bitmask compress (/) & masked sum/dot reductions match oracle" prop_maskCompressAndReductions
      , testProperty "Unified CSV == NDJSON == Haskell reference oracle" prop_csvNdjsonAndOracleAgree
      , testProperty "Multi-core parallel CSV matches sequential exactly" prop_parallelMatchesSequential
      , testProperty "RunConfig projected SIMD fast path matches full RFC 4180 across batch sizes" prop_fastProjMatchesFullConfig
      ]
  , unitTests
  ]
