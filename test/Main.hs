{-# LANGUAGE DataKinds #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

module Main (main) where

import qualified Control.Category as Cat
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import qualified Data.Map.Strict as M
import Talos.Query.Prelude
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import Hedgehog
import qualified Hedgehog.Gen as Gen
import qualified Hedgehog.Range as Range
import Test.Tasty
import Test.Tasty.Hedgehog (testProperty)
import Test.Tasty.HUnit (assertBool, assertEqual, testCase)

type RowS =
  '[ "exchange" ::: Text
   , "symbol"   ::: Text
   , "price"    ::: Double
   , "qty"      ::: Int64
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
  -- Subobject Boolean algebra
  maskToList (maskAnd m1 m2)    === zipWith (&&) b1 b2
  maskToList (maskOr m1 m2)     === zipWith (||) b1 b2
  maskToList (maskXor m1 m2)    === zipWith (/=) b1 b2
  maskToList (maskAndNot m1 m2) === zipWith (\x y -> x && not y) b1 b2
  maskToList (maskNot m1)       === map not b1
  -- De Morgan's law
  maskNot (maskAnd m1 m2) === maskOr (maskNot m1) (maskNot m2)
  maskNot (maskOr m1 m2)  === maskAnd (maskNot m1) (maskNot m2)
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
-- 2. Unified CSV == Parallel CSV == NDJSON == Reference Oracle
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
      q = query @RowS $ \r ->
        where_ (r.exchange `oneOf` ["IEX", "NYSE"] .& r.qty .>= 3000)
        ≫ ( (count &&& sumInt64Of r.qty &&& rate (r.price .> 200.0))
            &&& by r.symbol (gCount `gPair` gSumInt64 r.qty)
          )
      filteredRef = [(e, s, p, q') | (e, s, p, q') <- rows, e `elem` ["IEX", "NYSE"], q' >= 3000]
      refCnt = length filteredRef
      refQty = sum [q' | (_, _, _, q') <- filteredRef]
      refRate = if refCnt == 0 then 0.0 else fromIntegral (length [() | (_, _, p, _) <- filteredRef, p > 200.0]) / fromIntegral refCnt
      refGrp = M.fromListWith (\(c1, q1) (c2, q2) -> (c1 + c2, q1 + q2))
                 [(s, (1, q')) | (_, s, _, q') <- filteredRef]
      expected = ((refCnt, (refQty, refRate)), refGrp)
  runCsv q csvBS === Right expected
  runNdjson q ndjBS === Right expected

prop_parallelMatchesSequential :: Property
prop_parallelMatchesSequential = withTests 10 $ property $ do
  -- Build > 300 KB CSV so runCsvParallel actually exercises multi-core chunking
  let mkRow i =
        let e = ["IEX", "NASDAQ", "NYSE", "BATS"] !! (i `mod` 4)
            s = ["AAPL", "NVDA", "MSFT", "GOOG"] !! ((i * 3) `mod` 4)
            p = fromIntegral (1000 + (i * 17) `mod` 4000) / 10.0 :: Double
            qty = fromIntegral (100 + (i * 97) `mod` 9900) :: Int64
        in (e, s, p, qty)
      (csvBS, _) = mkPairInputs (map mkRow [0 .. 14999])
      q = query @RowS $ \r ->
        where_ (r.exchange .== "IEX" .& r.qty .>= 5000)
        ≫ ( (count &&& sumInt64Of r.qty &&& meanOf r.price)
            &&& by r.symbol (gCount `gPair` gSumInt64 r.qty)
          )
  seqRes <- pure (runCsv q csvBS)
  parRes <- evalIO (runCsvParallel q csvBS)
  parRes === seqRes

--------------------------------------------------------------------------------
-- 3. Scans, Setters, Joins, Taking/Dropping Unit Tests
--------------------------------------------------------------------------------

unitTests :: TestTree
unitTests = testGroup "Unit Tests (Scans, Setters, Joins, Windowing)"
  [ testCase "StatefulScan Category composition (diff >>> runningSum) recovers offset series" $ do
      let xs = [10.0, 15.0, 12.0, 20.0, 25.0] :: [Double]
          -- diff produces [0, 5, -3, 8, 5], runningSum produces [0, 5, 2, 10, 15] == x - x0
          out = runScanList (diffScan Cat.>>> runningSum) xs
      assertEqual "diff >>> runningSum" [0.0, 5.0, 2.0, 10.0, 15.0] out

  , testCase "taking & dropping short-circuit accurately across batch boundaries" $ do
      let rows = [(if even i then "IEX" else "NYSE", "AAPL", fromIntegral i, 100) | i <- [0 :: Int .. 5000]]
          (csvBS, _) = mkPairInputs rows
          q = query @RowS $ \r ->
            where_ (r.exchange .== "IEX")
            ≫ dropping 10
            ≫ taking 5
            ≫ vectorDouble r.price
      case runCsv q csvBS of
        Left e  -> assertBool (show e) False
        Right v -> assertEqual "dropped 10, took 5" [20.0, 22.0, 24.0, 26.0, 28.0] (VP.toList v)

  , testCase "Optic setters (overDouble, setText, dropCol) + emitEditedCsv round-trip" $ do
      let csvBS = "exchange,symbol,price,qty\nIEX,AAPL,100.0,10\nNYSE,NVDA,200.0,20\n"
          q = query @RowS $ \r ->
            where_ (r.exchange .== "IEX")
            ≫ overDouble "price" (* 1.5)
            ≫ setText "exchange" "LIT"
            ≫ dropCol "qty"
            ≫ emitEditedCsv
      case runCsv q csvBS of
        Left e    -> assertBool (show e) False
        Right out -> do
          -- Re-query the emitted CSV!
          let checkQ = queryUntyped $ \_ -> allRows ≫ (firstText #exchange &&& firstDouble #price)
          assertEqual "re-read edited CSV" (Right (Just "LIT", Just 150.0)) (runCsv checkQ out)

  , testCase "Hash-lookup innerJoin, leftJoin & semiJoin match expected semantics" $ do
      let trades = "exchange,symbol,price,qty\nIEX,AAPL,100,10\nIEX,UNKNOWN,50,5\nIEX,NVDA,200,20\n"
          refCsv = "symbol,sector\nAAPL,Tech\nNVDA,Semis\n"
      case buildRefTableCsv refCsv "symbol" [("sector", RefText)] of
        Left e -> assertBool (show e) False
        Right rt -> do
          let qSemi  = query @RowS $ \_ -> semiJoin rt "symbol" ≫ count
              qAnti  = query @RowS $ \_ -> antiJoin rt "symbol" ≫ count
              qInner = query @RowS $ \_ ->
                innerJoin rt "symbol" [("sector", "sector")]
                ≫ by (colT "sector") gCount
              qLeft  = query @RowS $ \_ ->
                leftJoin rt "symbol" [("sector", "sector")]
                ≫ (count &&& countWhere (isPresent (colOptT "sector")))
          assertEqual "semiJoin"  (Right 2) (runCsv qSemi trades)
          assertEqual "antiJoin"  (Right 1) (runCsv qAnti trades)
          assertEqual "innerJoin" (Right (M.fromList [("Semis", 1), ("Tech", 1)])) (runCsv qInner trades)
          assertEqual "leftJoin"  (Right (3, 2)) (runCsv qLeft trades)
  ]

main :: IO ()
main = defaultMain $ testGroup "talos-query test suite"
  [ testGroup "Hedgehog Bitmask & Cross-Format Properties"
      [ testProperty "Bitmask Boolean algebra & APL where (⍸) laws" prop_maskBooleanLaws
      , testProperty "Bitmask compress (/) & masked sum/dot reductions match oracle" prop_maskCompressAndReductions
      , testProperty "Unified CSV == NDJSON == Haskell reference oracle" prop_csvNdjsonAndOracleAgree
      , testProperty "Multi-core parallel CSV matches sequential exactly" prop_parallelMatchesSequential
      ]
  , unitTests
  ]
