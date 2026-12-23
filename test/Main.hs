{-# LANGUAGE DataKinds #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

module Main (main) where

import qualified Control.Category as Cat
import Control.Exception (IOException, SomeException, try, throwIO)
import Control.Monad (forM_, replicateM_)
import Control.Monad.Trans.Except (ExceptT, runExceptT, throwE)
import qualified Data.Aeson as Aeson
import qualified Data.Aeson.KeyMap as KM
import Data.Bits (shiftR, xor)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import qualified Data.Csv as Cassava
import qualified Data.HashMap.Strict as HM
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.List (sortBy)
import qualified Data.Map.Strict as M
import Data.Ord (Down(..))
import qualified Data.Talos.Error as JsonE
import qualified Data.Talos.Csv.Error as CsvE
import qualified Data.Talos.Csv.Options as COpts
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import Data.Word (Word64)
import Hedgehog hiding (diff)
import qualified Hedgehog.Gen as Gen
import qualified Hedgehog.Range as Range
import System.Directory (doesDirectoryExist, listDirectory)
import System.IO (hClose)
import System.IO.Temp (withSystemTempFile)
import Talos.Query.Batch (evalEqTextMask, readColDouble, readColText)
import Talos.Query.Prelude
import Test.Tasty
import Test.Tasty.Hedgehog (testProperty)
import Test.Tasty.HUnit (assertBool, assertEqual, testCase)

type ExprRowS =
  '[ "grp" ::: Text
   , "tag" ::: Text
   , "x"   ::: Double
   , "y"   ::: Double
   , "n"   ::: Int64
   ]

data CassavaExprRow = CassavaExprRow
  { cerGrp :: !T.Text
  , cerTag :: !T.Text
  , cerX   :: !Double
  , cerY   :: !Double
  , cerN   :: !Int64
  } deriving (Show, Eq)

instance Cassava.FromNamedRecord CassavaExprRow where
  parseNamedRecord r =
    CassavaExprRow <$> r Cassava..: "grp" <*> r Cassava..: "tag" <*> r Cassava..: "x" <*> r Cassava..: "y" <*> r Cassava..: "n"

data RandPred
  = PEqGrp !T.Text
  | PGtD !RandDExpr !RandDExpr
  | PLtN !Int64
  | PAnd !RandPred !RandPred
  | POr  !RandPred !RandPred
  | PNot !RandPred
  deriving (Show, Eq)

data RandDExpr
  = RX
  | RY
  | RN
  | RLit !Double
  | RAdd !RandDExpr !RandDExpr
  | RSub !RandDExpr !RandDExpr
  | RMul !RandDExpr !RandDExpr
  | RAbs !RandDExpr
  | RNeg !RandDExpr
  | RIf  !RandPred !RandDExpr !RandDExpr
  deriving (Show, Eq)

genRandDExpr :: Int -> Gen RandDExpr
genRandDExpr 0 = Gen.choice
  [ pure RX
  , pure RY
  , pure RN
  , RLit . (\k -> fromIntegral k / 4.0) <$> Gen.int (Range.linear (-20) 20)
  ]
genRandDExpr d = Gen.choice
  [ genRandDExpr 0
  , RAdd <$> genRandDExpr (d - 1) <*> genRandDExpr (d - 1)
  , RSub <$> genRandDExpr (d - 1) <*> genRandDExpr (d - 1)
  , RMul <$> genRandDExpr (d - 1) <*> genRandDExpr 0
  , RAbs <$> genRandDExpr (d - 1)
  , RNeg <$> genRandDExpr (d - 1)
  , RIf  <$> genRandPred (d - 1) <*> genRandDExpr (d - 1) <*> genRandDExpr (d - 1)
  ]

genRandPred :: Int -> Gen RandPred
genRandPred 0 = Gen.choice
  [ PEqGrp <$> Gen.element ["A", "B", "C", "D"]
  , PGtD   <$> genRandDExpr 1 <*> genRandDExpr 1
  , PLtN   <$> Gen.int64 (Range.linear (-10) 10)
  ]
genRandPred d = Gen.choice
  [ genRandPred 0
  , PAnd <$> genRandPred (d - 1) <*> genRandPred (d - 1)
  , POr  <$> genRandPred (d - 1) <*> genRandPred (d - 1)
  , PNot <$> genRandPred (d - 1)
  ]

compilePred :: RandPred -> MaskExpr ExprRowS
compilePred (PEqGrp g)   = #grp .== lit g
compilePred (PGtD a b)   = compileDExpr a .> compileDExpr b
compilePred (PLtN k)     = #n .< lit k
compilePred (PAnd p q)   = compilePred p ∧ compilePred q
compilePred (POr  p q)   = compilePred p ∨ compilePred q
compilePred (PNot p)     = neg (compilePred p)

compileDExpr :: RandDExpr -> Expr ExprRowS Double
compileDExpr RX          = #x
compileDExpr RY          = #y
compileDExpr RN          = dbl #n
compileDExpr (RLit d)    = lit d
compileDExpr (RAdd a b)  = compileDExpr a + compileDExpr b
compileDExpr (RSub a b)  = compileDExpr a - compileDExpr b
compileDExpr (RMul a b)  = compileDExpr a * compileDExpr b
compileDExpr (RAbs a)    = abs (compileDExpr a)
compileDExpr (RNeg a)    = negate (compileDExpr a)
compileDExpr (RIf c a b) = ifMask (compilePred c) (compileDExpr a) (compileDExpr b)

evalOraclePred :: RandPred -> CassavaExprRow -> Bool
evalOraclePred (PEqGrp g)   r = cerGrp r == g
evalOraclePred (PGtD a b)   r = evalOracleDExpr a r > evalOracleDExpr b r
evalOraclePred (PLtN k)     r = cerN r < k
evalOraclePred (PAnd p q)   r = evalOraclePred p r && evalOraclePred q r
evalOraclePred (POr  p q)   r = evalOraclePred p r || evalOraclePred q r
evalOraclePred (PNot p)     r = not (evalOraclePred p r)

evalOracleDExpr :: RandDExpr -> CassavaExprRow -> Double
evalOracleDExpr RX          r = cerX r
evalOracleDExpr RY          r = cerY r
evalOracleDExpr RN          r = fromIntegral (cerN r)
evalOracleDExpr (RLit d)    _ = d
evalOracleDExpr (RAdd a b)  r = evalOracleDExpr a r + evalOracleDExpr b r
evalOracleDExpr (RSub a b)  r = evalOracleDExpr a r - evalOracleDExpr b r
evalOracleDExpr (RMul a b)  r = evalOracleDExpr a r * evalOracleDExpr b r
evalOracleDExpr (RAbs a)    r = abs (evalOracleDExpr a r)
evalOracleDExpr (RNeg a)    r = negate (evalOracleDExpr a r)
evalOracleDExpr (RIf c a b) r = if evalOraclePred c r then evalOracleDExpr a r else evalOracleDExpr b r

oracleVariance :: [Double] -> Maybe Double
oracleVariance xs
  | n < 2     = Nothing
  | otherwise =
      let mu = sum xs / fromIntegral n
          s2 = sum [(x - mu) * (x - mu) | x <- xs]
      in Just (s2 / fromIntegral (n - 1))
  where
    n = length xs

approxEqD :: Double -> Double -> Bool
approxEqD a b = abs (a - b) <= 1e-7 * max 1.0 (max (abs a) (abs b))

approxEqMaybeD :: Maybe Double -> Maybe Double -> Bool
approxEqMaybeD Nothing  Nothing  = True
approxEqMaybeD (Just a) (Just b) = approxEqD a b
approxEqMaybeD _        _        = False

encodeCsvField :: T.Text -> BB.Builder
encodeCsvField t
  | T.any (\c -> c == ',' || c == '"' || c == '\n' || c == '\r') t =
      BB.char7 '"' <> BB.stringUtf8 (T.unpack (T.replace "\"" "\"\"" t)) <> BB.char7 '"'
  | otherwise = BB.stringUtf8 (T.unpack t)

-- AST coverage helpers for Hedgehog `cover` reporting
dExprAny :: (RandDExpr -> Bool) -> RandDExpr -> Bool
dExprAny p e = p e || case e of
  RAdd a b  -> dExprAny p a || dExprAny p b
  RSub a b  -> dExprAny p a || dExprAny p b
  RMul a b  -> dExprAny p a || dExprAny p b
  RAbs a    -> dExprAny p a
  RNeg a    -> dExprAny p a
  RIf c a b -> predHasDExpr p c || dExprAny p a || dExprAny p b
  _         -> False

predHasDExpr :: (RandDExpr -> Bool) -> RandPred -> Bool
predHasDExpr p pr = case pr of
  PGtD a b -> dExprAny p a || dExprAny p b
  PAnd a b -> predHasDExpr p a || predHasDExpr p b
  POr  a b -> predHasDExpr p a || predHasDExpr p b
  PNot a   -> predHasDExpr p a
  _        -> False

predAny :: (RandPred -> Bool) -> RandPred -> Bool
predAny p pr = p pr || case pr of
  PAnd a b -> predAny p a || predAny p b
  POr  a b -> predAny p a || predAny p b
  PNot a   -> predAny p a
  _        -> False

dExprHasPred :: (RandPred -> Bool) -> RandDExpr -> Bool
dExprHasPred p e = case e of
  RAdd a b  -> dExprHasPred p a || dExprHasPred p b
  RSub a b  -> dExprHasPred p a || dExprHasPred p b
  RMul a b  -> dExprHasPred p a || dExprHasPred p b
  RAbs a    -> dExprHasPred p a
  RNeg a    -> dExprHasPred p a
  RIf c a b -> predAny p c || dExprHasPred p a || dExprHasPred p b
  _         -> False

prop_cassavaRandomExprOracle :: Property
prop_cassavaRandomExprOracle = withTests 250 $ property $ do
  nRows <- forAll $ Gen.int (Range.linear 1 350)
  useCrlf <- forAll Gen.bool
  useQuotes <- forAll Gen.bool
  rawRows <- forAll $ Gen.list (Range.singleton nRows) $ do
    g <- Gen.element ["A", "B", "C", "D"]
    t <- if useQuotes
           then Gen.element ["plain", "a,b", "say \"hi\"", "lead space"]
           else Gen.element ["plain", "alpha", "beta", "gamma"]
    x <- (\k -> fromIntegral k / 4.0) <$> Gen.int (Range.linear (-100) 100)
    y <- (\k -> fromIntegral k / 4.0) <$> Gen.int (Range.linear (-100) 100)
    n <- Gen.int64 (Range.linear (-20) 20)
    pure (g, t, x, y, n)
  predAst <- forAll $ genRandPred 2
  exprAst <- forAll $ genRandDExpr 2

  -- Coverage assertions across the entire generated AST & CSV input space:
  let hasD f = dExprAny f exprAst || predHasDExpr f predAst
      hasP f = predAny f predAst || dExprHasPred f exprAst
  cover 10 "expr:RX"       (hasD (\case RX        -> True; _ -> False))
  cover 10 "expr:RY"       (hasD (\case RY        -> True; _ -> False))
  cover 10 "expr:RN"       (hasD (\case RN        -> True; _ -> False))
  cover 10 "expr:RLit"     (hasD (\case RLit{}    -> True; _ -> False))
  cover 10 "expr:RAdd"     (hasD (\case RAdd{}    -> True; _ -> False))
  cover 10 "expr:RSub"     (hasD (\case RSub{}    -> True; _ -> False))
  cover 10 "expr:RMul"     (hasD (\case RMul{}    -> True; _ -> False))
  cover 10 "expr:RAbs"     (hasD (\case RAbs{}    -> True; _ -> False))
  cover 10 "expr:RNeg"     (hasD (\case RNeg{}    -> True; _ -> False))
  cover 10 "expr:RIf"      (hasD (\case RIf{}     -> True; _ -> False))
  cover 10 "pred:PEqGrp"   (hasP (\case PEqGrp{}  -> True; _ -> False))
  cover 10 "pred:PGtD"     (hasP (\case PGtD{}    -> True; _ -> False))
  cover 10 "pred:PLtN"     (hasP (\case PLtN{}    -> True; _ -> False))
  cover 10 "pred:PAnd"     (hasP (\case PAnd{}    -> True; _ -> False))
  cover 10 "pred:POr"      (hasP (\case POr{}     -> True; _ -> False))
  cover 10 "pred:PNot"     (hasP (\case PNot{}    -> True; _ -> False))
  cover 30 "csv:quoted"    useQuotes
  cover 30 "csv:unquoted"  (not useQuotes)
  cover 30 "csv:crlf"      useCrlf
  cover 30 "batches:multi" (nRows > 64)

  let eol = if useCrlf then BB.byteString "\r\n" else BB.char7 '\n'
      csvBS = LBS.toStrict . BB.toLazyByteString $
        BB.byteString "grp,tag,x,y,n" <> eol <>
        foldMap (\(g, t, x, y, n) ->
          encodeCsvField g <> BB.char7 ',' <>
          encodeCsvField t <> BB.char7 ',' <>
          BB.doubleDec x <> BB.char7 ',' <>
          BB.doubleDec y <> BB.char7 ',' <>
          BB.int64Dec n <> eol) rawRows
      q = from @ExprRowS
        ≫ keep (compilePred predAst)
        ≫ #val ≔ compileDExpr exprAst
        ≫ ( (count &&& sumOf #val &&& variance #val &&& stdDev #val &&& topK 3 #val &&& firstDouble #val &&& vectorDouble #val)
            &&& by #grp (count &&& sumOf #val &&& variance #val &&& stdDev #val &&& topK 3 #val &&& firstDouble #val &&& firstInt64 #n &&& firstText #tag &&& vectorDouble #val)
          )
  -- Parse exact same CSV bytes with cassava as our ground-truth oracle!
  cassavaRows <- case Cassava.decodeByName (LBS.fromStrict csvBS) of
    Left err       -> annotate ("cassava decode failed: " ++ err) >> failure
    Right (_, vec) -> pure (V.toList vec)
  let kept = [(r, evalOracleDExpr exprAst r) | r <- cassavaRows, evalOraclePred predAst r]
      vals = map snd kept
      oCnt = length kept
      oSum = sum vals
      oVar = oracleVariance vals
      oStd = sqrt <$> oVar
      oTop = take 3 (sortBy (\a b -> compare (Down a) (Down b)) vals)
      oFst = case vals of { (v:_) -> Just v; [] -> Nothing }
      oVec = VP.fromList vals
      byMap = M.fromListWith (\new old -> old ++ new) [(cerGrp r, [(r, v)]) | (r, v) <- kept]
      oGrp = M.map (\xs ->
               let vs = map snd xs
                   vVar = oracleVariance vs
               in ( length xs
                  , ( sum vs
                    , ( vVar
                      , ( sqrt <$> vVar
                        , ( take 3 (sortBy (\a b -> compare (Down a) (Down b)) vs)
                          , ( case vs of { (v:_) -> Just v; [] -> Nothing }
                            , ( case xs of { ((r,_):_) -> Just (cerN r); [] -> Nothing }
                              , ( case xs of { ((r,_):_) -> Just (cerTag r); [] -> Nothing }
                                , VP.fromList vs ))))))))
             ) byMap
  cover 3  "filter:empty"   (oCnt == 0)
  cover 30 "filter:partial" (oCnt > 0 && oCnt < nRows)
  -- Test both default config AND small-batch (64) multi-batch execution!
  let cfgSmall = defaultRunConfig { rcBatchSize = 64, rcMinFastPathBytes = 0 }
  resDefault <- evalIO (run (csvBytes csvBS) q)
  resSmall   <- evalIO (runWith cfgSmall (csvBytes csvBS) q)
  forM_ [resDefault, resSmall] $ \res -> case res of
    Left err -> annotate (show err) >> failure
    Right ((tCnt, (tSum, (tVar, (tStd, (tTop, (tFst, tVec)))))), tGrp) -> do
      tCnt === oCnt
      assert (approxEqD tSum oSum)
      assert (approxEqMaybeD tVar oVar)
      assert (approxEqMaybeD tStd oStd)
      tTop === oTop
      tFst === oFst
      tVec === oVec
      M.keys tGrp === M.keys oGrp
      forM_ (M.toList oGrp) $ \(gk, (gc, (gs, (gv, (gsd, (gt, (gfD, (gfI, (gfT, gvec))))))))) ->
        case M.lookup gk tGrp of
          Nothing -> failure
          Just (tc, (ts, (tv, (tsd, (tt, (tfD, (tfI, (tfT, tvec)))))))) -> do
            tc  === gc
            assert (approxEqD ts gs)
            assert (approxEqMaybeD tv gv)
            assert (approxEqMaybeD tsd gsd)
            tt  === gt
            tfD === gfD
            tfI === gfI
            tfT === gfT
            tvec === gvec

-- Large-scale 10,000-row multi-batch + parallel stress test vs cassava oracle
-- (spans multiple 4,096-row batches and multiple parallel worker slices!).
prop_cassavaLargeMultiBatchStress :: Property
prop_cassavaLargeMultiBatchStress = withTests 12 $ property $ do
  useQuotes <- forAll Gen.bool
  predAst   <- forAll $ genRandPred 2
  exprAst   <- forAll $ genRandDExpr 2
  let nRows = 10000 :: Int
      grps  = V.fromList ["A", "B", "C", "D"] :: V.Vector T.Text
      tags  = if useQuotes
                then V.fromList ["plain", "a,b", "say \"hi\"", "lead space"]
                else V.fromList ["plain", "alpha", "beta", "gamma"]
      csvBS = LBS.toStrict . BB.toLazyByteString $
        BB.byteString "grp,tag,x,y,n\n" <>
        foldMap (\i ->
          let g = grps V.! (i `mod` 4)
              t = tags V.! ((i * 7 + i `div` 4) `mod` 4)
              x = fromIntegral (((i * 37) `mod` 201) - 100) / 4.0 :: Double
              y = fromIntegral (((i * 53) `mod` 201) - 100) / 4.0 :: Double
              n = fromIntegral (((i * 19) `mod` 41) - 20) :: Int64
          in encodeCsvField g <> BB.char7 ',' <>
             encodeCsvField t <> BB.char7 ',' <>
             BB.doubleDec x <> BB.char7 ',' <>
             BB.doubleDec y <> BB.char7 ',' <>
             BB.int64Dec n <> BB.char7 '\n') [0 .. nRows - 1]
      q = from @ExprRowS
        ≫ keep (compilePred predAst)
        ≫ #val ≔ compileDExpr exprAst
        ≫ ( (count &&& sumOf #val &&& variance #val &&& stdDev #val &&& topK 5 #val &&& firstDouble #val)
            &&& by #grp (count &&& sumOf #val &&& variance #val &&& stdDev #val &&& topK 5 #val &&& firstDouble #val &&& firstInt64 #n &&& firstText #tag)
          )
  cassavaRows <- case Cassava.decodeByName (LBS.fromStrict csvBS) of
    Left err       -> annotate ("cassava decode failed: " ++ err) >> failure
    Right (_, vec) -> pure (V.toList vec)
  let kept = [(r, evalOracleDExpr exprAst r) | r <- cassavaRows, evalOraclePred predAst r]
      vals = map snd kept
      oCnt = length kept
      oSum = sum vals
      oVar = oracleVariance vals
      oStd = sqrt <$> oVar
      oTop = take 5 (sortBy (\a b -> compare (Down a) (Down b)) vals)
      oFst = case vals of { (v:_) -> Just v; [] -> Nothing }
      byMap = M.fromListWith (\new old -> old ++ new) [(cerGrp r, [(r, v)]) | (r, v) <- kept]
      oGrp = M.map (\xs ->
               let vs = map snd xs
                   vVar = oracleVariance vs
               in ( length xs
                  , ( sum vs
                    , ( vVar
                      , ( sqrt <$> vVar
                        , ( take 5 (sortBy (\a b -> compare (Down a) (Down b)) vs)
                          , ( case vs of { (v:_) -> Just v; [] -> Nothing }
                            , ( case xs of { ((r,_):_) -> Just (cerN r); [] -> Nothing }
                              , case xs of { ((r,_):_) -> Just (cerTag r); [] -> Nothing } )))))))
             ) byMap
  -- Force multi-worker parallel slicing on 10k rows (~250 KB) via rcMinParallelBytes = 32768!
  let cfgPar = defaultRunConfig { rcMinParallelBytes = 32768 }
  resSeq <- evalIO (run (csvBytes csvBS) q)
  resPar <- evalIO (runWith cfgPar (csvPar csvBS) q)
  forM_ [resSeq, resPar] $ \res -> case res of
    Left err -> annotate (show err) >> failure
    Right ((tCnt, (tSum, (tVar, (tStd, (tTop, tFst))))), tGrp) -> do
      tCnt === oCnt
      assert (approxEqD tSum oSum)
      assert (approxEqMaybeD tVar oVar)
      assert (approxEqMaybeD tStd oStd)
      tTop === oTop
      tFst === oFst
      M.keys tGrp === M.keys oGrp
      forM_ (M.toList oGrp) $ \(gk, (gc, (gs, (gv, (gsd, (gt, (gfD, (gfI, gfT)))))))) ->
        case M.lookup gk tGrp of
          Nothing -> failure
          Just (tc, (ts, (tv, (tsd, (tt, (tfD, (tfI, tfT))))))) -> do
            tc  === gc
            assert (approxEqD ts gs)
            assert (approxEqMaybeD tv gv)
            assert (approxEqMaybeD tsd gsd)
            tt  === gt
            tfD === gfD
            tfI === gfI
            tfT === gfT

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
prop_parallelMatchesSequential = withTests 20 $ property $ do
  nRows     <- forAll $ Gen.int (Range.linear 200 4000)
  qtyThresh <- forAll $ Gen.int64 (Range.linear 0 9000)
  bsz       <- forAll $ Gen.element [64, 128, 512, 4096]
  exchTgt   <- forAll $ Gen.element ["IEX", "NASDAQ", "NYSE", "BATS"]
  rows      <- forAll $ Gen.list (Range.singleton nRows) $ do
    e <- Gen.element ["IEX", "NASDAQ", "NYSE", "BATS"]
    s <- Gen.element ["AAPL", "NVDA", "MSFT", "GOOG"]
    p <- (\k -> fromIntegral k / 10.0) <$> Gen.int (Range.linear 100 5000)
    q <- Gen.int64 (Range.linear 100 10000)
    pure (e, s, p, q)
  let (csvBS, _) = mkPairInputs rows
      q = from @RowS
        ≫ keep (#exchange .== lit exchTgt ∧ #qty .>= lit qtyThresh)
        ≫ ( (count &&& sumInt64Of #qty &&& mean #price)
            &&& by #symbol (count &&& sumInt64Of #qty)
          )
      cfg = defaultRunConfig { rcBatchSize = bsz, rcMinParallelBytes = 4096 }
  seqRes <- evalIO (runWith cfg (csvBytes csvBS) q)
  parRes <- evalIO (runWith cfg (csvPar   csvBS) q)
  case (seqRes, parRes) of
    (Right ((c1, (q1, m1)), g1), Right ((c2, (q2, m2)), g2)) -> do
      c1 === c2
      q1 === q2
      assert (approxEqMaybeD m1 m2)
      g1 === g2
    _ -> seqRes === parRes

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
        Right (segV, dPxV) -> do
          assertEqual "segmented runSum resets at NVDA" [10.0, 24.0, 100.0, 220.0] (VP.toList segV)
          -- diff of [10, 14, 100, 120] is [0, 4, 86, 20]; rollingMean 2 is [0, 2, 45, 53]
          assertEqual "diff ⨟ rollingMean 2" [0.0, 2.0, 45.0, 53.0] (VP.toList dPxV)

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
      withSystemTempFile "talos_query_v2_test_out.csv" $ \tmpPath h -> do
        let qm :: QueryM IO RowS Int
            qm = from @RowS
              ≫ keep (#exchange .== "IEX")
              ≫ tapBatchM (\bf -> modifyIORef' ref (+ maskCount (bfActive bf)))
              ≫ writeCsvHandle h [#symbol `as` "sym", #price]
        nWritten <- runM (csvBytes csvBS) qm
        hClose h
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
      withSystemTempFile "talos_query_cfg_plain.csv" $ \plainPath hPlain ->
        withSystemTempFile "talos_query_cfg_quoted.csv" $ \quotedPath hQuoted -> do
          BS.hPut hPlain plainBS >> hClose hPlain
          BS.hPut hQuoted quotedBS >> hClose hQuoted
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

  , testCase "All associative Sinks carry dense GroupAgg fast paths & StageMeta metadata" $ do
      let s1 = count &&& countWhere (#qty .> 0) &&& rate (#qty .> 0)
               &&& sumOf #price &&& sumInt64Of #qty &&& mean #price
               &&& variance #price &&& stdDev #price
               &&& minOf #price &&& maxOf #price &&& vwap #price #qty
               &&& topK 3 #price &&& firstDouble #price &&& firstInt64 #qty &&& firstText #symbol
               &&& vectorDouble #price &&& vectorInt64 #qty &&& vectorText #symbol
               &&& split (#exchange .== "IEX") (count &&& variance #price &&& stdDev #price)
          _  = from @RowS ≫ s1
      assertBool "all associative sinks + split carry dense GroupAgg" (sinkHasGroupAgg s1)
      let qParSafe   = from @RowS ≫ #net ≔ #price * 1.05 ≫ variance #net
          qParFilter = from @RowS ≫ keep (#exchange .== "IEX") ≫ variance #price
          qParLB     = from @RowS ≫ #s ≔ #price ⨟ diff ⨟ rollingMean 20 ≫ sumOf #s
          qParLBChg  = from @RowS ≫ #chg ≔ #exchange ⨟ changed ≫ count
          qFilterLB  = from @RowS ≫ keep (#exchange .== "IEX") ≫ #s ≔ #price ⨟ diff ≫ sumOf #s
          qSeqOnly   = from @RowS ≫ #e ≔ #price ⨟ ewma 0.1 ≫ sumOf #e
          qNeedAll   = from @RowS ≫ emitCsvAll
      assertEqual "pointwise query is ParallelSafe" ParallelSafe (queryParallelism qParSafe)
      assertEqual "filter query is ParallelFilter" ParallelFilter (queryParallelism qParFilter)
      assertEqual "diff >>> rollingMean 20 is ParallelLookbehind 20" (ParallelLookbehind 20) (queryParallelism qParLB)
      assertEqual "changed scan is ParallelLookbehind 1" (ParallelLookbehind 1) (queryParallelism qParLBChg)
      assertEqual "keep before lookbehind scan falls back to SequentialOnly" SequentialOnly (queryParallelism qFilterLB)
      assertEqual "unbounded ewma scan is SequentialOnly" SequentialOnly (queryParallelism qSeqOnly)
      assertEqual "emitCsvAll needs all columns" NeedAllCols (queryNeededCols qNeedAll)
      case queryNeededCols qParFilter of
        NeedCols cols -> assertBool "projected query tracks needed columns" ("exchange" `elem` cols && "price" `elem` cols)
        NeedAllCols   -> assertBool "expected NeedCols" False

  , testCase "ParallelLookbehind scans (diff ⨟ rollingMean 20, changed, lag) match sequential bit-for-bit" $ do
      let nRows = 12000 :: Int
          rows = [ ( ["IEX", "NYSE", "NASDAQ", "BATS"] !! ((i `div` 7) `mod` 4)
                   , "SYM" <> T.pack (show (i `mod` 500))
                   , fromIntegral (1000 + (i * 37) `mod` 5000) / 10.0
                   , fromIntegral (100 + (i * 17) `mod` 9000)
                   )
                 | i <- [0 .. nRows - 1]
                 ]
          (csvBS, _) = mkPairInputs rows
          cfgPar = defaultRunConfig { rcMinParallelBytes = 16384 }
          qRoll = from @RowS ≫ #s ≔ #price ⨟ diff ⨟ rollingMean 20 ≫ vectorDouble #s
          qChg  = from @RowS ≫ #c ≔ #exchange ⨟ changed ≫ countWhere #c
          qLag  = from @RowS ≫ #l ≔ #price ⨟ lag 0.0 5 ≫ vectorDouble #l
      rRollS <- run (csvBytes csvBS) qRoll
      rRollP <- runWith cfgPar (csvPar csvBS) qRoll
      rChgS  <- run (csvBytes csvBS) qChg
      rChgP  <- runWith cfgPar (csvPar csvBS) qChg
      rLagS  <- run (csvBytes csvBS) qLag
      rLagP  <- runWith cfgPar (csvPar csvBS) qLag
      case (rRollS, rRollP) of
        (Right v1, Right v2) -> do
          assertEqual "rollingMean vector length" (VP.length v1) (VP.length v2)
          assertBool "rollingMean parallel matches sequential within 1e-12"
            (and (zipWith (\a b -> abs (a - b) < 1e-12) (VP.toList v1) (VP.toList v2)))
        other -> assertBool ("rollingMean failed: " ++ show other) False
      assertEqual "changed parallel == sequential" rChgS rChgP
      assertEqual "lag 5 parallel == sequential" rLagS rLagP

  , testCase "Quote-parity parallel slicing handles multiline quoted fields & unclosed quotes" $ do
      let mkLine i =
            let ex = if even i then "IEX" else "NYSE"
                note = if i `mod` 13 == 0
                         then "\"multi\nline, \"\"quoted\"\"\nnote\""
                         else "\"simple, \"\"ok\"\"\""
            in BB.byteString ex <> ",AAPL," <> BB.doubleDec (fromIntegral i + 0.5)
               <> "," <> BB.intDec (i * 10) <> "," <> BB.byteString note <> "\n"
          csvBS = LBS.toStrict . BB.toLazyByteString $
            "exchange,symbol,price,qty,note\n" <> foldMap mkLine [0 :: Int .. 4999]
          cfgPar = defaultRunConfig { rcMinParallelBytes = 16384 }
          q = from @RowS ≫ keep (#exchange .== "IEX") ≫ (count &&& sumInt64Of #qty &&& mean #price)
      rSeq <- run (csvBytes csvBS) q
      rPar <- runWith cfgPar (csvPar csvBS) q
      assertEqual "multiline quoted CSV parallel == sequential" rSeq rPar
      -- Unclosed quote must cleanly report an error, not silently misparse!
      let badCsv = csvBS <> "IEX,AAPL,1.0,10,\"unclosed quote\n"
      rBad <- runWith cfgPar (csvPar badCsv) q
      case rBad of
        Left _  -> pure ()
        Right _ -> assertBool "expected error on unclosed quote" False
  ]

-- | Property: 128-bit Word8X16# SIMD comparisons match scalar oracle across
-- arbitrary slice offsets, lengths (including partial tails), and active masks!
prop_word8SimdMatchesOracle :: Property
prop_word8SimdMatchesOracle = withTests 200 $ property $ do
  off  <- forAll $ Gen.int (Range.linear 0 37)
  len  <- forAll $ Gen.int (Range.linear 0 320)
  raw  <- forAll $ Gen.list (Range.singleton (off + len)) (Gen.word8 Range.constantBounded)
  actL <- forAll $ Gen.list (Range.singleton len) Gen.bool
  tgt  <- forAll $ Gen.word8 Range.constantBounded
  let fullV = VP.fromList raw
      v     = VP.slice off len fullV
      xs    = VP.toList v
      actM  = maskFromList actL
      oracle f = zipWith (\a x -> a && f x tgt) actL xs
  maskToList (maskCmpWord8Eq tgt actM v) === oracle (==)
  maskToList (maskCmpWord8Ne tgt actM v) === oracle (/=)
  maskToList (maskCmpWord8Lt tgt actM v) === oracle (<)
  maskToList (maskCmpWord8Le tgt actM v) === oracle (<=)
  maskToList (maskCmpWord8Gt tgt actM v) === oracle (>)
  maskToList (maskCmpWord8Ge tgt actM v) === oracle (>=)
  -- Also verify end-to-end ColWord8 MemBatchSource query path!
  let bf = (mkBatchFrame len (MemBatchSource ["tag"] (HM.singleton "tag" (ColWord8 v))))
             { bfActive = actM }
      q :: Query '[ "tag" ::: Word8 ] (Int, Int)
      q = from @'[ "tag" ::: Word8 ]
            ≫ (countWhere (#tag .== lit tgt) &&& countWhere (#tag .<= lit tgt))
  runMem q [bf] === Right (length (filter id (oracle (==))), length (filter id (oracle (<=))))

-- | Property: 128-bit Word32X4# SIMD comparisons (with adaptive sparse/SIMD
-- dispatch) & ColWord32 match scalar oracle across arbitrary slices & masks!
prop_word32SimdMatchesOracle :: Property
prop_word32SimdMatchesOracle = withTests 200 $ property $ do
  off  <- forAll $ Gen.int (Range.linear 0 19)
  len  <- forAll $ Gen.int (Range.linear 0 260)
  raw  <- forAll $ Gen.list (Range.singleton (off + len)) (Gen.word32 Range.constantBounded)
  actL <- forAll $ Gen.list (Range.singleton len) Gen.bool
  tgt  <- forAll $ Gen.word32 Range.constantBounded
  let fullV = VP.fromList raw
      v     = VP.slice off len fullV
      xs    = VP.toList v
      actM  = maskFromList actL
      oracle f = zipWith (\a x -> a && f x tgt) actL xs
  maskToList (maskCmpWord32Eq tgt actM v) === oracle (==)
  maskToList (maskCmpWord32Ne tgt actM v) === oracle (/=)
  maskToList (maskCmpWord32Lt tgt actM v) === oracle (<)
  maskToList (maskCmpWord32Le tgt actM v) === oracle (<=)
  maskToList (maskCmpWord32Gt tgt actM v) === oracle (>)
  maskToList (maskCmpWord32Ge tgt actM v) === oracle (>=)
  let bf = (mkBatchFrame len (MemBatchSource ["aux"] (HM.singleton "aux" (ColWord32 v))))
             { bfActive = actM }
      q :: Query '[ "aux" ::: Word32 ] (Int, Int)
      q = from @'[ "aux" ::: Word32 ]
            ≫ (countWhere (#aux .== lit tgt) &&& countWhere (#aux .>= lit tgt))
  runMem q [bf] === Right (length (filter id (oracle (==))), length (filter id (oracle (>=))))

-- | Property: dense 256-slot countByWord8 & byWord8 (with split & GroupAgg)
-- match Haskell reference Map oracle across multiple batches & active masks!
prop_byWord8MatchesOracle :: Property
prop_byWord8MatchesOracle = withTests 150 $ property $ do
  n1 <- forAll $ Gen.int (Range.linear 0 150)
  n2 <- forAll $ Gen.int (Range.linear 0 150)
  let mkRows n = do
        ts  <- Gen.list (Range.singleton n) (Gen.word8 (Range.linear 0 255))
        ars <- Gen.list (Range.singleton n) (Gen.word8 (Range.linear 0 3))
        bs  <- Gen.list (Range.singleton n) Gen.bool
        pure (ts, ars, bs)
  (t1, a1, b1) <- forAll (mkRows n1)
  (t2, a2, b2) <- forAll (mkRows n2)
  let mkBf ts ars bs =
        let len = length ts
            cols = HM.fromList [("tag", ColWord8 (VP.fromList ts)), ("arity", ColWord8 (VP.fromList ars))]
        in (mkBatchFrame len (MemBatchSource ["tag", "arity"] cols)) { bfActive = maskFromList bs }
      bfs = [mkBf t1 a1 b1, mkBf t2 a2 b2]
      live = [(t, a) | (t, a, True) <- zip3 (t1 ++ t2) (a1 ++ a2) (b1 ++ b2)]
      refCounts = foldl' (\m (t, _) -> M.insertWith (+) t 1 m) M.empty live
      refSplit  = foldl' (\m (t, a) -> M.insertWith (\(x1,y1) (x2,y2) -> (x1+x2, y1+y2)) t (if a == 0 then (1,0) else (0,1)) m) M.empty live
      qCnt :: Query '[ "tag" ::: Word8, "arity" ::: Word8 ] (M.Map Word8 Int)
      qCnt = from @'[ "tag" ::: Word8, "arity" ::: Word8 ] ≫ countByWord8 #tag
      qSpl :: Query '[ "tag" ::: Word8, "arity" ::: Word8 ] (M.Map Word8 (Int, Int))
      qSpl = from @'[ "tag" ::: Word8, "arity" ::: Word8 ] ≫ byWord8 #tag (split (#arity .== lit 0) count)
  runMem qCnt bfs === Right refCounts
  runMem qSpl bfs === Right refSplit

-- | Regression property for Num (Expr s Int64) (specifically signum bug) & ifMaskInt64.
prop_int64ExprArithmetic :: Property
prop_int64ExprArithmetic = withTests 150 $ property $ do
  n  <- forAll $ Gen.int (Range.linear 0 180)
  xs <- forAll $ Gen.list (Range.singleton n)
          (Gen.choice [ Gen.element [minBound + 1, -100, -1, 0, 1, 100, maxBound `div` 2]
                      , Gen.int64 (Range.linear (-10000) 10000) ])
  ys <- forAll $ Gen.list (Range.singleton n) (Gen.int64 (Range.linear (-1000) 1000))
  let bf = memBatch n [("x", ColInt64 (VP.fromList xs)), ("y", ColInt64 (VP.fromList ys))]
      q :: Query '[ "x" ::: Int64, "y" ::: Int64 ]
             (VP.Vector Int64, (VP.Vector Int64, (VP.Vector Int64, VP.Vector Int64)))
      q = from @'[ "x" ::: Int64, "y" ::: Int64 ]
            ≫ #sg  ≔ signum #x
            ≫ #law ≔ abs #x * signum #x
            ≫ #ari ≔ (#x + #y) - negate #y
            ≫ #sel ≔ ifMaskInt64 (#x .>= 0) #x (negate #x)
            ≫ (vectorInt64 #sg &&& vectorInt64 #law &&& vectorInt64 #ari &&& vectorInt64 #sel)
  runMem q [bf] === Right
    ( VP.fromList (map signum xs)
    , ( VP.fromList xs
      , ( VP.fromList (zipWith (\x y -> (x + y) - negate y) xs ys)
        , VP.fromList (map abs xs)
        )
      )
    )

-- | Regression property for text-producing Mealy scans (evalText + BindColVal Text + ParallelLookbehind).
prop_textScanMatchesOracle :: Property
prop_textScanMatchesOracle = withTests 100 $ property $ do
  n <- forAll $ Gen.int (Range.linear 1 300)
  k <- forAll $ Gen.int (Range.linear 0 5)
  rows <- forAll $ Gen.list (Range.singleton n) $ do
    e <- Gen.element ["IEX", "NYSE"]
    s <- Gen.element ["AAPL", "NVDA", "MSFT", "GOOG"]
    pure (e, s, 100.0 :: Double, 10 :: Int64)
  let (csvBS, _) = mkPairInputs rows
      syms = [s | (_, s, _, _) <- rows]
      excs = [e | (e, _, _, _) <- rows]
      refLag = runScanList (lag "NONE" k) syms
      -- segmented / resetOn lag 1 over exchange runs
      refReset =
        let go _ _ [] = []
            go mPrevEx prevSym ((e, s):rest) =
              let isNew = case mPrevEx of { Just p -> p /= e; Nothing -> True }
                  out   = if isNew then "RST" else prevSym
              in out : go (Just e) s rest
        in go Nothing "RST" (zip excs syms)
      cfgSmall = defaultRunConfig { rcBatchSize = 64, rcMinParallelBytes = 1024 }
      qLag = from @RowS ≫ #prev ≔ #symbol ⨟ lag "NONE" k ≫ vectorText #prev
      qRst = from @RowS ≫ #prev ≔ #symbol ⨟ resetOn #exchange (lag "RST" 1) ≫ vectorText #prev
      qSeg = from @RowS
        ≫ #chg  ≔ #exchange ⨟ changed
        ≫ #prev ≔ #symbol ⨟ segmented #chg (lag "RST" 1)
        ≫ vectorText #prev
  rSeq <- evalIO (runWith cfgSmall (csvBytes csvBS) qLag)
  rPar <- evalIO (runWith cfgSmall (csvPar   csvBS) qLag)
  rRst <- evalIO (runWith cfgSmall (csvBytes csvBS) qRst)
  rSeg <- evalIO (runWith cfgSmall (csvBytes csvBS) qSeg)
  rSeq === Right (V.fromList refLag)
  rPar === Right (V.fromList refLag)
  rRst === Right (V.fromList refReset)
  rSeg === Right (V.fromList refReset)

-- | Property: column-vs-column comparisons (all 6 operators) on Double, Int64, Word8, Word32, Text.
prop_colVsColComparisons :: Property
prop_colVsColComparisons = withTests 120 $ property $ do
  n   <- forAll $ Gen.int (Range.linear 0 150)
  d1  <- forAll $ Gen.list (Range.singleton n) ((\k -> fromIntegral k / 2.0) <$> Gen.int (Range.linear (-20) 20))
  d2  <- forAll $ Gen.list (Range.singleton n) ((\k -> fromIntegral k / 2.0) <$> Gen.int (Range.linear (-20) 20))
  i1  <- forAll $ Gen.list (Range.singleton n) (Gen.int64 (Range.linear (-20) 20))
  i2  <- forAll $ Gen.list (Range.singleton n) (Gen.int64 (Range.linear (-20) 20))
  w8a <- forAll $ Gen.list (Range.singleton n) (Gen.word8 (Range.linear 0 255))
  w8b <- forAll $ Gen.list (Range.singleton n) (Gen.word8 (Range.linear 0 255))
  w3a <- forAll $ Gen.list (Range.singleton n) (Gen.word32 (Range.linear 0 1000))
  w3b <- forAll $ Gen.list (Range.singleton n) (Gen.word32 (Range.linear 0 1000))
  t1  <- forAll $ Gen.list (Range.singleton n) (Gen.element ["a", "aa", "b", "c"])
  t2  <- forAll $ Gen.list (Range.singleton n) (Gen.element ["a", "aa", "b", "c"])
  let bf = memBatch n
        [ ("d1", ColDouble (VP.fromList d1)), ("d2", ColDouble (VP.fromList d2))
        , ("i1", ColInt64  (VP.fromList i1)), ("i2", ColInt64  (VP.fromList i2))
        , ("w8a", ColWord8 (VP.fromList w8a)), ("w8b", ColWord8 (VP.fromList w8b))
        , ("w3a", ColWord32 (VP.fromList w3a)), ("w3b", ColWord32 (VP.fromList w3b))
        , ("t1", ColText (V.fromList t1)), ("t2", ColText (V.fromList t2))
        ]
      cnt6 :: (Ord a) => [a] -> [a] -> (Int, Int, Int, Int, Int, Int)
      cnt6 xs ys =
        ( length [() | (x, y) <- zip xs ys, x == y]
        , length [() | (x, y) <- zip xs ys, x /= y]
        , length [() | (x, y) <- zip xs ys, x <  y]
        , length [() | (x, y) <- zip xs ys, x <= y]
        , length [() | (x, y) <- zip xs ys, x >  y]
        , length [() | (x, y) <- zip xs ys, x >= y]
        )
      sink6 :: CmpExpr a => Expr s a -> Expr s a -> Sink s (Int, Int, Int, Int, Int, Int)
      sink6 a b = (,,,,,)
        <$> countWhere (a .== b) <*> countWhere (a ./= b)
        <*> countWhere (a .<  b) <*> countWhere (a .<= b)
        <*> countWhere (a .>  b) <*> countWhere (a .>= b)
      q = from @'[ "d1" ::: Double, "d2" ::: Double, "i1" ::: Int64, "i2" ::: Int64
                 , "w8a" ::: Word8, "w8b" ::: Word8, "w3a" ::: Word32, "w3b" ::: Word32
                 , "t1" ::: Text, "t2" ::: Text ]
            ≫ ((,,,,) <$> sink6 #d1 #d2 <*> sink6 #i1 #i2 <*> sink6 #w8a #w8b <*> sink6 #w3a #w3b <*> sink6 #t1 #t2)
  runMem q [bf] === Right (cnt6 d1 d2, cnt6 i1 i2, cnt6 w8a w8b, cnt6 w3a w3b, cnt6 t1 t2)

-- | Property: pureSink, byHash, by/byWord8 fallback paths (mGA == Nothing), and
-- multi-core parallel merge of countByWord8 & byWord8 (mergeCW8 & mergeBy).
prop_pureSinkAndParallelByWord8 :: Property
prop_pureSinkAndParallelByWord8 = withTests 40 $ property $ do
  n <- forAll $ Gen.int (Range.linear 100 1500)
  rows <- forAll $ Gen.list (Range.singleton n) $ do
    e <- Gen.element ["IEX", "NYSE", "BATS"]
    s <- Gen.element ["AAPL", "NVDA", "MSFT", "GOOG"]
    p <- (\k -> fromIntegral k / 10.0) <$> Gen.int (Range.linear 100 2000)
    q <- Gen.int64 (Range.linear 0 1000)
    pure (e, s, p, q)
  let (csvBS, _) = mkPairInputs rows
      -- Custom pureSink counting active rows (tests pureSink top-level, parallel, and inside by/byWord8 fallback!)
      customCount :: Sink s Int
      customCount = pureSink 0 (\acc bf -> Right (acc + maskCount (bfActive bf))) (+) id mempty
      w8Bucket :: StatefulScan Int64 Word8
      w8Bucket = mapScan (\v -> fromIntegral (v `mod` 16) :: Word8) Cat.id
      q = from @RowS
        ≫ #bkt ≔ #qty ⨟ w8Bucket
        ≫ ( (,,,)
              <$> countByWord8 #bkt
              <*> byWord8 #bkt (split (#exchange .== "IEX") (count &&& sumInt64Of #qty))
              <*> byWord8 #bkt customCount
              <*> byHash #exchange (by #symbol customCount)
          )
      cfgPar = defaultRunConfig { rcBatchSize = 64, rcMinParallelBytes = 2048 }
  rSeq <- evalIO (runWith cfgPar (csvBytes csvBS) q)
  rPar <- evalIO (runWith cfgPar (csvPar   csvBS) q)
  rPar === rSeq
  let refW8 = foldl' (\m (_, _, _, q') -> M.insertWith (+) (fromIntegral (q' `mod` 16) :: Word8) 1 m) M.empty rows
      refNested = foldl' (\m (e, s, _, _) -> HM.insertWith (M.unionWith (+)) e (M.singleton s 1) m) HM.empty rows
  case rPar of
    Left err -> annotate (show err) >> failure
    Right (cw8, _, bw8Custom, bhNested) -> do
      cw8 === refW8
      bw8Custom === refW8
      bhNested === refNested

-- | Property: nonNull on direct columns, nested JSON paths (#footnote .: #author),
-- JSON-in-CSV, and has/present across CSV & NDJSON.
prop_nonNullAndHasMatchesOracle :: Property
prop_nonNullAndHasMatchesOracle = withTests 80 $ property $ do
  n <- forAll $ Gen.int (Range.linear 1 120)
  -- 0 = missing key, 1 = null, 2 = "", 3 = "Zampano", 4 = "Truant"
  cases <- forAll $ Gen.list (Range.singleton n) (Gen.int (Range.linear 0 4))
  let mkNdjDoc c = case c of
        0 -> "{\"hallway\":\"H\",\"footnote\":{\"depth\":1}}\n"
        1 -> "{\"hallway\":\"H\",\"footnote\":{\"author\":null,\"depth\":1}}\n"
        2 -> "{\"hallway\":\"H\",\"footnote\":{\"author\":\"\",\"depth\":1}}\n"
        3 -> "{\"hallway\":\"H\",\"footnote\":{\"author\":\"Zampano\",\"depth\":1}}\n"
        _ -> "{\"hallway\":\"H\",\"footnote\":{\"author\":\"Truant\",\"depth\":1}}\n"
      ndjBS = LBS.toStrict . BB.toLazyByteString $ foldMap mkNdjDoc cases
      mkCsvRow c = case c of
        0 -> "H,\"{\"\"depth\"\":1}\",\n"
        1 -> "H,\"{\"\"author\"\":null,\"\"depth\"\":1}\",\n"
        2 -> "H,\"{\"\"author\"\":\"\"\"\",\"\"depth\"\":1}\",\n"
        3 -> "H,\"{\"\"author\"\":\"\"Zampano\"\",\"\"depth\"\":1}\",ok\n"
        _ -> "H,\"{\"\"author\"\":\"\"Truant\"\",\"\"depth\"\":1}\",ok\n"
      csvBS = LBS.toStrict . BB.toLazyByteString $
        "hallway,footnote,note\n" <> foldMap mkCsvRow cases
      expectedNonNull = length [() | c <- cases, c >= 3]
      qNdj :: Query '[ "hallway" ::: Text, "footnote" ::: Json '[ "author" ::: Text, "depth" ::: Int64 ] ] Int
      qNdj = from @'[ "hallway" ::: Text, "footnote" ::: Json '[ "author" ::: Text, "depth" ::: Int64 ] ]
               ≫ nonNull (#footnote .: #author)
               ≫ count
      qCsv :: Query '[ "hallway" ::: Text, "footnote" ::: Json '[ "author" ::: Text, "depth" ::: Int64 ], "note" ::: Maybe Text ] (Int, Int)
      qCsv = from @'[ "hallway" ::: Text, "footnote" ::: Json '[ "author" ::: Text, "depth" ::: Int64 ], "note" ::: Maybe Text ]
               ≫ ( (countWhere (has #note) &&& countWhere (present "no_such_col")) )
      qCsvJson :: Query '[ "hallway" ::: Text, "footnote" ::: Json '[ "author" ::: Text, "depth" ::: Int64 ], "note" ::: Maybe Text ] Int
      qCsvJson = from @'[ "hallway" ::: Text, "footnote" ::: Json '[ "author" ::: Text, "depth" ::: Int64 ], "note" ::: Maybe Text ]
               ≫ nonNull (#footnote .: #author)
               ≫ count
  runNdjson qNdj ndjBS === Right expectedNonNull
  runCsv qCsv csvBS === Right (expectedNonNull, 0)
  runCsv qCsvJson csvBS === Right expectedNonNull

-- | Property: standalone Mask comparison, reduction & scan helpers match Haskell oracles,
-- including oversized-mask safety clamping.
prop_maskStandaloneHelpers :: Property
prop_maskStandaloneHelpers = withTests 100 $ property $ do
  n  <- forAll $ Gen.int (Range.linear 0 150)
  xs <- forAll $ Gen.list (Range.singleton n) ((\k -> fromIntegral k / 4.0) <$> Gen.int (Range.linear (-40) 40))
  ys <- forAll $ Gen.list (Range.singleton n) ((\k -> fromIntegral k / 4.0) <$> Gen.int (Range.linear (-40) 40))
  is <- forAll $ Gen.list (Range.singleton n) (Gen.int64 (Range.linear (-40) 40))
  bs <- forAll $ Gen.list (Range.singleton n) Gen.bool
  tgtD <- forAll $ (\k -> fromIntegral k / 4.0) <$> Gen.int (Range.linear (-20) 20)
  tgtI <- forAll $ Gen.int64 (Range.linear (-20) 20)
  let vx = VP.fromList xs
      vy = VP.fromList ys
      vi = VP.fromList is
      m  = maskFromList bs
      activeX = [x | (True, x) <- zip bs xs]
  -- Comparisons
  maskToList (cmpDoubleEq tgtD vx) === map (== tgtD) xs
  maskToList (cmpDoubleNe tgtD vx) === map (/= tgtD) xs
  maskToList (cmpDoubleLt tgtD vx) === map (<  tgtD) xs
  maskToList (cmpDoubleLe tgtD vx) === map (<= tgtD) xs
  maskToList (cmpDoubleGt tgtD vx) === map (>  tgtD) xs
  maskToList (cmpDoubleGe tgtD vx) === map (>= tgtD) xs
  maskToList (cmpDoubleBetween (-5.0) 5.0 vx) === map (\x -> x >= -5.0 && x <= 5.0) xs
  maskToList (cmpInt64Eq tgtI vi) === map (== tgtI) is
  maskToList (cmpInt64Ne tgtI vi) === map (/= tgtI) is
  maskToList (cmpInt64Lt tgtI vi) === map (<  tgtI) is
  maskToList (cmpInt64Le tgtI vi) === map (<= tgtI) is
  maskToList (cmpInt64Gt tgtI vi) === map (>  tgtI) is
  maskToList (cmpInt64Ge tgtI vi) === map (>= tgtI) is
  maskToList (cmpInt64Between (-5) 5 vi) === map (\x -> x >= -5 && x <= 5) is
  -- Reductions & select
  let expDot = sum [x * y | (True, x, y) <- zip3 bs xs ys]
  assert (approxEqD (maskDotDouble m vx vy) expDot)
  maskMinDouble m vx === (if null activeX then Nothing else Just (minimum activeX))
  maskMaxDouble m vx === (if null activeX then Nothing else Just (maximum activeX))
  VP.toList (maskSelectPrim m vx vy) === zipWith3 (\b x y -> if b then x else y) bs xs ys
  V.toList (maskSelectBoxed m (V.fromList xs) (V.fromList ys)) === zipWith3 (\b x y -> if b then x else y) bs xs ys
  -- Oversized mask must safely clamp without out-of-bounds access!
  let overM = maskTrue (n + 100)
  assert (approxEqD (maskSumDouble overM vx) (sum xs))
  VP.toList (maskCompressPrim overM vx) === xs
  -- Dense scans
  VP.toList (scanSumDouble vx) === scanl1 (+) xs
  VP.toList (scanMaxDouble vx) === scanl1 max xs
  VP.toList (lagPrim 0.0 2 vx) === runScanList (lag 0.0 2) xs
  VP.toList (diffDouble vx) === runScanList diff xs
  assert (and (zipWith approxEqD (VP.toList (rollingSumDouble 3 vx)) (runScanList (rollingSum 3) xs)))
  assert (and (zipWith approxEqD (VP.toList (rollingMeanDouble 3 vx)) (runScanList (rollingMean 3) xs)))
  assert (and (zipWith approxEqD (VP.toList (ewmaDouble 0.25 vx)) (runScanList (ewma 0.25) xs)))
  let segRef =
        let go _ [] = []
            go acc ((b, x):rs) = let acc' = (if b then 0.0 else acc) + x in acc' : go acc' rs
        in go 0.0 (zip bs xs)
  assert (and (zipWith approxEqD (VP.toList (segmentedScanSumDouble m vx)) segRef))

--------------------------------------------------------------------------------
-- 4. Empty Inputs, Error Paths, File Handle Safety & Extended Feature Unit Tests
--------------------------------------------------------------------------------

extendedUnitTests :: TestTree
extendedUnitTests = testGroup "Extended Unit Tests (Empty Inputs, Errors, FD Safety, Sinks, Joins, Scans, Emitters)"
  [ testCase "Empty inputs & 0-match filters across CSV, NDJSON, MemSource, and emitters" $ do
      let qAll = from @RowS ≫
            ( (,,,,,,,,,)
                <$> count <*> sumOf #price <*> mean #price <*> variance #price <*> stdDev #price
                <*> minOf #price <*> maxOf #price <*> vwap #price #qty <*> topK 3 #price
                <*> (firstDouble #price &&& firstInt64 #qty &&& firstText #symbol &&& vectorDouble #price &&& by #symbol count &&& byHash #symbol count)
            )
          emptyRes = (0, 0.0, Nothing, Nothing, Nothing, Nothing, Nothing, Nothing, [], (Nothing, (Nothing, (Nothing, (VP.empty, (M.empty, HM.empty))))))
      -- Empty CSV -> MissingHeader
      assertEqual "empty CSV returns MissingHeader" (Left (CsvSourceError CsvE.MissingHeader)) (runCsv qAll BS.empty)
      -- Header-only CSV across fast path, full path, csvPar, csvFile
      let hdrOnly = "exchange,symbol,price,qty\n"
          cfgFast = defaultRunConfig { rcProjectedFastPath = True,  rcMinFastPathBytes = 0 }
          cfgFull = defaultRunConfig { rcProjectedFastPath = False }
      assertEqual "header-only CSV fast" (Right emptyRes) (runCsvWithConfig cfgFast defaultCsvOptions qAll hdrOnly)
      assertEqual "header-only CSV full" (Right emptyRes) (runCsvWithConfig cfgFull defaultCsvOptions qAll hdrOnly)
      assertEqual "header-only csvPar" (Right emptyRes) =<< run (csvPar hdrOnly) qAll
      withSystemTempFile "hdr_only.csv" $ \fp h -> do
        BS.hPut h hdrOnly >> hClose h
        assertEqual "header-only csvFile" (Right emptyRes) =<< run (csvFile fp) qAll
      -- Empty & whitespace-only NDJSON
      assertEqual "empty NDJSON" (Right emptyRes) (runNdjson qAll BS.empty)
      assertEqual "whitespace NDJSON" (Right emptyRes) (runNdjson qAll "  \n\t\n")
      -- Empty memSource and 0-row memBatch
      assertEqual "memSource []" (Right emptyRes) (runMem qAll [])
      assertEqual "0-row memBatch" (Right emptyRes) (runMem qAll [memBatch 0 []])
      -- 0-match filter on emitters (toCsv, toNdjson, emitCsvAll)
      let oneRow = "exchange,symbol,price,qty\nIEX,AAPL,100,10\n"
      assertEqual "0-match toCsv emits header only" (Right "symbol,price\r\n")
        (runCsv (from @RowS ≫ keep (#qty .> 9999) ≫ toCsv [#symbol, #price]) oneRow)
      assertEqual "0-match toNdjson emits empty" (Right BS.empty)
        (runCsv (from @RowS ≫ keep (#qty .> 9999) ≫ toNdjson [#symbol, #price]) oneRow)
      assertEqual "0-match emitCsvAll emits header only" (Right "exchange,symbol,price,qty\r\n")
        (runCsv (from @RowS ≫ keep (#qty .> 9999) ≫ emitCsvAll) oneRow)
      assertEqual "0-batch emitCsvAll emits empty" (Right BS.empty)
        (runMem (from @RowS ≫ emitCsvAll) [])

  , testCase "Error paths: MissingField, TypeMismatch, CsvSourceError, JsonSourceError, JoinError" $ do
      let csvGood = "exchange,symbol,price,qty\nIEX,AAPL,100.5,10\n"
          cfgFast = defaultRunConfig { rcProjectedFastPath = True, rcMinFastPathBytes = 0 }
          cfgFull = defaultRunConfig { rcProjectedFastPath = False }
          qMiss   = fromAny ≫ sumOf (double #no_such_col)
      -- MissingField across CSV fast, CSV full, NDJSON, MemSource, indexCsv
      assertEqual "MissingField CSV fast" (Left (MissingField "no_such_col")) (runCsvWithConfig cfgFast defaultCsvOptions qMiss csvGood)
      assertEqual "MissingField CSV full" (Left (MissingField "no_such_col")) (runCsvWithConfig cfgFull defaultCsvOptions qMiss csvGood)
      assertEqual "MissingField MemSource" (Left (MissingField "no_such_col")) (runMem qMiss [memBatch 1 [("price", ColDouble (VP.singleton 1.0))]])
      assertEqual "MissingField indexCsv" (Left (MissingField "no_such_col")) (indexCsv @'[ "no_such_col" ::: Text ] #no_such_col csvGood)
      case runNdjson qMiss "{\"exchange\":\"IEX\"}\n" of
        Left (JsonSourceError _) -> pure ()
        other -> assertBool ("expected JsonSourceError on missing NDJSON field, got " ++ show other) False
      -- TypeMismatch on wrong ColData and Word8/Word32 on CSV
      assertBool "TypeMismatch wrong ColData" $ case runMem (fromAny ≫ sumOf (double #x)) [memBatch 1 [("x", ColText (V.singleton "hi"))]] of
        Left (TypeMismatch "x" _) -> True; _ -> False
      assertBool "TypeMismatch Word8 on CSV" $ case runCsv (fromAny ≫ vectorWord8 (word8 #qty)) csvGood of
        Left (TypeMismatch "qty" _) -> True; _ -> False
      assertBool "TypeMismatch Word32 on CSV" $ case runCsv (fromAny ≫ vectorWord32 (word32 #qty)) csvGood of
        Left (TypeMismatch "qty" _) -> True; _ -> False
      -- CsvSourceError on bad Double, bad Int64, bad Bool
      assertBool "CsvSourceError bad Double" $ case runCsv (from @RowS ≫ sumOf #price) "exchange,symbol,price,qty\nIEX,AAPL,not_a_float,10\n" of
        Left (CsvSourceError _) -> True; _ -> False
      assertBool "CsvSourceError bad Int64" $ case runCsv (from @RowS ≫ sumInt64Of #qty) "exchange,symbol,price,qty\nIEX,AAPL,10.0,not_an_int\n" of
        Left (CsvSourceError _) -> True; _ -> False
      assertBool "CsvSourceError bad Bool" $ case runCsv (from @'[ "b" ::: Bool ] ≫ countWhere #b) "b\nmaybe\n" of
        Right 0 -> True; Left (CsvSourceError _) -> True; _ -> False
      -- JsonSourceError on malformed NDJSON, wrong JSON type, and malformed JSON-in-CSV
      assertBool "JsonSourceError malformed NDJSON" $ case runNdjson (from @RowS ≫ count) "{broken json\n" of
        Left (JsonSourceError _) -> True; _ -> False
      assertBool "JsonSourceError type mismatch" $ case runNdjson (from @RowS ≫ sumOf #price) "{\"exchange\":\"IEX\",\"symbol\":\"AAPL\",\"price\":\"oops\",\"qty\":10}\n" of
        Left (JsonSourceError _) -> True; _ -> False
      let badJsonCsv = "hallway,footnote\nFive,\"{not json\"\n"
          qJ = from @'[ "hallway" ::: Text, "footnote" ::: Json FootnoteS ] ≫ vectorText (#footnote .: #author)
      assertBool "JsonSourceError malformed JSON-in-CSV" $ case runCsv qJ badJsonCsv of
        Left (JsonSourceError _) -> True; _ -> False
      -- JoinError when column missing from RefTable
      let rt = buildRefTableCols @"symbol" @InstS (V.singleton "AAPL") []
          bf = memBatch 1 [("symbol", ColText (V.singleton "AAPL"))]
      assertBool "JoinError inner join" $ case applyInnerJoin rt "symbol" [("sector", "sector")] bf of
        Left (JoinError _) -> True; _ -> False
      assertBool "JoinError left join" $ case applyLeftJoin rt "symbol" [("sector", "sector")] bf of
        Left (JoinError _) -> True; _ -> False

  , testCase "FD leak regression: runCsvFileM & runNdjsonFileM bracket handles under IO exceptions & ExceptT" $ do
      let csvData = "exchange,symbol,price,qty\nIEX,AAPL,100,10\nNYSE,NVDA,200,20\n"
          ndjData = "{\"exchange\":\"IEX\",\"symbol\":\"AAPL\",\"price\":100,\"qty\":10}\n"
          countFds = do
            hasDevFd <- doesDirectoryExist "/dev/fd"
            if hasDevFd then Just . length <$> listDirectory "/dev/fd" else pure Nothing
      withSystemTempFile "fd_leak.csv" $ \csvPath hC ->
        withSystemTempFile "fd_leak.ndjson" $ \ndjPath hN -> do
          BS.hPut hC csvData >> hClose hC
          BS.hPut hN ndjData >> hClose hN
          fdBefore <- countFds
          let boomIO :: QueryM IO RowS Int
              boomIO = from @RowS ≫ tapBatchM (\_ -> throwIO (userError "boom")) ≫ count
              abortEx :: QueryM (ExceptT String IO) RowS Int
              abortEx = from @RowS ≫ tapBatchM (\_ -> throwE "early-abort") ≫ count
          replicateM_ 25 $ do
            r1 <- try @SomeException (runCsvFileM boomIO csvPath)
            assertBool "IO exception propagated from runCsvFileM" (case r1 of Left _ -> True; Right _ -> False)
            r2 <- try @SomeException (runNdjsonFileM boomIO ndjPath)
            assertBool "IO exception propagated from runNdjsonFileM" (case r2 of Left _ -> True; Right _ -> False)
            r3 <- runExceptT (runCsvFileM abortEx csvPath)
            assertEqual "ExceptT abort in runCsvFileM" (Left "early-abort") r3
            r4 <- runExceptT (runNdjsonFileM abortEx ndjPath)
            assertEqual "ExceptT abort in runNdjsonFileM" (Left "early-abort") r4
          fdAfter <- countFds
          case (fdBefore, fdAfter) of
            (Just b, Just a) -> assertBool ("leaked file descriptors: before=" ++ show b ++ ", after=" ++ show a) (a <= b + 2)
            _ -> pure ()
          -- Also verify IOException on nonexistent file path
          rMissingCsv <- try @IOException (runCsvFile (from @RowS ≫ count) "/nonexistent/path/talos_missing.csv")
          assertBool "nonexistent csvFile throws IOException" (case rMissingCsv of Left _ -> True; Right _ -> False)
          rMissingNdj <- try @IOException (runNdjsonFile (from @RowS ≫ count) "/nonexistent/path/talos_missing.ndjson")
          assertBool "nonexistent ndjsonFile throws IOException" (case rMissingNdj of Left _ -> True; Right _ -> False)

  , testCase "Core sinks, edge cases (variance/stdDev/topK/first/vwap/branch/compress) & Word8/Word32 sinks" $ do
      -- Large-offset variance stability (1e9 + [1, 2, 3] has exact sample variance 1.0)
      let stableBf = memBatch 3 [("x", ColDouble (VP.fromList [1e9 + 1.0, 1e9 + 2.0, 1e9 + 3.0]))]
          constBf  = memBatch 4 [("x", ColDouble (VP.fromList [5.0, 5.0, 5.0, 5.0]))]
          oneBf    = memBatch 1 [("x", ColDouble (VP.fromList [42.0]))]
      assertEqual "variance of 1 row is Nothing" (Right Nothing) (runMem (from @'[ "x" ::: Double ] ≫ variance #x) [oneBf])
      assertEqual "variance of constant input is Just 0.0" (Right (Just 0.0)) (runMem (from @'[ "x" ::: Double ] ≫ variance #x) [constBf])
      case runMem (from @'[ "x" ::: Double ] ≫ (variance #x &&& stdDev #x)) [stableBf] of
        Right (Just v, Just s) -> do
          assertBool ("stable variance ~1.0, got " ++ show v) (abs (v - 1.0) < 1e-6)
          assertBool ("stable stdDev ~1.0, got " ++ show s) (abs (s - 1.0) < 1e-6)
        other -> assertBool (show other) False
      -- topK edge cases (k <= 0, k > n, ties)
      let tiesBf = memBatch 4 [("x", ColDouble (VP.fromList [3.0, 5.0, 5.0, 1.0]))]
      assertEqual "topK 0" (Right []) (runMem (from @'[ "x" ::: Double ] ≫ topK 0 #x) [tiesBf])
      assertEqual "topK (-2)" (Right []) (runMem (from @'[ "x" ::: Double ] ≫ topK (-2) #x) [tiesBf])
      assertEqual "topK 10 (> n) with ties" (Right [5.0, 5.0, 3.0, 1.0]) (runMem (from @'[ "x" ::: Double ] ≫ topK 10 #x) [tiesBf])
      -- first* when batch 1 is completely filtered out -> finds first match in batch 2
      let b1 = memBatch 2 [("x", ColDouble (VP.fromList [1.0, 2.0])), ("n", ColInt64 (VP.fromList [1, 2])), ("t", ColText (V.fromList ["a", "b"])), ("w8", ColWord8 (VP.fromList [1, 2])), ("w32", ColWord32 (VP.fromList [10, 20]))]
          b2 = memBatch 2 [("x", ColDouble (VP.fromList [10.0, 20.0])), ("n", ColInt64 (VP.fromList [10, 20])), ("t", ColText (V.fromList ["c", "d"])), ("w8", ColWord8 (VP.fromList [10, 20])), ("w32", ColWord32 (VP.fromList [100, 200]))]
          qFirst = from @'[ "x" ::: Double, "n" ::: Int64, "t" ::: Text, "w8" ::: Word8, "w32" ::: Word32 ]
            ≫ keep (#x .>= 10.0)
            ≫ ((,,,,) <$> firstDouble #x <*> firstInt64 #n <*> firstText #t <*> firstWord8 #w8 <*> firstWord32 #w32)
      assertEqual "first* across empty-first-batch" (Right (Just 10.0, Just 10, Just "c", Just 10, Just 100)) (runMem qFirst [b1, b2])
      -- minOf, maxOf, vwap (qty == 0 -> Nothing), vwapWhere, sumWhere, meanWhere, compress*, branch, grouped vectorText, vectorWord8, vectorWord32
      let zeroQtyCsv = "exchange,symbol,price,qty\nIEX,AAPL,100,0\n"
      assertEqual "vwap qty==0 -> Nothing" (Right Nothing) (runCsv (from @RowS ≫ vwap #price #qty) zeroQtyCsv)
      let csv2 = "exchange,symbol,price,qty\nIEX,AAPL,100,10\nIEX,AAPL,200,30\nNYSE,NVDA,50,20\n"
          qSinks = from @RowS ≫
            ( (,,,,,,,,)
                <$> minOf #price <*> maxOf #price
                <*> vwap #price #qty <*> vwapWhere (#exchange .== "IEX") #price #qty
                <*> sumWhere (#exchange .== "IEX") #price <*> meanWhere (#exchange .== "IEX") #price
                <*> compressDouble (#exchange .== "IEX") #price
                <*> (compressInt64 (#exchange .== "IEX") #qty &&& compressText (#exchange .== "IEX") #symbol)
                <*> (branch (#exchange .== "IEX") (sumOf #price) (minOf #price) &&& by #exchange (vectorText #symbol))
            )
      assertEqual "all flat & grouped sinks"
        (Right ( Just 50.0, Just 200.0
               , Just ((100*10 + 200*30 + 50*20) / 60.0), Just ((100*10 + 200*30) / 40.0)
               , 300.0, Just 150.0
               , VP.fromList [100.0, 200.0]
               , (VP.fromList [10, 30], V.fromList ["AAPL", "AAPL"])
               , ((300.0, Just 50.0), M.fromList [("IEX", V.fromList ["AAPL", "AAPL"]), ("NYSE", V.fromList ["NVDA"])])
               ))
        (runCsv qSinks csv2)
      -- Word8/Word32 setters, bindings, vectorWord8/vectorWord32, toCsv/toNdjson
      let wBf = memBatch 3 [("w8", ColWord8 (VP.fromList [1, 2, 3])), ("w32", ColWord32 (VP.fromList [10, 20, 30]))]
          qW = from @'[ "w8" ::: Word8, "w32" ::: Word32 ]
            ≫ #w8  %~ (+ 10)
            ≫ #w32 .~ 99
            ≫ #w8b ≔ #w8 + 1
            ≫ (vectorWord8 #w8b &&& vectorWord32 #w32 &&& toCsv [#w8b, #w32])
      assertEqual "Word8/Word32 setters, bindings, vectors & toCsv"
        (Right (VP.fromList [12, 13, 14], (VP.fromList [99, 99, 99], "w8b,w32\r\n12,99\r\n13,99\r\n14,99\r\n")))
        (runMem qW [wBf])

  , testCase "Joins (attach/coalesce/isPresent/isMissing, attachWith, pick, indexNdjson, indexKeysNdjson, keySetFromList, notInSet)" $ do
      let trades = "exchange,symbol,price,qty\nIEX,AAPL,100,10\nIEX,UNKNOWN,50,5\nIEX,NVDA,200,20\n"
          refNdj = "{\"symbol\":\"AAPL\",\"sector\":\"Tech\",\"beta\":1.2}\n{\"symbol\":\"NVDA\",\"sector\":\"Semis\",\"beta\":1.75}\n"
      case (indexNdjson @InstS #symbol refNdj, indexKeysNdjson #symbol refNdj) of
        (Right rt, Right ks) -> do
          let manualKs = keySetFromList ["AAPL", "NVDA"]
              qLeft = from @RowS
                ≫ #symbol ⟕ rt
                ≫ #sec  ≔ coalesceText "MISSING" #sector
                ≫ #bval ≔ coalesceDouble (-1.0) #beta
                ≫ ( (,,,)
                      <$> vectorText #sec
                      <*> vectorDouble #bval
                      <*> countWhere (isPresent #sector)
                      <*> countWhere (isMissing #sector)
                  )
              qAttachWith = from @RowS
                ≫ attachWith #symbol rt (pick #sector <+> pickAs #beta #stock_beta)
                ≫ vectorDouble (coalesceDouble 0.0 #stock_beta)
              qNotIn = from @RowS ≫ (countWhere (#symbol `notInSet` ks) &&& countWhere (#symbol ∈ manualKs))
          assertEqual "⟕ coalesce + isPresent + isMissing"
            (Right (V.fromList ["Tech", "MISSING", "Semis"], VP.fromList [1.2, -1.0, 1.75], 2, 1))
            (runCsv qLeft trades)
          assertEqual "attachWith pick + pickAs" (Right (VP.fromList [1.2, 0.0, 1.75])) (runCsv qAttachWith trades)
          assertEqual "notInSet + keySetFromList" (Right (1, 2)) (runCsv qNotIn trades)
        err -> assertBool ("NDJSON index failed: " ++ show err) False

  , testCase "Untested stages/scans/exprs: dropping edge cases, over/set, scans, between/startsWith/ind, QueryPlan, mapBatchM, SinkM ↓" $ do
      let csv = "exchange,symbol,price,qty\nIEX,AAPL,10,2\nIEX,AMZN,20,3\nNYSE,NVDA,0,4\nNYSE,NFLX,10,5\n"
      -- dropping 0, negative, >= total
      assertEqual "dropping 0" (Right 4) (runCsv (from @RowS ≫ dropping 0 ≫ count) csv)
      assertEqual "dropping (-3)" (Right 4) (runCsv (from @RowS ≫ dropping (-3) ≫ count) csv)
      assertEqual "dropping 10 (>= total)" (Right 0) (runCsv (from @RowS ≫ dropping 10 ≫ count) csv)
      -- over / set aliases + Int64 %~/ .~, Text %~, Double .~
      let qOptics = from @RowS
            ≫ over #qty (* 2)
            ≫ set #price 1.5
            ≫ #symbol %~ T.toLower
            ≫ (vectorInt64 #qty &&& vectorDouble #price &&& vectorText #symbol)
      assertEqual "optic setters" (Right (VP.fromList [4, 6, 8, 10], (VP.fromList [1.5, 1.5, 1.5, 1.5], V.fromList ["aapl", "amzn", "nvda", "nflx"]))) (runCsv qOptics csv)
      -- Scans: pctChange (incl. prev == 0), ewma, rollingSum, runProd, runMax, runMin, runCount, runMean
      let qScans = from @RowS
            ≫ #pct  ≔ #price ⨟ pctChange
            ≫ #ew   ≔ #price ⨟ ewma 0.5
            ≫ #rsum ≔ #price ⨟ rollingSum 2
            ≫ #prod ≔ #qty   ⨟ runProd
            ≫ #rmax ≔ #price ⨟ runMax
            ≫ #rmin ≔ #price ⨟ runMin
            ≫ #rcnt ≔ #price ⨟ runCount
            ≫ #rmu  ≔ #price ⨟ runMean
            ≫ ((,,,,,,,) <$> vectorDouble #pct <*> vectorDouble #ew <*> vectorDouble #rsum <*> vectorInt64 #prod <*> vectorDouble #rmax <*> vectorDouble #rmin <*> vectorInt64 #rcnt <*> vectorDouble #rmu)
      assertEqual "all built-in scans"
        (Right ( VP.fromList [0.0, 1.0, -1.0, 0.0] -- prev == 0.0 on row 4 gives 0.0!
               , VP.fromList [10.0, 15.0, 7.5, 8.75]
               , VP.fromList [10.0, 30.0, 20.0, 10.0]
               , VP.fromList [2, 6, 24, 120]
               , VP.fromList [10.0, 20.0, 20.0, 20.0]
               , VP.fromList [10.0, 10.0, 0.0, 0.0]
               , VP.fromList [1, 2, 3, 4]
               , VP.fromList [10.0, 15.0, 10.0, 10.0]
               ))
        (runCsv qScans csv)
      -- between, startsWith, ind, lit Bool, QueryPlan
      let plan :: QueryPlan Double RowS (Int, Int, Double)
          plan = askPlan $ \hi ->
            from @RowS ≫ ((,,) <$> countWhere (between #price (lit 10.0, lit hi)) <*> countWhere (startsWith #symbol "A") <*> sumOf (ind (#exchange .== "IEX" ∧ lit True) * dbl #qty))
      assertEqual "between, startsWith, ind, QueryPlan" (Right (3, 2, 5.0)) (runCsv (runPlan 20.0 plan) csv)
      -- mapBatchM + SinkM ↓ + writeCsvHandle (RFC-4180 escaping, Maybe, Bool) + writeNdjsonHandle + ndjsonFile
      let escCsv = "exchange,symbol,price,qty\nIEX,\"A,B\",10.5,2\nNYSE,\"C\"\"D\",20.5,3\n"
      withSystemTempFile "esc_out.csv" $ \csvOut hCsv ->
        withSystemTempFile "esc_out.ndjson" $ \ndjOut hNdj -> do
          let qCsvM :: QueryM IO RowS Int
              qCsvM = from @RowS
                ≫ mapBatchM (\bf -> pure (Right bf))
                ≫ ((#qty .>= 2) ↓ writeCsvHandle hCsv [#symbol, "big" .= (#qty .>= 3), "opt" .= optText (colOptT "missing_opt")])
          w1 <- runM (csvBytes escCsv) qCsvM
          hClose hCsv
          assertEqual "writeCsvHandle wrote 2 rows" (Right 2) w1
          reCsv <- BS.readFile csvOut
          assertEqual "RFC-4180 round-trip via writeCsvHandle" (Right (V.fromList ["A,B", "C\"D"]))
            (runCsv (fromAny ≫ vectorText (text #symbol)) reCsv)

          let qNdjM :: QueryM IO RowS Int
              qNdjM = from @RowS ≫ writeNdjsonHandle hNdj [#exchange, #symbol, #price, #qty]
          w2 <- runM (csvBytes escCsv) qNdjM
          hClose hNdj
          assertEqual "writeNdjsonHandle wrote 2 rows" (Right 2) w2
          assertEqual "ndjsonFile reads back written NDJSON" (Right (2, 31.0))
            =<< run (ndjsonFile ndjOut) (from @RowS ≫ (count &&& sumOf #price))
          -- Also test runNdjsonFileM & runCsvFileM happy paths!
          assertEqual "runNdjsonFileM happy path" (Right 2) =<< runNdjsonFileM (liftQuery (from @RowS ≫ count)) ndjOut
          assertEqual "runCsvFileM happy path" (Right 2) =<< runCsvFileM (liftQuery (fromAny ≫ count)) csvOut

  , testCase "JSON-in-CSV (.:) & zoom lens" $ do
      let jCsv = BS.intercalate "\n"
            [ "hallway,interior_ft,exterior_ft,temp_c,footnote"
            , "Five,28.04,28.0,9.0,\"{\"\"author\"\":\"\"Zampano\"\",\"\"unreliable\"\":false,\"\"depth\"\":2}\""
            , "Stair,198.0,28.0,-6.0,\"{\"\"author\"\":\"\"Truant\"\",\"\"unreliable\"\":true,\"\"depth\"\":4}\""
            , "Hall,610.0,28.0,-11.0,\"{\"\"author\"\":\"\"Zampano\"\",\"\"unreliable\"\":false,\"\"depth\"\":5}\""
            ]
          qStep = from @CorridorS ≫ keep (neg (#footnote .: #unreliable)) ≫ by (#footnote .: #author) count
          qZoom = from @CorridorS ≫ zoom #footnote (keep (#depth .>= 4) ≫ by #author count)
      assertEqual "JSON-in-CSV (.:)" (Right (M.fromList [("Zampano", 2)])) (runCsv qStep jCsv)
      assertEqual "JSON-in-CSV zoom" (Right (M.fromList [("Truant", 1), ("Zampano", 1)])) (runCsv qZoom jCsv)

  , testCase "Red-team regressions: csvMaxRowBytes DoS, >64KiB blank/comment preamble, BOM, unbound scan, MemBatchSource ColOpt*" $ do
      -- 1. csvMaxRowBytes enforcement (both oversized single row and >64 KiB no-newline row)
      let bigLine = "a,b\n" <> BS.replicate 70000 0x78 <> ",1\n"
          optsLim = defaultCsvOptions { COpts.csvMaxRowBytes = Just 4096 }
      withSystemTempFile "dos_bigline.csv" $ \fp h -> do
        BS.hPut h bigLine >> hClose h
        r1 <- run (csvFileWith optsLim fp) (fromAny ≫ count)
        r2 <- runM (csvFileWith optsLim fp) (liftQuery (fromAny ≫ count))
        assertBool ("csvFile csvMaxRowBytes must fail with RowTooLarge, got " ++ show r1) $ case r1 of
          Left (CsvSourceError (CsvE.ScanFailure (CsvE.RowTooLarge _))) -> True
          _ -> False
        assertBool ("csvFileM csvMaxRowBytes must fail with RowTooLarge, got " ++ show r2) $ case r2 of
          Left (CsvSourceError (CsvE.ScanFailure (CsvE.RowTooLarge _))) -> True
          _ -> False
      -- Single-chunk oversized row (< 64 KiB file, row > limit)
      let smallBig = "a,b\n" <> BS.replicate 300 0x78 <> ",1\n"
          optsTiny = defaultCsvOptions { COpts.csvMaxRowBytes = Just 100 }
      withSystemTempFile "dos_small.csv" $ \fp h -> do
        BS.hPut h smallBig >> hClose h
        r3 <- run (csvFileWith optsTiny fp) (fromAny ≫ count)
        assertBool ("single-chunk csvMaxRowBytes must fail with RowTooLarge, got " ++ show r3) $ case r3 of
          Left (CsvSourceError (CsvE.ScanFailure (CsvE.RowTooLarge _))) -> True
          _ -> False
      -- 2. Blank/comment-only >64 KiB first chunk + UTF-8 BOM + leading blank lines
      let preamble = "\xEF\xBB\xBF" <> BS.concat (replicate 3000 "# comment preamble line padding 1234567890\n\n")
          withPreamble = preamble <> "exchange,symbol,price,qty\n# mid comment\n\nIEX,AAPL,10.5,3\n\nNYSE,NVDA,20.5,7\n"
          optsComm = defaultCsvOptions { COpts.csvCommentChar = Just 0x23 }
          cfgSmallChunk = defaultRunConfig { rcFileChunkBytes = 65536, rcBatchSize = 64, rcMinParallelBytes = 128 }
      withSystemTempFile "preamble.csv" $ \fp h -> do
        BS.hPut h withPreamble >> hClose h
        rMem  <- runWith cfgSmallChunk (csvBytesWith optsComm withPreamble) (from @RowS ≫ (count &&& sumInt64Of #qty))
        rPar  <- runWith cfgSmallChunk (csvParWith   optsComm withPreamble) (from @RowS ≫ (count &&& sumInt64Of #qty))
        rFile <- runWith cfgSmallChunk (csvFileWith  optsComm fp)           (from @RowS ≫ (count &&& sumInt64Of #qty))
        rFileM <- runWithM cfgSmallChunk (csvFileWith optsComm fp)          (liftQuery (from @RowS ≫ (count &&& sumInt64Of #qty)))
        assertEqual "preamble csvBytes" (Right (2, 10)) rMem
        assertEqual "preamble csvPar"   (Right (2, 10)) rPar
        assertEqual "preamble csvFile"  (Right (2, 10)) rFile
        assertEqual "preamble csvFileM" (Right (2, 10)) rFileM
      -- 3. Unbound stateful scans inside Expr return CustomQueryError instead of silent 4,096-row reset
      let sampleCsv = "exchange,symbol,price,qty\nIEX,AAPL,10,1\nIEX,AAPL,15,2\n"
      assertBool "unbound scan in sumOf returns Left CustomQueryError" $ case runCsv (from @RowS ≫ sumOf (#price ⨟ diff)) sampleCsv of
        Left (CustomQueryError _) -> True; _ -> False
      assertBool "unbound scan in keep returns Left CustomQueryError" $ case runCsv (from @RowS ≫ keep ((#price ⨟ diff) .> 0) ≫ count) sampleCsv of
        Left (CustomQueryError _) -> True; _ -> False
      assertBool "compound scan in (≔) returns Left CustomQueryError" $ case runCsv (from @RowS ≫ #z ≔ (#price ⨟ diff) + 1 ≫ count) sampleCsv of
        Left (CustomQueryError _) -> True; _ -> False
      -- 4. MemBatchSource ColOpt* predicates (eval*Mask on ColOptDouble, ColOptInt64, ColOptText)
      let optBf = memBatch 4
            [ ("od", ColOptDouble (VP.fromList [1.0, 99.0, 5.0, 10.0]) (maskFromList [True, False, True, True]))
            , ("oi", ColOptInt64  (VP.fromList [1,   99,   5,   10  ]) (maskFromList [True, False, True, True]))
            , ("ot", ColOptText   (V.fromList  [Just "alpha", Nothing, Just "beta", Just "alpine"]))
            ]
          qOptMem = fromAny
            ≫ ( (,,,,)
                  <$> countWhere (double #od .>= 5.0)
                  <*> countWhere (int64  #oi .>= 5)
                  <*> countWhere (text   #ot .== "alpha")
                  <*> countWhere (text   #ot `oneOf` ["alpha", "beta"])
                  <*> countWhere (startsWith (text #ot) "alp")
              )
      assertEqual "MemBatchSource ColOpt* predicates" (Right (2, 2, 1, 2, 2)) (runMem qOptMem [optBf])
      -- 5. Bad Bool error propagation on both fast and slow paths (including under neg)
      let badBoolCsv = "b\ntrue\nmaybe\n"
          cfgFast = defaultRunConfig { rcProjectedFastPath = True, rcMinFastPathBytes = 0 }
          cfgSlow = defaultRunConfig { rcProjectedFastPath = False }
      assertBool "bad Bool fast path errors" $ case runCsvWithConfig cfgFast defaultCsvOptions (from @'[ "b" ::: Bool ] ≫ countWhere (neg #b)) badBoolCsv of
        Left (CsvSourceError _) -> True; _ -> False
      assertBool "bad Bool slow path errors" $ case runCsvWithConfig cfgSlow defaultCsvOptions (from @'[ "b" ::: Bool ] ≫ countWhere (neg #b)) badBoolCsv of
        Left (CsvSourceError _) -> True; _ -> False
  ]

--------------------------------------------------------------------------------
-- 5. General Adversarial Property Classes (Eliminating Entire Bug Classes)
--------------------------------------------------------------------------------

type AdvRowS =
  '[ "k"    ::: Text
   , "flag" ::: Bool
   , "n"    ::: Int64
   , "x"    ::: Double
   , "pad"  ::: Text
   ]

sameDouble :: Double -> Double -> Bool
sameDouble a b
  | isNaN a && isNaN b = True
  | isInfinite a && isInfinite b = signum a == signum b
  | otherwise = approxEqD a b

sameMaybeDouble :: Maybe Double -> Maybe Double -> Bool
sameMaybeDouble Nothing  Nothing  = True
sameMaybeDouble (Just a) (Just b) = sameDouble a b
sameMaybeDouble _        _        = False

sameDoubleList :: [Double] -> [Double] -> Bool
sameDoubleList xs ys = length xs == length ys && and (zipWith sameDouble xs ys)

sameDoubleVec :: VP.Vector Double -> VP.Vector Double -> Bool
sameDoubleVec a b = sameDoubleList (VP.toList a) (VP.toList b)

-- | Property Class 1: Universal CSV backend equivalence across adversarial CSVs.
-- All 5 backends (csvBytes fast, csvBytes slow, csvPar, csvFile, csvFileM) MUST
-- agree on both Right results AND Left error presence!
prop_universalCsvBackendEquivalence :: Property
prop_universalCsvBackendEquivalence = withTests 120 $ property $ do
  skipBlank <- forAll Gen.bool
  useComm   <- forAll Gen.bool
  raggedPol <- forAll $ Gen.element [COpts.AllowExtraColumns, COpts.AllowMissingColumns, COpts.StrictColumnCount]
  quoteMode <- forAll $ Gen.element [COpts.StrictQuotes, COpts.LenientQuotes]
  valUtf8   <- forAll Gen.bool
  nullVals  <- forAll $ Gen.element [[BS.empty], []]
  useCrlf   <- forAll Gen.bool
  addBom    <- forAll Gen.bool
  badUtf8   <- forAll $ Gen.frequency [(5, pure False), (1, pure True)]
  nRows     <- forAll $ Gen.int (Range.linear 1 110)

  let eol = if useCrlf then "\r\n" else "\n"
      genKey = Gen.element ["A", "B", "C", "D", ""]
      genBoolCell = Gen.frequency
        [ (6, Gen.element ["true", "TRUE", "false", "FALSE", "1", "0"])
        , (1, Gen.element ["t", "f", "test", "FXXXX", "TrUeX", ""])
        ]
      genIntCell = Gen.frequency
        [ (6, BS.pack . map (fromIntegral . fromEnum) . show <$> Gen.int64 (Range.linear (-1000) 1000))
        , (2, Gen.element ["-9223372036854775808", "9223372036854775807", "000000000000000000001", "+42", "-0"])
        , (1, Gen.element ["9223372036854775808", "-9223372036854775809", "9999999999999999999", "abc", ""])
        ]
      genDblCell = Gen.frequency
        [ (6, BS.pack . map (fromIntegral . fromEnum) . show . (\k -> fromIntegral k / 4.0 :: Double) <$> Gen.int (Range.linear (-200) 200))
        , (1, Gen.element ["NaN", "Inf", "-Inf", "-0.0", "1e16"])
        , (1, Gen.element ["bad_dbl", ""])
        ]
      genPadCell = Gen.frequency
        [ (4, Gen.element ["p", "hello", BS.replicate 58 0x61, BS.replicate 63 0x62])
        , (2, Gen.element ["\"quoted,cell\"", "\"say \"\"hi\"\"\"", "\"multi\nline\""])
        ]
      genLine = Gen.frequency
        [ (12, do
            k <- genKey; b <- genBoolCell; i <- genIntCell; d <- genDblCell; p <- genPadCell
            pure (BS.intercalate "," [k, b, i, d, p] <> eol))
        , (2, pure eol) -- blank line
        , (2, pure ("# comment line" <> eol))
        , (1, do -- ragged short row (2 columns)
            k <- genKey; b <- genBoolCell
            pure (k <> "," <> b <> eol))
        , (1, do -- ragged wide row (6 columns)
            k <- genKey; b <- genBoolCell; i <- genIntCell; d <- genDblCell; p <- genPadCell
            pure (BS.intercalate "," [k, b, i, d, p, "extra"] <> eol))
        ]
  leadNoise <- forAll $ Gen.list (Range.linear 0 3) (Gen.element [eol, "# lead comment" <> eol])
  bodyLines <- forAll $ Gen.list (Range.singleton nRows) genLine
  let utf8Tail = if badUtf8 then "A,true,1,1.0,bad\xC0\xAF" <> eol else BS.empty
      bomPfx   = if addBom then "\xEF\xBB\xBF" else BS.empty
      csvBS    = bomPfx <> BS.concat leadNoise <> "k,flag,n,x,pad" <> eol <> BS.concat bodyLines <> utf8Tail
      opts = defaultCsvOptions
        { COpts.csvSkipBlankLines = skipBlank
        , COpts.csvCommentChar    = if useComm then Just 0x23 else Nothing
        , COpts.csvRaggedRows     = raggedPol
        , COpts.csvQuoteMode      = quoteMode
        , COpts.csvValidateUtf8   = valUtf8
        , COpts.csvNullValues     = nullVals
        }
      cfgFast = defaultRunConfig { rcProjectedFastPath = True,  rcMinFastPathBytes = 0, rcBatchSize = 64 }
      cfgSlow = defaultRunConfig { rcProjectedFastPath = False, rcBatchSize = 64 }
      cfgPar  = defaultRunConfig { rcProjectedFastPath = True,  rcMinFastPathBytes = 0, rcMinParallelBytes = 64, rcBatchSize = 64, rcMaxThreads = Just 3 }

      qCount :: Query AdvRowS Int
      qCount = from @AdvRowS ≫ count
      qPreds :: Query AdvRowS (Int, (Int, (Int, Int)))
      qPreds = from @AdvRowS ≫ (countWhere #flag &&& countWhere (neg #flag) &&& countWhere (#n .>= 0) &&& countWhere (neg (#n .>= 0)))
      qAggs  :: Query AdvRowS (Int64, (V.Vector Text, (VP.Vector Double, M.Map Text Int)))
      qAggs  = from @AdvRowS ≫ (sumInt64Of #n &&& vectorText #k &&& vectorDouble #x &&& by #k count)
      qScan  :: Query AdvRowS (VP.Vector Double)
      qScan  = from @AdvRowS ≫ #d ≔ #x ⨟ diff ⨟ rollingSum 3 ≫ vectorDouble #d

      assertSameEq :: (Eq a, Show a) => [Either QueryError a] -> PropertyT IO ()
      assertSameEq [] = pure ()
      assertSameEq (r0:rs) = forM_ rs $ \r -> case (r0, r) of
        (Left _, Left _)   -> pure ()
        (Right a, Right b) -> a === b
        _ -> annotate ("Backend mismatch: " ++ show r0 ++ " vs " ++ show r) >> failure

      assertSameVecD :: [Either QueryError (VP.Vector Double)] -> PropertyT IO ()
      assertSameVecD [] = pure ()
      assertSameVecD (r0:rs) = forM_ rs $ \r -> case (r0, r) of
        (Left _, Left _)   -> pure ()
        (Right a, Right b) -> assert (sameDoubleVec a b)
        _ -> annotate ("Backend mismatch: " ++ show r0 ++ " vs " ++ show r) >> failure

      assertSameAggs :: [Either QueryError (Int64, (V.Vector Text, (VP.Vector Double, M.Map Text Int)))] -> PropertyT IO ()
      assertSameAggs [] = pure ()
      assertSameAggs (r0:rs) = forM_ rs $ \r -> case (r0, r) of
        (Left _, Left _) -> pure ()
        (Right (s1, (ks1, (xs1, g1))), Right (s2, (ks2, (xs2, g2)))) -> do
          s1 === s2
          ks1 === ks2
          assert (sameDoubleVec xs1 xs2)
          g1 === g2
        _ -> annotate ("Backend mismatch: " ++ show r0 ++ " vs " ++ show r) >> failure

  (rCnts, rPrds, rAggs, rScns) <- evalIO $ withSystemTempFile "adv_equiv.csv" $ \fp h -> do
    BS.hPut h csvBS >> hClose h
    let runAll :: Query AdvRowS a -> IO [Either QueryError a]
        runAll q = sequence
          [ runWith cfgFast (csvBytesWith opts csvBS) q
          , runWith cfgSlow (csvBytesWith opts csvBS) q
          , runWith cfgPar  (csvParWith   opts csvBS) q
          , runWith cfgFast (csvFileWith  opts fp) q
          , runWithM cfgFast (csvFileWith opts fp) (liftQuery q)
          ]
    (,,,) <$> runAll qCount <*> runAll qPreds <*> runAll qAggs <*> runAll qScan

  assertSameEq rCnts
  assertSameEq rPrds
  assertSameAggs rAggs
  assertSameVecD rScns

-- | Property Class 2: Mask narrowing (`on`/`↓`, `split`, `branch`, `by ... (↓)`,
-- `first*`, `ifMask`/`ifMaskInt64`, `↓ stage`) must NEVER force malformed cells
-- on excluded rows and must match a pure Haskell oracle!
prop_maskNarrowingAndLazyEval :: Property
prop_maskNarrowingAndLazyEval = withTests 100 $ property $ do
  nRows <- forAll $ Gen.int (Range.linear 70 180)
  rows  <- forAll $ Gen.list (Range.singleton nRows) $ do
    k <- Gen.element ["A", "B", "C"]
    g <- Gen.bool
    x <- (\v -> fromIntegral v / 2.0 :: Double) <$> Gen.int (Range.linear (-50) 50)
    n <- Gen.int64 (Range.linear (-50) 50)
    pure (k, g, x, n)

  -- Rows with g == False have INTENTIONALLY MALFORMED x & n cells!
  let csvPoison = LBS.toStrict . BB.toLazyByteString $
        "k,g,x,n\n" <>
        foldMap (\(k, g, x, n) ->
          BB.stringUtf8 (T.unpack k) <> "," <>
          (if g then "true," <> BB.doubleDec x <> "," <> BB.int64Dec n
                else "false,POISON_DBL,POISON_INT") <> "\n") rows
      -- Clean CSV for testing `g ↓ (#x ≔ #x ⨟ diff)` and `g ↓ keep (#n .> 0)` across csvBytes & csvPar
      csvClean = LBS.toStrict . BB.toLazyByteString $
        "k,g,x,n\n" <>
        foldMap (\(k, g, x, n) ->
          BB.stringUtf8 (T.unpack k) <> "," <>
          (if g then "true" else "false") <> "," <>
          BB.doubleDec x <> "," <> BB.int64Dec n <> "\n") rows

      cfgFast = defaultRunConfig { rcBatchSize = 64, rcProjectedFastPath = True, rcMinFastPathBytes = 0 }
      cfgSlow = defaultRunConfig { rcBatchSize = 64, rcProjectedFastPath = False }
      cfgPar  = defaultRunConfig { rcBatchSize = 64, rcMinParallelBytes = 128, rcMaxThreads = Just 3 }

      customSumX :: Sink s Double
      customSumX = pureSink 0.0
        (\acc bf -> do
           v <- readColDouble "x" bf
           Right (acc + maskSumDouble (bfActive bf) v))
        (+) id (NeedCols ["x"])

      qPoison :: Query '[ "k" ::: Text, "g" ::: Bool, "x" ::: Double, "n" ::: Int64 ]
        ( (Int, (Double, (Int64, (Maybe Double, Maybe Int64))))
        , ( ((Int, Int), (Double, Int))
          , ( M.Map Text (Int, Double)
            , ( M.Map Text Double
              , (Double, Int64)
              )
            )
          )
        )
      qPoison = from @'[ "k" ::: Text, "g" ::: Bool, "x" ::: Double, "n" ::: Int64 ]
        ≫ #y ≔ ifMask #g #x 0.0
        ≫ #m ≔ ifMaskInt64 #g #n 0
        ≫ ( (#g ↓ (count &&& sumOf #x &&& sumInt64Of #n &&& firstDouble #x &&& firstInt64 #n))
            &&& (split #g count &&& branch #g (sumOf #x) count)
            &&& by #k (#g ↓ (count &&& sumOf #x))
            &&& by #k (#g ↓ customSumX)
            &&& (sumOf #y &&& sumInt64Of #m)
          )

      liveRows  = [(k, x, n) | (k, True, x, n) <- rows]
      deadCnt   = length [() | (_, False, _, _) <- rows]
      refCnt    = length liveRows
      refSumX   = sum [x | (_, x, _) <- liveRows]
      refSumN   = sum [n | (_, _, n) <- liveRows]
      refFstX   = case liveRows of { ((_, x, _):_) -> Just x; [] -> Nothing }
      refFstN   = case liveRows of { ((_, _, n):_) -> Just n; [] -> Nothing }
      allKeys   = M.fromList [(k, ()) | (k, _, _, _) <- rows]
      refByK    = M.mapWithKey (\k () ->
                    let xs = [x | (k', True, x, _) <- rows, k' == k]
                    in (length xs, sum xs)) allKeys
      refByKCustom = M.map snd refByK

  forM_ [ (cfgFast, csvBytes csvPoison)
        , (cfgSlow, csvBytes csvPoison)
        , (cfgPar,  csvPar   csvPoison)
        ] $ \(cfg, src) -> do
    res <- evalIO (runWith cfg src qPoison)
    case res of
      Left err -> annotate ("Unexpected error on guarded malformed rows: " ++ show err) >> failure
      Right ((c, (sx, (sn, (fx, fn)))), ((spl, br), (byK, (byKC, (sy, sm))))) -> do
        c === refCnt
        assert (approxEqD sx refSumX)
        sn === refSumN
        fx === refFstX
        fn === refFstN
        spl === (refCnt, deadCnt)
        assert (approxEqD (fst br) refSumX)
        snd br === deadCnt
        M.keys byK === M.keys refByK
        forM_ (M.toList refByK) $ \(k, (ec, es)) -> case M.lookup k byK of
          Nothing -> failure
          Just (ac, aSum) -> ac === ec >> assert (approxEqD aSum es)
        forM_ (M.toList refByKCustom) $ \(k, es) -> case M.lookup k byKC of
          Nothing -> failure
          Just aSum -> assert (approxEqD aSum es)
        assert (approxEqD sy refSumX)
        sm === refSumN

  -- Restricted Stage with stateful scan (`g ↓ (#x ≔ #x ⨟ diff)`) + restricted `keep`
  let qRestrScan :: Query '[ "k" ::: Text, "g" ::: Bool, "x" ::: Double, "n" ::: Int64 ] (VP.Vector Double, Int)
      qRestrScan = from @'[ "k" ::: Text, "g" ::: Bool, "x" ::: Double, "n" ::: Int64 ]
        ≫ (#g ↓ (#x ≔ #x ⨟ diff))
        ≫ (#g ↓ keep (#n .> 0))
        ≫ (vectorDouble #x &&& count)
      refRestr =
        let go _ [] = []
            go mPrev ((_, g, x, n):rs)
              | g =
                  let d = maybe 0.0 (\p -> x - p) mPrev
                  in (if n > 0 then [d] else []) ++ go (Just x) rs
              | otherwise = x : go mPrev rs
        in go Nothing rows
  assert (queryParallelism qRestrScan == SequentialOnly)
  rRSSeq <- evalIO (runWith cfgFast (csvBytes csvClean) qRestrScan)
  rRSPar <- evalIO (runWith cfgPar  (csvPar   csvClean) qRestrScan)
  rRSSeq === Right (VP.fromList refRestr, length refRestr)
  rRSPar === Right (VP.fromList refRestr, length refRestr)

  -- Restricted setter on poison CSV where `else` rows have malformed `#x` MUST propagate CsvSourceError!
  let hasBoth = any (\(_, g, _, _) -> g) rows && any (\(_, g, _, _) -> not g) rows
  if hasBoth
    then do
      rErr <- evalIO (runWith cfgFast (csvBytes csvPoison) (from @'[ "k" ::: Text, "g" ::: Bool, "x" ::: Double, "n" ::: Int64 ] ≫ (#g ↓ (#x %~ (+ 1.0))) ≫ count))
      case rErr of
        Left (CsvSourceError _) -> pure ()
        other -> annotate ("Expected CsvSourceError from malformed else-branch in blendOneCol, got " ++ show other) >> failure
    else pure ()

type FullRefCsvS =
  '[ "k"  ::: Text
   , "rd" ::: Double
   , "ri" ::: Int64
   , "rt" ::: Text
   , "rb" ::: Bool
   , "od" ::: Maybe Double
   , "oi" ::: Maybe Int64
   , "ot" ::: Maybe Text
   ]

type FullRefMemS =
  '[ "k"   ::: Text
   , "rd"  ::: Double
   , "ri"  ::: Int64
   , "rt"  ::: Text
   , "rb"  ::: Bool
   , "rw8" ::: Word8
   , "rw3" ::: Word32
   , "od"  ::: Maybe Double
   , "oi"  ::: Maybe Int64
   , "ot"  ::: Maybe Text
   ]

-- | Property Class 3: Joins (⋈ and ⟕) with ALL column types (Double, Int64,
-- Text, Bool, Word8, Word32, Maybe *) and bfLen > rtSize!
prop_joinAllColumnTypes :: Property
prop_joinAllColumnTypes = withTests 80 $ property $ do
  rtLen   <- forAll $ Gen.int (Range.linear 1 12)
  leftLen <- forAll $ Gen.int (Range.linear 35 110)
  refRows <- forAll $ Gen.list (Range.singleton rtLen) $ do
    k   <- Gen.element ["K0", "K1", "K2", "K3", "K4", "K5"]
    rd  <- (\v -> fromIntegral v / 2.0 :: Double) <$> Gen.int (Range.linear (-20) 20)
    ri  <- Gen.int64 (Range.linear (-100) 100)
    rt  <- Gen.element ["t1", "t2", "t3"]
    rb  <- Gen.bool
    rw8 <- Gen.word8 (Range.linear 0 250)
    rw3 <- Gen.word32 (Range.linear 0 10000)
    od  <- Gen.maybe ((\v -> fromIntegral v / 2.0 :: Double) <$> Gen.int (Range.linear (-20) 20))
    oi  <- Gen.maybe (Gen.int64 (Range.linear (-100) 100))
    ot  <- Gen.maybe (Gen.element ["m1", "m2"])
    pure (k, rd, ri, rt, rb, rw8, rw3, od, oi, ot)
  leftKeys <- forAll $ Gen.list (Range.singleton leftLen) (Gen.element ["K0", "K1", "K2", "K3", "K4", "K5", "MISS1", "MISS2"])

  -- Last-wins oracle Map
  let refMap = foldl' (\m r@(k, _, _, _, _, _, _, _, _, _) -> M.insert k r m) M.empty refRows
      refCsv = LBS.toStrict . BB.toLazyByteString $
        "k,rd,ri,rt,rb,od,oi,ot\n" <>
        foldMap (\(k, rd, ri, rt, rb, _, _, od, oi, ot) ->
          BB.stringUtf8 (T.unpack k) <> "," <> BB.doubleDec rd <> "," <> BB.int64Dec ri <> "," <>
          BB.stringUtf8 (T.unpack rt) <> "," <> (if rb then "true" else "false") <> "," <>
          maybe mempty BB.doubleDec od <> "," <> maybe mempty BB.int64Dec oi <> "," <>
          maybe mempty (BB.stringUtf8 . T.unpack) ot <> "\n") refRows
      refNdj = LBS.toStrict . BB.toLazyByteString $
        foldMap (\(k, rd, ri, rt, rb, _, _, od, oi, ot) ->
          "{\"k\":\"" <> BB.stringUtf8 (T.unpack k) <> "\",\"rd\":" <> BB.doubleDec rd <>
          ",\"ri\":" <> BB.int64Dec ri <> ",\"rt\":\"" <> BB.stringUtf8 (T.unpack rt) <>
          "\",\"rb\":" <> (if rb then "true" else "false") <>
          ",\"od\":" <> maybe "null" BB.doubleDec od <>
          ",\"oi\":" <> maybe "null" BB.int64Dec oi <>
          ",\"ot\":" <> maybe "null" (\t -> "\"" <> BB.stringUtf8 (T.unpack t) <> "\"") ot <> "}\n") refRows
      leftCsv = LBS.toStrict . BB.toLazyByteString $
        "k\n" <> foldMap (\k -> BB.stringUtf8 (T.unpack k) <> "\n") leftKeys

  rtCsv <- case indexCsv @FullRefCsvS #k refCsv of
    Left e  -> annotate (show e) >> failure
    Right r -> pure r
  rtNdj <- case indexNdjson @FullRefCsvS #k refNdj of
    Left e  -> annotate (show e) >> failure
    Right r -> pure r
  let rtMem :: RefTable "k" FullRefMemS
      rtMem = buildRefTableCols (V.fromList [k | (k,_,_,_,_,_,_,_,_,_) <- refRows])
        [ ("rd",  ColDouble    (VP.fromList [v | (_,v,_,_,_,_,_,_,_,_) <- refRows]))
        , ("ri",  ColInt64     (VP.fromList [v | (_,_,v,_,_,_,_,_,_,_) <- refRows]))
        , ("rt",  ColText      (V.fromList  [v | (_,_,_,v,_,_,_,_,_,_) <- refRows]))
        , ("rb",  ColBool      (maskFromList [v | (_,_,_,_,v,_,_,_,_,_) <- refRows]))
        , ("rw8", ColWord8     (VP.fromList [v | (_,_,_,_,_,v,_,_,_,_) <- refRows]))
        , ("rw3", ColWord32    (VP.fromList [v | (_,_,_,_,_,_,v,_,_,_) <- refRows]))
        , ("od",  ColOptDouble (VP.fromList [maybe 0.0 id v | (_,_,_,_,_,_,_,v,_,_) <- refRows])
                               (maskFromList [maybe False (const True) v | (_,_,_,_,_,_,_,v,_,_) <- refRows]))
        , ("oi",  ColOptInt64  (VP.fromList [maybe 0 id v | (_,_,_,_,_,_,_,_,v,_) <- refRows])
                               (maskFromList [maybe False (const True) v | (_,_,_,_,_,_,_,_,v,_) <- refRows]))
        , ("ot",  ColOptText   (V.fromList  [v | (_,_,_,_,_,_,_,_,_,v) <- refRows]))
        ]
      leftBf = memBatch leftLen [("k", ColText (V.fromList leftKeys))]

      -- Oracle for inner join
      innerMatched = [r | lk <- leftKeys, Just r <- [M.lookup lk refMap]]
      oInnerCsv =
        ( VP.fromList [rd | (_,rd,_,_,_,_,_,_,_,_) <- innerMatched]
        , VP.fromList [ri | (_,_,ri,_,_,_,_,_,_,_) <- innerMatched]
        , V.fromList  [rt | (_,_,_,rt,_,_,_,_,_,_) <- innerMatched]
        , length [() | (_,_,_,_,True,_,_,_,_,_) <- innerMatched]
        , VP.fromList [maybe (-99.0) id od | (_,_,_,_,_,_,_,od,_,_) <- innerMatched]
        , VP.fromList [maybe (-99)   id oi | (_,_,_,_,_,_,_,_,oi,_) <- innerMatched]
        , V.fromList  [maybe "NONE"  id ot | (_,_,_,_,_,_,_,_,_,ot) <- innerMatched]
        )
      oInnerW =
        ( VP.fromList [w8 | (_,_,_,_,_,w8,_,_,_,_) <- innerMatched]
        , VP.fromList [w3 | (_,_,_,_,_,_,w3,_,_,_) <- innerMatched]
        )
      -- Oracle for left join
      oLeft =
        ( VP.fromList [maybe (-99.0) (\(_,rd,_,_,_,_,_,_,_,_) -> rd) (M.lookup lk refMap) | lk <- leftKeys]
        , VP.fromList [maybe (-99)   (\(_,_,ri,_,_,_,_,_,_,_) -> ri) (M.lookup lk refMap) | lk <- leftKeys]
        , V.fromList  [maybe "NONE"  (\(_,_,_,rt,_,_,_,_,_,_) -> rt) (M.lookup lk refMap) | lk <- leftKeys]
        , VP.fromList [maybe (-99.0) (\(_,_,_,_,_,_,_,od,_,_) -> maybe (-99.0) id od) (M.lookup lk refMap) | lk <- leftKeys]
        , VP.fromList [maybe (-99)   (\(_,_,_,_,_,_,_,_,oi,_) -> maybe (-99)   id oi) (M.lookup lk refMap) | lk <- leftKeys]
        , V.fromList  [maybe "NONE"  (\(_,_,_,_,_,_,_,_,_,ot) -> maybe "NONE"  id ot) (M.lookup lk refMap) | lk <- leftKeys]
        )

      qInnerCsv rt = from @'[ "k" ::: Text ]
        ≫ #k ⋈ rt
        ≫ ( (,,,,,,)
              <$> vectorDouble #rd <*> vectorInt64 #ri <*> vectorText #rt
              <*> countWhere #rb
              <*> vectorDouble (coalesceDouble (-99.0) #od)
              <*> vectorInt64  (coalesceInt64  (-99)   #oi)
              <*> vectorText   (coalesceText   "NONE"  #ot)
          )
      qInnerMem = from @'[ "k" ::: Text ]
        ≫ #k ⋈ rtMem
        ≫ ( ( (,,,,,,)
                <$> vectorDouble #rd <*> vectorInt64 #ri <*> vectorText #rt
                <*> countWhere #rb
                <*> vectorDouble (coalesceDouble (-99.0) #od)
                <*> vectorInt64  (coalesceInt64  (-99)   #oi)
                <*> vectorText   (coalesceText   "NONE"  #ot)
            )
            &&& (vectorWord8 #rw8 &&& vectorWord32 #rw3)
          )
      qLeft rt = from @'[ "k" ::: Text ]
        ≫ #k ⟕ rt
        ≫ ( (,,,,,)
              <$> vectorDouble (coalesceDouble (-99.0) #rd)
              <*> vectorInt64  (coalesceInt64  (-99)   #ri)
              <*> vectorText   (coalesceText   "NONE"  #rt)
              <*> vectorDouble (coalesceDouble (-99.0) #od)
              <*> vectorInt64  (coalesceInt64  (-99)   #oi)
              <*> vectorText   (coalesceText   "NONE"  #ot)
          )

      cfgFast = defaultRunConfig { rcProjectedFastPath = True, rcMinFastPathBytes = 0, rcBatchSize = 64 }
      cfgSlow = defaultRunConfig { rcProjectedFastPath = False, rcBatchSize = 64 }

  evalIO (runWith cfgFast (csvBytes leftCsv) (qInnerCsv rtCsv)) >>= (=== Right oInnerCsv)
  evalIO (runWith cfgSlow (csvBytes leftCsv) (qInnerCsv rtNdj)) >>= (=== Right oInnerCsv)
  runMem qInnerMem [leftBf] === Right (oInnerCsv, oInnerW)
  evalIO (runWith cfgFast (csvBytes leftCsv) (qLeft rtCsv)) >>= (=== Right oLeft)
  evalIO (runWith cfgSlow (csvBytes leftCsv) (qLeft rtNdj)) >>= (=== Right oLeft)
  runMem (qLeft rtMem) [leftBf] === Right oLeft

type NdjMetaS =
  '[ "od"   ::: Maybe Double
   , "oi"   ::: Maybe Int64
   , "ot"   ::: Maybe Text
   , "flag" ::: Bool
   ]

type NdjFullS =
  '[ "d"    ::: Double
   , "n"    ::: Int64
   , "b"    ::: Bool
   , "t"    ::: Text
   , "meta" ::: Json NdjMetaS
   ]

-- | Property Class 4: NDJSON `has`, `nonNull`, `isPresent`, `isMissing`, `(.:)`,
-- and `zoom` across ALL JSON types (Double, Int64, Bool, Text, "", null, missing,
-- and nested Maybe fields).
prop_ndjsonHasZoomNestedOpt :: Property
prop_ndjsonHasZoomNestedOpt = withTests 100 $ property $ do
  nDocs <- forAll $ Gen.int (Range.linear 1 90)
  -- 0=missing, 1=null, 2=present
  docs <- forAll $ Gen.list (Range.singleton nDocs) $ do
    md   <- Gen.choice [pure Nothing, pure (Just Nothing), Just . Just . (\k -> fromIntegral k / 2.0 :: Double) <$> Gen.int (Range.linear (-20) 20)]
    mn   <- Gen.choice [pure Nothing, pure (Just Nothing), Just . Just <$> Gen.int64 (Range.linear (-20) 20)]
    mb   <- Gen.choice [pure Nothing, pure (Just Nothing), Just . Just <$> Gen.bool]
    mt   <- Gen.choice [pure Nothing, pure (Just Nothing), Just . Just <$> Gen.element ["", "ok", "hi"]]
    mod' <- Gen.choice [pure Nothing, pure (Just Nothing), Just . Just . (\k -> fromIntegral k / 2.0 :: Double) <$> Gen.int (Range.linear (-20) 20)]
    moi  <- Gen.choice [pure Nothing, pure (Just Nothing), Just . Just <$> Gen.int64 (Range.linear (-20) 20)]
    mot  <- Gen.choice [pure Nothing, pure (Just Nothing), Just . Just <$> Gen.element ["", "z1", "z2"]]
    fl   <- Gen.bool
    pure (md, mn, mb, mt, mod', moi, mot, fl)

  let renderOptField :: Text -> (a -> BB.Builder) -> Maybe (Maybe a) -> [BB.Builder]
      renderOptField _ _ Nothing           = []
      renderOptField k _ (Just Nothing)    = ["\"" <> BB.stringUtf8 (T.unpack k) <> "\":null"]
      renderOptField k f (Just (Just val)) = ["\"" <> BB.stringUtf8 (T.unpack k) <> "\":" <> f val]
      joinB [] = mempty
      joinB [x] = x
      joinB (x:xs) = x <> "," <> joinB xs
      ndjBS = LBS.toStrict . BB.toLazyByteString $
        foldMap (\(md, mn, mb, mt, mod', moi, mot, fl) ->
          let metaFields =
                renderOptField "od" BB.doubleDec mod'
                ++ renderOptField "oi" BB.int64Dec moi
                ++ renderOptField "ot" (\s -> "\"" <> BB.stringUtf8 (T.unpack s) <> "\"") mot
                ++ ["\"flag\":" <> (if fl then "true" else "false")]
              topFields =
                renderOptField "d" BB.doubleDec md
                ++ renderOptField "n" BB.int64Dec mn
                ++ renderOptField "b" (\v -> if v then "true" else "false") mb
                ++ renderOptField "t" (\s -> "\"" <> BB.stringUtf8 (T.unpack s) <> "\"") mt
                ++ ["\"meta\":{" <> joinB metaFields <> "}"]
          in "{" <> joinB topFields <> "}\n") docs

      isNonNullVal :: Maybe (Maybe a) -> Bool
      isNonNullVal (Just (Just _)) = True
      isNonNullVal _               = False
      isNonNullTxt :: Maybe (Maybe Text) -> Bool
      isNonNullTxt (Just (Just s)) = not (T.null s)
      isNonNullTxt _               = False

      qTop = from @NdjFullS
        ≫ ( (,,,,,,,,,)
              <$> countWhere (has #d)
              <*> countWhere (has #n)
              <*> countWhere (has #b)
              <*> countWhere (has #t)
              <*> countWhere (isPresent (#meta .: #od))
              <*> countWhere (isMissing (#meta .: #oi))
              <*> countWhere (isPresent (#meta .: #ot))
              <*> vectorDouble (coalesceDouble (-1.0) (#meta .: #od))
              <*> vectorInt64  (coalesceInt64  (-1)   (#meta .: #oi))
              <*> vectorText   (coalesceText   "MISS" (#meta .: #ot))
          )
      qZoom = from @NdjFullS
        ≫ zoom #meta
            ( from @NdjMetaS ≫
                ( (,,,)
                    <$> vectorDouble (coalesceDouble (-1.0) #od)
                    <*> vectorInt64  (coalesceInt64  (-1)   #oi)
                    <*> vectorText   (coalesceText   "MISS" #ot)
                    <*> countWhere (has #flag)
                )
            )
      oOd = VP.fromList [case mod' of { Just (Just v) -> v; _ -> -1.0 } | (_,_,_,_,mod',_,_,_) <- docs]
      oOi = VP.fromList [case moi  of { Just (Just v) -> v; _ -> -1   } | (_,_,_,_,_,moi,_,_)  <- docs]
      oOt = V.fromList  [case mot  of { Just (Just v) -> v; _ -> "MISS" } | (_,_,_,_,_,_,mot,_) <- docs]
      oTop =
        ( length [() | (md,_,_,_,_,_,_,_) <- docs, isNonNullVal md]
        , length [() | (_,mn,_,_,_,_,_,_) <- docs, isNonNullVal mn]
        , length [() | (_,_,mb,_,_,_,_,_) <- docs, isNonNullVal mb]
        , length [() | (_,_,_,mt,_,_,_,_) <- docs, isNonNullTxt mt]
        , length [() | (_,_,_,_,mod',_,_,_) <- docs, isNonNullVal mod']
        , length [() | (_,_,_,_,_,moi,_,_)  <- docs, not (isNonNullVal moi)]
        , length [() | (_,_,_,_,_,_,mot,_)  <- docs, isNonNullTxt mot]
        , oOd
        , oOi
        , oOt
        )
  runNdjson qTop ndjBS === Right oTop
  runNdjson qZoom ndjBS === Right (oOd, oOi, oOt, nDocs)

-- | Property Class 5: Flat vs Grouped vs Parallel NaN parity (`minOf`, `maxOf`,
-- `topK`, `variance`, `stdDev`) + `rollingSum`/`rollingMean` drift & NaN/Inf recovery!
prop_flatVsGroupedAndNaNParity :: Property
prop_flatVsGroupedAndNaNParity = withTests 100 $ property $ do
  nRows <- forAll $ Gen.int (Range.linear 70 160)
  kTop  <- forAll $ Gen.int (Range.linear 0 6)
  winW  <- forAll $ Gen.int (Range.linear 1 5)
  vals  <- forAll $ Gen.list (Range.singleton nRows) $ Gen.frequency
    [ (6, (\k -> fromIntegral k / 4.0 :: Double) <$> Gen.int (Range.linear (-100) 100))
    , (1, Gen.element [0.0 / 0.0, -0.0, 1.0 / 0.0, -1.0 / 0.0, 1e16, -1e16])
    ]
  -- Finite series with 1e16 cancellation spikes for exact rollingSum/rollingMean & variance check
  spikeVals <- forAll $ Gen.list (Range.singleton nRows) $ Gen.frequency
    [ (5, (\k -> fromIntegral k / 4.0 :: Double) <$> Gen.int (Range.linear (-50) 50))
    , (1, Gen.element [1e16, -1e16])
    ]

  let mkCsv xs = LBS.toStrict . BB.toLazyByteString $
        "g,x\n" <>
        foldMap (\x ->
          "G," <>
          (if isNaN x then "NaN"
           else if isInfinite x then (if x > 0 then "Inf" else "-Inf")
           else BB.doubleDec x) <> "\n") xs
      csvNan   = mkCsv vals
      csvSpike = mkCsv spikeVals
      cfgPar   = defaultRunConfig { rcBatchSize = 64, rcMinParallelBytes = 128, rcMaxThreads = Just 3 }
      cfgSeq   = defaultRunConfig { rcBatchSize = 64, rcProjectedFastPath = True, rcMinFastPathBytes = 0 }

      nonNans = filter (not . isNaN) vals
      oMin    = if null nonNans then Nothing else Just (minimum nonNans)
      oMax    = if null nonNans then Nothing else Just (maximum nonNans)
      oTopK   = take kTop (sortBy (\a b -> compare (Down a) (Down b)) nonNans)

      qNan :: Query '[ "g" ::: Text, "x" ::: Double ]
        ((Maybe Double, (Maybe Double, [Double])), M.Map Text (Maybe Double, (Maybe Double, [Double])))
      qNan = from @'[ "g" ::: Text, "x" ::: Double ]
        ≫ ( (minOf #x &&& maxOf #x &&& topK kTop #x)
            &&& by #g (minOf #x &&& maxOf #x &&& topK kTop #x)
          )

  forM_ [(cfgSeq, csvBytes csvNan), (cfgPar, csvPar csvNan)] $ \(cfg, src) -> do
    res <- evalIO (runWith cfg src qNan)
    case res of
      Left err -> annotate (show err) >> failure
      Right ((fMin, (fMax, fTop)), gMap) -> do
        assert (sameMaybeDouble fMin oMin)
        assert (sameMaybeDouble fMax oMax)
        assert (sameDoubleList fTop oTopK)
        case M.lookup "G" gMap of
          Nothing -> failure
          Just (gMinV, (gMaxV, gTopV)) -> do
            assert (sameMaybeDouble gMinV fMin)
            assert (sameMaybeDouble gMaxV fMax)
            assert (sameDoubleList gTopV fTop)

  -- Rolling sum & mean exact window oracle (including NaN/Inf recovery AND 1e16 spike recovery!)
  let exactWindowSum wSlice
        | any (\x -> isNaN x || isInfinite x) wSlice = sum wSlice
        | otherwise = fromRational (sum (map toRational wSlice)) :: Double
      oracleRollSum xs =
        [ exactWindowSum (take (min (i + 1) winW) (drop (max 0 (i - winW + 1)) xs))
        | i <- [0 .. length xs - 1]
        ]
      oracleRollMean xs =
        [ let wSlice = take (min (i + 1) winW) (drop (max 0 (i - winW + 1)) xs)
          in exactWindowSum wSlice / fromIntegral (length wSlice)
        | i <- [0 .. length xs - 1]
        ]
      qRoll :: Query '[ "g" ::: Text, "x" ::: Double ] (VP.Vector Double, VP.Vector Double)
      qRoll = from @'[ "g" ::: Text, "x" ::: Double ]
        ≫ #rs ≔ #x ⨟ rollingSum winW
        ≫ #rm ≔ #x ⨟ rollingMean winW
        ≫ (vectorDouble #rs &&& vectorDouble #rm)

  -- Check on NaN/Inf series (recovery after NaN/Inf leaves the window!)
  rNanSeq <- evalIO (runWith cfgSeq (csvBytes csvNan) qRoll)
  rNanPar <- evalIO (runWith cfgPar (csvPar   csvNan) qRoll)
  let oNanRS = oracleRollSum vals
      oNanRM = oracleRollMean vals
  assert (sameDoubleList (runScanList (rollingSum winW) vals) oNanRS)
  assert (sameDoubleList (runScanList (rollingMean winW) vals) oNanRM)
  assert (sameDoubleList (VP.toList (rollingSumDouble winW (VP.fromList vals))) oNanRS)
  assert (sameDoubleList (VP.toList (rollingMeanDouble winW (VP.fromList vals))) oNanRM)
  forM_ [rNanSeq, rNanPar] $ \res -> case res of
    Left err -> annotate (show err) >> failure
    Right (rs, rm) -> do
      assert (sameDoubleList (VP.toList rs) oNanRS)
      assert (sameDoubleList (VP.toList rm) oNanRM)

  -- Check on 1e16 cancellation spike series (exact recovery both during and after 1e16 spike!)
  let oracleExactRollSum xs =
        [ fromRational (sum (map toRational (take (min (i + 1) winW) (drop (max 0 (i - winW + 1)) xs)))) :: Double
        | i <- [0 .. length xs - 1]
        ]
      oracleExactRollMean xs =
        [ let wSlice = take (min (i + 1) winW) (drop (max 0 (i - winW + 1)) xs)
          in fromRational (sum (map toRational wSlice) / fromIntegral (length wSlice)) :: Double
        | i <- [0 .. length xs - 1]
        ]
  rSpSeq <- evalIO (runWith cfgSeq (csvBytes csvSpike) qRoll)
  rSpPar <- evalIO (runWith cfgPar (csvPar   csvSpike) qRoll)
  let oSpRS = oracleExactRollSum spikeVals
      oSpRM = oracleExactRollMean spikeVals
  forM_ [rSpSeq, rSpPar] $ \res -> case res of
    Left err -> annotate (show err) >> failure
    Right (rs, rm) -> do
      assert (sameDoubleList (VP.toList rs) oSpRS)
      assert (sameDoubleList (VP.toList rm) oSpRM)

  -- Variance / stdDev flat vs grouped vs parallel parity
  let qVar :: Query '[ "g" ::: Text, "x" ::: Double ] ((Maybe Double, Maybe Double), M.Map Text (Maybe Double, Maybe Double))
      qVar = from @'[ "g" ::: Text, "x" ::: Double ]
        ≫ ((variance #x &&& stdDev #x) &&& by #g (variance #x &&& stdDev #x))
  rVarSeq <- evalIO (runWith cfgSeq (csvBytes csvSpike) qVar)
  rVarPar <- evalIO (runWith cfgPar (csvPar   csvSpike) qVar)
  case (rVarSeq, rVarPar) of
    (Right ((fv1, fs1), gm1), Right ((fv2, fs2), gm2)) -> do
      assert (sameMaybeDouble fv1 fv2)
      assert (sameMaybeDouble fs1 fs2)
      case (M.lookup "G" gm1, M.lookup "G" gm2) of
        (Just (gv1, gs1), Just (gv2, gs2)) -> do
          assert (sameMaybeDouble gv1 fv1)
          assert (sameMaybeDouble gs1 fs1)
          assert (sameMaybeDouble gv2 fv2)
          assert (sameMaybeDouble gs2 fs2)
        _ -> failure
    _ -> failure

-- | Property Class 6: `emitCsvAll` with empty Batch 0 (matching rows only in
-- Batch 1+), `omit`, derived columns, and CSV/TSV/PSV/semicolon dialects, plus
-- dynamic reads after `omit` failing with `MissingField`!
prop_emitCsvAllOmitAndDialects :: Property
prop_emitCsvAllOmitAndDialects = withTests 80 $ property $ do
  dialect <- forAll $ Gen.element
    [ defaultCsvOptions
    , COpts.tsvOptions
    , COpts.psvOptions
    , COpts.semicolonOptions
    ]
  lineEnd <- forAll $ Gen.element [COpts.CRLF, COpts.LF]
  nBatch1 <- forAll $ Gen.int (Range.linear 1 50)
  let opts  = dialect { COpts.csvEncodeLineEnding = lineEnd }
      delim = COpts.csvDelimiter opts
      sepB  = BB.word8 delim
      eolB  = case lineEnd of { COpts.CRLF -> "\r\n"; COpts.LF -> "\n" }
      -- Batch 0 (64 rows) all have idx < 64 -> filtered out by keep (#idx .>= 64)!
      -- Batch 1+ (nBatch1 rows) all have idx >= 64 -> pass filter!
      allRows = [(fromIntegral i :: Int64, "S" <> T.pack (show (i `mod` 7)), fromIntegral i * 1.5 :: Double)
                | i <- [0 :: Int .. 64 + nBatch1 - 1]]
      rawBS = LBS.toStrict . BB.toLazyByteString $
        "idx" <> sepB <> "sym" <> sepB <> "val" <> eolB <>
        foldMap (\(i, s, v) ->
          BB.int64Dec i <> sepB <> BB.stringUtf8 (T.unpack s) <> sepB <> BB.doubleDec v <> eolB) allRows
      cfg = defaultRunConfig { rcBatchSize = 64 }
      qEmit :: Query '[ "idx" ::: Int64, "sym" ::: Text, "val" ::: Double ] BS.ByteString
      qEmit = from @'[ "idx" ::: Int64, "sym" ::: Text, "val" ::: Double ]
        ≫ keep (#idx .>= 64)
        ≫ #doubled ≔ #val * 2.0
        ≫ omit #val
        ≫ emitCsvAll
  emitted <- evalIO (runWith cfg (csvBytesWith opts rawBS) qEmit) >>= \case
    Left err -> annotate (show err) >> failure
    Right bs -> pure bs
  -- Re-parse emitted bytes strictly with the SAME dialect (StrictColumnCount verifies header width == row width!)
  let strictOpts = opts { COpts.csvRaggedRows = COpts.StrictColumnCount }
      qCheck :: Query '[ "idx" ::: Int64, "sym" ::: Text, "doubled" ::: Double ] (VP.Vector Int64, (V.Vector Text, VP.Vector Double))
      qCheck = from @'[ "idx" ::: Int64, "sym" ::: Text, "doubled" ::: Double ]
        ≫ (vectorInt64 #idx &&& vectorText #sym &&& vectorDouble #doubled)
      keptRows = drop 64 allRows
  reParsed <- evalIO (runWith cfg (csvBytesWith strictOpts emitted) qCheck)
  reParsed === Right
    ( VP.fromList [i | (i, _, _) <- keptRows]
    , ( V.fromList [s | (_, s, _) <- keptRows]
      , VP.fromList [v * 2.0 | (_, _, v) <- keptRows]
      )
    )
  -- Omitted column #val must NOT be present in emitted CSV
  rOmitted <- evalIO (runWith cfg (csvBytesWith strictOpts emitted) (fromAny ≫ sumOf (double #val)))
  rOmitted === Left (MissingField "val")
  -- Dynamic reads directly after `omit` in the SAME pipeline must fail with MissingField!
  forM_ [ defaultRunConfig { rcBatchSize = 64, rcProjectedFastPath = True, rcMinFastPathBytes = 0 }
        , defaultRunConfig { rcBatchSize = 64, rcProjectedFastPath = False }
        ] $ \c -> do
    r1 <- evalIO (runWith c (csvBytesWith opts rawBS) (fromAny ≫ omit #val ≫ sumOf (double #val)))
    r2 <- evalIO (runWith c (csvBytesWith opts rawBS) (fromAny ≫ omit #val ≫ keep (double #val .> 0) ≫ count))
    r3 <- evalIO (runWith c (csvBytesWith opts rawBS) (fromAny ≫ omit #sym ≫ by (text #sym) count))
    r1 === Left (MissingField "val")
    r2 === Left (MissingField "val")
    r3 === Left (MissingField "sym")

--------------------------------------------------------------------------------
-- 6. Trade Benchmark Differential Tests (CSV vs NDJSON vs Cassava vs Aeson vs Oracle)
--------------------------------------------------------------------------------

type TradeBenchS =
  '[ "id"       ::: Int64
   , "exchange" ::: Text
   , "symbol"   ::: Text
   , "price"    ::: Double
   , "fee"      ::: Double
   , "qty"      ::: Int64
   ]

data TradeBenchRow = TradeBenchRow
  { tbrId       :: !Int64
  , tbrExchange :: !Text
  , tbrSymbol   :: !Text
  , tbrPrice    :: !Double
  , tbrFee      :: !Double
  , tbrQty      :: !Int64
  } deriving (Show, Eq)

instance Cassava.FromNamedRecord TradeBenchRow where
  parseNamedRecord r =
    TradeBenchRow
      <$> r Cassava..: "id"
      <*> r Cassava..: "exchange"
      <*> r Cassava..: "symbol"
      <*> r Cassava..: "price"
      <*> r Cassava..: "fee"
      <*> r Cassava..: "qty"

instance Aeson.FromJSON TradeBenchRow where
  parseJSON = Aeson.withObject "TradeBenchRow" $ \o ->
    TradeBenchRow
      <$> o Aeson..: "id"
      <*> o Aeson..: "exchange"
      <*> o Aeson..: "symbol"
      <*> o Aeson..: "price"
      <*> o Aeson..: "fee"
      <*> o Aeson..: "qty"

tradeBenchRefCsv :: BS.ByteString
tradeBenchRefCsv = BS.intercalate "\n"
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

tradeBenchRefSector :: M.Map Text Text
tradeBenchRefSector = M.fromList
  [ ("AAPL", "Tech"),   ("NVDA", "Semis"),  ("MSFT", "Tech"),  ("GOOG", "Tech")
  , ("AMZN", "Retail"), ("META", "Social"), ("TSLA", "Auto"),  ("AVGO", "Semis")
  ]

encodeTradeBenchCsv30 :: [TradeBenchRow] -> BS.ByteString
encodeTradeBenchCsv30 rows = LBS.toStrict . BB.toLazyByteString $
  hdr <> foldMap encRow rows
  where
    hdr =
      BB.byteString
        "id,ts,region,exchange,account,desk,trader,symbol,isin,cusip,\
        \side,order_type,tif,venue,broker,price,bid,ask,spread,mid,\
        \fee,rebate,currency,qty,filled_qty,leaves_qty,status,flags,tag,note\n"
    encRow r =
      BB.int64Dec (tbrId r) <> BB.char7 ','
      <> BB.int64Dec (1700000000 + tbrId r) <> BB.byteString ",US-EAST,"
      <> BB.byteString (TE.encodeUtf8 (tbrExchange r)) <> BB.byteString ",ACC00192,EQ-PROP,TRD42,"
      <> BB.byteString (TE.encodeUtf8 (tbrSymbol r)) <> BB.byteString ",US0378331005,037833100,"
      <> BB.byteString "BUY,LIMIT,DAY,LIT,BRK9,"
      <> BB.doubleDec (tbrPrice r) <> BB.byteString ",188.45,188.55,0.10,188.50,"
      <> BB.doubleDec (tbrFee r) <> BB.byteString ",0.001,USD,"
      <> BB.int64Dec (tbrQty r) <> BB.byteString ",100,0,FILLED,0x01,alpha,standard note\n"

encodeTradeBenchNdjson :: [TradeBenchRow] -> BS.ByteString
encodeTradeBenchNdjson rows = LBS.toStrict . BB.toLazyByteString $ foldMap encRow rows
  where
    encRow r =
      BB.byteString "{\"id\":" <> BB.int64Dec (tbrId r)
      <> BB.byteString ",\"ts\":" <> BB.int64Dec (1700000000 + tbrId r)
      <> BB.byteString ",\"region\":\"US-EAST\",\"exchange\":\"" <> BB.byteString (TE.encodeUtf8 (tbrExchange r))
      <> BB.byteString "\",\"symbol\":\"" <> BB.byteString (TE.encodeUtf8 (tbrSymbol r))
      <> BB.byteString "\",\"price\":" <> BB.doubleDec (tbrPrice r)
      <> BB.byteString ",\"fee\":" <> BB.doubleDec (tbrFee r)
      <> BB.byteString ",\"qty\":" <> BB.int64Dec (tbrQty r)
      <> BB.byteString ",\"note\":\"standard note\"}\n"

mkDeterministicTradeRows :: Int -> [TradeBenchRow]
mkDeterministicTradeRows nRows =
  let exchanges = V.fromList ["NASDAQ", "NYSE", "BATS", "ARCA", "EDGX", "MEMX", "IEX", "MIAX"] :: V.Vector Text
      symbols   = V.fromList ["AAPL", "NVDA", "MSFT", "GOOG", "AMZN", "META", "TSLA", "AVGO"] :: V.Vector Text
  in [ TradeBenchRow
         { tbrId       = fromIntegral i
         , tbrExchange = exchanges V.! (i `mod` 8)
         , tbrSymbol   = symbols   V.! ((i * 7 + i `div` 8) `mod` 8)
         , tbrPrice    = fromIntegral (10000 + (i * 37) `mod` 50000) / 100.0
         , tbrFee      = 0.003
         , tbrQty      = fromIntegral (100 + (i * 173) `mod` 9900)
         }
     | i <- [0 .. nRows - 1]
     ]

data TradeBenchResults = TradeBenchResults
  { trSel  :: !(Int, (Int64, Maybe Double))
  , trGrp  :: !(M.Map Text (Int, Maybe Double, Double))
  , trMask :: !(Int, Int, Maybe Double, Double)
  , trJoin :: !(M.Map Text (Int, Maybe Double))
  , trScan :: !(Maybe Double, Maybe Double)
  , trLb   :: !(Maybe Double, Maybe Double)
  } deriving (Show)

oracleTradeAll :: [TradeBenchRow] -> TradeBenchResults
oracleTradeAll rows = TradeBenchResults
  { trSel  = oSel
  , trGrp  = oGrp
  , trMask = oMask
  , trJoin = oJoin
  , trScan = oScan
  , trLb   = oLb
  }
  where
    meanList [] = Nothing
    meanList xs = Just (sum xs / fromIntegral (length xs))

    maxList [] = Nothing
    maxList xs = Just (maximum xs)

    vwapRows rs =
      let den = sum (map tbrQty rs)
          num = sum [tbrPrice r * fromIntegral (tbrQty r) | r <- rs]
      in if den == 0 then Nothing else Just (num / fromIntegral den)

    -- 1. Selective IEX
    selRows = [r | r <- rows, tbrExchange r == "IEX", tbrQty r >= 8000]
    oSel    = (length selRows, (sum (map tbrQty selRows), meanList [tbrPrice r - tbrFee r | r <- selRows]))

    -- 2. GROUP BY + VWAP + rate
    grpRows = [r | r <- rows, tbrQty r >= 5000]
    grpMap  = M.fromListWith (\new old -> old ++ new) [(tbrExchange r, [r]) | r <- grpRows]
    oGrp    = M.map (\rs ->
                let n  = length rs
                    hi = length [() | r <- rs, tbrPrice r > 300.0]
                in (n, vwapRows rs, if n == 0 then 0.0 else fromIntegral hi / fromIntegral n)
              ) grpMap

    -- 3. Multi-Mask Pivot
    iexBig  = [r | r <- rows, tbrExchange r == "IEX", tbrQty r >= 8000]
    iexNotB = [r | r <- rows, tbrExchange r == "IEX", tbrQty r < 8000]
    iexHi   = [r | r <- rows, tbrExchange r == "IEX", tbrPrice r > 300.0]
    nTotal  = length rows
    oMask   = ( length iexBig
              , length iexNotB
              , vwapRows iexBig
              , if nTotal == 0 then 0.0 else fromIntegral (length iexHi) / fromIntegral nTotal
              )

    -- 4. Hash Join + GROUP BY sector
    iexRows = [r | r <- rows, tbrExchange r == "IEX"]
    joinMap = M.fromListWith (\new old -> old ++ new)
                [(sec, [r]) | r <- iexRows, Just sec <- [M.lookup (tbrSymbol r) tradeBenchRefSector]]
    oJoin   = M.map (\rs -> (length rs, vwapRows rs)) joinMap

    -- 5. Fused Mealy Scans (EWMA + RollingMean 20 on IEX prices)
    iexPxs  = map tbrPrice iexRows
    ewmas   = runScanList (ewma 0.1) iexPxs
    rm20s   = runScanList (rollingMean 20) iexPxs
    oScan   = (meanList ewmas, maxList rm20s)

    -- 6. ParallelLookbehind Fused Scan (diff >>> rollingMean 20 on all prices)
    trends  = runScanList (diff >>> rollingMean 20) (map tbrPrice rows)
    oLb     = (meanList trends, maxList trends)

tradeResultsAgree :: TradeBenchResults -> TradeBenchResults -> Bool
tradeResultsAgree a b =
  selEq (trSel a) (trSel b)
  && grpEq (trGrp a) (trGrp b)
  && maskEq (trMask a) (trMask b)
  && joinEq (trJoin a) (trJoin b)
  && pairEq (trScan a) (trScan b)
  && pairEq (trLb a) (trLb b)
  where
    selEq (c1, (q1, m1)) (c2, (q2, m2)) = c1 == c2 && q1 == q2 && approxEqMaybeD m1 m2
    grpEq mA mB = M.keys mA == M.keys mB && all (\k ->
      let (c1, v1, r1) = mA M.! k
          (c2, v2, r2) = mB M.! k
      in c1 == c2 && approxEqMaybeD v1 v2 && approxEqD r1 r2) (M.keys mA)
    maskEq (a1, b1, v1, r1) (a2, b2, v2, r2) =
      a1 == a2 && b1 == b2 && approxEqMaybeD v1 v2 && approxEqD r1 r2
    joinEq mA mB = M.keys mA == M.keys mB && all (\k ->
      let (c1, v1) = mA M.! k
          (c2, v2) = mB M.! k
      in c1 == c2 && approxEqMaybeD v1 v2) (M.keys mA)
    pairEq (x1, y1) (x2, y2) = approxEqMaybeD x1 x2 && approxEqMaybeD y1 y2

runTradeBenchAll :: RunConfig -> Source -> RefTable "symbol" InstS -> IO (Either QueryError TradeBenchResults)
runTradeBenchAll cfg src refTbl = do
  let qSel =
        from @TradeBenchS
          ≫ keep (#exchange .== "IEX" ∧ #qty .>= 8000)
          ≫ (count &&& sumInt64Of #qty &&& mean (#price - #fee))
      qGrp =
        from @TradeBenchS
          ≫ keep (#qty .>= 5000)
          ≫ by #exchange ((,,) <$> count <*> vwap #price #qty <*> rate (#price .> 300.0))
      qMask =
        from @TradeBenchS
          ≫ mask #iex (#exchange .== "IEX")
          ≫ mask #big (#qty .>= 8000)
          ≫ mask #hi  (#price .> 300.0)
          ≫ ( (,,,) <$> ((#iex ∧ #big) ↓ count)
                    <*> ((#iex ∖ #big) ↓ count)
                    <*> ((#iex ∧ #big) ↓ vwap #price #qty)
                    <*> rate (#iex ∧ #hi)
            )
      qJoin =
        from @TradeBenchS
          ≫ keep (#exchange .== "IEX")
          ≫ #symbol ⋈ refTbl
          ≫ by #sector (count &&& vwap #price #qty)
      qScan =
        from @TradeBenchS
          ≫ keep (#exchange .== "IEX")
          ≫ #ewma ≔ #price ⨟ ewma 0.1
          ≫ #rm20 ≔ #price ⨟ rollingMean 20
          ≫ (mean #ewma &&& maxOf #rm20)
      qLb =
        from @TradeBenchS
          ≫ #trend ≔ #price ⨟ diff ⨟ rollingMean 20
          ≫ (mean #trend &&& maxOf #trend)
  r1 <- runWith cfg src qSel
  r2 <- runWith cfg src qGrp
  r3 <- runWith cfg src qMask
  r4 <- runWith cfg src qJoin
  r5 <- runWith cfg src qScan
  r6 <- runWith cfg src qLb
  pure (TradeBenchResults <$> r1 <*> r2 <*> r3 <*> r4 <*> r5 <*> r6)

decodeNdjsonLinesWith :: (BS.ByteString -> Either String a) -> BS.ByteString -> Either String [a]
decodeNdjsonLinesWith dec = go []
  where
    go acc bs
      | BS.null bs = Right (reverse acc)
      | otherwise =
          case BS.elemIndex 0x0A bs of
            Nothing ->
              let line = stripCR bs
              in if BS.null line then Right (reverse acc) else (\x -> reverse (x : acc)) <$> dec line
            Just idx ->
              let line = stripCR (BS.take idx bs)
                  rest = BS.drop (idx + 1) bs
              in if BS.null line
                   then go acc rest
                   else case dec line of
                     Left err -> Left err
                     Right x  -> go (x : acc) rest
    stripCR s
      | not (BS.null s) && BS.last s == 0x0D = BS.init s
      | otherwise = s

prop_tradeBenchDifferential :: Property
prop_tradeBenchDifferential = withTests 25 $ property $ do
  nRows <- forAll $ Gen.int (Range.linear 1 260)
  bsz   <- forAll $ Gen.element [64, 128, 4096]
  rows  <- forAll $ Gen.list (Range.singleton nRows) $ do
    i   <- Gen.int64 (Range.linear 0 100000)
    ex  <- Gen.element ["NASDAQ", "NYSE", "BATS", "ARCA", "EDGX", "MEMX", "IEX", "MIAX"]
    sym <- Gen.element ["AAPL", "NVDA", "MSFT", "GOOG", "AMZN", "META", "TSLA", "AVGO"]
    px  <- (\k -> fromIntegral k / 100.0) <$> Gen.int (Range.linear 10000 60000)
    qty <- Gen.int64 (Range.linear 100 10000)
    pure (TradeBenchRow i ex sym px 0.003 qty)

  let csvBS = encodeTradeBenchCsv30 rows
      ndjBS = encodeTradeBenchNdjson rows
      oPure = oracleTradeAll rows
  -- Verify cassava CSV decode & aeson NDJSON decode agree with the pure Haskell oracle
  cassRows <- case Cassava.decodeByName @TradeBenchRow (LBS.fromStrict csvBS) of
    Left err     -> annotate ("cassava failed: " ++ err) >> failure
    Right (_, v) -> pure (V.toList v)
  aesRows <- case decodeNdjsonLinesWith (Aeson.eitherDecodeStrict' @TradeBenchRow) ndjBS of
    Left err -> annotate ("aeson failed: " ++ err) >> failure
    Right rs -> pure rs
  let oCass = oracleTradeAll cassRows
      oAes  = oracleTradeAll aesRows
  assert (tradeResultsAgree oPure oCass)
  assert (tradeResultsAgree oPure oAes)

  refTbl <- case indexCsv @InstS #symbol tradeBenchRefCsv of
    Left err -> annotate (show err) >> failure
    Right rt -> pure rt

  let cfgFast = defaultRunConfig { rcProjectedFastPath = True,  rcMinFastPathBytes = 0, rcBatchSize = bsz }
      cfgSlow = defaultRunConfig { rcProjectedFastPath = False, rcBatchSize = bsz }
      cfgPar  = defaultRunConfig { rcMinParallelBytes = 64, rcBatchSize = bsz }
      cfgStd  = defaultRunConfig { rcBatchSize = bsz }

  modeResults <- evalIO $
    withSystemTempFile "talos_trade_diff.csv" $ \csvPath hCsv ->
      withSystemTempFile "talos_trade_diff.ndjson" $ \ndjPath hNdj -> do
        BS.hPut hCsv csvBS >> hClose hCsv
        BS.hPut hNdj ndjBS >> hClose hNdj
        rCsvFast <- runTradeBenchAll cfgFast (csvBytes csvBS)    refTbl
        rCsvSlow <- runTradeBenchAll cfgSlow (csvBytes csvBS)    refTbl
        rCsvPar  <- runTradeBenchAll cfgPar  (csvPar csvBS)      refTbl
        rCsvFile <- runTradeBenchAll cfgStd  (csvFile csvPath)   refTbl
        rNdjMem  <- runTradeBenchAll cfgStd  (ndjsonBytes ndjBS) refTbl
        rNdjPar  <- runTradeBenchAll cfgPar  (ndjsonPar ndjBS)   refTbl
        rNdjFile <- runTradeBenchAll cfgStd  (ndjsonFile ndjPath) refTbl
        pure
          [ ("csvBytes-fast", rCsvFast)
          , ("csvBytes-slow", rCsvSlow)
          , ("csvPar",        rCsvPar)
          , ("csvFile",       rCsvFile)
          , ("ndjsonBytes",   rNdjMem)
          , ("ndjsonPar",     rNdjPar)
          , ("ndjsonFile",    rNdjFile)
          ]
  forM_ modeResults $ \(lbl, eRes) -> case eRes of
    Left err -> annotate (lbl ++ " failed: " ++ show err) >> failure
    Right r  -> do
      annotate (lbl ++ " vs oracle:\n  got: " ++ show r ++ "\n  exp: " ++ show oPure)
      assert (tradeResultsAgree oPure r)

test_tradeBenchDeterministic5000 :: TestTree
test_tradeBenchDeterministic5000 =
  testCase "Deterministic 5,000-row multi-batch 30-col Trade Benchmark (7 modes vs Cassava vs Aeson vs Oracle)" $ do
    let rows  = mkDeterministicTradeRows 5000
        csvBS = encodeTradeBenchCsv30 rows
        ndjBS = encodeTradeBenchNdjson rows
        oPure = oracleTradeAll rows
    cassRows <- case Cassava.decodeByName @TradeBenchRow (LBS.fromStrict csvBS) of
      Left err     -> assertBool ("cassava failed: " ++ err) False >> pure []
      Right (_, v) -> pure (V.toList v)
    aesRows <- case decodeNdjsonLinesWith (Aeson.eitherDecodeStrict' @TradeBenchRow) ndjBS of
      Left err -> assertBool ("aeson failed: " ++ err) False >> pure []
      Right rs -> pure rs
    assertBool "cassava matches pure oracle" (tradeResultsAgree oPure (oracleTradeAll cassRows))
    assertBool "aeson matches pure oracle"   (tradeResultsAgree oPure (oracleTradeAll aesRows))
    refTbl <- case indexCsv @InstS #symbol tradeBenchRefCsv of
      Left err -> assertBool (show err) False >> error "unreachable"
      Right rt -> pure rt
    let cfgFast = defaultRunConfig { rcProjectedFastPath = True, rcMinFastPathBytes = 0 }
        cfgSlow = defaultRunConfig { rcProjectedFastPath = False }
        cfgPar  = defaultRunConfig { rcMinParallelBytes = 64 }
    withSystemTempFile "talos_trade_5k.csv" $ \csvPath hCsv ->
      withSystemTempFile "talos_trade_5k.ndjson" $ \ndjPath hNdj -> do
        BS.hPut hCsv csvBS >> hClose hCsv
        BS.hPut hNdj ndjBS >> hClose hNdj
        modes <- sequence
          [ ("csvBytes-fast",) <$> runTradeBenchAll cfgFast (csvBytes csvBS) refTbl
          , ("csvBytes-slow",) <$> runTradeBenchAll cfgSlow (csvBytes csvBS) refTbl
          , ("csvPar",)        <$> runTradeBenchAll cfgPar  (csvPar csvBS)   refTbl
          , ("csvFile",)       <$> runTradeBenchAll defaultRunConfig (csvFile csvPath) refTbl
          , ("ndjsonBytes",)   <$> runTradeBenchAll defaultRunConfig (ndjsonBytes ndjBS) refTbl
          , ("ndjsonPar",)     <$> runTradeBenchAll cfgPar           (ndjsonPar ndjBS)   refTbl
          , ("ndjsonFile",)    <$> runTradeBenchAll defaultRunConfig (ndjsonFile ndjPath) refTbl
          ]
        forM_ modes $ \(lbl, eRes) -> case eRes of
          Left err -> assertBool (lbl ++ " failed: " ++ show err) False
          Right r  -> assertBool (lbl ++ " mismatch:\n  got: " ++ show r ++ "\n  exp: " ++ show oPure)
                        (tradeResultsAgree oPure r)

--------------------------------------------------------------------------------
-- 7. Bluesky Jetstream Differential Tests (NDJSON vs JSON-in-CSV vs Aeson vs Oracle)
--------------------------------------------------------------------------------

type BlueskyReplyS =
  '[ "root"   ::: Json '[ "uri" ::: Text, "cid" ::: Text ]
   , "parent" ::: Json '[ "uri" ::: Text, "cid" ::: Text ]
   ]

type BlueskyRecordS =
  '[ "createdAt" ::: Text
   , "text"      ::: Text
   , "reply"     ::: Json BlueskyReplyS
   , Open
   ]

type BlueskyCommitS =
  '[ "rev"        ::: Text
   , "operation"  ::: Text
   , "collection" ::: Text
   , "rkey"       ::: Text
   , "cid"        ::: Text
   , "record"     ::: Json BlueskyRecordS
   , Open
   ]

type BlueskyS =
  '[ "did"       ::: Text
   , "time_us"   ::: Int64
   , "kind"      ::: Text
   , "commit"    ::: Json BlueskyCommitS
   , "likes_est" ::: Int64
   , "char_len"  ::: Double
   , Open
   ]

bskyRepliesQueryT :: Query BlueskyS (Int, (Maybe Double, Int64))
bskyRepliesQueryT =
  from @BlueskyS
    ≫ keep ( (#kind .== "commit")
           ∧ ((#commit .: #operation) .== "create")
           ∧ ((#commit .: #collection) .== "app.bsky.feed.post")
           )
    ≫ nonNull (#commit .: #record .: #reply)
    ≫ (count &&& (mean #char_len &&& sumInt64Of #likes_est))

bskyCollectionQueryT :: Query BlueskyS (Map Text ((Int, Maybe Double), (Int, Maybe Double)))
bskyCollectionQueryT =
  from @BlueskyS
    ≫ keep (#kind .== "commit")
    ≫ (#collection ≔ #commit .: #collection)
    ≫ (#is_create  ≔ (#commit .: #operation) .== "create")
    ≫ by #collection (split #is_create (count &&& mean #char_len))

data BskyReplyState = ReplyAbsent | ReplyNull | ReplyPresent
  deriving (Show, Eq)

data BskyTestCommit = BskyTestCommit
  { btcOperation  :: !Text
  , btcCollection :: !Text
  , btcPostText   :: !Text
  , btcReplyState :: !BskyReplyState
  , btcHasEmbed   :: !Bool
  , btcHasFacets  :: !Bool
  } deriving (Show, Eq)

data BskyTestEvent = BskyTestEvent
  { bteDid      :: !Text
  , bteTimeUs   :: !Int64
  , bteKind     :: !Text
  , bteCommit   :: !(Maybe BskyTestCommit)
  , bteLikesEst :: !Int64
  , bteCharLen  :: !Double
  } deriving (Show, Eq)

jsonEscapeTextB :: Text -> BB.Builder
jsonEscapeTextB t = BB.char7 '"' <> go (TE.encodeUtf8 t) <> BB.char7 '"'
  where
    go bs = case BS.findIndex (\w -> w == 0x22 || w == 0x5C || w < 0x20) bs of
      Nothing -> BB.byteString bs
      Just idx ->
        let pfx = BS.take idx bs
            w   = BS.index bs idx
            esc = case w of
              0x22 -> BB.byteString "\\\""
              0x5C -> BB.byteString "\\\\"
              0x0A -> BB.byteString "\\n"
              0x0D -> BB.byteString "\\r"
              0x09 -> BB.byteString "\\t"
              _    -> BB.byteString "\\u0020"
        in BB.byteString pfx <> esc <> go (BS.drop (idx + 1) bs)

encodeBskyCommitJson :: BskyTestCommit -> BB.Builder
encodeBskyCommitJson cm =
  let isCreate = btcOperation cm == "create"
      isPost   = btcCollection cm == "app.bsky.feed.post"
      recB
        | not isCreate = mempty
        | isPost =
            let replyB = case btcReplyState cm of
                  ReplyAbsent  -> mempty
                  ReplyNull    -> BB.byteString ",\"reply\":null"
                  ReplyPresent -> BB.byteString
                    ",\"reply\":{\"root\":{\"uri\":\"at://did:plc:root/app.bsky.feed.post/3lroot\",\"cid\":\"bafyreiroot\"},\
                    \\"parent\":{\"uri\":\"at://did:plc:par/app.bsky.feed.post/3lpar\",\"cid\":\"bafyreipar\"}}"
                embedB = if btcHasEmbed cm
                  then BB.byteString ",\"embed\":{\"$type\":\"app.bsky.embed.external\",\"external\":{\"uri\":\"https://example.org\",\"title\":\"Snap\"}}"
                  else mempty
                facetB = if btcHasFacets cm
                  then BB.byteString ",\"facets\":[{\"index\":{\"byteStart\":0,\"byteEnd\":8},\"features\":[{\"$type\":\"app.bsky.richtext.facet#tag\",\"tag\":\"atproto\"}]}]"
                  else mempty
            in BB.byteString ",\"cid\":\"bafyreicid\",\"record\":{\"$type\":\"app.bsky.feed.post\",\"createdAt\":\"2026-12-22T15:30:00Z\",\"text\":"
               <> jsonEscapeTextB (btcPostText cm)
               <> BB.byteString ",\"langs\":[\"en\"]"
               <> replyB <> embedB <> facetB <> BB.char7 '}'
        | otherwise =
            BB.byteString ",\"cid\":\"bafyreicid\",\"record\":{\"$type\":\""
            <> BB.byteString (TE.encodeUtf8 (btcCollection cm))
            <> BB.byteString "\",\"createdAt\":\"2026-12-22T15:30:00Z\",\"subject\":\"did:plc:subj\"}"
  in BB.byteString "{\"rev\":\"3lrev\",\"operation\":\""
     <> BB.byteString (TE.encodeUtf8 (btcOperation cm))
     <> BB.byteString "\",\"collection\":\""
     <> BB.byteString (TE.encodeUtf8 (btcCollection cm))
     <> BB.byteString "\",\"rkey\":\"3lrkey\""
     <> recB <> BB.char7 '}'

encodeBskyNdjson :: [BskyTestEvent] -> BS.ByteString
encodeBskyNdjson evs = LBS.toStrict . BB.toLazyByteString $ foldMap encEv evs
  where
    encEv ev =
      let bodyB = case bteCommit ev of
            Just cm -> BB.byteString ",\"commit\":" <> encodeBskyCommitJson cm
            Nothing ->
              if bteKind ev == "identity"
                then BB.byteString ",\"identity\":{\"did\":\"" <> BB.byteString (TE.encodeUtf8 (bteDid ev))
                  <> BB.byteString "\",\"handle\":\"alice.bsky.social\",\"seq\":100,\"time\":\"2026-12-22T15:30:00Z\"}"
                else BB.byteString ",\"account\":{\"active\":true,\"did\":\"" <> BB.byteString (TE.encodeUtf8 (bteDid ev))
                  <> BB.byteString "\",\"seq\":101,\"time\":\"2026-12-22T15:30:00Z\"}"
      in BB.byteString "{\"did\":\"" <> BB.byteString (TE.encodeUtf8 (bteDid ev))
         <> BB.byteString "\",\"time_us\":" <> BB.int64Dec (bteTimeUs ev)
         <> BB.byteString ",\"kind\":\"" <> BB.byteString (TE.encodeUtf8 (bteKind ev)) <> BB.char7 '"'
         <> bodyB
         <> BB.byteString ",\"likes_est\":" <> BB.int64Dec (bteLikesEst ev)
         <> BB.byteString ",\"char_len\":" <> BB.doubleDec (bteCharLen ev)
         <> BB.byteString "}\n"

encodeBskyJsonInCsv :: [BskyTestEvent] -> BS.ByteString
encodeBskyJsonInCsv evs = LBS.toStrict . BB.toLazyByteString $
  BB.byteString "did,time_us,kind,commit,likes_est,char_len\n" <> foldMap encEv evs
  where
    encEv ev =
      let cmCell = case bteCommit ev of
            Nothing -> mempty
            Just cm -> encodeCsvField (TE.decodeUtf8 (LBS.toStrict (BB.toLazyByteString (encodeBskyCommitJson cm))))
      in encodeCsvField (bteDid ev) <> BB.char7 ','
         <> BB.int64Dec (bteTimeUs ev) <> BB.char7 ','
         <> encodeCsvField (bteKind ev) <> BB.char7 ','
         <> cmCell <> BB.char7 ','
         <> BB.int64Dec (bteLikesEst ev) <> BB.char7 ','
         <> BB.doubleDec (bteCharLen ev) <> BB.char7 '\n'

-- Pure Haskell oracle over [BskyTestEvent]
oracleBskyB1 :: [BskyTestEvent] -> (Int, (Maybe Double, Int64))
oracleBskyB1 evs =
  let matched = [ ev
                | ev <- evs
                , bteKind ev == "commit"
                , Just cm <- [bteCommit ev]
                , btcOperation cm == "create"
                , btcCollection cm == "app.bsky.feed.post"
                , btcReplyState cm == ReplyPresent
                ]
      n = length matched
      m = if n == 0 then Nothing else Just (sum (map bteCharLen matched) / fromIntegral n)
      l = sum (map bteLikesEst matched)
  in (n, (m, l))

oracleBskyB2 :: [BskyTestEvent] -> M.Map Text ((Int, Maybe Double), (Int, Maybe Double))
oracleBskyB2 evs =
  let grouped = M.fromListWith (\new old -> old ++ new)
                  [ (btcCollection cm, [(btcOperation cm == "create", bteCharLen ev)])
                  | ev <- evs
                  , bteKind ev == "commit"
                  , Just cm <- [bteCommit ev]
                  ]
      agg xs =
        let n = length xs
        in (n, if n == 0 then Nothing else Just (sum xs / fromIntegral n))
  in M.map (\xs -> (agg [c | (True, c) <- xs], agg [c | (False, c) <- xs])) grouped

-- Aeson typed FromJSON & dynamic Value/KeyMap oracles for Bluesky
newtype TestAesonReplyRec = TestAesonReplyRec { tarrReply :: Maybe Aeson.Value }

instance Aeson.FromJSON TestAesonReplyRec where
  parseJSON = Aeson.withObject "TestAesonReplyRec" $ \o ->
    TestAesonReplyRec <$> o Aeson..:? "reply"

data TestAesonBskyCommit = TestAesonBskyCommit
  { tabcOp     :: !Text
  , tabcColl   :: !Text
  , tabcRecord :: !(Maybe TestAesonReplyRec)
  }

instance Aeson.FromJSON TestAesonBskyCommit where
  parseJSON = Aeson.withObject "TestAesonBskyCommit" $ \o ->
    TestAesonBskyCommit
      <$> o Aeson..: "operation"
      <*> o Aeson..: "collection"
      <*> o Aeson..:? "record"

data TestAesonBskyEvent = TestAesonBskyEvent
  { tabeKind     :: !Text
  , tabeCommit   :: !(Maybe TestAesonBskyCommit)
  , tabeLikesEst :: !Int64
  , tabeCharLen  :: !Double
  }

instance Aeson.FromJSON TestAesonBskyEvent where
  parseJSON = Aeson.withObject "TestAesonBskyEvent" $ \o ->
    TestAesonBskyEvent
      <$> o Aeson..: "kind"
      <*> o Aeson..:? "commit"
      <*> o Aeson..: "likes_est"
      <*> o Aeson..: "char_len"

testAesonNonNullVal :: Aeson.Value -> Bool
testAesonNonNullVal Aeson.Null       = False
testAesonNonNullVal (Aeson.String t) = not (T.null t)
testAesonNonNullVal _                = True

aesonBskyTypedAll
  :: BS.ByteString
  -> Either String ((Int, (Maybe Double, Int64)), M.Map Text ((Int, Maybe Double), (Int, Maybe Double)))
aesonBskyTypedAll bs = do
  evs <- decodeNdjsonLinesWith (Aeson.eitherDecodeStrict' @TestAesonBskyEvent) bs
  let matched = [ ev
                | ev <- evs
                , tabeKind ev == "commit"
                , Just cm <- [tabeCommit ev]
                , tabcOp cm == "create"
                , tabcColl cm == "app.bsky.feed.post"
                , Just rec <- [tabcRecord cm]
                , Just rv <- [tarrReply rec]
                , testAesonNonNullVal rv
                ]
      n1 = length matched
      b1 = (n1, (if n1 == 0 then Nothing else Just (sum (map tabeCharLen matched) / fromIntegral n1), sum (map tabeLikesEst matched)))
      grouped = M.fromListWith (\new old -> old ++ new)
                  [ (tabcColl cm, [(tabcOp cm == "create", tabeCharLen ev)])
                  | ev <- evs
                  , tabeKind ev == "commit"
                  , Just cm <- [tabeCommit ev]
                  ]
      agg xs = let n = length xs in (n, if n == 0 then Nothing else Just (sum xs / fromIntegral n))
      b2 = M.map (\xs -> (agg [c | (True, c) <- xs], agg [c | (False, c) <- xs])) grouped
  Right (b1, b2)

aesonBskyValueAll
  :: BS.ByteString
  -> Either String ((Int, (Maybe Double, Int64)), M.Map Text ((Int, Maybe Double), (Int, Maybe Double)))
aesonBskyValueAll bs = do
  vals <- decodeNdjsonLinesWith (Aeson.eitherDecodeStrict' @Aeson.Value) bs
  let toD v = case Aeson.fromJSON @Double v of { Aeson.Success d -> Right d; Aeson.Error e -> Left e }
      toI v = case Aeson.fromJSON @Int64  v of { Aeson.Success i -> Right i; Aeson.Error e -> Left e }
      extractOne (Aeson.Object root)
        | Just (Aeson.String "commit") <- KM.lookup "kind" root
        , Just (Aeson.Object cm) <- KM.lookup "commit" root
        , Just (Aeson.String op) <- KM.lookup "operation" cm
        , Just (Aeson.String coll) <- KM.lookup "collection" cm = do
            cl <- maybe (Left "missing char_len") toD (KM.lookup "char_len" root)
            le <- maybe (Left "missing likes_est") toI (KM.lookup "likes_est" root)
            let isReplyPost =
                  op == "create" && coll == "app.bsky.feed.post" &&
                  case KM.lookup "record" cm of
                    Just (Aeson.Object rec) -> maybe False testAesonNonNullVal (KM.lookup "reply" rec)
                    _                       -> False
            Right (Just (coll, op == "create", isReplyPost, cl, le))
        | otherwise = Right Nothing
      extractOne _ = Left "expected object"
  extracted <- mapM extractOne vals
  let commits = [x | Just x <- extracted]
      b1Rows  = [(cl, le) | (_, _, True, cl, le) <- commits]
      n1      = length b1Rows
      b1      = (n1, (if n1 == 0 then Nothing else Just (sum (map fst b1Rows) / fromIntegral n1), sum (map snd b1Rows)))
      grouped = M.fromListWith (\new old -> old ++ new) [(coll, [(isC, cl)]) | (coll, isC, _, cl, _) <- commits]
      agg xs  = let n = length xs in (n, if n == 0 then Nothing else Just (sum xs / fromIntegral n))
      b2      = M.map (\xs -> (agg [c | (True, c) <- xs], agg [c | (False, c) <- xs])) grouped
  Right (b1, b2)

bskyB1Agree :: (Int, (Maybe Double, Int64)) -> (Int, (Maybe Double, Int64)) -> Bool
bskyB1Agree (c1, (m1, l1)) (c2, (m2, l2)) = c1 == c2 && approxEqMaybeD m1 m2 && l1 == l2

bskyB2Agree
  :: M.Map Text ((Int, Maybe Double), (Int, Maybe Double))
  -> M.Map Text ((Int, Maybe Double), (Int, Maybe Double))
  -> Bool
bskyB2Agree mA mB = M.keys mA == M.keys mB && all checkKey (M.keys mA)
  where
    checkKey k =
      let ((c1, a1), (d1, b1)) = mA M.! k
          ((c2, a2), (d2, b2)) = mB M.! k
      in c1 == c2 && approxEqMaybeD a1 a2 && d1 == d2 && approxEqMaybeD b1 b2

mkDeterministicBskyEvents :: Int -> [BskyTestEvent]
mkDeterministicBskyEvents nEvents = map mkOne [0 .. nEvents - 1]
  where
    mix64 :: Word64 -> Word64
    mix64 z0 =
      let z1 = (z0 `xor` (z0 `shiftR` 30)) * 0xbf58476d1ce4e5b9
          z2 = (z1 `xor` (z1 `shiftR` 27)) * 0x94d049bb133111eb
      in z2 `xor` (z2 `shiftR` 31)
    posts = V.fromList
      [ "Hello Bluesky! 🦋 \"quoted\", comma-rich post"
      , "Café ☕ + ATProto SIMD streaming 🚀"
      , "今日はとても良い天気ですね 🌸 #atproto"
      , "Testing \"escaped\" quotes & commas, inside CSV-embedded JSON!"
      ]
    mkOne i =
      let w  = fromIntegral i :: Word64
          h1 = mix64 (w * 0x9e3779b97f4a7c15 + 1)
          h2 = mix64 (w * 0x9e3779b97f4a7c15 + 2)
          h3 = mix64 (w * 0x9e3779b97f4a7c15 + 3)
          h4 = mix64 (w * 0x9e3779b97f4a7c15 + 4)
          did = "did:plc:user" <> T.pack (show (i `mod` 500))
          ts  = 1766417400000000 + fromIntegral i * 100
          kr  = h1 `mod` 100
      in if kr < 82
           then
             let op = if (h2 `mod` 100) < 90 then "create" else "delete"
                 cr = h3 `mod` 100
                 coll
                   | cr < 40   = "app.bsky.feed.like"
                   | cr < 68   = "app.bsky.feed.post"
                   | cr < 84   = "app.bsky.graph.follow"
                   | cr < 96   = "app.bsky.feed.repost"
                   | otherwise = "app.bsky.graph.block"
                 txt = posts V.! fromIntegral (h4 `mod` fromIntegral (V.length posts))
                 rSt
                   | op /= "create" || coll /= "app.bsky.feed.post" = ReplyAbsent
                   | (h4 `mod` 100) < 35 = ReplyPresent
                   | (h4 `mod` 100) < 45 = ReplyNull
                   | otherwise           = ReplyAbsent
                 cl = if op == "create" && coll == "app.bsky.feed.post"
                        then fromIntegral (T.length txt)
                        else fromIntegral ((16 :: Word64) + ((h4 `shiftR` 8) `mod` 180)) / 2.0
                 le = fromIntegral (h4 `mod` 500) :: Int64
             in BskyTestEvent did ts "commit"
                  (Just (BskyTestCommit op coll txt rSt (((h4 `shiftR` 16) `mod` 4) == 0) (((h4 `shiftR` 20) `mod` 3) == 0)))
                  le cl
           else if kr < 92
             then BskyTestEvent did ts "identity" Nothing 0 0.0
             else BskyTestEvent did ts "account"  Nothing 0 0.0

prop_blueskyJetstreamDifferential :: Property
prop_blueskyJetstreamDifferential = withTests 40 $ property $ do
  nEvs <- forAll $ Gen.int (Range.linear 1 200)
  bsz  <- forAll $ Gen.element [64, 128, 4096]
  evs  <- forAll $ Gen.list (Range.singleton nEvs) $ do
    didN <- Gen.int (Range.linear 1 50)
    ts   <- Gen.int64 (Range.linear 1700000000000000 1799999999999999)
    kind <- Gen.frequency [(8, pure "commit"), (1, pure "identity"), (1, pure "account")]
    let did = "did:plc:u" <> T.pack (show didN)
    if kind == "commit"
      then do
        op   <- Gen.frequency [(9, pure "create"), (1, pure "delete")]
        coll <- Gen.element
          [ "app.bsky.feed.like", "app.bsky.feed.post", "app.bsky.graph.follow"
          , "app.bsky.feed.repost", "app.bsky.graph.block"
          ]
        txt  <- Gen.element
          [ "Plain post"
          , "With, commas, and \"quotes\""
          , "Emoji 🦋🚀🔥 & café"
          , "日本語テスト ✨"
          ]
        rSt  <- if op == "create" && coll == "app.bsky.feed.post"
                  then Gen.element [ReplyAbsent, ReplyNull, ReplyPresent]
                  else pure ReplyAbsent
        emb  <- Gen.bool
        fac  <- Gen.bool
        le   <- Gen.int64 (Range.linear 0 500)
        cl   <- (\k -> fromIntegral k / 2.0) <$> Gen.int (Range.linear 2 400)
        pure (BskyTestEvent did ts "commit" (Just (BskyTestCommit op coll txt rSt emb fac)) le cl)
      else pure (BskyTestEvent did ts kind Nothing 0 0.0)

  let ndjBS = encodeBskyNdjson evs
      csvBS = encodeBskyJsonInCsv evs
      expB1 = oracleBskyB1 evs
      expB2 = oracleBskyB2 evs

  -- Aeson typed & Value/KeyMap parity
  (atB1, atB2) <- case aesonBskyTypedAll ndjBS of
    Left err -> annotate ("aeson typed failed: " ++ err) >> failure
    Right r  -> pure r
  (avB1, avB2) <- case aesonBskyValueAll ndjBS of
    Left err -> annotate ("aeson value failed: " ++ err) >> failure
    Right r  -> pure r
  assert (bskyB1Agree expB1 atB1)
  assert (bskyB2Agree expB2 atB2)
  assert (bskyB1Agree expB1 avB1)
  assert (bskyB2Agree expB2 avB2)

  let cfgStd  = defaultRunConfig { rcBatchSize = bsz }
      cfgFast = defaultRunConfig { rcProjectedFastPath = True,  rcMinFastPathBytes = 0, rcBatchSize = bsz }
      cfgSlow = defaultRunConfig { rcProjectedFastPath = False, rcBatchSize = bsz }
      cfgPar  = defaultRunConfig { rcMinParallelBytes = 64, rcBatchSize = bsz }

  results <- evalIO $
    withSystemTempFile "talos_bsky_diff.ndjson" $ \ndjPath hNdj ->
      withSystemTempFile "talos_bsky_diff.csv" $ \csvPath hCsv -> do
        BS.hPut hNdj ndjBS >> hClose hNdj
        BS.hPut hCsv csvBS >> hClose hCsv
        let runPair cfg src = (,) <$> runWith cfg src bskyRepliesQueryT <*> runWith cfg src bskyCollectionQueryT
        sequence
          [ ("ndjsonBytes",)        <$> runPair cfgStd  (ndjsonBytes ndjBS)
          , ("ndjsonPar",)          <$> runPair cfgPar  (ndjsonPar ndjBS)
          , ("ndjsonFile",)         <$> runPair cfgStd  (ndjsonFile ndjPath)
          , ("csvBytes-json-fast",) <$> runPair cfgFast (csvBytes csvBS)
          , ("csvBytes-json-slow",) <$> runPair cfgSlow (csvBytes csvBS)
          , ("csvFile-json",)       <$> runPair cfgStd  (csvFile csvPath)
          , ("csvPar-json",)        <$> runPair cfgPar  (csvPar csvBS)
          ]
  forM_ results $ \(lbl, (eB1, eB2)) -> do
    case eB1 of
      Left err -> annotate (lbl ++ " B1 failed: " ++ show err) >> failure
      Right r1 -> do
        annotate (lbl ++ " B1 mismatch: got=" ++ show r1 ++ " exp=" ++ show expB1)
        assert (bskyB1Agree expB1 r1)
    case eB2 of
      Left err -> annotate (lbl ++ " B2 failed: " ++ show err) >> failure
      Right r2 -> do
        annotate (lbl ++ " B2 mismatch: got=" ++ show r2 ++ " exp=" ++ show expB2)
        assert (bskyB2Agree expB2 r2)

test_blueskyDeterministic2000 :: TestTree
test_blueskyDeterministic2000 =
  testCase "Deterministic 2,000-event multi-batch Bluesky Jetstream (NDJSON vs JSON-in-CSV vs Aeson vs Oracle)" $ do
    let evs   = mkDeterministicBskyEvents 2000
        ndjBS = encodeBskyNdjson evs
        csvBS = encodeBskyJsonInCsv evs
        expB1 = oracleBskyB1 evs
        expB2 = oracleBskyB2 evs
    (atB1, atB2) <- case aesonBskyTypedAll ndjBS of
      Left err -> assertBool ("aeson typed failed: " ++ err) False >> error "unreachable"
      Right r  -> pure r
    (avB1, avB2) <- case aesonBskyValueAll ndjBS of
      Left err -> assertBool ("aeson value failed: " ++ err) False >> error "unreachable"
      Right r  -> pure r
    assertBool "aeson typed B1 matches oracle" (bskyB1Agree expB1 atB1)
    assertBool "aeson typed B2 matches oracle" (bskyB2Agree expB2 atB2)
    assertBool "aeson value B1 matches oracle" (bskyB1Agree expB1 avB1)
    assertBool "aeson value B2 matches oracle" (bskyB2Agree expB2 avB2)

    withSystemTempFile "talos_bsky_2k.ndjson" $ \ndjPath hNdj ->
      withSystemTempFile "talos_bsky_2k.csv" $ \csvPath hCsv -> do
        BS.hPut hNdj ndjBS >> hClose hNdj
        BS.hPut hCsv csvBS >> hClose hCsv
        forM_ [256, 4096] $ \bsz -> do
          let cfgStd  = defaultRunConfig { rcBatchSize = bsz }
              cfgFast = defaultRunConfig { rcProjectedFastPath = True,  rcMinFastPathBytes = 0, rcBatchSize = bsz }
              cfgSlow = defaultRunConfig { rcProjectedFastPath = False, rcBatchSize = bsz }
              cfgPar  = defaultRunConfig { rcMinParallelBytes = 64, rcBatchSize = bsz }
              runPair cfg src = (,) <$> runWith cfg src bskyRepliesQueryT <*> runWith cfg src bskyCollectionQueryT
          modes <- sequence
            [ ("ndjsonBytes-" ++ show bsz,)        <$> runPair cfgStd  (ndjsonBytes ndjBS)
            , ("ndjsonPar-" ++ show bsz,)          <$> runPair cfgPar  (ndjsonPar ndjBS)
            , ("ndjsonFile-" ++ show bsz,)         <$> runPair cfgStd  (ndjsonFile ndjPath)
            , ("csvBytes-json-fast-" ++ show bsz,) <$> runPair cfgFast (csvBytes csvBS)
            , ("csvBytes-json-slow-" ++ show bsz,) <$> runPair cfgSlow (csvBytes csvBS)
            , ("csvFile-json-" ++ show bsz,)       <$> runPair cfgStd  (csvFile csvPath)
            , ("csvPar-json-" ++ show bsz,)        <$> runPair cfgPar  (csvPar csvBS)
            ]
          forM_ modes $ \(lbl, (eB1, eB2)) -> do
            case eB1 of
              Left err -> assertBool (lbl ++ " B1 failed: " ++ show err) False
              Right r1 -> assertBool (lbl ++ " B1 mismatch: got=" ++ show r1 ++ " exp=" ++ show expB1)
                            (bskyB1Agree expB1 r1)
            case eB2 of
              Left err -> assertBool (lbl ++ " B2 failed: " ++ show err) False
              Right r2 -> assertBool (lbl ++ " B2 mismatch: got=" ++ show r2 ++ " exp=" ++ show expB2)
                            (bskyB2Agree expB2 r2)

type EscSubS =
  '[ "operation" ::: Text
   , "tag"       ::: Maybe Text
   , "note"      ::: Maybe Text
   , Open
   ]

type EscRowS =
  '[ "kind"  ::: Text
   , "sub"   ::: Json EscSubS
   , "score" ::: Double
   , "qty"   ::: Int64
   , "flag"  ::: Bool
   , Open
   ]

-- | Property Class 7: Early-exit NDJSON path walker, zero-alloc string
-- predicates, escaped keys/values, arbitrary key ordering, blank lines,
-- trailing-no-newline, >1 MiB L2-chunked streaming, ParallelLookbehind scans,
-- and malformed JSON error parity across ndjsonBytes, ndjsonPar, ndjsonFile,
-- and pure Haskell oracle.
prop_ndjsonEarlyExitAndParEquiv :: Property
prop_ndjsonEarlyExitAndParEquiv = withTests 60 $ property $ do
  nDocs      <- forAll $ Gen.int (Range.linear 1 180)
  trailingNl <- forAll Gen.bool
  bsz        <- forAll $ Gen.element [64, 128, 4096]
  docs       <- forAll $ Gen.list (Range.singleton nDocs) $ do
    kindVal <- Gen.element ["commit", "identity", "account", "a\"b", "a\\b"]
    escKindKey <- Gen.bool
    escKindVal <- Gen.bool
    opVal   <- Gen.element ["create", "delete", "update", "app.post"]
    escOpKey <- Gen.bool
    escOpVal <- Gen.bool
    tagSt   <- Gen.element [0 :: Int, 1, 2, 3, 4] -- 0=missing, 1=null, 2="", 3="hi", 4="a\"b"
    noteObj <- Gen.element [0 :: Int, 1, 2] -- 0=missing, 1=null, 2=nested object {"k":"v"}
    score   <- (\k -> fromIntegral k / 4.0 :: Double) <$> Gen.int (Range.linear (-100) 100)
    qty     <- Gen.int64 (Range.linear (-50) 50)
    flag    <- Gen.bool
    ordSel  <- Gen.int (Range.linear 0 2) -- target key first, middle, or last
    blanksBefore <- Gen.element [0 :: Int, 0, 1, 2]
    pure (kindVal, escKindKey, escKindVal, opVal, escOpKey, escOpVal, tagSt, noteObj, score, qty, flag, ordSel, blanksBefore)

  let renderKey :: Bool -> Text -> BB.Builder
      renderKey False k = "\"" <> BB.byteString (TE.encodeUtf8 k) <> "\""
      renderKey True  "kind"      = "\"ki\\u006ed\""
      renderKey True  "operation" = "\"op\\u0065ration\""
      renderKey True  k           = "\"" <> BB.byteString (TE.encodeUtf8 k) <> "\""

      renderStr :: Bool -> Text -> BB.Builder
      renderStr True "commit" = "\"com\\u006dit\""
      renderStr True "create" = "\"cr\\u0065ate\""
      renderStr _    t        = jsonEscapeTextB t

      joinB []     = mempty
      joinB [x]    = x
      joinB (x:xs) = x <> "," <> joinB xs

      renderDoc (kindVal, escKK, escKV, opVal, escOK, escOV, tagSt, noteObj, score, qty, flag, ordSel, blanks) =
        let opField   = renderKey escOK "operation" <> ":" <> renderStr escOV opVal
            tagField  = case tagSt of
              0 -> []
              1 -> ["\"tag\":null"]
              2 -> ["\"tag\":\"\""]
              3 -> ["\"tag\":\"hi\""]
              _ -> ["\"tag\":\"a\\\"b\""]
            noteField = case noteObj of
              0 -> []
              1 -> ["\"note\":null"]
              _ -> ["\"note\":{\"nested\":[1,2,3],\"deep\":{\"ok\":true}}"]
            subFields = case ordSel of
              0 -> opField : tagField ++ noteField
              1 -> tagField ++ [opField] ++ noteField
              _ -> tagField ++ noteField ++ [opField]
            kindF  = renderKey escKK "kind" <> ":" <> renderStr escKV kindVal
            subF   = "\"sub\":{" <> joinB subFields <> "}"
            scoreF = "\"score\":" <> BB.doubleDec score
            qtyF   = "\"qty\":" <> BB.int64Dec qty
            flagF  = "\"flag\":" <> (if flag then "true" else "false")
            padF   = "\"extra\":{\"arr\":[10,20],\"txt\":\"ignored payload\"}"
            topFields = case ordSel of
              0 -> [kindF, subF, scoreF, qtyF, flagF, padF]
              1 -> [padF, scoreF, kindF, qtyF, subF, flagF]
              _ -> [padF, flagF, qtyF, scoreF, subF, kindF]
            blankPfx = mconcat (replicate blanks (BB.byteString "   \n"))
        in blankPfx <> "{" <> joinB topFields <> "}"

      ndjBody = BS.intercalate "\n" [LBS.toStrict (BB.toLazyByteString (renderDoc d)) | d <- docs]
      ndjBS   = if trailingNl then ndjBody <> "\n" else ndjBody

      qMain :: Query EscRowS
        ( Int
        , ( Int
          , ( Int
            , ( Int
              , ( Int
                , ( Double
                  , ( Int64
                    , ( Int
                      , ( V.Vector Text
                        , ( VP.Vector Double
                          , M.Map Text Int
                          )
                        )
                      )
                    )
                  )
                )
              )
            )
          )
        )
      qMain = from @EscRowS
        ≫ #trend ≔ #score ⨟ diff ⨟ rollingMean 3
        ≫ ( countWhere (#kind .== "commit")
            &&& countWhere ((#sub .: #operation) .== "create")
            &&& countWhere (#kind `oneOf` ["commit", "a\"b", "a\\b"])
            &&& countWhere (startsWith (#sub .: #operation) "cre")
            &&& countWhere (isPresent (#sub .: #tag))
            &&& sumOf (#score)
            &&& sumInt64Of (#qty)
            &&& countWhere #flag
            &&& vectorText (coalesceText "NONE" (#sub .: #tag))
            &&& vectorDouble #trend
            &&& by (#sub .: #operation) count
          )

      -- Also test nonNull on nested object/null/missing (#sub .: #note) + zoom
      qNonNull :: Query EscRowS Int
      qNonNull = from @EscRowS
        ≫ keep (#kind .== "commit")
        ≫ nonNull (#sub .: #note)
        ≫ count
      qZoom :: Query EscRowS Int
      qZoom = from @EscRowS
        ≫ zoom #sub (from @EscSubS ≫ keep (#operation .== "create") ≫ count)

      oCntCommit = length [() | (k,_,_,_,_,_,_,_,_,_,_,_,_) <- docs, k == "commit"]
      oCntCreate = length [() | (_,_,_,o,_,_,_,_,_,_,_,_,_) <- docs, o == "create"]
      oCntOneOf  = length [() | (k,_,_,_,_,_,_,_,_,_,_,_,_) <- docs, k `elem` ["commit", "a\"b", "a\\b"]]
      oCntPfx    = length [() | (_,_,_,o,_,_,_,_,_,_,_,_,_) <- docs, "cre" `T.isPrefixOf` o]
      oCntTag    = length [() | (_,_,_,_,_,_,t,_,_,_,_,_,_) <- docs, t >= 3]
      oSumScore  = sum [s | (_,_,_,_,_,_,_,_,s,_,_,_,_) <- docs]
      oSumQty    = sum [q | (_,_,_,_,_,_,_,_,_,q,_,_,_) <- docs]
      oCntFlag   = length [() | (_,_,_,_,_,_,_,_,_,_,True,_,_) <- docs]
      oTagVec    = V.fromList [case t of { 2 -> ""; 3 -> "hi"; 4 -> "a\"b"; _ -> "NONE" } | (_,_,_,_,_,_,t,_,_,_,_,_,_) <- docs]
      oTrend     = runScanList (diff >>> rollingMean 3) [s | (_,_,_,_,_,_,_,_,s,_,_,_,_) <- docs]
      oByOp      = foldl' (\m (_,_,_,o,_,_,_,_,_,_,_,_,_) -> M.insertWith (+) o 1 m) M.empty docs
      oNoteZoom  =
        ( length [() | (k,_,_,_,_,_,_,no,_,_,_,_,_) <- docs, k == "commit" && no == 2]
        , oCntCreate
        )

      cfgChunk = defaultRunConfig { rcBatchSize = bsz, rcFileChunkBytes = 65536 }
      cfgPar   = defaultRunConfig { rcBatchSize = bsz, rcMinParallelBytes = 64, rcFileChunkBytes = 65536 }

  (resMain, resNZ) <- evalIO $ withSystemTempFile "talos_ndj_esc.ndjson" $ \fp h -> do
    BS.hPut h ndjBS >> hClose h
    let runNZ cfg src = (,) <$> runWith cfg src qNonNull <*> runWith cfg src qZoom
    ms <- sequence
      [ ("ndjsonBytes",) <$> runWith cfgChunk (ndjsonBytes ndjBS) qMain
      , ("ndjsonPar",)   <$> runWith cfgPar   (ndjsonPar   ndjBS) qMain
      , ("ndjsonFile",)  <$> runWith cfgChunk (ndjsonFile  fp)    qMain
      ]
    nzs <- sequence
      [ ("ndjsonBytes",) <$> runNZ cfgChunk (ndjsonBytes ndjBS)
      , ("ndjsonPar",)   <$> runNZ cfgPar   (ndjsonPar   ndjBS)
      , ("ndjsonFile",)  <$> runNZ cfgChunk (ndjsonFile  fp)
      ]
    pure (ms, nzs)

  forM_ resMain $ \(lbl, eRes) -> case eRes of
    Left err -> annotate (lbl ++ " failed: " ++ show err) >> failure
    Right (c1, (c2, (c3, (c4, (c5, (ss, (sq, (cf, (tv, (tr, bo)))))))))) -> do
      annotate lbl
      c1 === oCntCommit
      c2 === oCntCreate
      c3 === oCntOneOf
      c4 === oCntPfx
      c5 === oCntTag
      assert (approxEqD ss oSumScore)
      sq === oSumQty
      cf === oCntFlag
      tv === oTagVec
      assert (sameDoubleList (VP.toList tr) oTrend)
      bo === oByOp

  forM_ resNZ $ \(lbl, (eNN, eZm)) -> do
    annotate lbl
    eNN === Right (fst oNoteZoom)
    eZm === Right (snd oNoteZoom)

test_ndjsonLargeChunkAndErrorParity :: TestTree
test_ndjsonLargeChunkAndErrorParity =
  testCase "NDJSON >1 MiB L2-chunked & multi-core ndjsonPar parity + malformed JSON error parity" $ do
    -- >1.2 MiB NDJSON (4000 events * ~324 bytes) exercising multi-chunk L2 path & ndjsonPar
    let evs   = mkDeterministicBskyEvents 4000
        ndjBS = encodeBskyNdjson evs
        expB1 = oracleBskyB1 evs
        expB2 = oracleBskyB2 evs
    assertBool ("expected >1 MiB NDJSON, got " ++ show (BS.length ndjBS)) (BS.length ndjBS > 1048576)
    let cfgL2  = defaultRunConfig { rcFileChunkBytes = 262144 }
        cfgPar = defaultRunConfig { rcFileChunkBytes = 262144, rcMinParallelBytes = 131072 }
    rMem1 <- runWith cfgL2  (ndjsonBytes ndjBS) bskyRepliesQueryT
    rPar1 <- runWith cfgPar (ndjsonPar   ndjBS) bskyRepliesQueryT
    rMem2 <- runWith cfgL2  (ndjsonBytes ndjBS) bskyCollectionQueryT
    rPar2 <- runWith cfgPar (ndjsonPar   ndjBS) bskyCollectionQueryT
    case (rMem1, rPar1) of
      (Right a, Right b) -> do
        assertBool "L2-chunked ndjsonBytes B1 matches oracle" (bskyB1Agree expB1 a)
        assertBool "L2-chunked ndjsonPar B1 matches oracle"   (bskyB1Agree expB1 b)
      other -> assertBool ("unexpected error B1: " ++ show other) False
    case (rMem2, rPar2) of
      (Right a, Right b) -> do
        assertBool "L2-chunked ndjsonBytes B2 matches oracle" (bskyB2Agree expB2 a)
        assertBool "L2-chunked ndjsonPar B2 matches oracle"   (bskyB2Agree expB2 b)
      other -> assertBool ("unexpected error B2: " ++ show other) False

    -- Malformed JSON error parity across ndjsonBytes & ndjsonPar
    -- (normalize slice-relative byte offsets since parallel/chunked slices start at offset 0)
    let normJsonErr :: JsonE.JsonError -> JsonE.JsonError
        normJsonErr e = case e of
          JsonE.InPath p inner      -> JsonE.InPath p (normJsonErr inner)
          JsonE.ExpectedChar c _    -> JsonE.ExpectedChar c 0
          JsonE.ExpectedType t _    -> JsonE.ExpectedType t 0
          JsonE.InvalidString _     -> JsonE.InvalidString 0
          JsonE.InvalidNull _       -> JsonE.InvalidNull 0
          JsonE.InvalidBool _       -> JsonE.InvalidBool 0
          JsonE.InvalidNumber _     -> JsonE.InvalidNumber 0
          JsonE.TrailingTokens _    -> JsonE.TrailingTokens 0
          other                     -> other
        cfgErrPar = defaultRunConfig { rcMinParallelBytes = 16 }
        checkErr lbl q input = do
          r1 <- runWith defaultRunConfig (ndjsonBytes input) q
          r2 <- runWith cfgErrPar        (ndjsonPar   input) q
          case (r1, r2) of
            (Left (JsonSourceError e1), Left (JsonSourceError e2)) ->
              assertEqual (lbl ++ " JsonError parity") (normJsonErr e1) (normJsonErr e2)
            other -> assertBool (lbl ++ " expected Left JsonSourceError on both, got " ++ show other) False
    -- 1. Unclosed brace
    checkErr "unclosed brace" (from @RowS ≫ count)
      "{\"exchange\":\"IEX\",\"symbol\":\"AAPL\",\"price\":10,\"qty\":1}\n{\"exchange\":\"IEX\"\n"
    -- 2. Missing required key
    checkErr "missing required key" (from @RowS ≫ countWhere (#exchange .== "IEX"))
      "{\"exchange\":\"IEX\",\"symbol\":\"AAPL\",\"price\":10,\"qty\":1}\n{\"symbol\":\"NVDA\",\"price\":20,\"qty\":2}\n"
    -- 3. Type mismatch (number where text expected on fast eq predicate)
    checkErr "type mismatch on eq predicate" (from @RowS ≫ countWhere (#exchange .== "IEX"))
      "{\"exchange\":\"IEX\",\"symbol\":\"AAPL\",\"price\":10,\"qty\":1}\n{\"exchange\":42,\"symbol\":\"NVDA\",\"price\":20,\"qty\":2}\n"
    -- 4. Invalid null literal ("nope") on optional/nonNull path
    checkErr "invalid null literal" (from @EscRowS ≫ countWhere (isPresent (#sub .: #tag)))
      "{\"kind\":\"commit\",\"sub\":{\"operation\":\"create\",\"tag\":nope},\"score\":1.0,\"qty\":1,\"flag\":true}\n"
    -- 5. Invalid escape sequence inside value on fast eq predicate
    checkErr "invalid string escape" (from @RowS ≫ countWhere (#exchange .== "IEX"))
      "{\"exchange\":\"bad\\z\",\"symbol\":\"AAPL\",\"price\":10,\"qty\":1}\n"

type DictRowS =
  '[ "sym"   ::: Text
   , "exch"  ::: Text
   , "price" ::: Double
   , "qty"   ::: Int64
   ]

type DictRefS =
  '[ "sector" ::: Text
   , "beta"   ::: Double
   ]

-- | Differential property: ColText, ColDictText (Word32), and ColDictText8
-- (Word8) must agree identically across multi-batch inputs (with distinct
-- per-batch dictionaries, duplicate dictionary entries, empty strings, and
-- Unicode) for grouping (by/byHash/countBy/split/pureSink), predicates
-- (.==/oneOf/startsWith/nonEmpty), KeySet (∈), joins (⋈/⟕), conditional
-- setters (↓), and CSV emission.
prop_dictTextEquivalence :: Property
prop_dictTextEquivalence = withTests 80 $ property $ do
  nBatches <- forAll $ Gen.int (Range.linear 1 4)
  let pool = ["AAPL", "NVDA", "MSFT", "GOOG", "AMZN", "META", "TSLA", "NFLX", "", "A_1", "A_2", "caf\233"] :: [Text]
  batchData <- forAll $ Gen.list (Range.singleton nBatches) $ do
    bLen <- Gen.int (Range.linear 1 140)
    -- Build a per-batch dictionary with shuffled order & optional duplicate entries
    dSyms0 <- Gen.list (Range.linear 1 12) (Gen.element pool)
    dupSym <- Gen.bool
    let dSyms = if dupSym then dSyms0 ++ take 2 dSyms0 else dSyms0
        dLen  = length dSyms
    symCodes <- Gen.list (Range.singleton bLen) (Gen.int (Range.linear 0 (dLen - 1)))
    exchVals <- Gen.list (Range.singleton bLen) (Gen.element ["IEX", "NYSE", "NASDAQ", ""])
    prices   <- Gen.list (Range.singleton bLen) ((\k -> fromIntegral k / 4.0) <$> Gen.int (Range.linear 1 400))
    qtys     <- Gen.list (Range.singleton bLen) (Gen.int64 (Range.linear 1 500))
    pure (dSyms, symCodes, exchVals, prices, qtys)

  targetEq   <- forAll $ Gen.element ("MISSING" : pool)
  targetIn   <- forAll $ Gen.list (Range.linear 0 7) (Gen.element ("MISSING" : pool))
  targetPfx  <- forAll $ Gen.element ["", "A", "A_", "M", "Z", "caf"]

  let mkFrames mode =
        [ let !n       = length symCodes
              !dictVec = V.fromList dSyms
              !exDict  = V.fromList ["IEX", "NYSE", "NASDAQ", ""]
              !symCol  = case mode of
                (0 :: Int) -> ColText (V.fromList [dictVec V.! c | c <- symCodes])
                1          -> ColDictText (VP.fromList (map fromIntegral symCodes)) dictVec
                _          -> ColDictText8 (VP.fromList (map fromIntegral symCodes)) dictVec
              !exCodes = [case e of { "IEX" -> (0 :: Int); "NYSE" -> 1; "NASDAQ" -> 2; _ -> 3 } | e <- exchVals]
              !exCol   = case mode of
                0 -> ColText (V.fromList exchVals)
                1 -> ColDictText (VP.fromList (map fromIntegral exCodes)) exDict
                _ -> ColDictText8 (VP.fromList (map fromIntegral exCodes)) exDict
          in memBatch n
               [ ("sym",   symCol)
               , ("exch",  exCol)
               , ("price", ColDouble (VP.fromList prices))
               , ("qty",   ColInt64  (VP.fromList qtys))
               ]
        | (dSyms, symCodes, exchVals, prices, qtys) <- batchData
        ]
      fText = mkFrames 0
      fD32  = mkFrames 1
      fD8   = mkFrames 2

      ks = keySetFromList ["AAPL", "NVDA", "META", "caf\233"]
      refTbl :: RefTable "sym" DictRefS
      refTbl = buildRefTableCols
        (V.fromList ["AAPL", "NVDA", "MSFT", "caf\233"])
        [ ("sector", ColDictText (VP.fromList [0, 0, 1, 2]) (V.fromList ["Tech", "Soft", "Food"]))
        , ("beta",   ColDouble   (VP.fromList [1.2, 1.8, 0.9, 0.5]))
        ]

      qGroup =
        from @DictRowS
          ≫ ((,,,)
              <$> by #sym (split (#exch .== "IEX") (count &&& sumOf #price &&& sumInt64Of #qty))
              <*> byHash #sym (count &&& mean #price)
              <*> countBy #exch
              <*> by #sym (pureSink (0 :: Int) (\acc bf -> Right (acc + maskCount (bfActive bf))) (+) id (NeedCols [])))

      qPreds =
        from @DictRowS
          ≫ ((,,,,)
              <$> countWhere (#sym .== litText targetEq)
              <*> countWhere (#sym `oneOf` targetIn)
              <*> countWhere (startsWith #sym targetPfx)
              <*> countWhere (has #sym)
              <*> countWhere (#sym ∈ ks))

      qJoin =
        from @DictRowS
          ≫ (#sym ⋈ refTbl)
          ≫ by #sector (count &&& sumOf (#price * #beta))

      qLeftJoin =
        from @DictRowS
          ≫ (#sym ⟕ refTbl)
          ≫ by #sym (count &&& countWhere (isPresent #sector))

      qAmend =
        from @DictRowS
          ≫ ((#exch .== "IEX") ↓ (#sym .~ "MASKED"))
          ≫ by #sym count

      qEmit =
        from @DictRowS
          ≫ keep (#sym `oneOf` ["AAPL", "NVDA"])
          ≫ emitCsvAll

  runBatches qGroup    fD32 === runBatches qGroup    fText
  runBatches qGroup    fD8  === runBatches qGroup    fText
  runBatches qPreds    fD32 === runBatches qPreds    fText
  runBatches qPreds    fD8  === runBatches qPreds    fText
  runBatches qJoin     fD32 === runBatches qJoin     fText
  runBatches qJoin     fD8  === runBatches qJoin     fText
  runBatches qLeftJoin fD32 === runBatches qLeftJoin fText
  runBatches qLeftJoin fD8  === runBatches qLeftJoin fText
  runBatches qAmend    fD32 === runBatches qAmend    fText
  runBatches qAmend    fD8  === runBatches qAmend    fText
  runBatches qEmit     fD32 === runBatches qEmit     fText
  runBatches qEmit     fD8  === runBatches qEmit     fText

test_dictTextBoundsAndErrors :: TestTree
test_dictTextBoundsAndErrors =
  testCase "ColDictText & ColDictText8 out-of-bounds codes and short code vectors fail safely" $ do
    let d = V.fromList ["AAPL", "NVDA"]
        bad32 = memBatch 2 [("sym", ColDictText  (VP.fromList [0, 99]) d), ("qty", ColInt64 (VP.fromList [1, 2]))]
        bad8  = memBatch 2 [("sym", ColDictText8 (VP.fromList [0, 5])  d), ("qty", ColInt64 (VP.fromList [1, 2]))]
        short = memBatch 3 [("sym", ColDictText  (VP.fromList [0, 1])  d), ("qty", ColInt64 (VP.fromList [1, 2, 3]))]
        isLeft (Left _) = True
        isLeft _        = False
    assertBool "out-of-bounds Word32 code rejected in by" (isLeft (runBatches (from @'["sym" ::: Text, "qty" ::: Int64] ≫ by #sym count) [bad32]))
    assertBool "out-of-bounds Word8 code rejected in by"  (isLeft (runBatches (from @'["sym" ::: Text, "qty" ::: Int64] ≫ by #sym count) [bad8]))
    assertBool "out-of-bounds Word32 code rejected in readColText" (isLeft (readColText "sym" bad32))
    assertBool "out-of-bounds Word8 code rejected in readColText"  (isLeft (readColText "sym" bad8))
    assertBool "short code vector rejected in evalEqTextMask"      (isLeft (evalEqTextMask "sym" "AAPL" short))
    assertBool "short code vector rejected in by"                  (isLeft (runBatches (from @'["sym" ::: Text, "qty" ::: Int64] ≫ by #sym count) [short]))

main :: IO ()
main = defaultMain $ testGroup "talos-query v2 test suite"
  [ testGroup "Hedgehog Bitmask, Arithmetic, Scan & Cross-Format Properties"
      [ testProperty "Bitmask Boolean lattice (∧/∨/∖/neg) & APL where (⍸) laws" prop_maskBooleanLaws
      , testProperty "Bitmask compress (/) & masked sum/dot reductions match oracle" prop_maskCompressAndReductions
      , testProperty "Standalone Mask comparison, reduction, scan & oversized-clamp helpers" prop_maskStandaloneHelpers
      , testProperty "Int64 Expr Num arithmetic (signum bug regression) & ifMaskInt64" prop_int64ExprArithmetic
      , testProperty "Column-vs-column comparisons (all 6 ops) across Double/Int64/Word8/Word32/Text" prop_colVsColComparisons
      , testProperty "Word8X16# 128-bit SIMD byte comparisons & ColWord8 match oracle" prop_word8SimdMatchesOracle
      , testProperty "Word32X4# 128-bit SIMD uint32 comparisons & ColWord32 match oracle" prop_word32SimdMatchesOracle
      , testProperty "Dense 256-slot countByWord8 & byWord8 (GroupAgg + split) match oracle" prop_byWord8MatchesOracle
      , testProperty "Dictionary-encoded Text (ColDictText/ColDictText8) matches ColText across by/predicates/joins/emit" prop_dictTextEquivalence
      , test_dictTextBoundsAndErrors
      , testProperty "pureSink, byHash, fallback grouping & multi-core parallel byWord8 merge" prop_pureSinkAndParallelByWord8
      , testProperty "Text-producing Mealy scans (lag/segmented/resetOn) + ParallelLookbehind" prop_textScanMatchesOracle
      , testProperty "nonNull (direct + nested JSON + JSON-in-CSV) & has/present match oracle" prop_nonNullAndHasMatchesOracle
      , testProperty "Unified CSV == NDJSON == Haskell reference oracle" prop_csvNdjsonAndOracleAgree
      , testProperty "Multi-core parallel CSV matches sequential across generated datasets" prop_parallelMatchesSequential
      , testProperty "RunConfig projected SIMD fast path matches full RFC 4180 across batch sizes" prop_fastProjMatchesFullConfig
      , testProperty "Random CSV + random expression AST matches cassava + Haskell oracle (with coverage)" prop_cassavaRandomExprOracle
      , testProperty "10,000-row multi-batch + parallel stress test matches cassava + Haskell oracle" prop_cassavaLargeMultiBatchStress
      ]
  , testGroup "Hedgehog Adversarial Bug-Class Elimination Properties"
      [ testProperty "Class 1: Universal CSV backend equivalence across adversarial CSVs (fast/slow/par/file/fileM)" prop_universalCsvBackendEquivalence
      , testProperty "Class 2: Mask narrowing (↓/split/branch/by/first*/ifMask/↓ stage) & lazy eval vs oracle" prop_maskNarrowingAndLazyEval
      , testProperty "Class 3: Hash joins (⋈ / ⟕) across ALL column types & bfLen > rtSize" prop_joinAllColumnTypes
      , testProperty "Class 4: NDJSON has/nonNull/isPresent/(.:)/zoom across all JSON & nested Maybe types" prop_ndjsonHasZoomNestedOpt
      , testProperty "Class 5: Flat vs Grouped vs Parallel NaN parity & rollingSum/Mean spike/NaN recovery" prop_flatVsGroupedAndNaNParity
      , testProperty "Class 6: emitCsvAll empty-batch-0, omit & CSV/TSV/PSV/semicolon dialect preservation" prop_emitCsvAllOmitAndDialects
      , testProperty "Class 7: NDJSON early-exit path walker, escapes, ordering, L2-chunking & ndjsonPar equiv" prop_ndjsonEarlyExitAndParEquiv
      , test_ndjsonLargeChunkAndErrorParity
      ]
  , testGroup "Trade Benchmark Differential Test (CSV vs NDJSON vs Cassava vs Aeson vs Pure Oracle)"
      [ testProperty "Hedgehog: 30-col Trade Benchmark (7 modes vs Cassava vs Aeson vs Oracle)" prop_tradeBenchDifferential
      , test_tradeBenchDeterministic5000
      ]
  , testGroup "Bluesky Jetstream Differential Test (NDJSON vs JSON-in-CSV vs Aeson vs Pure Oracle)"
      [ testProperty "Hedgehog: Bluesky Jetstream (7 modes: NDJSON/Par vs JSON-in-CSV vs Aeson vs Oracle)" prop_blueskyJetstreamDifferential
      , test_blueskyDeterministic2000
      ]
  , unitTests
  , extendedUnitTests
  ]
