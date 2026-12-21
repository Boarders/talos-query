{-# LANGUAGE DataKinds #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

module Main (main) where

import Control.Monad (forM_)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import qualified Data.Csv as Cassava
import qualified Data.HashMap.Strict as HM
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.List (sortBy)
import qualified Data.Map.Strict as M
import Data.Ord (Down(..))
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import Data.Word (Word8, Word32)
import Hedgehog hiding (diff)
import qualified Hedgehog.Gen as Gen
import qualified Hedgehog.Range as Range
import System.IO (IOMode(..), withBinaryFile)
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

main :: IO ()
main = defaultMain $ testGroup "talos-query v2 test suite"
  [ testGroup "Hedgehog Bitmask & Cross-Format Properties"
      [ testProperty "Bitmask Boolean lattice (∧/∨/∖/neg) & APL where (⍸) laws" prop_maskBooleanLaws
      , testProperty "Bitmask compress (/) & masked sum/dot reductions match oracle" prop_maskCompressAndReductions
      , testProperty "Word8X16# 128-bit SIMD byte comparisons & ColWord8 match oracle" prop_word8SimdMatchesOracle
      , testProperty "Word32X4# 128-bit SIMD uint32 comparisons & ColWord32 match oracle" prop_word32SimdMatchesOracle
      , testProperty "Dense 256-slot countByWord8 & byWord8 (GroupAgg + split) match oracle" prop_byWord8MatchesOracle
      , testProperty "Unified CSV == NDJSON == Haskell reference oracle" prop_csvNdjsonAndOracleAgree
      , testProperty "Multi-core parallel CSV matches sequential exactly" prop_parallelMatchesSequential
      , testProperty "RunConfig projected SIMD fast path matches full RFC 4180 across batch sizes" prop_fastProjMatchesFullConfig
      , testProperty "Random CSV + random expression AST matches cassava + Haskell oracle (with coverage)" prop_cassavaRandomExprOracle
      , testProperty "10,000-row multi-batch + parallel stress test matches cassava + Haskell oracle" prop_cassavaLargeMultiBatchStress
      ]
  , unitTests
  ]
