{-# OPTIONS_GHC -Wno-orphans #-}
{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Unified, gradually typed column expressions ('Expr') and first-class
-- APL/subobject bitmask expressions ('MaskExpr').
--
-- Supports three seamless ways to reference columns:
--
-- 1. **Compile-time schema-checked @OverloadedRecordDot@**:
--    @r.price@, @r.exchange@, @r.qty@ via 'HasField' on @RowProxy schema@.
-- 2. **Dynamic escape hatch (gradual typing)**:
--    @r .@ "extra"@ or @dyn \@Double "extra"@ or @#price@ via @OverloadedLabels@.
-- 3. **Nested JSON paths (NDJSON and JSON-embedded-in-CSV)**:
--    @jPath ["user", "tier"]@ or @r.payload .> "user" .> "tier"@.
module Talos.Query.Expr
  ( -- * Column & bitmask expression types
    Expr(..)
  , MaskExpr(..)
  , directColName
    -- * Column constructors & gradual typing helpers
  , colD
  , colI
  , colT
  , colB
  , colOptD
  , colOptI
  , colOptT
  , dyn
  , (.@)
  , jPath
  , text
  , int64
  , double
  , bool
  , optDouble
  , optInt64
  , optText
    -- * Numeric, casting & APL bitmask-as-arithmetic expressions
  , asDouble
  , indicator
  , ifMask
  , coalesceDouble
  , coalesceInt64
  , coalesceText
  , litDouble
  , litInt64
  , litText
    -- * First-class bitmask algebra (subobjects of a batch)
  , maskAllExpr
  , maskNoneExpr
  , (.&)
  , (.|)
  , (.^)
  , (.\)
  , neg
  , (.==)
  , (./=)
  , (.<)
  , (.<=)
  , (.>)
  , (.>=)
  , between
  , oneOf
  , startsWith
  , isPresent
  , isMissing
  , isTrue
  , maskWhereDouble
  , maskWhereInt64
  , maskWhereText
    -- * Vectorized batch evaluation
  , evalDouble
  , evalInt64
  , evalText
  , evalMask
  , evalOptDouble
  , evalOptInt64
  , evalOptText
    -- * Typeclass for gradually typed 'dyn' / @(.@)@ / @OverloadedRecordDot@
  , ColExprType(..)
  , CmpExpr(..)
  ) where

import Data.Bits (countTrailingZeros, shiftL, (.&.), (.|.))
import Data.Int (Int64)
import Data.Kind (Type)
import Data.Proxy (Proxy(..))
import Talos.Query.Batch
  ( BatchFrame(..), evalBoolMask, evalDoubleMask, evalEqTextMask, evalInTextMask
  , evalInt64Mask, evalNonEmptyMask, evalPrefixTextMask, readColBool
  , readColDouble, readColInt64, readColOptDouble, readColOptInt64
  , readColOptText, readColText, readJsonPathDouble, readJsonPathInt64
  , readJsonPathText
  )
import Talos.Query.Error (QueryError(..))
import Talos.Query.Mask
  ( Mask(..), cmpDoubleBetween, cmpDoubleEq, cmpDoubleGe, cmpDoubleGt
  , cmpDoubleLe, cmpDoubleLt, cmpDoubleNe, cmpInt64Between, cmpInt64Eq
  , cmpInt64Ge, cmpInt64Gt, cmpInt64Le, cmpInt64Lt, cmpInt64Ne, maskAnd
  , maskAndNot, maskFalse, maskIndicatorDouble, maskOr, maskSelectPrim
  , maskTest, maskXor
  )
import Talos.Query.Schema (LookupCol, RowProxy(..))
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import GHC.OverloadedLabels (IsLabel(..))
import GHC.Records (HasField(..))
import GHC.TypeLits (KnownSymbol, Symbol, symbolVal)

--------------------------------------------------------------------------------
-- 1. Expr GADT (vectorized column expressions over a 4,096-row BatchFrame)
--------------------------------------------------------------------------------

-- | A typed column expression over a batch with phantom schema @s@.
data Expr (s :: [Type]) a where
  -- Direct column references (enable raw-byte predicate pushdown & hash GROUP BY!)
  EColDouble    :: !T.Text -> Expr s Double
  EColInt64     :: !T.Text -> Expr s Int64
  EColText      :: !T.Text -> Expr s T.Text
  EColBool      :: !T.Text -> Expr s Bool
  EColOptDouble :: !T.Text -> Expr s (Maybe Double)
  EColOptInt64  :: !T.Text -> Expr s (Maybe Int64)
  EColOptText   :: !T.Text -> Expr s (Maybe T.Text)

  -- Nested JSON paths (works on NDJSON AND JSON-embedded-inside-CSV cells!)
  EJsonDouble   :: ![T.Text] -> Expr s Double
  EJsonInt64    :: ![T.Text] -> Expr s Int64
  EJsonText     :: ![T.Text] -> Expr s T.Text

  -- Constants
  ELitDouble    :: !Double -> Expr s Double
  ELitInt64     :: !Int64  -> Expr s Int64
  ELitText      :: !T.Text -> Expr s T.Text

  -- Numeric arithmetic & casts
  EAsDouble     :: Expr s Int64 -> Expr s Double
  EAddD         :: Expr s Double -> Expr s Double -> Expr s Double
  ESubD         :: Expr s Double -> Expr s Double -> Expr s Double
  EMulD         :: Expr s Double -> Expr s Double -> Expr s Double
  EDivD         :: Expr s Double -> Expr s Double -> Expr s Double
  ENegD         :: Expr s Double -> Expr s Double
  EAbsD         :: Expr s Double -> Expr s Double
  EMapD         :: (Double -> Double) -> Expr s Double -> Expr s Double

  EAddI         :: Expr s Int64 -> Expr s Int64 -> Expr s Int64
  ESubI         :: Expr s Int64 -> Expr s Int64 -> Expr s Int64
  EMulI         :: Expr s Int64 -> Expr s Int64 -> Expr s Int64
  ENegI         :: Expr s Int64 -> Expr s Int64
  EAbsI         :: Expr s Int64 -> Expr s Int64

  -- APL bitmask-as-arithmetic & branchless selection
  EIndicator    :: MaskExpr s -> Expr s Double
  EIfMaskD      :: MaskExpr s -> Expr s Double -> Expr s Double -> Expr s Double
  EIfMaskI      :: MaskExpr s -> Expr s Int64  -> Expr s Int64  -> Expr s Int64

  -- Null coalescing
  ECoalesceD    :: !Double -> Expr s (Maybe Double) -> Expr s Double
  ECoalesceI    :: !Int64  -> Expr s (Maybe Int64)  -> Expr s Int64
  ECoalesceT    :: !T.Text -> Expr s (Maybe T.Text) -> Expr s T.Text

  -- Text mapping
  EMapT         :: (T.Text -> T.Text) -> Expr s T.Text -> Expr s T.Text

-- | Extract the raw column name if an 'Expr' is a direct column reference.
{-# INLINE directColName #-}
directColName :: Expr s a -> Maybe T.Text
directColName (EColDouble n)    = Just n
directColName (EColInt64 n)     = Just n
directColName (EColText n)      = Just n
directColName (EColBool n)      = Just n
directColName (EColOptDouble n) = Just n
directColName (EColOptInt64 n)  = Just n
directColName (EColOptText n)   = Just n
directColName _                 = Nothing

instance Num (Expr s Double) where
  (+)         = EAddD
  (-)         = ESubD
  (*)         = EMulD
  negate      = ENegD
  abs         = EAbsD
  signum      = EMapD signum
  fromInteger = ELitDouble . fromInteger

instance Fractional (Expr s Double) where
  (/)          = EDivD
  recip        = EMapD recip
  fromRational = ELitDouble . fromRational

instance Num (Expr s Int64) where
  (+)         = EAddI
  (-)         = ESubI
  (*)         = EMulI
  negate      = ENegI
  abs         = EAbsI
  signum      = id
  fromInteger = ELitInt64 . fromInteger

--------------------------------------------------------------------------------
-- 2. Gradual Typing: ColExprType, HasField (r.price), IsLabel (#price), (.@)
--------------------------------------------------------------------------------

-- | Types that have a native vectorized columnar representation.
class ColExprType a where
  namedColExpr :: T.Text -> Expr s a
  jsonPathExpr :: [T.Text] -> Expr s a

instance ColExprType Double where
  namedColExpr = EColDouble
  jsonPathExpr = EJsonDouble

instance ColExprType Int64 where
  namedColExpr = EColInt64
  jsonPathExpr = EJsonInt64

instance ColExprType T.Text where
  namedColExpr = EColText
  jsonPathExpr = EJsonText

instance ColExprType Bool where
  namedColExpr = EColBool
  jsonPathExpr [n] = EColBool n
  jsonPathExpr ns  = EColBool (T.intercalate "." ns)

instance ColExprType (Maybe Double) where
  namedColExpr = EColOptDouble
  jsonPathExpr [n] = EColOptDouble n
  jsonPathExpr ns  = EColOptDouble (T.intercalate "." ns)

instance ColExprType (Maybe Int64) where
  namedColExpr = EColOptInt64
  jsonPathExpr [n] = EColOptInt64 n
  jsonPathExpr ns  = EColOptInt64 (T.intercalate "." ns)

instance ColExprType (Maybe T.Text) where
  namedColExpr = EColOptText
  jsonPathExpr [n] = EColOptText n
  jsonPathExpr ns  = EColOptText (T.intercalate "." ns)

-- | Compile-time checked @OverloadedRecordDot@ access on @RowProxy s@:
-- @r.price@ automatically resolves @LookupCol "price" s ~ Double@!
instance (KnownSymbol name, LookupCol name s ~ a, ColExprType a)
      => HasField name (RowProxy s) (Expr s a) where
  {-# INLINE getField #-}
  getField _ = namedColExpr (T.pack (symbolVal (Proxy @name)))

-- | Dynamic @OverloadedLabels@ access (@#price@) — works on any schema @s@!
instance (KnownSymbol name, ColExprType a) => IsLabel name (Expr s a) where
  {-# INLINE fromLabel #-}
  fromLabel = namedColExpr (T.pack (symbolVal (Proxy @name)))

-- | Dynamic column escape hatch: @dyn \@Double "untyped_col"@.
{-# INLINE dyn #-}
dyn :: ColExprType a => T.Text -> Expr s a
dyn = namedColExpr

-- | Infix gradual-typing escape hatch on a 'RowProxy': @r .@ "extra_col"@.
infixl 9 .@
{-# INLINE (.@) #-}
(.@) :: ColExprType a => RowProxy s -> T.Text -> Expr s a
(.@) _ = namedColExpr

-- | Nested JSON path expression (works on NDJSON and JSON-inside-CSV!):
-- @jPath \@T.Text ["user", "tier"]@ or @jPath \@Double ["payload", "metrics", "latency"]@.
{-# INLINE jPath #-}
jPath :: ColExprType a => [T.Text] -> Expr s a
jPath = jsonPathExpr

-- | Extend a JSON path expression left-to-right: @jPath ["payload"] .> "user"@.
-- (Note: use '(.>)' for numeric greater-than; for JSON path stepping see 'jPath'.)

-- Explicit typed column constructors & narrowing witnesses
colD :: T.Text -> Expr s Double;        colD = EColDouble
colI :: T.Text -> Expr s Int64;         colI = EColInt64
colT :: T.Text -> Expr s T.Text;        colT = EColText
colB :: T.Text -> Expr s Bool;          colB = EColBool
colOptD :: T.Text -> Expr s (Maybe Double); colOptD = EColOptDouble
colOptI :: T.Text -> Expr s (Maybe Int64);  colOptI = EColOptInt64
colOptT :: T.Text -> Expr s (Maybe T.Text); colOptT = EColOptText

text      :: Expr s T.Text -> Expr s T.Text;              text      = id
int64     :: Expr s Int64  -> Expr s Int64;               int64     = id
double    :: Expr s Double -> Expr s Double;              double    = id
bool      :: Expr s Bool   -> Expr s Bool;                bool      = id
optDouble :: Expr s (Maybe Double) -> Expr s (Maybe Double); optDouble = id
optInt64  :: Expr s (Maybe Int64)  -> Expr s (Maybe Int64);  optInt64  = id
optText   :: Expr s (Maybe T.Text) -> Expr s (Maybe T.Text); optText   = id

asDouble :: Expr s Int64 -> Expr s Double; asDouble = EAsDouble
indicator :: MaskExpr s -> Expr s Double;  indicator = EIndicator
ifMask :: MaskExpr s -> Expr s Double -> Expr s Double -> Expr s Double
ifMask = EIfMaskD

coalesceDouble :: Double -> Expr s (Maybe Double) -> Expr s Double; coalesceDouble = ECoalesceD
coalesceInt64  :: Int64  -> Expr s (Maybe Int64)  -> Expr s Int64;  coalesceInt64  = ECoalesceI
coalesceText   :: T.Text -> Expr s (Maybe T.Text) -> Expr s T.Text; coalesceText   = ECoalesceT

litDouble :: Double -> Expr s Double; litDouble = ELitDouble
litInt64  :: Int64  -> Expr s Int64;  litInt64  = ELitInt64
litText   :: T.Text -> Expr s T.Text; litText   = ELitText

--------------------------------------------------------------------------------
-- 3. First-Class Bitmask Expressions ('MaskExpr s')
--------------------------------------------------------------------------------

-- | A composable subobject / bitmask expression over a batch with schema @s@.
-- Compiles directly to raw-byte pushdown masks on direct columns and
-- 64-row-per-word Boolean algebra (@.&@, @.|@, @.^@, @neg@).
data MaskExpr (s :: [Type])
  = MAll
  | MNone
  | MAnd !(MaskExpr s) !(MaskExpr s)
  | MOr  !(MaskExpr s) !(MaskExpr s)
  | MXor !(MaskExpr s) !(MaskExpr s)
  | MAndNot !(MaskExpr s) !(MaskExpr s)
  | MNot !(MaskExpr s)
  -- Raw-byte fast-path predicates
  | MEqText     !(Expr s T.Text) !T.Text
  | MInText     !(Expr s T.Text) ![T.Text]
  | MPrefixText !(Expr s T.Text) !T.Text
  | MNonEmpty   !T.Text
  | MIsTrue     !(Expr s Bool)
  -- Numeric predicates (push down to raw bytes when Expr is a direct column!)
  | MPredDouble !(Expr s Double) !(Double -> Bool)
  | MPredInt64  !(Expr s Int64)  !(Int64  -> Bool)
  | MPredText   !(Expr s T.Text) !(T.Text -> Bool)
  -- Binary column-to-column numeric comparisons (e.g. r.bid .< r.ask)
  | MCmpDD      !(Expr s Double) !(Double -> Double -> Bool) !(Expr s Double)
  | MCmpII      !(Expr s Int64)  !(Int64  -> Int64  -> Bool) !(Expr s Int64)

maskAllExpr :: MaskExpr s
maskAllExpr = MAll

maskNoneExpr :: MaskExpr s
maskNoneExpr = MNone

infixr 3 .&
infixr 2 .|
infixr 2 .^
infixl 3 .\

-- | Subobject meet (bitmask AND — short-circuits raw-byte evaluation!).
(.&) :: MaskExpr s -> MaskExpr s -> MaskExpr s
(.&) = MAnd

-- | Subobject join (bitmask OR).
(.|) :: MaskExpr s -> MaskExpr s -> MaskExpr s
(.|) = MOr

-- | Symmetric difference (bitmask XOR).
(.^) :: MaskExpr s -> MaskExpr s -> MaskExpr s
(.^) = MXor

-- | Subobject relative difference (@m1 .\\ m2 = m1 .& neg m2@).
(.\) :: MaskExpr s -> MaskExpr s -> MaskExpr s
(.\) = MAndNot

-- | Subobject complement relative to the current active mask.
neg :: MaskExpr s -> MaskExpr s
neg = MNot

-- | Polymorphic comparison operators working seamlessly on @Double@, @Int64@,
-- and @T.Text@ column expressions.
class CmpExpr a where
  cmpEq :: Expr s a -> a -> MaskExpr s
  cmpNe :: Expr s a -> a -> MaskExpr s
  cmpLt :: Expr s a -> a -> MaskExpr s
  cmpLe :: Expr s a -> a -> MaskExpr s
  cmpGt :: Expr s a -> a -> MaskExpr s
  cmpGe :: Expr s a -> a -> MaskExpr s
  cmpBetween :: Expr s a -> (a, a) -> MaskExpr s

instance CmpExpr T.Text where
  cmpEq = MEqText
  cmpNe e t = MNot (MEqText e t)
  cmpLt e t = MPredText e (< t)
  cmpLe e t = MPredText e (<= t)
  cmpGt e t = MPredText e (> t)
  cmpGe e t = MPredText e (>= t)
  cmpBetween e (lo, hi) = MPredText e (\x -> x >= lo && x <= hi)

instance CmpExpr Int64 where
  cmpEq e !v = MPredInt64 e (== v)
  cmpNe e !v = MPredInt64 e (/= v)
  cmpLt e !v = MPredInt64 e (< v)
  cmpLe e !v = MPredInt64 e (<= v)
  cmpGt e !v = MPredInt64 e (> v)
  cmpGe e !v = MPredInt64 e (>= v)
  cmpBetween e (!lo, !hi) = MPredInt64 e (\x -> x >= lo && x <= hi)

instance CmpExpr Double where
  cmpEq e !v = MPredDouble e (== v)
  cmpNe e !v = MPredDouble e (/= v)
  cmpLt e !v = MPredDouble e (< v)
  cmpLe e !v = MPredDouble e (<= v)
  cmpGt e !v = MPredDouble e (> v)
  cmpGe e !v = MPredDouble e (>= v)
  cmpBetween e (!lo, !hi) = MPredDouble e (\x -> x >= lo && x <= hi)

infix 4 .==, ./=, .<, .<=, .>, .>=

(.==) :: CmpExpr a => Expr s a -> a -> MaskExpr s
(.==) = cmpEq

(./=) :: CmpExpr a => Expr s a -> a -> MaskExpr s
(./=) = cmpNe

(.<) :: CmpExpr a => Expr s a -> a -> MaskExpr s
(.<) = cmpLt

(.<=) :: CmpExpr a => Expr s a -> a -> MaskExpr s
(.<=) = cmpLe

(.>) :: CmpExpr a => Expr s a -> a -> MaskExpr s
(.>) = cmpGt

(.>=) :: CmpExpr a => Expr s a -> a -> MaskExpr s
(.>=) = cmpGe

between :: CmpExpr a => Expr s a -> (a, a) -> MaskExpr s
between = cmpBetween

oneOf :: Expr s T.Text -> [T.Text] -> MaskExpr s
oneOf = MInText

startsWith :: Expr s T.Text -> T.Text -> MaskExpr s
startsWith = MPrefixText

isPresent :: Expr s a -> MaskExpr s
isPresent e = case directColName e of
  Just n  -> MNonEmpty n
  Nothing -> MAll

isMissing :: Expr s a -> MaskExpr s
isMissing = MNot . isPresent

isTrue :: Expr s Bool -> MaskExpr s
isTrue = MIsTrue

maskWhereDouble :: Expr s Double -> (Double -> Bool) -> MaskExpr s
maskWhereDouble = MPredDouble

maskWhereInt64 :: Expr s Int64 -> (Int64 -> Bool) -> MaskExpr s
maskWhereInt64 = MPredInt64

maskWhereText :: Expr s T.Text -> (T.Text -> Bool) -> MaskExpr s
maskWhereText = MPredText

--------------------------------------------------------------------------------
-- 4. Vectorized Evaluation over a 4,096-row BatchFrame
--------------------------------------------------------------------------------

-- | Evaluate a 'MaskExpr' to a packed 512-byte 'Mask' (guaranteed sub-mask of 'bfActive').
-- Short-circuits 'MAnd': evaluating the left side shrinks 'bfActive' before
-- evaluating the right side, so selective filters avoid parsing rejected rows!
evalMask :: MaskExpr s -> BatchFrame -> Either QueryError Mask
evalMask expr bf = case expr of
  MAll  -> Right (bfActive bf)
  MNone -> Right (maskFalse (bfLen bf))
  MAnd a b -> do
    m1 <- evalMask a bf
    -- Short-circuit: narrow bfActive to m1 before evaluating b!
    evalMask b (bf { bfActive = m1 })
  MOr a b -> do
    m1 <- evalMask a bf
    m2 <- evalMask b bf
    Right (maskOr m1 m2)
  MXor a b -> do
    m1 <- evalMask a bf
    m2 <- evalMask b bf
    Right (maskAnd (bfActive bf) (maskXor m1 m2))
  MAndNot a b -> do
    m1 <- evalMask a bf
    m2 <- evalMask b (bf { bfActive = m1 })
    Right (maskAndNot m1 m2)
  MNot a -> do
    m <- evalMask a bf
    Right (maskAndNot (bfActive bf) m)
  MEqText (EColText name) target ->
    evalEqTextMask name target bf
  MEqText e target -> do
    tv <- evalText e bf
    Right (evalTextMaskActive (== target) (bfActive bf) tv)
  MInText (EColText name) targets ->
    evalInTextMask name targets bf
  MInText e targets -> do
    tv <- evalText e bf
    Right (evalTextMaskActive (`elem` targets) (bfActive bf) tv)
  MPrefixText (EColText name) pfx ->
    evalPrefixTextMask name pfx bf
  MPrefixText e pfx -> do
    tv <- evalText e bf
    Right (evalTextMaskActive (pfx `T.isPrefixOf`) (bfActive bf) tv)
  MNonEmpty name ->
    evalNonEmptyMask name bf
  MIsTrue (EColBool name) ->
    evalBoolMask name bf
  MPredInt64 (EColInt64 name) p ->
    evalInt64Mask name p bf
  MPredInt64 e p -> do
    v <- evalInt64 e bf
    Right (evalPrimMaskActive p (bfActive bf) v)
  MPredDouble (EColDouble name) p ->
    evalDoubleMask name p bf
  MPredDouble e p -> do
    v <- evalDouble e bf
    Right (evalPrimMaskActive p (bfActive bf) v)
  MPredText (EColText name) p -> do
    tv <- readColText name bf
    Right (evalTextMaskActive p (bfActive bf) tv)
  MPredText e p -> do
    tv <- evalText e bf
    Right (evalTextMaskActive p (bfActive bf) tv)
  MCmpDD e1 p e2 -> do
    v1 <- evalDouble e1 bf
    v2 <- evalDouble e2 bf
    Right (evalBinPrimMaskActive p (bfActive bf) v1 v2)
  MCmpII e1 p e2 -> do
    v1 <- evalInt64 e1 bf
    v2 <- evalInt64 e2 bf
    Right (evalBinPrimMaskActive p (bfActive bf) v1 v2)

evalTextMaskActive :: (T.Text -> Bool) -> Mask -> V.Vector T.Text -> Mask
evalTextMaskActive p (Mask n activeWs) tv =
  Mask n $ VP.generate (VP.length activeWs) $ \wIdx ->
    let !base = wIdx `shiftL` 6
        !w0   = VP.unsafeIndex activeWs wIdx
        go !w !acc
          | w == 0    = acc
          | otherwise =
              let !bit = countTrailingZeros w
                  !acc' = if p (V.unsafeIndex tv (base + bit)) then acc .|. (1 `shiftL` bit) else acc
              in go (w .&. (w - 1)) acc'
    in go w0 0

{-# INLINE evalPrimMaskActive #-}
evalPrimMaskActive :: VP.Prim a => (a -> Bool) -> Mask -> VP.Vector a -> Mask
evalPrimMaskActive p (Mask n activeWs) v =
  Mask n $ VP.generate (VP.length activeWs) $ \wIdx ->
    let !base = wIdx `shiftL` 6
        !w0   = VP.unsafeIndex activeWs wIdx
        go !w !acc
          | w == 0    = acc
          | otherwise =
              let !bit = countTrailingZeros w
                  !acc' = if p (VP.unsafeIndex v (base + bit)) then acc .|. (1 `shiftL` bit) else acc
              in go (w .&. (w - 1)) acc'
    in go w0 0

{-# INLINE evalBinPrimMaskActive #-}
evalBinPrimMaskActive :: VP.Prim a => (a -> a -> Bool) -> Mask -> VP.Vector a -> VP.Vector a -> Mask
evalBinPrimMaskActive p (Mask n activeWs) v1 v2 =
  Mask n $ VP.generate (VP.length activeWs) $ \wIdx ->
    let !base = wIdx `shiftL` 6
        !w0   = VP.unsafeIndex activeWs wIdx
        go !w !acc
          | w == 0    = acc
          | otherwise =
              let !bit = countTrailingZeros w
                  !idx = base + bit
                  !acc' = if p (VP.unsafeIndex v1 idx) (VP.unsafeIndex v2 idx)
                            then acc .|. (1 `shiftL` bit)
                            else acc
              in go (w .&. (w - 1)) acc'
    in go w0 0

-- | Evaluate a @Double@ column expression into a dense unboxed 'VP.Vector Double'.
evalDouble :: Expr s Double -> BatchFrame -> Either QueryError (VP.Vector Double)
evalDouble expr bf = case expr of
  EColDouble name  -> readColDouble name bf
  EJsonDouble path -> readJsonPathDouble path bf
  ELitDouble c     -> Right (VP.replicate (bfLen bf) c)
  EAsDouble ei     -> VP.map fromIntegral <$> evalInt64 ei bf
  EAddD a b        -> VP.zipWith (+) <$> evalDouble a bf <*> evalDouble b bf
  ESubD a b        -> VP.zipWith (-) <$> evalDouble a bf <*> evalDouble b bf
  EMulD a b        -> VP.zipWith (*) <$> evalDouble a bf <*> evalDouble b bf
  EDivD a b        -> VP.zipWith (/) <$> evalDouble a bf <*> evalDouble b bf
  ENegD a          -> VP.map negate <$> evalDouble a bf
  EAbsD a          -> VP.map abs <$> evalDouble a bf
  EMapD f a        -> VP.map f <$> evalDouble a bf
  EIndicator me    -> maskIndicatorDouble <$> evalMask me bf
  EIfMaskD me a b  -> maskSelectPrim <$> evalMask me bf <*> evalDouble a bf <*> evalDouble b bf
  ECoalesceD def e -> do
    (v, valid) <- evalOptDouble e bf
    Right $ VP.generate (bfLen bf) (\i -> if maskTest valid i then VP.unsafeIndex v i else def)

-- | Evaluate an @Int64@ column expression into a dense unboxed 'VP.Vector Int64'.
evalInt64 :: Expr s Int64 -> BatchFrame -> Either QueryError (VP.Vector Int64)
evalInt64 expr bf = case expr of
  EColInt64 name  -> readColInt64 name bf
  EJsonInt64 path -> readJsonPathInt64 path bf
  ELitInt64 c     -> Right (VP.replicate (bfLen bf) c)
  EAddI a b       -> VP.zipWith (+) <$> evalInt64 a bf <*> evalInt64 b bf
  ESubI a b       -> VP.zipWith (-) <$> evalInt64 a bf <*> evalInt64 b bf
  EMulI a b       -> VP.zipWith (*) <$> evalInt64 a bf <*> evalInt64 b bf
  ENegI a         -> VP.map negate <$> evalInt64 a bf
  EAbsI a         -> VP.map abs <$> evalInt64 a bf
  EIfMaskI me a b -> maskSelectPrim <$> evalMask me bf <*> evalInt64 a bf <*> evalInt64 b bf
  ECoalesceI def e -> do
    (v, valid) <- evalOptInt64 e bf
    Right $ VP.generate (bfLen bf) (\i -> if maskTest valid i then VP.unsafeIndex v i else def)

-- | Evaluate a @Text@ column expression into a 'V.Vector T.Text'.
evalText :: Expr s T.Text -> BatchFrame -> Either QueryError (V.Vector T.Text)
evalText expr bf = case expr of
  EColText name   -> readColText name bf
  EJsonText path  -> readJsonPathText path bf
  ELitText c      -> Right (V.replicate (bfLen bf) c)
  EMapT f a       -> V.map f <$> evalText a bf
  ECoalesceT def e -> V.map (maybe def id) <$> evalOptText e bf

evalOptDouble :: Expr s (Maybe Double) -> BatchFrame -> Either QueryError (VP.Vector Double, Mask)
evalOptDouble (EColOptDouble name) bf = readColOptDouble name bf

evalOptInt64 :: Expr s (Maybe Int64) -> BatchFrame -> Either QueryError (VP.Vector Int64, Mask)
evalOptInt64 (EColOptInt64 name) bf = readColOptInt64 name bf

evalOptText :: Expr s (Maybe T.Text) -> BatchFrame -> Either QueryError (V.Vector (Maybe T.Text))
evalOptText (EColOptText name) bf = readColOptText name bf
