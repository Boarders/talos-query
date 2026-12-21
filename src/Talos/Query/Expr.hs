{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DataKinds #-}
{-# OPTIONS_GHC -Wno-orphans #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE FunctionalDependencies #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Gradually typed vectorized column, bitmask, and Mealy-scan expressions
-- ('Expr', with @type MaskExpr s = Expr s Bool@).
--
-- Supports three modes:
--
-- 1. __Schema-checked labels__ (@#price@, @#exchange@):
--    under @from \@Schema@, column types are inferred from the schema and
--    missing columns fail at compile time.
-- 2. __Gradual \/ dynamic exploration__ (@fromAny@ or @dyn "col"@):
--    under 'AnySchema', @#col@ resolves dynamically with no upfront schema.
-- 3. __Nested JSON path stepping__ (@#meta .: #author@):
--    works both statically (with @"meta" ::: Json MetaSchema@) and
--    dynamically on NDJSON or JSON-in-CSV.
--
-- @
-- from \@Schema
--   ≫ #delta    ≔ #high - #low                 -- Expr s Double
--   ≫ #flagged  ≔ #delta .> 1.0                -- Expr s Bool (bitmask)
--   ≫ #newGroup ≔ #group ⨟ changed             -- Expr s Bool (Mealy scan)
--   ≫ #smoothed ≔ #val   ⨟ diff ⨟ rollingMean 2 -- Fused Mealy scan
--   ≫ #cumDelta ≔ #delta ⨟ segmented #newGroup runSum
-- @
module Talos.Query.Expr
  ( -- * Unified column, bitmask & scan expression GADT
    Expr(..)
  , MaskExpr
  , directColName
  , exprCols
  , prefixExprPath
    -- * Column references & gradual typing helpers
  , colD
  , colI
  , colW8
  , colW32
  , colT
  , colB
  , colOptD
  , colOptI
  , colOptT
  , dyn
  , (.@)
  , jPath
  , (.:)
  , JsonStep(..)
  , text
  , int64
  , word8
  , word32
  , double
  , bool
  , optDouble
  , optInt64
  , optText
    -- * Numeric, casting, literal & APL indicator expressions
  , LitExpr(..)
  , dbl
  , asDouble
  , ind
  , indicator
  , ifMask
  , coalesceDouble
  , coalesceInt64
  , coalesceText
  , litDouble
  , litInt64
  , litWord8
  , litWord32
  , litText
    -- * First-class bitmask predicates & hash-set membership (∈ / inSet)
  , maskAllExpr
  , maskNoneExpr
  , (.==)
  , (./=)
  , (.<)
  , (.<=)
  , (.>)
  , (.>=)
  , between
  , oneOf
  , startsWith
  , (∈)
  , inSet
  , notInSet
  , has
  , present
  , isPresent
  , isMissing
  , isTrue
  , maskWhereDouble
  , maskWhereInt64
  , maskWhereText
    -- * Column-to-Mealy scan pipe ('⨟', '|>>', 'segmented', 'resetOn')
  , ScanInputTag(..)
  , ScanInputVal(..)
  , SegmentedScan(..)
  , ResetOnScan(..)
  , ScanOp(..)
  , segmented
  , resetOn
  , (⨟)
  , (|>>)
    -- * Vectorized batch evaluation
  , evalDouble
  , evalInt64
  , evalWord8
  , evalWord32
  , evalText
  , evalMask
  , evalOptDouble
  , evalOptInt64
  , evalOptText
  , runSingleBatchDoubleScan
  , runSingleBatchPrimScan
  , runSingleBatchSegPrimScan
  , runSingleBatchBoolScan
  , runSingleBatchSegBoolScan
  , runBoolOnBoxed
    -- * Typeclasses
  , ColExprType(..)
  , CmpExpr(..)
  ) where

import qualified Control.Category as Cat
import Control.Monad.ST (runST)
import Data.Bits (countTrailingZeros, shiftL, (.&.), (.|.))
import qualified Data.ByteString.Short as SBS
import qualified Data.HashSet as HS
import Data.Int (Int64)
import Data.Kind (Type)
import Data.Proxy (Proxy(..))
import Data.String (IsString(..))
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word8, Word32, Word64)
import GHC.OverloadedLabels (IsLabel(..))
import GHC.Records (HasField(..))
import GHC.TypeLits (KnownSymbol, Symbol, symbolVal)
import Talos.Query.Batch
  ( BatchFrame(..), CmpOp(..), evalBoolMask, evalDoubleBinCmp, evalDoubleCmpMask
  , evalDoubleMask, evalDoubleVecCmp, evalEqTextMask, evalInTextMask
  , evalInt64BinCmp, evalInt64CmpMask, evalInt64Mask, evalInt64VecCmp
  , evalNonEmptyMask, evalPrefixTextMask, evalWord8BinCmp, evalWord8CmpMask
  , evalWord8VecCmp, evalWord32BinCmp, evalWord32CmpMask, evalWord32VecCmp
  , readColBool, readColDouble, readColInt64, readColOptDouble, readColOptInt64
  , readColOptText, readColText, readColWord8, readColWord32, readJsonPathBool
  , readJsonPathDouble, readJsonPathInt64, readJsonPathText
  )
import Talos.Query.Error (QueryError(..))
import Talos.Query.Join (KeySet(..), probeKeySetMask)
import Talos.Query.Mask
  ( Boolean(..), Mask(..), maskAnd, maskAndNot, maskFalse, maskIndicatorDouble
  , maskOr, maskSelectPrim, maskTest, maskXor
  )
import Talos.Query.Scan (DoubleBatchKernel(..), StatefulScan(..), changed, segmentedScan)
import Talos.Query.Schema
  ( Json, Label(..), LookupCol, ResolveCol, RowProxy(..), labelText )

--------------------------------------------------------------------------------
-- 1. Unified Expr GADT (Columns, Arithmetic, Bitmasks & Mealy Scans)
--------------------------------------------------------------------------------

-- | First-class bitmask expression (a boolean column expression).
type MaskExpr s = Expr s Bool

-- | Typed column input witness for Mealy scans ('EScan' / 'EScanSeg' / 'EScanRst').
data ScanInputTag a where
  SITDouble :: ScanInputTag Double
  SITInt64  :: ScanInputTag Int64
  SITText   :: ScanInputTag T.Text

class ScanInputVal a where
  scanInputTag :: ScanInputTag a

instance ScanInputVal Double where scanInputTag = SITDouble
instance ScanInputVal Int64  where scanInputTag = SITInt64
instance ScanInputVal T.Text where scanInputTag = SITText

-- | A typed vectorized column / bitmask / scan expression over schema @s@.
data Expr (s :: [Type]) a where
  -- Direct column references
  EColDouble    :: !T.Text -> Expr s Double
  EColInt64     :: !T.Text -> Expr s Int64
  EColWord8     :: !T.Text -> Expr s Word8
  EColWord32    :: !T.Text -> Expr s Word32
  EColText      :: !T.Text -> Expr s T.Text
  EColBool      :: !T.Text -> Expr s Bool
  EColOptDouble :: !T.Text -> Expr s (Maybe Double)
  EColOptInt64  :: !T.Text -> Expr s (Maybe Int64)
  EColOptText   :: !T.Text -> Expr s (Maybe T.Text)

  -- Nested JSON object focus (carries path + nested schema for (.:) stepping!)
  EJsonObj      :: ![T.Text] -> Expr s (Json nested)

  -- Nested JSON leaf paths (works on NDJSON AND JSON-embedded-inside-CSV!)
  EJsonDouble   :: ![T.Text] -> Expr s Double
  EJsonInt64    :: ![T.Text] -> Expr s Int64
  EJsonText     :: ![T.Text] -> Expr s T.Text
  EJsonBool     :: ![T.Text] -> Expr s Bool

  -- Constants
  ELitDouble    :: !Double -> Expr s Double
  ELitInt64     :: !Int64  -> Expr s Int64
  ELitWord8     :: !Word8  -> Expr s Word8
  ELitWord32    :: !Word32 -> Expr s Word32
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
  EIndicator    :: Expr s Bool -> Expr s Double
  EIfMaskD      :: Expr s Bool -> Expr s Double -> Expr s Double -> Expr s Double
  EIfMaskI      :: Expr s Bool -> Expr s Int64  -> Expr s Int64  -> Expr s Int64

  -- Null coalescing
  ECoalesceD    :: !Double -> Expr s (Maybe Double) -> Expr s Double
  ECoalesceI    :: !Int64  -> Expr s (Maybe Int64)  -> Expr s Int64
  ECoalesceT    :: !T.Text -> Expr s (Maybe T.Text) -> Expr s T.Text

  -- Text mapping
  EMapT         :: (T.Text -> T.Text) -> Expr s T.Text -> Expr s T.Text

  -- Boolean bitmask algebra (Expr s Bool == MaskExpr s!)
  MAll          :: Expr s Bool
  MNone         :: Expr s Bool
  MAnd          :: !(Expr s Bool) -> !(Expr s Bool) -> Expr s Bool
  MOr           :: !(Expr s Bool) -> !(Expr s Bool) -> Expr s Bool
  MXor          :: !(Expr s Bool) -> !(Expr s Bool) -> Expr s Bool
  MAndNot       :: !(Expr s Bool) -> !(Expr s Bool) -> Expr s Bool
  MNot          :: !(Expr s Bool) -> Expr s Bool
  MEqText       :: !(Expr s T.Text) -> !T.Text -> Expr s Bool
  MInText       :: !(Expr s T.Text) -> ![T.Text] -> Expr s Bool
  MPrefixText   :: !(Expr s T.Text) -> !T.Text -> Expr s Bool
  MInKeySet     :: !(Expr s T.Text) -> !KeySet -> Expr s Bool
  MNonEmpty     :: !T.Text -> Expr s Bool
  MPredDouble   :: !(Expr s Double) -> !(Double -> Bool) -> Expr s Bool
  MPredInt64    :: !(Expr s Int64)  -> !(Int64  -> Bool) -> Expr s Bool
  MPredText     :: !(Expr s T.Text) -> !(T.Text -> Bool) -> Expr s Bool
  MCmpInt64Lit  :: !(Expr s Int64)  -> !CmpOp -> !Int64  -> Expr s Bool
  MCmpDoubleLit :: !(Expr s Double) -> !CmpOp -> !Double -> Expr s Bool
  MCmpWord8Lit  :: !(Expr s Word8)  -> !CmpOp -> !Word8  -> Expr s Bool
  MCmpWord32Lit :: !(Expr s Word32) -> !CmpOp -> !Word32 -> Expr s Bool
  MCmpDD        :: !(Expr s Double) -> !CmpOp -> !(Expr s Double) -> Expr s Bool
  MCmpII        :: !(Expr s Int64)  -> !CmpOp -> !(Expr s Int64)  -> Expr s Bool
  MCmpWW        :: !(Expr s Word8)  -> !CmpOp -> !(Expr s Word8)  -> Expr s Bool
  MCmpW32       :: !(Expr s Word32) -> !CmpOp -> !(Expr s Word32) -> Expr s Bool
  MCmpTT        :: !(Expr s T.Text) -> !(T.Text -> T.Text -> Bool) -> !(Expr s T.Text) -> Expr s Bool

  -- Stateful streaming Mealy scans (fused by ⨟, cross-batch state managed by ≔ / with!)
  EScan         :: !(ScanInputTag a) -> !(Expr s a) -> !(StatefulScan a b) -> Expr s b
  EScanSeg      :: !(ScanInputTag a) -> !(Expr s Bool) -> !(Expr s a) -> !(StatefulScan (Bool, a) b) -> Expr s b
  EScanRst      :: !(ScanInputTag a) -> !(Expr s T.Text) -> !(Expr s a) -> !(StatefulScan (Bool, a) b) -> Expr s b

{-# INLINE directColName #-}
directColName :: Expr s a -> Maybe T.Text
directColName (EColDouble n)    = Just n
directColName (EColInt64 n)     = Just n
directColName (EColWord8 n)     = Just n
directColName (EColWord32 n)    = Just n
directColName (EColText n)      = Just n
directColName (EColBool n)      = Just n
directColName (EColOptDouble n) = Just n
directColName (EColOptInt64 n)  = Just n
directColName (EColOptText n)   = Just n
directColName (EJsonObj [n])    = Just n
directColName _                 = Nothing

-- | Collect all column names referenced anywhere in an 'Expr' (used by the
-- zero-copy projected SIMD CSV scanner to skip unreferenced columns!).
exprCols :: Expr s a -> [T.Text]
exprCols e = case e of
  EColDouble n       -> [n]
  EColInt64 n        -> [n]
  EColWord8 n        -> [n]
  EColWord32 n       -> [n]
  EColText n         -> [n]
  EColBool n         -> [n]
  EColOptDouble n    -> [n]
  EColOptInt64 n     -> [n]
  EColOptText n      -> [n]
  EJsonObj (n:_)     -> [n]
  EJsonObj []        -> []
  EJsonDouble (n:_)  -> [n]
  EJsonDouble []     -> []
  EJsonInt64 (n:_)   -> [n]
  EJsonInt64 []      -> []
  EJsonText (n:_)    -> [n]
  EJsonText []       -> []
  EJsonBool (n:_)    -> [n]
  EJsonBool []       -> []
  ELitDouble _       -> []
  ELitInt64 _        -> []
  ELitWord8 _        -> []
  ELitWord32 _       -> []
  ELitText _         -> []
  EAsDouble a        -> exprCols a
  EAddD a b          -> exprCols a ++ exprCols b
  ESubD a b          -> exprCols a ++ exprCols b
  EMulD a b          -> exprCols a ++ exprCols b
  EDivD a b          -> exprCols a ++ exprCols b
  ENegD a            -> exprCols a
  EAbsD a            -> exprCols a
  EMapD _ a          -> exprCols a
  EAddI a b          -> exprCols a ++ exprCols b
  ESubI a b          -> exprCols a ++ exprCols b
  EMulI a b          -> exprCols a ++ exprCols b
  ENegI a            -> exprCols a
  EAbsI a            -> exprCols a
  EIndicator m       -> exprCols m
  EIfMaskD m a b     -> exprCols m ++ exprCols a ++ exprCols b
  EIfMaskI m a b     -> exprCols m ++ exprCols a ++ exprCols b
  ECoalesceD _ a     -> exprCols a
  ECoalesceI _ a     -> exprCols a
  ECoalesceT _ a     -> exprCols a
  EMapT _ a          -> exprCols a
  MAll               -> []
  MNone              -> []
  MAnd a b           -> exprCols a ++ exprCols b
  MOr a b            -> exprCols a ++ exprCols b
  MXor a b           -> exprCols a ++ exprCols b
  MAndNot a b        -> exprCols a ++ exprCols b
  MNot a             -> exprCols a
  MEqText a _        -> exprCols a
  MInText a _        -> exprCols a
  MPrefixText a _    -> exprCols a
  MInKeySet a _      -> exprCols a
  MNonEmpty n        -> [n]
  MPredDouble a _       -> exprCols a
  MPredInt64 a _        -> exprCols a
  MPredText a _         -> exprCols a
  MCmpInt64Lit a _ _    -> exprCols a
  MCmpDoubleLit a _ _   -> exprCols a
  MCmpWord8Lit a _ _    -> exprCols a
  MCmpWord32Lit a _ _   -> exprCols a
  MCmpDD a _ b       -> exprCols a ++ exprCols b
  MCmpII a _ b       -> exprCols a ++ exprCols b
  MCmpWW a _ b       -> exprCols a ++ exprCols b
  MCmpW32 a _ b      -> exprCols a ++ exprCols b
  MCmpTT a _ b       -> exprCols a ++ exprCols b
  EScan _ a _        -> exprCols a
  EScanSeg _ m a _   -> exprCols m ++ exprCols a
  EScanRst _ k a _   -> exprCols k ++ exprCols a

-- | Prefix every column/JSON leaf inside an 'Expr' with an outer JSON path.
prefixExprPath :: [T.Text] -> Expr inner a -> Expr outer a
prefixExprPath pfx e = case e of
  EColDouble n     -> EJsonDouble (pfx ++ [n])
  EColInt64 n      -> EJsonInt64  (pfx ++ [n])
  EColWord8 n      -> EColWord8   n
  EColWord32 n     -> EColWord32  n
  EColText n       -> EJsonText   (pfx ++ [n])
  EColBool n       -> EJsonBool   (pfx ++ [n])
  EColOptDouble n  -> EColOptDouble (T.intercalate "." (pfx ++ [n]))
  EColOptInt64 n   -> EColOptInt64  (T.intercalate "." (pfx ++ [n]))
  EColOptText n    -> EColOptText   (T.intercalate "." (pfx ++ [n]))
  EJsonObj ps      -> EJsonObj    (pfx ++ ps)
  EJsonDouble ps   -> EJsonDouble (pfx ++ ps)
  EJsonInt64 ps    -> EJsonInt64  (pfx ++ ps)
  EJsonText ps     -> EJsonText   (pfx ++ ps)
  EJsonBool ps     -> EJsonBool   (pfx ++ ps)
  ELitDouble c     -> ELitDouble c
  ELitInt64 c      -> ELitInt64 c
  ELitWord8 c      -> ELitWord8 c
  ELitWord32 c     -> ELitWord32 c
  ELitText c       -> ELitText c
  EAsDouble a      -> EAsDouble (prefixExprPath pfx a)
  EAddD a b        -> EAddD (prefixExprPath pfx a) (prefixExprPath pfx b)
  ESubD a b        -> ESubD (prefixExprPath pfx a) (prefixExprPath pfx b)
  EMulD a b        -> EMulD (prefixExprPath pfx a) (prefixExprPath pfx b)
  EDivD a b        -> EDivD (prefixExprPath pfx a) (prefixExprPath pfx b)
  ENegD a          -> ENegD (prefixExprPath pfx a)
  EAbsD a          -> EAbsD (prefixExprPath pfx a)
  EMapD f a        -> EMapD f (prefixExprPath pfx a)
  EAddI a b        -> EAddI (prefixExprPath pfx a) (prefixExprPath pfx b)
  ESubI a b        -> ESubI (prefixExprPath pfx a) (prefixExprPath pfx b)
  EMulI a b        -> EMulI (prefixExprPath pfx a) (prefixExprPath pfx b)
  ENegI a          -> ENegI (prefixExprPath pfx a)
  EAbsI a          -> EAbsI (prefixExprPath pfx a)
  EIndicator m     -> EIndicator (prefixExprPath pfx m)
  EIfMaskD m a b   -> EIfMaskD (prefixExprPath pfx m) (prefixExprPath pfx a) (prefixExprPath pfx b)
  EIfMaskI m a b   -> EIfMaskI (prefixExprPath pfx m) (prefixExprPath pfx a) (prefixExprPath pfx b)
  ECoalesceD d a   -> ECoalesceD d (prefixExprPath pfx a)
  ECoalesceI d a   -> ECoalesceI d (prefixExprPath pfx a)
  ECoalesceT d a   -> ECoalesceT d (prefixExprPath pfx a)
  EMapT f a        -> EMapT f (prefixExprPath pfx a)
  MAll             -> MAll
  MNone            -> MNone
  MAnd a b         -> MAnd (prefixExprPath pfx a) (prefixExprPath pfx b)
  MOr a b          -> MOr  (prefixExprPath pfx a) (prefixExprPath pfx b)
  MXor a b         -> MXor (prefixExprPath pfx a) (prefixExprPath pfx b)
  MAndNot a b      -> MAndNot (prefixExprPath pfx a) (prefixExprPath pfx b)
  MNot a           -> MNot (prefixExprPath pfx a)
  MEqText a t      -> MEqText (prefixExprPath pfx a) t
  MInText a ts     -> MInText (prefixExprPath pfx a) ts
  MPrefixText a t  -> MPrefixText (prefixExprPath pfx a) t
  MInKeySet a ks   -> MInKeySet (prefixExprPath pfx a) ks
  MNonEmpty n      -> MNonEmpty (T.intercalate "." (pfx ++ [n]))
  MPredDouble a p       -> MPredDouble   (prefixExprPath pfx a) p
  MPredInt64 a p        -> MPredInt64    (prefixExprPath pfx a) p
  MPredText a p         -> MPredText     (prefixExprPath pfx a) p
  MCmpInt64Lit a op v   -> MCmpInt64Lit  (prefixExprPath pfx a) op v
  MCmpDoubleLit a op v  -> MCmpDoubleLit (prefixExprPath pfx a) op v
  MCmpWord8Lit a op v   -> MCmpWord8Lit  (prefixExprPath pfx a) op v
  MCmpWord32Lit a op v  -> MCmpWord32Lit (prefixExprPath pfx a) op v
  MCmpDD a p b     -> MCmpDD (prefixExprPath pfx a) p (prefixExprPath pfx b)
  MCmpII a p b     -> MCmpII (prefixExprPath pfx a) p (prefixExprPath pfx b)
  MCmpWW a p b     -> MCmpWW (prefixExprPath pfx a) p (prefixExprPath pfx b)
  MCmpW32 a p b    -> MCmpW32 (prefixExprPath pfx a) p (prefixExprPath pfx b)
  MCmpTT a p b     -> MCmpTT (prefixExprPath pfx a) p (prefixExprPath pfx b)
  EScan tag a sc   -> EScan tag (prefixExprPath pfx a) sc
  EScanSeg tag m a sc -> EScanSeg tag (prefixExprPath pfx m) (prefixExprPath pfx a) sc
  EScanRst tag k a sc -> EScanRst tag (prefixExprPath pfx k) (prefixExprPath pfx a) sc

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

instance IsString (Expr s T.Text) where
  fromString = ELitText . T.pack

instance Boolean (Expr s Bool) where
  bAnd    = MAnd
  bOr     = MOr
  bXor    = MXor
  bAndNot = MAndNot
  bNot    = MNot

--------------------------------------------------------------------------------
-- 2. Gradual Typing: ColExprType, IsLabel (#col), HasField (r.col), (.:)
--------------------------------------------------------------------------------

class ColExprType a where
  namedColExpr :: T.Text -> Expr s a
  jsonPathExpr :: [T.Text] -> Expr s a

instance ColExprType Double where
  namedColExpr = EColDouble
  jsonPathExpr = EJsonDouble

instance ColExprType Int64 where
  namedColExpr = EColInt64
  jsonPathExpr = EJsonInt64

instance ColExprType Word8 where
  namedColExpr = EColWord8
  jsonPathExpr [n] = EColWord8 n
  jsonPathExpr ns  = EColWord8 (T.intercalate "." ns)

instance ColExprType Word32 where
  namedColExpr = EColWord32
  jsonPathExpr [n] = EColWord32 n
  jsonPathExpr ns  = EColWord32 (T.intercalate "." ns)

instance ColExprType T.Text where
  namedColExpr = EColText
  jsonPathExpr = EJsonText

instance ColExprType Bool where
  namedColExpr = EColBool
  jsonPathExpr = EJsonBool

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

instance ColExprType (Json nested) where
  namedColExpr n = EJsonObj [n]
  jsonPathExpr   = EJsonObj

-- | Schema-checked point-free @OverloadedLabels@ on 'Expr':
-- works uniformly for @Double@, @Int64@, @Text@, @Bool@ (masks!), @Maybe a@,
-- and @Json nested@ — ONE single instance, zero ambiguity!
instance (KnownSymbol name, ResolveCol name s a, ColExprType a) => IsLabel name (Expr s a) where
  {-# INLINE fromLabel #-}
  fromLabel = namedColExpr (T.pack (symbolVal (Proxy @name)))

-- | Optional @OverloadedRecordDot@ access on @RowProxy s@ (@r.price@).
instance (KnownSymbol name, LookupCol name s ~ a, ColExprType a)
      => HasField name (RowProxy s) (Expr s a) where
  {-# INLINE getField #-}
  getField _ = namedColExpr (T.pack (symbolVal (Proxy @name)))

-- | Lensy left-to-right JSON path stepping: @#footnote .: #author@!
-- Works both statically (when @#footnote :: Expr s (Json FootnoteSchema)@) and
-- dynamically under @fromAny@!
class JsonStep s nested (field :: Symbol) a where
  stepJson :: Expr s (Json nested) -> Label field -> Expr s a

instance (KnownSymbol field, ResolveCol field nested a, ColExprType a)
      => JsonStep s nested field a where
  {-# INLINE stepJson #-}
  stepJson (EJsonObj pfx) lbl = jsonPathExpr (pfx ++ [labelText lbl])
  stepJson _              lbl = jsonPathExpr [labelText lbl]

infixl 9 .:
{-# INLINE (.:) #-}
(.:) :: JsonStep s nested field a => Expr s (Json nested) -> Label field -> Expr s a
(.:) = stepJson

-- | Dynamic column escape hatch: @dyn "untyped_col"@.
{-# INLINE dyn #-}
dyn :: ColExprType a => T.Text -> Expr s a
dyn = namedColExpr

infixl 9 .@
{-# INLINE (.@) #-}
(.@) :: ColExprType a => RowProxy s -> T.Text -> Expr s a
(.@) _ = namedColExpr

{-# INLINE jPath #-}
jPath :: ColExprType a => [T.Text] -> Expr s a
jPath = jsonPathExpr

-- Explicit typed column constructors & narrowing witnesses
colD :: T.Text -> Expr s Double;            colD = EColDouble
colI :: T.Text -> Expr s Int64;             colI = EColInt64
colW8 :: T.Text -> Expr s Word8;            colW8 = EColWord8
colW32 :: T.Text -> Expr s Word32;          colW32 = EColWord32
colT :: T.Text -> Expr s T.Text;            colT = EColText
colB :: T.Text -> Expr s Bool;              colB = EColBool
colOptD :: T.Text -> Expr s (Maybe Double); colOptD = EColOptDouble
colOptI :: T.Text -> Expr s (Maybe Int64);  colOptI = EColOptInt64
colOptT :: T.Text -> Expr s (Maybe T.Text); colOptT = EColOptText

text      :: Expr s T.Text -> Expr s T.Text;                 text      = id
int64     :: Expr s Int64  -> Expr s Int64;                  int64     = id
word8     :: Expr s Word8  -> Expr s Word8;                  word8     = id
word32    :: Expr s Word32 -> Expr s Word32;                 word32    = id
double    :: Expr s Double -> Expr s Double;                 double    = id
bool      :: Expr s Bool   -> Expr s Bool;                   bool      = id
optDouble :: Expr s (Maybe Double) -> Expr s (Maybe Double); optDouble = id
optInt64  :: Expr s (Maybe Int64)  -> Expr s (Maybe Int64);  optInt64  = id
optText   :: Expr s (Maybe T.Text) -> Expr s (Maybe T.Text); optText   = id

-- | Lift a runtime Haskell value into a constant 'Expr' (@lit thresh@, @lit sym@).
class LitExpr a where
  lit :: a -> Expr s a

instance LitExpr Double where lit = ELitDouble
instance LitExpr Int64  where lit = ELitInt64
instance LitExpr Word8  where lit = ELitWord8
instance LitExpr Word32 where lit = ELitWord32
instance LitExpr T.Text where lit = ELitText

-- | Concise Int64 -> Double cast (@#price * dbl #qty@).
{-# INLINE dbl #-}
dbl :: Expr s Int64 -> Expr s Double
dbl = EAsDouble

asDouble :: Expr s Int64 -> Expr s Double; asDouble = EAsDouble

-- | APL boolean-as-0.0/1.0 indicator expression (@ind (#iex ∧ #big) * #notional@).
{-# INLINE ind #-}
ind :: MaskExpr s -> Expr s Double
ind = EIndicator

indicator :: MaskExpr s -> Expr s Double; indicator = EIndicator

ifMask :: MaskExpr s -> Expr s Double -> Expr s Double -> Expr s Double
ifMask = EIfMaskD

coalesceDouble :: Double -> Expr s (Maybe Double) -> Expr s Double; coalesceDouble = ECoalesceD
coalesceInt64  :: Int64  -> Expr s (Maybe Int64)  -> Expr s Int64;  coalesceInt64  = ECoalesceI
coalesceText   :: T.Text -> Expr s (Maybe T.Text) -> Expr s T.Text; coalesceText   = ECoalesceT

litDouble :: Double -> Expr s Double; litDouble = ELitDouble
litInt64  :: Int64  -> Expr s Int64;  litInt64  = ELitInt64
litWord8  :: Word8  -> Expr s Word8;  litWord8  = ELitWord8
litWord32 :: Word32 -> Expr s Word32; litWord32 = ELitWord32
litText   :: T.Text -> Expr s T.Text; litText   = ELitText

--------------------------------------------------------------------------------
-- 3. Bitmask Predicates & Hash-Set Membership ('∈' / 'inSet')
--------------------------------------------------------------------------------

maskAllExpr :: MaskExpr s;  maskAllExpr  = MAll
maskNoneExpr :: MaskExpr s; maskNoneExpr = MNone

-- | Polymorphic comparisons supporting BOTH literals (@#price .> 180@,
-- @#exchange .== "IEX"@) AND column-vs-column (@#interior_ft .> #exterior_ft@)!
-- When the RHS is a literal, automatically compiles to the zero-allocation
-- raw-byte predicate fast path!
class CmpExpr a where
  cmpEq :: Expr s a -> Expr s a -> MaskExpr s
  cmpNe :: Expr s a -> Expr s a -> MaskExpr s
  cmpLt :: Expr s a -> Expr s a -> MaskExpr s
  cmpLe :: Expr s a -> Expr s a -> MaskExpr s
  cmpGt :: Expr s a -> Expr s a -> MaskExpr s
  cmpGe :: Expr s a -> Expr s a -> MaskExpr s

instance CmpExpr T.Text where
  cmpEq e (ELitText t) = MEqText e t
  cmpEq a b            = MCmpTT a (==) b
  cmpNe e (ELitText t) = MNot (MEqText e t)
  cmpNe a b            = MCmpTT a (/=) b
  cmpLt e (ELitText t) = MPredText e (< t)
  cmpLt a b            = MCmpTT a (<) b
  cmpLe e (ELitText t) = MPredText e (<= t)
  cmpLe a b            = MCmpTT a (<=) b
  cmpGt e (ELitText t) = MPredText e (> t)
  cmpGt a b            = MCmpTT a (>) b
  cmpGe e (ELitText t) = MPredText e (>= t)
  cmpGe a b            = MCmpTT a (>=) b

instance CmpExpr Int64 where
  cmpEq e (ELitInt64 !v) = MCmpInt64Lit e CmpEq v
  cmpEq a b              = MCmpII a CmpEq b
  cmpNe e (ELitInt64 !v) = MCmpInt64Lit e CmpNe v
  cmpNe a b              = MCmpII a CmpNe b
  cmpLt e (ELitInt64 !v) = MCmpInt64Lit e CmpLt v
  cmpLt a b              = MCmpII a CmpLt b
  cmpLe e (ELitInt64 !v) = MCmpInt64Lit e CmpLe v
  cmpLe a b              = MCmpII a CmpLe b
  cmpGt e (ELitInt64 !v) = MCmpInt64Lit e CmpGt v
  cmpGt a b              = MCmpII a CmpGt b
  cmpGe e (ELitInt64 !v) = MCmpInt64Lit e CmpGe v
  cmpGe a b              = MCmpII a CmpGe b

instance CmpExpr Word8 where
  cmpEq e (ELitWord8 !v) = MCmpWord8Lit e CmpEq v
  cmpEq a b              = MCmpWW a CmpEq b
  cmpNe e (ELitWord8 !v) = MCmpWord8Lit e CmpNe v
  cmpNe a b              = MCmpWW a CmpNe b
  cmpLt e (ELitWord8 !v) = MCmpWord8Lit e CmpLt v
  cmpLt a b              = MCmpWW a CmpLt b
  cmpLe e (ELitWord8 !v) = MCmpWord8Lit e CmpLe v
  cmpLe a b              = MCmpWW a CmpLe b
  cmpGt e (ELitWord8 !v) = MCmpWord8Lit e CmpGt v
  cmpGt a b              = MCmpWW a CmpGt b
  cmpGe e (ELitWord8 !v) = MCmpWord8Lit e CmpGe v
  cmpGe a b              = MCmpWW a CmpGe b

instance CmpExpr Word32 where
  cmpEq e (ELitWord32 !v) = MCmpWord32Lit e CmpEq v
  cmpEq a b               = MCmpW32 a CmpEq b
  cmpNe e (ELitWord32 !v) = MCmpWord32Lit e CmpNe v
  cmpNe a b               = MCmpW32 a CmpNe b
  cmpLt e (ELitWord32 !v) = MCmpWord32Lit e CmpLt v
  cmpLt a b               = MCmpW32 a CmpLt b
  cmpLe e (ELitWord32 !v) = MCmpWord32Lit e CmpLe v
  cmpLe a b               = MCmpW32 a CmpLe b
  cmpGt e (ELitWord32 !v) = MCmpWord32Lit e CmpGt v
  cmpGt a b               = MCmpW32 a CmpGt b
  cmpGe e (ELitWord32 !v) = MCmpWord32Lit e CmpGe v
  cmpGe a b               = MCmpW32 a CmpGe b

instance CmpExpr Double where
  cmpEq e (ELitDouble !v) = MCmpDoubleLit e CmpEq v
  cmpEq a b               = MCmpDD a CmpEq b
  cmpNe e (ELitDouble !v) = MCmpDoubleLit e CmpNe v
  cmpNe a b               = MCmpDD a CmpNe b
  cmpLt e (ELitDouble !v) = MCmpDoubleLit e CmpLt v
  cmpLt a b               = MCmpDD a CmpLt b
  cmpLe e (ELitDouble !v) = MCmpDoubleLit e CmpLe v
  cmpLe a b               = MCmpDD a CmpLe b
  cmpGt e (ELitDouble !v) = MCmpDoubleLit e CmpGt v
  cmpGt a b               = MCmpDD a CmpGt b
  cmpGe e (ELitDouble !v) = MCmpDoubleLit e CmpGe v
  cmpGe a b               = MCmpDD a CmpGe b

infix 4 .==, ./=, .<, .<=, .>, .>=, ∈

(.==) :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (.==) = cmpEq
(./=) :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (./=) = cmpNe
(.<)  :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (.<)  = cmpLt
(.<=) :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (.<=) = cmpLe
(.>)  :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (.>)  = cmpGt
(.>=) :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (.>=) = cmpGe

between :: CmpExpr a => Expr s a -> (Expr s a, Expr s a) -> MaskExpr s
between e (lo, hi) = (e .>= lo) `MAnd` (e .<= hi)

oneOf :: Expr s T.Text -> [T.Text] -> MaskExpr s
oneOf = MInText

startsWith :: Expr s T.Text -> T.Text -> MaskExpr s
startsWith = MPrefixText

-- | First-class O(1) hash-set bitmask membership (@#symbol ∈ sp500@).
{-# INLINE (∈) #-}
(∈) :: Expr s T.Text -> KeySet -> MaskExpr s
(∈) = MInKeySet

-- | ASCII alias for '∈': @#symbol \`inSet\` sp500@.
{-# INLINE inSet #-}
inSet :: Expr s T.Text -> KeySet -> MaskExpr s
inSet = MInKeySet

-- | Anti-set bitmask membership: @#symbol \`notInSet\` blocklist@.
{-# INLINE notInSet #-}
notInSet :: Expr s T.Text -> KeySet -> MaskExpr s
notInSet e ks = MNot (MInKeySet e ks)

-- | Schema-checked non-null / non-empty check: @has #note@!
{-# INLINE has #-}
has :: KnownSymbol name => Label name -> MaskExpr s
has lbl = MNonEmpty (labelText lbl)

-- | Dynamic non-null / non-empty check by column name.
{-# INLINE present #-}
present :: T.Text -> MaskExpr s
present = MNonEmpty

isPresent :: Expr s (Maybe a) -> MaskExpr s
isPresent (EColOptDouble n) = MNonEmpty n
isPresent (EColOptInt64 n)  = MNonEmpty n
isPresent (EColOptText n)   = MNonEmpty n
isPresent _                 = MAll

isMissing :: Expr s (Maybe a) -> MaskExpr s
isMissing = MNot . isPresent

-- | Identity helper (since @MaskExpr s ~ Expr s Bool@, boolean columns like
-- @#footnote .: #unreliable@ can be used directly as masks!).
{-# INLINE isTrue #-}
isTrue :: Expr s Bool -> MaskExpr s
isTrue = id

maskWhereDouble :: (Double -> Bool) -> Expr s Double -> MaskExpr s
maskWhereDouble p e = MPredDouble e p

maskWhereInt64 :: (Int64 -> Bool) -> Expr s Int64 -> MaskExpr s
maskWhereInt64 p e = MPredInt64 e p

maskWhereText :: (T.Text -> Bool) -> Expr s T.Text -> MaskExpr s
maskWhereText p e = MPredText e p

--------------------------------------------------------------------------------
-- 4. Column-to-Mealy Streaming Scans ('⨟', '|>>', 'segmented', 'resetOn')
--------------------------------------------------------------------------------

-- | APL segmented scan specification: reset the inner 'StatefulScan' whenever
-- the boundary 'MaskExpr' is True (@#steps ⨟ segmented #newHall runSum@).
data SegmentedScan (s :: [Type]) a b = SegmentedScan !(MaskExpr s) !(StatefulScan a b)

-- | Convenience wrapper: reset a 'StatefulScan' whenever a text key column changes
-- (@#steps ⨟ resetOn #hallway runSum@).
data ResetOnScan (s :: [Type]) a b = ResetOnScan !(Expr s T.Text) !(StatefulScan a b)

{-# INLINE segmented #-}
segmented :: MaskExpr s -> StatefulScan a b -> SegmentedScan s a b
segmented = SegmentedScan

{-# INLINE resetOn #-}
resetOn :: Expr s T.Text -> StatefulScan a b -> ResetOnScan s a b
resetOn = ResetOnScan

-- | Right-hand side operator of the column-to-Mealy scan pipe ('⨟'):
--
-- * @#group ⨟ changed@
-- * @#val   ⨟ diff ⨟ rollingMean 3@ (fuses into a single Mealy pass)
-- * @#steps ⨟ segmented #newGroup runSum@
-- * @#steps ⨟ resetOn #group runSum@
class ScanOp (s :: [Type]) a b op | op -> a b where
  applyScanOp :: ScanInputTag a -> Expr s a -> op -> Expr s b

instance (a ~ a', b ~ b') => ScanOp s a b (StatefulScan a' b') where
  {-# INLINE applyScanOp #-}
  applyScanOp tag e sc = case e of
    EScan    t0 src s1 -> EScan    t0 src (sc Cat.. s1)
    EScanSeg t0 m src s1 -> EScanSeg t0 m src (sc Cat.. s1)
    EScanRst t0 k src s1 -> EScanRst t0 k src (sc Cat.. s1)
    _                    -> EScan    tag e sc

instance (s ~ s', a ~ a', b ~ b') => ScanOp s a b (SegmentedScan s' a' b') where
  {-# INLINE applyScanOp #-}
  applyScanOp tag e (SegmentedScan me sc) = EScanSeg tag me e (segmentedScan sc)

instance (s ~ s', a ~ a', b ~ b') => ScanOp s a b (ResetOnScan s' a' b') where
  {-# INLINE applyScanOp #-}
  applyScanOp tag e (ResetOnScan kExpr sc) = EScanRst tag kExpr e (segmentedScan sc)

-- | Left-to-right column-to-Mealy scan pipe (Unicode).
-- LHS is concrete @Expr s a@, so GHC immediately resolves @#col@ from the schema
-- and infers polymorphic scans like @diff@ and @runSum@ without type annotations
infixl 3 ⨟
{-# INLINE (⨟) #-}
(⨟) :: (ScanInputVal a, ScanOp s a b op) => Expr s a -> op -> Expr s b
(⨟) = applyScanOp scanInputTag

-- | ASCII alias for '⨟'.
infixl 3 |>>
{-# INLINE (|>>) #-}
(|>>) :: (ScanInputVal a, ScanOp s a b op) => Expr s a -> op -> Expr s b
(|>>) = (⨟)

--------------------------------------------------------------------------------
-- 5. Vectorized Batch Evaluators
--------------------------------------------------------------------------------

evalMask :: MaskExpr s -> BatchFrame -> Either QueryError Mask
evalMask expr bf = case expr of
  EColBool name ->
    evalBoolMask name bf
  EJsonBool path ->
    readJsonPathBool path bf
  MAll ->
    Right (bfActive bf)
  MNone ->
    Right (maskFalse (bfLen bf))
  MAnd a b -> do
    ma <- evalMask a bf
    if maskTestEmpty ma
      then Right ma
      else evalMask b (bf { bfActive = ma })
  MOr a b -> do
    ma <- evalMask a bf
    let !remMask = maskAndNot (bfActive bf) ma
    if maskTestEmpty remMask
      then Right ma
      else do
        mb <- evalMask b (bf { bfActive = remMask })
        Right (maskOr ma mb)
  MXor a b -> do
    ma <- evalMask a bf
    mb <- evalMask b bf
    Right (maskAnd (bfActive bf) (maskXor ma mb))
  MAndNot a b -> do
    ma <- evalMask a bf
    if maskTestEmpty ma
      then Right ma
      else do
        mb <- evalMask b (bf { bfActive = ma })
        Right (maskAndNot ma mb)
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
  MInKeySet (EColText name) ks ->
    probeKeySetMask ks name bf
  MInKeySet e ks -> do
    tv <- evalText e bf
    let !set = unKeySet ks
    Right (evalTextMaskActive (\t -> HS.member (SBS.toShort (TE.encodeUtf8 t)) set) (bfActive bf) tv)
  MNonEmpty name ->
    evalNonEmptyMask name bf
  MCmpInt64Lit (EColInt64 name) op v ->
    evalInt64CmpMask name op v bf
  MCmpInt64Lit e op v -> do
    vec <- evalInt64 e bf
    Right (evalInt64VecCmp op v (bfActive bf) vec)
  MCmpDoubleLit (EColDouble name) op v ->
    evalDoubleCmpMask name op v bf
  MCmpDoubleLit e op v -> do
    vec <- evalDouble e bf
    Right (evalDoubleVecCmp op v (bfActive bf) vec)
  MCmpWord8Lit (EColWord8 name) op v ->
    evalWord8CmpMask name op v bf
  MCmpWord8Lit e op v -> do
    vec <- evalWord8 e bf
    Right (evalWord8VecCmp op v (bfActive bf) vec)
  MCmpWord32Lit (EColWord32 name) op v ->
    evalWord32CmpMask name op v bf
  MCmpWord32Lit e op v -> do
    vec <- evalWord32 e bf
    Right (evalWord32VecCmp op v (bfActive bf) vec)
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
  MCmpDD e1 op e2 -> do
    v1 <- evalDouble e1 bf
    v2 <- evalDouble e2 bf
    Right (evalDoubleBinCmp op (bfActive bf) v1 v2)
  MCmpII e1 op e2 -> do
    v1 <- evalInt64 e1 bf
    v2 <- evalInt64 e2 bf
    Right (evalInt64BinCmp op (bfActive bf) v1 v2)
  MCmpWW e1 op e2 -> do
    v1 <- evalWord8 e1 bf
    v2 <- evalWord8 e2 bf
    Right (evalWord8BinCmp op (bfActive bf) v1 v2)
  MCmpW32 e1 op e2 -> do
    v1 <- evalWord32 e1 bf
    v2 <- evalWord32 e2 bf
    Right (evalWord32BinCmp op (bfActive bf) v1 v2)
  MCmpTT e1 p e2 -> do
    v1 <- evalText e1 bf
    v2 <- evalText e2 bf
    Right (evalBinBoxedMaskActive p (bfActive bf) v1 v2)
  EScan tag src (StatefulScan _ s0 step _) ->
    snd <$> runSingleBatchBoolScan tag src s0 step bf
  EScanSeg tag me src (StatefulScan _ s0 step _) -> do
    bMask <- evalMask me bf
    snd <$> runSingleBatchSegBoolScan tag bMask src s0 step bf
  EScanRst tag kExpr src (StatefulScan _ s0 step _) -> do
    kv <- evalText kExpr bf
    case changed @T.Text of
      StatefulScan _ c0 stepC _ ->
        let (_, bMask) = runBoolOnBoxed (bfActive bf) kv c0 stepC
        in snd <$> runSingleBatchSegBoolScan tag bMask src s0 step bf

maskTestEmpty :: Mask -> Bool
maskTestEmpty (Mask _ ws) = VP.all (== 0) ws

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

{-# INLINE evalBinBoxedMaskActive #-}
evalBinBoxedMaskActive :: (a -> a -> Bool) -> Mask -> V.Vector a -> V.Vector a -> Mask
evalBinBoxedMaskActive p (Mask n activeWs) v1 v2 =
  Mask n $ VP.generate (VP.length activeWs) $ \wIdx ->
    let !base = wIdx `shiftL` 6
        !w0   = VP.unsafeIndex activeWs wIdx
        go !w !acc
          | w == 0    = acc
          | otherwise =
              let !bit = countTrailingZeros w
                  !idx = base + bit
                  !acc' = if p (V.unsafeIndex v1 idx) (V.unsafeIndex v2 idx)
                            then acc .|. (1 `shiftL` bit)
                            else acc
              in go (w .&. (w - 1)) acc'
    in go w0 0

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
  EScan tag src (StatefulScan _ s0 step bk) ->
    snd <$> runSingleBatchDoubleScan tag src s0 step bk bf
  EScanSeg tag me src (StatefulScan _ s0 step _) -> do
    bMask <- evalMask me bf
    snd <$> runSingleBatchSegPrimScan tag bMask src s0 step bf 0.0
  EScanRst tag kExpr src (StatefulScan _ s0 step _) -> do
    kv <- evalText kExpr bf
    case changed @T.Text of
      StatefulScan _ c0 stepC _ ->
        let (_, bMask) = runBoolOnBoxed (bfActive bf) kv c0 stepC
        in snd <$> runSingleBatchSegPrimScan tag bMask src s0 step bf 0.0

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
  EScan tag src (StatefulScan _ s0 step _) ->
    snd <$> runSingleBatchPrimScan tag src s0 step bf 0
  EScanSeg tag me src (StatefulScan _ s0 step _) -> do
    bMask <- evalMask me bf
    snd <$> runSingleBatchSegPrimScan tag bMask src s0 step bf 0
  EScanRst tag kExpr src (StatefulScan _ s0 step _) -> do
    kv <- evalText kExpr bf
    case changed @T.Text of
      StatefulScan _ c0 stepC _ ->
        let (_, bMask) = runBoolOnBoxed (bfActive bf) kv c0 stepC
        in snd <$> runSingleBatchSegPrimScan tag bMask src s0 step bf 0

evalWord8 :: Expr s Word8 -> BatchFrame -> Either QueryError (VP.Vector Word8)
evalWord8 expr bf = case expr of
  EColWord8 name -> readColWord8 name bf
  ELitWord8 w    -> Right (VP.replicate (bfLen bf) w)
  _              -> Left (TypeMismatch "word8" "Unsupported Word8 expression")

evalWord32 :: Expr s Word32 -> BatchFrame -> Either QueryError (VP.Vector Word32)
evalWord32 expr bf = case expr of
  EColWord32 name -> readColWord32 name bf
  ELitWord32 w    -> Right (VP.replicate (bfLen bf) w)
  _               -> Left (TypeMismatch "word32" "Unsupported Word32 expression")

evalText :: Expr s T.Text -> BatchFrame -> Either QueryError (V.Vector T.Text)
evalText expr bf = case expr of
  EColText name    -> readColText name bf
  EJsonText path   -> readJsonPathText path bf
  ELitText c       -> Right (V.replicate (bfLen bf) c)
  EMapT f a        -> V.map f <$> evalText a bf
  ECoalesceT def e -> V.map (maybe def id) <$> evalOptText e bf
  EScan{}          -> Left (CustomQueryError "Text-producing scans are not supported in evalText")
  EScanSeg{}       -> Left (CustomQueryError "Text-producing scans are not supported in evalText")
  EScanRst{}       -> Left (CustomQueryError "Text-producing scans are not supported in evalText")

evalOptDouble :: Expr s (Maybe Double) -> BatchFrame -> Either QueryError (VP.Vector Double, Mask)
evalOptDouble (EColOptDouble name) bf = readColOptDouble name bf
evalOptDouble _ _ = Left (CustomQueryError "Unsupported Maybe Double expression")

evalOptInt64 :: Expr s (Maybe Int64) -> BatchFrame -> Either QueryError (VP.Vector Int64, Mask)
evalOptInt64 (EColOptInt64 name) bf = readColOptInt64 name bf
evalOptInt64 _ _ = Left (CustomQueryError "Unsupported Maybe Int64 expression")

evalOptText :: Expr s (Maybe T.Text) -> BatchFrame -> Either QueryError (V.Vector (Maybe T.Text))
evalOptText (EColOptText name) bf = readColOptText name bf
evalOptText _ _ = Left (CustomQueryError "Unsupported Maybe Text expression")

-- Single-batch fallback helpers for inline scan expressions

runSingleBatchDoubleScan
  :: ScanInputTag a -> Expr s a -> st -> (st -> a -> (st, Double))
  -> DoubleBatchKernel st a Double -> BatchFrame
  -> Either QueryError (st, VP.Vector Double)
runSingleBatchDoubleScan tag src st step bk bf = case (tag, bk) of
  (SITDouble, DoubleBatchKernel k) -> do
    v <- evalDouble src bf
    Right (k st (bfActive bf) v)
  _ -> runSingleBatchPrimScan tag src st step bf 0.0

runSingleBatchPrimScan
  :: VP.Prim b
  => ScanInputTag a -> Expr s a -> st -> (st -> a -> (st, b)) -> BatchFrame -> b
  -> Either QueryError (st, VP.Vector b)
runSingleBatchPrimScan tag src st step bf defVal = case tag of
  SITDouble -> do v <- evalDouble src bf; Right (runPrimOnPrim (bfActive bf) v st step defVal)
  SITInt64  -> do v <- evalInt64  src bf; Right (runPrimOnPrim (bfActive bf) v st step defVal)
  SITText   -> do v <- evalText   src bf; Right (runPrimOnBoxed (bfActive bf) v st step defVal)

runSingleBatchSegPrimScan
  :: VP.Prim b
  => ScanInputTag a -> Mask -> Expr s a -> st -> (st -> (Bool, a) -> (st, b)) -> BatchFrame -> b
  -> Either QueryError (st, VP.Vector b)
runSingleBatchSegPrimScan tag bMask src st step bf defVal = case tag of
  SITDouble -> do v <- evalDouble src bf; Right (runSegPrimOnPrim (bfActive bf) bMask v st step defVal)
  SITInt64  -> do v <- evalInt64  src bf; Right (runSegPrimOnPrim (bfActive bf) bMask v st step defVal)
  SITText   -> do v <- evalText   src bf; Right (runSegPrimOnBoxed (bfActive bf) bMask v st step defVal)

runSingleBatchBoolScan
  :: ScanInputTag a -> Expr s a -> st -> (st -> a -> (st, Bool)) -> BatchFrame
  -> Either QueryError (st, Mask)
runSingleBatchBoolScan tag src st step bf = case tag of
  SITDouble -> do v <- evalDouble src bf; Right (runBoolOnPrim (bfActive bf) v st step)
  SITInt64  -> do v <- evalInt64  src bf; Right (runBoolOnPrim (bfActive bf) v st step)
  SITText   -> do v <- evalText   src bf; Right (runBoolOnBoxed (bfActive bf) v st step)

runSingleBatchSegBoolScan
  :: ScanInputTag a -> Mask -> Expr s a -> st -> (st -> (Bool, a) -> (st, Bool)) -> BatchFrame
  -> Either QueryError (st, Mask)
runSingleBatchSegBoolScan tag bMask src st step bf = case tag of
  SITDouble -> do v <- evalDouble src bf; Right (runSegBoolOnPrim (bfActive bf) bMask v st step)
  SITInt64  -> do v <- evalInt64  src bf; Right (runSegBoolOnPrim (bfActive bf) bMask v st step)
  SITText   -> do v <- evalText   src bf; Right (runSegBoolOnBoxed (bfActive bf) bMask v st step)

runPrimOnPrim :: (VP.Prim a, VP.Prim b) => Mask -> VP.Vector a -> st -> (st -> a -> (st, b)) -> b -> (st, VP.Vector b)
runPrimOnPrim (Mask n ws) v st0 step defVal = runST $ do
  mv <- VPM.replicate n defVal
  let !nw = VP.length ws
      goW !wIdx !st
        | wIdx >= nw = (st,) <$> VP.unsafeFreeze mv
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s
                  | w == 0    = goW (wIdx + 1) s
                  | otherwise = do
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !y) = step s (VP.unsafeIndex v idx)
                      VPM.unsafeWrite mv idx y
                      goB (w .&. (w - 1)) s'
            in goB w0 st
  goW 0 st0

runPrimOnBoxed :: VP.Prim b => Mask -> V.Vector a -> st -> (st -> a -> (st, b)) -> b -> (st, VP.Vector b)
runPrimOnBoxed (Mask n ws) v st0 step defVal = runST $ do
  mv <- VPM.replicate n defVal
  let !nw = VP.length ws
      goW !wIdx !st
        | wIdx >= nw = (st,) <$> VP.unsafeFreeze mv
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s
                  | w == 0    = goW (wIdx + 1) s
                  | otherwise = do
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !y) = step s (V.unsafeIndex v idx)
                      VPM.unsafeWrite mv idx y
                      goB (w .&. (w - 1)) s'
            in goB w0 st
  goW 0 st0

runSegPrimOnPrim :: (VP.Prim a, VP.Prim b) => Mask -> Mask -> VP.Vector a -> st -> (st -> (Bool, a) -> (st, b)) -> b -> (st, VP.Vector b)
runSegPrimOnPrim (Mask n ws) bMask v st0 step defVal = runST $ do
  mv <- VPM.replicate n defVal
  let !nw = VP.length ws
      goW !wIdx !st
        | wIdx >= nw = (st,) <$> VP.unsafeFreeze mv
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s
                  | w == 0    = goW (wIdx + 1) s
                  | otherwise = do
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !y) = step s (maskTest bMask idx, VP.unsafeIndex v idx)
                      VPM.unsafeWrite mv idx y
                      goB (w .&. (w - 1)) s'
            in goB w0 st
  goW 0 st0

runSegPrimOnBoxed :: VP.Prim b => Mask -> Mask -> V.Vector a -> st -> (st -> (Bool, a) -> (st, b)) -> b -> (st, VP.Vector b)
runSegPrimOnBoxed (Mask n ws) bMask v st0 step defVal = runST $ do
  mv <- VPM.replicate n defVal
  let !nw = VP.length ws
      goW !wIdx !st
        | wIdx >= nw = (st,) <$> VP.unsafeFreeze mv
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s
                  | w == 0    = goW (wIdx + 1) s
                  | otherwise = do
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !y) = step s (maskTest bMask idx, V.unsafeIndex v idx)
                      VPM.unsafeWrite mv idx y
                      goB (w .&. (w - 1)) s'
            in goB w0 st
  goW 0 st0

runBoolOnPrim :: VP.Prim a => Mask -> VP.Vector a -> st -> (st -> a -> (st, Bool)) -> (st, Mask)
runBoolOnPrim (Mask n ws) v st0 step = runST $ do
  let !nw = VP.length ws
  mw <- VPM.replicate nw (0 :: Word64)
  let goW !wIdx !st
        | wIdx >= nw = (st,) . Mask n <$> VP.unsafeFreeze mw
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s !acc
                  | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1) s
                  | otherwise =
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !b) = step s (VP.unsafeIndex v idx)
                          !acc' = if b then acc .|. (1 `shiftL` bit) else acc
                      in goB (w .&. (w - 1)) s' acc'
            in goB w0 st 0
  goW 0 st0

runBoolOnBoxed :: Mask -> V.Vector a -> st -> (st -> a -> (st, Bool)) -> (st, Mask)
runBoolOnBoxed (Mask n ws) v st0 step = runST $ do
  let !nw = VP.length ws
  mw <- VPM.replicate nw (0 :: Word64)
  let goW !wIdx !st
        | wIdx >= nw = (st,) . Mask n <$> VP.unsafeFreeze mw
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s !acc
                  | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1) s
                  | otherwise =
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !b) = step s (V.unsafeIndex v idx)
                          !acc' = if b then acc .|. (1 `shiftL` bit) else acc
                      in goB (w .&. (w - 1)) s' acc'
            in goB w0 st 0
  goW 0 st0

runSegBoolOnPrim :: VP.Prim a => Mask -> Mask -> VP.Vector a -> st -> (st -> (Bool, a) -> (st, Bool)) -> (st, Mask)
runSegBoolOnPrim (Mask n ws) bMask v st0 step = runST $ do
  let !nw = VP.length ws
  mw <- VPM.replicate nw (0 :: Word64)
  let goW !wIdx !st
        | wIdx >= nw = (st,) . Mask n <$> VP.unsafeFreeze mw
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s !acc
                  | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1) s
                  | otherwise =
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !b) = step s (maskTest bMask idx, VP.unsafeIndex v idx)
                          !acc' = if b then acc .|. (1 `shiftL` bit) else acc
                      in goB (w .&. (w - 1)) s' acc'
            in goB w0 st 0
  goW 0 st0

runSegBoolOnBoxed :: Mask -> Mask -> V.Vector a -> st -> (st -> (Bool, a) -> (st, Bool)) -> (st, Mask)
runSegBoolOnBoxed (Mask n ws) bMask v st0 step = runST $ do
  let !nw = VP.length ws
  mw <- VPM.replicate nw (0 :: Word64)
  let goW !wIdx !st
        | wIdx >= nw = (st,) . Mask n <$> VP.unsafeFreeze mw
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s !acc
                  | w == 0 = VPM.unsafeWrite mw wIdx acc >> goW (wIdx + 1) s
                  | otherwise =
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !b) = step s (maskTest bMask idx, V.unsafeIndex v idx)
                          !acc' = if b then acc .|. (1 `shiftL` bit) else acc
                      in goB (w .&. (w - 1)) s' acc'
            in goB w0 st 0
  goW 0 st0
