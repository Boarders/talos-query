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

-- | Gradually typed vectorized column, bitmask ('MaskExpr'), nested JSON path,
-- and Mealy-scan ('⨟' \/ '|>>') expressions ('Expr') and their batch evaluators.
--
-- Under @from \@Schema@, @OverloadedLabels@ (@#col@) resolve column types at
-- compile time; under 'Talos.Query.Schema.AnySchema', labels resolve dynamically.
-- @Word8@ and @Word32@ expressions evaluate over 'Talos.Query.Batch.MemBatchSource'
-- and derived columns (reading them directly from CSV or NDJSON returns
-- 'Talos.Query.Error.TypeMismatch').
module Talos.Query.Expr
  ( -- * Unified column, bitmask & scan expression GADT
    Expr(..)
  , MaskExpr
  , directColName
  , jsonExprPath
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
  , ifMaskInt64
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
  , runSingleBatchBoxedScan
  , runSingleBatchSegBoxedScan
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
import qualified Data.Vector.Mutable as VM
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word8, Word32, Word64)
import GHC.OverloadedLabels (IsLabel(..))
import GHC.Records (HasField(..))
import GHC.TypeLits (KnownSymbol, Symbol, symbolVal)
import Talos.Query.Batch
  ( BatchFrame(..), CmpOp(..), evalBoolMask, evalDoubleBinCmp, evalDoubleCmpMask
  , evalDoubleMask, evalDoubleVecCmp, evalEqJsonPathMask, evalEqTextMask
  , evalInJsonPathMask, evalInTextMask, evalInt64BinCmp, evalInt64CmpMask
  , evalInt64Mask, evalInt64VecCmp, evalNonEmptyJsonPath, evalNonEmptyMask
  , evalPrefixJsonPathMask, evalPrefixTextMask, evalWord8BinCmp
  , evalWord8CmpMask, evalWord8VecCmp, evalWord32BinCmp, evalWord32CmpMask
  , evalWord32VecCmp, readColDouble, readColInt64, readColOptDouble
  , readColOptInt64, readColOptText, readColText, readColWord8, readColWord32
  , readJsonPathBool, readJsonPathDouble, readJsonPathInt64
  , readJsonPathOptDouble, readJsonPathOptInt64, readJsonPathOptText
  , readJsonPathText, setActiveMask
  )
import Talos.Query.Error (QueryError(..))
import Talos.Query.Join (KeySet(..), probeKeySetMask)
import Talos.Query.Mask
  ( Boolean(..), Mask(..), maskAnd, maskAndNot, maskFalse, maskIndicatorDouble
  , maskOr, maskSelectPrim, maskTest, maskXor
  )
import Talos.Query.Scan (DoubleBatchKernel(..), StatefulScan(..), segmentedScan)
import Talos.Query.Schema
  ( HasCol, Json, Label(..), LookupCol, ResolveCol, RowProxy(..)
  , labelText
  )

-- $setup
-- >>> :set -XDataKinds -XOverloadedLabels -XOverloadedStrings -XTypeApplications -XTypeOperators
-- >>> import qualified Data.ByteString as BS
-- >>> import Data.Int (Int64)
-- >>> import Data.Text (Text)
-- >>> import qualified Data.Vector.Primitive as VP
-- >>> import Talos.Query.Batch (ColData(..), memBatch)
-- >>> import Talos.Query.Exec.Csv (runCsv)
-- >>> import Talos.Query.Exec.Ndjson (runNdjson)
-- >>> import Talos.Query.Expr
-- >>> import Talos.Query.Join (keySetFromList)
-- >>> import Talos.Query.Mask (Boolean(..), maskToList)
-- >>> import Talos.Query.Pipeline ((≫), (≔), countWhere, from, fromAny, sumOf, vectorDouble, vectorInt64)
-- >>> import Talos.Query.Scan (diff, rollingMean, runSum)
-- >>> import Talos.Query.Schema (type (:::), AnySchema, Json)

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

-- | Witness class for column types accepted as inputs to Mealy scans ('⨟').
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

  -- Nested JSON object focus (carries path and nested schema for (.:) stepping)
  EJsonObj      :: ![T.Text] -> Expr s (Json nested)

  -- Nested JSON leaf paths (NDJSON and JSON-embedded-in-CSV)
  EJsonDouble    :: ![T.Text] -> Expr s Double
  EJsonInt64     :: ![T.Text] -> Expr s Int64
  EJsonText      :: ![T.Text] -> Expr s T.Text
  EJsonBool      :: ![T.Text] -> Expr s Bool
  EJsonOptDouble :: ![T.Text] -> Expr s (Maybe Double)
  EJsonOptInt64  :: ![T.Text] -> Expr s (Maybe Int64)
  EJsonOptText   :: ![T.Text] -> Expr s (Maybe T.Text)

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
  EMapI         :: (Int64 -> Int64) -> Expr s Int64 -> Expr s Int64

  EAddW8        :: Expr s Word8 -> Expr s Word8 -> Expr s Word8
  ESubW8        :: Expr s Word8 -> Expr s Word8 -> Expr s Word8
  EMulW8        :: Expr s Word8 -> Expr s Word8 -> Expr s Word8
  ENegW8        :: Expr s Word8 -> Expr s Word8
  EAbsW8        :: Expr s Word8 -> Expr s Word8
  EMapW8        :: (Word8 -> Word8) -> Expr s Word8 -> Expr s Word8

  EAddW32       :: Expr s Word32 -> Expr s Word32 -> Expr s Word32
  ESubW32       :: Expr s Word32 -> Expr s Word32 -> Expr s Word32
  EMulW32       :: Expr s Word32 -> Expr s Word32 -> Expr s Word32
  ENegW32       :: Expr s Word32 -> Expr s Word32
  EAbsW32       :: Expr s Word32 -> Expr s Word32
  EMapW32       :: (Word32 -> Word32) -> Expr s Word32 -> Expr s Word32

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

  -- Boolean bitmask algebra (Expr s Bool == MaskExpr s)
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
  MNonEmptyPath :: ![T.Text] -> Expr s Bool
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

  -- Stateful streaming Mealy scans (fused by ⨟; cross-batch state managed by ≔ / with)
  EScan         :: !(ScanInputTag a) -> !(Expr s a) -> !(StatefulScan a b) -> Expr s b
  EScanSeg      :: !(ScanInputTag a) -> !(Expr s Bool) -> !(Expr s a) -> !(StatefulScan (Bool, a) b) -> Expr s b
  EScanRst      :: !(ScanInputTag a) -> !(Expr s T.Text) -> !(Expr s a) -> !(StatefulScan (Bool, a) b) -> Expr s b

-- | Extract the column name if an 'Expr' is a direct column reference.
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

-- | Extract the nested JSON path if an 'Expr' is a JSON path reference (e.g. @#footnote .: #author@).
{-# INLINE jsonExprPath #-}
jsonExprPath :: Expr s a -> Maybe [T.Text]
jsonExprPath (EJsonObj ps)       = Just ps
jsonExprPath (EJsonDouble ps)    = Just ps
jsonExprPath (EJsonInt64 ps)     = Just ps
jsonExprPath (EJsonText ps)      = Just ps
jsonExprPath (EJsonBool ps)      = Just ps
jsonExprPath (EJsonOptDouble ps) = Just ps
jsonExprPath (EJsonOptInt64 ps)  = Just ps
jsonExprPath (EJsonOptText ps)   = Just ps
jsonExprPath _                   = Nothing

-- | Collect all column names referenced anywhere in @e@ (used by the projected
-- SIMD CSV scanner to skip unreferenced columns).
--
-- >>> exprCols (colD "price" * dbl (colI "qty"))
-- ["price","qty"]
exprCols
  :: Expr s a -- ^ @e@ — expression to inspect
  -> [T.Text]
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
  EJsonBool (n:_)      -> [n]
  EJsonBool []         -> []
  EJsonOptDouble (n:_) -> [n]
  EJsonOptDouble []    -> []
  EJsonOptInt64 (n:_)  -> [n]
  EJsonOptInt64 []     -> []
  EJsonOptText (n:_)   -> [n]
  EJsonOptText []      -> []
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
  EMapI _ a          -> exprCols a
  EAddW8 a b         -> exprCols a ++ exprCols b
  ESubW8 a b         -> exprCols a ++ exprCols b
  EMulW8 a b         -> exprCols a ++ exprCols b
  ENegW8 a           -> exprCols a
  EAbsW8 a           -> exprCols a
  EMapW8 _ a         -> exprCols a
  EAddW32 a b        -> exprCols a ++ exprCols b
  ESubW32 a b        -> exprCols a ++ exprCols b
  EMulW32 a b        -> exprCols a ++ exprCols b
  ENegW32 a          -> exprCols a
  EAbsW32 a          -> exprCols a
  EMapW32 _ a        -> exprCols a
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
  MNonEmptyPath (n:_)-> [n]
  MNonEmptyPath []   -> []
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

-- | Prefix every column or JSON leaf inside @e@ with an outer JSON path @pfx@.
prefixExprPath
  :: [T.Text]     -- ^ @pfx@ — outer JSON key segments
  -> Expr inner a -- ^ @e@ — inner expression
  -> Expr outer a
prefixExprPath pfx e = case e of
  EColDouble n     -> EJsonDouble (pfx ++ [n])
  EColInt64 n      -> EJsonInt64  (pfx ++ [n])
  EColWord8 n      -> EColWord8   n
  EColWord32 n     -> EColWord32  n
  EColText n       -> EJsonText   (pfx ++ [n])
  EColBool n       -> EJsonBool   (pfx ++ [n])
  EColOptDouble n    -> EJsonOptDouble (pfx ++ [n])
  EColOptInt64 n     -> EJsonOptInt64  (pfx ++ [n])
  EColOptText n      -> EJsonOptText   (pfx ++ [n])
  EJsonObj ps        -> EJsonObj       (pfx ++ ps)
  EJsonDouble ps     -> EJsonDouble    (pfx ++ ps)
  EJsonInt64 ps      -> EJsonInt64     (pfx ++ ps)
  EJsonText ps       -> EJsonText      (pfx ++ ps)
  EJsonBool ps       -> EJsonBool      (pfx ++ ps)
  EJsonOptDouble ps  -> EJsonOptDouble (pfx ++ ps)
  EJsonOptInt64 ps   -> EJsonOptInt64  (pfx ++ ps)
  EJsonOptText ps    -> EJsonOptText   (pfx ++ ps)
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
  EMapI f a        -> EMapI f (prefixExprPath pfx a)
  EAddW8 a b       -> EAddW8 (prefixExprPath pfx a) (prefixExprPath pfx b)
  ESubW8 a b       -> ESubW8 (prefixExprPath pfx a) (prefixExprPath pfx b)
  EMulW8 a b       -> EMulW8 (prefixExprPath pfx a) (prefixExprPath pfx b)
  ENegW8 a         -> ENegW8 (prefixExprPath pfx a)
  EAbsW8 a         -> EAbsW8 (prefixExprPath pfx a)
  EMapW8 f a       -> EMapW8 f (prefixExprPath pfx a)
  EAddW32 a b      -> EAddW32 (prefixExprPath pfx a) (prefixExprPath pfx b)
  ESubW32 a b      -> ESubW32 (prefixExprPath pfx a) (prefixExprPath pfx b)
  EMulW32 a b      -> EMulW32 (prefixExprPath pfx a) (prefixExprPath pfx b)
  ENegW32 a        -> ENegW32 (prefixExprPath pfx a)
  EAbsW32 a        -> EAbsW32 (prefixExprPath pfx a)
  EMapW32 f a      -> EMapW32 f (prefixExprPath pfx a)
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
  MNonEmpty n      -> MNonEmptyPath (pfx ++ [n])
  MNonEmptyPath ps -> MNonEmptyPath (pfx ++ ps)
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
  signum      = EMapI signum
  fromInteger = ELitInt64 . fromInteger

instance Num (Expr s Word8) where
  (+)         = EAddW8
  (-)         = ESubW8
  (*)         = EMulW8
  negate      = ENegW8
  abs         = EAbsW8
  signum      = EMapW8 signum
  fromInteger = ELitWord8 . fromInteger

instance Num (Expr s Word32) where
  (+)         = EAddW32
  (-)         = ESubW32
  (*)         = EMulW32
  negate      = ENegW32
  abs         = EAbsW32
  signum      = EMapW32 signum
  fromInteger = ELitWord32 . fromInteger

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

-- | Types that can be referenced as named columns or JSON paths in an 'Expr'.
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
  jsonPathExpr = EJsonOptDouble

instance ColExprType (Maybe Int64) where
  namedColExpr = EColOptInt64
  jsonPathExpr = EJsonOptInt64

instance ColExprType (Maybe T.Text) where
  namedColExpr = EColOptText
  jsonPathExpr = EJsonOptText

instance ColExprType (Json nested) where
  namedColExpr n = EJsonObj [n]
  jsonPathExpr   = EJsonObj

-- | Schema-checked @OverloadedLabels@ on 'Expr' covering @Double@, @Int64@,
-- @Word8@, @Word32@, 'T.Text', @Bool@ (masks), @Maybe a@, and @Json nested@.
instance (KnownSymbol name, ResolveCol name s a, ColExprType a) => IsLabel name (Expr s a) where
  {-# INLINE fromLabel #-}
  fromLabel = namedColExpr (T.pack (symbolVal (Proxy @name)))

-- | Optional @OverloadedRecordDot@ access on @RowProxy s@ (@r.price@).
instance (KnownSymbol name, LookupCol name s ~ a, ColExprType a)
      => HasField name (RowProxy s) (Expr s a) where
  {-# INLINE getField #-}
  getField _ = namedColExpr (T.pack (symbolVal (Proxy @name)))

-- | Lensy left-to-right JSON path stepping: @#footnote .: #author@.
-- Works statically when @#footnote :: Expr s (Json FootnoteSchema)@; under
-- @fromAny@, annotate the nested schema (e.g.
-- @(#footnote :: Expr AnySchema (Json AnySchema)) .: #author@) or use 'jPath'.
--
-- >>> type Footnote = '["author" ::: Text]
-- >>> type Doc = '["footnote" ::: Json Footnote]
-- >>> runNdjson (from @Doc ≫ countWhere ((#footnote .: #author) .== "Zampano")) ("{\"footnote\":{\"author\":\"Zampano\"}}\n{\"footnote\":{\"author\":\"Truant\"}}\n" :: BS.ByteString)
-- Right 1
class JsonStep s nested (field :: Symbol) a where
  stepJson :: Expr s (Json nested) -> Label field -> Expr s a

instance (KnownSymbol field, ResolveCol field nested a, ColExprType a)
      => JsonStep s nested field a where
  {-# INLINE stepJson #-}
  stepJson (EJsonObj pfx) lbl = jsonPathExpr (pfx ++ [labelText lbl])
  stepJson _              lbl = jsonPathExpr [labelText lbl]

infixl 9 .:
-- | Step into a field of a nested 'Json' object expression (@#footnote .: #author@).
{-# INLINE (.:) #-}
(.:) :: JsonStep s nested field a => Expr s (Json nested) -> Label field -> Expr s a
(.:) = stepJson

-- | Dynamic column escape hatch: @dyn "untyped_col"@.
{-# INLINE dyn #-}
dyn :: ColExprType a => T.Text -> Expr s a
dyn = namedColExpr

infixl 9 .@
-- | Dynamic column access on a t'RowProxy' (@r .@ "untyped_col"@).
{-# INLINE (.@) #-}
(.@) :: ColExprType a => RowProxy s -> T.Text -> Expr s a
(.@) _ = namedColExpr

-- | Construct a nested JSON path expression directly from key segments.
--
-- >>> runNdjson (fromAny ≫ countWhere (jPath ["a", "b"] .== ("ok" :: Expr AnySchema Text))) ("{\"a\":{\"b\":\"ok\"}}\n{\"a\":{\"b\":\"no\"}}\n" :: BS.ByteString)
-- Right 1
{-# INLINE jPath #-}
jPath :: ColExprType a => [T.Text] -> Expr s a
jPath = jsonPathExpr

-- | Reference a @Double@ column by name.
colD :: T.Text -> Expr s Double;            colD = EColDouble
-- | Reference an @Int64@ column by name.
colI :: T.Text -> Expr s Int64;             colI = EColInt64
-- | Reference a @Word8@ column by name ('Talos.Query.Batch.MemBatchSource' \/ derived only).
colW8 :: T.Text -> Expr s Word8;            colW8 = EColWord8
-- | Reference a @Word32@ column by name ('Talos.Query.Batch.MemBatchSource' \/ derived only).
colW32 :: T.Text -> Expr s Word32;          colW32 = EColWord32
-- | Reference a 'T.Text' column by name.
colT :: T.Text -> Expr s T.Text;            colT = EColText
-- | Reference a @Bool@ column (bitmask) by name.
colB :: T.Text -> Expr s Bool;              colB = EColBool
-- | Reference an optional @Maybe Double@ column by name.
colOptD :: T.Text -> Expr s (Maybe Double); colOptD = EColOptDouble
-- | Reference an optional @Maybe Int64@ column by name.
colOptI :: T.Text -> Expr s (Maybe Int64);  colOptI = EColOptInt64
-- | Reference an optional @Maybe T.Text@ column by name.
colOptT :: T.Text -> Expr s (Maybe T.Text); colOptT = EColOptText

-- | Type-narrowing witness for 'T.Text' expressions under 'Talos.Query.Schema.AnySchema' (@text #col@).
text      :: Expr s T.Text -> Expr s T.Text;                 text      = id
-- | Type-narrowing witness for @Int64@ expressions under 'Talos.Query.Schema.AnySchema' (@int64 #col@).
int64     :: Expr s Int64  -> Expr s Int64;                  int64     = id
-- | Type-narrowing witness for @Word8@ expressions under 'Talos.Query.Schema.AnySchema' (@word8 #col@).
word8     :: Expr s Word8  -> Expr s Word8;                  word8     = id
-- | Type-narrowing witness for @Word32@ expressions under 'Talos.Query.Schema.AnySchema' (@word32 #col@).
word32    :: Expr s Word32 -> Expr s Word32;                 word32    = id
-- | Type-narrowing witness for @Double@ expressions under 'Talos.Query.Schema.AnySchema' (@double #col@).
double    :: Expr s Double -> Expr s Double;                 double    = id
-- | Type-narrowing witness for @Bool@ expressions under 'Talos.Query.Schema.AnySchema' (@bool #col@).
bool      :: Expr s Bool   -> Expr s Bool;                   bool      = id
-- | Type-narrowing witness for @Maybe Double@ expressions under 'Talos.Query.Schema.AnySchema'.
optDouble :: Expr s (Maybe Double) -> Expr s (Maybe Double); optDouble = id
-- | Type-narrowing witness for @Maybe Int64@ expressions under 'Talos.Query.Schema.AnySchema'.
optInt64  :: Expr s (Maybe Int64)  -> Expr s (Maybe Int64);  optInt64  = id
-- | Type-narrowing witness for @Maybe T.Text@ expressions under 'Talos.Query.Schema.AnySchema'.
optText   :: Expr s (Maybe T.Text) -> Expr s (Maybe T.Text); optText   = id

-- | Lift a runtime Haskell value into a constant 'Expr' (@lit thresh@, @lit sym@).
class LitExpr a where
  lit :: a -> Expr s a

instance LitExpr Double where lit = ELitDouble
instance LitExpr Int64  where lit = ELitInt64
instance LitExpr Word8  where lit = ELitWord8
instance LitExpr Word32 where lit = ELitWord32
instance LitExpr T.Text where lit = ELitText
instance LitExpr Bool   where lit b = if b then MAll else MNone

-- | Concise @Int64 -> Double@ cast (@#price * dbl #qty@).
{-# INLINE dbl #-}
dbl :: Expr s Int64 -> Expr s Double
dbl = EAsDouble

-- | Named alias for 'dbl' (@Int64 -> Double@ cast).
asDouble :: Expr s Int64 -> Expr s Double; asDouble = EAsDouble

-- | APL boolean-as-0.0\/1.0 indicator expression (@ind (#iex ∧ #big) * #notional@).
--
-- >>> let bf = memBatch 3 [("x", ColDouble (VP.fromList [1.0, 5.0, 8.0]))]
-- >>> evalDouble (ind (colD "x" .> 3.0) * colD "x") bf
-- Right [0.0,5.0,8.0]
{-# INLINE ind #-}
ind :: MaskExpr s -> Expr s Double
ind = EIndicator

-- | Named alias for 'ind' (boolean-as-0.0\/1.0 indicator expression).
indicator :: MaskExpr s -> Expr s Double; indicator = EIndicator

-- | Branchless mask-driven conditional selection on @Double@ expressions:
-- evaluates to @a@ where @m@ is 'True' and @b@ where @m@ is 'False'.
--
-- >>> let bf = memBatch 3 [("x", ColDouble (VP.fromList [1.0, 5.0, 8.0]))]
-- >>> evalDouble (ifMask (colD "x" .> 3.0) (colD "x" * 2.0) 0.0) bf
-- Right [0.0,10.0,16.0]
ifMask
  :: MaskExpr s    -- ^ @m@ — selector bitmask expression
  -> Expr s Double -- ^ @a@ — expression selected where @m@ holds
  -> Expr s Double -- ^ @b@ — expression selected where @m@ is 'False'
  -> Expr s Double
ifMask = EIfMaskD

-- | Branchless mask-driven conditional selection on @Int64@ expressions:
-- evaluates to @a@ where @m@ is 'True' and @b@ where @m@ is 'False'.
ifMaskInt64
  :: MaskExpr s   -- ^ @m@ — selector bitmask expression
  -> Expr s Int64 -- ^ @a@ — expression selected where @m@ holds
  -> Expr s Int64 -- ^ @b@ — expression selected where @m@ is 'False'
  -> Expr s Int64
ifMaskInt64 = EIfMaskI

-- | Replace missing @Maybe Double@ values with fallback @def@.
--
-- >>> type OptRow = '["id" ::: Int64, "v" ::: Maybe Double]
-- >>> runCsv (from @OptRow ≫ sumOf (coalesceDouble 10.0 #v)) ("id,v\n1,1.5\n2,\n3,2.5\n" :: BS.ByteString)
-- Right 14.0
coalesceDouble
  :: Double               -- ^ @def@ — fallback constant
  -> Expr s (Maybe Double) -- ^ @e@ — optional column expression
  -> Expr s Double
coalesceDouble = ECoalesceD

-- | Replace missing @Maybe Int64@ values with fallback @def@.
coalesceInt64
  :: Int64               -- ^ @def@ — fallback constant
  -> Expr s (Maybe Int64) -- ^ @e@ — optional column expression
  -> Expr s Int64
coalesceInt64 = ECoalesceI

-- | Replace missing @Maybe T.Text@ values with fallback @def@.
coalesceText
  :: T.Text               -- ^ @def@ — fallback constant
  -> Expr s (Maybe T.Text) -- ^ @e@ — optional column expression
  -> Expr s T.Text
coalesceText = ECoalesceT

-- | Constant @Double@ expression.
litDouble :: Double -> Expr s Double; litDouble = ELitDouble
-- | Constant @Int64@ expression.
litInt64  :: Int64  -> Expr s Int64;  litInt64  = ELitInt64
-- | Constant @Word8@ expression.
litWord8  :: Word8  -> Expr s Word8;  litWord8  = ELitWord8
-- | Constant @Word32@ expression.
litWord32 :: Word32 -> Expr s Word32; litWord32 = ELitWord32
-- | Constant 'T.Text' expression.
litText   :: T.Text -> Expr s T.Text; litText   = ELitText

--------------------------------------------------------------------------------
-- 3. Bitmask Predicates & Hash-Set Membership ('∈' / 'inSet')
--------------------------------------------------------------------------------

-- | Constant bitmask selecting every active row.
maskAllExpr :: MaskExpr s;  maskAllExpr  = MAll
-- | Constant bitmask selecting zero rows.
maskNoneExpr :: MaskExpr s; maskNoneExpr = MNone

-- | Polymorphic comparisons supporting both literals (@#price .> 180@,
-- @#exchange .== "IEX"@) and column-vs-column (@#interior_ft .> #exterior_ft@).
-- When the right-hand side is a literal, compiles to the raw-byte predicate
-- path without intermediate column materialization.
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

-- | Vectorized equality predicate (@#col .== val@ or @#a .== #b@).
(.==) :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (.==) = cmpEq
-- | Vectorized inequality predicate (@#col ./= val@ or @#a ./= #b@).
(./=) :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (./=) = cmpNe
-- | Vectorized less-than predicate (@#col .< val@ or @#a .< #b@).
(.<)  :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (.<)  = cmpLt
-- | Vectorized less-than-or-equal predicate (@#col .<= val@ or @#a .<= #b@).
(.<=) :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (.<=) = cmpLe
-- | Vectorized greater-than predicate (@#col .> val@ or @#a .> #b@).
(.>)  :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (.>)  = cmpGt
-- | Vectorized greater-than-or-equal predicate (@#col .>= val@ or @#a .>= #b@).
(.>=) :: CmpExpr a => Expr s a -> Expr s a -> MaskExpr s; (.>=) = cmpGe

-- | Inclusive range predicate (\(\mathrm{lo} \le e \le \mathrm{hi}\)):
-- @between #price (100, 200)@.
--
-- >>> let bf = memBatch 4 [("p", ColDouble (VP.fromList [50.0, 100.0, 150.0, 250.0]))]
-- >>> fmap maskToList (evalMask (between (colD "p") (100.0, 200.0)) bf)
-- Right [False,True,True,False]
between
  :: CmpExpr a
  => Expr s a             -- ^ @e@ — target expression
  -> (Expr s a, Expr s a) -- ^ @(lo, hi)@ — inclusive lower and upper bounds
  -> MaskExpr s
between e (lo, hi) = (e .>= lo) `MAnd` (e .<= hi)

-- | Set membership of @e@ against a literal list of 'T.Text' values @targets@.
--
-- >>> runCsv (fromAny ≫ countWhere (oneOf (text #sym) ["AAPL", "NVDA"])) ("sym\nAAPL\nMSFT\nNVDA\n" :: BS.ByteString)
-- Right 2
oneOf
  :: Expr s T.Text -- ^ @e@ — text column or expression
  -> [T.Text]      -- ^ @targets@ — accepted literal values
  -> MaskExpr s
oneOf = MInText

-- | Raw-byte prefix match testing whether @e@ starts with @pfx@.
--
-- >>> runCsv (fromAny ≫ countWhere (startsWith (text #id) "HEX-")) ("id\nHEX-1\nBOX-2\nHEX-9\n" :: BS.ByteString)
-- Right 2
startsWith
  :: Expr s T.Text -- ^ @e@ — text column or expression
  -> T.Text        -- ^ @pfx@ — required UTF-8 prefix
  -> MaskExpr s
startsWith = MPrefixText

-- | \(O(1)\) hash-set bitmask membership testing @e@ against @ks@
-- (@#symbol ∈ sp500@).
--
-- >>> let ks = keySetFromList ["AAPL", "NVDA"]
-- >>> runCsv (fromAny ≫ countWhere (text #sym ∈ ks)) ("sym\nAAPL\nMSFT\nNVDA\n" :: BS.ByteString)
-- Right 2
{-# INLINE (∈) #-}
(∈)
  :: Expr s T.Text -- ^ @e@ — text key column or expression
  -> KeySet        -- ^ @ks@ — target hash set
  -> MaskExpr s
(∈) = MInKeySet

-- | ASCII alias for '∈': @#symbol \`inSet\` sp500@.
{-# INLINE inSet #-}
inSet
  :: Expr s T.Text -- ^ @e@ — text key column or expression
  -> KeySet        -- ^ @ks@ — target hash set
  -> MaskExpr s
inSet = MInKeySet

-- | Anti-set bitmask membership testing @e@ is absent from @ks@:
-- @#symbol \`notInSet\` blocklist@.
{-# INLINE notInSet #-}
notInSet
  :: Expr s T.Text -- ^ @e@ — text key column or expression
  -> KeySet        -- ^ @ks@ — excluded hash set
  -> MaskExpr s
notInSet e ks = MNot (MInKeySet e ks)

-- | Schema-checked non-null \/ non-empty check: @has #note@.
-- Requires @HasCol name s@ so typos on closed schemas fail at compile time.
--
-- >>> type NoteRow = '["id" ::: Int64, "note" ::: Maybe Text]
-- >>> runCsv (from @NoteRow ≫ countWhere (has #note)) ("id,note\n1,hi\n2,\n3,bye\n" :: BS.ByteString)
-- Right 2
{-# INLINE has #-}
has :: (KnownSymbol name, HasCol name s) => Label name -> MaskExpr s
has lbl = MNonEmpty (labelText lbl)

-- | Dynamic non-null \/ non-empty check by column name.
{-# INLINE present #-}
present :: T.Text -> MaskExpr s
present = MNonEmpty

-- | Bitmask selecting rows where an optional @Maybe a@ column is 'Just'.
isPresent :: Expr s (Maybe a) -> MaskExpr s
isPresent (EColOptDouble n)   = MNonEmpty n
isPresent (EColOptInt64 n)    = MNonEmpty n
isPresent (EColOptText n)     = MNonEmpty n
isPresent (EJsonOptDouble ps) = MNonEmptyPath ps
isPresent (EJsonOptInt64 ps)  = MNonEmptyPath ps
isPresent (EJsonOptText ps)   = MNonEmptyPath ps
isPresent _                   = MAll

-- | Bitmask selecting rows where an optional @Maybe a@ column is 'Nothing'.
isMissing :: Expr s (Maybe a) -> MaskExpr s
isMissing = MNot . isPresent

-- | Identity helper (since @MaskExpr s ~ Expr s Bool@, boolean columns like
-- @#footnote .: #unreliable@ can be used directly as masks).
{-# INLINE isTrue #-}
isTrue :: Expr s Bool -> MaskExpr s
isTrue = id

-- | Lift an arbitrary @Double -> Bool@ predicate @p@ over @e@ into a 'MaskExpr'.
maskWhereDouble
  :: (Double -> Bool) -- ^ @p@ — scalar predicate
  -> Expr s Double    -- ^ @e@ — input expression
  -> MaskExpr s
maskWhereDouble p e = MPredDouble e p

-- | Lift an arbitrary @Int64 -> Bool@ predicate @p@ over @e@ into a 'MaskExpr'.
maskWhereInt64
  :: (Int64 -> Bool) -- ^ @p@ — scalar predicate
  -> Expr s Int64    -- ^ @e@ — input expression
  -> MaskExpr s
maskWhereInt64 p e = MPredInt64 e p

-- | Lift an arbitrary @Text -> Bool@ predicate @p@ over @e@ into a 'MaskExpr'.
maskWhereText
  :: (T.Text -> Bool) -- ^ @p@ — scalar predicate
  -> Expr s T.Text    -- ^ @e@ — input expression
  -> MaskExpr s
maskWhereText p e = MPredText e p

--------------------------------------------------------------------------------
-- 4. Column-to-Mealy Streaming Scans ('⨟', '|>>', 'segmented', 'resetOn')
--------------------------------------------------------------------------------

-- | Segmented scan specification: reset the inner t'StatefulScan' whenever
-- the boundary 'MaskExpr' is 'True' (@#steps ⨟ segmented #newHall runSum@).
data SegmentedScan (s :: [Type]) a b = SegmentedScan !(MaskExpr s) !(StatefulScan a b)

-- | Convenience wrapper resetting a t'StatefulScan' whenever a text key column
-- changes (@#steps ⨟ resetOn #hallway runSum@).
data ResetOnScan (s :: [Type]) a b = ResetOnScan !(Expr s T.Text) !(StatefulScan a b)

-- | Construct a t'SegmentedScan' resetting whenever @boundary@ is 'True'.
{-# INLINE segmented #-}
segmented
  :: MaskExpr s       -- ^ @boundary@ — segment-reset bitmask expression
  -> StatefulScan a b -- ^ @sc@ — inner scan to reset on boundaries
  -> SegmentedScan s a b
segmented = SegmentedScan

-- | Construct a t'ResetOnScan' resetting whenever @keyExpr@ changes value.
{-# INLINE resetOn #-}
resetOn
  :: Expr s T.Text    -- ^ @keyExpr@ — text key column expression
  -> StatefulScan a b -- ^ @sc@ — inner scan to reset on key changes
  -> ResetOnScan s a b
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
-- and infers polymorphic scans like @diff@ and @runSum@ without type annotations.
--
-- Stateful scans must be bound at the top level of a column assignment
-- (@#col ≔ expr ⨟ scan@ \/ @with@ \/ @mask@) so cross-batch scan state is
-- threaded cleanly across batch boundaries; evaluating an unbound scan directly
-- inside a stateless expression returns 'CustomQueryError'.
--
-- >>> type Series = '["grp" ::: Text, "x" ::: Double]
-- >>> let csv = "grp,x\nA,10.0\nA,12.0\nB,16.0\nB,18.0\n" :: BS.ByteString
-- >>> runCsv (from @Series ≫ #dx ≔ #x ⨟ diff ⨟ rollingMean 2 ≫ vectorDouble #dx) csv
-- Right [0.0,1.0,3.0,3.0]
-- >>> runCsv (from @Series ≫ #seg ≔ #x ⨟ resetOn #grp runSum ≫ vectorDouble #seg) csv
-- Right [10.0,22.0,16.0,34.0]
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

-- | Evaluate @expr@ over active rows of @bf@, returning a packed t'Mask'
-- satisfying \(\forall i.\; \mathrm{bit}_i(\mathrm{out}) = 1 \implies \mathrm{bit}_i(\mathrm{bfActive}\;\mathrm{bf}) = 1\).
evalMask
  :: MaskExpr s -- ^ @expr@ — boolean bitmask expression
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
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
      else evalMask b (setActiveMask ma bf)
  MOr a b -> do
    ma <- evalMask a bf
    let !remMask = maskAndNot (bfActive bf) ma
    if maskTestEmpty remMask
      then Right ma
      else do
        mb <- evalMask b (setActiveMask remMask bf)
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
        mb <- evalMask b (setActiveMask ma bf)
        Right (maskAndNot ma mb)
  MNot a -> do
    m <- evalMask a bf
    Right (maskAndNot (bfActive bf) m)
  MEqText (EColText name) target ->
    evalEqTextMask name target bf
  MEqText (EJsonText path) target ->
    evalEqJsonPathMask path target bf
  MEqText e target -> do
    tv <- evalText e bf
    Right (evalTextMaskActive (== target) (bfActive bf) tv)
  MInText (EColText name) targets ->
    evalInTextMask name targets bf
  MInText (EJsonText path) targets ->
    evalInJsonPathMask path targets bf
  MInText e targets -> do
    tv <- evalText e bf
    Right (evalTextMaskActive (`elem` targets) (bfActive bf) tv)
  MPrefixText (EColText name) pfx ->
    evalPrefixTextMask name pfx bf
  MPrefixText (EJsonText path) pfx ->
    evalPrefixJsonPathMask path pfx bf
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
  MNonEmptyPath path ->
    evalNonEmptyJsonPath path bf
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
  EScan{}    -> Left unboundScanError
  EScanSeg{} -> Left unboundScanError
  EScanRst{} -> Left unboundScanError

unboundScanError :: QueryError
unboundScanError = CustomQueryError
  "Stateful scans (⨟ / |>>) must be bound at the top level of a column assignment (#col ≔ expr ⨟ scan) so scan state is preserved across batch boundaries"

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

-- | Evaluate a @Double@ expression @expr@ into an unboxed vector over active rows of @bf@.
evalDouble
  :: Expr s Double -- ^ @expr@ — @Double@ expression
  -> BatchFrame    -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Double)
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
  EIfMaskD me a b  ->
    if maskTestEmpty (bfActive bf)
      then Right (VP.replicate (bfLen bf) 0.0)
      else do
        m <- evalMask me bf
        let !elseM = maskAndNot (bfActive bf) m
        if maskTestEmpty m
          then evalDouble b (setActiveMask elseM bf)
          else if maskTestEmpty elseM
            then evalDouble a (setActiveMask m bf)
            else do
              va <- evalDouble a (setActiveMask m bf)
              vb <- evalDouble b (setActiveMask elseM bf)
              Right (maskSelectPrim m va vb)
  ECoalesceD def e -> do
    (v, valid) <- evalOptDouble e bf
    Right $ VP.generate (bfLen bf) (\i -> if maskTest valid i then VP.unsafeIndex v i else def)
  EScan{}    -> Left unboundScanError
  EScanSeg{} -> Left unboundScanError
  EScanRst{} -> Left unboundScanError

-- | Evaluate an @Int64@ expression @expr@ into an unboxed vector over active rows of @bf@.
evalInt64
  :: Expr s Int64 -- ^ @expr@ — @Int64@ expression
  -> BatchFrame   -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Int64)
evalInt64 expr bf = case expr of
  EColInt64 name  -> readColInt64 name bf
  EJsonInt64 path -> readJsonPathInt64 path bf
  ELitInt64 c     -> Right (VP.replicate (bfLen bf) c)
  EAddI a b       -> VP.zipWith (+) <$> evalInt64 a bf <*> evalInt64 b bf
  ESubI a b       -> VP.zipWith (-) <$> evalInt64 a bf <*> evalInt64 b bf
  EMulI a b       -> VP.zipWith (*) <$> evalInt64 a bf <*> evalInt64 b bf
  ENegI a         -> VP.map negate <$> evalInt64 a bf
  EAbsI a         -> VP.map abs <$> evalInt64 a bf
  EMapI f a       -> VP.map f <$> evalInt64 a bf
  EIfMaskI me a b ->
    if maskTestEmpty (bfActive bf)
      then Right (VP.replicate (bfLen bf) 0)
      else do
        m <- evalMask me bf
        let !elseM = maskAndNot (bfActive bf) m
        if maskTestEmpty m
          then evalInt64 b (setActiveMask elseM bf)
          else if maskTestEmpty elseM
            then evalInt64 a (setActiveMask m bf)
            else do
              va <- evalInt64 a (setActiveMask m bf)
              vb <- evalInt64 b (setActiveMask elseM bf)
              Right (maskSelectPrim m va vb)
  ECoalesceI def e -> do
    (v, valid) <- evalOptInt64 e bf
    Right $ VP.generate (bfLen bf) (\i -> if maskTest valid i then VP.unsafeIndex v i else def)
  EScan{}    -> Left unboundScanError
  EScanSeg{} -> Left unboundScanError
  EScanRst{} -> Left unboundScanError

-- | Evaluate a @Word8@ expression @expr@ into an unboxed vector over active rows of @bf@.
evalWord8
  :: Expr s Word8 -- ^ @expr@ — @Word8@ expression
  -> BatchFrame   -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Word8)
evalWord8 expr bf = case expr of
  EColWord8 name -> readColWord8 name bf
  ELitWord8 w    -> Right (VP.replicate (bfLen bf) w)
  EAddW8 a b     -> VP.zipWith (+) <$> evalWord8 a bf <*> evalWord8 b bf
  ESubW8 a b     -> VP.zipWith (-) <$> evalWord8 a bf <*> evalWord8 b bf
  EMulW8 a b     -> VP.zipWith (*) <$> evalWord8 a bf <*> evalWord8 b bf
  ENegW8 a       -> VP.map negate <$> evalWord8 a bf
  EAbsW8 a       -> VP.map abs <$> evalWord8 a bf
  EMapW8 f a     -> VP.map f <$> evalWord8 a bf
  EScan{}        -> Left unboundScanError
  EScanSeg{}     -> Left unboundScanError
  EScanRst{}     -> Left unboundScanError

-- | Evaluate a @Word32@ expression @expr@ into an unboxed vector over active rows of @bf@.
evalWord32
  :: Expr s Word32 -- ^ @expr@ — @Word32@ expression
  -> BatchFrame    -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Word32)
evalWord32 expr bf = case expr of
  EColWord32 name -> readColWord32 name bf
  ELitWord32 w    -> Right (VP.replicate (bfLen bf) w)
  EAddW32 a b     -> VP.zipWith (+) <$> evalWord32 a bf <*> evalWord32 b bf
  ESubW32 a b     -> VP.zipWith (-) <$> evalWord32 a bf <*> evalWord32 b bf
  EMulW32 a b     -> VP.zipWith (*) <$> evalWord32 a bf <*> evalWord32 b bf
  ENegW32 a       -> VP.map negate <$> evalWord32 a bf
  EAbsW32 a       -> VP.map abs <$> evalWord32 a bf
  EMapW32 f a     -> VP.map f <$> evalWord32 a bf
  EScan{}         -> Left unboundScanError
  EScanSeg{}      -> Left unboundScanError
  EScanRst{}      -> Left unboundScanError

-- | Evaluate a 'T.Text' expression @expr@ over active rows of @bf@.
evalText
  :: Expr s T.Text -- ^ @expr@ — 'T.Text' expression
  -> BatchFrame    -- ^ @bf@ — input batch frame
  -> Either QueryError (V.Vector T.Text)
evalText expr bf = case expr of
  EColText name    -> readColText name bf
  EJsonText path   -> readJsonPathText path bf
  ELitText c       -> Right (V.replicate (bfLen bf) c)
  EMapT f a        -> V.map f <$> evalText a bf
  ECoalesceT def e -> V.map (maybe def id) <$> evalOptText e bf
  EScan{}          -> Left unboundScanError
  EScanSeg{}       -> Left unboundScanError
  EScanRst{}       -> Left unboundScanError

-- | Evaluate an optional @Maybe Double@ expression @expr@ over active rows of
-- @bf@ as @(values, validityMask)@.
evalOptDouble
  :: Expr s (Maybe Double) -- ^ @expr@ — optional @Double@ expression
  -> BatchFrame            -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Double, Mask)
evalOptDouble (EColOptDouble name)  bf = readColOptDouble name bf
evalOptDouble (EJsonOptDouble path) bf = readJsonPathOptDouble path bf
evalOptDouble _ _ = Left (CustomQueryError "Unsupported Maybe Double expression")

-- | Evaluate an optional @Maybe Int64@ expression @expr@ over active rows of
-- @bf@ as @(values, validityMask)@.
evalOptInt64
  :: Expr s (Maybe Int64) -- ^ @expr@ — optional @Int64@ expression
  -> BatchFrame           -- ^ @bf@ — input batch frame
  -> Either QueryError (VP.Vector Int64, Mask)
evalOptInt64 (EColOptInt64 name)  bf = readColOptInt64 name bf
evalOptInt64 (EJsonOptInt64 path) bf = readJsonPathOptInt64 path bf
evalOptInt64 _ _ = Left (CustomQueryError "Unsupported Maybe Int64 expression")

-- | Evaluate an optional @Maybe T.Text@ expression @expr@ over active rows of @bf@.
evalOptText
  :: Expr s (Maybe T.Text) -- ^ @expr@ — optional 'T.Text' expression
  -> BatchFrame            -- ^ @bf@ — input batch frame
  -> Either QueryError (V.Vector (Maybe T.Text))
evalOptText (EColOptText name)  bf = readColOptText name bf
evalOptText (EJsonOptText path) bf = readJsonPathOptText path bf
evalOptText _ _ = Left (CustomQueryError "Unsupported Maybe Text expression")

-- Single-batch helpers for stateful scan evaluation

-- | Run a @Double@-producing Mealy scan over one t'BatchFrame', using an
-- unboxed t'DoubleBatchKernel' when available.
runSingleBatchDoubleScan
  :: ScanInputTag a               -- ^ @tag@ — input column type tag
  -> Expr s a                     -- ^ @src@ — input column expression
  -> st                           -- ^ @st@ — incoming scan state
  -> (st -> a -> (st, Double))    -- ^ @step@ — scalar transition function
  -> DoubleBatchKernel st a Double -- ^ @bk@ — optional unboxed batch kernel
  -> BatchFrame                   -- ^ @bf@ — input batch frame
  -> Either QueryError (st, VP.Vector Double)
runSingleBatchDoubleScan tag src st step bk bf = case (tag, bk) of
  (SITDouble, DoubleBatchKernel k) -> do
    v <- evalDouble src bf
    Right (k st (bfActive bf) v)
  _ -> runSingleBatchPrimScan tag src st step bf 0.0

-- | Run a primitive-valued Mealy scan over one t'BatchFrame'.
runSingleBatchPrimScan
  :: VP.Prim b
  => ScanInputTag a         -- ^ @tag@ — input column type tag
  -> Expr s a               -- ^ @src@ — input column expression
  -> st                     -- ^ @st@ — incoming scan state
  -> (st -> a -> (st, b))   -- ^ @step@ — scalar transition function
  -> BatchFrame             -- ^ @bf@ — input batch frame
  -> b                      -- ^ @defVal@ — fill value for inactive slots
  -> Either QueryError (st, VP.Vector b)
runSingleBatchPrimScan tag src st step bf defVal = case tag of
  SITDouble -> do v <- evalDouble src bf; Right (runPrimOnPrim (bfActive bf) v st step defVal)
  SITInt64  -> do v <- evalInt64  src bf; Right (runPrimOnPrim (bfActive bf) v st step defVal)
  SITText   -> do v <- evalText   src bf; Right (runPrimOnBoxed (bfActive bf) v st step defVal)

-- | Run a segmented primitive-valued Mealy scan over one t'BatchFrame'.
runSingleBatchSegPrimScan
  :: VP.Prim b
  => ScanInputTag a               -- ^ @tag@ — input column type tag
  -> Mask                         -- ^ @bMask@ — segment boundary bitmask
  -> Expr s a                     -- ^ @src@ — input column expression
  -> st                           -- ^ @st@ — incoming scan state
  -> (st -> (Bool, a) -> (st, b)) -- ^ @step@ — segmented transition function
  -> BatchFrame                   -- ^ @bf@ — input batch frame
  -> b                            -- ^ @defVal@ — fill value for inactive slots
  -> Either QueryError (st, VP.Vector b)
runSingleBatchSegPrimScan tag bMask src st step bf defVal = case tag of
  SITDouble -> do v <- evalDouble src bf; Right (runSegPrimOnPrim (bfActive bf) bMask v st step defVal)
  SITInt64  -> do v <- evalInt64  src bf; Right (runSegPrimOnPrim (bfActive bf) bMask v st step defVal)
  SITText   -> do v <- evalText   src bf; Right (runSegPrimOnBoxed (bfActive bf) bMask v st step defVal)

-- | Run a boxed-valued (e.g. 'T.Text') Mealy scan over one t'BatchFrame'.
runSingleBatchBoxedScan
  :: ScanInputTag a       -- ^ @tag@ — input column type tag
  -> Expr s a             -- ^ @src@ — input column expression
  -> st                   -- ^ @st@ — incoming scan state
  -> (st -> a -> (st, b)) -- ^ @step@ — scalar transition function
  -> BatchFrame           -- ^ @bf@ — input batch frame
  -> b                    -- ^ @defVal@ — fill value for inactive slots
  -> Either QueryError (st, V.Vector b)
runSingleBatchBoxedScan tag src st step bf defVal = case tag of
  SITDouble -> do v <- evalDouble src bf; Right (runBoxedOnPrim (bfActive bf) v st step defVal)
  SITInt64  -> do v <- evalInt64  src bf; Right (runBoxedOnPrim (bfActive bf) v st step defVal)
  SITText   -> do v <- evalText   src bf; Right (runBoxedOnBoxed (bfActive bf) v st step defVal)

-- | Run a segmented boxed-valued (e.g. 'T.Text') Mealy scan over one t'BatchFrame'.
runSingleBatchSegBoxedScan
  :: ScanInputTag a               -- ^ @tag@ — input column type tag
  -> Mask                         -- ^ @bMask@ — segment boundary bitmask
  -> Expr s a                     -- ^ @src@ — input column expression
  -> st                           -- ^ @st@ — incoming scan state
  -> (st -> (Bool, a) -> (st, b)) -- ^ @step@ — segmented transition function
  -> BatchFrame                   -- ^ @bf@ — input batch frame
  -> b                            -- ^ @defVal@ — fill value for inactive slots
  -> Either QueryError (st, V.Vector b)
runSingleBatchSegBoxedScan tag bMask src st step bf defVal = case tag of
  SITDouble -> do v <- evalDouble src bf; Right (runSegBoxedOnPrim (bfActive bf) bMask v st step defVal)
  SITInt64  -> do v <- evalInt64  src bf; Right (runSegBoxedOnPrim (bfActive bf) bMask v st step defVal)
  SITText   -> do v <- evalText   src bf; Right (runSegBoxedOnBoxed (bfActive bf) bMask v st step defVal)

-- | Run a @Bool@-producing Mealy scan over one t'BatchFrame', returning a t'Mask'.
runSingleBatchBoolScan
  :: ScanInputTag a          -- ^ @tag@ — input column type tag
  -> Expr s a                -- ^ @src@ — input column expression
  -> st                      -- ^ @st@ — incoming scan state
  -> (st -> a -> (st, Bool)) -- ^ @step@ — boolean transition function
  -> BatchFrame              -- ^ @bf@ — input batch frame
  -> Either QueryError (st, Mask)
runSingleBatchBoolScan tag src st step bf = case tag of
  SITDouble -> do v <- evalDouble src bf; Right (runBoolOnPrim (bfActive bf) v st step)
  SITInt64  -> do v <- evalInt64  src bf; Right (runBoolOnPrim (bfActive bf) v st step)
  SITText   -> do v <- evalText   src bf; Right (runBoolOnBoxed (bfActive bf) v st step)

-- | Run a segmented @Bool@-producing Mealy scan over one t'BatchFrame', returning a t'Mask'.
runSingleBatchSegBoolScan
  :: ScanInputTag a                  -- ^ @tag@ — input column type tag
  -> Mask                            -- ^ @bMask@ — segment boundary bitmask
  -> Expr s a                        -- ^ @src@ — input column expression
  -> st                              -- ^ @st@ — incoming scan state
  -> (st -> (Bool, a) -> (st, Bool)) -- ^ @step@ — segmented boolean transition function
  -> BatchFrame                      -- ^ @bf@ — input batch frame
  -> Either QueryError (st, Mask)
runSingleBatchSegBoolScan tag bMask src st step bf = case tag of
  SITDouble -> do v <- evalDouble src bf; Right (runSegBoolOnPrim (bfActive bf) bMask v st step)
  SITInt64  -> do v <- evalInt64  src bf; Right (runSegBoolOnPrim (bfActive bf) bMask v st step)
  SITText   -> do v <- evalText   src bf; Right (runSegBoolOnBoxed (bfActive bf) bMask v st step)

runBoxedOnPrim :: VP.Prim a => Mask -> VP.Vector a -> st -> (st -> a -> (st, b)) -> b -> (st, V.Vector b)
runBoxedOnPrim (Mask n ws) v st0 step defVal = runST $ do
  mv <- VM.replicate n defVal
  let !nw = VP.length ws
      goW !wIdx !st
        | wIdx >= nw = (st,) <$> V.unsafeFreeze mv
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s
                  | w == 0    = goW (wIdx + 1) s
                  | otherwise = do
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !y) = step s (VP.unsafeIndex v idx)
                      VM.unsafeWrite mv idx y
                      goB (w .&. (w - 1)) s'
            in goB w0 st
  goW 0 st0

runBoxedOnBoxed :: Mask -> V.Vector a -> st -> (st -> a -> (st, b)) -> b -> (st, V.Vector b)
runBoxedOnBoxed (Mask n ws) v st0 step defVal = runST $ do
  mv <- VM.replicate n defVal
  let !nw = VP.length ws
      goW !wIdx !st
        | wIdx >= nw = (st,) <$> V.unsafeFreeze mv
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s
                  | w == 0    = goW (wIdx + 1) s
                  | otherwise = do
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !y) = step s (V.unsafeIndex v idx)
                      VM.unsafeWrite mv idx y
                      goB (w .&. (w - 1)) s'
            in goB w0 st
  goW 0 st0

runSegBoxedOnPrim :: VP.Prim a => Mask -> Mask -> VP.Vector a -> st -> (st -> (Bool, a) -> (st, b)) -> b -> (st, V.Vector b)
runSegBoxedOnPrim (Mask n ws) bMask v st0 step defVal = runST $ do
  mv <- VM.replicate n defVal
  let !nw = VP.length ws
      goW !wIdx !st
        | wIdx >= nw = (st,) <$> V.unsafeFreeze mv
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s
                  | w == 0    = goW (wIdx + 1) s
                  | otherwise = do
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !y) = step s (maskTest bMask idx, VP.unsafeIndex v idx)
                      VM.unsafeWrite mv idx y
                      goB (w .&. (w - 1)) s'
            in goB w0 st
  goW 0 st0

runSegBoxedOnBoxed :: Mask -> Mask -> V.Vector a -> st -> (st -> (Bool, a) -> (st, b)) -> b -> (st, V.Vector b)
runSegBoxedOnBoxed (Mask n ws) bMask v st0 step defVal = runST $ do
  mv <- VM.replicate n defVal
  let !nw = VP.length ws
      goW !wIdx !st
        | wIdx >= nw = (st,) <$> V.unsafeFreeze mv
        | otherwise  =
            let !base = wIdx `shiftL` 6; !w0 = VP.unsafeIndex ws wIdx
                goB !w !s
                  | w == 0    = goW (wIdx + 1) s
                  | otherwise = do
                      let !bit = countTrailingZeros w; !idx = base + bit
                          (!s', !y) = step s (maskTest bMask idx, V.unsafeIndex v idx)
                      VM.unsafeWrite mv idx y
                      goB (w .&. (w - 1)) s'
            in goB w0 st
  goW 0 st0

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

-- | Run a @Bool@-producing Mealy transition over active rows of a boxed vector.
--
-- __Preconditions:__
--
-- * \(\mathrm{V.length}\;v \ge \mathrm{maskLen}\;m\).
runBoolOnBoxed
  :: Mask                    -- ^ @m@ — active-row bitmask
  -> V.Vector a              -- ^ @v@ — input vector
  -> st                      -- ^ @st0@ — incoming scan state
  -> (st -> a -> (st, Bool)) -- ^ @step@ — boolean transition function
  -> (st, Mask)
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
