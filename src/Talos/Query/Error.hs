{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}

-- | Unified error type for @talos-query@ across CSV and NDJSON backends.
module Talos.Query.Error
  ( QueryError(..)
  ) where

import Control.DeepSeq (NFData(..))
import qualified Data.Talos.Csv.Error as CsvE
import qualified Data.Talos.Error as JsonE
import qualified Data.Text as T
import GHC.Generics (Generic)

-- $setup
-- >>> :set -XOverloadedLabels -XOverloadedStrings
-- >>> import qualified Data.ByteString as BS
-- >>> import Talos.Query.Error
-- >>> import Talos.Query.Exec.Csv (runCsv)
-- >>> import Talos.Query.Expr (double, word8)
-- >>> import Talos.Query.Pipeline ((≫), fromAny, sumOf, vectorWord8)

-- | Error raised while planning or executing a streaming query.
--
-- >>> runCsv (fromAny ≫ sumOf (double #missing)) ("a\n1.0\n" :: BS.ByteString)
-- Left (MissingField "missing")
-- >>> runCsv (fromAny ≫ vectorWord8 (word8 #a)) ("a\n1\n" :: BS.ByteString)
-- Left (TypeMismatch "a" "Word8 columns are supported on MemBatchSource / derived columns")
data QueryError
  = CsvSourceError  !CsvE.CsvError
    -- ^ Underlying @talos-csv@ structural scan or field decode failure.
  | JsonSourceError !JsonE.JsonError
    -- ^ Underlying @talos@ JSON structural scan or decode failure.
  | MissingField    !T.Text
    -- ^ Referenced column name was not found in the batch source.
  | TypeMismatch    !T.Text !T.Text
    -- ^ Column type mismatch: @(columnName, description)@.
  | JoinError       !T.Text
    -- ^ Reference-table join error (e.g. missing payload column).
  | CustomQueryError !T.Text
    -- ^ General or user-defined query error.
  deriving stock (Show, Eq, Generic)

rnfScanErrorCsv :: CsvE.ScanError -> ()
rnfScanErrorCsv (CsvE.UnclosedQuote n)      = rnf n
rnfScanErrorCsv (CsvE.InvalidQuoteSyntax n) = rnf n
rnfScanErrorCsv (CsvE.InvalidUtf8 n)        = rnf n
rnfScanErrorCsv (CsvE.RowTooLarge n)        = rnf n

rnfRowLocation :: CsvE.RowLocation -> ()
rnfRowLocation (CsvE.RowLocation r mc mh) = rnf r `seq` rnf mc `seq` rnf mh

rnfCsvError :: CsvE.CsvError -> ()
rnfCsvError err = case err of
  CsvE.ScanFailure se          -> rnfScanErrorCsv se
  CsvE.EmptyInput              -> ()
  CsvE.MissingHeader           -> ()
  CsvE.MissingColumn t         -> rnf t
  CsvE.DuplicateHeader t n     -> rnf t `seq` rnf n
  CsvE.ColumnOutOfBounds a b   -> rnf a `seq` rnf b
  CsvE.ColumnCountMismatch a b -> rnf a `seq` rnf b
  CsvE.InvalidQuote n          -> rnf n
  CsvE.InvalidNumber n t       -> rnf n `seq` rnf t
  CsvE.InvalidBool n           -> rnf n
  CsvE.InvalidField n t        -> rnf n `seq` rnf t
  CsvE.InvalidUtf8Field n      -> rnf n
  CsvE.CustomError t           -> rnf t
  CsvE.AtRow loc inner         -> rnfRowLocation loc `seq` rnfCsvError inner

rnfPathSegment :: JsonE.PathSegment -> ()
rnfPathSegment (JsonE.PathKey t)   = rnf t
rnfPathSegment (JsonE.PathIndex i) = rnf i

rnfJsonError :: JsonE.JsonError -> ()
rnfJsonError err = case err of
  JsonE.ScanFailure se         -> se `seq` ()
  JsonE.UnexpectedEOF          -> ()
  JsonE.ExpectedChar c n       -> rnf c `seq` rnf n
  JsonE.ExpectedType t n       -> rnf t `seq` rnf n
  JsonE.InvalidNumber n        -> rnf n
  JsonE.InvalidBool n          -> rnf n
  JsonE.InvalidNull n          -> rnf n
  JsonE.InvalidString n        -> rnf n
  JsonE.MissingField t         -> rnf t
  JsonE.UnknownField t         -> rnf t
  JsonE.DuplicateKey t n       -> rnf t `seq` rnf n
  JsonE.IndexOutOfBounds a b   -> rnf a `seq` rnf b
  JsonE.InvalidPointer t       -> rnf t
  JsonE.TrailingTokens n       -> rnf n
  JsonE.MaxDepthExceeded n     -> rnf n
  JsonE.CustomError t          -> rnf t
  JsonE.InPath segs inner      -> foldr (\s acc -> rnfPathSegment s `seq` acc) (rnfJsonError inner) segs

instance NFData QueryError where
  rnf (CsvSourceError e)   = rnfCsvError e
  rnf (JsonSourceError e)  = rnfJsonError e
  rnf (MissingField t)     = rnf t
  rnf (TypeMismatch a b)   = rnf a `seq` rnf b
  rnf (JoinError t)        = rnf t
  rnf (CustomQueryError t) = rnf t
