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

-- | Error raised while planning or executing a streaming query.
data QueryError
  = CsvSourceError  !CsvE.CsvError
  | JsonSourceError !JsonE.JsonError
  | MissingField    !T.Text
  | TypeMismatch    !T.Text !T.Text -- ^ column name, description
  | JoinError       !T.Text
  | CustomQueryError !T.Text
  deriving stock (Show, Eq, Generic)

instance NFData QueryError where
  rnf (CsvSourceError e)   = e `seq` ()
  rnf (JsonSourceError e)  = e `seq` ()
  rnf (MissingField t)     = rnf t
  rnf (TypeMismatch a b)   = rnf a `seq` rnf b
  rnf (JoinError t)        = rnf t
  rnf (CustomQueryError t) = rnf t
