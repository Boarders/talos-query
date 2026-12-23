{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Gradually typed table schemas for @talos-query@, spanning untyped
-- exploration ('AnySchema'), open partial schemas ('Open'), and closed
-- compile-time schemas with nested JSON ('Json') and schema evolution
-- ('ExtendSchema', 'DropSchema', 'JoinSchema', 'LeftJoinSchema').
--
-- @Word8@ and @Word32@ columns are supported on 'Talos.Query.Batch.MemBatchSource'
-- and derived columns; reading them directly from CSV or NDJSON returns
-- 'Talos.Query.Error.TypeMismatch'.
module Talos.Query.Schema
  ( -- * Schema entries, nested JSON & open/gradual schemas
    type (:::)
  , Json
  , Open
  , AnySchema
  , EmptySchema
    -- * Column labels (OverloadedLabels for schema-evolving combinators)
  , Label(..)
  , labelText
    -- * Type-level schema resolution & evolution
  , LookupCol
  , ResolveCol
  , HasCol
  , ExtendSchema
  , DropSchema
  , AppendSchema
  , JoinSchema
  , LeftJoinSchema
  , MaybeWrapSchema
  , SchemaOf
  , GSchemaOf
    -- * RowProxy (optional OverloadedRecordDot compatibility)
  , RowProxy(..)
  , row
    -- * Runtime schema reflection (for indexCsv \@Schema)
  , RefColKind(..)
  , ReflectSchema(..)
  ) where

import Control.DeepSeq (NFData)
import Data.Int (Int64)
import Data.Kind (Constraint, Type)
import Data.Proxy (Proxy(..))
import qualified Data.Text as T
import Data.Word (Word8, Word32)
import GHC.Generics
import GHC.OverloadedLabels (IsLabel(..))
import GHC.TypeLits (ErrorMessage(..), KnownSymbol, Symbol, TypeError, symbolVal)

-- $setup
-- >>> :set -XDataKinds -XDeriveGeneric -XOverloadedLabels -XOverloadedRecordDot -XOverloadedStrings -XTypeApplications -XTypeOperators
-- >>> import Data.Int (Int64)
-- >>> import Data.Proxy (Proxy(..))
-- >>> import Data.Text (Text)
-- >>> import GHC.Generics (Generic)
-- >>> import Talos.Query.Expr (directColName)
-- >>> import Talos.Query.Schema

-- | A named, typed column in a table schema: @"interior_ft" ::: Double@.
data (name :: Symbol) ::: (ty :: Type)
infixr 6 :::

-- | Type-level tag for a nested JSON object column (in NDJSON or JSON-in-CSV):
-- @"footnote" ::: Json FootnoteSchema@.
data Json (nestedSchema :: [Type])

-- | Sentinel marking an open\/gradual schema where undeclared columns remain
-- accessible dynamically without a compile error.
data Open

-- | Completely untyped \/ schemaless table (used by @fromAny@).
type AnySchema = '[ Open ]

-- | Closed empty schema.
type EmptySchema = '[]

-- | Type-level column name token created via @OverloadedLabels@ (@#price@, @#iex@).
-- Used as the target of schema-evolving combinators (@mask@, @with@, @≔@ \/ @=.@,
-- @%~@ \/ @over@, @.~@ \/ @set@, @omit@, @enrich@ \/ @⋈@, @attach@ \/ @⟕@, @zoom@).
data Label (name :: Symbol) = Label
  deriving stock (Show, Eq, Generic)

instance NFData (Label name)

instance (KnownSymbol s, s ~ name) => IsLabel s (Label name) where
  {-# INLINE fromLabel #-}
  fromLabel = Label

-- | Extract the runtime 'T.Text' column name of a t'Label'.
--
-- >>> labelText #interior_ft
-- "interior_ft"
{-# INLINE labelText #-}
labelText :: forall name. KnownSymbol name => Label name -> T.Text
labelText _ = T.pack (symbolVal (Proxy @name))

-- | Strict type-level column lookup (for closed schemas and setters).
type family LookupCol (name :: Symbol) (s :: [Type]) :: Type where
  LookupCol name ((name ::: ty) ': _) = ty
  LookupCol name (_ ': rest)          = LookupCol name rest
  LookupCol name '[] =
    TypeError
      ( 'Text "Column \"" ':<>: 'Text name ':<>: 'Text "\" does not exist in this schema."
        ':$$: 'Text "Hint: add (\"" ':<>: 'Text name ':<>: 'Text "\" ::: <Type>) to your schema,"
        ':$$: 'Text "include Open for gradual typing, or use dyn \"" ':<>: 'Text name ':<>: 'Text "\"."
      )

-- | Gradual type-level column resolution:
--
-- * If @name@ is declared in @s@ as @ty@, enforces @ty ~ a@ (inferring @a@).
-- * If 'Open' is present in @s@ (e.g. 'AnySchema' or a partial schema), permits
--   any valid column type @a@.
-- * Otherwise raises a compile-time 'TypeError'.
type family ResolveCol (name :: Symbol) (s :: [Type]) (a :: Type) :: Constraint where
  ResolveCol name ((name ::: ty) ': _) a = (ty ~ a)
  ResolveCol name (Open ': _)          _ = ()
  ResolveCol name (_ ': rest)          a = ResolveCol name rest a
  ResolveCol name '[]                  _ =
    TypeError
      ( 'Text "Column \"" ':<>: 'Text name ':<>: 'Text "\" is not in the schema."
        ':$$: 'Text "Add (\"" ':<>: 'Text name ':<>: 'Text "\" ::: <Type>) to your schema, or use dyn \"" ':<>: 'Text name ':<>: 'Text "\"."
      )

-- | Schema-checked column existence constraint (used by @has #col@):
--
-- * Succeeds if @name@ is declared in @s@ with any type, or if 'Open' is
--   present in @s@.
-- * Otherwise raises a compile-time 'TypeError' so typos cannot silently
--   evaluate to all-'False'.
type family HasCol (name :: Symbol) (s :: [Type]) :: Constraint where
  HasCol name ((name ::: _) ': _) = ()
  HasCol name (Open ': _)         = ()
  HasCol name (_ ': rest)         = HasCol name rest
  HasCol name '[] =
    TypeError
      ( 'Text "Column \"" ':<>: 'Text name ':<>: 'Text "\" does not exist in this schema."
        ':$$: 'Text "Hint: add (\"" ':<>: 'Text name ':<>: 'Text "\" ::: <Type>) to your schema,"
        ':$$: 'Text "include Open for gradual typing, or use present \"" ':<>: 'Text name ':<>: 'Text "\"."
      )

-- | Add or shadow a column in a schema (preserves trailing 'Open' if present).
type family ExtendSchema (name :: Symbol) (ty :: Type) (s :: [Type]) :: [Type] where
  ExtendSchema name ty ((name ::: _) ': rest) = (name ::: ty) ': rest
  ExtendSchema name ty (Open ': rest)         = (name ::: ty) ': Open ': rest
  ExtendSchema name ty (other ': rest)        = other ': ExtendSchema name ty rest
  ExtendSchema name ty '[]                    = '[ name ::: ty ]

-- | Remove a column from a schema so downstream references fail to compile.
type family DropSchema (name :: Symbol) (s :: [Type]) :: [Type] where
  DropSchema name ((name ::: _) ': rest) = rest
  DropSchema name (other ': rest)        = other ': DropSchema name rest
  DropSchema _    '[]                    = '[]

-- | Prepend entries from @xs@ onto @ys@ (stopping at any 'Open' in @xs@,
-- preserving any trailing 'Open' in @ys@).
type family AppendSchema (xs :: [Type]) (ys :: [Type]) :: [Type] where
  AppendSchema '[]             ys = ys
  AppendSchema (Open ': _)     ys = ys
  AppendSchema (x ': xs)       ys = x ': AppendSchema xs ys

-- | Schema produced by an inner join (@enrich@ \/ @⋈@): extends @left@ with all
-- non-key columns from @right@.
type JoinSchema (key :: Symbol) (left :: [Type]) (right :: [Type]) =
  AppendSchema (DropSchema key right) left

-- | Wrap every non-'Maybe' column type in a schema with 'Maybe' (for left joins).
type family MaybeWrapSchema (s :: [Type]) :: [Type] where
  MaybeWrapSchema '[]                    = '[]
  MaybeWrapSchema (Open ': rest)         = Open ': MaybeWrapSchema rest
  MaybeWrapSchema ((n ::: Maybe a) ': r) = (n ::: Maybe a) ': MaybeWrapSchema r
  MaybeWrapSchema ((n ::: a) ': r)       = (n ::: Maybe a) ': MaybeWrapSchema r

-- | Schema produced by a left join (@attach@ \/ @⟕@): extends @left@ with
-- 'Maybe'-wrapped non-key columns from @right@.
type LeftJoinSchema (key :: Symbol) (left :: [Type]) (right :: [Type]) =
  AppendSchema (MaybeWrapSchema (DropSchema key right)) left

-- | Reflect any single-constructor 'Generic' record type into a type-level schema.
--
-- >>> :{
-- data Tick = Tick { symbol :: Text, price :: Double } deriving Generic
-- :}
-- >>> reflectSchema (Proxy @(SchemaOf Tick))
-- [("symbol",RefTextK),("price",RefDoubleK)]
type SchemaOf a = GSchemaOf (Rep a)

-- | Generic representation worker backing 'SchemaOf'.
type family GSchemaOf (f :: Type -> Type) :: [Type] where
  GSchemaOf (D1 _ f)                          = GSchemaOf f
  GSchemaOf (C1 _ f)                          = GSchemaOf f
  GSchemaOf (a :*: b)                         = AppendSchema (GSchemaOf a) (GSchemaOf b)
  GSchemaOf (S1 ('MetaSel ('Just name) _ _ _) (K1 _ ty)) = '[ name ::: ty ]
  GSchemaOf U1                                = '[]

-- | Optional phantom handle for @OverloadedRecordDot@ (@\r -> r.price@).
data RowProxy (s :: [Type]) = RowProxy
  deriving stock (Show, Eq, Generic)

instance NFData (RowProxy s)

-- | Value-level witness of t'RowProxy' for @OverloadedRecordDot@ access.
--
-- >>> let r = row @'["price" ::: Double, "qty" ::: Int64] in directColName r.price
-- Just "price"
row :: RowProxy s
row = RowProxy

-- | Runtime column kind used when reflecting a schema for @RefTable@ indexing.
data RefColKind
  = RefDoubleK
  | RefInt64K
  | RefTextK
  | RefBoolK
  | RefOptDoubleK
  | RefOptInt64K
  | RefOptTextK
  deriving stock (Show, Eq, Generic)

instance NFData RefColKind

class ReflectColKind (ty :: Type) where
  reflectColKind :: Proxy ty -> RefColKind

instance ReflectColKind Double         where reflectColKind _ = RefDoubleK
instance ReflectColKind Int64          where reflectColKind _ = RefInt64K
instance ReflectColKind T.Text         where reflectColKind _ = RefTextK
instance ReflectColKind Bool           where reflectColKind _ = RefBoolK
instance ReflectColKind (Maybe Double) where reflectColKind _ = RefOptDoubleK
instance ReflectColKind (Maybe Int64)  where reflectColKind _ = RefOptInt64K
instance ReflectColKind (Maybe T.Text) where reflectColKind _ = RefOptTextK

instance TypeError
  ( 'Text "Cannot reflect Word8 column in RefTable schema via indexCsv/indexNdjson."
    ':$$: 'Text "Hint: use buildRefTableCols for in-memory Word8 reference tables."
  ) => ReflectColKind Word8 where
  reflectColKind = error "unreachable"

instance TypeError
  ( 'Text "Cannot reflect Word32 column in RefTable schema via indexCsv/indexNdjson."
    ':$$: 'Text "Hint: use buildRefTableCols for in-memory Word32 reference tables."
  ) => ReflectColKind Word32 where
  reflectColKind = error "unreachable"

instance TypeError
  ( 'Text "Cannot reflect nested Json column in RefTable schema via indexCsv/indexNdjson."
  ) => ReflectColKind (Json s) where
  reflectColKind = error "unreachable"

-- | Reflect a type-level schema into a runtime list of @(colName, RefColKind)@
-- pairs for schema-directed indexing (e.g. @indexCsv \@Instruments #symbol@).
--
-- >>> reflectSchema (Proxy @'["symbol" ::: Text, "price" ::: Double, "qty" ::: Int64])
-- [("symbol",RefTextK),("price",RefDoubleK),("qty",RefInt64K)]
class ReflectSchema (s :: [Type]) where
  reflectSchema :: Proxy s -> [(T.Text, RefColKind)]

instance ReflectSchema '[] where
  reflectSchema _ = []

instance ReflectSchema rest => ReflectSchema (Open ': rest) where
  reflectSchema _ = reflectSchema (Proxy @rest)

instance (KnownSymbol name, ReflectColKind ty, ReflectSchema rest)
      => ReflectSchema ((name ::: ty) ': rest) where
  reflectSchema _ =
    let !rest = reflectSchema (Proxy @rest)
        !k    = reflectColKind (Proxy @ty)
    in (T.pack (symbolVal (Proxy @name)), k) : rest
