{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE MultiParamTypeClasses #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE TypeOperators #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Gradually typed table schemas for @talos-query@.
--
-- Supports a smooth spectrum from completely untyped exploration ('AnySchema')
-- to partial schemas (some columns checked, extras allowed via 'Open') to
-- fully closed compile-time checked schemas — including nested JSON objects
-- ('Json') and compile-time schema evolution ('ExtendSchema', 'DropSchema',
-- 'JoinSchema', 'LeftJoinSchema').
--
-- == Example: The Navidson House Corridor Schema
--
-- @
-- type FootnoteSchema = '[ "author" ::: Text, "unreliable" ::: Bool, "depth" ::: Int64 ]
-- type CorridorLog =
--   '[ "hallway"     ::: Text
--    , "explorer"    ::: Text
--    , "interior_ft" ::: Double
--    , "exterior_ft" ::: Double
--    , "temp_c"      ::: Double
--    , "footnote"    ::: Json FootnoteSchema
--    ]
-- @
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

import Data.Int (Int64)
import Data.Kind (Constraint, Type)
import Data.Proxy (Proxy(..))
import qualified Data.Text as T
import GHC.Generics
import GHC.OverloadedLabels (IsLabel(..))
import GHC.TypeLits (ErrorMessage(..), KnownSymbol, Symbol, TypeError, symbolVal)

-- | A named, typed column in a table schema: @"interior_ft" ::: Double@.
data (name :: Symbol) ::: (ty :: Type)
infixr 6 :::

-- | Type-level tag for a nested JSON object column (in NDJSON or JSON-in-CSV):
-- @"footnote" ::: Json FootnoteSchema@.
data Json (nestedSchema :: [Type])

-- | Sentinel marking an open/gradual schema where undeclared columns remain
-- accessible dynamically without a compile error.
data Open

-- | Completely untyped / schemaless table (used by 'fromAny').
type AnySchema = '[ Open ]

-- | Closed empty schema.
type EmptySchema = '[]

-- | Type-level column name token created via @OverloadedLabels@ (@#price@, @#iex@).
-- Used as the target of schema-evolving combinators (@mask@, @with@, @:=@,
-- @%~@, @.~@, @drop@, @enrich@, @zoom@).
data Label (name :: Symbol) = Label
  deriving (Show, Eq)

instance (KnownSymbol s, s ~ name) => IsLabel s (Label name) where
  {-# INLINE fromLabel #-}
  fromLabel = Label

-- | Extract the runtime 'T.Text' column name of a 'Label'.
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
-- * If @name@ is declared in @s@ as @ty@, enforces @ty ~ a@ (auto-inferring @a@!).
-- * If @Open@ is present in @s@ (e.g. 'AnySchema' or a partial schema), permits
--   any valid column type @a@.
-- * Otherwise raises a readable compile-time 'TypeError'.
type family ResolveCol (name :: Symbol) (s :: [Type]) (a :: Type) :: Constraint where
  ResolveCol name ((name ::: ty) ': _) a = (ty ~ a)
  ResolveCol name (Open ': _)          _ = ()
  ResolveCol name (_ ': rest)          a = ResolveCol name rest a
  ResolveCol name '[]                  _ =
    TypeError
      ( 'Text "Column \"" ':<>: 'Text name ':<>: 'Text "\" is not in the schema."
        ':$$: 'Text "Add (\"" ':<>: 'Text name ':<>: 'Text "\" ::: <Type>) to your schema, or use dyn \"" ':<>: 'Text name ':<>: 'Text "\"."
      )

-- | Add or shadow a column in a schema (preserves trailing 'Open' if present).
type family ExtendSchema (name :: Symbol) (ty :: Type) (s :: [Type]) :: [Type] where
  ExtendSchema name ty ((name ::: _) ': rest) = (name ::: ty) ': rest
  ExtendSchema name ty (Open ': rest)         = (name ::: ty) ': Open ': rest
  ExtendSchema name ty (other ': rest)        = other ': ExtendSchema name ty rest
  ExtendSchema name ty '[]                    = '[ name ::: ty ]

-- | Remove a column from a schema (referencing it downstream becomes a compile error!).
type family DropSchema (name :: Symbol) (s :: [Type]) :: [Type] where
  DropSchema name ((name ::: _) ': rest) = rest
  DropSchema name (other ': rest)        = other ': DropSchema name rest
  DropSchema _    '[]                    = '[]

-- | Append two schemas (inserting new entries before any trailing 'Open').
type family AppendSchema (xs :: [Type]) (ys :: [Type]) :: [Type] where
  AppendSchema '[]             ys = ys
  AppendSchema (Open ': _)     ys = ys
  AppendSchema (x ': xs)       ys = x ': AppendSchema xs ys

-- | Schema produced by an inner join (@enrich@ / @⋈@): extends @left@ with all
-- non-key columns from @right@.
type JoinSchema (key :: Symbol) (left :: [Type]) (right :: [Type]) =
  AppendSchema (DropSchema key right) left

-- | Wrap every non-Maybe column type in a schema with 'Maybe' (for left joins).
type family MaybeWrapSchema (s :: [Type]) :: [Type] where
  MaybeWrapSchema '[]                    = '[]
  MaybeWrapSchema (Open ': rest)         = Open ': MaybeWrapSchema rest
  MaybeWrapSchema ((n ::: Maybe a) ': r) = (n ::: Maybe a) ': MaybeWrapSchema r
  MaybeWrapSchema ((n ::: a) ': r)       = (n ::: Maybe a) ': MaybeWrapSchema r

-- | Schema produced by a left join (@attach@ / @⟕@): extends @left@ with
-- 'Maybe'-wrapped non-key columns from @right@.
type LeftJoinSchema (key :: Symbol) (left :: [Type]) (right :: [Type]) =
  AppendSchema (MaybeWrapSchema (DropSchema key right)) left

-- | Reflect any single-constructor 'Generic' record type into a type-level schema.
type SchemaOf a = GSchemaOf (Rep a)

type family GSchemaOf (f :: Type -> Type) :: [Type] where
  GSchemaOf (D1 _ f)                          = GSchemaOf f
  GSchemaOf (C1 _ f)                          = GSchemaOf f
  GSchemaOf (a :*: b)                         = AppendSchema (GSchemaOf a) (GSchemaOf b)
  GSchemaOf (S1 ('MetaSel ('Just name) _ _ _) (K1 _ ty)) = '[ name ::: ty ]
  GSchemaOf U1                                = '[]

-- | Optional phantom handle for @OverloadedRecordDot@ (@\r -> r.price@).
data RowProxy (s :: [Type]) = RowProxy
  deriving (Show, Eq)

row :: RowProxy s
row = RowProxy

-- | Runtime column kind used when reflecting a schema for 'RefTable' indexing.
data RefColKind
  = RefDoubleK
  | RefInt64K
  | RefTextK
  deriving (Show, Eq)

class ReflectColKind (ty :: Type) where
  reflectColKind :: Proxy ty -> Maybe RefColKind

instance ReflectColKind Double where reflectColKind _ = Just RefDoubleK
instance ReflectColKind Int64  where reflectColKind _ = Just RefInt64K
instance ReflectColKind T.Text where reflectColKind _ = Just RefTextK
instance ReflectColKind Bool   where reflectColKind _ = Nothing
instance ReflectColKind (Maybe a) where reflectColKind _ = Nothing
instance ReflectColKind (Json s)  where reflectColKind _ = Nothing

-- | Reflect a type-level schema into a runtime list of @(colName, RefColKind)@ pairs
-- so @indexCsv \@Instruments #symbol csv@ needs zero manual column lists!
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
    in case reflectColKind (Proxy @ty) of
         Nothing -> rest
         Just k  -> (T.pack (symbolVal (Proxy @name)), k) : rest
