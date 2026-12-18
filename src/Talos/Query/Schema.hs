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
-- Supports a smooth spectrum from completely untyped exploration to
-- compile-time checked schemas with @OverloadedRecordDot@ (@r.price@):
--
-- * **Untyped (@EmptySchema = '[]@)**: access columns dynamically via
--   @OverloadedLabels@ (@#price@) or @r .@ "price"@.
-- * **Partially typed (@PartialSchema@)**: declare the columns you care about
--   (@type Trades = '[ "exchange" ::: Text, "price" ::: Double, "qty" ::: Int64 ]@)
--   so @r.price@ infers @Double@ and typos fail at compile time, while any
--   extra undeclared columns remain accessible via @r .@ "extra"@!
-- * **Derived from existing records**: @SchemaOf Trade@ reflects a @Generic@
--   record straight into a type-level schema.
module Talos.Query.Schema
  ( -- * Type-level schema entries & lookup
    type (:::)
  , EmptySchema
  , LookupCol
  , ExtendSchema
  , DropSchema
  , SchemaOf
  , GSchemaOf
    -- * Row proxy for @OverloadedRecordDot@ (@r.price@, @r.exchange@)
  , RowProxy(..)
  , row
  ) where

import Data.Kind (Type)
import GHC.Generics
import GHC.TypeLits (ErrorMessage(..), Symbol, TypeError)

-- | A named, typed column in a table schema: @"price" ::: Double@.
data (name :: Symbol) ::: (ty :: Type)
infixr 6 :::

-- | Completely dynamic / untyped schema.
type EmptySchema = '[]

-- | Type-level column lookup with a readable custom GHC type error on typos.
type family LookupCol (name :: Symbol) (s :: [Type]) :: Type where
  LookupCol name ((name ::: ty) ': _) = ty
  LookupCol name (_ ': rest)          = LookupCol name rest
  LookupCol name '[] =
    TypeError
      ( 'Text "Column \"" ':<>: 'Text name ':<>: 'Text "\" is not in the schema."
        ':$$: 'Text "Either add (\"" ':<>: 'Text name ':<>: 'Text "\" ::: <Type>) to your schema,"
        ':$$: 'Text "or use the dynamic escape hatch: dyn @<Type> \"" ':<>: 'Text name ':<>: 'Text "\""
      )

-- | Add or shadow a column in a type-level schema (used by @withCol@ / @scanCol@).
type family ExtendSchema (name :: Symbol) (ty :: Type) (s :: [Type]) :: [Type] where
  ExtendSchema name ty ((name ::: _) ': rest) = (name ::: ty) ': rest
  ExtendSchema name ty (other ': rest)        = other ': ExtendSchema name ty rest
  ExtendSchema name ty '[]                    = '[ name ::: ty ]

-- | Remove a column from a type-level schema (used by @dropCol@).
type family DropSchema (name :: Symbol) (s :: [Type]) :: [Type] where
  DropSchema name ((name ::: _) ': rest) = rest
  DropSchema name (other ': rest)        = other ': DropSchema name rest
  DropSchema _    '[]                    = '[]

-- | Reflect any single-constructor 'Generic' record type into a type-level schema!
type SchemaOf a = GSchemaOf (Rep a)

type family GSchemaOf (f :: Type -> Type) :: [Type] where
  GSchemaOf (D1 _ f)                          = GSchemaOf f
  GSchemaOf (C1 _ f)                          = GSchemaOf f
  GSchemaOf (a :*: b)                         = AppendSchema (GSchemaOf a) (GSchemaOf b)
  GSchemaOf (S1 ('MetaSel ('Just name) _ _ _) (K1 _ ty)) = '[ name ::: ty ]
  GSchemaOf U1                                = '[]

type family AppendSchema (xs :: [Type]) (ys :: [Type]) :: [Type] where
  AppendSchema '[] ys       = ys
  AppendSchema (x ': xs) ys = x ': AppendSchema xs ys

-- | Phantom handle passed to query lambdas enabling @OverloadedRecordDot@
-- (@\r -> r.exchange .== "IEX" .& r.qty .>= 8000@) with zero runtime cost.
data RowProxy (s :: [Type]) = RowProxy
  deriving (Show, Eq)

-- | Convenience alias for 'RowProxy'.
row :: RowProxy s
row = RowProxy
