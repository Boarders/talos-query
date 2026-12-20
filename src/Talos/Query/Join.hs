{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE UnboxedSums #-}
{-# LANGUAGE UnboxedTuples #-}

-- | O(1)-per-row streaming hash-lookup joins ('RefTable') and first-class
-- hash-set bitmask membership ('KeySet', powering @#symbol ∈ sp500@).
--
-- == Example: The Library of Babel Catalog Enrichment
--
-- @
-- type Catalog = '[ "hex_id" ::: Text, "shelf" ::: Text, "coherent" ::: Double ]
--
-- catalog <- indexCsv \@Catalog #hex_id catalogCsv
--
-- -- Inner join (Prism): keep only cataloged hexagons and bring #shelf & #coherent into scope!
-- from \@BabelStream
--   ≫ (#hex_id ⋈ catalog)
--   ≫ by #shelf (count &&& mean #coherent)
-- @
module Talos.Query.Join
  ( -- * Hash-set membership ('KeySet' for @#col ∈ keySet@)
    KeySet(..)
  , indexKeysCsv
  , indexKeysCsvWithOptions
  , indexKeysNdjson
  , keySetFromList
  , probeKeySetMask
    -- * Schema-typed columnar Reference Table ('RefTable')
  , RefColType(..)
  , RefTable(..)
  , indexCsv
  , indexCsvWithOptions
  , indexNdjson
  , buildRefTableCsv
  , buildRefTableCsvWithOptions
  , buildRefTableNdjson
  , buildRefTableCols
    -- * Batch probing & join application
  , probeSemiMask
  , applyInnerJoin
  , applyLeftJoin
  ) where

import Control.Monad.ST (runST)
import Data.Bits (countTrailingZeros, shiftL, (.&.), (.|.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Short as SBS
import qualified Data.HashMap.Strict as HM
import qualified Data.HashSet as HS
import Data.Int (Int32, Int64)
import Data.Kind (Type)
import Data.Proxy (Proxy(..))
import qualified Data.Talos.Csv.Internal.Buffer as CBuf
import Data.Talos.Csv.Internal.Field (decodeFieldText#)
import qualified Data.Talos.Csv.Internal.Scan as CScan
import qualified Data.Talos.Csv.OnDemand as COD
import qualified Data.Talos.Csv.Options as COpts
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import qualified Data.Vector.Primitive.Mutable as VPM
import Data.Word (Word64)
import GHC.Exts
import GHC.Int (Int32(..))
import GHC.TypeLits (KnownSymbol, Symbol, symbolVal)
import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(..), ColData(..), csvColIndexOf, csvToBatches
  , ndjsonToBatches, readColDouble, readColInt64, readColText
  )
import Talos.Query.Error (QueryError(..))
import Talos.Query.FastCsv (ProjChunk(..), copyAddrToShort#)
import Talos.Query.Mask (Mask(..))
import Talos.Query.Schema
  ( Label(..), RefColKind(..), ReflectSchema(..), labelText )

--------------------------------------------------------------------------------
-- 1. KeySet (first-class hash set for `#col ∈ keySet` MaskExpr)
--------------------------------------------------------------------------------

-- | Compact raw-UTF-8 hash set of keys for O(1) bitmask membership probes
-- (@#symbol ∈ sp500@ / @#symbol \`inSet\` sp500@).
newtype KeySet = KeySet { unKeySet :: HS.HashSet SBS.ShortByteString }
  deriving (Show, Eq)

-- | Build a 'KeySet' directly from an in-memory list of 'T.Text' keys.
keySetFromList :: [T.Text] -> KeySet
keySetFromList = KeySet . HS.fromList . map (SBS.toShort . TE.encodeUtf8)

-- | Index a single key column from a CSV into a 'KeySet'.
indexKeysCsv :: KnownSymbol key => Label key -> BS.ByteString -> Either QueryError KeySet
indexKeysCsv = indexKeysCsvWithOptions COpts.defaultCsvOptions

-- | Index a single key column from a CSV with explicit 'COpts.CsvOptions'.
indexKeysCsvWithOptions
  :: KnownSymbol key
  => COpts.CsvOptions -> Label key -> BS.ByteString -> Either QueryError KeySet
indexKeysCsvWithOptions opts lbl bs = do
  batches <- csvToBatches opts 1048576 bs
  keyVecs <- mapM (readColText (labelText lbl)) batches
  let !allKeys = V.concat keyVecs
  Right $ KeySet $ V.foldl' (\s t -> HS.insert (SBS.toShort (TE.encodeUtf8 t)) s) HS.empty allKeys

-- | Index a single key column from an NDJSON 'BS.ByteString' into a 'KeySet'.
indexKeysNdjson :: KnownSymbol key => Label key -> BS.ByteString -> Either QueryError KeySet
indexKeysNdjson lbl bs = do
  batches <- ndjsonToBatches 1048576 bs
  keyVecs <- mapM (readColText (labelText lbl)) batches
  let !allKeys = V.concat keyVecs
  Right $ KeySet $ V.foldl' (\s t -> HS.insert (SBS.toShort (TE.encodeUtf8 t)) s) HS.empty allKeys

-- | Probe a 'KeySet' against active rows of a 'BatchFrame', returning a 512-byte 'Mask'.
probeKeySetMask :: KeySet -> T.Text -> BatchFrame -> Either QueryError Mask
probeKeySetMask (KeySet ks) keyCol bf =
  case HM.lookup keyCol (bfDerived bf) of
    Just (ColText tv) -> Right (probeSetTextVec ks (bfActive bf) tv)
    _ -> case bfSource bf of
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm keyCol
        let !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        runST $ do
          mw <- VPM.replicate nw (0 :: Word64)
          let goW !wIdx
                | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
                | otherwise =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w !hitAcc
                          | w == 0 = do
                              VPM.unsafeWrite mw wIdx hitAcc
                              goW (wIdx + 1)
                          | otherwise =
                              let !bit = countTrailingZeros w
                                  !idx = base + bit
                                  !(I# r#) = VP.unsafeIndex rowIdxs idx
                                  !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                              in if isTrue# (colIdx# >=# nC#)
                                   then goB (w .&. (w - 1)) hitAcc
                                   else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                        in case decodeFieldText# ba s# e# hq# opts of
                                             (# err | #) -> pure (Left (CsvSourceError err))
                                             (# | kt #)  ->
                                               let !acc' = if HS.member (SBS.toShort (TE.encodeUtf8 kt)) ks
                                                             then hitAcc .|. (1 `shiftL` bit)
                                                             else hitAcc
                                               in goB (w .&. (w - 1)) acc'
                    in goB w0 0
          goW 0
      _ -> do
        tv <- readColText keyCol bf
        Right (probeSetTextVec ks (bfActive bf) tv)

probeSetTextVec :: HS.HashSet SBS.ShortByteString -> Mask -> V.Vector T.Text -> Mask
probeSetTextVec ks (Mask n activeWs) tv =
  Mask n $ VP.generate (VP.length activeWs) $ \wIdx ->
    let !base = wIdx `shiftL` 6
        !w0   = VP.unsafeIndex activeWs wIdx
        go !w !acc
          | w == 0    = acc
          | otherwise =
              let !bit = countTrailingZeros w
                  !kt  = V.unsafeIndex tv (base + bit)
                  !acc' = if HS.member (SBS.toShort (TE.encodeUtf8 kt)) ks
                            then acc .|. (1 `shiftL` bit)
                            else acc
              in go (w .&. (w - 1)) acc'
    in go w0 0

--------------------------------------------------------------------------------
-- 2. Schema-Typed Columnar Reference Table ('RefTable key schema')
--------------------------------------------------------------------------------

-- | Column type tag for untyped 'buildRefTableCsv'.
data RefColType
  = RefDouble
  | RefInt64
  | RefText
  deriving (Show, Eq)

-- | Schema-typed immutable columnar reference table keyed by @key :: Symbol@
-- with payload schema @schema :: [Type]@.
data RefTable (key :: Symbol) (schema :: [Type]) = RefTable
  { rtIndex :: !(HM.HashMap SBS.ShortByteString Int)
  , rtCols  :: !(HM.HashMap T.Text ColData)
  , rtNames :: ![T.Text] -- ^ ordered non-key column names
  , rtSize  :: !Int
  } deriving (Show, Eq)

-- | Schema-directed CSV indexer: automatically projects and indexes ONLY the
-- columns declared in @schema@, skipping every other column of the reference CSV!
--
-- @
-- type Instruments = '[ "symbol" ::: Text, "sector" ::: Text, "beta" ::: Double ]
-- insts <- indexCsv \@Instruments #symbol instrumentsCsv
-- @
indexCsv
  :: forall schema key. (ReflectSchema schema, KnownSymbol key)
  => Label key -> BS.ByteString -> Either QueryError (RefTable key schema)
indexCsv = indexCsvWithOptions COpts.defaultCsvOptions

indexCsvWithOptions
  :: forall schema key. (ReflectSchema schema, KnownSymbol key)
  => COpts.CsvOptions -> Label key -> BS.ByteString -> Either QueryError (RefTable key schema)
indexCsvWithOptions opts lbl bs =
  let !kName = labelText lbl
      !specs = [(n, toRefTy k) | (n, k) <- reflectSchema (Proxy @schema), n /= kName]
  in buildRefTableCsvWithOptions opts bs kName specs

-- | Schema-directed NDJSON indexer.
indexNdjson
  :: forall schema key. (ReflectSchema schema, KnownSymbol key)
  => Label key -> BS.ByteString -> Either QueryError (RefTable key schema)
indexNdjson lbl bs =
  let !kName = labelText lbl
      !specs = [(n, toRefTy k) | (n, k) <- reflectSchema (Proxy @schema), n /= kName]
  in buildRefTableNdjson bs kName specs

toRefTy :: RefColKind -> RefColType
toRefTy RefDoubleK = RefDouble
toRefTy RefInt64K  = RefInt64
toRefTy RefTextK   = RefText

-- | Dynamic / untyped CSV 'RefTable' builder.
buildRefTableCsv
  :: BS.ByteString -> T.Text -> [(T.Text, RefColType)] -> Either QueryError (RefTable key schema)
buildRefTableCsv = buildRefTableCsvWithOptions COpts.defaultCsvOptions

buildRefTableCsvWithOptions
  :: COpts.CsvOptions -> BS.ByteString -> T.Text -> [(T.Text, RefColType)] -> Either QueryError (RefTable key schema)
buildRefTableCsvWithOptions opts bs keyCol specs = do
  batches <- csvToBatches opts 1048576 bs
  buildRefFromBatches batches keyCol specs

buildRefTableNdjson
  :: BS.ByteString -> T.Text -> [(T.Text, RefColType)] -> Either QueryError (RefTable key schema)
buildRefTableNdjson bs keyCol specs = do
  batches <- ndjsonToBatches 1048576 bs
  buildRefFromBatches batches keyCol specs

buildRefFromBatches
  :: [BatchFrame] -> T.Text -> [(T.Text, RefColType)] -> Either QueryError (RefTable key schema)
buildRefFromBatches batches keyCol specs = do
  keyVecs <- mapM (readColText keyCol) batches
  let !allKeys = V.concat keyVecs
      !n       = V.length allKeys
      !idxMap  = V.ifoldl' (\m i k -> HM.insert (SBS.toShort (TE.encodeUtf8 k)) i m) HM.empty allKeys
  colPairs <- mapM (\(cName, cTy) -> do
    cd <- case cTy of
      RefDouble -> ColDouble . VP.concat <$> mapM (readColDouble cName) batches
      RefInt64  -> ColInt64  . VP.concat <$> mapM (readColInt64  cName) batches
      RefText   -> ColText   . V.concat  <$> mapM (readColText   cName) batches
    pure (cName, cd)) specs
  pure (RefTable idxMap (HM.fromList colPairs) (map fst specs) n)

buildRefTableCols :: V.Vector T.Text -> [(T.Text, ColData)] -> RefTable key schema
buildRefTableCols keys cols =
  let !idxMap = V.ifoldl' (\m i k -> HM.insert (SBS.toShort (TE.encodeUtf8 k)) i m) HM.empty keys
  in RefTable idxMap (HM.fromList cols) (map fst cols) (V.length keys)

--------------------------------------------------------------------------------
-- 3. Batch Probing & Join Application
--------------------------------------------------------------------------------

probeRefIndices :: RefTable key schema -> T.Text -> BatchFrame -> Either QueryError (VP.Vector Int, Mask)
probeRefIndices (RefTable idxMap _ _ _) keyCol bf =
  case HM.lookup keyCol (bfDerived bf) of
    Just (ColText tv) -> Right (probeTextVec idxMap (bfActive bf) tv)
    _ -> case bfSource bf of
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _) ->
        case HM.lookup keyCol colMap of
          Nothing -> Left (MissingField keyCol)
          Just slot ->
            let !slotOff = slot * stride
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mv <- VPM.replicate n (-1 :: Int)
                 mw <- VPM.replicate nw (0 :: Word64)
                 let goW !wIdx
                       | wIdx >= nw = do
                           v  <- VP.unsafeFreeze mv
                           ws <- VP.unsafeFreeze mw
                           pure (Right (v, Mask n ws))
                       | otherwise =
                           let !base = wIdx `shiftL` 6
                               !w0   = VP.unsafeIndex activeWs wIdx
                               goB !w !hitAcc
                                 | w == 0 = VPM.unsafeWrite mw wIdx hitAcc >> goW (wIdx + 1)
                                 | otherwise = do
                                     let !bit = countTrailingZeros w
                                         !idx = base + bit
                                         !off = slotOff + idx
                                         !(I32# s32#) = VP.unsafeIndex starts off
                                         !(I32# e32#) = VP.unsafeIndex ends   off
                                     !sbs <- copyAddrToShort# base# (int32ToInt# s32#) (int32ToInt# e32#)
                                     case HM.lookup sbs idxMap of
                                       Nothing -> goB (w .&. (w - 1)) hitAcc
                                       Just ri -> do
                                         VPM.unsafeWrite mv idx ri
                                         goB (w .&. (w - 1)) (hitAcc .|. (1 `shiftL` bit))
                           in goB w0 0
                 goW 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm keyCol
        let !hq# = if hasQ then 1# else 0#
            !(Mask n activeWs) = bfActive bf
            !nw = VP.length activeWs
        runST $ do
          mv <- VPM.replicate n (-1 :: Int)
          mw <- VPM.replicate nw (0 :: Word64)
          let goW !wIdx
                | wIdx >= nw = do
                    v <- VP.unsafeFreeze mv
                    ws <- VP.unsafeFreeze mw
                    pure (Right (v, Mask n ws))
                | otherwise =
                    let !base = wIdx `shiftL` 6
                        !w0   = VP.unsafeIndex activeWs wIdx
                        goB !w !hitAcc
                          | w == 0 = do
                              VPM.unsafeWrite mw wIdx hitAcc
                              goW (wIdx + 1)
                          | otherwise =
                              let !bit = countTrailingZeros w
                                  !idx = base + bit
                                  !(I# r#) = VP.unsafeIndex rowIdxs idx
                                  !(# dS#, nC# #) = COD.rowBounds# rowEnds r#
                              in if isTrue# (colIdx# >=# nC#)
                                   then goB (w .&. (w - 1)) hitAcc
                                   else let !(# s#, e# #) = COD.colSlice# ba dOffs dS# nC# rawLen# colIdx#
                                        in case decodeFieldText# ba s# e# hq# opts of
                                             (# err | #) -> pure (Left (CsvSourceError err))
                                             (# | kt #)  ->
                                               case HM.lookup (SBS.toShort (TE.encodeUtf8 kt)) idxMap of
                                                 Nothing -> goB (w .&. (w - 1)) hitAcc
                                                 Just ri -> do
                                                   VPM.unsafeWrite mv idx ri
                                                   goB (w .&. (w - 1)) (hitAcc .|. (1 `shiftL` bit))
                    in goB w0 0
          goW 0
      _ -> do
        tv <- readColText keyCol bf
        Right (probeTextVec idxMap (bfActive bf) tv)

probeTextVec :: HM.HashMap SBS.ShortByteString Int -> Mask -> V.Vector T.Text -> (VP.Vector Int, Mask)
probeTextVec idxMap (Mask n activeWs) tv = runST $ do
  let !nw = VP.length activeWs
  mv <- VPM.replicate n (-1 :: Int)
  mw <- VPM.replicate nw (0 :: Word64)
  let goW !wIdx
        | wIdx >= nw = do
            v <- VP.unsafeFreeze mv
            ws <- VP.unsafeFreeze mw
            pure (v, Mask n ws)
        | otherwise =
            let !base = wIdx `shiftL` 6
                !w0   = VP.unsafeIndex activeWs wIdx
                goB !w !hitAcc
                  | w == 0 = do
                      VPM.unsafeWrite mw wIdx hitAcc
                      goW (wIdx + 1)
                  | otherwise =
                      let !bit = countTrailingZeros w
                          !idx = base + bit
                          !kt  = V.unsafeIndex tv idx
                      in case HM.lookup (SBS.toShort (TE.encodeUtf8 kt)) idxMap of
                           Nothing -> goB (w .&. (w - 1)) hitAcc
                           Just ri -> do
                             VPM.unsafeWrite mv idx ri
                             goB (w .&. (w - 1)) (hitAcc .|. (1 `shiftL` bit))
            in goB w0 0
  goW 0

probeSemiMask :: RefTable key schema -> T.Text -> BatchFrame -> Either QueryError Mask
probeSemiMask rt keyCol bf = snd <$> probeRefIndices rt keyCol bf

applyInnerJoin
  :: RefTable key schema
  -> T.Text
  -> [(T.Text, T.Text)]
  -> BatchFrame
  -> Either QueryError BatchFrame
applyInnerJoin rt keyCol colMap bf = do
  (refIdxs, hitMask) <- probeRefIndices rt keyCol bf
  let !n = bfLen bf
  attached <- mapM (\(srcCol, dstCol) ->
    case HM.lookup srcCol (rtCols rt) of
      Nothing -> Left (JoinError ("Join column not found in RefTable: " <> srcCol))
      Just cd -> Right (dstCol, gatherInner n refIdxs cd)) colMap
  Right bf
    { bfActive  = hitMask
    , bfDerived = foldr (uncurry HM.insert) (bfDerived bf) attached
    }

applyLeftJoin
  :: RefTable key schema
  -> T.Text
  -> [(T.Text, T.Text)]
  -> BatchFrame
  -> Either QueryError BatchFrame
applyLeftJoin rt keyCol colMap bf = do
  (refIdxs, hitMask) <- probeRefIndices rt keyCol bf
  let !n = bfLen bf
  attached <- mapM (\(srcCol, dstCol) ->
    case HM.lookup srcCol (rtCols rt) of
      Nothing -> Left (JoinError ("Join column not found in RefTable: " <> srcCol))
      Just cd -> Right (dstCol, gatherLeft n refIdxs hitMask cd)) colMap
  Right bf
    { bfDerived = foldr (uncurry HM.insert) (bfDerived bf) attached
    }

gatherInner :: Int -> VP.Vector Int -> ColData -> ColData
gatherInner n refIdxs cd = case cd of
  ColDouble src -> ColDouble $ VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0.0
  ColInt64 src -> ColInt64 $ VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0
  ColText src -> ColText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then V.unsafeIndex src ri else T.empty
  other -> other

gatherLeft :: Int -> VP.Vector Int -> Mask -> ColData -> ColData
gatherLeft n refIdxs hitMask cd = case cd of
  ColDouble src -> ColOptDouble (VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0.0) hitMask
  ColInt64 src -> ColOptInt64 (VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0) hitMask
  ColText src -> ColOptText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then Just (V.unsafeIndex src ri) else Nothing
  other -> other
