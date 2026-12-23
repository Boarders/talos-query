{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE MagicHash #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE UnboxedSums #-}
{-# LANGUAGE UnboxedTuples #-}

-- | \(O(1)\)-per-row streaming hash-lookup joins — t'RefTable' — and hash-set
-- bitmask membership — t'KeySet', supporting @#col ∈ keySet@.
--
-- Reference tables store immutable UTF-8 'SBS.ShortByteString' keys mapped to
-- dense 0-based row indices alongside columnar payload arrays.
module Talos.Query.Join
  ( -- * Hash-set membership: t'KeySet' for @#col ∈ keySet@
    KeySet(..)
  , indexKeysCsv
  , indexKeysCsvWithOptions
  , indexKeysNdjson
  , keySetFromList
  , probeKeySetMask
    -- * Schema-typed columnar Reference Table: t'RefTable'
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

import Control.DeepSeq (NFData(..))
import Control.Monad.ST (runST)
import Data.Bits (countTrailingZeros, shiftL, (.&.), (.|.))
import qualified Data.ByteString as BS
import qualified Data.ByteString.Short as SBS
import qualified Data.HashMap.Strict as HM
import qualified Data.HashSet as HS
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
import Data.Word (Word8, Word32, Word64)
import GHC.Exts
import GHC.Generics (Generic)
import GHC.Int (Int32(..))
import GHC.TypeLits (KnownSymbol)
import Talos.Query.Batch
  ( BatchFrame(..), BatchSource(..), ColData(..), csvColIndexOf, csvToBatches
  , evalDictText8Mask, evalDictText32Mask, ndjsonToBatches, readColBool
  , readColDouble, readColInt64, readColOptDouble, readColOptInt64
  , readColOptText, readColText
  )
import Talos.Query.Error (QueryError(..))
import Talos.Query.FastCsv (ProjChunk(..), copyAddrToShort#)
import Talos.Query.Mask (Mask(..), maskAnd, maskTest, wordCountFor)
import Talos.Query.Schema
  ( Label(..), RefColKind(..), ReflectSchema(..), labelText )

-- $setup
-- >>> :set -XDataKinds -XOverloadedLabels -XOverloadedStrings -XTypeApplications -XTypeOperators
-- >>> import qualified Data.ByteString as BS
-- >>> import Data.Text (Text)
-- >>> import qualified Data.Vector as V
-- >>> import qualified Data.Vector.Primitive as VP
-- >>> import Talos.Query.Batch (ColData(..), memBatch, readColDouble)
-- >>> import Talos.Query.Join
-- >>> import Talos.Query.Mask (maskToList)
-- >>> import Talos.Query.Schema (type (:::))

--------------------------------------------------------------------------------
-- 1. KeySet (first-class hash set for `#col ∈ keySet` MaskExpr)
--------------------------------------------------------------------------------

-- | Compact raw-UTF-8 hash set of keys for O(1) bitmask membership probes
-- (@#symbol ∈ sp500@ \/ @#symbol \`inSet\` sp500@).
newtype KeySet = KeySet { unKeySet :: HS.HashSet SBS.ShortByteString }
  deriving stock (Show, Eq, Generic)

instance NFData KeySet where
  rnf (KeySet s) = rnf s

-- | Build a t'KeySet' directly from an in-memory list of 'T.Text' keys.
--
-- >>> let ks = keySetFromList ["AAPL", "NVDA"]
-- >>> let bf = memBatch 3 [("sym", ColText (V.fromList ["AAPL", "MSFT", "NVDA"]))]
-- >>> fmap maskToList (probeKeySetMask ks "sym" bf)
-- Right [True,False,True]
keySetFromList :: [T.Text] -> KeySet
keySetFromList = KeySet . HS.fromList . map (SBS.toShort . TE.encodeUtf8)

-- | Index a single key column from a CSV into a t'KeySet' using 'COpts.defaultCsvOptions'.
--
-- >>> indexKeysCsv #sym ("sym,x\nAAPL,1\nNVDA,2\n" :: BS.ByteString) == Right (keySetFromList ["AAPL", "NVDA"])
-- True
indexKeysCsv
  :: KnownSymbol key
  => Label key     -- ^ @lbl@ — key column label
  -> BS.ByteString -- ^ @bs@ — raw CSV input
  -> Either QueryError KeySet
indexKeysCsv = indexKeysCsvWithOptions COpts.defaultCsvOptions

-- | Index a single key column from a CSV into a t'KeySet' with explicit 'COpts.CsvOptions'.
indexKeysCsvWithOptions
  :: KnownSymbol key
  => COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> Label key        -- ^ @lbl@ — key column label
  -> BS.ByteString    -- ^ @bs@ — raw CSV input
  -> Either QueryError KeySet
indexKeysCsvWithOptions opts lbl bs = do
  batches <- csvToBatches opts 1048576 bs
  keyVecs <- mapM (readColText (labelText lbl)) batches
  let !allKeys = V.concat keyVecs
  Right $ KeySet $ V.foldl' (\s t -> HS.insert (SBS.toShort (TE.encodeUtf8 t)) s) HS.empty allKeys

-- | Index a single key column from an NDJSON 'BS.ByteString' into a t'KeySet'.
--
-- >>> indexKeysNdjson #sym ("{\"sym\":\"AAPL\"}\n{\"sym\":\"NVDA\"}\n" :: BS.ByteString) == Right (keySetFromList ["AAPL", "NVDA"])
-- True
indexKeysNdjson
  :: KnownSymbol key
  => Label key     -- ^ @lbl@ — key column label
  -> BS.ByteString -- ^ @bs@ — raw NDJSON input
  -> Either QueryError KeySet
indexKeysNdjson lbl bs = do
  batches <- ndjsonToBatches 1048576 bs
  keyVecs <- mapM (readColText (labelText lbl)) batches
  let !allKeys = V.concat keyVecs
  Right $ KeySet $ V.foldl' (\s t -> HS.insert (SBS.toShort (TE.encodeUtf8 t)) s) HS.empty allKeys

-- | Probe @ks@ against active rows of @bf@ on column @keyCol@, returning a
-- sub-mask of 'bfActive'.
probeKeySetMask
  :: KeySet     -- ^ @ks@ — target key set
  -> T.Text     -- ^ @keyCol@ — text column name to probe
  -> BatchFrame -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
probeKeySetMask (KeySet ks) keyCol bf
  | null (bfJsonPrefix bf) && HM.member keyCol (bfDropped bf) = Left (MissingField keyCol)
  | otherwise =
  case HM.lookup keyCol (bfDerived bf) of
    Just (ColText tv)           -> Right (probeSetTextVec ks (bfActive bf) tv)
    Just (ColDictText codes d)  -> evalDictText32Mask keyCol (\t -> HS.member (SBS.toShort (TE.encodeUtf8 t)) ks) (bfActive bf) codes d
    Just (ColDictText8 codes d) -> evalDictText8Mask  keyCol (\t -> HS.member (SBS.toShort (TE.encodeUtf8 t)) ks) (bfActive bf) codes d
    _ -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup keyCol cols of
        Just (ColText tv)           -> Right (probeSetTextVec ks (bfActive bf) tv)
        Just (ColDictText codes d)  -> evalDictText32Mask keyCol (\t -> HS.member (SBS.toShort (TE.encodeUtf8 t)) ks) (bfActive bf) codes d
        Just (ColDictText8 codes d) -> evalDictText8Mask  keyCol (\t -> HS.member (SBS.toShort (TE.encodeUtf8 t)) ks) (bfActive bf) codes d
        Nothing                     -> Left (MissingField keyCol)
        Just _                      -> Left (TypeMismatch keyCol "Expected Text column")
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup keyCol colMap of
          Nothing -> Left (MissingField keyCol)
          Just slot ->
            let !slotOff   = slot * stride
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
                !emptyHit  = allowMiss && HS.member SBS.empty ks
                !(Mask n activeWs) = bfActive bf
                !nw = VP.length activeWs
            in runST $ do
                 mw <- VPM.replicate nw (0 :: Word64)
                 let goW !wIdx
                       | wIdx >= nw = Right . Mask n <$> VP.unsafeFreeze mw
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
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     !hit <- if isTrue# (s# <# 0#)
                                               then pure emptyHit
                                               else do
                                                 !sbs <- copyAddrToShort# base# s# e#
                                                 pure (HS.member sbs ks)
                                     let !acc' = if hit then hitAcc .|. (1 `shiftL` bit) else hitAcc
                                     goB (w .&. (w - 1)) acc'
                           in goB w0 0
                 goW 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm keyCol
        let !hq# = if hasQ then 1# else 0#
            !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
            !emptyHit  = allowMiss && HS.member SBS.empty ks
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
                                   then
                                     let !acc' = if emptyHit then hitAcc .|. (1 `shiftL` bit) else hitAcc
                                     in goB (w .&. (w - 1)) acc'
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

-- | Column type tag for untyped 'buildRefTableCsv',
-- 'buildRefTableCsvWithOptions', and 'buildRefTableNdjson'.
data RefColType
  = RefDouble
  | RefInt64
  | RefText
  | RefBool
  | RefOptDouble
  | RefOptInt64
  | RefOptText
  deriving stock (Show, Eq, Generic)

instance NFData RefColType

-- | Schema-typed immutable columnar reference table keyed by @key :: Symbol@
-- with payload schema @schema :: [Type]@.
--
-- When duplicate keys appear in the reference input, the last occurrence wins.
--
-- Invariants:
--
-- * \(0 \le \mathrm{rtSize}\).
-- * Every row index \(i\) stored in 'rtIndex' satisfies \(0 \le i < \mathrm{rtSize}\).
-- * Every payload column @col@ in 'rtCols' satisfies
--   \(\mathrm{length}(\mathrm{col}) \ge \mathrm{rtSize}\).
data RefTable (key :: Symbol) (schema :: [Type]) = RefTable
  { rtIndex :: !(HM.HashMap SBS.ShortByteString Int)
    -- ^ Raw UTF-8 key-to-row-index hash table.
  , rtCols  :: !(HM.HashMap T.Text ColData)
    -- ^ Dense columnar payload arrays indexed by row position.
  , rtNames :: ![T.Text]
    -- ^ Ordered non-key payload column names.
  , rtSize  :: !Int
    -- ^ Total number of reference rows.
  } deriving stock (Show, Eq, Generic)

instance NFData (RefTable key schema)

-- | Schema-directed CSV indexer projecting only the columns declared in @schema@.
-- When duplicate keys appear in @bs@, the last occurrence wins.
--
-- >>> type Ref = '["sym" ::: Text, "beta" ::: Double]
-- >>> fmap rtSize (indexCsv @Ref #sym ("sym,beta\nAAPL,1.2\nNVDA,1.8\n" :: BS.ByteString))
-- Right 2
indexCsv
  :: forall schema key. (ReflectSchema schema, KnownSymbol key)
  => Label key     -- ^ @lbl@ — join key column label
  -> BS.ByteString -- ^ @bs@ — raw CSV input
  -> Either QueryError (RefTable key schema)
indexCsv = indexCsvWithOptions COpts.defaultCsvOptions

-- | Schema-directed CSV indexer with explicit 'COpts.CsvOptions'.
-- When duplicate keys appear in @bs@, the last occurrence wins.
indexCsvWithOptions
  :: forall schema key. (ReflectSchema schema, KnownSymbol key)
  => COpts.CsvOptions -- ^ @opts@ — CSV dialect options
  -> Label key        -- ^ @lbl@ — join key column label
  -> BS.ByteString    -- ^ @bs@ — raw CSV input
  -> Either QueryError (RefTable key schema)
indexCsvWithOptions opts lbl bs =
  let !kName = labelText lbl
      !specs = [(n, toRefTy k) | (n, k) <- reflectSchema (Proxy @schema), n /= kName]
  in buildRefTableCsvWithOptions opts bs kName specs

-- | Schema-directed NDJSON indexer projecting only the columns declared in @schema@.
-- When duplicate keys appear in @bs@, the last occurrence wins.
--
-- >>> type Ref = '["sym" ::: Text, "beta" ::: Double]
-- >>> fmap rtSize (indexNdjson @Ref #sym ("{\"sym\":\"AAPL\",\"beta\":1.2}\n{\"sym\":\"NVDA\",\"beta\":1.8}\n" :: BS.ByteString))
-- Right 2
indexNdjson
  :: forall schema key. (ReflectSchema schema, KnownSymbol key)
  => Label key     -- ^ @lbl@ — join key column label
  -> BS.ByteString -- ^ @bs@ — raw NDJSON input
  -> Either QueryError (RefTable key schema)
indexNdjson lbl bs =
  let !kName = labelText lbl
      !specs = [(n, toRefTy k) | (n, k) <- reflectSchema (Proxy @schema), n /= kName]
  in buildRefTableNdjson bs kName specs

toRefTy :: RefColKind -> RefColType
toRefTy RefDoubleK    = RefDouble
toRefTy RefInt64K     = RefInt64
toRefTy RefTextK      = RefText
toRefTy RefBoolK      = RefBool
toRefTy RefOptDoubleK = RefOptDouble
toRefTy RefOptInt64K  = RefOptInt64
toRefTy RefOptTextK   = RefOptText

-- | Dynamic \/ untyped CSV t'RefTable' builder using 'COpts.defaultCsvOptions'.
-- When duplicate keys appear in @bs@, the last occurrence wins.
buildRefTableCsv
  :: BS.ByteString          -- ^ @bs@ — raw CSV input
  -> T.Text                 -- ^ @keyCol@ — key column name
  -> [(T.Text, RefColType)] -- ^ @specs@ — payload @(columnName, type)@ specifications
  -> Either QueryError (RefTable key schema)
buildRefTableCsv = buildRefTableCsvWithOptions COpts.defaultCsvOptions

-- | Dynamic \/ untyped CSV t'RefTable' builder with explicit 'COpts.CsvOptions'.
-- When duplicate keys appear in @bs@, the last occurrence wins.
buildRefTableCsvWithOptions
  :: COpts.CsvOptions       -- ^ @opts@ — CSV dialect options
  -> BS.ByteString          -- ^ @bs@ — raw CSV input
  -> T.Text                 -- ^ @keyCol@ — key column name
  -> [(T.Text, RefColType)] -- ^ @specs@ — payload @(columnName, type)@ specifications
  -> Either QueryError (RefTable key schema)
buildRefTableCsvWithOptions opts bs keyCol specs = do
  batches <- csvToBatches opts 1048576 bs
  buildRefFromBatches batches keyCol specs

-- | Dynamic \/ untyped NDJSON t'RefTable' builder.
-- When duplicate keys appear in @bs@, the last occurrence wins.
buildRefTableNdjson
  :: BS.ByteString          -- ^ @bs@ — raw NDJSON input
  -> T.Text                 -- ^ @keyCol@ — key column name
  -> [(T.Text, RefColType)] -- ^ @specs@ — payload @(columnName, type)@ specifications
  -> Either QueryError (RefTable key schema)
buildRefTableNdjson bs keyCol specs = do
  batches <- ndjsonToBatches 1048576 bs
  buildRefFromBatches batches keyCol specs

concatMasks :: [Mask] -> Mask
concatMasks ms =
  let !total = sum [maskLen m | m <- ms]
      !nw    = wordCountFor total
  in Mask total $ runST $ do
       mw <- VPM.replicate nw (0 :: Word64)
       let goMasks !_ [] = VP.unsafeFreeze mw
           goMasks !off (m@(Mask len _) : rest) = do
             let goBits !i
                   | i >= len = pure ()
                   | otherwise = do
                       if maskTest m i
                         then do
                           let !dst = off + i
                               !wi  = dst `div` 64
                               !bi  = dst `mod` 64
                           !cur <- VPM.unsafeRead mw wi
                           VPM.unsafeWrite mw wi (cur .|. (1 `shiftL` bi))
                         else pure ()
                       goBits (i + 1)
             goBits 0
             goMasks (off + len) rest
       goMasks 0 ms

buildRefFromBatches
  :: [BatchFrame] -> T.Text -> [(T.Text, RefColType)] -> Either QueryError (RefTable key schema)
buildRefFromBatches batches keyCol specs = do
  keyVecs <- mapM (readColText keyCol) batches
  let !allKeys = V.concat keyVecs
      !n       = V.length allKeys
      !idxMap  = V.ifoldl' (\m i k -> HM.insert (SBS.toShort (TE.encodeUtf8 k)) i m) HM.empty allKeys
  colPairs <- mapM (\(cName, cTy) -> do
    cd <- case cTy of
      RefDouble    -> ColDouble . VP.concat <$> mapM (readColDouble cName) batches
      RefInt64     -> ColInt64  . VP.concat <$> mapM (readColInt64  cName) batches
      RefText      -> ColText   . V.concat  <$> mapM (readColText   cName) batches
      RefBool      -> ColBool   . concatMasks <$> mapM (readColBool cName) batches
      RefOptDouble -> do
        ps <- mapM (readColOptDouble cName) batches
        pure (ColOptDouble (VP.concat (map fst ps)) (concatMasks (map snd ps)))
      RefOptInt64  -> do
        ps <- mapM (readColOptInt64 cName) batches
        pure (ColOptInt64 (VP.concat (map fst ps)) (concatMasks (map snd ps)))
      RefOptText   -> ColOptText . V.concat <$> mapM (readColOptText cName) batches
    pure (cName, cd)) specs
  pure (RefTable idxMap (HM.fromList colPairs) (map fst specs) n)

-- | Build an in-memory t'RefTable' directly from a key vector and named payload columns.
-- When duplicate keys appear in @keys@, the last occurrence wins.
--
-- __Preconditions:__
--
-- * For every @(_, col)@ in @cols@, \(\mathrm{length}(\mathrm{col}) \ge \mathrm{V.length}\;\mathrm{keys}\).
buildRefTableCols
  :: V.Vector T.Text     -- ^ @keys@ — join key vector
  -> [(T.Text, ColData)] -- ^ @cols@ — named payload columns
  -> RefTable key schema
buildRefTableCols keys cols =
  let !idxMap = V.ifoldl' (\m i k -> HM.insert (SBS.toShort (TE.encodeUtf8 k)) i m) HM.empty keys
  in RefTable idxMap (HM.fromList cols) (map fst cols) (V.length keys)

--------------------------------------------------------------------------------
-- 3. Batch Probing & Join Application
--------------------------------------------------------------------------------

probeRefIndices :: RefTable key schema -> T.Text -> BatchFrame -> Either QueryError (VP.Vector Int, Mask)
probeRefIndices (RefTable idxMap _ _ _) keyCol bf
  | null (bfJsonPrefix bf) && HM.member keyCol (bfDropped bf) = Left (MissingField keyCol)
  | otherwise =
  case HM.lookup keyCol (bfDerived bf) of
    Just (ColText tv)           -> Right (probeTextVec idxMap (bfActive bf) tv)
    Just (ColDictText codes d)  -> probeDict32Vec keyCol idxMap (bfActive bf) codes d
    Just (ColDictText8 codes d) -> probeDict8Vec  keyCol idxMap (bfActive bf) codes d
    _ -> case bfSource bf of
      MemBatchSource _ cols -> case HM.lookup keyCol cols of
        Just (ColText tv)           -> Right (probeTextVec idxMap (bfActive bf) tv)
        Just (ColDictText codes d)  -> probeDict32Vec keyCol idxMap (bfActive bf) codes d
        Just (ColDictText8 codes d) -> probeDict8Vec  keyCol idxMap (bfActive bf) codes d
        Nothing                     -> Left (MissingField keyCol)
        Just _                      -> Left (TypeMismatch keyCol "Expected Text column")
      CsvProjSource (ProjChunk _ base# colMap starts ends stride _ opts) ->
        case HM.lookup keyCol colMap of
          Nothing -> Left (MissingField keyCol)
          Just slot ->
            let !slotOff   = slot * stride
                !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
                !emptyIdx  = if allowMiss then HM.lookup SBS.empty idxMap else Nothing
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
                                         !s# = int32ToInt# s32#
                                         !e# = int32ToInt# e32#
                                     mRi <- if isTrue# (s# <# 0#)
                                              then pure emptyIdx
                                              else do
                                                !sbs <- copyAddrToShort# base# s# e#
                                                pure (HM.lookup sbs idxMap)
                                     case mRi of
                                       Nothing -> goB (w .&. (w - 1)) hitAcc
                                       Just ri -> do
                                         VPM.unsafeWrite mv idx ri
                                         goB (w .&. (w - 1)) (hitAcc .|. (1 `shiftL` bit))
                           in goB w0 0
                 goW 0
      CsvBatchSource opts (CBuf.PaddedBuffer ba (I# rawLen#) _) (CScan.CsvIndex dOffs _ rowEnds _ hasQ) hm rowIdxs -> do
        I# colIdx# <- csvColIndexOf hm keyCol
        let !hq# = if hasQ then 1# else 0#
            !allowMiss = COpts.csvRaggedRows opts == COpts.AllowMissingColumns
            !emptyIdx  = if allowMiss then HM.lookup SBS.empty idxMap else Nothing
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
                                   then case emptyIdx of
                                     Nothing -> goB (w .&. (w - 1)) hitAcc
                                     Just ri -> do
                                       VPM.unsafeWrite mv idx ri
                                       goB (w .&. (w - 1)) (hitAcc .|. (1 `shiftL` bit))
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

probeDict32Vec
  :: T.Text
  -> HM.HashMap SBS.ShortByteString Int
  -> Mask
  -> VP.Vector Word32
  -> V.Vector T.Text
  -> Either QueryError (VP.Vector Int, Mask)
probeDict32Vec keyCol idxMap (Mask n activeWs) codes dict
  | VP.length codes < n =
      Left (CustomQueryError ("Dictionary code vector shorter than batch in column: " <> keyCol))
  | otherwise =
      let !dLen = V.length dict
          !dictToRef = VP.generate dLen $ \i ->
            case HM.lookup (SBS.toShort (TE.encodeUtf8 (V.unsafeIndex dict i))) idxMap of
              Nothing -> -1 :: Int
              Just ri -> ri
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
                                   !c   = fromIntegral (VP.unsafeIndex codes idx) :: Int
                               if c < 0 || c >= dLen
                                 then pure (Left (CustomQueryError
                                   ("Dictionary code out of bounds in column: " <> keyCol)))
                                 else do
                                   let !ri = VP.unsafeIndex dictToRef c
                                   if ri < 0
                                     then goB (w .&. (w - 1)) hitAcc
                                     else do
                                       VPM.unsafeWrite mv idx ri
                                       goB (w .&. (w - 1)) (hitAcc .|. (1 `shiftL` bit))
                     in goB w0 0
           goW 0

probeDict8Vec
  :: T.Text
  -> HM.HashMap SBS.ShortByteString Int
  -> Mask
  -> VP.Vector Word8
  -> V.Vector T.Text
  -> Either QueryError (VP.Vector Int, Mask)
probeDict8Vec keyCol idxMap (Mask n activeWs) codes dict
  | VP.length codes < n =
      Left (CustomQueryError ("Dictionary code vector shorter than batch in column: " <> keyCol))
  | otherwise =
      let !dLen = min 256 (V.length dict)
          !dictToRef = VP.generate dLen $ \i ->
            case HM.lookup (SBS.toShort (TE.encodeUtf8 (V.unsafeIndex dict i))) idxMap of
              Nothing -> -1 :: Int
              Just ri -> ri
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
                                   !c   = fromIntegral (VP.unsafeIndex codes idx) :: Int
                               if c >= dLen
                                 then pure (Left (CustomQueryError
                                   ("Dictionary code out of bounds in column: " <> keyCol)))
                                 else do
                                   let !ri = VP.unsafeIndex dictToRef c
                                   if ri < 0
                                     then goB (w .&. (w - 1)) hitAcc
                                     else do
                                       VPM.unsafeWrite mv idx ri
                                       goB (w .&. (w - 1)) (hitAcc .|. (1 `shiftL` bit))
                     in goB w0 0
           goW 0

-- | Compute a semi-join bitmask selecting active rows of @bf@ whose @keyCol@
-- exists in @rt@.
--
-- >>> let rt = buildRefTableCols (V.fromList ["AAPL", "NVDA"]) [("beta", ColDouble (VP.fromList [1.2, 1.8]))]
-- >>> let bf = memBatch 3 [("sym", ColText (V.fromList ["AAPL", "MSFT", "NVDA"]))]
-- >>> fmap maskToList (probeSemiMask rt "sym" bf)
-- Right [True,False,True]
probeSemiMask
  :: RefTable key schema -- ^ @rt@ — reference table
  -> T.Text              -- ^ @keyCol@ — left-side text key column name
  -> BatchFrame          -- ^ @bf@ — input batch frame
  -> Either QueryError Mask
probeSemiMask rt keyCol bf = snd <$> probeRefIndices rt keyCol bf

-- | Apply a streaming hash inner join to @bf@, restricting 'bfActive' to
-- matched rows and attaching the mapped payload columns into 'bfDerived'.
applyInnerJoin
  :: RefTable key schema -- ^ @rt@ — reference table
  -> T.Text              -- ^ @keyCol@ — left-side text key column name
  -> [(T.Text, T.Text)]  -- ^ @colMap@ — @(sourceCol, targetCol)@ attachment list
  -> BatchFrame          -- ^ @bf@ — input batch frame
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
    , bfMemo    = Nothing
    }

-- | Apply a streaming hash left outer join to @bf@, preserving all active rows
-- and attaching payload columns into 'bfDerived' (@Double@, @Int64@, and 'T.Text'
-- columns become 'Maybe'-wrapped; @Bool@ columns are intersected with the hit
-- mask; @Word8@\/@Word32@ columns are zero-filled on unmatched rows).
applyLeftJoin
  :: RefTable key schema -- ^ @rt@ — reference table
  -> T.Text              -- ^ @keyCol@ — left-side text key column name
  -> [(T.Text, T.Text)]  -- ^ @colMap@ — @(sourceCol, targetCol)@ attachment list
  -> BatchFrame          -- ^ @bf@ — input batch frame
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

gatherMask :: Int -> VP.Vector Int -> Mask -> Mask
gatherMask n refIdxs srcM =
  let !nw = wordCountFor n
  in Mask n $ VP.generate nw $ \wIdx ->
       let !base = wIdx `shiftL` 6
           !lim  = min 64 (n - base)
           go !bit !acc
             | bit >= lim = acc
             | otherwise  =
                 let !ri = VP.unsafeIndex refIdxs (base + bit)
                     !acc' = if ri >= 0 && maskTest srcM ri
                               then acc .|. (1 `shiftL` bit)
                               else acc
                 in go (bit + 1) acc'
       in go 0 0

gatherInner :: Int -> VP.Vector Int -> ColData -> ColData
gatherInner n refIdxs cd = case cd of
  ColDouble src -> ColDouble $ VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0.0
  ColInt64 src -> ColInt64 $ VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0
  ColWord8 src -> ColWord8 $ VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0
  ColWord32 src -> ColWord32 $ VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0
  ColText src -> ColText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then V.unsafeIndex src ri else T.empty
  ColDictText codes dict -> ColText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i
    in if ri >= 0
         then let !c = fromIntegral (VP.unsafeIndex codes ri) :: Int
              in if c >= 0 && c < V.length dict then V.unsafeIndex dict c else T.empty
         else T.empty
  ColDictText8 codes dict -> ColText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i
    in if ri >= 0
         then let !c = fromIntegral (VP.unsafeIndex codes ri) :: Int
              in if c < V.length dict then V.unsafeIndex dict c else T.empty
         else T.empty
  ColBool srcM -> ColBool (gatherMask n refIdxs srcM)
  ColOptDouble src srcM -> ColOptDouble
    (VP.generate n $ \i -> let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0.0)
    (gatherMask n refIdxs srcM)
  ColOptInt64 src srcM -> ColOptInt64
    (VP.generate n $ \i -> let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0)
    (gatherMask n refIdxs srcM)
  ColOptText src -> ColOptText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then V.unsafeIndex src ri else Nothing

gatherLeft :: Int -> VP.Vector Int -> Mask -> ColData -> ColData
gatherLeft n refIdxs hitMask cd = case cd of
  ColDouble src -> ColOptDouble (VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0.0) hitMask
  ColInt64 src -> ColOptInt64 (VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0) hitMask
  ColWord8 src -> ColWord8 $ VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0
  ColWord32 src -> ColWord32 $ VP.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0
  ColText src -> ColOptText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then Just (V.unsafeIndex src ri) else Nothing
  ColDictText codes dict -> ColOptText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i
    in if ri >= 0
         then let !c = fromIntegral (VP.unsafeIndex codes ri) :: Int
              in if c >= 0 && c < V.length dict then Just (V.unsafeIndex dict c) else Just T.empty
         else Nothing
  ColDictText8 codes dict -> ColOptText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i
    in if ri >= 0
         then let !c = fromIntegral (VP.unsafeIndex codes ri) :: Int
              in if c < V.length dict then Just (V.unsafeIndex dict c) else Just T.empty
         else Nothing
  ColBool srcM -> ColBool (maskAnd hitMask (gatherMask n refIdxs srcM))
  ColOptDouble src srcM -> ColOptDouble
    (VP.generate n $ \i -> let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0.0)
    (maskAnd hitMask (gatherMask n refIdxs srcM))
  ColOptInt64 src srcM -> ColOptInt64
    (VP.generate n $ \i -> let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then VP.unsafeIndex src ri else 0)
    (maskAnd hitMask (gatherMask n refIdxs srcM))
  ColOptText src -> ColOptText $ V.generate n $ \i ->
    let !ri = VP.unsafeIndex refIdxs i in if ri >= 0 then V.unsafeIndex src ri else Nothing
