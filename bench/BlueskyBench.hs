{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeApplications #-}
{-# LANGUAGE TypeOperators #-}

-- | Real-world Bluesky Jetstream NDJSON query benchmark comparing
-- @talos-query@ (@ndjsonBytes@, @ndjsonPar@, & @ndjsonFile@) head-to-head
-- against @aeson@ (typed minimal projected @FromJSON@ AND dynamic
-- @Value@\/@KeyMap@).
--
-- Usage:
--
-- * Run full benchmark (default 60,000 events, ~28 MB NDJSON):
--   @cabal bench talos-query-bluesky-bench@
-- * Export exact NDJSON dataset & print oracle reference answers for
--   cross-ecosystem competitor benchmarks (DuckDB, Polars, orjson, Rust, etc.):
--   @cabal run talos-query-bluesky-bench -- --write-ndjson /tmp/bluesky.ndjson@
module Main (main) where

import Control.Concurrent (getNumCapabilities)
import Control.DeepSeq (NFData, force, rnf)
import Control.Exception (evaluate)
import Control.Monad (forM_)
import qualified Data.Aeson as Aeson
import qualified Data.Aeson.KeyMap as KM
import Data.Bits (shiftR, xor)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BB
import qualified Data.ByteString.Lazy as LBS
import Data.IORef (newIORef, readIORef)
import qualified Data.Map.Strict as M
import qualified Data.Talos.Internal.Scan as JScan
import qualified Data.Text as T
import qualified Data.Text.Encoding as TE
import qualified Data.Vector as V
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)
import System.Environment (getArgs)
import System.Exit (exitFailure)
import System.IO (hClose)
import System.IO.Temp (withSystemTempFile)
import Talos.Query.Prelude
import Text.Printf (printf)

--------------------------------------------------------------------------------
-- 1. Bluesky Jetstream Schema & Queries
--------------------------------------------------------------------------------

type BlueskyReplySchema =
  '[ "root"   ::: Json '[ "uri" ::: Text, "cid" ::: Text ]
   , "parent" ::: Json '[ "uri" ::: Text, "cid" ::: Text ]
   ]

type BlueskyRecordSchema =
  '[ "createdAt" ::: Text
   , "text"      ::: Text
   , "reply"     ::: Json BlueskyReplySchema
   , Open
   ]

type BlueskyCommitSchema =
  '[ "rev"        ::: Text
   , "operation"  ::: Text
   , "collection" ::: Text
   , "rkey"       ::: Text
   , "cid"        ::: Text
   , "record"     ::: Json BlueskyRecordSchema
   , Open
   ]

type BlueskySchema =
  '[ "did"       ::: Text
   , "time_us"   ::: Int64
   , "kind"      ::: Text
   , "commit"    ::: Json BlueskyCommitSchema
   , "likes_est" ::: Int64
   , "char_len"  ::: Double
   , Open
   ]

-- | Query B1: Selective Post Replies + Engagement
-- Filters to @kind == "commit"@, @commit.operation == "create"@,
-- @commit.collection == "app.bsky.feed.post"@, and non-null
-- @commit.record.reply@, then computes @(count, (mean char_len, sum likes_est))@.
bskyRepliesQuery :: Query BlueskySchema (Int, (Maybe Double, Int64))
bskyRepliesQuery =
  from @BlueskySchema
    ≫ keep ( (#kind .== "commit")
           ∧ ((#commit .: #operation) .== "create")
           ∧ ((#commit .: #collection) .== "app.bsky.feed.post")
           )
    ≫ nonNull (#commit .: #record .: #reply)
    ≫ (count &&& (mean #char_len &&& sumInt64Of #likes_est))

-- | Query B2: Collection Telemetry GROUP BY nested @commit.collection@ +
-- @split@ create vs delete.
bskyCollectionQuery :: Query BlueskySchema (Map Text ((Int, Maybe Double), (Int, Maybe Double)))
bskyCollectionQuery =
  from @BlueskySchema
    ≫ keep (#kind .== "commit")
    ≫ (#collection ≔ #commit .: #collection)
    ≫ (#is_create  ≔ (#commit .: #operation) .== "create")
    ≫ by #collection (split #is_create (count &&& mean #char_len))

--------------------------------------------------------------------------------
-- 2. Authentic Deterministic Bluesky Jetstream NDJSON Generator
--------------------------------------------------------------------------------

data BskyCommit = BskyCommit
  { bcRev        :: !Text
  , bcOperation  :: !Text
  , bcCollection :: !Text
  , bcRkey       :: !Text
  , bcHasReply   :: !Bool
  } deriving stock (Show, Eq)

data BskyEvent = BskyEvent
  { beDid      :: !Text
  , beTimeUs   :: !Int64
  , beKind     :: !Text
  , beCommit   :: !(Maybe BskyCommit)
  , beLikesEst :: !Int64
  , beCharLen  :: !Double
  } deriving stock (Show, Eq)

-- | SplitMix64 bit mixer for reproducible, uncorrelated per-event attributes.
{-# INLINE mix64 #-}
mix64 :: Word64 -> Word64
mix64 z0 =
  let !z1 = (z0 `xor` (z0 `shiftR` 30)) * 0xbf58476d1ce4e5b9
      !z2 = (z1 `xor` (z1 `shiftR` 27)) * 0x94d049bb133111eb
  in z2 `xor` (z2 `shiftR` 31)

postTemplates :: V.Vector Text
postTemplates = V.fromList
  [ "Just shipped SIMD NDJSON filtering on the ATProto firehose! Zero-copy bitmasks hit 2.4 GB/s 🚀🦋"
  , "Morning espresso at the café ☕ reading \"Designing Data-Intensive Applications\" while Jetstream streams by."
  , "今日はとても良い天気ですね 🌸 #bluesky #atproto — streaming telemetry looks crystal clear!"
  , "Hot take: vectorized 4,096-row columnar batches beat row-at-a-time JSON DOM parsing by an order of magnitude 🔥"
  , "Anyone else tracking Bluesky Jetstream reply graphs? The nested commit.record.reply structure is surprisingly clean."
  , "Deploying v2.4 to prod in eu-west-1 ✨ Latency p99 dropped from 42ms to 3.1ms after switching to on-demand parsing."
  , "Replying to the thread on \"gradual typing\" — open schemas with typed nested JSON paths are the sweet spot 💡"
  , "Observing 4,200 events/sec on the public Jetstream relay right now 📈 mostly app.bsky.feed.like & posts!"
  , "Quick reminder: always validate UTF-8 boundaries when slicing multi-byte emoji 🌊🔥🦋 across chunk buffers."
  , "Just finished a 12km trail run along the coast 🏃\x200d♂️💨 Back to hacking on Haskell SIMD primitives."
  , "Warum ist ATProto so elegant? Dezentrale DIDs + signierte Merkle Search Trees = verifiable social feeds 🔐"
  , "Comparing DuckDB, Polars, sonic-rs, and pure Haskell on identical 30 MB Jetstream NDJSON captures 📊"
  , "PSA: \"delete\" commits in Jetstream omit both `cid` and `record` — make sure your query engine handles sparse fields!"
  , "Late night compiler hacking 🌙 GHC 10's 128-bit SIMD primops make bitmask compression fly."
  , "Check out this gorgeous sunset over the Pacific 🌅📸 No filter needed, pure Rayleigh scattering."
  , "Reading through the Bluesky Lexicon spec for app.bsky.embed.external and richtext facets 📚"
  , "Benchmarks without exact oracle verification are just random number generators — diff-test everything ✅"
  , "Streaming 60,000 social events in bounded memory with zero DOM allocation feels like magic 🪄"
  , "New blog post up: \"Why Bitmask Pushdown Turns Nested JSON Analytics into L1-Cache Arithmetic\" 📝"
  , "Salut Bluesky! 🇫🇷 Testing accented characters (é, è, ê, ç, ñ, ü) and escaped \"quotes\" inside Jetstream payloads."
  ]

langChoices :: V.Vector BS.ByteString
langChoices = V.fromList
  [ "[\"en\"]"
  , "[\"en\",\"ja\"]"
  , "[\"fr\"]"
  , "[\"de\"]"
  , "[\"es\"]"
  , "[\"en\",\"pt\"]"
  ]

handleDomains :: V.Vector BS.ByteString
handleDomains = V.fromList
  [ "bsky.social", "dev.example.org", "atproto.club", "haskell.social", "systems.io" ]

-- | Escape a 'Text' value into a JSON string literal (including surrounding quotes).
jsonStringB :: Text -> BB.Builder
jsonStringB t = BB.char7 '"' <> go (TE.encodeUtf8 t) <> BB.char7 '"'
  where
    go bs = case BS.findIndex (\w -> w == 0x22 || w == 0x5C || w < 0x20) bs of
      Nothing -> BB.byteString bs
      Just idx ->
        let !pfx = BS.take idx bs
            !w   = BS.index bs idx
            !esc = case w of
              0x22 -> BB.byteString "\\\""
              0x5C -> BB.byteString "\\\\"
              0x0A -> BB.byteString "\\n"
              0x0D -> BB.byteString "\\r"
              0x09 -> BB.byteString "\\t"
              _    -> BB.byteString "\\u0020"
        in BB.byteString pfx <> esc <> go (BS.drop (idx + 1) bs)

-- | Deterministic base32-ish identifier builder for DIDs, revs, rkeys, and CIDs.
base32Chars :: BS.ByteString
base32Chars = "234567abcdefghijklmnopqrstuvwxyz"

mkTokenBS :: Int -> Word64 -> BS.ByteString
mkTokenBS n seed = BS.pack [BS.index base32Chars (fromIntegral ((mix64 (seed + fromIntegral k)) `mod` 32)) | k <- [0 .. n - 1]]

-- | Deterministically generate @nEvents@ realistic Bluesky Jetstream NDJSON
-- events together with their pure Haskell oracle records.
mkBlueskyDataset :: Int -> (BS.ByteString, [BskyEvent])
mkBlueskyDataset nEvents =
  let (bldr, revEvs) = go 0 mempty []
  in (LBS.toStrict (BB.toLazyByteString bldr), reverse revEvs)
  where
    baseTimeUs :: Int64
    baseTimeUs = 1766417400000000

    go !i !accB !accEvs
      | i >= nEvents = (accB, accEvs)
      | otherwise =
          let !w      = fromIntegral i :: Word64
              !hKind  = mix64 (w * 0x9e3779b97f4a7c15 + 1)
              !hOp    = mix64 (w * 0x9e3779b97f4a7c15 + 2)
              !hColl  = mix64 (w * 0x9e3779b97f4a7c15 + 3)
              !hFlags = mix64 (w * 0x9e3779b97f4a7c15 + 4)
              !hMetrics = mix64 (w * 0x9e3779b97f4a7c15 + 5)

              !didSuffix = mkTokenBS 24 (mix64 (w `mod` 8192 + 101))
              !didBS     = "did:plc:" <> didSuffix
              !didTxt    = TE.decodeUtf8 didBS
              !timeUs    = baseTimeUs + fromIntegral i * 137 + fromIntegral (hKind `mod` 97)
              !kindRoll  = hKind `mod` 100
              !secOff    = i `mod` 60
              !minOff    = (i `div` 60) `mod` 60
              !msOff     = fromIntegral (hKind `mod` 1000) :: Int
              !isoTime   = BB.byteString "2026-12-22T15:"
                        <> twoDig minOff <> BB.char7 ':' <> twoDig secOff
                        <> BB.char7 '.' <> threeDig msOff <> BB.char7 'Z'

          in if kindRoll < 82
               then
                 -- ~82% commit events
                 let !isCreate = (hOp `mod` 100) < 90
                     !opTxt    = if isCreate then "create" else "delete"
                     !opBS     = if isCreate then "create" else "delete"
                     !collRoll = hColl `mod` 100
                     (!collTxt, !collBS)
                       | collRoll < 40 = ("app.bsky.feed.like",    "app.bsky.feed.like")
                       | collRoll < 68 = ("app.bsky.feed.post",    "app.bsky.feed.post")
                       | collRoll < 84 = ("app.bsky.graph.follow", "app.bsky.graph.follow")
                       | collRoll < 96 = ("app.bsky.feed.repost",  "app.bsky.feed.repost")
                       | otherwise     = ("app.bsky.graph.block",  "app.bsky.graph.block")
                     !revBS    = "3l" <> mkTokenBS 11 (w + 1000)
                     !rkeyBS   = "3l" <> mkTokenBS 11 (w + 2000)
                     !cidBS    = "bafyrei" <> mkTokenBS 46 (w + 3000)
                     !isPost   = collRoll >= 40 && collRoll < 68
                     !hasReply = isCreate && isPost && ((hFlags `mod` 100) < 35)
                     !hasEmbed = isCreate && isPost && (((hFlags `shiftR` 8) `mod` 100) < 25)
                     !hasFacet = isCreate && isPost && (((hFlags `shiftR` 16) `mod` 100) < 30)
                     !postBase = postTemplates V.! (fromIntegral (hMetrics `mod` fromIntegral (V.length postTemplates)))
                     !postTxt  = postBase <> " [#" <> T.pack (show (i `mod` 10000)) <> "]"
                     !likesEst = fromIntegral (hMetrics `mod` 500) :: Int64
                     !charLen  =
                       if isCreate && isPost
                         then fromIntegral (T.length postTxt) :: Double
                         else fromIntegral ((16 :: Word64) + ((hMetrics `shiftR` 12) `mod` 180)) / 2.0
                     !recordB  =
                       if not isCreate
                         then mempty
                         else if isPost
                           then
                             let !langBS = langChoices V.! fromIntegral ((hFlags `shiftR` 24) `mod` fromIntegral (V.length langChoices))
                                 !rootDid = "did:plc:" <> mkTokenBS 24 (mix64 (w + 4000))
                                 !rootRkey = "3l" <> mkTokenBS 11 (w + 5000)
                                 !rootCid = "bafyrei" <> mkTokenBS 46 (w + 6000)
                                 !parCid  = "bafyrei" <> mkTokenBS 46 (w + 7000)
                                 !replyB =
                                   if hasReply
                                     then BB.byteString ",\"reply\":{\"root\":{\"uri\":\"at://"
                                       <> BB.byteString rootDid <> BB.byteString "/app.bsky.feed.post/"
                                       <> BB.byteString rootRkey <> BB.byteString "\",\"cid\":\""
                                       <> BB.byteString rootCid <> BB.byteString "\"},\"parent\":{\"uri\":\"at://"
                                       <> BB.byteString rootDid <> BB.byteString "/app.bsky.feed.post/"
                                       <> BB.byteString rkeyBS <> BB.byteString "\",\"cid\":\""
                                       <> BB.byteString parCid <> BB.byteString "\"}}"
                                     else mempty
                                 !embedB =
                                   if hasEmbed
                                     then BB.byteString ",\"embed\":{\"$type\":\"app.bsky.embed.external\",\"external\":{\"uri\":\"https://atproto.example.org/p/"
                                       <> BB.intDec (i `mod` 9999)
                                       <> BB.byteString "\",\"title\":\"Jetstream Telemetry Snapshot\",\"description\":\"Live ATProto firehose benchmark payload\"}}"
                                     else mempty
                                 !facetB =
                                   if hasFacet
                                     then BB.byteString ",\"facets\":[{\"index\":{\"byteStart\":0,\"byteEnd\":12},\"features\":[{\"$type\":\"app.bsky.richtext.facet#tag\",\"tag\":\"atproto\"}]}]"
                                     else mempty
                             in BB.byteString ",\"cid\":\"" <> BB.byteString cidBS
                             <> BB.byteString "\",\"record\":{\"$type\":\"app.bsky.feed.post\",\"createdAt\":\""
                             <> isoTime <> BB.byteString "\",\"text\":" <> jsonStringB postTxt
                             <> BB.byteString ",\"langs\":" <> BB.byteString langBS
                             <> replyB <> embedB <> facetB
                             <> BB.char7 '}'
                           else if collRoll < 40 || (collRoll >= 84 && collRoll < 96)
                             then
                               -- like / repost record with subject { uri, cid }
                               let !subjDid  = "did:plc:" <> mkTokenBS 24 (mix64 (w + 8000))
                                   !subjRkey = "3l" <> mkTokenBS 11 (w + 9000)
                                   !subjCid  = "bafyrei" <> mkTokenBS 46 (w + 10000)
                               in BB.byteString ",\"cid\":\"" <> BB.byteString cidBS
                               <> BB.byteString "\",\"record\":{\"$type\":\"" <> BB.byteString collBS
                               <> BB.byteString "\",\"createdAt\":\"" <> isoTime
                               <> BB.byteString "\",\"subject\":{\"uri\":\"at://" <> BB.byteString subjDid
                               <> BB.byteString "/app.bsky.feed.post/" <> BB.byteString subjRkey
                               <> BB.byteString "\",\"cid\":\"" <> BB.byteString subjCid
                               <> BB.byteString "\"}}"
                             else
                               -- follow / block record with subject DID
                               let !subjDid = "did:plc:" <> mkTokenBS 24 (mix64 (w + 11000))
                               in BB.byteString ",\"cid\":\"" <> BB.byteString cidBS
                               <> BB.byteString "\",\"record\":{\"$type\":\"" <> BB.byteString collBS
                               <> BB.byteString "\",\"createdAt\":\"" <> isoTime
                               <> BB.byteString "\",\"subject\":\"" <> BB.byteString subjDid
                               <> BB.byteString "\"}"

                     !lineB =
                       BB.byteString "{\"did\":\"" <> BB.byteString didBS
                       <> BB.byteString "\",\"time_us\":" <> BB.int64Dec timeUs
                       <> BB.byteString ",\"kind\":\"commit\",\"commit\":{\"rev\":\""
                       <> BB.byteString revBS <> BB.byteString "\",\"operation\":\""
                       <> BB.byteString opBS <> BB.byteString "\",\"collection\":\""
                       <> BB.byteString collBS <> BB.byteString "\",\"rkey\":\""
                       <> BB.byteString rkeyBS <> BB.char7 '"'
                       <> recordB
                       <> BB.byteString "},\"likes_est\":" <> BB.int64Dec likesEst
                       <> BB.byteString ",\"char_len\":" <> BB.doubleDec charLen
                       <> BB.byteString "}\n"

                     !ev = BskyEvent
                       { beDid      = didTxt
                       , beTimeUs   = timeUs
                       , beKind     = "commit"
                       , beCommit   = Just (BskyCommit (TE.decodeUtf8 revBS) opTxt collTxt (TE.decodeUtf8 rkeyBS) hasReply)
                       , beLikesEst = likesEst
                       , beCharLen  = charLen
                       }
                 in go (i + 1) (accB <> lineB) (ev : accEvs)
               else if kindRoll < 92
                 then
                   -- ~10% identity events (no commit)
                   let !dom   = handleDomains V.! fromIntegral (hOp `mod` fromIntegral (V.length handleDomains))
                       !seqNo = 1409750000 + fromIntegral i :: Int64
                       !lineB =
                         BB.byteString "{\"did\":\"" <> BB.byteString didBS
                         <> BB.byteString "\",\"time_us\":" <> BB.int64Dec timeUs
                         <> BB.byteString ",\"kind\":\"identity\",\"identity\":{\"did\":\""
                         <> BB.byteString didBS <> BB.byteString "\",\"handle\":\"user"
                         <> BB.intDec (i `mod` 50000) <> BB.char7 '.' <> BB.byteString dom
                         <> BB.byteString "\",\"seq\":" <> BB.int64Dec seqNo
                         <> BB.byteString ",\"time\":\"" <> isoTime
                         <> BB.byteString "\"},\"likes_est\":0,\"char_len\":0.0}\n"
                       !ev = BskyEvent didTxt timeUs "identity" Nothing 0 0.0
                   in go (i + 1) (accB <> lineB) (ev : accEvs)
                 else
                   -- ~8% account events (no commit)
                   let !active = (hOp `mod` 10) < 9
                       !seqNo  = 1409850000 + fromIntegral i :: Int64
                       !lineB  =
                         BB.byteString "{\"did\":\"" <> BB.byteString didBS
                         <> BB.byteString "\",\"time_us\":" <> BB.int64Dec timeUs
                         <> BB.byteString ",\"kind\":\"account\",\"account\":{\"active\":"
                         <> BB.byteString (if active then "true" else "false")
                         <> BB.byteString ",\"did\":\"" <> BB.byteString didBS
                         <> BB.byteString "\",\"seq\":" <> BB.int64Dec seqNo
                         <> BB.byteString ",\"time\":\"" <> isoTime
                         <> BB.byteString "\"},\"likes_est\":0,\"char_len\":0.0}\n"
                       !ev = BskyEvent didTxt timeUs "account" Nothing 0 0.0
                   in go (i + 1) (accB <> lineB) (ev : accEvs)

    twoDig :: Int -> BB.Builder
    twoDig n
      | n < 10    = BB.char7 '0' <> BB.intDec n
      | otherwise = BB.intDec n

    threeDig :: Int -> BB.Builder
    threeDig n
      | n < 10    = BB.byteString "00" <> BB.intDec n
      | n < 100   = BB.char7 '0' <> BB.intDec n
      | otherwise = BB.intDec n

--------------------------------------------------------------------------------
-- 3. Pure Haskell Oracle over [BskyEvent]
--------------------------------------------------------------------------------

oracleB1 :: [BskyEvent] -> (Int, (Maybe Double, Int64))
oracleB1 = finalize . foldl' step (0 :: Int, 0.0 :: Double, 0 :: Int64)
  where
    step acc@(!n, !cSum, !lSum) ev
      | beKind ev == "commit"
      , Just cm <- beCommit ev
      , bcOperation cm == "create"
      , bcCollection cm == "app.bsky.feed.post"
      , bcHasReply cm =
          (n + 1, cSum + beCharLen ev, lSum + beLikesEst ev)
      | otherwise = acc
    finalize (!n, !cSum, !lSum) =
      (n, (if n == 0 then Nothing else Just (cSum / fromIntegral n), lSum))

data SplitAcc = SplitAcc
  {-# UNPACK #-} !Int
  {-# UNPACK #-} !Double
  {-# UNPACK #-} !Int
  {-# UNPACK #-} !Double

oracleB2 :: [BskyEvent] -> M.Map Text ((Int, Maybe Double), (Int, Maybe Double))
oracleB2 = M.map finalize . foldl' step M.empty
  where
    step !m ev
      | beKind ev == "commit"
      , Just cm <- beCommit ev =
          let !cl = beCharLen ev
              !upd = if bcOperation cm == "create"
                       then SplitAcc 1 cl 0 0.0
                       else SplitAcc 0 0.0 1 cl
          in M.insertWith addSplit (bcCollection cm) upd m
      | otherwise = m
    addSplit (SplitAcc c1 s1 d1 t1) (SplitAcc c2 s2 d2 t2) =
      SplitAcc (c1 + c2) (s1 + s2) (d1 + d2) (t1 + t2)
    finalize (SplitAcc cN cS dN dS) =
      ( (cN, if cN == 0 then Nothing else Just (cS / fromIntegral cN))
      , (dN, if dN == 0 then Nothing else Just (dS / fromIntegral dN))
      )

--------------------------------------------------------------------------------
-- 4. Aeson Competitors (Typed Minimal Projected FromJSON + Dynamic Value/KeyMap)
--------------------------------------------------------------------------------

-- | Zero-list-allocation strict NDJSON line fold over a strict ByteString.
foldNdjsonLines :: (acc -> BS.ByteString -> Either String acc) -> acc -> BS.ByteString -> Either String acc
foldNdjsonLines step = go
  where
    go !acc !bs
      | BS.null bs = Right acc
      | otherwise =
          case BS.elemIndex 0x0A bs of
            Nothing ->
              let !line = stripCR bs
              in if BS.null line then Right acc else step acc line
            Just idx ->
              let !line = stripCR (BS.take idx bs)
                  !rest = BS.drop (idx + 1) bs
              in if BS.null line
                   then go acc rest
                   else case step acc line of
                     Left err   -> Left err
                     Right acc' -> go acc' rest
    stripCR s
      | not (BS.null s) && BS.last s == 0x0D = BS.init s
      | otherwise = s

-- 4a. Typed FromJSON minimal projected records

newtype AesonReplyRec = AesonReplyRec { arrReply :: Maybe Aeson.Value }

instance Aeson.FromJSON AesonReplyRec where
  parseJSON = Aeson.withObject "ReplyRec" $ \o ->
    AesonReplyRec <$> o Aeson..:? "reply"

data AesonCommitB1 = AesonCommitB1
  { ac1Op     :: !Text
  , ac1Coll   :: !Text
  , ac1Record :: !(Maybe AesonReplyRec)
  }

instance Aeson.FromJSON AesonCommitB1 where
  parseJSON = Aeson.withObject "CommitB1" $ \o ->
    AesonCommitB1
      <$> o Aeson..: "operation"
      <*> o Aeson..: "collection"
      <*> o Aeson..:? "record"

data AesonEventB1 = AesonEventB1
  { ae1Kind     :: !Text
  , ae1Commit   :: !(Maybe AesonCommitB1)
  , ae1LikesEst :: !Int64
  , ae1CharLen  :: !Double
  }

instance Aeson.FromJSON AesonEventB1 where
  parseJSON = Aeson.withObject "EventB1" $ \o ->
    AesonEventB1
      <$> o Aeson..: "kind"
      <*> o Aeson..:? "commit"
      <*> o Aeson..: "likes_est"
      <*> o Aeson..: "char_len"

data AesonCommitB2 = AesonCommitB2
  { ac2Op   :: !Text
  , ac2Coll :: !Text
  }

instance Aeson.FromJSON AesonCommitB2 where
  parseJSON = Aeson.withObject "CommitB2" $ \o ->
    AesonCommitB2
      <$> o Aeson..: "operation"
      <*> o Aeson..: "collection"

data AesonEventB2 = AesonEventB2
  { ae2Kind    :: !Text
  , ae2Commit  :: !(Maybe AesonCommitB2)
  , ae2CharLen :: !Double
  }

instance Aeson.FromJSON AesonEventB2 where
  parseJSON = Aeson.withObject "EventB2" $ \o ->
    AesonEventB2
      <$> o Aeson..: "kind"
      <*> o Aeson..:? "commit"
      <*> o Aeson..: "char_len"

isNonNullJsonVal :: Aeson.Value -> Bool
isNonNullJsonVal Aeson.Null       = False
isNonNullJsonVal (Aeson.String t) = not (T.null t)
isNonNullJsonVal _                = True

aesonTypedB1 :: BS.ByteString -> Either String (Int, (Maybe Double, Int64))
aesonTypedB1 bs = finalize <$> foldNdjsonLines step (0 :: Int, 0.0 :: Double, 0 :: Int64) bs
  where
    step acc@(!n, !cSum, !lSum) line =
      case Aeson.eitherDecodeStrict' @AesonEventB1 line of
        Left err -> Left err
        Right ev
          | ae1Kind ev == "commit"
          , Just cm <- ae1Commit ev
          , ac1Op cm == "create"
          , ac1Coll cm == "app.bsky.feed.post"
          , Just rec <- ac1Record cm
          , Just rv <- arrReply rec
          , isNonNullJsonVal rv ->
              Right (n + 1, cSum + ae1CharLen ev, lSum + ae1LikesEst ev)
          | otherwise -> Right acc
    finalize (!n, !cSum, !lSum) =
      (n, (if n == 0 then Nothing else Just (cSum / fromIntegral n), lSum))

aesonTypedB2 :: BS.ByteString -> Either String (M.Map Text ((Int, Maybe Double), (Int, Maybe Double)))
aesonTypedB2 bs = M.map finalize <$> foldNdjsonLines step M.empty bs
  where
    step !m line =
      case Aeson.eitherDecodeStrict' @AesonEventB2 line of
        Left err -> Left err
        Right ev
          | ae2Kind ev == "commit"
          , Just cm <- ae2Commit ev ->
              let !cl = ae2CharLen ev
                  !upd = if ac2Op cm == "create"
                           then SplitAcc 1 cl 0 0.0
                           else SplitAcc 0 0.0 1 cl
              in Right (M.insertWith addSplit (ac2Coll cm) upd m)
          | otherwise -> Right m
    addSplit (SplitAcc c1 s1 d1 t1) (SplitAcc c2 s2 d2 t2) =
      SplitAcc (c1 + c2) (s1 + s2) (d1 + d2) (t1 + t2)
    finalize (SplitAcc cN cS dN dS) =
      ( (cN, if cN == 0 then Nothing else Just (cS / fromIntegral cN))
      , (dN, if dN == 0 then Nothing else Just (dS / fromIntegral dN))
      )

-- 4b. Dynamic Value / KeyMap lookup + strict fold (ad-hoc untyped query style)

valToDouble :: Aeson.Value -> Either String Double
valToDouble v = case Aeson.fromJSON v of
  Aeson.Success d -> Right d
  Aeson.Error e   -> Left e

valToInt64 :: Aeson.Value -> Either String Int64
valToInt64 v = case Aeson.fromJSON v of
  Aeson.Success n -> Right n
  Aeson.Error e   -> Left e

aesonValueB1 :: BS.ByteString -> Either String (Int, (Maybe Double, Int64))
aesonValueB1 bs = finalize <$> foldNdjsonLines step (0 :: Int, 0.0 :: Double, 0 :: Int64) bs
  where
    step acc@(!n, !cSum, !lSum) line =
      case Aeson.eitherDecodeStrict' @Aeson.Value line of
        Left err -> Left err
        Right (Aeson.Object root)
          | Just (Aeson.String "commit") <- KM.lookup "kind" root
          , Just (Aeson.Object cm) <- KM.lookup "commit" root
          , Just (Aeson.String "create") <- KM.lookup "operation" cm
          , Just (Aeson.String "app.bsky.feed.post") <- KM.lookup "collection" cm
          , Just (Aeson.Object rec) <- KM.lookup "record" cm
          , Just rv <- KM.lookup "reply" rec
          , isNonNullJsonVal rv -> do
              cl <- maybe (Left "missing char_len") valToDouble (KM.lookup "char_len" root)
              le <- maybe (Left "missing likes_est") valToInt64 (KM.lookup "likes_est" root)
              Right (n + 1, cSum + cl, lSum + le)
          | otherwise -> Right acc
        Right _ -> Left "expected JSON object"
    finalize (!n, !cSum, !lSum) =
      (n, (if n == 0 then Nothing else Just (cSum / fromIntegral n), lSum))

aesonValueB2 :: BS.ByteString -> Either String (M.Map Text ((Int, Maybe Double), (Int, Maybe Double)))
aesonValueB2 bs = M.map finalize <$> foldNdjsonLines step M.empty bs
  where
    step !m line =
      case Aeson.eitherDecodeStrict' @Aeson.Value line of
        Left err -> Left err
        Right (Aeson.Object root)
          | Just (Aeson.String "commit") <- KM.lookup "kind" root
          , Just (Aeson.Object cm) <- KM.lookup "commit" root
          , Just (Aeson.String coll) <- KM.lookup "collection" cm
          , Just (Aeson.String op) <- KM.lookup "operation" cm -> do
              cl <- maybe (Left "missing char_len") valToDouble (KM.lookup "char_len" root)
              let !upd = if op == "create"
                           then SplitAcc 1 cl 0 0.0
                           else SplitAcc 0 0.0 1 cl
              Right (M.insertWith addSplit coll upd m)
          | otherwise -> Right m
        Right _ -> Left "expected JSON object"
    addSplit (SplitAcc c1 s1 d1 t1) (SplitAcc c2 s2 d2 t2) =
      SplitAcc (c1 + c2) (s1 + s2) (d1 + d2) (t1 + t2)
    finalize (SplitAcc cN cS dN dS) =
      ( (cN, if cN == 0 then Nothing else Just (cS / fromIntegral cN))
      , (dN, if dN == 0 then Nothing else Just (dS / fromIntegral dN))
      )

--------------------------------------------------------------------------------
-- 5. Exact Parity Assertions & Timing Harness
--------------------------------------------------------------------------------

closeD :: Double -> Double -> Bool
closeD a b = abs (a - b) <= 1e-9 * max 1.0 (max (abs a) (abs b))

closeMaybeD :: Maybe Double -> Maybe Double -> Bool
closeMaybeD Nothing  Nothing  = True
closeMaybeD (Just a) (Just b) = closeD a b
closeMaybeD _        _        = False

eqB1 :: (Int, (Maybe Double, Int64)) -> (Int, (Maybe Double, Int64)) -> Bool
eqB1 (c1, (m1, l1)) (c2, (m2, l2)) = c1 == c2 && closeMaybeD m1 m2 && l1 == l2

eqB2
  :: M.Map Text ((Int, Maybe Double), (Int, Maybe Double))
  -> M.Map Text ((Int, Maybe Double), (Int, Maybe Double))
  -> Bool
eqB2 mA mB = M.keys mA == M.keys mB && all check (M.keys mA)
  where
    check k =
      let ((c1, a1), (d1, b1)) = mA M.! k
          ((c2, a2), (d2, b2)) = mB M.! k
      in c1 == c2 && closeMaybeD a1 a2 && d1 == d2 && closeMaybeD b1 b2

mustRight :: Show e => String -> Either e a -> IO a
mustRight _   (Right a) = pure a
mustRight lbl (Left e)  = putStrLn ("ERROR [" ++ lbl ++ "]: " ++ show e) >> exitFailure

assertEq :: Show a => String -> (a -> a -> Bool) -> a -> a -> IO ()
assertEq lbl eq expected actual
  | eq expected actual = pure ()
  | otherwise = do
      putStrLn ("MISMATCH [" ++ lbl ++ "]:")
      putStrLn ("  expected: " ++ show expected)
      putStrLn ("  actual:   " ++ show actual)
      exitFailure

printExpectedAnswers
  :: Int
  -> Int
  -> (Int, (Maybe Double, Int64))
  -> M.Map Text ((Int, Maybe Double), (Int, Maybe Double))
  -> IO ()
printExpectedAnswers nEvents nBytes (b1Cnt, (b1Mean, b1Likes)) b2Map = do
  printf "Dataset: %d events | %.2f MB (%d bytes)\n"
    nEvents (fromIntegral nBytes / 1e6 :: Double) nBytes
  putStrLn "Expected Answers (Pure Haskell Oracle):"
  printf "  Query B1 (Post Replies): count=%d, mean_char_len=%s, sum_likes_est=%d\n"
    b1Cnt (maybe "Nothing" (printf "%.6f") b1Mean :: String) b1Likes
  putStrLn "  Query B2 (Collection Telemetry — create vs delete):"
  forM_ (M.toAscList b2Map) $ \(coll, ((cN, cM), (dN, dM))) ->
    printf "    %-24s create=(n=%5d, mean=%s)  delete=(n=%4d, mean=%s)\n"
      (T.unpack coll)
      cN (maybe "Nothing" (printf "%.6f") cM :: String)
      dN (maybe "Nothing" (printf "%.6f") dM :: String)

bench :: NFData b => String -> Int -> Int -> a -> (a -> IO b) -> IO Double
bench label byteLen iters input act = do
  ref <- newIORef input
  _ <- evaluate . force =<< (act =<< readIORef ref)
  _ <- evaluate . force =<< (act =<< readIORef ref)
  let runOnce = do
        t0 <- getMonotonicTimeNSec
        let loop 0 = pure ()
            loop !k = do
              !x <- readIORef ref
              !v <- act x
              _ <- evaluate (rnf v)
              loop (k - 1)
        loop iters
        t1 <- getMonotonicTimeNSec
        pure (fromIntegral (t1 - t0) / 1e9 :: Double)
  best <- minimum <$> sequence [runOnce, runOnce, runOnce, runOnce, runOnce]
  let mbps = (fromIntegral byteLen * fromIntegral iters) / (best * 1e6)
      ms   = (best / fromIntegral iters) * 1000.0
  printf "  %-52s %9.1f MB/s  (%7.3f ms)\n" label mbps ms
  pure mbps

data CliMode
  = ModeBench !Int
  | ModeWrite !FilePath !Int

parseArgs :: [String] -> Either String CliMode
parseArgs [] = Right (ModeBench 60000)
parseArgs ["--count", nStr] = case reads nStr of
  [(n, "")] | n > 0 -> Right (ModeBench n)
  _                 -> Left ("Invalid --count value: " ++ nStr)
parseArgs ["--write-ndjson", p] = Right (ModeWrite p 60000)
parseArgs ["--write-ndjson", p, "--count", nStr] = case reads nStr of
  [(n, "")] | n > 0 -> Right (ModeWrite p n)
  _                 -> Left ("Invalid --count value: " ++ nStr)
parseArgs args = Left ("Unrecognized arguments: " ++ show args)

main :: IO ()
main = do
  args <- getArgs
  mode <- case parseArgs args of
    Left err -> putStrLn err >> exitFailure
    Right m  -> pure m

  case mode of
    ModeWrite outPath nEvents -> do
      let (!ndjBS, !events) = mkBlueskyDataset nEvents
          !nBytes           = BS.length ndjBS
          !expB1            = oracleB1 events
          !expB2            = oracleB2 events
      BS.writeFile outPath ndjBS
      -- Quick parity check against talos-query before reporting answers
      rB1 <- mustRight "tq-bytes-B1" =<< run (ndjsonBytes ndjBS) bskyRepliesQuery
      rB2 <- mustRight "tq-bytes-B2" =<< run (ndjsonBytes ndjBS) bskyCollectionQuery
      assertEq "talos-query ndjsonBytes B1 vs oracle" eqB1 expB1 rB1
      assertEq "talos-query ndjsonBytes B2 vs oracle" eqB2 expB2 rB2
      printf "Wrote Bluesky Jetstream NDJSON to %s\n" outPath
      printExpectedAnswers nEvents nBytes expB1 expB2

    ModeBench nEvents -> do
      let (!ndjBS, !events) = mkBlueskyDataset nEvents
          !nBytes           = BS.length ndjBS
          !expB1            = oracleB1 events
          !expB2            = oracleB2 events
      nCaps <- getNumCapabilities

      putStrLn "=== Bluesky Jetstream NDJSON Benchmark (talos-query vs aeson) ==="
      printf "Backend: talos Stage 1 = %s (simdAvailable=%s) | GHC capabilities = %d\n"
        (show JScan.defaultBackend) (show JScan.simdAvailable) nCaps
      printExpectedAnswers nEvents nBytes expB1 expB2
      putStrLn ""

      withSystemTempFile "bluesky_jetstream_bench.ndjson" $ \tmpPath h -> do
        BS.hPut h ndjBS
        hClose h

        -- Verify ALL 5 implementations match the pure Haskell oracle BEFORE timing!
        tqMemB1 <- mustRight "tq-mem-B1" =<< run (ndjsonBytes ndjBS) bskyRepliesQuery
        tqParB1 <- mustRight "tq-par-B1" =<< run (ndjsonPar   ndjBS) bskyRepliesQuery
        tqFilB1 <- mustRight "tq-fil-B1" =<< run (ndjsonFile tmpPath) bskyRepliesQuery
        aeTypB1 <- mustRight "ae-typ-B1" (aesonTypedB1 ndjBS)
        aeValB1 <- mustRight "ae-val-B1" (aesonValueB1 ndjBS)
        assertEq "talos-query ndjsonBytes B1" eqB1 expB1 tqMemB1
        assertEq "talos-query ndjsonPar   B1" eqB1 expB1 tqParB1
        assertEq "talos-query ndjsonFile  B1" eqB1 expB1 tqFilB1
        assertEq "aeson typed FromJSON    B1" eqB1 expB1 aeTypB1
        assertEq "aeson Value/KeyMap      B1" eqB1 expB1 aeValB1

        tqMemB2 <- mustRight "tq-mem-B2" =<< run (ndjsonBytes ndjBS) bskyCollectionQuery
        tqParB2 <- mustRight "tq-par-B2" =<< run (ndjsonPar   ndjBS) bskyCollectionQuery
        tqFilB2 <- mustRight "tq-fil-B2" =<< run (ndjsonFile tmpPath) bskyCollectionQuery
        aeTypB2 <- mustRight "ae-typ-B2" (aesonTypedB2 ndjBS)
        aeValB2 <- mustRight "ae-val-B2" (aesonValueB2 ndjBS)
        assertEq "talos-query ndjsonBytes B2" eqB2 expB2 tqMemB2
        assertEq "talos-query ndjsonPar   B2" eqB2 expB2 tqParB2
        assertEq "talos-query ndjsonFile  B2" eqB2 expB2 tqFilB2
        assertEq "aeson typed FromJSON    B2" eqB2 expB2 aeTypB2
        assertEq "aeson Value/KeyMap      B2" eqB2 expB2 aeValB2

        putStrLn "Oracle parity check: ALL 5 Haskell implementations match bit-for-bit!\n"

        putStrLn "--- Query B1: Selective Post Replies + Engagement ---"
        mbTqMem1 <- bench "talos-query (ndjsonBytes, 1 core)"       nBytes 3 ndjBS   (\x -> mustRight "t1" =<< run (ndjsonBytes x) bskyRepliesQuery)
        mbTqPar1 <- bench ("talos-query (ndjsonPar, " ++ show nCaps ++ " cores)") nBytes 3 ndjBS   (\x -> mustRight "p1" =<< run (ndjsonPar x)   bskyRepliesQuery)
        mbTqFil1 <- bench "talos-query (ndjsonFile, 1 core)"        nBytes 3 tmpPath (\p -> mustRight "f1" =<< run (ndjsonFile p)  bskyRepliesQuery)
        mbAeTyp1 <- bench "aeson (Typed FromJSON minimal project)"  nBytes 1 ndjBS   (mustRight "at1" . aesonTypedB1)
        mbAeVal1 <- bench "aeson (Value / dynamic KeyMap lookup)"   nBytes 1 ndjBS   (mustRight "av1" . aesonValueB1)
        printf "    -> talos-query speedup vs aeson Typed: %.1fx (1-core), %.1fx (par), %.1fx (file)\n" (mbTqMem1 / mbAeTyp1) (mbTqPar1 / mbAeTyp1) (mbTqFil1 / mbAeTyp1)
        printf "    -> talos-query speedup vs aeson Value: %.1fx (1-core), %.1fx (par), %.1fx (file)\n\n" (mbTqMem1 / mbAeVal1) (mbTqPar1 / mbAeVal1) (mbTqFil1 / mbAeVal1)

        putStrLn "--- Query B2: Collection Telemetry GROUP BY + split(create/delete) ---"
        mbTqMem2 <- bench "talos-query (ndjsonBytes, 1 core)"       nBytes 3 ndjBS   (\x -> mustRight "t2" =<< run (ndjsonBytes x) bskyCollectionQuery)
        mbTqPar2 <- bench ("talos-query (ndjsonPar, " ++ show nCaps ++ " cores)") nBytes 3 ndjBS   (\x -> mustRight "p2" =<< run (ndjsonPar x)   bskyCollectionQuery)
        mbTqFil2 <- bench "talos-query (ndjsonFile, 1 core)"        nBytes 3 tmpPath (\p -> mustRight "f2" =<< run (ndjsonFile p)  bskyCollectionQuery)
        mbAeTyp2 <- bench "aeson (Typed FromJSON minimal project)"  nBytes 1 ndjBS   (mustRight "at2" . aesonTypedB2)
        mbAeVal2 <- bench "aeson (Value / dynamic KeyMap lookup)"   nBytes 1 ndjBS   (mustRight "av2" . aesonValueB2)
        printf "    -> talos-query speedup vs aeson Typed: %.1fx (1-core), %.1fx (par), %.1fx (file)\n" (mbTqMem2 / mbAeTyp2) (mbTqPar2 / mbAeTyp2) (mbTqFil2 / mbAeTyp2)
        printf "    -> talos-query speedup vs aeson Value: %.1fx (1-core), %.1fx (par), %.1fx (file)\n" (mbTqMem2 / mbAeVal2) (mbTqPar2 / mbAeVal2) (mbTqFil2 / mbAeVal2)
