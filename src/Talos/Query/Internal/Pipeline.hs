{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE KindSignatures #-}

-- | Internal core representation of t'Stage', t'GroupAgg', t'Sink', t'Query',
-- t'StageM', t'SinkM', and t'QueryM'.
--
-- Kept in @other-modules@ so callers construct custom sinks through
-- 'Talos.Query.Pipeline.pureSink' rather than invoking raw step\/merge\/done
-- functions out of order on stateful grouped sinks.
module Talos.Query.Internal.Pipeline
  ( Stage(..)
  , idStage
  , composeStage
  , GroupIds(..)
  , GroupAgg(..)
  , Sink(..)
  , Query(..)
  , StageM(..)
  , composeStageM
  , SinkM(..)
  , QueryM(..)
  , parallelTreeMerge
  , splitOffsetsOnNewlines
  , sliceFromBoundsWithStart
  ) where

import Control.Concurrent (forkOn, newEmptyMVar, putMVar, takeMVar)
import Control.Category (Category)
import qualified Control.Category as Cat
import Control.Exception (SomeException, evaluate, throwIO, try)
import qualified Data.ByteString as BS
import Data.Kind (Type)
import qualified Data.Vector as V
import qualified Data.Vector.Primitive as VP
import Data.Word (Word8)
import Talos.Query.Batch (BatchFrame(..))
import Talos.Query.Config (ColProjection(..), StageMeta(..), StepFlow(..))
import Talos.Query.Error (QueryError)
import Talos.Query.Mask (maskNone)

-- | A schema-indexed streaming transformation over columnar t'BatchFrame's.
-- Tracks static execution metadata — t'StageMeta' — and supports early
-- short-circuiting via 'StepFlow'.
data Stage (s :: [Type]) (s' :: [Type]) = forall st. Stage
  !StageMeta                                                      -- ^ static parallelism & column-projection metadata
  !st                                                             -- ^ initial stage state
  !(st -> BatchFrame -> Either QueryError (st, BatchFrame, StepFlow)) -- ^ per-batch transition function

-- | Identity morphism on streams.
{-# INLINE idStage #-}
idStage :: Stage s s
idStage = Stage mempty () (\() bf -> Right ((), bf, Continue))

-- | Diagrammatic left-to-right composition of two schema-indexed stages.
composeStage
  :: Stage s1 s2 -- ^ @s1@ — upstream stage
  -> Stage s2 s3 -- ^ @s2@ — downstream stage
  -> Stage s1 s3
composeStage (Stage m1 s10 step1) (Stage m2 s20 step2) =
  Stage (m1 <> m2) (s10, s20) $ \(!st1, !st2) bf -> do
    (st1', bf1, flow1) <- step1 st1 bf
    if maskNone (bfActive bf1)
      then Right ((st1', st2), bf1, flow1)
      else do
        (st2', bf2, flow2) <- step2 st2 bf1
        Right ((st1', st2'), bf2, flow1 <> flow2)

instance Category Stage where
  {-# INLINE id #-}
  id = idStage
  {-# INLINE (.) #-}
  (.) = flip composeStage

instance Semigroup (Stage s s) where
  (<>) = composeStage

instance Monoid (Stage s s) where
  mempty = idStage

-- | Dense per-row group IDs passed to t'GroupAgg' batch updates.
-- 'GIds8' avoids widening 1-byte 'Word8' keys (@byWord8@, @ColDictText8@) into
-- 64-bit 'Int' vectors on every batch.
data GroupIds
  = GIdsInt !(VP.Vector Int)
  | GIds8   !(VP.Vector Word8)

-- | Vectorized per-group accumulator maintaining persistent worker-local mutable
-- dense arrays indexed by 0-based group IDs assigned by a persistent @RawKeyDict@
-- or raw 'Word8' keys. Eliminates per-batch vector allocations and per-batch map merges.
data GroupAgg (s :: [Type]) r = forall mstate gacc. GroupAgg
  !(IO mstate)                                                          -- ^ allocate worker-local mutable state
  !(mstate -> Int -> IO ())                                             -- ^ ensure capacity >= numGroups
  !(mstate -> BatchFrame -> Int -> GroupIds -> IO (Either QueryError ())) -- ^ in-place batch update
  !(mstate -> Int -> IO (V.Vector gacc))                                -- ^ snapshot once at end of slice
  !(gacc -> gacc -> gacc)                                               -- ^ associative merge across workers
  !(gacc -> r)                                                          -- ^ finalize

instance Functor (GroupAgg s) where
  {-# INLINE fmap #-}
  fmap f (GroupAgg mk ens step snap merge done) = GroupAgg mk ens step snap merge (f . done)

instance Applicative (GroupAgg s) where
  {-# INLINE pure #-}
  pure r = GroupAgg (pure ()) (\() _ -> pure ()) (\() _ _ _ -> pure (Right ())) (\() k -> pure (V.replicate k ())) (\() () -> ()) (\() -> r)
  {-# INLINE (<*>) #-}
  GroupAgg mkF ensF stepF snapF mergeF doneF <*> GroupAgg mkA ensA stepA snapA mergeA doneA =
    GroupAgg
      ((,) <$> mkF <*> mkA)
      (\(!msF, !msA) k -> ensF msF k >> ensA msA k)
      (\(!msF, !msA) bf k gids -> do
         rF <- stepF msF bf k gids
         case rF of
           Left err -> pure (Left err)
           Right () -> stepA msA bf k gids)
      (\(!msF, !msA) k -> V.zip <$> snapF msF k <*> snapA msA k)
      (\(!f1, !a1) (!f2, !a2) -> (mergeF f1 f2, mergeA a1 a2))
      (\(!f, !a) -> doneF f (doneA a))

-- | A unified single-pass streaming terminal consumer with associative state
-- merge (for 'Applicative'\/@&&&@ and multi-core execution) and an optional
-- dense-array t'GroupAgg' kernel for @by@ \/ @byHash@ \/ @byWord8@.
--
-- Use 'Talos.Query.Pipeline.pureSink' to construct custom pure sinks.
data Sink (s :: [Type]) r = forall acc. Sink
  !acc                                          -- ^ initial accumulator
  !(acc -> BatchFrame -> Either QueryError acc) -- ^ ingest one batch
  !(acc -> acc -> acc)                          -- ^ associative merge
  !(acc -> r)                                   -- ^ finalize
  !(Maybe (GroupAgg s r))                       -- ^ optional dense GROUP BY kernel
  !ColProjection                                -- ^ required input columns

instance Functor (Sink s) where
  {-# INLINE fmap #-}
  fmap f (Sink a0 step merge done mGA cols) = Sink a0 step merge (f . done) (fmap f <$> mGA) cols

instance Applicative (Sink s) where
  {-# INLINE pure #-}
  pure r = Sink () (\() _ -> Right ()) (\() () -> ()) (\() -> r) (Just (pure r)) mempty
  {-# INLINE (<*>) #-}
  Sink f0 stepF mergeF doneF mGAF cF <*> Sink a0 stepA mergeA doneA mGAA cA =
    Sink (f0, a0)
         (\(!sf, !sa) bf -> do
            !sf' <- stepF sf bf
            !sa' <- stepA sa bf
            Right (sf', sa'))
         (\(!sf1, !sa1) (!sf2, !sa2) -> (mergeF sf1 sf2, mergeA sa1 sa2))
         (\(!sf, !sa) -> doneF sf (doneA sa))
         ((<*>) <$> mGAF <*> mGAA)
         (cF <> cA)

-- | Complete executable streaming query starting at schema @s@ and producing @r@.
-- Intermediate schema evolutions from @≔@, @mask@, @omit@, or @enrich@ are
-- existentially hidden so callers see @Query InputSchema Result@.
data Query (s :: [Type]) r = forall sMid. Query !(Stage s sMid) !(Sink sMid r)

instance Functor (Query s) where
  fmap f (Query st sk) = Query st (fmap f sk)

-- | A batch-level monadic streaming stage: pure vectorized loops within each
-- batch, monadic effects @m@ at batch boundaries only.
data StageM m (s :: [Type]) (s' :: [Type]) = forall st. StageM
  !st                                                               -- ^ initial stage state
  !(st -> BatchFrame -> m (Either QueryError (st, BatchFrame, StepFlow))) -- ^ per-batch monadic transition function

-- | Diagrammatic left-to-right composition of two monadic stages.
composeStageM
  :: Monad m
  => StageM m s1 s2 -- ^ @s1@ — upstream monadic stage
  -> StageM m s2 s3 -- ^ @s2@ — downstream monadic stage
  -> StageM m s1 s3
composeStageM (StageM s10 step1) (StageM s20 step2) =
  StageM (s10, s20) $ \(!st1, !st2) bf -> do
    r1 <- step1 st1 bf
    case r1 of
      Left err -> pure (Left err)
      Right (st1', bf1, flow1) ->
        if maskNone (bfActive bf1)
          then pure (Right ((st1', st2), bf1, flow1))
          else do
            r2 <- step2 st2 bf1
            case r2 of
              Left err -> pure (Left err)
              Right (st2', bf2, flow2) ->
                pure (Right ((st1', st2'), bf2, flow1 <> flow2))

-- | A batch-level monadic streaming sink (for example, streaming CSV or NDJSON
-- directly to a 'System.IO.Handle' in bounded memory).
data SinkM m (s :: [Type]) r = forall acc. SinkM
  !acc                                              -- ^ initial accumulator
  !(acc -> BatchFrame -> m (Either QueryError acc)) -- ^ ingest one active batch in @m@
  !(acc -> m r)                                     -- ^ finalize accumulator in @m@

instance Functor m => Functor (SinkM m s) where
  fmap f (SinkM a0 step done) = SinkM a0 step (fmap f . done)

-- | Complete monadic streaming query over schema @s@ yielding @m (Either QueryError r)@.
data QueryM m (s :: [Type]) r = forall sMid. QueryM !(StageM m s sMid) !(SinkM m sMid r)

instance Functor m => Functor (QueryM m s) where
  fmap f (QueryM st sk) = QueryM st (fmap f sk)

-- | Parallel binary-tree reduction for associative t'Sink' merges preserving
-- exact left-to-right operand order. Catches worker exceptions and rethrows
-- them on the caller thread so 'takeMVar' never deadlocks.
parallelTreeMerge :: (acc -> acc -> acc) -> acc -> [acc] -> IO acc
parallelTreeMerge _ acc0 []       = pure acc0
parallelTreeMerge _ _    [x]      = pure x
parallelTreeMerge merge _ [a, b]  = evaluate (merge a b)
parallelTreeMerge merge acc0 xs   = do
  let pairs = pairUp xs
  mvars <- mapM (\(wid, p) -> do
    mv <- newEmptyMVar
    _ <- forkOn wid $ do
      res <- try @SomeException $ case p of
        Left single  -> evaluate single
        Right (a, b) -> evaluate (merge a b)
      putMVar mv res
    pure mv) (zip [0..] pairs)
  results <- mapM takeMVar mvars
  nextLevel <- mapM (either throwIO pure) results
  case nextLevel of
    []    -> pure acc0
    (x:_) -> parallelTreeMerge merge x nextLevel
  where
    pairUp []       = []
    pairUp [a]      = [Left a]
    pairUp (a:b:rs) = Right (a, b) : pairUp rs

-- | Partition @bs@ into up to @k@ monotonically increasing byte offsets aligned
-- immediately after @0x0A@ (@'\n'@) boundaries.
splitOffsetsOnNewlines :: Int -> BS.ByteString -> [Int]
splitOffsetsOnNewlines k bs
  | k <= 1 || BS.null bs = [0, BS.length bs]
  | otherwise = 0 : go k 0
  where
    !len = BS.length bs
    go 1 _ = [len]
    go !n !off
      | off >= len = []
      | otherwise  =
          let !remLen = len - off
              !target = off + remLen `div` n
          in if target >= len
               then [len]
               else case BS.elemIndex 0x0A (BS.drop target bs) of
                      Nothing  -> [len]
                      Just rel ->
                        let !cut = target + rel + 1
                        in cut : go (n - 1) cut

-- | Slice @bs@ into non-empty @(startOffset, slice)@ pairs from a monotonic
-- list of byte boundaries produced by 'splitOffsetsOnNewlines'.
sliceFromBoundsWithStart :: BS.ByteString -> [Int] -> [(Int, BS.ByteString)]
sliceFromBoundsWithStart bs = go
  where
    go (a:b:rest)
      | b > a     = (a, BS.take (b - a) (BS.drop a bs)) : go (b:rest)
      | otherwise = go (b:rest)
    go _ = []
