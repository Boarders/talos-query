{-# LANGUAGE LambdaCase #-}

-- | Zero-extra-dependency Haddock doctest runner for @talos-query@.
--
-- Scans public API modules under @src/@ (skipping @FastCsv.hs@, @HashAgg.hs@,
-- and @Internal/@) for standard Haddock @-- >>>@ examples (including hidden
-- @-- $setup@ sections and multi-line @:{ ... :}@ blocks) and evaluates each
-- module in a single GHCi session linked against the already-compiled native
-- @talos-query@, @talos-csv@, and @talos@ libraries (so native 128-bit SIMD
-- works directly without GHCi bytecode limitations).
module Main (main) where

import Control.Exception (IOException, catch)
import Control.Monad (forM, unless, when)
import Data.Char (isSpace)
import Data.List (intercalate, isPrefixOf, nub, sort)
import Data.Version (showVersion)
import System.Directory (doesDirectoryExist, findExecutable, listDirectory)
import System.Environment (getExecutablePath, lookupEnv)
import System.Exit (ExitCode(..), exitFailure)
import System.FilePath ((</>), splitSearchPath, takeDirectory, takeExtension)
import System.Info (fullCompilerVersion)
import System.Process (proc, readCreateProcessWithExitCode)

--------------------------------------------------------------------------------
-- Doctest AST & Haddock comment parser
--------------------------------------------------------------------------------

data DocExample = DocExample
  { exFile     :: !FilePath
  , exLine     :: !Int
  , exIsSetup  :: !Bool     -- ^ True iff inside a @-- $setup@ Haddock chunk
  , exExpr     :: ![String] -- ^ One or more GHCi lines (supports :{ ... :})
  , exExpected :: ![String] -- ^ Expected stdout lines (empty for setup/bindings)
  } deriving (Show, Eq)

-- | Extract all @>>>@ doctest examples from a Haskell source file.
-- @$setup@ examples are placed first (matching Haddock/doctest semantics so
-- imports and extensions in @$setup@ are in scope for module-header examples too).
parseDocExamples :: FilePath -> String -> [DocExample]
parseDocExamples path content =
  let allExs = go False (zip [1 :: Int ..] (lines content))
  in filter exIsSetup allExs ++ filter (not . exIsSetup) allExs
  where
    -- Strip leading Haddock/line comment prefix ("--", "-- |", "-- ^")
    stripComment :: String -> Maybe String
    stripComment raw =
      let trimmed = dropWhile isSpace raw
      in case trimmed of
           ('-' : '-' : rest) ->
             let r1 = case rest of
                        (' ' : '|' : r) -> r
                        (' ' : '^' : r) -> r
                        ('|' : r)       -> r
                        ('^' : r)       -> r
                        r               -> r
             in Just (dropLeadingSpace r1)
           _ -> Nothing

    dropLeadingSpace (' ' : cs) = cs
    dropLeadingSpace cs         = cs

    isPrompt :: String -> Maybe String
    isPrompt s =
      let s' = dropWhile isSpace s
      in if ">>>" `isPrefixOf` s'
           then Just (dropLeadingSpace (drop 3 s'))
           else Nothing

    go :: Bool -> [(Int, String)] -> [DocExample]
    go _ [] = []
    go inSetup ((ln, raw) : rest) =
      case stripComment raw of
        Nothing -> go False rest
        Just cLine
          | trim cLine == "$setup" -> go True rest
          | "$" `isPrefixOf` trim cLine -> go False rest
          | otherwise ->
              case isPrompt cLine of
                Nothing -> go inSetup rest
                Just firstExpr ->
                  let (exprRest, afterExpr) =
                        if trim firstExpr == ":{"
                          then collectMultiLine rest
                          else ([], rest)
                      (expected, afterExpected) = collectExpected afterExpr
                      ex = DocExample
                        { exFile     = path
                        , exLine     = ln
                        , exIsSetup  = inSetup
                        , exExpr     = firstExpr : exprRest
                        , exExpected = expected
                        }
                  in ex : go inSetup afterExpected

    collectMultiLine :: [(Int, String)] -> ([String], [(Int, String)])
    collectMultiLine [] = ([], [])
    collectMultiLine ((_, raw) : rest) =
      case stripComment raw of
        Just cLine ->
          let line = case isPrompt cLine of { Just p -> p; Nothing -> cLine }
          in if trim line == ":}"
               then ([line], rest)
               else
                 let (more, remLines) = collectMultiLine rest
                 in (line : more, remLines)
        Nothing -> ([], rest)

    collectExpected :: [(Int, String)] -> ([String], [(Int, String)])
    collectExpected [] = ([], [])
    collectExpected allLines@((_, raw) : rest) =
      case stripComment raw of
        Nothing -> ([], allLines)
        Just cLine
          | isJustPrompt cLine -> ([], allLines)
          | all isSpace cLine  -> ([], rest)
          | trim cLine == "<BLANKLINE>" ->
              let (more, remLines) = collectExpected rest
              in ("" : more, remLines)
          | otherwise ->
              let (more, remLines) = collectExpected rest
              in (trimEnd cLine : more, remLines)

    isJustPrompt s = case isPrompt s of { Just _ -> True; Nothing -> False }

trim :: String -> String
trim = reverse . dropWhile isSpace . reverse . dropWhile isSpace

trimEnd :: String -> String
trimEnd = reverse . dropWhile isSpace . reverse

--------------------------------------------------------------------------------
-- Discovering GHC and the active Cabal package databases
--------------------------------------------------------------------------------

-- | Locate the exact GHC binary matching the compiler that built this test
-- runner (@fullCompilerVersion@), avoiding mismatched system GHC versions.
discoverGhc :: IO FilePath
discoverGhc = do
  let targetVer = showVersion fullCompilerVersion
  mEnv <- lookupEnv "GHC"
  case mEnv of
    Just p | not (null p) -> pure p
    _ -> do
      direct <- mapM findExecutable ["ghc-" ++ targetVer, "ghc"]
      mPath  <- lookupEnv "PATH"
      pathDirs <- case mPath of
        Nothing -> pure []
        Just ps -> filterM doesDirectoryExist (splitSearchPath ps)
      ghcNamed <- fmap concat $ forM pathDirs $ \d -> do
        entries <- listDirectory d `catch` (\(_ :: IOException) -> pure [])
        pure [ d </> e
             | e <- sort entries
             , "ghc-" `isPrefixOf` e
             , not ("ghc-pkg" `isPrefixOf` e)
             , not ("ghc-iserv" `isPrefixOf` e)
             ]
      let allCandidates = nub ([p | Just p <- direct] ++ ghcNamed)
      match <- findMatchingVer targetVer allCandidates
      case match of
        Just p  -> pure p
        Nothing -> case allCandidates of
          (p : _) -> pure p
          []      -> pure "ghc"
  where
    findMatchingVer _ [] = pure Nothing
    findMatchingVer target (p : ps) = do
      res <- (Just <$> readCreateProcessWithExitCode (proc p ["--numeric-version"]) "")
               `catch` (\(_ :: IOException) -> pure Nothing)
      case res of
        Just (ExitSuccess, out, _) | trim out == target -> pure (Just p)
        _                                                -> findMatchingVer target ps

    filterM _ []     = pure []
    filterM p (x:xs) = do
      ok <- p x
      rest <- filterM p xs
      pure (if ok then x : rest else rest)

-- | Locate the Cabal store packagedb(s), local project build packagedb
-- (containing both @talos-query@ and @talos-csv@ from @cabal.project@), and
-- exact unit-id package flags matching the compiled @talos-query@ library
-- (avoiding ABI mismatches when multiple store hashes of @vector@ etc. exist).
-- Note: Cabal >= 3.12 names store subdirs @ghc-<ver>-<hash>@.
discoverPackageArgs :: IO [String]
discoverPackageArgs = do
  mEnv <- lookupEnv "GHC_ENVIRONMENT"
  case mEnv of
    Just envPath | not (null envPath) ->
      pure (["-package-env=" ++ envPath] ++ fallbackPkgFlags)
    _ -> do
      exe <- getExecutablePath
      let ghcTag = "ghc-" ++ showVersion fullCompilerVersion
          ancestors = take 16 (iterate takeDirectory exe)
      localDbs <- filterM doesDirectoryExist
        [ d </> "packagedb" </> ghcTag | d <- ancestors ]
      mStoreEnv <- lookupEnv "CABAL_STORE_DIR"
      mCabalDir <- lookupEnv "CABAL_DIR"
      mXdgCache <- lookupEnv "XDG_CACHE_HOME"
      mXdgState <- lookupEnv "XDG_STATE_HOME"
      mHome     <- lookupEnv "HOME"
      let storeRoots =
            [ p | Just p <- [mStoreEnv], not (null p) ]
            ++ [ p </> "store" | Just p <- [mCabalDir], not (null p) ]
            ++ [ p </> "cabal" </> "store" | Just p <- [mXdgState], not (null p) ]
            ++ [ p </> "cabal" </> "store" | Just p <- [mXdgCache], not (null p) ]
            ++ concat
                 [ [ h </> ".cabal" </> "store"
                   , h </> ".local" </> "state" </> "cabal" </> "store"
                   , h </> ".cache" </> "cabal" </> "store"
                   , h </> "Library" </> "Caches" </> "cabal" </> "store"
                   ]
                 | Just h <- [mHome]
                 ]
      existingRoots <- filterM doesDirectoryExist storeRoots
      storeDbs <- fmap concat $ forM existingRoots $ \root -> do
        entries <- listDirectory root `catch` (\(_ :: IOException) -> pure [])
        let matching = [ root </> e </> "package.db" | e <- sort entries, ghcTag `isPrefixOf` e ]
        filterM doesDirectoryExist matching
      let dbs = nub (storeDbs ++ take 1 localDbs)
          dbFlags = concatMap (\db -> ["-package-db", db]) dbs
      unitIds <- case localDbs of
        (ldb : _) -> readLibraryUnitIds ldb
        []        -> pure []
      let pkgFlags =
            if null unitIds
              then fallbackPkgFlags
              else "-hide-all-packages" : concatMap (\u -> ["-package-id", u]) unitIds
      pure (dbFlags ++ pkgFlags)
  where
    fallbackPkgFlags =
      [ "-package", "talos-query"
      , "-package", "talos-csv"
      , "-package", "talos"
      , "-package", "bytestring"
      , "-package", "text"
      , "-package", "containers"
      , "-package", "vector"
      , "-package", "primitive"
      , "-package", "unordered-containers"
      ]

    readLibraryUnitIds :: FilePath -> IO [String]
    readLibraryUnitIds ldb = do
      entries <- listDirectory ldb `catch` (\(_ :: IOException) -> pure [])
      let confs = sort [ ldb </> e | e <- entries, "talos-query-" `isPrefixOf` e, takeExtension e == ".conf" ]
      case reverse confs of
        []       -> pure []
        (cf : _) -> do
          txt <- readFile cf `catch` (\(_ :: IOException) -> pure "")
          pure (nub (parseConfUnits (lines txt)))

    parseConfUnits :: [String] -> [String]
    parseConfUnits = go False
      where
        go _ [] = []
        go inDeps (l : ls)
          | "id:" `isPrefixOf` l =
              words (drop 3 l) ++ go False ls
          | "depends:" `isPrefixOf` l =
              words (drop 8 l) ++ go True ls
          | inDeps, (c : _) <- l, isSpace c =
              words l ++ go True ls
          | otherwise =
              go False ls

    filterM _ []     = pure []
    filterM p (x:xs) = do
      ok <- p x
      rest <- filterM p xs
      pure (if ok then x : rest else rest)

--------------------------------------------------------------------------------
-- Executing all examples of a module in one GHCi session
--------------------------------------------------------------------------------

sentinelPrefix :: String
sentinelPrefix = "___TALOS_QUERY_DOCTEST_MARKER_"

runModuleExamples :: FilePath -> [String] -> FilePath -> [DocExample] -> IO (Int, [String])
runModuleExamples ghcExe pkgArgs modPath examples = do
  let script = unlines $
        [ ":set prompt \"\""
        , ":set prompt-cont \"\""
        ]
        ++ concatMap renderExample (zip [0 :: Int ..] examples)
        ++ [":quit"]
      args =
        [ "--interactive"
        , "-v0"
        , "-ignore-dot-ghci"
        , "-fno-diagnostics-show-caret"
        ] ++ pkgArgs
  (ec, outStr, errStr) <- readCreateProcessWithExitCode (proc ghcExe args) script
  let !outLines = lines outStr
      !errTrim  = trim errStr
  let chunks = splitBySentinels (length examples) outLines
      failures =
        [ formatFailure ex actual
        | (ex, actual) <- zip examples chunks
        , not (matchesExpected (exExpected ex) actual)
        ]
        ++ [ modPath ++ ": GHCi stderr:\n" ++ errTrim | not (null errTrim) ]
        ++ [ modPath ++ ": GHCi exited with " ++ show ec | ec /= ExitSuccess ]
  pure (length examples, failures)
  where
    renderExample :: (Int, DocExample) -> [String]
    renderExample (idx, ex) =
      exExpr ex
        ++ [ "putStrLn \"" ++ sentinelPrefix ++ show idx ++ "___\"" ]

    splitBySentinels :: Int -> [String] -> [[String]]
    splitBySentinels n allOut = go 0 allOut []
      where
        go idx _ _ | idx >= n = []
        go idx [] acc = reverse acc : replicate (n - idx - 1) []
        go idx (l : ls) acc
          | l == sentinelPrefix ++ show idx ++ "___" =
              reverse acc : go (idx + 1) ls []
          | otherwise =
              go idx ls (trimEnd l : acc)

    matchesExpected :: [String] -> [String] -> Bool
    matchesExpected expLs actLs =
      let norm = dropWhileEnd null
      in norm expLs == norm actLs

    dropWhileEnd p = reverse . dropWhile p . reverse

    formatFailure :: DocExample -> [String] -> String
    formatFailure ex actual =
      unlines $
        [ exFile ex ++ ":" ++ show (exLine ex) ++ ": doctest failure"
        , "  expression:"
        ]
        ++ map ("    >>> " ++) (exExpr ex)
        ++ [ "  expected:" ]
        ++ (if null (exExpected ex) then ["    <no output>"] else map ("    " ++) (exExpected ex))
        ++ [ "  actual:" ]
        ++ (if null actual then ["    <no output>"] else map ("    " ++) actual)

--------------------------------------------------------------------------------
-- Public API module discovery (skips Internal/, FastCsv.hs, HashAgg.hs, dotfiles)
--------------------------------------------------------------------------------

skippedModules :: [FilePath]
skippedModules = ["FastCsv.hs", "HashAgg.hs"]

discoverPublicModules :: IO [FilePath]
discoverPublicModules = do
  hasSrc <- doesDirectoryExist "src"
  if not hasSrc
    then pure []
    else sort <$> walk "src"
  where
    walk dir = do
      entries <- listDirectory dir
      fmap concat $ forM entries $ \name ->
        if "." `isPrefixOf` name
          then pure []
          else do
            let full = dir </> name
            isDir <- doesDirectoryExist full
            if isDir
              then if name == "Internal" then pure [] else walk full
              else pure [full | takeExtension name == ".hs", name `notElem` skippedModules]

main :: IO ()
main = do
  modFiles <- discoverPublicModules
  when (null modFiles) $ do
    putStrLn "ERROR: No src/ directory or public modules found."
    exitFailure
  ghcExe  <- discoverGhc
  pkgArgs <- discoverPackageArgs
  results <- forM modFiles $ \path -> do
    src <- readFile path
    let examples = parseDocExamples path src
    if null examples
      then pure (path, 0, [])
      else do
        (n, errs) <- runModuleExamples ghcExe pkgArgs path examples
        pure (path, n, errs)
  let totalMods = length [() | (_, n, _) <- results, n > 0]
      totalExs  = sum [n | (_, n, _) <- results]
      allErrs   = concat [errs | (_, _, errs) <- results]
  when (totalExs == 0) $ do
    putStrLn "ERROR: Zero doctest examples discovered under src/."
    exitFailure
  unless (null allErrs) $ do
    putStrLn (intercalate "\n" allErrs)
    putStrLn $ "Doctests FAILED (" ++ show (length allErrs) ++ " failure(s) across "
               ++ show totalExs ++ " examples in " ++ show totalMods ++ " module(s))."
    exitFailure
  putStrLn $ "All " ++ show totalExs ++ " doctest examples passed across "
             ++ show totalMods ++ " public module(s)!"
