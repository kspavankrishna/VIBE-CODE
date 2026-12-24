module EntrySurface
  ( entrySpecifiers
  , fillStar
  ) where

import Prelude

import Data.Array as Array
import Data.Foldable (any)
import Data.Maybe (Maybe(..), isJust, maybe)
import Data.Set (Set)
import Data.Set as Set
import Data.String (Pattern(..), Replacement(..))
import Data.String as String
import Data.Argonaut.Core (Json, caseJson)
import Data.Tuple (Tuple(..))
import ExportsResolver (ExportsShape(..), classifyExports)
import Foreign.Object as Object
import PackageTree (PackageTree, fileExists)

-- | Every specifier a consumer could plausibly write against this package. The set may hold
-- | paths that do not resolve. The resolver decides, this only has to avoid missing any.
entrySpecifiers :: PackageTree -> Set String
entrySpecifiers tree = Set.fromFoldable ([ ".", "./package.json" ] <> fromShape)
  where
  files = Array.fromFoldable tree.files
  fromShape = case classifyExports <$> tree.exports of
    Nothing -> files >>= spellings tree
    Just (Malformed _) -> []
    Just (Subpaths subpaths) -> Array.concatMap (fromKey files) (Object.toUnfoldable subpaths)

fromKey :: Array String -> Tuple String Json -> Array String
fromKey files (Tuple key target)
  | String.contains (Pattern "*") key =
      Array.nub (stringLeaves target >>= \leaf -> Array.mapMaybe (specifierFrom key leaf) files)
  | isJust (String.stripSuffix (Pattern "/") key) =
      Array.nub (stringLeaves target >>= \leaf ->
        Array.mapMaybe (\file -> if importable file then append key <$> String.stripPrefix (Pattern leaf) file else Nothing) files)
  | otherwise = [ key ]

specifierFrom :: String -> String -> String -> Maybe String
specifierFrom key leaf file
  | importable file || String.contains (Pattern ".d.") leaf =
      (\match -> String.replace (Pattern "*") (Replacement match) key) <$> fillStar leaf file
  | otherwise = Nothing

stringLeaves :: Json -> Array String
stringLeaves json =
  caseJson (const []) (const []) (const []) Array.singleton
    (Array.concatMap stringLeaves)
    (Array.concatMap stringLeaves <<< Object.values)
    json

-- | Solves a target such as "./dist/*/*.js" for the one text that turns it into the file.
fillStar :: String -> String -> Maybe String
fillStar target file = do
  pieces <- Array.uncons (String.split (Pattern "*") target)
  let
    stars = Array.length pieces.tail
    spare = String.length file - String.length target + stars
  if stars == 0 || spare <= 0 || spare `mod` stars /= 0 then Nothing
  else do
    let match = String.take (spare / stars) (String.drop (String.length pieces.head) file)
    if String.replaceAll (Pattern "*") (Replacement match) target == file then Just match else Nothing

-- Without an exports field a file answers to its full path, its path without the extension
-- and, for an index file, its directory. Declarations only count when they stand alone.
spellings :: PackageTree -> String -> Array String
spellings tree file = case stripAny [ ".d.ts", ".d.mts", ".d.cts" ] file, String.stripSuffix (Pattern "/package.json") file of
  Just stem, _
    | any (\extension -> fileExists tree (stem <> extension)) [ ".js", ".cjs", ".mjs", ".json" ] -> []
    | otherwise -> bare stem
  _, Just "." -> []
  _, Just folder -> [ folder, file ]
  _, _
    | importable file -> Array.snoc (maybe [] bare (stripAny [ ".js", ".json", ".node" ] file)) file
    | otherwise -> []
  where
  stripAny suffixes text = Array.findMap (\suffix -> String.stripSuffix (Pattern suffix) text) suffixes
  bare stem = case String.stripSuffix (Pattern "/index") stem of
    Just folder | folder /= "." -> [ folder, stem ]
    _ -> [ stem ]

importable :: String -> Boolean
importable file =
  any (\extension -> isJust (String.stripSuffix (Pattern extension) file))
    [ ".js", ".mjs", ".cjs", ".jsx", ".json", ".node", ".wasm", ".css" ]
