module PackageTree
  ( PackageTree
  , buildTree
  , field
  , fileExists
  , directoryExists
  , joinWithin
  , loadPackage
  , manifestAt
  , parentDirectory
  , stringField
  ) where

import Prelude

import Data.Argonaut.Core (Json, isNull, toObject, toString)
import Data.Argonaut.Parser (jsonParser)
import Data.Array as Array
import Data.Either (Either(..), hush)
import Data.Foldable (foldl)
import Data.Int as Int
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..), fromMaybe, isJust, maybe)
import Data.Set (Set)
import Data.Set as Set
import Data.String (Pattern(..))
import Data.String as String
import Data.String.CodeUnits as CodeUnits
import Data.Traversable (traverse)
import Data.Tuple (Tuple(..))
import Effect (Effect)
import Effect.Exception (error, throwException)
import Foreign.Object as Object

foreign import data Bytes :: Type

foreign import isDirectoryImpl :: String -> Effect Boolean
foreign import readBytes :: String -> Effect Bytes
foreign import readUtf8 :: String -> Effect String
foreign import gunzipWithin :: Int -> Bytes -> Effect Bytes
foreign import byteLength :: Bytes -> Int
foreign import sliceUtf8 :: Int -> Int -> Bytes -> String
foreign import sliceBinary :: Int -> Int -> Bytes -> String
foreign import listFilesImpl :: String -> Effect (Array String)

type PackageTree =
  { name :: String
  , version :: String
  , exports :: Maybe Json
  , files :: Set String
  , directories :: Set String
  , manifests :: Map String (Object.Object Json)
  }

type Entry = { path :: String, text :: Maybe String }

maxUnpackedBytes :: Int
maxUnpackedBytes = 1073741824

blockSize :: Int
blockSize = 512

buildTree :: String -> Array Entry -> Either String PackageTree
buildTree label entries = do
  rootText <- case Array.find (\e -> e.path == "./package.json") entries >>= _.text of
    Nothing -> Left (label <> ": no package.json at the package root")
    Just text -> Right text
  rootJson <- case jsonParser (stripBom rootText) of
    Left err -> Left (label <> ": package.json is not valid JSON: " <> err)
    Right json -> Right json
  root <- case toObject rootJson of
    Nothing -> Left (label <> ": package.json is not a JSON object")
    Just object -> Right object
  let
    files = Set.fromFoldable (map _.path entries)
    nested = Array.mapMaybe parseManifest entries
  pure
    { name: fromMaybe "(unnamed)" (Object.lookup "name" root >>= toString)
    , version: fromMaybe "" (Object.lookup "version" root >>= toString)
    , exports: Object.lookup "exports" root >>= \json -> if isNull json then Nothing else Just json
    , files
    , directories: foldl addAncestors (Set.singleton ".") (map _.path entries)
    , manifests: Map.insert "." root (Map.fromFoldable nested)
    }
  where
  parseManifest entry = do
    text <- entry.text
    object <- hush (jsonParser (stripBom text)) >>= toObject
    pure (Tuple (parentDirectory entry.path) object)

addAncestors :: Set String -> String -> Set String
addAncestors known path =
  let
    parent = parentDirectory path
  in
    if Set.member parent known then known
    else addAncestors (Set.insert parent known) parent

stripBom :: String -> String
stripBom text = fromMaybe text (String.stripPrefix (Pattern "\xFEFF") text)

parentDirectory :: String -> String
parentDirectory path = case String.lastIndexOf (Pattern "/") path of
  Just index -> String.take index path
  Nothing -> "."

fileExists :: PackageTree -> String -> Boolean
fileExists tree path = Set.member path tree.files

directoryExists :: PackageTree -> String -> Boolean
directoryExists tree path = Set.member path tree.directories

manifestAt :: PackageTree -> String -> Maybe (Object.Object Json)
manifestAt tree directory = Map.lookup directory tree.manifests

field :: PackageTree -> String -> String -> Maybe Json
field tree directory key = manifestAt tree directory >>= Object.lookup key

stringField :: PackageTree -> String -> String -> Maybe String
stringField tree directory key = case field tree directory key >>= toString of
  Just "" -> Nothing
  other -> other

-- | Joins a relative path onto a directory inside the package. Nothing means the
-- | path escaped the package root, which no resolver should follow for a published file.
joinWithin :: String -> String -> Maybe String
joinWithin base relative =
  map render (foldl step (Just (segments base)) (String.split (Pattern "/") relative))
  where
  segments = Array.filter (\s -> s /= "" && s /= ".") <<< String.split (Pattern "/")
  step acc part = acc >>= \parts -> case part of
    "" -> Just parts
    "." -> Just parts
    ".." -> map _.init (Array.unsnoc parts)
    other -> Just (Array.snoc parts other)
  render parts = if Array.null parts then "." else "./" <> String.joinWith "/" parts

-- | Accepts an npm pack tarball or an unpacked directory.
loadPackage :: String -> Effect PackageTree
loadPackage target = do
  directory <- isDirectoryImpl target
  entries <- if directory then fromDirectory else fromTarball
  orThrow (buildTree target entries)
  where
  orThrow :: forall a. Either String a -> Effect a
  orThrow = case _ of
    Left message -> throwException (error message)
    Right value -> pure value

  fromDirectory = do
    names <- listFilesImpl target
    traverse
      ( \name ->
          if isManifest name then do
            text <- readUtf8 (target <> "/" <> name)
            pure { path: "./" <> name, text: Just text }
          else pure { path: "./" <> name, text: Nothing }
      )
      names

  fromTarball = do
    raw <- readBytes target
    bytes <- gunzipWithin maxUnpackedBytes raw
    orThrow (case readTar bytes of
      Left message -> Left (target <> ": " <> message)
      Right entries -> Right entries)

isManifest :: String -> Boolean
isManifest name = name == "package.json" || isJust (String.stripSuffix (Pattern "/package.json") name)

type TarState =
  { offset :: Int
  , longName :: Maybe String
  , entries :: Array Entry
  }

data TarStep = More TarState | Finished (Array Entry) | Corrupt String

readTar :: Bytes -> Either String (Array Entry)
readTar bytes = go { offset: 0, longName: Nothing, entries: [] }
  where
  total = byteLength bytes

  go state = case readEntry state of
    More next -> go next
    Finished entries -> Right entries
    Corrupt message -> Left message

  readEntry state
    | state.offset + blockSize > total =
        if Array.null state.entries then Corrupt "not a tar archive" else Finished state.entries
    | sliceBinary state.offset (state.offset + 1) bytes == "\x0" = Finished state.entries
    | otherwise = case parseOctal (text 124 12) of
        Nothing -> Corrupt ("unreadable tar header at byte " <> show state.offset)
        Just size ->
          let
            bodyStart = state.offset + blockSize
            bodyEnd = bodyStart + size
            advance = state { offset = bodyStart + blockSize * ((size + blockSize - 1) / blockSize) }
            body = sliceUtf8 bodyStart bodyEnd bytes
            path = fromMaybe headerPath state.longName
          in
            if text 257 5 /= "ustar" then Corrupt ("missing ustar magic at byte " <> show state.offset)
            else if bodyEnd > total then Corrupt ("truncated archive while reading " <> path)
            else case text 156 1 of
              "x" -> More (advance { longName = paxPath bodyStart bodyEnd })
              "L" -> More (advance { longName = Just (untilNul body) })
              "g" -> More advance
              kind | kind == "0" || kind == "" || kind == "7" ->
                More
                  ( advance
                      { longName = Nothing
                      , entries = case joinWithin "." (dropRoot path) of
                          Just inside | inside /= "." ->
                            Array.snoc state.entries
                              { path: inside
                              , text: if isManifest (String.drop 2 inside) then Just body else Nothing
                              }
                          _ -> state.entries
                      }
                  )
              _ -> More (advance { longName = Nothing })
    where
    text start length = untilNul (sliceUtf8 (state.offset + start) (state.offset + start + length) bytes)
    headerPath = case text 345 155 of
      "" -> text 0 100
      prefix -> prefix <> "/" <> text 0 100

  -- Pax records are "<length> <key>=<value>\n" where length counts bytes, not characters.
  paxPath start end
    | start >= end = Nothing
    | otherwise =
        let
          window = sliceBinary start (min end (start + 20)) bytes
        in
          case String.indexOf (Pattern " ") window of
            Nothing -> Nothing
            Just space -> case Int.fromString (String.take space window) of
              Just length | length > space + 1 && start + length <= end ->
                case String.stripPrefix (Pattern "path=") (sliceUtf8 (start + space + 1) (start + length - 1) bytes) of
                  Just path -> Just path
                  Nothing -> paxPath (start + length) end
              _ -> Nothing

-- npm always packs under one top level folder. It is usually "package" but not always.
dropRoot :: String -> String
dropRoot path = maybe path (\index -> String.drop (index + 1) path) (String.indexOf (Pattern "/") path)

untilNul :: String -> String
untilNul = CodeUnits.takeWhile (_ /= '\x0')

parseOctal :: String -> Maybe Int
parseOctal raw = case String.trim raw of
  "" -> Just 0
  digits -> Int.fromStringAs Int.octal digits
