module ExportsResolver
  ( ExportsShape(..)
  , Failure(..)
  , Format(..)
  , Hit
  , Mode(..)
  , Profile
  , assumedTypeScript
  , classifyExports
  , comparePatternKeys
  , describeFailure
  , describeFormat
  , isTypesMode
  , matchPattern
  , resolve
  , validTarget
  ) where

import Prelude

import Data.Argonaut.Core (Json, caseJson, toArray, toObject, toString)
import Data.Array as Array
import Data.Either (Either(..))
import Data.Foldable (all, any, elem)
import Data.Int as Int
import Data.Maybe (Maybe(..), fromMaybe, isJust, maybe)
import Data.String (Pattern(..), Replacement(..))
import Data.String as String
import Data.String.CodeUnits as CodeUnits
import Data.Traversable (traverse)
import Data.Tuple (Tuple(..), fst, snd)
import Foreign.Object (Object)
import Foreign.Object as Object
import PackageTree (PackageTree, directoryExists, field, fileExists, joinWithin, manifestAt, parentDirectory, stringField)

data Mode = Esm | Cjs | Bundled | TypesEsm | TypesCjs | TypesBundled

derive instance eqMode :: Eq Mode

type Profile =
  { name :: String
  , mode :: Mode
  , conditions :: Array String
  , mainFields :: Array String
  }

data Format = EsModule | CommonJs | UndeclaredJs | Data | Native | Asset

derive instance eqFormat :: Eq Format
derive instance ordFormat :: Ord Format

data Failure
  = NotExported
  | InvalidTarget String
  | InvalidConfig String
  | InvalidSpecifier
  | MissingFile String
  | DirectoryTarget String
  | RequireOfEsm String
  | Untyped String
  | NotLoadable String

derive instance eqFailure :: Eq Failure
derive instance ordFailure :: Ord Failure

type Hit = { file :: String, format :: Format, trace :: Array String }

describeFormat :: Format -> String
describeFormat = case _ of
  EsModule -> "ESM"
  CommonJs -> "CommonJS"
  UndeclaredJs -> "JS, no type field"
  Data -> "JSON"
  Native -> "native addon"
  Asset -> "asset"

describeFailure :: Failure -> String
describeFailure = case _ of
  NotExported -> "not exported"
  InvalidTarget target -> "invalid exports target " <> target
  InvalidConfig reason -> "invalid exports field: " <> reason
  InvalidSpecifier -> "invalid specifier"
  MissingFile file -> "exports point at " <> file <> " which is not in the package"
  DirectoryTarget file -> "resolves to the directory " <> file
  RequireOfEsm file -> "require() lands on the ES module " <> file
  Untyped file -> "no declaration file for " <> file
  NotLoadable file -> file <> " is not a module this runtime can load"

isTypesMode :: Mode -> Boolean
isTypesMode mode = mode == TypesEsm || mode == TypesCjs || mode == TypesBundled

-- | What an exports field means before any subpath is looked up.
data ExportsShape
  = Subpaths (Object Json)
  | Malformed String

classifyExports :: Json -> ExportsShape
classifyExports json = case toObject json of
  Nothing
    | isJust (toString json) || isJust (toArray json) -> Subpaths (Object.singleton "." json)
    | otherwise -> Subpaths Object.empty
  Just object ->
    let
      keys = Object.keys object
      dotted = Array.filter (\key -> String.take 1 key == ".") keys
    in
      if Array.null keys then Subpaths Object.empty
      else if Array.null dotted then Subpaths (Object.singleton "." json)
      else if Array.length dotted == Array.length keys then Subpaths object
      else Malformed "subpath keys and condition keys are mixed at the top level"

-- The exports field is read once per package. A large map has hundreds of keys and gets
-- asked thousands of questions.
type Prepared = { shape :: ExportsShape, subpaths :: Subpaths }

type Subpaths = { exact :: Object Json, wildcards :: Array String }

prepare :: Json -> Prepared
prepare json = { shape, subpaths: { exact: object, wildcards: Array.sortBy comparePatternKeys (Array.filter wild (Object.keys object)) } }
  where
  shape = classifyExports json
  object = case shape of
    Subpaths found -> found
    Malformed _ -> Object.empty
  wild key = hasStar key || endsWith "/" key

-- | Answers what one consumer gets for one specifier. Apply it to a package once and reuse
-- | the result, that is where the exports field is parsed.
resolve :: PackageTree -> Profile -> String -> Either Failure Hit
resolve tree =
  let
    prepared = Tuple <*> prepare <$> tree.exports
  in
    \profile specifier -> case Array.find (present profile <<< fst) (Array.fromFoldable prepared) of
      Nothing -> legacyResolve tree profile specifier >>= loadable profile
      Just (Tuple _ { shape, subpaths }) -> case shape of
        Malformed reason -> Left (InvalidConfig reason)
        Subpaths _
          | isTypesMode profile.mode -> typesFromExports tree profile subpaths specifier
          | otherwise -> do
              found <- lookupSubpath (Found <<< _.located) profile subpaths specifier
              file <- decodeTarget found.target
              finalize tree profile (found { target = file }) >>= loadable profile
  where
  -- Node ignores an exports field that is a bare boolean or number. TypeScript ignores
  -- anything falsy and bundlers treat every value as a map.
  present profile
    | isTypesMode profile.mode = truthy
    | profile.mode == Bundled = const true
    | otherwise = structured
  structured = caseJson (const false) (const false) (const false) (const true) (const true) (const true)
  truthy = caseJson (const false) identity (_ /= 0.0) (_ /= "") (const true) (const true)

-- TypeScript differs from Node here. A branch that leads nowhere is skipped, not final, and
-- the whole tree is searched for declarations before any JavaScript file is considered.
typesFromExports :: PackageTree -> Profile -> Subpaths -> String -> Either Failure Hit
typesFromExports tree profile subpaths specifier =
  case search (declarationFor tree) of
    Right found -> Right (hitFor tree profile found.trace found.target)
    Left _ -> case search existing of
      Right found -> Left (Untyped found.target)
      Left _ -> case lookupSubpath (Found <<< _.located) profile subpaths specifier of
        Right found -> Left (MissingFile found.target)
        Left failure -> Left failure
  where
  existing path = if fileExists tree path then Just path else Nothing
  search probe = lookupSubpath (probed probe) profile subpaths specifier
  probed probe { located } = case joinWithin "." located.target >>= probe of
    Just file -> Found (located { target = file })
    Nothing -> Undefined

-- Node before 20.19 and Jest cannot require() an ES module. The module-sync condition is
-- set by exactly the Node versions that can, so it doubles as the capability flag.
loadable :: Profile -> Hit -> Either Failure Hit
loadable profile hit
  | hit.format == Asset && (profile.mode == Esm || profile.mode == Cjs) = Left (NotLoadable hit.file)
  | profile.mode == Cjs && hit.format == EsModule && not (elem "module-sync" profile.conditions) =
      Left (RequireOfEsm hit.file)
  | otherwise = Right hit

-- PACKAGE_IMPORTS_EXPORTS_RESOLVE -----------------------------------------------------

-- A trailing slash mapping is inexact: bundlers go on to try extensions behind it.
type Located = { target :: String, trace :: Array String, inexact :: Boolean }

data Outcome
  = Undefined
  | Blocked
  | Found Located
  | Failed Failure

-- Decides whether a target string settles the search. Node always says yes.
type Accept = { located :: Located } -> Outcome

lookupSubpath :: Accept -> Profile -> Subpaths -> String -> Either Failure Located
lookupSubpath accept profile { exact, wildcards } specifier =
  case Object.lookup specifier exact of
    Just target | not (hasStar specifier) && not (endsWith "/" specifier) ->
      settle (resolveTarget accept profile Whole target)
    _ -> case Array.find matches wildcards of
      Nothing -> Left NotExported
      Just key -> case Object.lookup key exact of
        Nothing -> Left NotExported
        Just target -> settle (resolveTarget accept profile (capture key) target)
  where
  folders = profile.mode /= Esm && profile.mode /= Cjs

  matches key
    | hasStar key = isJust (cover key)
    | otherwise = folders && endsWith "/" key && isJust (String.stripPrefix (Pattern key) specifier)

  -- TypeScript lets a star stand for nothing. Node wants at least one character.
  cover key = if isTypesMode profile.mode then splitOnStar key specifier else matchPattern key specifier

  capture key = case cover key of
    Just match -> Star match
    Nothing -> Folder (String.drop (String.length key) specifier)

  settle = case _ of
    Undefined -> Left NotExported
    Blocked -> Left NotExported
    Found located -> Right located
    Failed failure -> Left failure

data Capture = Whole | Star String | Folder String

-- | Matches a specifier against a key holding one star and returns what the star covered.
matchPattern :: String -> String -> Maybe String
matchPattern key specifier = case splitOnStar key specifier of
  Just "" -> Nothing
  other -> other

splitOnStar :: String -> String -> Maybe String
splitOnStar key specifier = do
  star <- String.indexOf (Pattern "*") key
  let
    base = String.take star key
    trailer = String.drop (star + 1) key
  rest <- String.stripPrefix (Pattern base) specifier
  if hasStar trailer then Nothing
  else String.stripSuffix (Pattern trailer) rest

-- | Longest literal prefix first, then the longer key, exactly as PATTERN_KEY_COMPARE does.
comparePatternKeys :: String -> String -> Ordering
comparePatternKeys left right =
  compare (baseLength right) (baseLength left) <> compare (String.length right) (String.length left)
  where
  baseLength key = maybe (String.length key) (_ + 1) (String.indexOf (Pattern "*") key)

-- PACKAGE_TARGET_RESOLVE --------------------------------------------------------------

resolveTarget :: Accept -> Profile -> Capture -> Json -> Outcome
resolveTarget accept profile capture = go []
  where
  lenient = isTypesMode profile.mode

  -- What a dead end means to the enclosing object or array.
  deadEnd outcome = if lenient then Undefined else outcome

  safe = validSegments (profile.mode /= Esm && profile.mode /= Cjs)

  active key = key == "default" || elem key profile.conditions || versionedTypes key

  versionedTypes key = lenient && elem "types" profile.conditions &&
    maybe false satisfiesRange (String.stripPrefix (Pattern "types@") key)

  go trace json = caseJson
    (const (deadEnd Blocked))
    (const (deadEnd (Failed (InvalidTarget "that is a boolean"))))
    (const (deadEnd (Failed (InvalidTarget "that is a number"))))
    (fromString trace)
    (fromArray trace)
    (fromObject trace)
    json

  fromString trace target
    | not (maybe false safe (String.stripPrefix (Pattern "./") target)) =
        deadEnd (Failed (InvalidTarget (show target)))
    | otherwise = case capture of
        Whole -> accept { located: { target, trace, inexact: false } }
        Star match
          | not (safe match) -> deadEnd (Failed InvalidSpecifier)
          | otherwise -> accept
              { located: { target: String.replaceAll (Pattern "*") (Replacement match) target, trace, inexact: false } }
        Folder rest
          | not (endsWith "/" target) -> deadEnd (Failed InvalidSpecifier)
          | not (safe rest) -> deadEnd (Failed InvalidSpecifier)
          | otherwise -> accept { located: { target: target <> rest, trace, inexact: true } }

  -- An invalid entry is skipped, a null is remembered and the first real answer wins.
  -- A target whose file is missing still wins: Node never falls back for missing files.
  fromArray trace items = scan Undefined items
    where
    scan last remaining = case Array.uncons remaining of
      Nothing -> if Array.null items then deadEnd Blocked else last
      Just { head, tail } -> case go trace head of
        Undefined -> scan last tail
        Blocked -> scan Blocked tail
        Failed failure@(InvalidTarget _) -> scan (Failed failure) tail
        settled -> settled

  fromObject trace object
    | any isArrayIndex (Object.keys object) =
        Failed (InvalidConfig "numeric keys inside a conditions object")
    | otherwise = scan (entriesInOrder object)
        where
        scan entries = case Array.uncons entries of
          Nothing -> Undefined
          Just { head: Tuple key value, tail }
            | active key ->
                case go (Array.snoc trace key) value of
                  Undefined -> scan tail
                  settled -> settled
            | otherwise -> scan tail

entriesInOrder :: Object Json -> Array (Tuple String Json)
entriesInOrder object =
  Array.mapMaybe (\key -> Tuple key <$> Object.lookup key object) (Object.keys object)

isArrayIndex :: String -> Boolean
isArrayIndex key = case Int.fromString key of
  Just n -> n >= 0 && show n == key
  Nothing -> false

validTarget :: String -> Boolean
validTarget target = case String.stripPrefix (Pattern "./") target of
  Nothing -> false
  Just rest -> validSegments false rest

-- Empty segments are only deprecated in Node, so they pass here too. TypeScript and esbuild
-- compare segments literally where Node ignores case and percent encoding.
validSegments :: Boolean -> String -> Boolean
validSegments literal path =
  all (not <<< forbidden) (String.split (Pattern "/") (String.replaceAll (Pattern "\\") (Replacement "/") path))
  where
  fold = if literal then identity else String.toLower <<< percentDecode
  forbidden segment = elem (fold segment) [ ".", "..", "node_modules" ]

-- Targets are URLs, so %20 names a space. An encoded separator is an error in Node.
decodeTarget :: String -> Either Failure String
decodeTarget target
  | any (\bad -> String.contains (Pattern bad) (String.toLower target)) [ "%2f", "%5c" ] = Left InvalidSpecifier
  | otherwise = Right (percentDecode target)

percentDecode :: String -> String
percentDecode text = case Array.uncons (String.split (Pattern "%") text) of
  Nothing -> text
  Just { head, tail } -> head <> String.joinWith "" (map piece tail)
  where
  piece chunk =
    case Int.fromStringAs Int.hexadecimal (String.take 2 chunk) >>= asciiChar of
      Just char | String.length chunk >= 2 -> CodeUnits.singleton char <> String.drop 2 chunk
      _ -> "%" <> chunk
  asciiChar code
    | code < 32 || code > 126 = Nothing
    | otherwise = CodeUnits.charAt (code - 32) printable
  printable =
    " !\"#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\]^_`abcdefghijklmnopqrstuvwxyz{|}~"

-- Turning a target into a file ----------------------------------------------------------

finalize :: PackageTree -> Profile -> Located -> Either Failure Hit
finalize tree profile { target, trace, inexact } = do
  path <- maybe (Left (MissingFile target)) Right (joinWithin "." target)
  let candidates = if inexact then map (path <> _) ([ "" ] <> bundlerExtensions <> map ("/index" <> _) bundlerExtensions) else [ path ]
  case Array.find (fileExists tree) candidates of
    Just file -> Right (hitFor tree profile trace file)
    Nothing
      | directoryExists tree path -> Left (DirectoryTarget path)
      | otherwise -> Left (MissingFile path)

bundlerExtensions :: Array String
bundlerExtensions = [ ".js", ".json", ".mjs", ".wasm" ]

hitFor :: PackageTree -> Profile -> Array String -> String -> Hit
hitFor tree profile trace file = { file, format, trace }
  where
  raw = formatOf tree file
  format = if isTypesMode profile.mode && raw == UndeclaredJs then CommonJs else raw

formatOf :: PackageTree -> String -> Format
formatOf tree file
  | endsWithAny [ ".mjs", ".mts" ] file = EsModule
  | endsWithAny [ ".cjs", ".cts" ] file = CommonJs
  | endsWithAny [ ".json" ] file = Data
  | endsWithAny [ ".node", ".wasm" ] file = Native
  | endsWithAny [ ".js", ".jsx", ".ts", ".tsx" ] file || not (String.contains (Pattern ".") (baseName file)) =
      scopeFormat tree (parentDirectory file)
  | otherwise = Asset

-- The nearest package.json decides, even when it has no type field.
scopeFormat :: PackageTree -> String -> Format
scopeFormat tree directory = case manifestAt tree directory of
  Just manifest -> case Object.lookup "type" manifest >>= toString of
    Just "module" -> EsModule
    Just "commonjs" -> CommonJs
    _ -> UndeclaredJs
  Nothing
    | directory == "." -> UndeclaredJs
    | otherwise -> scopeFormat tree (parentDirectory directory)

-- TypeScript never reads the JavaScript. It swaps the extension and looks for a sibling.
declarationFor :: PackageTree -> String -> Maybe String
declarationFor tree path =
  if endsWithAny [ ".ts", ".tsx", ".mts", ".cts" ] path then existing path
  else Array.findMap attempt
    [ Tuple ".js" [ ".ts", ".tsx", ".d.ts" ]
    , Tuple ".jsx" [ ".tsx", ".ts", ".d.ts" ]
    , Tuple ".mjs" [ ".mts", ".d.mts" ]
    , Tuple ".cjs" [ ".cts", ".d.cts" ]
    , Tuple ".json" [ ".d.json.ts", ".json" ]
    , Tuple ".css" [ ".d.css.ts" ]
    ]
  where
  attempt (Tuple suffix replacements) = do
    stem <- String.stripSuffix (Pattern suffix) path
    Array.findMap (\extension -> existing (stem <> extension)) replacements
  existing candidate = if fileExists tree candidate then Just candidate else Nothing

-- Packages without an exports field -------------------------------------------------------

legacyResolve :: PackageTree -> Profile -> String -> Either Failure Hit
legacyResolve tree profile specifier
  | endsWith "/" specifier = Left InvalidSpecifier
  | otherwise = case joinWithin "." specifier of
      Nothing -> Left InvalidSpecifier
      Just path -> case profile.mode of
        Esm -> esmLegacy path
        Cjs -> packed nodeExtensions path
        Bundled -> packed bundlerExtensions path
        _ -> typesLegacy path
  where
  nodeExtensions = [ ".js", ".json", ".node" ]

  hit trace file = Right (hitFor tree profile trace file)

  existing candidate = if fileExists tree candidate then Just candidate else Nothing

  withExtensions extensions path = Array.findMap (\e -> existing (path <> e)) extensions
  indexOf extensions path = withExtensions extensions (path <> "/index")

  esmLegacy "." =
    let
      fromMain = do
        main <- stringField tree "." "main"
        path <- joinWithin "." main
        existing path `orElse` withExtensions nodeExtensions path `orElse` indexOf nodeExtensions path
    in
      case fromMain of
        Just file -> hit [ "main" ] file
        Nothing -> maybe (Left (MissingFile "./index.js")) (hit []) (indexOf nodeExtensions ".")
  esmLegacy path
    | fileExists tree path = hit [] path
    | directoryExists tree path = Left (DirectoryTarget path)
    | otherwise = Left (MissingFile path)

  packed extensions path =
    case (if path == "." then Nothing else existing path `orElse` withExtensions extensions path) of
      Just file -> hit [] file
      Nothing -> case Array.findMap (mainFrom extensions path) profile.mainFields of
        Just (Tuple name file) -> hit [ name ] file
        Nothing -> maybe (Left (MissingFile path)) (hit []) (indexOf extensions path)

  mainFrom extensions directory name = do
    main <- stringField tree directory name
    path <- joinWithin directory main
    file <- existing path `orElse` withExtensions extensions path `orElse` indexOf extensions path
    pure (Tuple name file)

  -- Types ------------------------------------------------------------------------------

  strict = profile.mode == TypesEsm

  typesLegacy path = case typedPath path of
    Just (Tuple trace file) -> hit trace file
    Nothing -> Left case legacyResolve tree (profile { mode = runtimeMode, mainFields = [ "module", "main" ] }) specifier of
      Right found -> Untyped found.file
      Left failure -> failure
  runtimeMode = case profile.mode of
    TypesEsm -> Esm
    TypesCjs -> Cjs
    _ -> Bundled

  typedPath "." = rootTypes
  typedPath path
    | isJust (manifestAt tree path) =
        (Tuple [] <$> looseDeclaration (not strict) path) `orElse`
          typedDirectory { relaxed: relaxedAt path, index: not strict } path
  typedPath path = case versioned (String.drop 2 path) of
    Just mapped -> mapped
    Nothing -> (Tuple [] <$> looseDeclaration (not strict) path) `orElse`
      (if strict then Nothing else typedDirectory { relaxed: true, index: true } path)

  -- A typesVersions key that matches is final, even when nothing is found behind it.
  versioned bare = do
    mapping <- typesVersionsPaths tree
    targets <- mappedCandidates mapping bare
    pure (Tuple [ "typesVersions" ] <$> Array.findMap (\t -> joinWithin "." t >>= mappedFile) targets)

  mappedFile path =
    looseDeclaration (not strict) path `orElse`
      (if strict then Nothing else map snd (typedDirectory { relaxed: true, index: true } path))

  -- TypeScript relaxes ESM rules for the main lookup unless the package says type: module.
  rootTypes =
    let
      bare = case typesEntry "." >>= (\(Tuple _ value) -> joinWithin "." value) of
        Just path | path /= "." -> String.drop 2 path
        _ -> "index"
    in
      fromMaybe (typedDirectory { relaxed: relaxedAt ".", index: true } ".") (versioned bare)

  relaxedAt directory = not strict || stringField tree directory "type" /= Just "module"

  typesEntry directory =
    Array.findMap
      (\name -> Tuple name <$> stringField tree directory name)
      [ "typings", "types", "main" ]

  typedDirectory { relaxed, index } directory =
    let
      fromEntry = do
        Tuple name value <- typesEntry directory
        path <- joinWithin directory value
        file <- looseDeclaration relaxed path `orElse`
          (if relaxed then looseDeclaration true (path <> "/index") else Nothing)
        pure (Tuple [ name ] file)
    in
      fromEntry `orElse`
        (if index then Tuple [] <$> looseDeclaration true (directory <> "/index") else Nothing)

  looseDeclaration addExtension path =
    declarationFor tree path `orElse`
      (if addExtension then withExtensions [ ".ts", ".tsx", ".d.ts" ] path else Nothing)

orElse :: forall a. Maybe a -> Maybe a -> Maybe a
orElse (Just value) _ = Just value
orElse Nothing other = other

-- typesVersions --------------------------------------------------------------------------

-- | The compiler version used to pick a typesVersions block.
assumedTypeScript :: { major :: Int, minor :: Int }
assumedTypeScript = { major: 5, minor: 9 }

typesVersionsPaths :: PackageTree -> Maybe (Object Json)
typesVersionsPaths tree = do
  versions <- field tree "." "typesVersions" >>= toObject
  Tuple _ block <- Array.find (\(Tuple range _) -> satisfiesRange range) (entriesInOrder versions)
  toObject block

satisfiesRange :: String -> Boolean
satisfiesRange range = any (all comparator <<< words) (String.split (Pattern "||") range)
  where
  words = Array.filter (_ /= "") <<< String.split (Pattern " ")
  comparator word
    | word == "*" = true
    | Just rest <- String.stripPrefix (Pattern ">=") word = against rest (_ >= EQ)
    | Just rest <- String.stripPrefix (Pattern "<=") word = against rest (_ <= EQ)
    | Just rest <- String.stripPrefix (Pattern ">") word = against rest (_ > EQ)
    | Just rest <- String.stripPrefix (Pattern "<") word = against rest (_ < EQ)
    | otherwise = against word (_ == EQ)
  against text accept = case traverse Int.fromString (Array.take 2 (String.split (Pattern ".") (String.takeWhile (_ /= dash) text))) of
    Just [ major, minor ] -> accept (compare assumedTypeScript.major major <> compare assumedTypeScript.minor minor)
    Just [ major ] -> accept (compare assumedTypeScript.major major)
    _ -> false
  dash = String.codePointFromChar '-'

mappedCandidates :: Object Json -> String -> Maybe (Array String)
mappedCandidates mapping bare = exact `orElse` starred
  where
  exact = if hasStar bare then Nothing else Object.lookup bare mapping >>= targetsOf identity
  starred = do
    key <- Array.head
      (Array.sortBy comparePatternKeys (Array.filter (\key -> hasStar key && isJust (cover key)) (Object.keys mapping)))
    match <- cover key
    Object.lookup key mapping >>= targetsOf (String.replace (Pattern "*") (Replacement match))
  cover key = do
    star <- String.indexOf (Pattern "*") key
    rest <- String.stripPrefix (Pattern (String.take star key)) bare
    String.stripSuffix (Pattern (String.drop (star + 1) key)) rest
  targetsOf substitute json = map substitute <$> (toArray json >>= traverse toString)

-- Helpers ------------------------------------------------------------------------------------

hasStar :: String -> Boolean
hasStar = String.contains (Pattern "*")

endsWith :: String -> String -> Boolean
endsWith suffix text = isJust (String.stripSuffix (Pattern suffix) text)

endsWithAny :: Array String -> String -> Boolean
endsWithAny suffixes text = any (\suffix -> endsWith suffix text) suffixes

baseName :: String -> String
baseName path = fromMaybe path (Array.last (String.split (Pattern "/") path))
