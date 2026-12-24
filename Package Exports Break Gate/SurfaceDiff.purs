module SurfaceDiff
  ( Finding
  , Kind(..)
  , Severity(..)
  , Surface
  , compareSurfaces
  , kindName
  , requiredBump
  , severityName
  ) where

import Prelude

import BranchReachability (deadBranches)
import ConsumerProfiles (platformConditions)
import Data.Argonaut.Core (toObject)
import Data.Array as Array
import Data.Either (Either(..), isRight)
import Data.Foldable (any, elem)
import Data.Map as Map
import Data.Maybe (Maybe(..), fromMaybe, isJust, isNothing, maybe)
import Data.Set as Set
import Data.String (Pattern(..))
import Data.String as String
import Data.Tuple (Tuple(..), snd)
import EntrySurface (entrySpecifiers)
import ExportsResolver (ExportsShape(..), Failure(..), Format(..), Hit, Mode(..), Profile, classifyExports, describeFailure, describeFormat, isTypesMode, matchPattern, resolve)
import Foreign.Object as Object
import PackageTree (PackageTree, field)
import VersionPolicy (Bump(..))

data Severity = Defect | Break | Risk | Addition | Note

derive instance eqSeverity :: Eq Severity
derive instance ordSeverity :: Ord Severity

data Kind
  = BrokenTarget
  | SubpathRemoved
  | RequireBroken
  | TypesRemoved
  | InteropFlip
  | PlatformBuildLost
  | InstanceSplit
  | TypesDisagree
  | SubpathAdded
  | DeadCondition
  | Unmodelled

derive instance eqKind :: Eq Kind
derive instance ordKind :: Ord Kind

type Finding =
  { severity :: Severity
  , kind :: Kind
  , specifiers :: Array String
  , consumers :: Array String
  , before :: String
  , after :: String
  }

type Surface =
  { findings :: Array Finding
  , specifiersChecked :: Int
  }

severityName :: Severity -> String
severityName = case _ of
  Defect -> "defect"
  Break -> "break"
  Risk -> "risk"
  Addition -> "addition"
  Note -> "note"

kindName :: Kind -> String
kindName = case _ of
  BrokenTarget -> "broken-target"
  SubpathRemoved -> "subpath-removed"
  RequireBroken -> "require-broken"
  TypesRemoved -> "types-removed"
  InteropFlip -> "interop-flip"
  PlatformBuildLost -> "platform-build-lost"
  InstanceSplit -> "instance-split"
  TypesDisagree -> "types-disagree"
  SubpathAdded -> "subpath-added"
  DeadCondition -> "dead-condition"
  Unmodelled -> "unmodelled"

requiredBump :: Array Finding -> Bump
requiredBump findings
  | any (\f -> f.severity == Break) findings = Major
  | any (\f -> f.severity == Addition) findings = Minor
  | otherwise = None

type Lookup = Either Failure Hit

type Answer = { profile :: Profile, old :: Lookup, new :: Lookup }

compareSurfaces :: Array Profile -> Array String -> PackageTree -> PackageTree -> Surface
compareSurfaces profiles private old new =
  { findings: Array.sortBy order (groupAliases (specifiers >>= inspect) <> lint new)
  , specifiersChecked: Array.length specifiers
  }
  where
  specifiers = Array.filter (not <<< isPrivate) (Array.fromFoldable (Set.union (entrySpecifiers old) (entrySpecifiers new)))
  isPrivate specifier = any (\pattern -> pattern == specifier || isJust (matchPattern pattern specifier)) private
  declared = literalSubpaths new
  inOld = resolve old
  inNew = resolve new
  order a b = compare a.severity b.severity <> compare a.kind b.kind <> compare a.specifiers b.specifiers

  inspect specifier =
    let
      rows = map (\profile -> { profile, old: inOld profile specifier, new: inNew profile specifier }) profiles
      runtimeSurvives = any (\row -> not (isTypesMode row.profile.mode) && isRight row.new) rows
      brokenNow = Set.member specifier declared
    in
      mergeConsumers specifier (Array.mapMaybe (perRow { mapped: isJust new.exports, runtimeSurvives, literal: brokenNow }) rows)
        <> instanceSplit specifier rows
        <> typesDisagree specifier rows

type Event = { severity :: Severity, kind :: Kind, consumer :: String, before :: String, after :: String }

perRow :: { mapped :: Boolean, runtimeSurvives :: Boolean, literal :: Boolean } -> Answer -> Maybe Event
perRow context { profile, old, new } = case old, new of
  Right before, Left failure -> Just (event (lossOf failure) (describeHit before) (describeFailure failure))
  Left before, Left failure
    | context.literal && isPublishMistake failure && before /= failure && not types ->
        Just (event (Tuple Defect BrokenTarget) (describeFailure before) (describeFailure failure))
    | otherwise -> Nothing
  Left _, Right _ -> Just (event (Tuple Addition SubpathAdded) "" "")
  Right before, Right after
    | lostPlatform before after /= [] ->
        Just
          ( event (Tuple Risk PlatformBuildLost)
              (describeHit before <> " through " <> String.joinWith ", " (map show (lostPlatform before after)))
              (describeHit after)
          )
    | flips before after -> Just (event (Tuple Risk InteropFlip) (describeHit before) (describeHit after))
    | otherwise -> Nothing
  where
  types = isTypesMode profile.mode
  event (Tuple severity kind) before after = { severity, kind, consumer: profile.name, before, after }

  lossOf failure
    | RequireOfEsm _ <- failure = Tuple Break RequireBroken
    | context.mapped && context.literal && isPublishMistake failure && not types = Tuple Defect BrokenTarget
    | types && context.runtimeSurvives = Tuple Break TypesRemoved
    | otherwise = Tuple Break SubpathRemoved

  flips before after =
    (not types || profile.mode == TypesCjs) && Array.sort [ before.format, after.format ] == [ EsModule, CommonJs ]

  lostPlatform before after
    | types || before.file == after.file || any (\c -> elem c platformConditions) after.trace = []
    | otherwise = Array.filter (\c -> elem c platformConditions) before.trace

isPublishMistake :: Failure -> Boolean
isPublishMistake = case _ of
  MissingFile _ -> true
  DirectoryTarget _ -> true
  InvalidTarget _ -> true
  InvalidConfig _ -> true
  _ -> false

describeHit :: Hit -> String
describeHit hit = hit.file <> " (" <> describeFormat hit.format <> ")"

-- One specifier, many consumers: consumers that lost the same thing the same way share a line.
mergeConsumers :: String -> Array Event -> Array Finding
mergeConsumers specifier events =
  map (render <<< snd) (Map.toUnfoldable grouped :: Array _)
  where
  grouped = Map.fromFoldableWith (flip append) (map (\e -> Tuple { kind: e.kind, severity: e.severity, after: e.after } [ e ]) events)
  render members =
    { severity: maybe Note _.severity (Array.head members)
    , kind: maybe Unmodelled _.kind (Array.head members)
    , specifiers: [ specifier ]
    , consumers: map _.consumer members
    , before: String.joinWith ", " (Array.nub (map _.before members))
    , after: maybe "" _.after (Array.head members)
    }

-- "./lib/x" and "./lib/x.js" are one file. Report them as one finding with two spellings.
groupAliases :: Array Finding -> Array Finding
groupAliases findings =
  map snd (Map.toUnfoldable grouped)
  where
  grouped = Map.fromFoldableWith merge (map (\f -> Tuple (keyOf f) f) findings)
  merge later first = first
    { specifiers = first.specifiers <> later.specifiers
    , consumers = Array.nub (first.consumers <> later.consumers)
    }
  -- Some spellings only work for some consumers, so a removed file ignores that difference.
  keyOf f = f
    { specifiers = [] :: Array String
    , consumers = if f.kind == SubpathRemoved then [] else f.consumers
    }

rowNamed :: String -> Array Answer -> Maybe Answer
rowNamed name = Array.find (\row -> row.profile.name == name)

-- import and require used to share one module instance and now load two. Module state splits
-- and instanceof fails across the two copies.
instanceSplit :: String -> Array Answer -> Array Finding
instanceSplit specifier rows = fromMaybe [] do
  viaImport <- rowNamed "node-import" rows
  viaRequire <- rowNamed "node-require" rows
  case viaImport.old, viaRequire.old, viaImport.new, viaRequire.new of
    Right a, Right b, Right c, Right d | a.file == b.file && c.file /= d.file && isCode c && isCode d ->
      Just
        [ { severity: Risk
          , kind: InstanceSplit
          , specifiers: [ specifier ]
          , consumers: [ "node-import", "node-require" ]
          , before: "import and require share " <> a.file
          , after: "import loads " <> c.file <> ", require loads " <> d.file
          }
        ]
    _, _, _, _ -> Nothing
  where
  isCode hit = hit.format == EsModule || hit.format == CommonJs || hit.format == UndeclaredJs

-- Declarations have a module format too. When it differs from the runtime file, TypeScript
-- accepts a default import that is undefined when the code runs, or rejects one that works.
typesDisagree :: String -> Array Answer -> Array Finding
typesDisagree specifier rows = Array.mapMaybe check
  [ Tuple "ts-node-import" "legacy-import", Tuple "ts-node-require" "legacy-require" ]
  where
  check (Tuple typesName runtimeName) = do
    types <- rowNamed typesName rows
    runtime <- rowNamed runtimeName rows
    message <- mismatch types.new runtime.new
    if isJust (mismatch types.old runtime.old) then Nothing
    else Just
      { severity: Risk
      , kind: TypesDisagree
      , specifiers: [ specifier ]
      , consumers: [ typesName ]
      , before: ""
      , after: message
      }

  mismatch types runtime = case types, runtimeModule runtime of
    Right declaration, Just (Tuple file format)
      | Array.sort [ declaration.format, format ] == [ EsModule, CommonJs ] ->
          Just (declaration.file <> " says " <> describeFormat declaration.format <> " but " <> file <> " is " <> describeFormat format)
    _, _ -> Nothing

  runtimeModule = case _ of
    Right hit -> Just (Tuple hit.file hit.format)
    Left (RequireOfEsm file) -> Just (Tuple file EsModule)
    Left _ -> Nothing

literalSubpaths :: PackageTree -> Set.Set String
literalSubpaths tree = case classifyExports <$> tree.exports of
  Just (Subpaths subpaths) -> Set.fromFoldable (Array.filter literal (Object.keys subpaths))
  Just (Malformed _) -> Set.singleton "."
  Nothing -> Set.empty
  where
  literal key = not (String.contains (Pattern "*") key) && isNothing (String.stripSuffix (Pattern "/") key)

-- Facts about the new package on its own. These never change the required version.
lint :: PackageTree -> Array Finding
lint tree = dead <> unmodelled
  where
  subpaths = case classifyExports <$> tree.exports of
    Just (Subpaths object) -> Object.toUnfoldable object
    _ -> []

  dead = subpaths >>= \(Tuple key target) -> case deadBranches target of
    Nothing -> [ note Unmodelled key "too many condition combinations to check this entry for dead branches" ]
    Just branches -> map (\branch -> note DeadCondition key (String.joinWith " > " branch.path <> ": " <> branch.reason)) branches

  unmodelled =
    if isJust (field tree "." "browser" >>= toObject) then
      [ note Unmodelled "." "the browser field is an object map, its per file replacements are not applied" ]
    else []

  note kind specifier message =
    { severity: Note, kind, specifiers: [ specifier ], consumers: [], before: "", after: message }
