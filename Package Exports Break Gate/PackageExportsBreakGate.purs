module PackageExportsBreakGate
  ( main
  , Report
  , evaluate
  ) where

import Prelude

import ConsumerProfiles (builtInProfiles, parseProfile)
import Data.Argonaut.Core (Json, fromArray, fromBoolean, fromNumber, fromObject, fromString, jsonNull, stringifyWithIndent)
import Data.Array as Array
import Data.Either (Either(..))
import Data.Foldable (any)
import Data.Int as Int
import Data.Maybe (Maybe(..), fromMaybe, isNothing, isJust, maybe)
import Data.String as String
import Data.Tuple (Tuple(..))
import Effect (Effect)
import Effect.Exception (message, try)
import ExportsResolver (Profile, describeFailure, describeFormat, resolve)
import Foreign.Object as Object
import PackageTree (PackageTree, loadPackage)
import SurfaceDiff (Finding, Severity(..), compareSurfaces, kindName, requiredBump, severityName)
import VersionPolicy (Bump(..), Verdict(..), describeBump, judge, parseVersion, printVersion)

foreign import argv :: Effect (Array String)
foreign import writeStdout :: String -> Effect Unit
foreign import writeStderr :: String -> Effect Unit
foreign import exitWith :: Int -> Effect Unit

type Options =
  { json :: Boolean
  , strict :: Boolean
  , showAll :: Boolean
  , help :: Boolean
  , only :: Array String
  , custom :: Array Profile
  , private :: Array String
  , declared :: Maybe String
  , positional :: Array String
  }

type Report =
  { old :: PackageTree
  , new :: PackageTree
  , newVersion :: String
  , findings :: Array Finding
  , specifiersChecked :: Int
  , consumers :: Array String
  , required :: Bump
  , verdict :: Verdict
  , failed :: Boolean
  }

usage :: String
usage = String.joinWith "\n"
  [ "usage: node RunPackageExportsBreakGate.mjs compare [options] <old package> <new package>"
  , "       node RunPackageExportsBreakGate.mjs explain [options] <package> [specifier ...]"
  , ""
  , "A package is an npm pack tarball (.tgz) or an unpacked directory."
  , ""
  , "  --json                         machine readable output"
  , "  --strict                       treat risks as breaking changes"
  , "  --all                          print every specifier instead of the first few"
  , "  --private PATTERN              ignore a subpath you never supported, one * allowed, repeatable"
  , "  --declared VERSION             judge against this version instead of the one in the new package.json"
  , "  --only NAME                    check only this consumer, repeatable"
  , "  --consumer NAME:MODE:a,b,c     add a consumer with its own condition list, repeatable"
  , "                                 MODE is esm, cjs, bundler, types-esm, types-cjs or types-bundler"
  , ""
  , "consumers: " <> String.joinWith ", " (map _.name builtInProfiles)
  , ""
  , "exit codes: 0 the version covers the change, 1 it does not or the new package is broken,"
  , "            2 usage or input error"
  , ""
  ]

parseArgs :: Array String -> Either String Options
parseArgs = go
  { json: false, strict: false, showAll: false, help: false, only: [], custom: [], private: [], declared: Nothing, positional: [] }
  where
  go options args = case Array.uncons args of
    Nothing -> Right options
    Just { head, tail } -> case head of
      "--json" -> go (options { json = true }) tail
      "--strict" -> go (options { strict = true }) tail
      "--all" -> go (options { showAll = true }) tail
      "--help" -> Right (options { help = true })
      "-h" -> Right (options { help = true })
      "--private" -> valued tail \value rest -> go (options { private = Array.snoc options.private (asSubpath value) }) rest
      "--declared" -> valued tail \value rest -> go (options { declared = Just value }) rest
      "--only" -> valued tail \value rest -> go (options { only = Array.snoc options.only value }) rest
      "--consumer" -> valued tail \value rest -> do
        profile <- parseProfile value
        go (options { custom = Array.snoc options.custom profile }) rest
      other
        | String.take 2 other == "--" -> Left ("unknown option " <> other)
        | otherwise -> go (options { positional = Array.snoc options.positional other }) tail
      where
      valued rest next = case Array.uncons rest of
        Just found -> next found.head found.tail
        Nothing -> Left (head <> " needs a value")

asSubpath :: String -> String
asSubpath text
  | text == "." || String.take 2 text == "./" = text
  | otherwise = "./" <> text

chooseProfiles :: Options -> Either String (Array Profile)
chooseProfiles options =
  case Array.find (\name -> not (any (\p -> p.name == name) available)) options.only of
    Just name -> Left ("unknown consumer " <> show name)
    Nothing
      | Array.null options.only -> Right available
      | otherwise -> Right (Array.filter (\p -> Array.elem p.name options.only) available)
  where
  overridden = map _.name options.custom
  available = Array.filter (\p -> not (Array.elem p.name overridden)) builtInProfiles <> options.custom

-- | Compares two published packages and decides whether the version number is honest.
evaluate
  :: { profiles :: Array Profile, private :: Array String, strict :: Boolean, declared :: Maybe String }
  -> PackageTree
  -> PackageTree
  -> Either String Report
evaluate settings old new = do
  oldVersion <- parseVersion old.version
  let newVersion = fromMaybe new.version settings.declared
  newParsed <- parseVersion newVersion
  let
    surface = compareSurfaces settings.profiles settings.private old new
    found severity = any (\finding -> finding.severity == severity) surface.findings
    required = if settings.strict && found Risk then Major else requiredBump surface.findings
    verdict = judge required oldVersion newParsed
    failed = found Defect || case verdict of
      Enough -> false
      -- The version is usually bumped at release time, so an addition alone does not fail a pull request.
      NotBumpedYet _ -> required == Major
      TooSmall _ -> true
      WentBackwards -> true
  pure
    { old
    , new
    , newVersion
    , findings: surface.findings
    , specifiersChecked: surface.specifiersChecked
    , consumers: map _.name settings.profiles
    , required
    , verdict
    , failed
    }

verdictLine :: Report -> String
verdictLine report = case report.verdict of
  Enough | report.required == None -> "ok: nothing a consumer can import has changed"
  Enough -> "ok: " <> report.newVersion <> " is a large enough bump for a " <> describeBump report.required <> " change"
  TooSmall { next } ->
    "fail: this is a " <> describeBump report.required <> " change, " <> report.newVersion <> " must be at least " <> printVersion next
  NotBumpedYet { next } ->
    (if report.failed then "fail: " else "ok: ") <> "version is still " <> report.newVersion <> ", the next release must be at least " <> printVersion next
  WentBackwards -> "fail: " <> report.newVersion <> " is older than " <> report.old.version

renderText :: Boolean -> Report -> String
renderText showAll report = String.joinWith "\n" (heading <> Array.concatMap section severities <> [ verdictLine report ] <> defectLine <> [ "" ])
  where
  heading =
    [ report.old.name <> " " <> report.old.version <> " -> " <> report.new.name <> " " <> report.newVersion
    , show report.specifiersChecked <> " specifiers checked for " <> show (Array.length report.consumers) <> " consumers"
    , ""
    ] <>
      if isNothing report.old.exports && isJust report.new.exports then
        [ "The old package had no exports field, so every file in it was importable. The new one has"
        , "an exports field and anything it leaves out is gone. Use --private for paths you never supported."
        , ""
        ]
      else []
  defectLine =
    if any (\f -> f.severity == Defect) report.findings then [ "fail: the new package declares entry points that cannot load" ] else []
  severities =
    [ Tuple Defect "Broken in the new package"
    , Tuple Break "Breaking"
    , Tuple Risk "Risky, needs a human look"
    , Tuple Addition "Added"
    , Tuple Note "Notes on the new exports map"
    ]
  section (Tuple severity title) =
    let
      members = Array.filter (\f -> f.severity == severity) report.findings
      groups = Array.groupBy (\a b -> a.kind == b.kind) members
      block group =
        let
          items = Array.fromFoldable group
          shown = if showAll then items else Array.take 8 items
          hidden = Array.length items - Array.length shown
        in
          Array.concatMap (renderFinding showAll report.consumers) shown
            <> if hidden > 0 then [ "  ... " <> show hidden <> " more " <> maybe "" (kindName <<< _.kind) (Array.head items) <> ", use --all" ] else []
    in
      if Array.null members then []
      else [ title <> " (" <> show (Array.length members) <> ")" ] <> Array.concatMap block groups <> [ "" ]

renderFinding :: Boolean -> Array String -> Finding -> Array String
renderFinding showAll consumers finding =
  [ "  " <> kindName finding.kind <> "  " <> names ] <> change <> audience
  where
  limit = 6
  affected = Array.filter (\name -> Array.elem name finding.consumers) consumers
  spared = Array.filter (\name -> not (Array.elem name finding.consumers)) consumers
  names =
    if showAll || Array.length finding.specifiers <= limit then String.joinWith "  " finding.specifiers
    else String.joinWith "  " (Array.take limit finding.specifiers) <> "  and " <> show (Array.length finding.specifiers - limit) <> " more"
  change = case finding.before, finding.after of
    "", "" -> []
    "", after -> [ "      " <> after ]
    before, after -> [ "      was  " <> before, "      now  " <> after ]
  audience
    | Array.null finding.consumers = []
    | Array.null spared = [ "      for  every consumer" ]
    | Array.length spared <= 3 && Array.length affected > 3 =
        [ "      for  every consumer except " <> String.joinWith ", " spared ]
    | otherwise = [ "      for  " <> String.joinWith ", " affected ]

record :: Array (Tuple String Json) -> Json
record = fromObject <<< Object.fromFoldable

strings :: Array String -> Json
strings = fromArray <<< map fromString

renderJson :: Report -> String
renderJson report = stringifyWithIndent 2 (record
  [ Tuple "package" (fromString report.new.name)
  , Tuple "oldVersion" (fromString report.old.version)
  , Tuple "newVersion" (fromString report.newVersion)
  , Tuple "requiredBump" (fromString (describeBump report.required))
  , Tuple "minimumVersion" case report.verdict of
      TooSmall { next } -> fromString (printVersion next)
      NotBumpedYet { next } -> fromString (printVersion next)
      _ -> jsonNull
  , Tuple "failed" (fromBoolean report.failed)
  , Tuple "verdict" (fromString (verdictLine report))
  , Tuple "specifiersChecked" (fromNumber (Int.toNumber report.specifiersChecked))
  , Tuple "consumers" (strings report.consumers)
  , Tuple "findings" (fromArray (map finding report.findings))
  ]) <> "\n"
  where
  finding f = record
    [ Tuple "severity" (fromString (severityName f.severity))
    , Tuple "kind" (fromString (kindName f.kind))
    , Tuple "specifiers" (strings f.specifiers)
    , Tuple "consumers" (strings f.consumers)
    , Tuple "before" (fromString f.before)
    , Tuple "after" (fromString f.after)
    ]

type Explained = { specifier :: String, rows :: Array { consumer :: String, ok :: Boolean, answer :: String, via :: Array String } }

explain :: Array Profile -> PackageTree -> Array String -> Array Explained
explain profiles tree specifiers = map one specifiers
  where
  one specifier = { specifier, rows: map (row specifier) profiles }
  row specifier profile = case resolve tree profile specifier of
    Right hit -> { consumer: profile.name, ok: true, answer: hit.file <> " (" <> describeFormat hit.format <> ")", via: hit.trace }
    Left failure -> { consumer: profile.name, ok: false, answer: describeFailure failure, via: [] }

renderExplained :: Boolean -> Array Explained -> String
renderExplained json items
  | json = stringifyWithIndent 2 (fromArray (map item items)) <> "\n"
      where
      item e = record [ Tuple "specifier" (fromString e.specifier), Tuple "consumers" (fromArray (map row e.rows)) ]
      row r = record
        [ Tuple "consumer" (fromString r.consumer)
        , Tuple "resolved" (fromBoolean r.ok)
        , Tuple "answer" (fromString r.answer)
        , Tuple "via" (strings r.via)
        ]
  | otherwise = String.joinWith "\n" (Array.concatMap block items <> [ "" ])
      where
      block e = [ e.specifier ] <> map line e.rows
      line r = "  " <> pad 17 r.consumer <> (if r.ok then "ok    " else "FAIL  ") <> r.answer
        <> (if Array.null r.via then "" else "  via " <> String.joinWith " > " r.via)
      pad width text = if String.length text >= width then text <> " " else pad width (text <> " ")

data Command
  = Compare String String
  | Explain String (Array String)

commandOf :: Array String -> Either String Command
commandOf = case _ of
  [ "compare", old, new ] -> Right (Compare old new)
  positional
    | Just { head: "explain", tail } <- Array.uncons positional
    , Just { head: target, tail: specifiers } <- Array.uncons tail ->
        Right (Explain target (if Array.null specifiers then [ "." ] else map asSubpath specifiers))
    | Array.null positional -> Left "nothing to do"
    | otherwise -> Left "expected: compare <old package> <new package>, or explain <package> [specifier ...]"

main :: Effect Unit
main = do
  args <- argv
  case parseArgs args of
    Left problem -> misuse problem
    Right options | options.help -> writeStdout usage
    Right options -> case { command: _, profiles: _ } <$> commandOf options.positional <*> chooseProfiles options of
      Left problem -> misuse problem
      Right { command, profiles } -> do
        outcome <- try (run options profiles command)
        case outcome of
          Left problem -> writeStderr ("error: " <> message problem <> "\n") *> exitWith 2
          Right (Left problem) -> writeStderr ("error: " <> problem <> "\n") *> exitWith 2
          Right (Right code) -> exitWith code
  where
  misuse problem = writeStderr ("error: " <> problem <> "\n\n" <> usage) *> exitWith 2

run :: Options -> Array Profile -> Command -> Effect (Either String Int)
run options profiles = case _ of
  Explain target specifiers -> do
    tree <- loadPackage target
    let explained = explain profiles tree specifiers
    writeStdout (renderExplained options.json explained)
    pure (Right 0)
  Compare oldPath newPath -> do
    old <- loadPackage oldPath
    new <- loadPackage newPath
    case evaluate { profiles, private: options.private, strict: options.strict, declared: options.declared } old new of
      Left problem -> pure (Left problem)
      Right report -> do
        writeStdout (if options.json then renderJson report else renderText options.showAll report)
        pure (Right (if report.failed then 1 else 0))
