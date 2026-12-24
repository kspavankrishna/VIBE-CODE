module TestPackageExportsBreakGate
  ( main
  ) where

import Prelude

import BranchReachability (deadBranches)
import ConsumerProfiles (builtInProfiles, parseProfile)
import Data.Argonaut.Parser (jsonParser)
import Data.Array as Array
import Data.Either (Either(..), either, hush, isLeft)
import Data.Foldable (any, for_)
import Data.Maybe (Maybe(..))
import Data.Set as Set
import Data.String as String
import Data.Tuple (Tuple(..))
import Effect (Effect)
import Effect.Console (log)
import Effect.Exception (try)
import EntrySurface (entrySpecifiers, fillStar)
import ExportsResolver (Failure(..), describeFailure, resolve)
import PackageExportsBreakGate (Report, evaluate)
import PackageTree (PackageTree, buildTree, loadPackage)
import SurfaceDiff (Kind(..), Severity(..))
import VersionPolicy (Bump(..), Verdict(..), judge, nextVersion, parseVersion, printVersion)

foreign import withTarball :: forall a. Array { path :: String, body :: String } -> (String -> Effect a) -> Effect a
foreign import finish :: Boolean -> Effect Unit

-- Builds a package from the tail of its package.json and a list of file names.
package :: String -> String -> Array String -> Either String PackageTree
package version fields files = buildTree "sample"
  ( Array.cons { path: "./package.json", text: Just ("{\"name\":\"sample\",\"version\":\"" <> version <> "\"" <> fields <> "}") }
      (map (\file -> { path: "./" <> file, text: Nothing }) files)
  )

gate :: Either String PackageTree -> Either String PackageTree -> Either String Report
gate = gateWith { private: [], strict: false }

gateWith :: { private :: Array String, strict :: Boolean } -> Either String PackageTree -> Either String PackageTree -> Either String Report
gateWith { private, strict } old new = do
  before <- old
  after <- new
  evaluate { profiles: builtInProfiles, private, strict, declared: Nothing } before after

reports :: Severity -> Kind -> String -> Either String Report -> Boolean
reports severity kind specifier = either (const false)
  (\r -> any (\f -> f.severity == severity && f.kind == kind && Array.elem specifier f.specifiers) r.findings)

has :: (Report -> Boolean) -> Either String Report -> Boolean
has = either (const false)

ask :: String -> String -> Either String PackageTree -> String
ask consumer specifier tree = case tree, Array.find (\p -> p.name == consumer) builtInProfiles of
  Right loaded, Just profile -> either describeFailure _.file (resolve loaded profile specifier)
  _, _ -> "no such case"

dead :: String -> Maybe (Array String)
dead text = map (String.joinWith ">" <<< _.path) <$> (hush (jsonParser text) >>= deadBranches)

next :: Bump -> String -> String
next bump text = either identity (printVersion <<< nextVersion bump) (parseVersion text)

accepts :: Bump -> String -> String -> Boolean
accepts bump old new = case judge bump <$> parseVersion old <*> parseVersion new of
  Right Enough -> true
  _ -> false

checks :: Array (Tuple String Boolean)
checks =
  [ Tuple "adding exports removes deep imports" (reports Break SubpathRemoved "./lib/a.js" sealed)
  , Tuple "extensionless and directory spellings are covered" (reports Break SubpathRemoved "./lib/a" sealed)
  , Tuple "package.json disappears with a closed exports map" (reports Break SubpathRemoved "./package.json" sealed)
  , Tuple "a minor bump does not cover it" (has (\r -> r.failed && r.required == Major) sealed)
  , Tuple "private patterns silence paths nobody was promised"
      (has (\r -> not r.failed && r.required == None) (gateWith { private: [ "./lib/*", "./package.json", "./index", "./index.js", "./lib" ], strict: false } open closed))
  , Tuple "dropping the CommonJS build breaks legacy require" (reports Break RequireBroken "." esmOnly)
  , Tuple "and is only a risk where require can load ESM" (reports Risk InteropFlip "." esmOnly)
  , Tuple "a declared entry with no file is a defect even in a major"
      (has _.failed (gate dual (package "2.0.0" ",\"exports\":{\".\":\"./gone.js\"}" [])))
  , Tuple "new subpaths ask for a minor"
      (has (\r -> r.required == Minor && not r.failed) (gate single (package "1.1.0" ",\"exports\":{\".\":\"./a.js\",\"./b\":\"./b.js\"}" [ "a.js", "b.js" ])))
  , Tuple "a patch is too small for a new subpath"
      (has _.failed (gate single (package "1.0.1" ",\"exports\":{\".\":\"./a.js\",\"./b\":\"./b.js\"}" [ "a.js", "b.js" ])))
  , Tuple "one shared file becoming two splits instances"
      (reports Risk InstanceSplit "." (gate (package "1.0.0" ",\"exports\":\"./a.cjs\"" [ "a.cjs" ]) dual))
  , Tuple "losing the browser build is flagged" (reports Risk PlatformBuildLost "." lostBrowser)
  , Tuple "strict turns that risk into a failure"
      (has _.failed (gateWith { private: [], strict: true } browserBuild plainBuild))
  , Tuple "losing declarations is a break"
      (reports Break TypesRemoved "." (gate (package "1.0.0" ",\"exports\":\"./a.mjs\"" [ "a.mjs", "a.d.mts" ]) (package "1.0.1" ",\"exports\":\"./a.mjs\"" [ "a.mjs" ])))
  , Tuple "CommonJS declarations over an ES module are flagged"
      ( reports Risk TypesDisagree "."
          ( gate dual
              (package "1.0.1" ",\"exports\":{\".\":{\"types\":\"./a.d.ts\",\"import\":\"./a.mjs\",\"require\":\"./a.cjs\"}}" [ "a.mjs", "a.cjs", "a.d.ts" ])
          )
      )
  , Tuple "identical packages need no bump" (has (\r -> r.required == None && not r.failed) (gate dual dual))

  , Tuple "null hides a subpath from a wider pattern"
      (ask "node-import" "./lib/internal/x.js" (package "1.0.0" ",\"exports\":{\"./lib/*\":\"./lib/*\",\"./lib/internal/*\":null}" [ "lib/internal/x.js" ]) == describeFailure NotExported)
  , Tuple "the most specific pattern wins"
      (ask "node-import" "./lib/x.js" (package "1.0.0" ",\"exports\":{\"./*\":\"./a.js\",\"./lib/*.js\":\"./b.js\"}" [ "a.js", "b.js" ]) == "./b.js")
  , Tuple "Node does not fall back in an array when the first file is missing"
      (ask "node-import" "." (package "1.0.0" ",\"exports\":[\"./gone.js\",\"./a.js\"]" [ "a.js" ]) == describeFailure (MissingFile "./gone.js"))
  , Tuple "TypeScript falls through to a later branch with types"
      (ask "ts-node-import" "." (package "1.0.0" ",\"exports\":{\"import\":\"./a.mjs\",\"types\":\"./a.d.ts\"}" [ "a.mjs", "a.d.ts" ]) == "./a.d.ts")
  , Tuple "typesVersions is honoured without an exports field"
      (ask "ts-bundler" "./x" (package "1.0.0" ",\"typesVersions\":{\"*\":{\"*\":[\"types/*\"]}}" [ "types/x.d.ts" ]) == "./types/x.d.ts")

  , Tuple "nothing after default is reachable" (dead "{\"default\":\"./a.js\",\"import\":\"./b.js\"}" == Just [ "import" ])
  , Tuple "module-sync after import and require is dead" (dead "{\"import\":\"./a\",\"require\":\"./b\",\"module-sync\":\"./c\"}" == Just [ "module-sync" ])
  , Tuple "default after import and require is not dead" (dead "{\"import\":\"./a\",\"require\":\"./b\",\"default\":\"./c\"}" == Just [])
  , Tuple "require inside import can never match" (dead "{\"import\":{\"require\":\"./a\",\"default\":\"./b\"},\"default\":\"./c\"}" == Just [ "import>require" ])
  , Tuple "an inner object without a default falls through" (dead "{\"node\":{\"import\":\"./a\"},\"default\":\"./b\"}" == Just [])

  , Tuple "a star matches the same text twice" (fillStar "./d/*/*.js" "./d/ab/ab.js" == Just "ab" && fillStar "./d/*/*.js" "./d/ab/cd.js" == Nothing)
  , Tuple "patterns expand over the files on disk"
      (either (const false) (Set.member "./f/x" <<< entrySpecifiers) (package "1.0.0" ",\"exports\":{\"./f/*\":\"./dist/*.js\"}" [ "dist/x.js" ]))

  , Tuple "caret rules below 1.0.0" (next Major "0.3.1" == "0.4.0" && next Major "0.0.3" == "0.0.4" && next Minor "0.3.1" == "0.3.2")
  , Tuple "a major prerelease counts as the major" (accepts Major "1.4.0" "2.0.0-beta.1")
  , Tuple "prereleases of one version may break each other" (accepts Major "2.0.0-beta.1" "2.0.0-beta.2")
  , Tuple "a minor cannot carry a break" (not (accepts Major "1.4.0" "1.5.0"))
  , Tuple "broken versions are rejected" (isLeft (parseVersion "1.2") && isLeft (parseVersion "01.2.3"))
  , Tuple "custom consumers parse" (either (const false) (\p -> p.conditions == [ "electron", "require" ]) (parseProfile "app:cjs:electron,require"))
  ]
  where
  open = package "1.0.0" ",\"main\":\"index.js\"" [ "index.js", "lib/a.js" ]
  closed = package "1.1.0" ",\"exports\":\"./index.js\"" [ "index.js", "lib/a.js" ]
  sealed = gate open closed
  single = package "1.0.0" ",\"exports\":{\".\":\"./a.js\"}" [ "a.js" ]
  dual = package "1.0.0" ",\"exports\":{\"import\":\"./a.mjs\",\"require\":\"./a.cjs\"}" [ "a.mjs", "a.cjs" ]
  esmOnly = gate dual (package "2.0.0" ",\"exports\":\"./a.mjs\"" [ "a.mjs" ])
  browserBuild = package "1.0.0" ",\"exports\":{\"browser\":\"./web.js\",\"default\":\"./a.js\"}" [ "web.js", "a.js" ]
  plainBuild = package "1.0.1" ",\"exports\":{\"default\":\"./a.js\"}" [ "web.js", "a.js" ]
  lostBrowser = gate browserBuild plainBuild

longName :: String
longName = "dist/" <> String.joinWith "" (Array.replicate 30 "verylong") <> "/é.js"

main :: Effect Unit
main = do
  fromTarball <- withTarball
    [ { path: "package.json", body: "{\"name\":\"t\",\"version\":\"1.0.0\"}" }
    , { path: longName, body: "x" }
    ]
    loadPackage
  missing <- try (loadPackage "/no/such/package.tgz")
  let
    all = checks <>
      [ Tuple "tarballs with pax paths load" (Set.member ("./" <> longName) fromTarball.files && Set.size fromTarball.files == 2)
      , Tuple "a missing package is an error" (isLeft missing)
      ]
    failures = Array.filter (\(Tuple _ passed) -> not passed) all
  for_ failures \(Tuple name _) -> log ("FAIL  " <> name)
  log (show (Array.length all - Array.length failures) <> " of " <> show (Array.length all) <> " checks passed")
  finish (not (Array.null failures))
