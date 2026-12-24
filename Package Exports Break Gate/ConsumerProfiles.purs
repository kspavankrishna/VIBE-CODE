module ConsumerProfiles
  ( builtInProfiles
  , parseProfile
  , platformConditions
  ) where

import Prelude

import Data.Array as Array
import Data.Either (Either(..))
import Data.Maybe (Maybe(..))
import Data.String (Pattern(..))
import Data.String as String
import ExportsResolver (Mode(..), Profile)

-- | Each profile is one real way a published package gets loaded.
builtInProfiles :: Array Profile
builtInProfiles =
  [ { name: "node-import", mode: Esm, conditions: [ "node", "import", "module-sync", "node-addons" ], mainFields: [ "main" ] }
  , { name: "node-require", mode: Cjs, conditions: [ "node", "require", "module-sync", "node-addons" ], mainFields: [ "main" ] }
  , { name: "legacy-import", mode: Esm, conditions: [ "node", "import", "node-addons" ], mainFields: [ "main" ] }
  , { name: "legacy-require", mode: Cjs, conditions: [ "node", "require", "node-addons" ], mainFields: [ "main" ] }
  , { name: "bundler-browser", mode: Bundled, conditions: [ "import", "module", "browser", "production" ], mainFields: [ "browser", "module", "main" ] }
  , { name: "bundler-server", mode: Bundled, conditions: [ "import", "module", "node", "production" ], mainFields: [ "module", "main" ] }
  , { name: "react-server", mode: Bundled, conditions: [ "react-server", "import", "module", "node", "production" ], mainFields: [ "module", "main" ] }
  , { name: "workerd", mode: Bundled, conditions: [ "workerd", "worker", "browser", "import" ], mainFields: [ "browser", "module", "main" ] }
  , { name: "deno", mode: Esm, conditions: [ "deno", "node", "import" ], mainFields: [ "main" ] }
  , { name: "bun", mode: Bundled, conditions: [ "bun", "node", "import" ], mainFields: [ "module", "main" ] }
  , { name: "react-native", mode: Bundled, conditions: [ "react-native", "import" ], mainFields: [ "react-native", "browser", "main" ] }
  , { name: "ts-node-import", mode: TypesEsm, conditions: [ "types", "import", "node" ], mainFields: [] }
  , { name: "ts-node-require", mode: TypesCjs, conditions: [ "types", "require", "node" ], mainFields: [] }
  , { name: "ts-bundler", mode: TypesBundled, conditions: [ "types", "import" ], mainFields: [] }
  ]

-- | Conditions that name a platform. Losing one quietly swaps in a build for somewhere else.
platformConditions :: Array String
platformConditions =
  [ "browser", "worker", "workerd", "edge-light", "react-server", "react-native", "deno", "bun", "electron", "node" ]

-- | Parses NAME:MODE:condition,condition into a profile.
parseProfile :: String -> Either String Profile
parseProfile text = case String.split (Pattern ":") text of
  [ name, modeName, conditionList ] | name /= "" -> case modeOf modeName of
    Just mode -> Right
      { name
      , mode
      , conditions: Array.filter (_ /= "") (map String.trim (String.split (Pattern ",") conditionList))
      , mainFields: if mode == Bundled then [ "module", "main" ] else [ "main" ]
      }
    Nothing -> Left ("unknown mode " <> show modeName <> ", use esm, cjs, bundler, types-esm, types-cjs or types-bundler")
  _ -> Left ("expected NAME:MODE:condition,condition but got " <> show text)
  where
  modeOf = case _ of
    "esm" -> Just Esm
    "cjs" -> Just Cjs
    "bundler" -> Just Bundled
    "types-esm" -> Just TypesEsm
    "types-cjs" -> Just TypesCjs
    "types-bundler" -> Just TypesBundled
    _ -> Nothing
