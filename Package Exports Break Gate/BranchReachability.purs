module BranchReachability
  ( DeadBranch
  , deadBranches
  ) where

import Prelude

import Data.Argonaut.Core (Json, caseJson)
import Data.Array as Array
import Data.Foldable (any, foldM, foldl)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Data.Set (Set)
import Data.Set as Set
import Data.String as String
import Data.Tuple (Tuple(..))
import ExportsResolver (validTarget)
import Foreign.Object as Object

type DeadBranch = { path :: Array String, reason :: String }

-- Which conditions are known to be set or unset on the way to a branch.
type Assignment = Map String Boolean

type Walk = { reached :: Set (Array String), falls :: Array Assignment }

maxAssignments :: Int
maxAssignments = 4096

-- | Finds branches that no consumer can ever select, whatever conditions it sets. Returns
-- | Nothing when the map is too tangled to prove within maxAssignments open cases.
deadBranches :: Json -> Maybe (Array DeadBranch)
deadBranches json = do
  walked <- walk [] [ Map.empty ] json
  let dead = Array.filter (\path -> not (Set.member path walked.reached)) (branchPaths [] json)
  -- Report the outermost dead branch only. Everything inside it is dead too.
  pure (map explain (Array.filter (\path -> not (Array.any (\other -> other /= path && isPrefix other path) dead)) dead))
  where
  isPrefix short long = Array.take (Array.length short) long == short
  explain path =
    let
      siblings = earlierSiblings path json
    in
      { path
      , reason:
          if any typesKey path then
            "TypeScript only gets here when every earlier branch lacks a declaration file, so move it to the top"
          else if any (\key -> String.take 1 key == "[") (Array.last path) then
            "an earlier array entry is already valid and Node does not fall back when that file is missing"
          else if Array.elem "default" siblings then "it comes after \"default\""
          else if Array.null siblings then "it contradicts the conditions around it"
          else "every consumer that could match it already stopped at " <> String.joinWith " or " (map show siblings)
      }
  typesKey key = key == "types" || String.take 6 key == "types@"

-- import and require never hold together. module-sync and types are only ever set by
-- resolvers that also set one of the two.
consistent :: Assignment -> Boolean
consistent known =
  not (holds "import" && holds "require")
    && not (neither && (holds "module-sync" || holds "types"))
  where
  holds name = Map.lookup name known == Just true
  neither = Map.lookup "import" known == Just false && Map.lookup "require" known == Just false

walk :: Array String -> Array Assignment -> Json -> Maybe Walk
walk path states json =
  if Array.null states then Just (start [])
  else if Array.length states > maxAssignments then Nothing
  else caseJson (const stop) (const invalid) (const invalid) fromString fromArray fromObject json
  where
  start falls = { reached: Set.empty, falls }
  stop = Just (start [])

  -- An invalid target ends an object lookup with an error but lets an array move on. Calling
  -- it a fall through can only hide a dead branch, never invent one.
  invalid = Just (start states)

  fromString target = if validTarget target then stop else invalid

  fromArray items =
    foldM (\acc (Tuple index item) -> visit (Array.snoc path (slot index)) item acc.falls [] acc)
      (start states)
      (Array.mapWithIndex Tuple items)

  fromObject object = foldM viaKey (start states) (Object.keys object)
    where
    viaKey acc key = case Object.lookup key object of
      Nothing -> Just acc
      Just value
        | key == "default" -> visit (Array.snoc path key) value acc.falls [] acc
        | otherwise -> visit (Array.snoc path key) value (assume key true acc.falls) (assume key false acc.falls) acc

  visit branch value taken skipped acc =
    if Array.null taken then Just (acc { falls = skipped })
    else do
      inner <- walk branch taken value
      pure
        { reached: Set.insert branch (Set.union acc.reached inner.reached)
        , falls: Array.nub (skipped <> inner.falls)
        }

slot :: Int -> String
slot index = "[" <> show index <> "]"

assume :: String -> Boolean -> Array Assignment -> Array Assignment
assume key value = Array.mapMaybe \known -> case Map.lookup key known of
  Just existing -> if existing == value then Just known else Nothing
  Nothing ->
    let
      next = Map.insert key value known
    in
      if consistent next then Just next else Nothing

branchPaths :: Array String -> Json -> Array (Array String)
branchPaths path = caseJson none none none none fromItems fromKeys
  where
  none :: forall a. a -> Array (Array String)
  none _ = []
  fromItems items = Array.concat (Array.mapWithIndex (\index item -> below (slot index) item) items)
  fromKeys object = Object.keys object >>= \key -> case Object.lookup key object of
    Just value -> below key value
    Nothing -> []
  below key value = let next = Array.snoc path key in Array.cons next (branchPaths next value)

earlierSiblings :: Array String -> Json -> Array String
earlierSiblings path root = case Array.unsnoc path of
  Nothing -> []
  Just { init, last } -> case foldl descend (Just root) init of
    Nothing -> []
    Just parent -> caseJson (const []) (const []) (const []) (const []) (const []) (Array.takeWhile (_ /= last) <<< Object.keys) parent
  where
  descend acc key = acc >>= caseJson (const Nothing) (const Nothing) (const Nothing) (const Nothing)
    (\items -> Array.head (Array.catMaybes (Array.mapWithIndex (\i item -> if slot i == key then Just item else Nothing) items)))
    (Object.lookup key)
