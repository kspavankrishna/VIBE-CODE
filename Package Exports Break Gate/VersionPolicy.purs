module VersionPolicy
  ( Bump(..)
  , Verdict(..)
  , Version
  , describeBump
  , judge
  , nextVersion
  , parseVersion
  , printVersion
  ) where

import Prelude

import Data.Array as Array
import Data.Either (Either(..))
import Data.Int as Int
import Data.Maybe (Maybe(..), isJust)
import Data.String (Pattern(..))
import Data.String as String
import Data.Traversable (traverse)

data Bump = None | Patch | Minor | Major

derive instance eqBump :: Eq Bump
derive instance ordBump :: Ord Bump

type Version = { major :: Int, minor :: Int, patch :: Int, prerelease :: String }

data Verdict
  = Enough
  | TooSmall { next :: Version }
  | NotBumpedYet { next :: Version }
  | WentBackwards

describeBump :: Bump -> String
describeBump = case _ of
  None -> "none"
  Patch -> "patch"
  Minor -> "minor"
  Major -> "major"

parseVersion :: String -> Either String Version
parseVersion text = case Array.uncons (String.split (Pattern "+") text) of
  Nothing -> bad
  Just { head } ->
    let
      dash = String.indexOf (Pattern "-") head
      numbers = maybeTake dash head
      prerelease = case dash of
        Just index -> String.drop (index + 1) head
        Nothing -> ""
    in
      case traverse number (String.split (Pattern ".") numbers) of
        Just [ major, minor, patch ] | not (isJust dash && prerelease == "") -> Right { major, minor, patch, prerelease }
        _ -> bad
  where
  bad = Left (show text <> " is not a semantic version")
  maybeTake (Just index) = String.take index
  maybeTake Nothing = identity
  number part = Int.fromString part >>= \n -> if n >= 0 && show n == part then Just n else Nothing

printVersion :: Version -> String
printVersion v =
  show v.major <> "." <> show v.minor <> "." <> show v.patch <> (if v.prerelease == "" then "" else "-" <> v.prerelease)

core :: Version -> Array Int
core v = [ v.major, v.minor, v.patch ]

-- | The smallest release that is allowed to carry a change of this size. Caret ranges pin the
-- | first number that is not zero, so below 1.0.0 that number does the job of the major.
nextVersion :: Bump -> Version -> Version
nextVersion bump old
  | old.prerelease /= "" = old { prerelease = "" }
  | otherwise = case bump of
      None -> old
      Patch -> old { patch = old.patch + 1 }
      Minor
        | old.major == 0 -> old { patch = old.patch + 1 }
        | otherwise -> old { minor = old.minor + 1, patch = 0 }
      Major
        | old.major > 0 -> { major: old.major + 1, minor: 0, patch: 0, prerelease: "" }
        | old.minor > 0 -> old { minor = old.minor + 1, patch = 0 }
        | otherwise -> old { patch = old.patch + 1 }

judge :: Bump -> Version -> Version -> Verdict
judge required old new =
  let
    next = nextVersion required old
  in
    if core new < core old then WentBackwards
    else if old == new then (if required == None then Enough else NotBumpedYet { next })
    -- Two prereleases of one version promise nothing to each other.
    else if old.prerelease /= "" && core new == core old then Enough
    else if required <= Patch || core new >= core next then Enough
    else TooSmall { next }
