//// Plans the next release of every package in a monorepo from Conventional
//// Commits. Pure functions only: give it packages and commits, get back
//// versions, reasons, a publish order and changelog text.

import gleam/bool
import gleam/dict.{type Dict}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/order.{type Order, Eq, Gt, Lt}
import gleam/result
import gleam/set.{type Set}
import gleam/string

// ---------------------------------------------------------------------------
// Semantic versions
// ---------------------------------------------------------------------------

pub type Identifier {
  Numeric(Int)
  Alpha(String)
}

/// A SemVer 2.0.0 version. build metadata is kept for display and ignored
/// for precedence, as the spec requires.
pub type Version {
  Version(
    major: Int,
    minor: Int,
    patch: Int,
    pre: List(Identifier),
    build: String,
  )
}

const digits = "0123456789"

const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

const hex_digits = "0123456789abcdef"

/// Parses "1.4.0", "v2.0.0-rc.3" or "1.0.0+build.7". A leading "v" is
/// accepted because that is how most tags are written.
pub fn parse_version(raw: String) -> Result(Version, String) {
  let text = string.trim(raw)
  let text = case text {
    "v" <> rest -> rest
    _ -> text
  }
  let fail = Error("not a semantic version: " <> raw)
  let #(main, build) = case string.split_once(text, "+") {
    Ok(#(main, build)) -> #(main, Some(build))
    Error(Nil) -> #(text, None)
  }
  let #(core, pre) = case string.split_once(main, "-") {
    Ok(#(core, pre)) -> #(core, Some(pre))
    Error(Nil) -> #(main, None)
  }
  let build_ok = case build {
    None -> True
    Some(b) -> list.all(string.split(b, "."), is_identifier)
  }
  case string.split(core, "."), build_ok {
    [ma, mi, pa], True ->
      case
        numeric_part(ma),
        numeric_part(mi),
        numeric_part(pa),
        parse_pre(pre)
      {
        Ok(major), Ok(minor), Ok(patch), Ok(ids) ->
          Ok(Version(major, minor, patch, ids, option.unwrap(build, "")))
        _, _, _, _ -> fail
      }
    _, _ -> fail
  }
}

pub fn version_to_string(v: Version) -> String {
  let core =
    int.to_string(v.major)
    <> "."
    <> int.to_string(v.minor)
    <> "."
    <> int.to_string(v.patch)
  let core = case v.pre {
    [] -> core
    ids -> core <> "-" <> string.join(list.map(ids, identifier_to_string), ".")
  }
  case v.build {
    "" -> core
    b -> core <> "+" <> b
  }
}

/// SemVer precedence: core numbers, then a release outranks any prerelease,
/// then identifiers left to right. Build metadata never matters.
pub fn compare_versions(a: Version, b: Version) -> Order {
  case int.compare(a.major, b.major) {
    Eq ->
      case int.compare(a.minor, b.minor) {
        Eq ->
          case int.compare(a.patch, b.patch) {
            Eq -> compare_pre(a.pre, b.pre)
            other -> other
          }
        other -> other
      }
    other -> other
  }
}

fn compare_pre(a: List(Identifier), b: List(Identifier)) -> Order {
  case a, b {
    [], [] -> Eq
    [], _ -> Gt
    _, [] -> Lt
    _, _ -> compare_identifiers(a, b)
  }
}

fn compare_identifiers(a: List(Identifier), b: List(Identifier)) -> Order {
  case a, b {
    [], [] -> Eq
    [], _ -> Lt
    _, [] -> Gt
    [x, ..xs], [y, ..ys] ->
      case compare_identifier(x, y) {
        Eq -> compare_identifiers(xs, ys)
        other -> other
      }
  }
}

fn compare_identifier(x: Identifier, y: Identifier) -> Order {
  case x, y {
    Numeric(m), Numeric(n) -> int.compare(m, n)
    Numeric(_), Alpha(_) -> Lt
    Alpha(_), Numeric(_) -> Gt
    Alpha(s), Alpha(t) -> string.compare(s, t)
  }
}

fn identifier_to_string(id: Identifier) -> String {
  case id {
    Numeric(n) -> int.to_string(n)
    Alpha(s) -> s
  }
}

fn numeric_part(s: String) -> Result(Int, Nil) {
  case is_digits(s) && { s == "0" || !string.starts_with(s, "0") } {
    True -> int.parse(s)
    False -> Error(Nil)
  }
}

fn parse_pre(pre: Option(String)) -> Result(List(Identifier), Nil) {
  case pre {
    None -> Ok([])
    Some(text) ->
      list.try_map(string.split(text, "."), fn(part) {
        case is_digits(part), is_identifier(part) {
          True, _ -> numeric_part(part) |> result.map(Numeric)
          False, True -> Ok(Alpha(part))
          False, False -> Error(Nil)
        }
      })
  }
}

fn all_in(s: String, alphabet: String) -> Bool {
  s != ""
  && list.all(string.to_graphemes(s), fn(g) { string.contains(alphabet, g) })
}

fn is_digits(s: String) -> Bool {
  all_in(s, digits)
}

fn is_identifier(s: String) -> Bool {
  all_in(s, letters <> digits <> "-")
}

// ---------------------------------------------------------------------------
// Bumps and version arithmetic
// ---------------------------------------------------------------------------

pub type Bump {
  NoBump
  Patch
  Minor
  Major
}

pub fn bump_rank(bump: Bump) -> Int {
  case bump {
    NoBump -> 0
    Patch -> 1
    Minor -> 2
    Major -> 3
  }
}

pub fn max_bump(a: Bump, b: Bump) -> Bump {
  case bump_rank(a) >= bump_rank(b) {
    True -> a
    False -> b
  }
}

pub fn bump_to_string(bump: Bump) -> String {
  case bump {
    NoBump -> "none"
    Patch -> "patch"
    Minor -> "minor"
    Major -> "major"
  }
}

/// How breaking changes and features count while a package is still 0.x.
/// KeepMajor follows the SemVer spec literally: a breaking change on 0.4.2
/// goes to 1.0.0. ShiftDown treats 0.x as "anything goes": breaking becomes
/// minor and a feature becomes patch. BreakingAsMinor only shifts breaking.
pub type PreMajor {
  KeepMajor
  ShiftDown
  BreakingAsMinor
}

pub fn apply_pre_major(policy: PreMajor, current: Version, bump: Bump) -> Bump {
  case current.major, bump, policy {
    0, Major, ShiftDown -> Minor
    0, Minor, ShiftDown -> Patch
    0, Major, BreakingAsMinor -> Minor
    _, b, _ -> b
  }
}

/// The next release version without a prerelease tag. When the current
/// version is already a prerelease of the line the bump points at, that line
/// is reused instead of skipped: a minor bump on 1.3.0-rc.2 gives 1.3.0, not
/// 1.4.0. This matches how npm semver increments prereleases.
pub fn next_stable(v: Version, bump: Bump) -> Version {
  let is_pre = v.pre != []
  case bump {
    NoBump -> v
    Major ->
      case is_pre && v.minor == 0 && v.patch == 0 {
        True -> Version(v.major, 0, 0, [], "")
        False -> Version(v.major + 1, 0, 0, [], "")
      }
    Minor ->
      case is_pre && v.patch == 0 {
        True -> Version(v.major, v.minor, 0, [], "")
        False -> Version(v.major, v.minor + 1, 0, [], "")
      }
    Patch ->
      case is_pre {
        True -> Version(v.major, v.minor, v.patch, [], "")
        False -> Version(v.major, v.minor, v.patch + 1, [], "")
      }
  }
}

/// The next version, optionally on a prerelease channel such as "rc". On the
/// same channel and the same target line the counter goes up by one. Any
/// other case starts the channel at 0 on the new target.
pub fn next_version(v: Version, bump: Bump, channel: Option(String)) -> Version {
  case bump, channel {
    NoBump, _ -> v
    _, None -> next_stable(v, bump)
    _, Some(ch) -> {
      let target = next_stable(v, bump)
      let same_line =
        v.pre != []
        && v.major == target.major
        && v.minor == target.minor
        && v.patch == target.patch
      case same_line, v.pre {
        True, [Alpha(c), Numeric(n)] if c == ch ->
          Version(..target, pre: [Alpha(ch), Numeric(n + 1)])
        _, _ -> Version(..target, pre: [Alpha(ch), Numeric(0)])
      }
    }
  }
}

// ---------------------------------------------------------------------------
// Inputs
// ---------------------------------------------------------------------------

/// One commit in the release range. files are repository relative paths, as
/// printed by git log --name-only.
pub type Commit {
  Commit(sha: String, message: String, files: List(String))
}

/// One publishable package. path is its directory relative to the repository
/// root, "" or "." for a package that lives at the root. dependencies may list
/// any names: only names of other workspace packages are used.
pub type Package {
  Package(
    name: String,
    path: String,
    version: Version,
    dependencies: List(String),
  )
}

pub type Config {
  Config(
    // Fail on commits that are not Conventional Commits or use an unknown
    // type, instead of skipping them with a reason.
    strict: Bool,
    minor_types: List(String),
    patch_types: List(String),
    // Types that are valid but never release anything on their own.
    ignored_types: List(String),
    // Directory prefixes, exact paths or "*.ext" suffixes whose changes do
    // not count towards any package.
    ignored_paths: List(String),
    // Some("rc") produces 1.4.0-rc.0, 1.4.0-rc.1 and so on.
    prerelease: Option(String),
    // In a stable run, release packages that sit on a prerelease even when
    // nothing new landed for them, so 1.4.0-rc.3 becomes 1.4.0.
    graduate_prereleases: Bool,
    pre_major: PreMajor,
    // What a package gets when one of its workspace dependencies releases.
    // NoBump turns propagation off.
    dependent_bump: Bump,
    // Every member always shares one version and releases together.
    fixed_groups: List(List(String)),
    // Members that release share the highest version of the group, members
    // with nothing to release stay where they are.
    linked_groups: List(List(String)),
    // Read "* feat: ..." bullet lines in a squash merge body as extra
    // changes, so a squashed PR keeps the features hiding below its title.
    squash_bullets: Bool,
  )
}

pub fn default_config() -> Config {
  Config(
    strict: False,
    minor_types: ["feat"],
    patch_types: ["fix", "perf", "revert"],
    ignored_types: [
      "build", "chore", "ci", "docs", "refactor", "style", "test",
    ],
    ignored_paths: [],
    prerelease: None,
    graduate_prereleases: False,
    pre_major: KeepMajor,
    dependent_bump: Patch,
    fixed_groups: [],
    linked_groups: [],
    squash_bullets: True,
  )
}

// ---------------------------------------------------------------------------
// Outputs
// ---------------------------------------------------------------------------

/// One logical change inside a commit. A squash merge can hold several.
/// breaking carries the BREAKING CHANGE note, or the description when the
/// change was only marked with "!".
pub type Entry {
  Entry(
    kind: String,
    scope: Option(String),
    description: String,
    breaking: Option(String),
    bump: Bump,
  )
}

pub type Change {
  Change(
    sha: String,
    entries: List(Entry),
    bump: Bump,
    packages: List(String),
    revert_of: Option(String),
  )
}

pub type Reason {
  DirectChanges
  DependencyBumped(dependency: String)
  FixedGroup
  LinkedGroup
  Graduation
}

pub type Release {
  Release(
    package: String,
    from: Version,
    to: Version,
    bump: Bump,
    reasons: List(Reason),
    changes: List(Change),
  )
}

pub type SkipReason {
  MergeCommit
  NotConventional
  NoReleaseType(kind: String)
  OnlyIgnoredPaths
  NoOwningPackage
  RevertedInRange(by: String)
  RevertHandledInRange(toggled: String)
}

pub type Skipped {
  Skipped(sha: String, header: String, reason: SkipReason)
}

/// publish_order is Error(blocked) when workspace dependencies among the
/// releasing packages form a cycle. blocked lists every package that could
/// not be placed, which includes the cycle and anything waiting on it.
pub type Plan {
  Plan(
    releases: List(Release),
    publish_order: Result(List(String), List(String)),
    skipped: List(Skipped),
    unowned_files: List(String),
  )
}

pub type PlanError {
  EmptyPackageName
  DuplicatePackage(name: String)
  DuplicatePath(path: String)
  UnknownGroupMember(name: String)
  PackageInTwoGroups(name: String)
  InvalidChannel(channel: String)
  NonConventionalCommit(sha: String, header: String)
  UnknownType(sha: String, kind: String)
  VersionWouldRegress(package: String, from: Version, to: Version)
}

// ---------------------------------------------------------------------------
// Planning
// ---------------------------------------------------------------------------

type Pending {
  Pending(change: Change, header: String, orphan: Option(SkipReason))
}

type Classified {
  Keep(Pending)
  Drop(Skipped)
}

type BumpState =
  Dict(String, #(Bump, List(Reason)))

/// Plans every release for one range of commits. commits must be newest
/// first, exactly as git log prints them.
pub fn plan(
  config: Config,
  packages: List(Package),
  commits: List(Commit),
) -> Result(Plan, PlanError) {
  let config = normalize_config(config)
  let packages =
    list.map(packages, fn(p) { Package(..p, path: normalize_path(p.path)) })
  use _ <- result.try(validate(config, packages))
  use classified <- result.try(
    list.try_map(list.reverse(commits), classify(config, packages, _)),
  )
  let dropped =
    list.filter_map(classified, fn(c) {
      case c {
        Drop(s) -> Ok(s)
        Keep(_) -> Error(Nil)
      }
    })
  let kept =
    list.filter_map(classified, fn(c) {
      case c {
        Keep(p) -> Ok(p)
        Drop(_) -> Error(Nil)
      }
    })
  let #(live, cancelled) = resolve_reverts(kept)
  let #(contributing, orphaned) = split_live(live)
  let state =
    initial_state(packages, contributing)
    |> settle(config, dependents_map(packages), _)
  use releases <- result.try(compute_releases(
    config,
    packages,
    state,
    contributing,
  ))
  let releasing = set.from_list(list.map(releases, fn(r) { r.package }))
  let skipped =
    list.flatten([dropped, cancelled, orphaned])
    |> newest_first(commits)
  Ok(Plan(
    releases: releases,
    publish_order: publish_order(packages, releasing),
    skipped: skipped,
    unowned_files: unowned_files(config, packages, commits),
  ))
}

fn normalize_config(config: Config) -> Config {
  let lower = fn(xs) { list.map(xs, string.lowercase) }
  Config(
    ..config,
    minor_types: lower(config.minor_types),
    patch_types: lower(config.patch_types),
    ignored_types: lower(config.ignored_types),
  )
}

fn validate(config: Config, packages: List(Package)) -> Result(Nil, PlanError) {
  use names <- result.try(
    list.try_fold(packages, set.new(), fn(seen, p) {
      case p.name == "", set.contains(seen, p.name) {
        True, _ -> Error(EmptyPackageName)
        _, True -> Error(DuplicatePackage(p.name))
        _, _ -> Ok(set.insert(seen, p.name))
      }
    }),
  )
  use _ <- result.try(
    list.try_fold(packages, set.new(), fn(seen, p) {
      case set.contains(seen, p.path) {
        True -> Error(DuplicatePath(p.path))
        False -> Ok(set.insert(seen, p.path))
      }
    }),
  )
  use _ <- result.try(
    list.try_fold(
      list.append(config.fixed_groups, config.linked_groups),
      set.new(),
      fn(grouped, group) {
        list.try_fold(group, grouped, fn(g, name) {
          case set.contains(names, name), set.contains(g, name) {
            False, _ -> Error(UnknownGroupMember(name))
            _, True -> Error(PackageInTwoGroups(name))
            _, _ -> Ok(set.insert(g, name))
          }
        })
      },
    ),
  )
  case config.prerelease {
    None -> Ok(Nil)
    Some(ch) ->
      case is_identifier(ch) && !is_digits(ch) {
        True -> Ok(Nil)
        False -> Error(InvalidChannel(ch))
      }
  }
}

fn classify(
  config: Config,
  packages: List(Package),
  commit: Commit,
) -> Result(Classified, PlanError) {
  let #(header, body) = split_message(commit.message)
  let drop = fn(reason) { Ok(Drop(Skipped(commit.sha, header, reason))) }
  case is_merge(header), parse_message(header, body) {
    True, _ -> drop(MergeCommit)
    False, Error(Nil) ->
      case config.strict {
        True -> Error(NonConventionalCommit(commit.sha, header))
        False -> drop(NotConventional)
      }
    False, Ok(#(head, revert_of)) -> {
      use head_bump <- result.try(case entry_bump(config, head), config.strict {
        Ok(b), _ -> Ok(b)
        Error(Nil), True -> Error(UnknownType(commit.sha, head.kind))
        Error(Nil), False -> Ok(NoBump)
      })
      let bullets = case config.squash_bullets {
        True ->
          bullet_entries(body)
          |> list.filter_map(fn(e) {
            entry_bump(config, e) |> result.map(fn(b) { Entry(..e, bump: b) })
          })
          |> list.filter(fn(e) { e.bump != NoBump })
        False -> []
      }
      let entries = [Entry(..head, bump: head_bump), ..bullets]
      let bump =
        list.fold(entries, NoBump, fn(acc, e) { max_bump(acc, e.bump) })
      let attribution = attribute(config, packages, commit.files, head.scope)
      let change =
        Change(
          sha: commit.sha,
          entries: entries,
          bump: bump,
          packages: result.unwrap(attribution, []),
          revert_of: revert_of,
        )
      let orphan = case attribution {
        Ok(_) -> None
        Error(reason) -> Some(reason)
      }
      Ok(Keep(Pending(change, header, orphan)))
    }
  }
}

fn entry_bump(config: Config, entry: Entry) -> Result(Bump, Nil) {
  use <- bool.guard(option.is_some(entry.breaking), Ok(Major))
  let kind = entry.kind
  case
    list.contains(config.minor_types, kind),
    list.contains(config.patch_types, kind),
    list.contains(config.ignored_types, kind)
  {
    True, _, _ -> Ok(Minor)
    _, True, _ -> Ok(Patch)
    _, _, True -> Ok(NoBump)
    _, _, _ -> Error(Nil)
  }
}

fn split_live(live: List(Pending)) -> #(List(Change), List(Skipped)) {
  list.fold(list.reverse(live), #([], []), fn(acc, p) {
    let #(changes, skipped) = acc
    let kind = case p.change.entries {
      [first, ..] -> first.kind
      [] -> ""
    }
    case p.orphan, p.change.bump {
      Some(reason), _ -> #(changes, [
        Skipped(p.change.sha, p.header, reason),
        ..skipped
      ])
      None, NoBump -> #(changes, [
        Skipped(p.change.sha, p.header, NoReleaseType(kind)),
        ..skipped
      ])
      None, _ -> #([p.change, ..changes], skipped)
    }
  })
}

fn newest_first(skipped: List(Skipped), commits: List(Commit)) -> List(Skipped) {
  let #(position, _) =
    list.fold(commits, #(dict.new(), 0), fn(acc, c) {
      let #(d, i) = acc
      case dict.has_key(d, c.sha) {
        True -> #(d, i + 1)
        False -> #(dict.insert(d, c.sha, i), i + 1)
      }
    })
  let at = fn(s: Skipped) { dict.get(position, s.sha) |> result.unwrap(0) }
  list.sort(skipped, fn(a, b) { int.compare(at(a), at(b)) })
}

// ---------------------------------------------------------------------------
// Commit messages
// ---------------------------------------------------------------------------

pub type Header {
  Header(kind: String, scope: Option(String), bang: Bool, description: String)
}

/// Parses "type(scope)!: description". The type must be letters only, the
/// scope must be non empty when present and the colon must be followed by a
/// space and a description. The type comes back lowercased.
pub fn parse_header(line: String) -> Result(Header, Nil) {
  use #(prefix, description) <- result.try(string.split_once(
    string.trim(line),
    ": ",
  ))
  let description = string.trim(description)
  use <- bool.guard(description == "", Error(Nil))
  let #(prefix, bang) = case string.ends_with(prefix, "!") {
    True -> #(drop_last(prefix), True)
    False -> #(prefix, False)
  }
  use #(kind, scope) <- result.try(case string.split_once(prefix, "(") {
    Error(Nil) -> Ok(#(prefix, None))
    Ok(#(kind, rest)) ->
      case string.ends_with(rest, ")") {
        False -> Error(Nil)
        True -> {
          let scope = drop_last(rest)
          case
            string.trim(scope) == ""
            || string.contains(scope, "(")
            || string.contains(scope, ")")
          {
            True -> Error(Nil)
            False -> Ok(#(kind, Some(scope)))
          }
        }
      }
  })
  use <- bool.guard(!all_in(kind, letters), Error(Nil))
  Ok(Header(string.lowercase(kind), scope, bang, description))
}

fn split_message(message: String) -> #(String, List(String)) {
  let lines =
    message
    |> string.replace("\r\n", "\n")
    |> string.split("\n")
    |> list.drop_while(fn(l) { string.trim(l) == "" })
  case lines {
    [] -> #("", [])
    [first, ..rest] -> #(string.trim(first), rest)
  }
}

fn is_merge(header: String) -> Bool {
  list.any(
    [
      "Merge pull request ", "Merge branch ", "Merge remote-tracking branch ",
      "Merge tag ", "Merge commit ",
    ],
    fn(prefix) { string.starts_with(header, prefix) },
  )
}

fn parse_message(
  header: String,
  body: List(String),
) -> Result(#(Entry, Option(String)), Nil) {
  case header {
    "Revert \"" <> rest -> {
      let inner = case string.ends_with(rest, "\"") {
        True -> drop_last(rest)
        False -> rest
      }
      let scope = case parse_header(inner) {
        Ok(h) -> h.scope
        Error(Nil) -> None
      }
      Ok(#(Entry("revert", scope, inner, None, NoBump), revert_target(body)))
    }
    _ -> {
      use h <- result.try(parse_header(header))
      let breaking = case footer_note(body), h.bang {
        Some(note), _ -> Some(note)
        None, True -> Some(h.description)
        None, False -> None
      }
      let revert_of = case h.kind {
        "revert" -> revert_target(body)
        _ -> None
      }
      Ok(#(
        Entry(h.kind, h.scope, h.description, breaking, NoBump),
        revert_of,
      ))
    }
  }
}

fn bullet_entries(body: List(String)) -> List(Entry) {
  list.filter_map(body, fn(line) {
    let text = string.trim(line)
    let rest = case text {
      "* " <> rest -> Ok(rest)
      "- " <> rest -> Ok(rest)
      _ -> Error(Nil)
    }
    use rest <- result.try(rest)
    use h <- result.try(parse_header(rest))
    let breaking = case h.bang {
      True -> Some(h.description)
      False -> None
    }
    Ok(Entry(h.kind, h.scope, h.description, breaking, NoBump))
  })
}

fn breaking_token(line: String) -> Option(String) {
  case string.trim(line) {
    "BREAKING CHANGE:" <> rest -> Some(string.trim(rest))
    "BREAKING-CHANGE:" <> rest -> Some(string.trim(rest))
    _ -> None
  }
}

fn is_footer_line(line: String) -> Bool {
  let text = string.trim(line)
  let token_ok = fn(token) { token != "" && !string.contains(token, " ") }
  case string.split_once(text, ": ") {
    Ok(#(token, _)) -> token == "BREAKING CHANGE" || token_ok(token)
    Error(Nil) ->
      case string.split_once(text, " #") {
        Ok(#(token, _)) -> token_ok(token)
        Error(Nil) -> False
      }
  }
}

/// The text of the first BREAKING CHANGE footer, joined with its
/// continuation lines up to the next blank line or footer token.
fn footer_note(lines: List(String)) -> Option(String) {
  case lines {
    [] -> None
    [line, ..rest] ->
      case breaking_token(line) {
        None -> footer_note(rest)
        Some(first) -> {
          let more =
            rest
            |> list.take_while(fn(l) {
              string.trim(l) != "" && !is_footer_line(l)
            })
            |> list.map(string.trim)
          Some(string.trim(string.join([first, ..more], " ")))
        }
      }
  }
}

fn revert_target(lines: List(String)) -> Option(String) {
  lines
  |> list.find_map(fn(line) {
    use #(_, rest) <- result.try(string.split_once(
      line,
      "This reverts commit ",
    ))
    let word =
      rest
      |> string.trim
      |> string.split(" ")
      |> list.first
      |> result.unwrap("")
      |> strip_trailing(".")
      |> strip_trailing(",")
      |> string.lowercase
    case all_in(word, hex_digits) && string.length(word) >= 7 {
      True -> Ok(word)
      False -> Error(Nil)
    }
  })
  |> option.from_result
}

fn drop_last(s: String) -> String {
  string.slice(s, 0, string.length(s) - 1)
}

fn strip_trailing(s: String, suffix: String) -> String {
  case string.ends_with(s, suffix) {
    True -> string.slice(s, 0, string.length(s) - string.length(suffix))
    False -> s
  }
}

// ---------------------------------------------------------------------------
// Paths and ownership
// ---------------------------------------------------------------------------

/// Turns "./packages/api/", "packages\\api" and "packages/api" into the same
/// key. "." and "" both mean the repository root.
pub fn normalize_path(path: String) -> String {
  path
  |> string.trim
  |> string.replace("\\", "/")
  |> strip_dot_slash
  |> strip_slashes
}

fn strip_dot_slash(p: String) -> String {
  case p {
    "./" <> rest -> strip_dot_slash(rest)
    "." -> ""
    _ -> p
  }
}

fn strip_slashes(p: String) -> String {
  case string.ends_with(p, "/") {
    True -> strip_slashes(drop_last(p))
    False -> p
  }
}

fn is_under(file: String, dir: String) -> Bool {
  dir == "" || file == dir || string.starts_with(file, dir <> "/")
}

/// The package that owns a file: the one with the longest path that contains
/// it. packages/web owns packages/web/src/a.ts even when a root package
/// exists, and packages/web never claims packages/web-admin/x.ts.
pub fn owner_of(packages: List(Package), file: String) -> Result(String, Nil) {
  let file = normalize_path(file)
  packages
  |> list.filter(fn(p) { is_under(file, p.path) })
  |> list.fold(Error(Nil), fn(best, p) {
    let len = string.length(p.path)
    case best {
      Ok(#(_, best_len)) if best_len >= len -> best
      _ -> Ok(#(p.name, len))
    }
  })
  |> result.map(fn(pair) { pair.0 })
}

fn is_ignored(patterns: List(String), file: String) -> Bool {
  list.any(patterns, fn(pattern) {
    case pattern {
      "*." <> ext -> string.ends_with(file, "." <> ext)
      _ -> {
        let dir = normalize_path(pattern)
        dir != "" && is_under(file, dir)
      }
    }
  })
}

fn attribute(
  config: Config,
  packages: List(Package),
  files: List(String),
  scope: Option(String),
) -> Result(List(String), SkipReason) {
  let files =
    files
    |> list.map(normalize_path)
    |> list.filter(fn(f) { f != "" })
  case files {
    [] -> {
      let by_scope = case scope {
        Some(s) -> list.find(packages, fn(p) { p.name == s })
        None -> Error(Nil)
      }
      let root = list.find(packages, fn(p) { p.path == "" })
      case by_scope, root {
        Ok(p), _ -> Ok([p.name])
        _, Ok(p) -> Ok([p.name])
        _, _ -> Error(NoOwningPackage)
      }
    }
    _ -> {
      let counted =
        list.filter(files, fn(f) { !is_ignored(config.ignored_paths, f) })
      let owners =
        counted
        |> list.filter_map(owner_of(packages, _))
        |> list.unique
        |> list.sort(string.compare)
      case counted, owners {
        [], _ -> Error(OnlyIgnoredPaths)
        _, [] -> Error(NoOwningPackage)
        _, _ -> Ok(owners)
      }
    }
  }
}

fn unowned_files(
  config: Config,
  packages: List(Package),
  commits: List(Commit),
) -> List(String) {
  commits
  |> list.flat_map(fn(c) { c.files })
  |> list.map(normalize_path)
  |> list.filter(fn(f) {
    f != ""
    && !is_ignored(config.ignored_paths, f)
    && result.is_error(owner_of(packages, f))
  })
  |> list.unique
  |> list.sort(string.compare)
}

// ---------------------------------------------------------------------------
// Reverts
// ---------------------------------------------------------------------------

type Ledger {
  Ledger(
    order: List(String),
    seen: Dict(String, Pending),
    live: Set(String),
    consumed: Dict(String, String),
    removed_by: Dict(String, String),
  )
}

fn same_commit(a: String, b: String) -> Bool {
  let a = string.lowercase(a)
  let b = string.lowercase(b)
  string.length(a) >= 7
  && string.length(b) >= 7
  && { string.starts_with(a, b) || string.starts_with(b, a) }
}

/// Walks the range oldest first. A revert whose target is also in the range
/// toggles that target off, a revert of that revert toggles it back on and
/// so on. Reverts whose target was released earlier stay as real changes.
fn resolve_reverts(pending: List(Pending)) -> #(List(Pending), List(Skipped)) {
  let empty = Ledger([], dict.new(), set.new(), dict.new(), dict.new())
  let ledger = list.fold(pending, empty, record)
  let ordered = list.reverse(ledger.order)
  let live =
    list.filter_map(ordered, fn(sha) {
      case set.contains(ledger.live, sha) {
        True -> dict.get(ledger.seen, sha)
        False -> Error(Nil)
      }
    })
  let cancelled =
    list.filter_map(ordered, fn(sha) {
      use p <- result.try(dict.get(ledger.seen, sha))
      case
        set.contains(ledger.live, sha),
        dict.get(ledger.consumed, sha),
        dict.get(ledger.removed_by, sha)
      {
        True, _, _ -> Error(Nil)
        False, Ok(toggled), _ ->
          Ok(Skipped(sha, p.header, RevertHandledInRange(toggled)))
        False, _, Ok(by) -> Ok(Skipped(sha, p.header, RevertedInRange(by)))
        False, Error(Nil), Error(Nil) -> Error(Nil)
      }
    })
  #(live, cancelled)
}

fn record(ledger: Ledger, p: Pending) -> Ledger {
  let sha = p.change.sha
  let earlier = ledger.order
  let ledger =
    Ledger(
      ..ledger,
      order: [sha, ..ledger.order],
      seen: dict.insert(ledger.seen, sha, p),
    )
  let target = case p.change.revert_of {
    None -> Error(Nil)
    Some(t) -> list.find(earlier, fn(s) { same_commit(s, t) })
  }
  case target {
    Error(Nil) -> Ledger(..ledger, live: set.insert(ledger.live, sha))
    Ok(t) -> {
      let #(toggled, flip) = case dict.get(ledger.consumed, t) {
        Ok(inner) -> #(inner, True)
        Error(Nil) -> #(t, set.contains(ledger.live, t))
      }
      let ledger =
        Ledger(..ledger, consumed: dict.insert(ledger.consumed, sha, toggled))
      case flip {
        True -> toggle(ledger, toggled, sha)
        False -> ledger
      }
    }
  }
}

fn toggle(ledger: Ledger, sha: String, by: String) -> Ledger {
  case set.contains(ledger.live, sha) {
    True ->
      Ledger(
        ..ledger,
        live: set.delete(ledger.live, sha),
        removed_by: dict.insert(ledger.removed_by, sha, by),
      )
    False ->
      Ledger(
        ..ledger,
        live: set.insert(ledger.live, sha),
        removed_by: dict.delete(ledger.removed_by, sha),
      )
  }
}

// ---------------------------------------------------------------------------
// Bump propagation
// ---------------------------------------------------------------------------

fn raise(state: BumpState, name: String, bump: Bump, reason: Reason) -> BumpState {
  case bump {
    NoBump -> state
    _ -> {
      let #(current, reasons) =
        dict.get(state, name) |> result.unwrap(#(NoBump, []))
      let reasons = case list.contains(reasons, reason) {
        True -> reasons
        False -> list.append(reasons, [reason])
      }
      dict.insert(state, name, #(max_bump(current, bump), reasons))
    }
  }
}

fn current_bump(state: BumpState, name: String) -> Bump {
  case dict.get(state, name) {
    Ok(#(bump, _)) -> bump
    Error(Nil) -> NoBump
  }
}

fn initial_state(packages: List(Package), changes: List(Change)) -> BumpState {
  let base =
    list.fold(packages, dict.new(), fn(acc, p) {
      dict.insert(acc, p.name, #(NoBump, []))
    })
  list.fold(changes, base, fn(acc, change) {
    list.fold(change.packages, acc, fn(a, name) {
      raise(a, name, change.bump, DirectChanges)
    })
  })
}

fn dependents_map(packages: List(Package)) -> Dict(String, List(String)) {
  let names = set.from_list(list.map(packages, fn(p) { p.name }))
  list.fold(packages, dict.new(), fn(acc, p) {
    p.dependencies
    |> list.unique
    |> list.filter(fn(d) { d != p.name && set.contains(names, d) })
    |> list.fold(acc, fn(a, dep) {
      let existing = dict.get(a, dep) |> result.unwrap([])
      dict.insert(a, dep, list.append(existing, [p.name]))
    })
  })
}

/// Applies dependency propagation and group alignment until no bump moves.
/// Bumps only ever rise and there are four of them, so this always ends.
fn settle(
  config: Config,
  dependents: Dict(String, List(String)),
  state: BumpState,
) -> BumpState {
  let next =
    state
    |> spread_to_dependents(config, dependents, _)
    |> align_groups(config, _)
  case bump_view(next) == bump_view(state) {
    True -> next
    False -> settle(config, dependents, next)
  }
}

fn bump_view(state: BumpState) -> List(#(String, Bump)) {
  state
  |> dict.to_list
  |> list.map(fn(kv) {
    let #(name, #(bump, _)) = kv
    #(name, bump)
  })
  |> list.sort(fn(a, b) { string.compare(a.0, b.0) })
}

fn spread_to_dependents(
  config: Config,
  dependents: Dict(String, List(String)),
  state: BumpState,
) -> BumpState {
  case config.dependent_bump {
    NoBump -> state
    bump ->
      dict.fold(state, state, fn(acc, name, entry) {
        let #(own, _) = entry
        case own {
          NoBump -> acc
          _ ->
            dict.get(dependents, name)
            |> result.unwrap([])
            |> list.fold(acc, fn(a, d) {
              raise(a, d, bump, DependencyBumped(name))
            })
        }
      })
  }
}

fn align_groups(config: Config, state: BumpState) -> BumpState {
  let state =
    list.fold(config.fixed_groups, state, fn(acc, group) {
      align(acc, group, FixedGroup, True)
    })
  list.fold(config.linked_groups, state, fn(acc, group) {
    align(acc, group, LinkedGroup, False)
  })
}

fn align(
  state: BumpState,
  group: List(String),
  reason: Reason,
  include_idle: Bool,
) -> BumpState {
  let top =
    list.fold(group, NoBump, fn(acc, name) {
      max_bump(acc, current_bump(state, name))
    })
  list.fold(group, state, fn(acc, name) {
    let own = current_bump(acc, name)
    case top, own, include_idle {
      NoBump, _, _ -> acc
      _, NoBump, False -> acc
      _, _, _ ->
        case bump_rank(own) < bump_rank(top) {
          True -> raise(acc, name, top, reason)
          False -> acc
        }
    }
  })
}

// ---------------------------------------------------------------------------
// Versions and publish order
// ---------------------------------------------------------------------------

fn group_of(config: Config, name: String) -> List(String) {
  list.append(config.fixed_groups, config.linked_groups)
  |> list.find(fn(group) { list.contains(group, name) })
  |> result.unwrap([name])
}

fn compute_releases(
  config: Config,
  packages: List(Package),
  state: BumpState,
  contributing: List(Change),
) -> Result(List(Release), PlanError) {
  let by_name = dict.from_list(list.map(packages, fn(p) { #(p.name, p) }))
  packages
  |> list.sort(fn(a, b) { string.compare(a.name, b.name) })
  |> list.try_fold([], fn(acc, p) {
    let #(bump, reasons) =
      dict.get(state, p.name) |> result.unwrap(#(NoBump, []))
    let changes =
      contributing
      |> list.filter(fn(c) { list.contains(c.packages, p.name) })
      |> list.reverse
    use release <- result.try(release_for(
      config,
      by_name,
      p,
      bump,
      reasons,
      changes,
    ))
    case release {
      Some(r) -> Ok([r, ..acc])
      None -> Ok(acc)
    }
  })
  |> result.map(list.reverse)
}

fn release_for(
  config: Config,
  by_name: Dict(String, Package),
  p: Package,
  bump: Bump,
  reasons: List(Reason),
  changes: List(Change),
) -> Result(Option(Release), PlanError) {
  case bump {
    NoBump ->
      case config.prerelease, config.graduate_prereleases, p.version.pre {
        None, True, [_, ..] -> {
          let to = next_stable(p.version, Patch)
          Ok(Some(Release(p.name, p.version, to, NoBump, [Graduation], changes)))
        }
        _, _, _ -> Ok(None)
      }
    _ -> {
      let base =
        list.fold(group_of(config, p.name), p.version, fn(acc, name) {
          case dict.get(by_name, name) {
            Ok(member) ->
              case compare_versions(member.version, acc) {
                Gt -> member.version
                _ -> acc
              }
            Error(Nil) -> acc
          }
        })
      let effective = apply_pre_major(config.pre_major, base, bump)
      let to = next_version(base, effective, config.prerelease)
      case compare_versions(to, p.version) {
        Gt -> Ok(Some(Release(p.name, p.version, to, effective, reasons, changes)))
        _ -> Error(VersionWouldRegress(p.name, p.version, to))
      }
    }
  }
}

/// Dependencies before dependents, alphabetical among packages that are ready
/// at the same time, so the order is stable from run to run.
fn publish_order(
  packages: List(Package),
  releasing: Set(String),
) -> Result(List(String), List(String)) {
  let deps =
    list.fold(packages, dict.new(), fn(acc, p) {
      case set.contains(releasing, p.name) {
        False -> acc
        True ->
          dict.insert(
            acc,
            p.name,
            list.filter(p.dependencies, fn(d) {
              d != p.name && set.contains(releasing, d)
            }),
          )
      }
    })
  order_loop(
    list.sort(set.to_list(releasing), string.compare),
    deps,
    set.new(),
    [],
  )
}

fn order_loop(
  remaining: List(String),
  deps: Dict(String, List(String)),
  done: Set(String),
  acc: List(String),
) -> Result(List(String), List(String)) {
  let ready =
    list.find(remaining, fn(name) {
      dict.get(deps, name)
      |> result.unwrap([])
      |> list.all(fn(d) { set.contains(done, d) })
    })
  case remaining, ready {
    [], _ -> Ok(list.reverse(acc))
    _, Error(Nil) -> Error(remaining)
    _, Ok(name) ->
      order_loop(
        list.filter(remaining, fn(n) { n != name }),
        deps,
        set.insert(done, name),
        [name, ..acc],
      )
  }
}

// ---------------------------------------------------------------------------
// git log input
// ---------------------------------------------------------------------------

/// Parses the output of
/// git log --format=%x1e%H%x1f%B%x1f --name-only <from>..<to>
/// into commits, newest first. Records without a sha are dropped.
pub fn parse_git_log(raw: String) -> List(Commit) {
  raw
  |> string.replace("\r\n", "\n")
  |> string.split("\u{1E}")
  |> list.filter_map(fn(record) {
    case string.split(record, "\u{1F}") {
      [sha, message, files] -> Ok(Commit(string.trim(sha), message, lines(files)))
      [sha, message] -> Ok(Commit(string.trim(sha), message, []))
      _ -> Error(Nil)
    }
  })
  |> list.filter(fn(c) { c.sha != "" })
}

fn lines(block: String) -> List(String) {
  block
  |> string.split("\n")
  |> list.map(string.trim)
  |> list.filter(fn(l) { l != "" })
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

type Line {
  Line(sha: String, entry: Entry)
}

const sectioned_kinds = ["feat", "fix", "perf", "revert"]

/// Markdown release notes for one package of the plan. Error(Nil) when the
/// package is not releasing.
pub fn render_changelog(
  plan: Plan,
  package: String,
  date: String,
) -> Result(String, Nil) {
  use release <- result.try(
    list.find(plan.releases, fn(r) { r.package == package }),
  )
  let rows =
    list.flat_map(release.changes, fn(c) {
      c.entries
      |> list.filter(fn(e) { e.bump != NoBump })
      |> list.map(fn(e) { Line(c.sha, e) })
    })
  let plain = list.filter(rows, fn(l) { l.entry.breaking == None })
  let of_kind = fn(kind) { list.filter(plain, fn(l) { l.entry.kind == kind }) }
  let sections = [
    #(
      "Breaking changes",
      rows
        |> list.filter(fn(l) { option.is_some(l.entry.breaking) })
        |> list.map(render_line),
    ),
    #("Features", list.map(of_kind("feat"), render_line)),
    #("Fixes", list.map(of_kind("fix"), render_line)),
    #("Performance", list.map(of_kind("perf"), render_line)),
    #("Reverts", list.map(of_kind("revert"), render_line)),
    #(
      "Other changes",
      plain
        |> list.filter(fn(l) { !list.contains(sectioned_kinds, l.entry.kind) })
        |> list.map(render_line),
    ),
    #("Dependencies", list.filter_map(release.reasons, render_reason(plan, _))),
  ]
  let blocks =
    list.filter_map(sections, fn(section) {
      case section {
        #(_, []) -> Error(Nil)
        #(title, items) -> Ok("### " <> title <> "\n\n" <> string.join(items, "\n"))
      }
    })
  let heading = "## " <> version_to_string(release.to) <> " (" <> date <> ")"
  Ok(string.join([heading, ..blocks], "\n\n") <> "\n")
}

fn render_line(line: Line) -> String {
  let e = line.entry
  let description = e.description
  let scope = case e.scope {
    Some(s) -> "**" <> s <> ":** "
    None -> ""
  }
  let base =
    "- " <> scope <> e.description <> " (" <> string.slice(line.sha, 0, 7) <> ")"
  case e.breaking {
    Some(note) if note != "" && note != description -> base <> "\n  " <> note
    _ -> base
  }
}

fn render_reason(plan: Plan, reason: Reason) -> Result(String, Nil) {
  case reason {
    DependencyBumped(dep) ->
      case list.find(plan.releases, fn(r) { r.package == dep }) {
        Ok(r) ->
          Ok("- Updated `" <> dep <> "` to " <> version_to_string(r.to))
        Error(Nil) -> Ok("- Updated `" <> dep <> "`")
      }
    FixedGroup -> Ok("- Released with its fixed version group")
    LinkedGroup -> Ok("- Version aligned with its linked group")
    Graduation -> Ok("- Promoted the prerelease to a stable release")
    DirectChanges -> Error(Nil)
  }
}

/// One line per release, for logs and pull request comments.
pub fn summary(plan: Plan) -> String {
  plan.releases
  |> list.map(fn(r) {
    r.package
    <> " "
    <> version_to_string(r.from)
    <> " -> "
    <> version_to_string(r.to)
    <> " ("
    <> bump_to_string(r.bump)
    <> ")"
  })
  |> string.join("\n")
}

pub fn describe_skip(reason: SkipReason) -> String {
  case reason {
    MergeCommit -> "merge commit"
    NotConventional -> "not a Conventional Commit"
    NoReleaseType(kind) -> "type " <> kind <> " does not release"
    OnlyIgnoredPaths -> "every changed file matches ignored_paths"
    NoOwningPackage -> "no package owns the changed files"
    RevertedInRange(by) -> "reverted inside the range by " <> by
    RevertHandledInRange(toggled) ->
      "revert of a commit inside the range, it toggled " <> toggled
  }
}

pub fn describe_error(error: PlanError) -> String {
  case error {
    EmptyPackageName -> "a package has an empty name"
    DuplicatePackage(name) -> "package " <> name <> " is listed twice"
    DuplicatePath(path) ->
      "two packages share the path \"" <> path <> "\""
    UnknownGroupMember(name) ->
      "group member " <> name <> " is not a workspace package"
    PackageInTwoGroups(name) ->
      "package " <> name <> " appears in more than one group"
    InvalidChannel(ch) ->
      "prerelease channel \""
      <> ch
      <> "\" must be letters, digits or hyphens and not only digits"
    NonConventionalCommit(sha, header) ->
      "commit " <> sha <> " is not a Conventional Commit: " <> header
    UnknownType(sha, kind) ->
      "commit " <> sha <> " uses type " <> kind <> " which no list names"
    VersionWouldRegress(name, from, to) ->
      "package "
      <> name
      <> " would go from "
      <> version_to_string(from)
      <> " down to "
      <> version_to_string(to)
      <> ", check the prerelease channel"
  }
}
