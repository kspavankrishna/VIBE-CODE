# Monorepo Release Planner

A pure Gleam release planner for monorepos that turns a range of Conventional Commits into the next version of every package, the reason for each bump, a safe publish order and Markdown changelogs. It handles the cases the usual scripts get wrong: reverts inside the range, squash merges, prerelease channels, 0.x packages, version groups and dependency cycles.

**Language:** Gleam | **Lines:** 1522 | **Added:** 2026-12-07

## What this solves

Every team that moves to a monorepo ends up writing a release script. The first version reads `git log`, looks for `feat:` and `fix:`, bumps a number and publishes. It works for a month. Then the gaps show up one by one.

A feature lands and gets reverted two commits later and the script still ships a minor release with a changelog line for a feature that does not exist. A pull request is squash merged with a title like `chore: merge api work` while the body lists three features, so nothing gets released at all. A file under `packages/web-admin` is credited to `packages/web` because the script used a plain prefix match. A shared library releases a new version but the packages that depend on it do not, so the next install pulls a mismatched pair. Someone switches the prerelease channel from `rc` back to `beta` and the registry rejects `1.5.0-beta.0` because `1.5.0-rc.1` already exists and is higher. A package at `0.9.1` gets a breaking change and jumps to `1.0.0` when the team wanted to stay in 0.x. Two packages depend on each other and the publish step hangs or publishes them in the wrong order.

Tools like changesets, release-please, semantic-release and Lerna each cover part of this. Each ties the logic to its own config format, its own CLI and often its own registry. This module pulls the planning part out into plain functions. You hand it the packages and the commits. It hands back a `Plan` with releases, a publish order, every skipped commit with a reason and every changed file that no package owns. It does no I/O, so you can drive it from any CI system, test it with plain data and replay a bad release from a saved log.

## Why I built it

I kept seeing release scripts that nobody trusted. When a version came out wrong the only way to find out why was to rerun the script with print statements against the same commit range. The logic was mixed with shell calls, tag lookups and registry uploads, so none of the hard cases had tests.

I wanted a planner where every decision is visible in the output. If a package releases, its `reasons` list says whether that was its own commits, a dependency, a fixed group, a linked group or a prerelease graduation. If a commit did not count, `skipped` says why: merge commit, not conventional, a type that does not release, only ignored files, no owning package or cancelled by a revert. When release day goes wrong you read the plan instead of guessing.

Gleam fits this well. The custom types force every case to be named and handled, the compiler catches missing branches and the same file runs on the Erlang VM and on JavaScript. That means one planner can run inside a BEAM service, a Node based CI step or a Deno script without a rewrite.

## When to use it

Use it when you run a monorepo with several publishable packages and you follow Conventional Commits, even loosely. It works for npm workspaces, Hex umbrella apps, Cargo workspaces, Gradle multi module builds or Go modules in one repository, because it never reads a manifest. You map your packages to a name, a directory, a current version and a list of internal dependency names. It does the rest.

It is also useful as a dry run gate in pull requests. Run it on the branch, print `summary` into a comment and reviewers see which packages a merge will release before anything ships.

Do not use it as a full release tool on its own. It does not read tags, write manifests, push commits or publish to a registry. Those steps stay in your pipeline, which keeps the planner small and testable. It also does not check declared version ranges between packages, so every internal dependency counts as needing a republish when its dependency releases.

## How it works

**Versions.** `parse_version` reads SemVer 2.0.0 strings with an optional leading `v`, rejecting leading zeros, empty prerelease parts and empty build metadata. `compare_versions` implements the precedence rules from the spec: core numbers first, a release outranks any prerelease, numeric identifiers sort below alphanumeric ones and a shorter identifier list sorts first when all shared parts match. Build metadata is kept for `version_to_string` but never affects order.

**Bumps.** A `Bump` is `NoBump`, `Patch`, `Minor` or `Major`, ranked by `bump_rank` and combined with `max_bump`. `next_stable` follows npm semver behaviour for prereleases: a minor bump on `1.3.0-rc.2` gives `1.3.0`, not `1.4.0`, because the prerelease already points at that line. `next_version` adds the prerelease channel. On the same channel and the same target line it increments the counter, otherwise it starts the channel at `.0` on the new target. `apply_pre_major` applies the `PreMajor` policy for 0.x packages: `KeepMajor` follows the spec, `ShiftDown` turns breaking into minor and features into patch, `BreakingAsMinor` only shifts breaking changes.

**Commit parsing.** `parse_header` reads `type(scope)!: description` strictly. The type must be letters only, an empty scope is rejected and `feat!(api):` is rejected because the bang belongs after the scope. Breaking changes come from the bang or from a `BREAKING CHANGE:` or `BREAKING-CHANGE:` footer, including continuation lines up to the next blank line or footer token. Merge commits are recognised by their standard git headers and skipped. Git's own `Revert "..."` header and the `revert:` type are both understood. The target sha is read from the `This reverts commit` line. When `squash_bullets` is on, lines in the body that start with `* ` or `- ` and parse as conventional headers become extra entries, so a squash merge titled `chore:` still releases the features listed inside it.

**Ownership.** `normalize_path` makes `./packages/api/`, `packages\api` and `packages/api` the same key. `owner_of` picks the package with the longest directory that contains the file, with a real path boundary, so `packages/web` never claims `packages/web-admin/login.ts`. Files matching `ignored_paths` (a directory, an exact path or a `*.ext` suffix) do not count. A commit with no file list falls back to a package whose name equals the scope, then to a root package. Files that no package owns are collected into `unowned_files`, which is usually the first sign that a new package was added to the repository but not to the planner.

**Reverts.** The private `resolve_reverts` function walks the range oldest first with a small ledger. A revert whose target is also in the range toggles that target off. Both drop out with `RevertedInRange` and `RevertHandledInRange` reasons. A revert of that revert toggles the original back on. The chain keeps working at any depth. A revert of a commit that was released earlier stays as a real patch change. Short and full shas match each other by prefix with a seven character minimum.

**Propagation.** `initial_state` raises each package to the highest bump among its own commits. `settle` then repeats two steps until no bump moves: `spread_to_dependents` gives every dependent of a releasing package the `dependent_bump` (patch by default, `NoBump` turns it off) and `align_groups` applies `fixed_groups` and `linked_groups`. Fixed group members always release together, linked group members only align when they already release. Bumps only rise and there are four of them, so the loop always ends. Cycles in the dependency graph do not cause trouble here.

**Versions per package.** `compute_releases` walks packages in name order. For a grouped package the base is the highest current version in its group, so every member lands on one shared version. The computed version must be strictly higher than the current one, otherwise planning stops with `VersionWouldRegress` instead of letting the registry reject the publish halfway through. With `graduate_prereleases` on and no prerelease channel, a package sitting on `1.4.0-rc.3` with no new commits is still released as `1.4.0` with the `Graduation` reason.

**Publish order.** `publish_order` runs a topological sort over the releasing packages only, picking the alphabetically first ready package each step so the order is stable between runs. If a cycle blocks it, you get `Error(blocked)` listing every package that could not be placed, rather than a silent partial order.

**Output.** `parse_git_log` reads the record separated format shown below. `render_changelog` builds Markdown with sections for breaking changes, features, fixes, performance, reverts, other changes and dependencies. `summary`, `describe_skip` and `describe_error` turn the plan and its failures into plain text for logs and pull request comments.

## Usage

Copy `monorepo_release_planner.gleam` into the `src/` folder of a Gleam project. The module only needs `gleam_stdlib`. The example below also uses the `simplifile` package to read the log file. The tests use `gleeunit`.

Export the commit range with a format the parser understands. `%x1e` and `%x1f` are the ASCII record and unit separators, which never appear in normal commit text.

```sh
git log --format=%x1e%H%x1f%B%x1f --name-only v1.4.2..HEAD > range.log
```

Then plan the release:

```gleam
import gleam/io
import gleam/list
import gleam/option.{Some}
import monorepo_release_planner as planner
import simplifile

pub fn main() {
  let assert Ok(core) = planner.parse_version("1.4.2")
  let assert Ok(api) = planner.parse_version("2.0.0")
  let assert Ok(web) = planner.parse_version("0.9.1")
  let packages = [
    planner.Package("core", "packages/core", core, []),
    planner.Package("api", "packages/api", api, ["core"]),
    planner.Package("web", "packages/web", web, ["api", "react"]),
  ]
  let config =
    planner.Config(
      ..planner.default_config(),
      ignored_paths: ["*.md", "docs"],
      pre_major: planner.ShiftDown,
      prerelease: Some("rc"),
    )
  let assert Ok(raw) = simplifile.read("range.log")
  let commits = planner.parse_git_log(raw)

  case planner.plan(config, packages, commits) {
    Error(error) -> io.println("release blocked: " <> planner.describe_error(error))
    Ok(plan) -> {
      io.println(planner.summary(plan))
      case plan.publish_order {
        Ok(order) -> io.println("publish: " <> string_join(order))
        Error(blocked) -> io.println("cycle among: " <> string_join(blocked))
      }
      list.each(plan.skipped, fn(s) {
        io.println(s.sha <> " skipped: " <> planner.describe_skip(s.reason))
      })
      case planner.render_changelog(plan, "api", "2026-12-07") {
        Ok(notes) -> io.println(notes)
        Error(Nil) -> Nil
      }
    }
  }
}

fn string_join(names: List(String)) -> String {
  list.fold(names, "", fn(acc, n) {
    case acc {
      "" -> n
      _ -> acc <> ", " <> n
    }
  })
}
```

A feature in `core` with the config above prints `core 1.4.2 -> 1.5.0-rc.0 (minor)`, then patch prereleases for `api` and `web` with a Dependencies section in their changelogs. Run the tests with `gleam test`.

## Notes

The commit list must be newest first, which is what `git log` prints. The planner reverses it internally so reverts are resolved in the order they happened.

Gleam module names must be lowercase with underscores, so the file is `monorepo_release_planner.gleam` rather than a PascalCase name. That is a rule of the language, not a style choice.

Dependencies that are not workspace package names, like `react` in the example, are ignored. Self references are ignored too. The planner does not look at version ranges, so if your package manager would accept the new dependency version without a republish you may want `dependent_bump: NoBump` and your own range check.

A squash merge credits every entry in its body to every package the commit touched. If one squashed pull request spans several packages with different changes, the bump for each package is the highest entry in the whole commit. Splitting pull requests per package or using merge commits gives finer results.

Strict mode turns non conventional commits and unknown types into hard errors. Breaking changes are always major before the 0.x policy runs, even on a type that would normally not release, because a breaking `chore!:` is still breaking.

Rename detection depends on your `git log` flags. With `--name-only` a rename shows only the new path, so a file moved out of a package is credited to its new owner. Add `--no-renames` if you want both sides of a move to count.

Keys and identifiers are compared with `string.compare`, which is byte order on Erlang and code unit order on JavaScript. Both match the SemVer rule for ASCII identifiers, which is all the spec allows.
