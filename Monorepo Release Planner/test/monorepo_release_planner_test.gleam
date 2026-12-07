import gleam/list
import gleam/option.{None, Some}
import gleeunit
import monorepo_release_planner as mrp

pub fn main() {
  gleeunit.main()
}

fn v(raw: String) -> mrp.Version {
  let assert Ok(version) = mrp.parse_version(raw)
  version
}

fn pkg(
  name: String,
  path: String,
  version: String,
  deps: List(String),
) -> mrp.Package {
  mrp.Package(name, path, v(version), deps)
}

fn workspace() -> List(mrp.Package) {
  [
    pkg("core", "packages/core", "1.4.2", []),
    pkg("api", "./packages/api/", "2.0.0", ["core"]),
    pkg("web", "packages/web", "0.9.1", ["api", "react"]),
    pkg("cli", "tools/cli", "1.0.0", ["core"]),
  ]
}

fn commit(sha: String, message: String, files: List(String)) -> mrp.Commit {
  mrp.Commit(sha, message, files)
}

fn to_of(plan: mrp.Plan, name: String) -> String {
  let assert Ok(r) = list.find(plan.releases, fn(r) { r.package == name })
  mrp.version_to_string(r.to)
}

fn released(plan: mrp.Plan) -> List(String) {
  list.map(plan.releases, fn(r) { r.package })
}

pub fn semver_precedence_follows_the_spec_test() {
  let ordered = [
    "1.0.0-alpha", "1.0.0-alpha.1", "1.0.0-alpha.beta", "1.0.0-beta",
    "1.0.0-beta.2", "1.0.0-beta.11", "1.0.0-rc.1", "1.0.0",
  ]
  let sorted =
    ordered
    |> list.reverse
    |> list.map(v)
    |> list.sort(mrp.compare_versions)
  assert list.map(sorted, mrp.version_to_string) == ordered
}

pub fn invalid_versions_are_rejected_test() {
  let bad = ["01.2.3", "1.2", "1.2.3-", "1.2.3+", "1.2.3-01", "1.2.x", ""]
  assert list.all(bad, fn(raw) {
    case mrp.parse_version(raw) {
      Ok(_) -> False
      Error(_) -> True
    }
  })
  assert mrp.version_to_string(v("v1.2.3-rc.1+sha.5")) == "1.2.3-rc.1+sha.5"
}

pub fn feature_propagates_patch_bumps_to_dependents_test() {
  let commits = [
    commit("aaaaaaa1", "feat(core): add retry budget", [
      "packages/core/src/retry.ts",
    ]),
  ]
  let assert Ok(plan) = mrp.plan(mrp.default_config(), workspace(), commits)
  assert to_of(plan, "core") == "1.5.0"
  assert to_of(plan, "api") == "2.0.1"
  assert to_of(plan, "cli") == "1.0.1"
  assert to_of(plan, "web") == "0.9.2"
  assert plan.publish_order == Ok(["core", "api", "cli", "web"])
}

pub fn breaking_footer_respects_the_pre_major_policy_test() {
  let commits = [
    commit(
      "bbbbbbb1",
      "fix(web): drop legacy router\n\nBREAKING CHANGE: the /v1 routes are gone",
      ["packages/web/router.ts"],
    ),
  ]
  let assert Ok(strict) = mrp.plan(mrp.default_config(), workspace(), commits)
  assert to_of(strict, "web") == "1.0.0"
  let config = mrp.Config(..mrp.default_config(), pre_major: mrp.ShiftDown)
  let assert Ok(shifted) = mrp.plan(config, workspace(), commits)
  assert to_of(shifted, "web") == "0.10.0"
}

pub fn revert_inside_the_range_cancels_out_test() {
  let commits = [
    commit(
      "2222222bbbb",
      "Revert \"feat(core): add retry budget\"\n\nThis reverts commit 1111111aaaa.",
      ["packages/core/src/retry.ts"],
    ),
    commit("1111111aaaa", "feat(core): add retry budget", [
      "packages/core/src/retry.ts",
    ]),
  ]
  let assert Ok(plan) = mrp.plan(mrp.default_config(), workspace(), commits)
  assert plan.releases == []
  assert list.map(plan.skipped, fn(s) { s.reason })
    == [
      mrp.RevertHandledInRange("1111111aaaa"),
      mrp.RevertedInRange("2222222bbbb"),
    ]
}

pub fn reverting_the_revert_restores_the_feature_test() {
  let commits = [
    commit(
      "3333333cccc",
      "Revert \"Revert \"feat(core): add retry budget\"\"\n\nThis reverts commit 2222222bbbb.",
      ["packages/core/src/retry.ts"],
    ),
    commit(
      "2222222bbbb",
      "Revert \"feat(core): add retry budget\"\n\nThis reverts commit 1111111aaaa.",
      ["packages/core/src/retry.ts"],
    ),
    commit("1111111aaaa", "feat(core): add retry budget", [
      "packages/core/src/retry.ts",
    ]),
  ]
  let assert Ok(plan) = mrp.plan(mrp.default_config(), workspace(), commits)
  assert to_of(plan, "core") == "1.5.0"
}

pub fn revert_of_released_code_is_a_patch_test() {
  let commits = [
    commit(
      "4444444dddd",
      "Revert \"feat(cli): colour output\"\n\nThis reverts commit 9999999eeee.",
      ["tools/cli/main.ts"],
    ),
  ]
  let assert Ok(plan) = mrp.plan(mrp.default_config(), workspace(), commits)
  assert released(plan) == ["cli"]
  assert to_of(plan, "cli") == "1.0.1"
}

pub fn squash_bullets_count_and_render_test() {
  let commits = [
    commit(
      "5555555ffff",
      "chore: merge api work (#42)\n\n* feat(api): stream responses\n* fix(api): close idle sockets\n* docs: typo",
      ["packages/api/stream.ts"],
    ),
  ]
  let assert Ok(plan) = mrp.plan(mrp.default_config(), workspace(), commits)
  assert to_of(plan, "api") == "2.1.0"
  let assert Ok(notes) = mrp.render_changelog(plan, "api", "2026-12-07")
  assert notes
    == "## 2.1.0 (2026-12-07)\n\n### Features\n\n- **api:** stream responses (5555555)\n\n### Fixes\n\n- **api:** close idle sockets (5555555)\n"
  let assert Ok(web_notes) = mrp.render_changelog(plan, "web", "2026-12-07")
  assert web_notes
    == "## 0.9.2 (2026-12-07)\n\n### Dependencies\n\n- Updated `api` to 2.1.0\n"
}

pub fn path_boundaries_and_ignored_files_test() {
  let config = mrp.Config(..mrp.default_config(), ignored_paths: ["*.md"])
  let commits = [
    commit("6666666aaaa", "fix(core): typo in readme", [
      "packages/core/README.md",
    ]),
    commit("7777777aaaa", "fix: admin login", ["packages/web-admin/login.ts"]),
  ]
  let assert Ok(plan) = mrp.plan(config, workspace(), commits)
  assert plan.releases == []
  assert plan.unowned_files == ["packages/web-admin/login.ts"]
  assert list.map(plan.skipped, fn(s) { s.reason })
    == [mrp.OnlyIgnoredPaths, mrp.NoOwningPackage]
}

pub fn prerelease_counters_test() {
  let current = v("1.5.0-rc.1")
  let rc = Some("rc")
  assert mrp.version_to_string(mrp.next_version(current, mrp.Patch, rc))
    == "1.5.0-rc.2"
  assert mrp.version_to_string(mrp.next_version(current, mrp.Minor, rc))
    == "1.5.0-rc.2"
  assert mrp.version_to_string(mrp.next_version(current, mrp.Major, rc))
    == "2.0.0-rc.0"
  assert mrp.version_to_string(mrp.next_version(v("1.4.2"), mrp.Minor, rc))
    == "1.5.0-rc.0"
  assert mrp.version_to_string(mrp.next_version(current, mrp.Patch, None))
    == "1.5.0"
}

pub fn switching_channel_backwards_is_an_error_test() {
  let packages = [
    pkg("core", "packages/core", "1.5.0-rc.1", []),
  ]
  let config = mrp.Config(..mrp.default_config(), prerelease: Some("beta"))
  let commits = [commit("8888888aaaa", "fix: guard nil", ["packages/core/a.ts"])]
  let assert Error(mrp.VersionWouldRegress("core", _, _)) =
    mrp.plan(config, packages, commits)
  Nil
}

pub fn fixed_group_moves_together_test() {
  let config =
    mrp.Config(..mrp.default_config(), fixed_groups: [["api", "cli"]])
  let commits = [commit("9999999aaaa", "fix(cli): exit code", ["tools/cli/a.ts"])]
  let assert Ok(plan) = mrp.plan(config, workspace(), commits)
  assert to_of(plan, "cli") == "2.0.1"
  assert to_of(plan, "api") == "2.0.1"
  assert to_of(plan, "web") == "0.9.2"
  assert released(plan) == ["api", "cli", "web"]
}

pub fn strict_mode_rejects_free_text_test() {
  let config = mrp.Config(..mrp.default_config(), strict: True)
  let commits = [commit("abcdef12", "quick fix", ["packages/core/a.ts"])]
  let assert Error(mrp.NonConventionalCommit("abcdef12", "quick fix")) =
    mrp.plan(config, workspace(), commits)
  Nil
}

pub fn cycles_block_the_publish_order_test() {
  let packages = [
    pkg("a", "a", "1.0.0", ["b"]),
    pkg("b", "b", "1.0.0", ["a"]),
  ]
  let commits = [commit("abcdef12", "feat: thing", ["a/x.ts"])]
  let assert Ok(plan) = mrp.plan(mrp.default_config(), packages, commits)
  assert to_of(plan, "a") == "1.1.0"
  assert to_of(plan, "b") == "1.0.1"
  assert plan.publish_order == Error(["a", "b"])
}

pub fn parses_git_log_records_test() {
  let raw =
    "\u{1E}abc1234def\u{1F}feat(core): x\n\nbody line\n\u{1F}\n\npackages/core/a.ts\npackages/core/b.ts\n"
    <> "\u{1E}fed4321cba\u{1F}Merge pull request #7 from a/b\n\u{1F}\n"
  let commits = mrp.parse_git_log(raw)
  assert list.map(commits, fn(c) { c.sha }) == ["abc1234def", "fed4321cba"]
  let assert [first, second] = commits
  assert first.files == ["packages/core/a.ts", "packages/core/b.ts"]
  assert second.files == []
}

pub fn header_grammar_test() {
  let assert Ok(h) = mrp.parse_header("feat(api)!: drop v1")
  assert h == mrp.Header("feat", Some("api"), True, "drop v1")
  let rejected = ["feat!(api): x", "feat(): x", "feat:x", "feat: ", "fix up: x"]
  assert list.all(rejected, fn(line) {
    case mrp.parse_header(line) {
      Ok(_) -> False
      Error(_) -> True
    }
  })
}
