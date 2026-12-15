# Universal Link Match Simulator

An Objective-C command line tool that reads an `apple-app-site-association` file, replays Apple's universal link matching rules against a list of URLs and tells you which ones open the app, which ones stay in Safari and why. It also proves which components in the file can never fire, so a dead exclusion gets caught in CI and not by a customer who lands in the wrong screen.

**Language:** Objective-C | **Lines:** 2224 | **Added:** 2026-12-15

## What this solves

Universal links fail silently. You tap a link, Safari opens and nothing tells you why the app did not. There is no log line, no error code and no local validator from Apple. The association file is fetched through Apple's CDN, which caches it for hours or days, so every guess costs you a deploy plus a wait.

Most broken universal links come from a short list of mistakes in the AASA file:

- A broad component such as `{ "/": "*" }` sits above an exclusion. The first match wins, so the exclusion never runs and `/admin` or `/reset-password` opens the app.
- A key is misspelled, for example `"path"` in place of `"/"`. Unknown keys are ignored, so the component has no pattern left and matches every URL on the domain.
- A path pattern such as `/promo?code=*` tries to match a query string. In a pattern `?` is a one character wildcard, so it does something quite different.
- `"exclude": "true"` is a string where a boolean is required, so it gets ignored.
- The pattern is `/Help` and the link is `/help`. Matching is case sensitive unless you say otherwise.
- The pattern contains a space or `é` while `percentEncoded` is left at its default, so it is compared with `%20` or `%C3%A9` and never matches.
- The app ID is a bare bundle identifier with no 10 character prefix.
- The file only has `components`, so iOS 12 devices get nothing. Or it only has `paths`, so nobody can match a query string.

This tool finds all of those from the file alone. Then it takes your real URLs and gives a verdict for each one, with the exact component that decided it.

## Why I built it

I shipped an AASA change that put a catch all component above three exclusions. Review passed because each line looked right on its own. Order was the bug. Password reset links started opening the app on a screen that did not handle them. We found out from support tickets two days later because that is how long the CDN took to roll the file out and back.

What I wanted was a test file that sits next to the AASA file in the repo and says "this URL must open the app, this one must stay on the web". Then a CI step that fails when a change breaks one of those lines. I also wanted the tool to tell me about unreachable rules without my having to think of the URL that exposes them. That second part needs real pattern analysis, not a list of sample links, which is why the core of this file is an automaton and not a regex translation.

## When to use it

- In CI on every change to `apple-app-site-association`, with an expectations file of links that must open the app and links that must not.
- Before a release, to check the file that will be served against the deep links in your emails, push campaigns and QR codes.
- When a link refuses to open the app and you want to know which part failed: path, query item, fragment, letter case or percent encoding.
- When you move from legacy `paths` to `components` and need to see what iOS 12 and iOS 13 or later each do with the same file.
- When several apps share one domain and you need to know whether two of them claim the same URL.

It does not fetch anything from the network. It reads a local file, so it works on a build agent with no access to the site.

## How it works

**Patterns become automata.** `ULMTokenize` turns a pattern string into tokens: literals, `?` for one character, `*` for any run of characters, the single character classes `$(alpha)`, `$(upper)`, `$(lower)`, `$(alnum)`, `$(digit)` and `$(xdigit)`, the code lists `$(lang)` and `$(region)` from `kULMLanguageCodes` and `kULMRegionCodes`, plus your own `substitutionVariables` as alternations. `ULMBuildSequence` compiles the tokens back to front into a Thompson style state table of `ULMState` records. `ULMPattern` runs that table with `ULMStep`, which tracks the set of live states, so matching is linear in the input and there is no backtracking to blow up on a pattern like `*a*a*a*b`. Case folding goes through `ULMFold` and works on code points, so a non ASCII letter or an emoji counts as one character for `?`.

**Components follow the documented rules.** `componentFromObject:where:caseSensitive:percentEncoded:` reads one entry of `components`, resolving `caseSensitive` and `percentEncoded` from the component, then the details entry `defaults`, then `applinks.defaults`. `componentFromLegacyPath:where:` reads one string from `paths`, including the `NOT ` prefix. `ULMMatchComponent` checks the three parts separately. The path is compared raw or after `ULMPercentDecode`, depending on `percentEncoded`. A query written as an object is checked item by item through `queryValueForName:decoded:found:`, where a missing item counts as an empty value, so `"?*"` requires the item and `"*"` does not. A missing fragment is an empty string.

**The first match wins.** `ULMDecide` walks an app's components in file order and stops at the first one that matches. If it is an exclusion the URL stays on the web. `ULMEvaluate` does this for every app in the file, checks the scheme is https, applies any `--domain` filter with `ULMDomainMatches` and notes when more than one app claims the same URL.

**Unreachable rules are proved, not guessed.** `analyseShadowing` compares each component with every earlier one using `ULMCovers`. A later component is dead when an earlier one matches every URL it matches. That needs language inclusion between two patterns, which `ULMIncludes` decides exactly: it explores pairs of state sets from both automata over a symbolic alphabet made of every literal in either pattern, the ASCII letters and digits and one stand in for every other character. If the smaller pattern can accept while the larger cannot, inclusion fails. The search is capped by `kULMInclusionBudget` and returns unknown past it, which the linter treats as "not covered", so it never reports a false dead rule. `ULMPartCovers` first tries one witness string built by `ULMAppendWitness`, which rejects most pairs in microseconds. A file with 300 components that each use `$(lang)` and `$(region)` is analysed in about a second.

**Near misses are explained.** When nothing matches, `ULMCollectHints` looks for the closest component: one whose path matches but whose query or fragment does not, one that would match with or without a trailing slash through `ULMToggleSlash`, one that differs only by letter case through `ULMRelaxed` or one that would match with the opposite `percentEncoded` setting.

**Findings carry stable codes.** Errors fail the run. Warnings fail it only with `--strict`.

| Code | Severity | Meaning |
|---|---|---|
| ULM001 | error | Not JSON or a CMS signed file from the pre iOS 9 format |
| ULM002, ULM003 | error | `applinks` or `details` missing, empty or the wrong type |
| ULM004, ULM005 | error | Entry names no app or an app ID is malformed |
| ULM006 | error | Entry has no usable `components` or `paths` |
| ULM007 | error | Misspelled key leaves a component that matches every URL |
| ULM008 | error | A value has the wrong JSON type |
| ULM009 | error | Undefined, unterminated or nested substitution variable |
| ULM010 | error | Pattern can never match: no leading slash, a `#` in a path or raw characters under `percentEncoded` |
| ULM011 | error | File is larger than `kULMMaxFileBytes`, 128 KB |
| ULM012 | error | `exclude`, `caseSensitive` or `percentEncoded` is not a boolean |
| ULM013 | error | Exclusion never fires because an earlier component claims its URLs |
| ULM014 | error | App has no usable component that opens anything |
| ULM020 | warning | Unknown key that is ignored |
| ULM021 | warning | Component is redundant or unreachable |
| ULM022 | warning | Same app ID in more than one details entry |
| ULM024 | warning | Byte order mark, non empty `apps` or the 2015 object form of `details` |
| ULM025 | warning | Pattern embeds a query string, a host or percent escapes that will not be compared as written |
| ULM026 | warning | Legacy exclusion written as `not ` or `!` |
| ULM027 | warning | Component with no matcher keys, which matches everything |
| ULM028 | warning | Attempt to redefine a built in variable |
| ULM030 | warning | `appID` is not repeated in `appIDs` |
| ULM023, ULM029 | note | Legacy and modern formats mixed or analysis skipped above `kULMMaxShadowComponents` |

## Usage

Build on macOS:

```sh
clang -fobjc-arc -O2 -framework Foundation UniversalLinkMatchSimulator.m -o UniversalLinkMatchSimulator
```

Build on Linux with GNUstep, which is what most CI runners will use:

```sh
clang -O2 -fobjc-runtime=gcc -I/usr/lib/gcc/x86_64-linux-gnu/13/include \
  $(gnustep-config --objc-flags) UniversalLinkMatchSimulator.m -o UniversalLinkMatchSimulator \
  $(gnustep-config --base-libs)
```

Check that the build behaves on your Foundation:

```sh
./UniversalLinkMatchSimulator --self-test
```

Lint a file and try a few links:

```sh
./UniversalLinkMatchSimulator public/.well-known/apple-app-site-association \
  "https://example.com/item/9?id=1234" "https://example.com/admin/users"
```

Keep expectations in the repo. Each line is a bare URL, `open <url> [appID]` or `web <url> [appID]`:

```text
# deeplinks.txt
open https://example.com/item/9?id=1234
open https://example.com/en-GB/store/ ABCDE12345.com.example.shop
web  https://example.com/admin/users
web  https://example.com/reset-password?token=abc
```

Run it as a CI gate. Exit code 0 is clean, 1 means lint errors or failed expectations, 2 means bad arguments or an unreadable file:

```sh
./UniversalLinkMatchSimulator --quiet --strict --domain example.com \
  --urls deeplinks.txt public/.well-known/apple-app-site-association
```

A failing line looks like this:

```text
FAIL OPEN  https://example.com/admin/users
          -> ABCDE12345.com.example.shop via applinks.details[0].components[0] {"/":"/*"}
          expected: web (deeplinks.txt:4)
```

See every component that was tried, simulate iOS 12 or get JSON with sorted keys:

```sh
./UniversalLinkMatchSimulator --explain aasa.json "https://example.com/docs/a#sec-1"
./UniversalLinkMatchSimulator --legacy --urls deeplinks.txt aasa.json
cat deeplinks.txt | ./UniversalLinkMatchSimulator --json --urls - aasa.json > report.json
```

Other options: `--app APPID` limits evaluation to one app, `--no-lint` skips file findings, `--domain` is repeatable and accepts the entitlement form such as `applinks:*.example.com`, `--version` prints the version.

## Notes

- This is a model of documented behaviour, not Apple's code. Where Apple's documentation is silent I picked the conservative reading and made the tool say so in its output. The cases are listed below.
- The character classes are treated as ASCII. `$(lang)` accepts the two letter ISO 639-1 codes in `kULMLanguageCodes` plus any three lowercase letters as a stand in for three letter codes. `$(region)` accepts the ISO 3166-1 alpha 2 codes in `kULMRegionCodes`. Under `caseSensitive: false` both ignore case.
- Values of your own substitution variables may use `?` and `*`. They may not reference other variables. Built in names cannot be redefined.
- When a query item appears more than once the first value is used and the URL gets a note, because the system's choice is not documented.
- When one app ID appears in several details entries, its components are evaluated as one list in file order and ULM022 asks you to merge them.
- When several apps match one URL the tool lists all of them. Which installed app the system picks is its own business.
- Reachability analysis is exact for two components with the same `caseSensitive` and `percentEncoded` settings. If the settings differ, the later component is only reported when the earlier one accepts everything in that part. The analysis can miss a dead rule. It does not invent one.
- There is no escape for a literal `*` or `?` in a pattern, because the format does not define one.
- Dot segments such as `/a/../b` are not normalised. Test the URL the way it is actually sent.
- A passing run does not prove the link opens on a device. The file must also be served over https at `/.well-known/apple-app-site-association` with no redirect, the app needs the Associated Domains entitlement for that host and Apple's CDN has to pick up the new file. Links typed into the Safari address bar or followed within the same domain do not open the app either. This tool covers the part you can check before deploying.
- Under GNUstep the code runs without ARC and relies on one top level autorelease pool, which is fine for a process that exits after one file. On macOS build it with `-fobjc-arc` as shown.
- No dependencies beyond Foundation. No network access, no files written.
