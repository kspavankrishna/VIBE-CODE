# Package Exports Break Gate

A PureScript CLI that compares two versions of an npm package and tells you whether the version number is honest. It replays how Node, TypeScript and bundlers resolve every import path, so you find out before your users do that a minor release removed one.

**Language:** PureScript | **Lines:** 2402 | **Added:** 2026-12-23

## What this solves

The `exports` field in package.json is the public API of an npm package. Almost nobody tests it. Unit tests import from `./src`, the build passes, the package goes out and then the issues arrive:

- **`ERR_PACKAGE_PATH_NOT_EXPORTED` after a minor release.** Somebody added an `exports` field to tidy things up. Before that, every file in the package could be imported. After it, only the listed paths can. `require("pkg/package.json")` and `import "pkg/lib/util.js"` both stop working.
- **`ERR_REQUIRE_ESM` in Jest and older Node.** The CommonJS build was dropped and `require()` now lands on an ES module.
- **Types vanish for half of your users.** The runtime import works, TypeScript cannot find a declaration file for it.
- **A browser bundle suddenly contains the Node build.** The `browser` condition was removed or a branch above it started to match first.
- **`instanceof` returns false for an object that is clearly the right class.** `import` and `require` used to load the same file and now load two copies.
- **A brand new entry point that points at nothing.** The map says `./dist/server.js` and the file never made it into the tarball.

All of these are visible in the published tarball. This tool reads the old one and the new one, works out what each kind of consumer gets for each import path and reports every difference with the semver bump it needs.

## Why I built it

There are good linters for a single package.json. They look at one version and tell you if the map is tidy. That is a different question from the one I have on release day, which is: what worked yesterday that will not work tomorrow?

You cannot answer that by diffing two `exports` objects by eye. The resolution rules are full of traps. Condition order matters, `null` blocks a path, the most specific pattern wins and arrays do not fall back when a file is missing. TypeScript then breaks several of those rules on purpose or by accident. A naive diff says "the map changed" and leaves you to work out the rest. A naive resolver gets the easy cases right and the odd ones wrong, which is worse because you trust it.

So I wrote the resolver first and tested it against the real ones. `ResolverParityCheck.mjs` generates random packages with strange export maps, then asks Node, TypeScript and esbuild the same questions and compares every answer. That fuzzer found behaviour I would never have guessed from the documentation, and the model was corrected until the differences reached zero.

## When to use it

- In CI on a library, comparing the last published tarball with the one you are about to publish.
- Before you add an `exports` field to a package that never had one. That is the change that breaks the most people.
- When you go ESM only or start shipping a dual package.
- When you review a dependency upgrade and want to know which of your deep imports will fail.
- When someone reports that an import fails in one tool only. The `explain` command prints what all fourteen consumers see for that path.

## How it works

**Loading.** `loadPackage` in `PackageTree.purs` accepts an `npm pack` tarball or an unpacked directory. The tar reader handles ustar prefixes, pax `path` records and GNU long names. It rejects truncated archives instead of silently comparing half a package. Unpacked size is limited by `maxUnpackedBytes`, 1 GiB, so a hostile archive cannot eat the machine. Nothing in the package is ever executed.

**Resolving.** `ExportsResolver.purs` holds the resolver. `resolve` takes a package, a `Profile` and a specifier. It returns the file with its module format or a precise `Failure`. `lookupSubpath` picks the matching key and `comparePatternKeys` orders the patterns. `resolveTarget` walks conditions, arrays and nulls. `legacyResolve` covers packages with no `exports` field through `main`, `module`, `types`, `typesVersions` and nested package.json files. `typesFromExports` models TypeScript separately, because TypeScript skips a branch that has no declaration file where Node would stop.

**Consumers.** `builtInProfiles` in `ConsumerProfiles.purs` lists fourteen real setups: current Node through import and require, legacy Node and Jest, browser and server bundlers, React Server Components, Cloudflare workerd, Deno, Bun, React Native and three TypeScript module resolution modes. Each profile is a mode plus a condition list, so adding your own takes one flag.

**Enumerating.** `entrySpecifiers` in `EntrySurface.purs` works out every path a user could write. Patterns such as `./features/*` are expanded against the files that are really there, and `fillStar` solves targets with more than one star. For a package without `exports` it lists each file by its full path, without its extension and by directory.

**Comparing.** `compareSurfaces` in `SurfaceDiff.purs` resolves every specifier in both versions for every consumer. Each difference becomes a finding:

| Finding | Severity | Meaning |
|---|---|---|
| `broken-target` | defect | a listed entry point has no loadable file behind it |
| `subpath-removed` | break | a path that resolved no longer does |
| `require-broken` | break | `require()` now lands on an ES module where that is not supported |
| `types-removed` | break | the code still loads but the declarations are gone |
| `interop-flip` | risk | the same path moved between CommonJS and ESM |
| `platform-build-lost` | risk | a consumer lost its `browser`, `workerd` or similar build |
| `instance-split` | risk | import and require used to share a file and now do not |
| `types-disagree` | risk | declarations say CommonJS while the code is ESM (or the reverse) |
| `subpath-added` | addition | something new can be imported |
| `dead-condition` | note | a branch in the new map that can never match |

**Dead branches.** `deadBranches` in `BranchReachability.purs` proves its claim. It walks the map with every open combination of conditions and knows that `import` and `require` never hold together and that `module-sync` and `types` always come with one of them. If no combination reaches a branch, it is dead. If there are more than `maxAssignments` open cases, it says it could not check, it does not guess.

**Judging.** `requiredBump` turns findings into a bump and `judge` in `VersionPolicy.purs` compares it with the real version numbers. Below 1.0.0 it follows caret ranges, so `0.3.1` to `0.4.0` may break things and `0.3.2` may not.

## Usage

You need Node (I run it on version 22), PureScript 0.15 and these libraries: prelude, effect, exceptions, console, arrays, strings, integers, maybe, either, tuples, foldable-traversable, ordered-collections, foreign-object and argonaut-core. With spago, list them as dependencies and put the `.purs` and `.js` files in `src`. With plain `purs`:

```bash
purs compile 'path/to/package/sources/*/src/**/*.purs' '*.purs' -o output
```

Compare the published version with your working copy:

```bash
npm pack my-library@latest
npm pack
node RunPackageExportsBreakGate.mjs compare my-library-1.4.0.tgz my-library-1.5.0.tgz
```

Here is a real pair of packages. I compared chalk 4.1.2 with chalk 5.3.0 and used `--declared 4.2.0` to pretend it had shipped as a minor. This is the output, shortened:

```text
chalk 4.1.2 -> chalk 4.2.0
10 specifiers checked for 14 consumers

Breaking (6)
  subpath-removed  ./package.json
      was  ./package.json (JSON)
      now  not exported
      for  every consumer
  subpath-removed  ./source/util  ./source/util.js
      was  ./source/util.js (JS, no type field)
      now  not exported
      for  every consumer except ts-node-import, ts-node-require, ts-bundler
  require-broken  .
      was  ./source/index.js (JS, no type field)
      now  require() lands on the ES module ./source/index.js
      for  legacy-require

fail: this is a major change, 4.2.0 must be at least 5.0.0
```

With the real version number it prints `ok: 5.3.0 is a large enough bump for a major change` and exits 0.

Ask why one path resolves the way it does:

```bash
node RunPackageExportsBreakGate.mjs explain preact-10.19.0.tgz . hooks
```

Options:

- `--private PATTERN` ignores paths you never supported, for example `--private './_lib/*'`. One star is allowed and you can repeat the flag.
- `--strict` treats every risk as a breaking change.
- `--declared VERSION` judges against that version instead of the one in the new package.json.
- `--only NAME` limits the run to one consumer. Repeat it for more.
- `--consumer NAME:MODE:a,b,c` adds your own, for example `--consumer app:cjs:electron,node,require`. MODE is `esm`, `cjs`, `bundler`, `types-esm`, `types-cjs` or `types-bundler`.
- `--json` prints the full report for scripts. `--all` stops the text report from shortening long lists.

Exit code 0 means the version covers the change. 1 means it does not. It is also 1 when the new package itself is broken. 2 means a usage or input error. If both versions are equal, which is normal in a pull request, only breaking changes and defects fail the run. The report still prints the smallest version you can release next.

Run the checks:

```bash
node -e 'import("./output/TestPackageExportsBreakGate/index.js").then((t) => t.main())'
node ResolverParityCheck.mjs --packages 200 --seed 11 --libs path/to/folder/with/node_modules
```

The parity check always compares with the Node binary that runs it. It adds TypeScript and esbuild when the `--libs` folder has them installed. Use a Node version that sets the `module-sync` condition, which means 22.10 or newer.

## Notes

- **How well it was tested.** On Node 22.24, TypeScript 5.9.3 and esbuild 0.28.2, four seeds of 200 random packages gave 223,576 lookups with zero differences. I also resolved every specifier of 25 real npm tarballs, including rxjs, date-fns, axios, vue and zod, against Node itself: 27,506 lookups, zero differences.
- **What was not checked against the real thing.** The workerd, React Server Components and browser profiles were checked against esbuild using their condition lists. The Deno, Bun and React Native profiles use the same code with my best understanding of the conditions they set. If your setup differs, override it with `--consumer`.
- **Bundlers do not all agree.** The bundler profiles follow esbuild. Webpack is more forgiving in places, for example it tries the next array entry when a file is missing. A finding here can still work in webpack.
- **It checks paths, not names.** If a file still resolves but a function was removed from it, this will not notice. Use an API report tool for that. This covers the layer underneath.
- **It does not read your JavaScript.** A `.js` file in a package without a `type` field is reported as `JS, no type field`, because newer Node versions decide by looking at the syntax. No format change is claimed for those files.
- **The `browser` field as an object map** is not applied. You get an `unmodelled` note when a package uses one.
- **Prefer tarballs to directories.** A directory includes files that `npm pack` would leave out, so tests and sources look importable. Directory mode does skip `node_modules` and `.git`.
- **`typesVersions` is evaluated for TypeScript 5.9.** The constant is `assumedTypeScript` in `ExportsResolver.purs`.
- **Speed.** date-fns 2.30.0 against 3.6.0 is 7,637 specifiers for 14 consumers and took about four seconds on my test machine. A small package such as nanoid takes a fraction of a second.
