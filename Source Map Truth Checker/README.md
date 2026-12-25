# Source Map Truth Checker

A source map can be valid JSON, load without a warning and still send every stack frame to the wrong line. This ReScript CLI proves whether a source map really describes the JavaScript or CSS file it ships with and says where it went wrong and by how much. It can also repair the map when the damage is a simple shift.

**Language:** ReScript | **Lines:** 2986 | **Added:** 2026-12-24

## What this solves

You open an error in Sentry, Datadog or DevTools. The frame says `src/cart.ts:88`. Line 88 is a closing brace. You lose an hour before you notice that the source map is wrong, not the code.

This happens because the map and the bundle are two separate files and many build steps only touch one of them:

- A release script puts a licence banner on top of the bundle after the map was made. Every line number is now off.
- A tool injects a snippet at the start of a minified file, for example a debug ID or a polyfill. Every column on that line is now off.
- A CI job replaces a placeholder such as `__API_URL__` with a longer string. Everything after it on the line is off, everything before it is fine.
- A cache serves last week's `app.js.map` next to today's `app.js`.
- Two builds write to the same map file.

None of these break the JSON. Validators that check the format pass all of them. Error trackers accept the upload. You only find out during an incident, when a stack trace points at nonsense.

There is also the opposite problem. The map is correct and it is public, with the full text of your private source inside `sourcesContent`. The same check covers that with `--public`.

## Why I built it

Most source map checkers ask whether the map is well formed. That is the easy half. I wanted an answer to the harder question: does this map tell the truth about this file.

The useful observation is that a lot of words survive a build. Property names, string contents, exports, CSS properties and globals come out of a minifier unchanged. So a map makes thousands of claims that can be tested. If it says that `retryAfter` in the source became position 1:48211 in the bundle, then `retryAfter` should be sitting at 1:48211. If it is sitting 51 columns to the right and the same is true for the next two thousand words, then I know what happened and I know the exact correction.

To see how common this is I ran it over the published files of about 420 npm packages. Of the 11,710 files it could judge, 11,681 had a faithful map. 19 were shifted and 10 did not match their file at all. RxJS 7.8 ships `rxjs.umd.js` with a map that is off by 412 lines, the length of the licence text added on top. The minified CSS files in Bootstrap 5.3 are off by 3 columns, the width of the ` */` that closes the banner. These are careful projects. It is just very easy to get wrong and nothing tells you.

## When to use it

- As a CI step after the last thing that touches your bundle and before you upload source maps to an error tracker.
- When a production stack trace points at a line that makes no sense.
- Before `npm publish`, if your package ships `.map` files.
- Before a deploy, with `--public`, to stop private source code leaking through source maps.
- When you changed bundler, minifier or release script and want proof that debugging still works.

It is not a bundler plugin and it does not upload anything. It reads files, prints a verdict and sets an exit code.

## How it works

**Finding the map.** `BundleFiles.discover` walks folders for `.js`, `.mjs`, `.cjs` and `.css` files. `findMagicComment` reads the last real `sourceMappingURL` comment and ignores code that merely builds such a comment, which every bundler contains. `locateMap` handles data URLs, relative paths, CDN URLs with a local copy beside the bundle and unlinked maps that only share the file name. Nothing is ever downloaded.

**Decoding.** `SourceMapCodec` implements the ECMA-426 format on its own: VLQ values with 32 bit limits, unsorted columns, index maps with sections, the XSSI prefix and out of range indexes. `encodeMappings` writes the format back for repairs.

**Collecting anchors.** `MapAlignment.collectAnchors` takes every mapping, reads the word at the original position and keeps it if the word also exists somewhere in the output. A renamed variable is not in the output, so it is skipped and cannot count against the map.

**Judging windows.** `judgeWindow` looks at 48 anchors at a time (`windowSize`). If at least half of the words are where the map says, the window is `Aligned`. That is the normal case and it is fast.

**Voting for a shift.** If they are not, `electOffset` runs a Hough transform. Each anchor votes for every offset that would put its word on top of a real occurrence. Rare words get heavier votes. Wrong guesses scatter, a true shift collects votes from everybody. It does not try shifts one by one, so a banner of 5 lines costs the same as a banner of 5,000.

**Rejecting look alikes.** This is where most of the work went. `columnsReallyMoved` uses the fact that inserted text can only move columns on one line. A constant offset seen once per line on many lines is just how TypeScript rewrites `export * from`. The same function rejects a prefix such as `PIXI.` that a bundler puts before every use of an import. Inserting text also never changes its order, so a shift that would jump over its neighbour is dropped as a coincidence.

**Finding the edge.** `refineEdge` slides the border between two regions to the anchor where the old offset stops working and the new one starts. That is how the report can say that text changed between 9:114947 and 9:114993.

**The verdict.** `MapInspection.judge` gives one of five answers:

| Verdict | Meaning |
|---|---|
| `faithful` | the map describes this file |
| `shifted` | text was inserted or removed after the build, `repair` can usually fix it |
| `mismatched` | the map does not belong to this file and these sources |
| `unproven` | there is a map but too few comparable words to judge |
| `unmapped` | no usable map |

**Findings.** Each one has a stable code:

| Code | Severity | Meaning |
|---|---|---|
| A001 | error | a region is shifted, with the offset and the place where it starts |
| A002 | error or warning | a region or the whole file matches nothing |
| A003 | note | too little evidence |
| M001 to M004 | error | unreadable map, wrong version or fields, corrupt mappings, index out of range |
| M005, M006 | warning | mappings that point outside the output or outside the source |
| M007 | warning | a source is neither embedded nor on disk, so that part is unchecked |
| M008 | error or note | the linked map is missing or it is remote and was not checked |
| M009 | warning | code follows the `sourceMappingURL` comment |
| M010 | error | the debug ID of the file and of the map differ |
| M011 | error or note | several files share one map, a note when all of them are faithful |
| M012 | note or error | no map at all, an error with `--require-maps` |
| M013 | warning | a source had its own map that the bundler ignored |
| M014 | warning | a long minified stretch shares one mapping |
| P001 | note or error | full first party source text in the map, an error with `--public` |
| P002 | warning | absolute paths from the build machine |

**Repair.** `MapInspection.repair` moves each mapping by the offset of its region, then runs the whole analysis again on the result. If the new map is not clean it is refused. It never repairs a mismatched map or one with a different debug ID.

**Trace.** `StackTrace.rewriteLine` rewrites Chrome, Node, Firefox and Safari frames. It checks the map first. A frame in a shifted region is corrected and marked. A frame from a map that cannot be trusted says `DO NOT TRUST` instead of giving you a confident wrong line.

## Usage

Build once. You need Node 20 or newer.

```sh
npm install rescript@12
npx rescript build
```

Check a build folder. Exit code 1 means there are errors.

```sh
node SourceMapTruthChecker.res.mjs check dist
```

```
shifted    dist/app.js (17642/27441 words)
  error A001 mapped positions 1:15 to 1:240043 are really 51 columns right (17642 of 27441 words agree after the shift): starts at the top of the file, which now begins with "!function(){try{globalThis._id=\"abc\"}catch(e){}}();(()=>{var..."
```

A strict gate for files that will be public:

```sh
node SourceMapTruthChecker.res.mjs check dist --public --require-maps --strict
```

`--strict` makes warnings fail too. `--json` prints every region and finding for a pipeline. `--sources DIR` sets the folder that sources may be read from when the map does not embed them. The default is the current folder.

Repair a map after a banner was added:

```sh
node SourceMapTruthChecker.res.mjs repair dist/app.js --out dist/app.js.map
```

Read a stack trace through checked maps, from a file or from standard input:

```sh
node SourceMapTruthChecker.res.mjs trace dist --stack crash.txt
pbpaste | node SourceMapTruthChecker.res.mjs trace dist
```

```
    at Object.foo (src/panel.tsx:77:18)  [corrected: the map is off here, code is 51 columns right]
```

Exit codes are 0 for clean, 1 for findings or a trace where nothing resolved and 2 for a usage or read error. An empty folder is an error on purpose, because in CI it means the build did not run.

Run the tests:

```sh
node SourceMapTruthCheckerTest.res.mjs
npm install esbuild@0.25 terser@5 rollup@4 typescript@5 lodash-es@4 @jridgewell/trace-mapping@0.3
node RealToolchainCheck.mjs
```

## Notes

**How well it is tested.** `SourceMapTruthCheckerTest.res` has 55 offline checks. `RealToolchainCheck.mjs` builds lodash with esbuild, rollup and terser plus a file with tsc. It compares decoding and lookups with `@jridgewell/trace-mapping`, then makes random edits to each bundle and measures how many mappings end up at the known true position. Across three seeds that was 99.4% or better for every tool, against 9% to 71% before the correction. Every map taken from another tool was called mismatched and every untouched build was called faithful.

**Speed.** A bundle of about 770 KB with 68,000 mappings takes around a tenth of a second to analyse.

**Small shifts can hide.** A window needs enough anchors to prove something. If a placeholder is replaced on one short line of readable output, only that line is off and the file is still reported as faithful. On minified output, where one line holds thousands of mappings, the shift is found.

**Readable output gets some slack.** On lines up to 300 characters (`maxReadableLine`) a word anywhere on the mapped line can count as agreement when exact columns fail. Transpilers rewrite statements, so asking for more would flag healthy TypeScript output.

**The words count is not a grade.** 64% on a minified file is normal, because short names collide with renamed ones. Read the verdict, not the ratio.

**Repair is a plaster.** It restores positions against the sources in the map. The proper fix is to add banners and injections through the bundler, for example the `banner` option in esbuild or rollup, so the map is made with them. Repair drops `scopes` and `rangeMappings` because they would still describe the old layout. If the map was inline the file still carries the old one, so change the comment to point at the new file.

**Reading sources is limited.** A map chooses which paths it names, so files outside the `--sources` folder are never opened, symlinks included.

**Not covered.** WebAssembly source maps, HTTP `SourceMap` headers and maps that only exist on a remote server.
