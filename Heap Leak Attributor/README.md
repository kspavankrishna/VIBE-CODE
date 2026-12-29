# Heap Leak Attributor

Finds the exact Map, array, listener list or promise behind a Node.js memory leak. Give it a few V8 heap snapshots from one process and it names the holder, the path that keeps it alive, a file and line near it and the growth per request.

**Language:** JavaScript | **Lines:** 1965 | **Added:** 2026-12-28

## What this solves

A Node.js service climbs from 300 MB to 2 GB over two days and then gets OOM killed. You take a heap snapshot, open it in Chrome DevTools and see 400,000 strings, 90,000 plain objects and a lot of things called `system / Context`. You now know what is in memory. You still do not know who is keeping it there. That is the only thing you can fix.

Heap snapshot analysis gets stuck in a few usual places:

- **The biggest object is not the leak.** A warm cache can be the largest thing in the heap and be perfectly healthy.
- **The leaked class is not the bug.** Knowing that `Session` objects pile up does not tell you which container forgot to let go.
- **Two owners hide each other.** If an object sits in both a Map and an array, neither one retains it alone. Both look small and removing it from one frees nothing.
- **Big snapshots will not load.** Node cannot create a string longer than about 512 MB, so any script that calls `JSON.parse` on a large `.heapsnapshot` file throws.
- **Pods get mixed up.** Object ids only mean something inside one process. A diff between two replicas looks believable and is entirely wrong.

This tool compares snapshots over time, finds objects that were born after the first one and are still alive in the last one, then walks up from them to the first object that was already there. That old object is the holder. That is where the code change goes.

## Why I built it

The usual advice is the three snapshot technique: take three snapshots, filter by objects allocated between the first and second, then click through retainers by hand. It works. It is also slow, it needs a person who knows V8 internals and it cannot run in CI.

I wanted the output to be one sentence I can act on: this Map, in this variable, visible to this function in this file, grew by this many bytes per request. I also wanted it to stay quiet about healthy memory. A leak detector that flags every LRU cache gets switched off in a week.

## When to use it

- A Node.js service, worker, bot or AI agent backend grows until it is restarted or OOM killed.
- You need to find a memory leak in production from snapshot files alone, with no agent installed in the process.
- The snapshot is too large for your own scripts or painful to open in DevTools.
- You want a memory leak test in CI that fails with the name of the holder.
- You suspect one of the quiet leaks: `Promise.race` against a promise that never settles, `addEventListener` on a shared `AbortSignal`, or an object used as a dictionary with no limit.

It is not for memory outside the V8 heap. If RSS grows while the heap stays flat, the cause is native code, allocator fragmentation or thread stacks and no heap snapshot will show it.

## How it works

**Streaming parser.** `SnapshotParser` reads the file one megabyte at a time and writes numbers straight into typed arrays. It never builds the document as a string, so the 512 MB limit does not apply. Each string is kept up to `MAX_STRING_BYTES`. `loadSnapshot` detects gzip from the first two bytes. The parser is strict: a file cut short because the pod died while writing it is an error that says which section it stopped in, not a report built on half a heap.

**Retention rules.** `markStrongEdges` decides which references can keep something alive. Weak edges never can. A WeakMap value is charged to its key and not to the table. `markProgramOwned` drops references from debugger handles and GC root categories into objects your program already reaches. These are the rules Chrome DevTools uses, so retained sizes mean the same thing in both.

**Dominators.** `computeDominators` builds the dominator tree with the Semi-NCA algorithm and adds up retained sizes. Every walk is iterative, so a linked list with a million items does not overflow the stack.

**Attribution.** `attribute` looks up every live object in the earlier snapshots to find when it was born. V8 keeps the same id for an object for as long as the process runs, which makes this exact. Each new object is charged to its nearest dominator that existed at the baseline. Two details matter here:

- Engine internals such as hash tables and element arrays are skipped. A Map replaces its table when it grows and you want to see the Map.
- A run of `CHAIN_LENGTH` or more objects of the same class is treated as a linked list and charged to whatever owns the list. Without this, listeners on an `AbortSignal` are blamed on an old listener in the middle of the chain.

**Verdicts.** `measureTrends` collects the size of each holder in every snapshot, minus nested holders that are reported on their own. When the only common dominator is a root, it uses the live count of that class. `classifySeries` then reads the shape:

| Verdict | Meaning |
|---|---|
| `LEAK` | Grew in every interval at a steady pace |
| `SUSPECT` | Grew unevenly, or there was only one interval to look at |
| `PLATEAU` | Grew and then stopped, like warm up or a cache reaching its limit |
| `CHURN` | New objects replaced old ones and the total did not grow |

**Shared owners.** `holdersOf` walks backwards from surviving objects until it meets objects from the baseline and lists all of them. If two containers hold the same items, you see both along with a warning that clearing only one frees nothing.

**Paths.** `PathFinder` looks for the most readable path from the root, not the shortest. Variables and properties are cheap, engine internals are expensive. `scopeText` finds a function that can see the variable, which gives you a file and line.

**Safety check.** `assertSameProcess` compares constructors for ids that appear in both snapshots. In one process they agree. Across two processes they almost never do. It also catches files passed in the wrong order and reads the process id out of default V8 file names.

## Usage

It is written for Node 18 or newer and tested on Node 22. There is nothing to install.

First take the snapshots. Start the service with a signal handler, let it warm up, then send the signal a few times with real traffic in between:

```bash
node --heapsnapshot-signal=SIGUSR2 server.js
kill -USR2 <pid>
```

Then run the tool with the oldest file first:

```bash
node HeapLeakAttributor.js --ops 1000 0.heapsnapshot 1.heapsnapshot 2.heapsnapshot 3.heapsnapshot
```

This is real output from a small server that never deletes sessions, with folder names shortened:

```text
Heap over 4 snapshots: 4.5 MB -> 5.0 MB -> 5.5 MB -> 5.9 MB
Born after the baseline and still alive: 1.4 MB

1. LEAK  1.4 MB in 6000 objects
   Holder     Map in variable sessions @59021
   Visible to handleLogin() at /app/server.js:3:21
   Path       global
                .app: Object {handleLogin}
                  .handleLogin: handleLogin() at /app/server.js:3:21
                    variable sessions: Map
   Contents   Session x3000 1.2 MB, (array) backing store 112.0 KB, (string) x3000 70.3 KB
   Size       473.6 KB -> 946.9 KB -> 1.4 MB -> 1.8 MB
   Survivors  2000, 2000, 2000 per interval
   Per op     494 B
   Advice     entries are added and never deleted. Delete them when done, or bound the Map by size or age

Verdict: leak
```

I left the two `Example` lines out above. They show the route to one surviving object of each main class. The number after `@` is the V8 object id, so you can look up the same object in DevTools.

| Option | What it does |
|---|---|
| `--min-bytes SIZE` | Hide holders that gained less than this. Default is 64KB |
| `--top N` | How many holders to print. Leaks and suspects always print |
| `--ops N` | Operations run between snapshots, prints bytes per operation |
| `--ignore REGEX` | Drop findings whose holder or path matches |
| `--fail-on LEVEL` | `leak`, `suspect` or `never`. Default is `leak` |
| `--show-names` | Print property names that look like data |
| `--force` | Skip the check that all files come from one process |
| `--json` | Print the full report as JSON |

Exit code 0 means passed, 1 means growth at or above `--fail-on` and 2 means bad input.

To use it as a Node.js memory leak test in your own suite:

```js
const assert = require('node:assert');
const { test } = require('node:test');
const { checkForLeaks, formatReport } = require('./HeapLeakAttributor.js');

test('handling a request does not leak', async () => {
  const report = await checkForLeaks(async (i) => handleRequest(`/item/${i}`), {
    iterations: 500,
    rounds: 3,
  });
  assert.notStrictEqual(report.verdict, 'leak', formatReport(report));
});
```

`checkForLeaks` runs a warm up, takes a snapshot between rounds, analyzes them and deletes the files. `warmup` defaults to the same number as `iterations`. Set it higher than your cache limits or a cache that is still filling will look like growth. `analyzeSnapshots(files, options)` returns the same report for files you already have.

Run the tests with:

```bash
node --test HeapLeakAttributorTest.js
```

## Notes

**Snapshots contain secrets.** Every string in the heap is in the file, including tokens and customer data. Treat them like a database dump. The report never prints string contents. It redacts property names that look like emails, tokens or ids and prints `[key]` for objects with more than `DICTIONARY_KEY_COUNT` keys. The redaction is a guess based on shape, so a short user name used as a key in a small object can still show. Read a report before you post it in public.

**Taking a snapshot stops the process.** V8 pauses the event loop while it writes and needs a lot of extra memory. On a pod near its limit this can trigger the OOM kill. Take the replica out of the load balancer first and raise its memory limit if you can.

**Use at least three snapshots.** With two there is only one interval, so the verdict never goes above `SUSPECT`. Four is better. Put a similar amount of traffic in each gap, because the verdict compares the gaps with each other.

**Speed and memory.** Two snapshots of 745 MB and 844 MB, with 10.5 and 12 million objects, took 20 seconds and 2.6 GB of memory on a 4 core cloud machine. `JSON.parse` could not open the larger one at all. Only the last graph is kept in full. Earlier ones are reduced to ids, sizes and class counts.

**How I checked it.** The tests compare retained sizes with a brute force answer on 400 random graphs, cut a snapshot at every single byte and run a real process with planted leaks next to a healthy LRU cache and a warm cache. I also compared the dominator tree with the one from the Chrome DevTools source. On a snapshot with 168,800 objects, 6 differed. DevTools hangs objects that only have weak references off the root, which moves a few things they point to. This tool leaves such objects out because the garbage collector is free to drop them.

**Known limits.** When objects are shared so widely that only a GC root dominates them, the verdict falls back to the live count of the class. For very common classes such as plain `Object` or strings, growth somewhere else can then blur the picture. An array of small integers has no objects to count, so only its size is used and the way V8 resizes arrays can make that uneven. If your cache is larger than the traffic between snapshots, it will look like a leak until it fills up.

**Several findings can share one cause.** A listener that captures the request shows up once for the listener and again for the headers it keeps alive. Fix the first one, take new snapshots and run it again.
