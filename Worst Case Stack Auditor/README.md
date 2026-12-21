# Worst Case Stack Auditor

A static worst case stack usage analyzer in Ada for firmware and embedded C or C++ built with GCC. It reads the call graph files the compiler already writes, proves an upper bound for every task stack and the interrupt stack. It fails the build when a budget is exceeded or when the bound rests on something nobody measured.

**Language:** Ada | **Lines:** 2431 | **Added:** 2026-12-21

## What this solves

Stack overflow is the bug that embedded teams find last. A FreeRTOS task gets 512 words because the last project used 512 words. A new feature adds a `snprintf` into a log path, a parser gains a 256 byte local buffer and an interrupt handler starts calling a driver function. One day in the field the stack runs into the heap or into the next task's control block. Nothing crashes at the point of the overflow. Something unrelated crashes ten minutes later.

The usual defences are all after the fact. Stack canaries and high water marks tell you how deep the stack went on the paths your tests happened to run. An MPU guard region turns silent corruption into a fault, which is better, but still a fault in the field. None of them answer the question you want answered at build time: what is the deepest this stack can ever get?

GCC can nearly answer it. `-fstack-usage` writes the frame size of every function and `-fcallgraph-info=su,da` writes the call graph with those sizes attached, one `.ci` file per translation unit. What GCC does not do is join the files, walk the graph, deal with recursion, function pointers, `alloca`, library functions with no figures, interrupt nesting and RTOS context frames, then compare the result with your budgets. That gap is usually filled by a short script that sums the longest path, prints a number and silently ignores everything it could not resolve. A number that ignores function pointers is not a bound. It is a guess with a decimal point.

Worst Case Stack Auditor does the full job and is strict about the difference between proven and guessed. Every place where the bound depends on an unknown is reported as a gap with the exact policy line that would close it. Until every gap is closed the figure is labelled a lower bound and the exit code says so.

## Why I built it

I wanted a CI gate for firmware stack budgets that I could trust the way I trust a failing unit test. The commercial tools for this are good and expensive. They are also tied to particular toolchains. The open scripts I tried had the same three problems. They treated a call through a function pointer as no call at all. They either crashed on recursion or counted a recursive function once. They had no idea that interrupts land on top of whatever the task was doing.

The data needed is already on disk after a normal GCC build with one extra flag, so the tool only has to be careful. Ada felt like the right language for a tool whose whole purpose is to be careful about bounds: range checked arithmetic, saturating byte counts and no way to forget an enumeration case. It is also a small joke at my own expense that the analyzer uses an explicit work stack for its graph traversal. A stack analyzer that overflowed its own stack on a deep call graph would deserve it.

## When to use it

- You ship firmware on Cortex-M, RISC-V, AVR, ESP32 or any target with a GCC port and you size task stacks by hand.
- You run FreeRTOS, Zephyr, ThreadX or bare metal and want a pull request to fail when a change pushes a task over its stack.
- You need evidence for a safety or certification review that stack sizes were derived, not estimated.
- You want to know which three functions to shrink when a stack is over budget.
- You have IoT devices with a few kilobytes of RAM where giving every task a generous margin is not an option.

It is not a replacement for runtime guards. Keep the MPU guard region and the canaries. This tool reduces how often they fire.

It does not read assembly or object code. Functions that GCC did not compile from source, such as hand written assembly, vendor binary blobs and the C library, appear as undefined functions and need a figure from you.

## How it works

**Loading.** `Collect_Files` takes each path on the command line. A file is loaded as is, a directory is searched recursively for `*.ci` up to `Max_Directory_Depth` levels so a symbolic link loop ends in an error and not a hang. The list is sorted so the report never depends on directory order. `Load_File` reads the VCG records GCC writes. `Next_Attribute` is a small tokenizer for `key: "value"` pairs with backslash escapes, so C++ names with spaces, commas and brackets survive. `Absorb_Definition` splits a node label into the readable name, the source location and the `N bytes (static)` line. It then classifies the frame as `Static`, `Bounded` or `Dynamic`.

The same symbol often appears in several files: an inline function, a template instance, a header only library. `Absorb_Definition` keeps the largest frame and `Add_Edge` keeps the union of the calls. That merge is always safe because it can only raise the bound. When the copies disagree on frame size the report says how many functions were affected.

**Names.** Every function has a title, which is its link level identity: `main`, a mangled C++ name or `uart.c:flush` for a file scoped function. `Find_Node` resolves a policy name against titles first, then against the readable name GCC prints if exactly one function carries it. An ambiguous name is an error that lists the candidates. Names with spaces are written in double quotes.

**Policy.** `Load_Policy` parses a plain text file, one directive per line, `#` for comments. `Apply_Policy` then rewrites the graph in a fixed order: `bind` and `indirect` add edges, `cut` removes them, `extern`, `dynamic` and `recursion` attach figures. Exact `extern` names beat wildcard patterns and among patterns the first in the file wins, which is what `Apply_Extern_Rules` implements with `Glob`. `Glob` is iterative with a single backtrack point so a pattern full of stars cannot go exponential.

Every directive that no longer matches anything produces a warning. A stale assumption is worse than a missing one because it looks like diligence.

**Depth.** `Compute_Depths` runs Tarjan's strongly connected components algorithm with an explicit work stack and heap allocated arrays, so graph size is limited by memory and not by the analyzer's own stack. Components come out callees first. For a function outside any cycle `Close_Component` sets its depth to `Own` plus the deepest callee. `Own` is the frame plus `call-overhead` for a defined function, the assumed figure for an undefined one and zero for anything unknown.

**Recursion.** A component with a cycle goes to `Solve_Cluster`. Let B be the members that carry a `recursion NAME N` bound, meaning NAME is never active more than N times at once on one stack. If the members outside B still contain a cycle, which a Kahn topological pass detects, nothing limits the recursion and the cluster is a gap. Otherwise any call chain inside the cluster visits B at most N total times, where N is the sum of the bounds. Those visits cut the chain into stretches that are simple paths in the acyclic remainder. With L the heaviest such path and T the heaviest final stretch plus whatever it calls outside the cluster, the chain cannot exceed:

```
sum over B of bound * frame  +  N * L  +  T
```

This means you do not need a bound on every function in a mutual recursion. One bound on a function that every cycle passes through is enough. The result is conservative, never optimistic. For plain self recursion it is exact: N frames plus the deepest callee.

All byte arithmetic goes through `Add` and `Mul`, which saturate at `Depth_Limit`. A huge bound times a huge frame cannot wrap and come out small.

**Gaps.** `Collect_Gaps` walks everything reachable from an entry and records five kinds of gap: an undefined function with no `extern` figure, an indirect call with no `indirect` targets, a dynamic frame with no `dynamic` bound, a recursion cluster with no sufficient `recursion` bound and a function with no stack figure because the file was compiled without `su`. Each gap carries a `fix:` line you can paste into the policy. When an undefined name matches a weak or file scoped definition elsewhere, the fix line offers the matching `bind`.

**Interrupts.** `Evaluate` first sizes every `isr NAME LEVEL` handler as its depth plus `exception-frame`. Handlers on the same preemption level cannot interrupt each other, so only the deepest of each level can be on the stack at one time. The nesting total is the sum of those per level maxima. With `interrupt-stack shared` that total is added to every task, which is the bare metal and single stack model. With `interrupt-stack separate` each task carries one `exception-frame` and the handlers are judged as their own stack against their own budget, which is the Cortex-M main stack and process stack model. `context-save` is added once to every task for the registers an RTOS pushes on a context switch.

**Verdict.** `Judge` adds the margin, rounding up, then assigns one of four verdicts. `FAIL` means the requirement exceeds the budget, even if the figure is only a lower bound. `UNPROVEN` means gaps remain. `PASS` means proven and within budget. `MEASURED` means proven with no budget given.

The report also lists the largest frames on analysed stacks from `Heaviest`, plus every function that nothing calls and no entry covers. That second list is how you find the task you forgot to declare or the callback only reached through a pointer.

## Usage

Build with GNAT. The compiler warns that the file name does not match the unit name because the file uses PascalCase. That warning is harmless.

```
gnatmake -gnat2012 -gnata -gnato -O2 -o worstcasestackauditor WorstCaseStackAuditor.adb
```

Compile your firmware with call graph output. Each object file gets a `.ci` file next to it:

```
arm-none-eabi-gcc -Os -fcallgraph-info=su,da -c src/*.c
```

Run it with no policy to see what you have. Every function that nothing calls is measured as if it were an entry point. Every gap is listed with its fix:

```
./worstcasestackauditor build/
```

Then write a policy. All byte counts accept a `K` or `M` suffix.

```
# stack.policy
entry main 2K
entry sensor_task 1024
entry "void net::Rx::run()" 4K

isr TIM2_IRQHandler 2
isr USART1_IRQHandler 1
interrupt-stack separate 1K
exception-frame 104
context-save 68
margin 15

extern memcpy 16
extern __aeabi_* 32
cut __stack_chk_fail
indirect dispatch_event on_rx on_tx on_timer
recursion walk_tree 8
dynamic parse_frame 256
bind board_init board.c:board_init
```

```
./worstcasestackauditor --policy stack.policy build/
```

```
STACK main                                             PASS
  worst case   1136 bytes  (call chain 1136, interrupts 0, context save 0)
  budget       2048 bytes, need 1250 with margin, headroom 798
  deepest chain
           608  main  [a.c:17:5]
           528  recursion: mutual_b, mutual_a  [at most 3 bounded activations]
```

Directives:

| Directive | Meaning |
|---|---|
| `entry NAME [BUDGET]` | A task, thread or `main`. One stack per entry. |
| `isr NAME LEVEL` | An interrupt handler and its preemption level. |
| `interrupt-stack shared` | Handlers run on the interrupted stack. This is the default. |
| `interrupt-stack separate [BUDGET]` | Handlers run on their own stack. |
| `exception-frame BYTES` | What the hardware pushes on interrupt entry. |
| `context-save BYTES` | What the RTOS pushes on a task at a context switch. |
| `call-overhead BYTES` | Added to every frame, for targets where the figure omits the return address. |
| `margin PERCENT` | Required headroom on top of the bound. |
| `extern PATTERN BYTES` | Total depth assumed for an undefined function. `*` and `?` allowed. |
| `extern-default BYTES` | Depth for every undefined function with no rule. |
| `cut PATTERN` | Drop every call to matching functions, for paths that never return. |
| `indirect CALLER TARGET...` | The functions a pointer call inside CALLER can reach. |
| `recursion NAME N` | NAME is active at most N times at once on one stack. |
| `dynamic NAME BYTES` | Upper bound for the `alloca` or variable length array bytes in NAME. |
| `bind NAME DEFINITION` | Resolve an undefined reference to a weak or file scoped definition. |

Command line options: `--policy FILE`, `--entry NAME[=BYTES]` which can be repeated, `--format text|json`, `--top N` for the length of the frame and never analysed lists, `--allow-incomplete` and `--help`.

Exit codes: `0` every stack is proven and within budget, `1` a budget is exceeded, `2` bad input or usage, `3` a bound has unresolved gaps. `--allow-incomplete` turns `3` into `0` while you are still closing gaps. It never hides a `1`.

In CI:

```
./worstcasestackauditor --policy stack.policy --format json build/ > stack.json
```

The JSON carries the same data: `stacks` with `verdict`, `proven`, `required`, `required_with_margin`, the `chain` and every entry of `gaps`, then `interrupts`, `largest_frames`, `never_analysed` and `warnings`.

## Notes

- The bound is only as good as the inputs. A wrong `extern` figure, a missing `indirect` target or an optimistic `recursion` bound gives a wrong answer with a `PASS` next to it. The policy file is where your assumptions live, so review it like code.
- An `extern` figure is the total depth of that function including everything it calls, not its own frame. For C library functions take the figure from the library's own stack usage build. Failing that, measure it once and add headroom.
- `cut` is for calls that do not return to a growing stack, such as a panic handler that resets the stack pointer. Cutting a call that does return makes the bound wrong.
- With link time optimisation GCC writes the `.ci` files at link time, named after the link partitions. Point the tool at the directory that holds them. Do not mix them with stale per file output from a build without it.
- Inlined functions vanish from the graph and their locals are counted in the caller. That is correct. It also means the graph changes with the optimisation level, so analyse the flags you ship.
- Frames marked `dynamic,bounded` by GCC are treated as static because the compiler has already included the maximum. Frames marked `dynamic` are a gap until you bound them.
- A virtual call in C++ is an indirect call. List every override the call site can reach in the `indirect` line for the calling function.
- All indirect calls made by one function share one `indirect` line. If a function makes two pointer calls with different target sets, list the union.
- The recursion bound is conservative for mutual recursion. If it costs too much, bound more functions in the cluster and the figure tightens.
- The `separate` interrupt model counts one exception frame on the interrupt stack that on a Cortex-M really sits on the task stack. It errs on the high side by one frame.
- Nested interrupts are assumed to enter each preemption level at most once. That holds for the NVIC and for most priority based controllers. If your handlers enable interrupts again by hand, give them distinct levels.
- Signal handlers, coroutine stacks and code that switches stacks by hand are outside the model. Declare each such stack as its own `entry`.
- Build with `-O1` or `-O2` as shown. The test set I used gives identical reports at `-O0`, at `-O2` and with `-gnat2022`.
- Tested on a synthetic graph of 200,000 functions and 800,000 calls: about three seconds and it runs inside a 256 KB process stack.
