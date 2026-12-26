# SDC Timing Exception Auditor

A static checker for SDC and XDC timing constraints, written in Tcl. It runs your constraint file in a sandbox, works out the setup and hold requirement of every clock pair with exact arithmetic and names the lines that a timing tool accepts but quietly ignores.

**Language:** Tcl | **Lines:** 2714 | **Added:** 2026-12-25

## What this solves

Timing constraints fail in silence. A static timing tool reports slack against the constraints it understood, not the ones you meant. If a line in the SDC file has no effect, the report is still green and the bug shows up in the lab as a chip or an FPGA that fails once an hour.

These are the ones I look for first:

1. You write `set_multicycle_path 3 -setup` and forget the hold line. The hold check moves out by two cycles. The tool then fills the path with delay cells, or reports hold failures that are not real.
2. You do write the hold line, on a slow to fast crossing. `-hold` counts in launch clock periods by default, so the check moves too far and a real race passes timing.
3. You put a careful `set_max_delay` on a gray coded FIFO pointer. Someone later adds `set_clock_groups -asynchronous` for the same two clocks. Clock groups outrank every path exception, so your limit is gone.
4. You type a clock period as 3.333 next to a 10 ns clock. The two no longer share a usable common period and the tool picks some arbitrary pair of edges to check.
5. A query like `[get_clocks aclk_div]` matches nothing because of a typo or because the clock is created ten lines later. The constraint is dropped with a warning on line 4,000 of a log.
6. The second half of a DDR `set_output_delay` pair has no `-add_delay`, so it deletes the first half.

None of these is a syntax error. This auditor catches them before synthesis, needs no licence and runs in a pull request check.

## Why I built it

FPGA and ASIC work is growing quickly because of AI accelerators, SmartNICs and edge devices, and more of it happens in ordinary git repositories with ordinary CI. Software in that repo gets a linter, a type checker and tests. The constraint file, which decides whether the silicon works, usually gets nothing until someone opens a paid tool.

Most scripts for this are a pile of regular expressions. That breaks at once, because SDC is not a config format. It is Tcl. Real files have loops, procs, variables, `expr` and `source`. So I let Tcl run the file and replaced the timing commands with my own. Since Tcl itself is doing the parsing, a constraint inside a `foreach` or a proc works like any other.

I also did not want to trust my own reading of the rules. I built a two flop design and compared this script against OpenSTA, the timing engine inside OpenROAD, on 1,600 random constraint files. OpenSTA finished 1,414 of them. The other 186 crashed the OpenROAD build I had. The comparison corrected one of my assumptions, about how a multicycle with neither `-setup` nor `-hold` loses a tie. After that fix, setup and hold matched to the picosecond in 1,406 of the 1,414. The other 8 all came down to equally specific exceptions that name the same path in different ways, such as a pin and its cell, where the SDC rules do not say who wins. Nineteen requirements recorded from OpenSTA are in the test file.

## When to use it

Use it as a CI gate on any repo with `.sdc` or `.xdc` files: OpenROAD flows, Yosys and OpenSTA projects, Vivado designs, vendor IP with its own constraints.

Use it in review. `--matrix` prints what each clock pair is really held to and which line decided it. That is a much better thing to argue about than the raw file.

Use it when you inherit a constraint file with 3,000 lines and want to know which ones do nothing.

Do not use it in place of timing signoff. It has no netlist delays, so it cannot tell you whether a path meets timing. It tells you whether the question you asked the timing tool is the one you meant to ask.

## How it works

**Running the file.** `buildChild` creates a safe Tcl interpreter and aliases the SDC commands to procs in the `::sdc` namespace, for example `cmdCreateClock`, `cmdSetMulticyclePath` and `cmdSetClockGroups`. There is no `exec`, no `open` and no network. `cmdSource` follows nested files only inside the directory of the files you pass, and `insideRoot` resolves links before it compares paths. A time limit stops an endless loop. Commands listed in `IGNORED`, such as `set_load`, are accepted and skipped. Anything unknown is reported once as `TCL002`.

`here` walks the interpreter frames to find the innermost line of the constraint file, so a finding inside a proc or a loop points at the real line.

**Objects without a netlist.** The `get_*` commands return self describing tokens like `%pin%u_cfg/q_reg/D`. Without an inventory file, a pattern stays a pattern and `globContains` decides whether one covers another. Square brackets are bus indexes here, not character classes. That matters because Tcl's own `string match` gets `data[0]` wrong. A `*` does not cross `/`. A query with `-filter` is kept as text and only ever compared with itself, so the auditor stays quiet when it cannot prove something.

**Exact edge math.** Periods are stored as fractions, not floats. `parseNumber` reads 3.333 as exactly 3333/1000, but snaps the long output of `[expr {10.0 / 3}]` back to 10/3.

`relation` then finds the setup and hold requirement without listing any edges. Launch edges and capture edges are two arithmetic progressions. The gap between any capture and any launch always falls in one residue class modulo the greatest common divisor of the two periods. The smallest positive member of that class is the setup requirement and the member just below it is the hold requirement. The cost is one GCD, not a walk over thousands of edges. If the common period is longer than `--max-cycles`, you get `CLK004`, and `nearestFraction` checks whether the ratio looks like a simple one that somebody rounded.

**Multicycles.** `holdShift` computes how far a setup and hold multiplier pair moves the hold check from its default place: `(N - 1) * Tsetup - M * Thold`, where each period is the launch or the capture clock depending on `-start` and `-end`. Zero is right. Above zero is `MCP001`, below zero is `MCP002`. `atoms` splits an exception into single endpoints, so one setup line for ten pins still matches ten separate hold lines.

**Who wins.** `addException` gives each exception a rank: false path, then max and min delay, then multicycle. Inside one type the more specific endpoint wins in the order from pin, to pin, through, from clock, to clock. `killer` looks for something stronger that covers every path of a line. If there is one, the line can never work and you get `EXC001`. `groupCut` runs before all of that, since clock groups beat every path exception. `buildIndex` and `candidates` bucket exceptions by name and literal prefix. A generated file with 12,200 exceptions takes about 3 seconds.

**Generated clocks.** `resolveGenerated` works out each waveform from its master after all files are read, with `-divide_by`, `-multiply_by`, `-edges`, `-edge_shift`, `-duty_cycle` and `-invert`. `checkGroupEscapes` finds generated clocks that were left out of a clock group that names their master.

### Finding codes

| Code | Level | Meaning |
|---|---|---|
| TCL001 | error | the file stopped with a Tcl error, the rest was not audited |
| TCL002 | warn | command not modelled |
| TCL003 | error | blocked command or a `source` outside the root |
| ARG001 | error | bad arguments, constraint dropped |
| QRY001 | error | a query matches nothing |
| QRY002 | error | an empty object list, constraint dropped |
| QRY003 | error | a clock is used before it is defined |
| CLK001, CLK002 | error | a clock is overwritten or defined twice |
| CLK003 | note | the master of a generated clock was not found |
| CLK004 | error | two clocks have no usable common period |
| CLK005 | warn | unrelated clocks are timed as synchronous |
| GRP001, GRP002 | error | a clock group with one group or a clock in two groups |
| GRP003 | error | a generated clock escapes the group |
| MCP001, MCP002 | error | the hold check is too tight or goes past the race |
| MCP003 | warn | a hold multicycle with no setup multicycle |
| MCP004 | error | a multiplier that leaves no setup time |
| EXC001 | error | an exception that can never take effect |
| EXC002 | note | a redundant exception |
| EXC003 | error | the same paths with two different values |
| EXC004 | error | a false path on the whole design |
| EXC005 | warn | a false path in one direction only |
| EXC006 | warn | equally specific exceptions overlap, tools disagree on the winner |
| IOD001 | error | an I/O delay overwritten for lack of `-add_delay` |
| IOD002, IOD003 | warn | an I/O delay that uses the whole period or has one side only |
| IOD004 | warn | ports with no I/O delay, needs port directions in the inventory |
| WVR001 | error | a waiver without a reason |
| WVR002 | warn | a waiver that matches nothing |

## Usage

Try the included example. Timing tools load constraints like these without complaint and the auditor finds seven errors:

```sh
tclsh SdcTimingExceptionAuditor.tcl ExampleSoc.sdc
```

Two of the findings look like this:

```
ExampleSoc.sdc:16: error MCP002 for core_div2 to core the hold multiplier is 1 counted in launch clock periods, which moves the hold check to -8 ns instead of 0, so a real race passes timing
    Pair it with set_multicycle_path 1 -hold -end on the same paths. -hold counts in launch clock periods unless -end is given.
ExampleSoc.sdc:20: error EXC001 set_max_delay never applies: set_clock_groups at ExampleSoc.sdc:21 cuts these clocks first and outranks every path exception
```

More ways to run it:

```sh
# Several files, read in order as one constraint set
tclsh SdcTimingExceptionAuditor.tcl clocks.sdc io.sdc exceptions.sdc

# Setup and hold requirement of every clock pair, with the line that set it
tclsh SdcTimingExceptionAuditor.tcl --matrix top.sdc

# CI gate with JSON output that also fails on warnings
tclsh SdcTimingExceptionAuditor.tcl --format json --fail-on warn top.sdc

# Files that read environment variables or flow variables
tclsh SdcTimingExceptionAuditor.tcl --define CLK_PERIOD=4.0 top.sdc

# Check names against the real design
tclsh SdcTimingExceptionAuditor.tcl --inventory inventory.txt top.sdc
```

The exit code is 0 when clean, 1 when there are findings at or above `--fail-on`, 2 when part of the file could not be audited, 64 for a usage error and 70 for a bug in the auditor.

### The inventory file

The inventory is optional but it makes the audit much sharper. It lets the auditor check port, pin and cell names, and it says which clock drives each register. With that, it can prove that a pin to pin `set_max_delay` is killed by a clock group.

In OpenSTA or OpenROAD, link the design, run `read_sdc`, then source `ExportDesignInventory.tcl`. It writes `inventory.txt`, or the path in the `SDC_INVENTORY` environment variable. For other tools, write the same plain text:

```
port clk_core input
cell u_sync/meta_reg core
pin u_sync/meta_reg/D
net u_sync/n1
clock clk_out1_mmcm 6.667 sys_clk
```

A cell or pin line can end with its clock names. A `clock` line declares a clock that the tool derives itself, such as an MMCM or PLL output: name, period, optional rise and fall times, then an optional master clock.

### Waivers

Put a comment above the command, or at the end of its line, with the code and a reason:

```tcl
# sdc-audit: allow GRP001 the debug clock is asynchronous to everything by design
set_clock_groups -asynchronous -group [get_clocks jtag]
```

A waiver with no reason is an error. A waiver that no longer matches anything is a warning, so they do not pile up.

### Tests

```sh
tclsh TestSdcTimingExceptionAuditor.tcl
```

## Notes

It needs Tcl 8.6 or newer and no packages. I ran the tests on 8.6.14 and 9.0.4. The JSON checks in the test file run only if tcllib is installed.

The precedence rules follow the SDC documentation and what OpenSTA does. Other tools agree on the main order but not on ties, which is why ties are reported and not resolved for you. The OpenSTA exporter was run inside OpenROAD. I have not run anything here against Vivado or PrimeTime.

Clock pair numbers are rise to rise. A `-rise_from` or `-fall_to` option is respected when exceptions are compared, but half cycle requirements are not printed.

Clock latency, uncertainty and derating are skipped on purpose. They change slack, not which edges are checked.

If two exceptions overlap only in part, for example one through a pin and one through its net, the auditor cannot see that without connectivity and says nothing.

The `MCP001` text counts cycles when the clocks are unknown, and it assumes one clock at both ends. Add an inventory to get nanoseconds.

The sandbox stops file access, processes and endless loops. It does not cap memory, so run untrusted files inside a container.
