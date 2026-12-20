# Benchmark Changepoint Detector

Find the exact commit where a noisy CI benchmark, latency series or cost metric really shifted, using E-divisive change point detection with a permutation test instead of a fixed percentage threshold. One Fortran program, no dependencies, deterministic output, a JSON report and an exit code you can gate a pipeline on.

**Language:** Fortran | **Lines:** 1628 | **Added:** 2026-12-20

## What this solves

Performance regression detection in CI usually works like this: run the benchmark, compare the number to the previous run or to a stored baseline, fail the build if it moved more than 5 percent. Anyone who has run that on shared runners knows how it ends. Cloud CI machines have noisy neighbours, thermal throttling and cache effects, so a single run moves 5 percent for no reason at all. The gate fires on a commit that only touched a README. People rerun it until it goes green, then they raise the threshold to 10 percent, then to 20 and at that point three separate 4 percent regressions walk straight through and nobody can say which commits caused them.

The threshold is the wrong tool. A benchmark history is a time series and a regression is a change in the distribution of that series at one point in time. The question is not "is today's number bigger than yesterday's". The question is "is there a commit after which the numbers come from a different distribution than before it and how sure am I". That is change point detection and it is what the teams who take this seriously actually run. MongoDB published their move to E-divisive means for their performance CI and DataStax built the Hunter tool on the same idea.

This program is that method as a single small binary. You hand it a CSV of benchmark results in commit order. It returns each change point with the commit label where the new behaviour starts, the last commit before it, the median before and after, the shift with a rank based estimate, how big the shift is against the series noise and a permutation p value. It exits 1 when a regression is found, so it works as a CI gate, a nightly job or a one off investigation tool.

It handles many series in one file, so a whole benchmark suite goes through in one call. A 20,000 point series takes about two seconds on one core.

## Why I built it

I wanted benchmark gating that I would not have to switch off after a month. Every threshold based check I have used ended in the same place: too noisy to trust or too loose to catch anything. The existing change point tools are good but they come with a Python environment, NumPy, SciPy and a results database, which is a lot to put on a build agent for a check that should take a second.

I also had three specific complaints about the naive version of this algorithm, the one you find in blog posts.

First, it is quadratic. The energy statistic compares every pair of points, so each candidate split costs O(n squared) and the permutation test multiplies that by a thousand. That is fine for 50 points and painful for a year of nightly runs. For one dimensional data the pairwise sums can be computed with sorted ranks and a Fenwick tree, which brings a full scan of all split positions down to O(n log n). That is what this code does and a built in check compares it against the brute force formula.

Second, results that change from run to run. A permutation test uses random numbers. If the same data gives a change point on Monday and none on Tuesday, people stop believing the tool. Here the generator is seeded from your seed, a hash of the series name and the segment bounds. The same input always gives the same output, on any machine and adding a new series to the file does not change the answer for the others.

Third, silence about what the method cannot see. A change that starts in the last two points of a series cannot be confirmed yet, because there is not enough data after it. Most tools just say "no regression". This one prints the blind tail on every run so nobody reads a pass as proof.

Fortran is a good fit. The work is tight numeric loops over arrays, the compiler is on every HPC and Linux box and a build linked with `-static` has nothing else to install.

## When to use it

- You run benchmarks in CI or nightly and want to know which commit moved p99 latency, throughput, binary size, memory, build time or token cost.
- You have a noisy metric where a percentage threshold either fires constantly or never.
- You want to backfill: take six months of stored results and get the full list of commits where performance changed, in both directions.
- You track LLM inference metrics such as time to first token, tokens per second or cost per request across model or prompt versions and need to separate a real shift from run to run variance.
- You want a second opinion on a dashboard alert before paging someone.

Do not use it for a single before and after comparison of two runs. With fewer than six points per series there is nothing to test and the program says so. It also looks for level and distribution shifts, not slow drift: a metric that creeps up one tenth of a percent per commit will eventually be reported as one or more steps, not as a trend.

## How it works

The input is read by `load_rows`, which uses `read_line` to handle lines of any length, a byte order mark and Windows line endings, then `split_csv` for quoted fields and `parse_real` for values. `parse_real` is a strict grammar check, not a bare Fortran list read, because a list directed read happily accepts `1-2` as 0.01 and `3*2` as a repeat count. Rows that fail are counted, the first `MAX_BAD_REPORTED` are named on standard error and `--strict` turns them into a fatal error. `group_rows` then gathers each series in file order.

For each series, `analyse_series` calls `detect`. That routine runs binary segmentation with the E-divisive energy statistic of Matteson and James. For a segment split at position t into a left part of m points and a right part of n points, the statistic is

```
Q(t) = (m n / (m + n)) * ( 2 * mean|x - y| - mean|x - x'| - mean|y - y'| )
```

where the first mean runs over pairs across the split and the other two over pairs inside each side. It is large when the two sides come from different distributions and it does not assume the data is normal.

`prepare_segment` sorts the segment once, centres it on its median so that a small step on a huge offset does not lose precision and precomputes for every rank the sum of distances to all other points (`trank`) plus the total pairwise sum (`wtot`). `scan_split` then walks the segment left to right. A Fenwick tree keyed by rank holds the count and sum of the points seen so far, which gives the distance from the current point to everything on its left in O(log n). The within left sum, within right sum and cross sum are updated incrementally, so one pass yields Q(t) for every allowed split. `brute_force_q` is the plain double loop and exists only so the self test can prove both agree.

`perm_test` decides whether the best split is real. It shuffles the segment with a Fisher Yates shuffle, rescans and counts how often a shuffled series gives a statistic at least as large as the observed one. Because ranks and distance sums travel with the values, no shuffle needs a new sort. The p value is (1 + exceedances) / (1 + permutations). The loop stops early as soon as the count proves the split cannot reach `--alpha`, which makes quiet segments cheap. Random numbers come from `rng_next`, an MRG32k3a generator written in double precision arithmetic so it never depends on integer overflow, seeded by `rng_seed` from the user seed, `fnv1a` of the series name and the segment bounds.

A significant split is recorded and both halves go back on the stack. When the stack is empty, `detect` runs a second pass over the result. Binary segmentation is greedy, so an early split can look weaker once its neighbours are known. Each change point is tested again inside the window formed by its two adjacent final segments. The observed value is the statistic at that fixed position while the permutation null still takes the maximum over all positions, which errs on the side of dropping. The weakest failing point is removed and the pass repeats until every survivor holds.

Back in `analyse_series`, each survivor gets its numbers: `median` before and after, `hodges_lehmann` for the shift (the median of all pairwise differences between the two sides, capped at `HL_CAP` points nearest the change), percent change against the median before and `scaled_mad` of the before segment as the noise unit. `magnitude_ok` applies `--min-rel` and `--min-abs`, so a change that is statistically real but too small to care about is reported as minor and never fails the build. Direction turns the rest into regression or improvement. `--recent` limits failing to changes that start in the last N points, which is what a per commit gate wants. `emit_text` and `emit_json` write the report and `finish` sets the exit code.

## Usage

Build it with any Fortran 2018 compiler:

```bash
gfortran -O2 -o BenchmarkChangepointDetector BenchmarkChangepointDetector.f90
./BenchmarkChangepointDetector --self-test
```

The input is CSV, oldest result first. Rows can be `series,label,value`, `label,value` or just `value`. A header line and lines starting with `#` are skipped.

```
series,commit,value
api_p99_ms,3f9a1c2,41.8
api_p99_ms,77b02de,42.3
api_p99_ms,c41e9a0,41.5
```

Run it on a history file:

```bash
./BenchmarkChangepointDetector --input results.csv
```

```
series p99: 180 points, 2 change points
  REGRESSION [FAIL]  #61 c61 (last before: c60)  99.9946 -> 110.253  +10.09%  shift +10.0924  13.4x noise  p=0.0010  [60 before, 60 after]
  IMPROVEMENT  #121 c121 (last before: c120)  110.253 -> 84.9259  -22.78%  shift -25.1191  21.6x noise  p=0.0010  [60 before, 60 after]
blind tail: a change that starts in the last 2 point(s) of a series cannot be judged yet
summary: 1 series, 1 regression(s), 1 improvement(s), 0 minor, 1 failing
result: FAIL
```

As a CI gate that only fails on fresh regressions of 3 percent or more, reading from standard input and writing JSON:

```bash
cat results.csv | ./BenchmarkChangepointDetector --input - --recent 10 --min-rel 3 --format json > changepoints.json
```

For throughput style metrics where bigger is better:

```bash
./BenchmarkChangepointDetector --input throughput.csv --direction higher
```

All options:

| Option | Default | Meaning |
|---|---|---|
| `--input FILE` | required | CSV file or `-` for standard input |
| `--direction D` | `lower` | `lower` or `higher` is better |
| `--alpha A` | `0.01` | significance level for each split |
| `--permutations R` | `999` | permutations per test |
| `--min-segment K` | `3` | fewest points on each side of a change |
| `--min-rel PCT` | `2` | smallest relative shift that counts, in percent |
| `--min-abs X` | `0` | smallest absolute shift that counts |
| `--recent N` | `0` | only fail on changes that start in the last N points, 0 means all |
| `--window N` | `0` | analyse only the last N points of each series, 0 means all |
| `--seed S` | `1` | seed for the permutation generator |
| `--format F` | `text` | `text` or `json` |
| `--fail-on W` | `regression` | `regression`, `any` or `none` |
| `--strict` | off | a malformed row is a fatal input error |
| `--self-test` | | run the built in checks and exit |
| `--version` | | print the version and exit |
| `--help` | | print the option list and exit |

Exit codes: 0 means nothing failing, 1 means at least one failing change point, 2 means a usage or input error.

## Notes

- `--alpha` applies to each test, not to the whole series. On pure noise I measured about 1 false change point per 100 series at the default, which is what 0.01 promises. Every confirmed change adds two more segments to test, so a series with k real changes has roughly alpha times (2k + 1) chance of one extra. Lower `--alpha` and raise `--permutations` if that is too many. The program refuses a combination where alpha times (permutations + 1) is below 1, because then no split could ever be significant.
- The smallest possible p value is 1 / (permutations + 1), so 0.0010 at the default means "as small as this run can show".
- Location is exact for clear steps and approximate for small ones. On a step of two noise standard deviations the reported index was the true commit in about two thirds of runs and within two commits in over 90 percent. Treat the label as the place to start bisecting when the effect column is low.
- A single spike is not reported. An isolated outlier lands anywhere under permutation and gives similar statistics and the self test covers it. A run of three or more bad points is a real segment and will be reported as a change and a change back.
- The blind tail is `--min-segment` minus 1 points. A regression in the newest commit shows up after two more results at the default. Lowering `--min-segment` to 2 shortens that to one at the cost of more false alarms on short segments.
- When the median before a change is exactly zero the percent is undefined. The text report prints `n/a%`, JSON gives `null` and only `--min-abs` gates the change.
- Series names longer than 128 characters make the row malformed. Labels are display only and are cut at 64 characters. A CSV field can hold at most 256 characters and at most 8 columns are read per row.
- Order is file order. The program does not sort by timestamp, so write results oldest first.
- Memory is linear in the number of rows. Time is roughly O(R n log n) per tested segment, with R cut short by early stopping on segments that are clearly quiet.
- Values must be plain decimal or exponent notation. `NaN`, `inf`, empty cells and anything else are skipped and counted, so a failed benchmark run that wrote garbage cannot fake a change.

References: Matteson and James, "A Nonparametric Approach for Multiple Change Point Analysis of Multivariate Data" (2014). Daly, Brown, Ingo, O'Leary and Bradford, "The Use of Change Point Detection to Identify Software Performance Regressions in a Continuous Integration System" (2020). L'Ecuyer, "Good Parameters and Implementations for Combined Multiple Recursive Random Number Generators" (1999).
