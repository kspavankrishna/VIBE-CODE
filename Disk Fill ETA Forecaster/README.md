# Disk Fill ETA Forecaster

A Crystal CLI that reads disk and inode usage samples as JSONL and tells you when each volume will actually fill. It understands log rotation sawtooth, reserved blocks, sudden runaway writes and failed scrapes, which is where `predict_linear` style alerts fall apart.

**Language:** Crystal | **Lines:** 989 | **Added:** 2026-12-06

## What this solves

"Disk will be full in N hours" is one of the oldest alerts in operations and one of the noisiest. The standard recipe is a linear regression over the last few hours of `node_filesystem_avail_bytes`, usually `predict_linear(...[6h], 4*3600) < 0`. It works on a volume that grows in a straight line. Most volumes do not.

Here is what goes wrong in practice:

- **Log rotation and compaction.** A log volume climbs all day and drops at 03:00 when logrotate runs. A database data directory grows until compaction or vacuum frees space. A least squares fit over that sawtooth either screams every afternoon or never fires at all, depending on where the window lands. The real risk is different: are the peaks creeping up? Will today's climb reach the top before tonight's release?
- **Reserved blocks.** ext4 keeps 5 percent of the filesystem for root by default. Your application is not root. It fails with "No space left on device" when `avail` hits zero, while `df` still shows 95 percent used. A forecast against `size_bytes` is late by exactly that reserve.
- **Inode exhaustion.** Kafka, mail spools, CI caches and anything that writes millions of small files can run out of inodes while the byte graph looks calm. Nobody alerts on it until it bites.
- **Runaway writes.** A CI runner that grew 100 MiB an hour for a day and suddenly writes 5 GiB an hour because a job is looping on core dumps. A regression over the whole window averages the new rate away and gives you a comfortable ETA right up until the volume is gone.
- **Failed scrapes.** A single sample of zero because the mount was briefly unavailable looks like a giant release to every naive tool. It resets the trend.
- **Stale data.** The exporter died two hours ago. The last forecast said 3 hours to full. Is it 1 hour now? Did nobody notice the series stopped?

Disk Fill ETA Forecaster handles all of these explicitly. For every series it reports a status, the point ETA, the earliest plausible ETA from a confidence interval, the growth rate, the regime it detected and plain notes that explain each judgment. It is a single Crystal file with no shards, so it builds to one static binary you can drop into a cron job, a CI step or a runbook.

Search terms this is meant to answer: disk full prediction, disk space forecast, predict_linear false positives, time to disk full, node_exporter filesystem alert, inode exhaustion alert, log rotation sawtooth forecast, capacity planning CLI, storage runway, SRE disk alerting.

## Why I built it

I got tired of two kinds of pages. The first was the 2pm page for a log volume that was always going to be fine because rotation runs at 3am. The second was the page that never came, for a CI runner that filled in forty minutes after a broken job started dumping artifacts. Both came from the same linear prediction, tuned in opposite directions by different people.

I wanted a forecaster I could reason about. Median based statistics instead of least squares, so one bad sample does not move the line. A confidence interval that admits disk usage is autocorrelated, so it does not pretend to be precise. Explicit handling for the sawtooth case, because on most fleets it is the common case. Notes in the output, because an ETA you cannot explain is an ETA nobody acts on.

Crystal is a good fit. The syntax reads close to Ruby, so a platform team can review the policy. It compiles to native code that chews through a few hundred thousand samples quickly.

## When to use it

- You export filesystem metrics from Prometheus, Datadog, CloudWatch or a homegrown agent and want a daily or hourly runway report per volume.
- You want to gate a deploy or a data migration with `--fail-on critical` so a nearly full volume blocks the change.
- You are tuning disk alerts and want to see which volumes are sawtooth, which are flat and which are accelerating before you write rules.
- You run Elasticsearch, OpenSearch or another system that goes read only at a watermark. Set `--full-at 0.95` and the ETA becomes time to the watermark instead of time to 100 percent.
- You want an inode forecast next to the byte forecast without building a second pipeline.

It is not a replacement for a hard threshold alert. Keep a "less than 2 percent free" alert as a backstop. This tool tells you how much time you have, the threshold tells you it is already too late.

## How it works

### Input

Input is one JSON object per line, from a file or stdin. Each line needs a series identity, a timestamp and enough fields to work out used space and capacity.

- Identity: `series` or `host` (or `instance`) plus `mount` (or `mountpoint`), joined as `host:mount`.
- Time: `ts` as unix seconds, unix milliseconds (anything above `MS_EPOCH_THRESHOLD` is divided by 1000), a numeric string or an RFC 3339 string.
- Space: any two of `used_bytes`, `avail_bytes` and `size_bytes`.
- Inodes, optional: `inodes_used` with `inodes_total` or `inodes_free`.

`Loader#resolve` decides capacity. With `used_bytes` and `avail_bytes` the capacity is `used + avail`, which automatically excludes root reserved blocks. With `size_bytes` and `avail_bytes` it uses `size - avail` as used. With only `used_bytes` and `size_bytes` it falls back to size and adds a note telling you to send `avail_bytes`, because the forecast will be late by the reserve. Lines that fail to parse, have negative values or claim more used than capacity are counted as bad. If the bad fraction goes above `--max-bad-fraction` (5 percent by default) the run stops with exit code 3 and prints the first `BAD_EXAMPLE_LIMIT` bad lines. A single truncated last line is normal and only produces a warning.

For node_exporter, `used_bytes` is `node_filesystem_size_bytes - node_filesystem_free_bytes` and `avail_bytes` is `node_filesystem_avail_bytes`.

### Cleaning

`Analyzer#dedupe` sorts samples by time and keeps the last sample for any duplicate timestamp. `release_threshold` computes the step noise of the series as the median absolute deviation of consecutive differences scaled by `MAD_TO_SIGMA`, then sets the threshold for a meaningful drop to the larger of `--reset-fraction` of capacity (2 percent) and `--reset-sigmas` times that noise (6).

`drop_glitches` looks for any jump bigger than that threshold that comes back to within half the threshold of the previous value inside `GLITCH_RUN` samples. Those points are dropped and counted. This is the failed scrape case: one zero or a short run of zeros, then normal values again.

`note_gaps` reports when gaps longer than `GAP_FACTOR` times the median scrape interval cover more than 10 percent of the window.

### Fitting

`TheilSen.fit` is the core. The slope is the median of all pairwise slopes, which tolerates up to about 29 percent outliers without moving. For long series it samples `MAX_PAIRS` pairs with a fixed seed (`PAIR_SEED`), so results are reproducible run to run. The intercept is the median of residual offsets.

The confidence interval uses Sen's rank method, with one change that matters for disk data. Usage samples are strongly autocorrelated: if the volume was above the trend a minute ago, it still is. Treating them as independent gives intervals that are far too tight. The function measures lag one autocorrelation of the residuals, shrinks the sample size to an effective `n_eff = n * (1 - rho) / (1 + rho)`, clamped between `MIN_EFFECTIVE_N` and `n`. It then computes the Sen rank band from `n_eff`. The band is then read off the sorted slopes. The result is a low and high growth rate you can trust more than a textbook interval.

### Regimes

`find_resets` marks every drop larger than the threshold as a release and merges releases on adjacent samples, since a rotation can span two scrapes. `segments_for` splits the series at those releases and the current segment is fitted on its own.

If the current segment is too short (fewer than `MIN_SEGMENT_POINTS`), `pooled_fit` takes the median growth of earlier cycles and anchors it at the latest value. The regime becomes `pooled`.

`acceleration` fits the tail of the current segment, the last `--recent-fraction` of its time span. If the recent slope's lower bound is above the whole segment's upper bound and it beats the old rate by `--accel-ratio`, the recent fit replaces it and the regime becomes `accelerating`. This is the runaway job case. It deliberately ignores the reassuring history.

With at least `MIN_CYCLES_FOR_SAWTOOTH` releases, `sawtooth` takes over. It computes the median cycle length and when the next release is expected. Three outcomes:

1. The current climb reaches the target before the next release. That ETA stands and a note says so.
2. The release is overdue by more than `OVERDUE_CYCLE_FACTOR` times the usual cycle. Rotation or compaction has probably stopped. The regime becomes `overdue_release` and the plain linear forecast is used, because counting on a release that is not coming is how volumes fill.
3. The cycle is safe for now. It collects the peak before each release and the floor after it, fits Theil-Sen to the peaks and projects when the next peaks will reach the target. A rising floor gets its own note, since that usually means something is not being cleaned up. Flat peaks mean a stable cycle and no ETA. Rising peaks give the `sawtooth_creep` regime with a long term ETA.

Without releases, the regime is `linear`, `flat` when the interval includes zero growth or `shrinking` when even the upper bound is negative.

### Status

`Analyzer#forecast` takes the current level as the larger of the last sample and the fitted value, divides the remaining headroom to `capacity * --full-at` by the growth rate and gets three numbers: the point ETA, the earliest ETA from the high slope and the latest ETA from the low slope. `from_now` subtracts the age of the last sample, so a stale series counts down honestly instead of freezing. Series older than `--stale-minutes` are flagged.

`severity` maps the ETA chosen by `--alert-on` (the point estimate by default or `earliest` for a cautious setup) to `critical` within `--crit-hours` (12), `warning` within `--warn-hours` (72) and `ok` otherwise. `full` means the volume or its trend line is already past the target. `insufficient_data` means fewer than `--min-points` samples or less than `--min-span-hours` of history. The tool refuses to guess.

Byte and inode forecasts are computed separately per series. Output is sorted worst first by `STATUS_ORDER` and then by ETA.

## Usage

Build a release binary:

```bash
crystal build --release DiskFillEtaForecaster.cr -o disk_fill_eta_forecaster
```

Run against the bundled sample, using the newest timestamp in the file as "now" so the sample is not reported as stale:

```bash
./disk_fill_eta_forecaster --now latest SampleUsage.jsonl
```

The sample has five volumes. Roughly what you should see: `ci-runner-07:/` critical in about 7 hours with regime `accelerating`, `kafka-02:/data` critical on inodes in about 10 hours while its bytes are fine for months, `db-01:/var/lib/postgresql` warning in about 39 hours with one ignored glitch, `web-03:/var/log` ok as `sawtooth_creep` with peaks climbing about 2 GiB a day and `batch-11:/scratch` as `insufficient_data` and stale.

Pipe from stdin and get JSON for a dashboard or a bot:

```bash
cat usage.jsonl | ./disk_fill_eta_forecaster --format json --now latest -
```

Gate a pipeline. Exit code 1 means at least one series is critical or full:

```bash
./disk_fill_eta_forecaster --fail-on critical --alert-on earliest usage.jsonl
```

Forecast time to the Elasticsearch flood stage watermark instead of 100 percent:

```bash
./disk_fill_eta_forecaster --full-at 0.95 --warn-hours 168 usage.jsonl
```

A minimal input line looks like this:

```json
{"ts":1764892800,"host":"db-01","mount":"/var/lib/postgresql","used_bytes":483183820800,"avail_bytes":21474836480}
```

All flags: `--full-at`, `--warn-hours`, `--crit-hours`, `--alert-on`, `--min-points`, `--min-span-hours`, `--reset-fraction`, `--reset-sigmas`, `--recent-fraction`, `--accel-ratio`, `--stale-minutes`, `--max-bad-fraction`, `--now`, `--format`, `--fail-on`, `--version` and `--help`. `--now` takes `latest`, unix seconds or RFC 3339.

Exit codes: 0 normal, 1 when `--fail-on` is breached, 2 for bad flags, 3 for unreadable or unusable input.

## Notes

- The ETA is pessimistic on purpose in two places: the level is the higher of the last sample and the trend line. An accelerating tail overrides a calm history. You would rather hear about a volume early.
- Give it at least one full cycle of history for sawtooth volumes, ideally three. With two releases the long term trend is a two point estimate and the output says so.
- Thin provisioned volumes, quota limited directories and object stores are out of scope. The model assumes capacity is the number you send.
- Capacity changes inside the window, for example an online volume resize, are noted and the latest capacity is used.
- Timestamps in milliseconds and seconds can be mixed in one file. Duplicates at the same second keep the last line.
- Every threshold that encodes a judgment is either a flag or a named constant at the top of the file, so a reviewer can see exactly what the tool assumes.
- The JSON output includes `rate_low_per_hour`, `rate_high_per_hour`, `eta_latest_seconds`, `resets`, `glitches_ignored` and `cycle_seconds`, which are useful if you want to plot the forecast band yourself.
