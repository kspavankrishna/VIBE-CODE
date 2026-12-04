# Event Time Watermark Planner

An F# command line tool that replays your recorded stream events through a simulated watermark and tumbling windows, then tells you the out of orderness bound, allowed lateness and idle timeout that hit your late data and latency targets. It replaces the usual guess of "5 seconds should be fine" with a number measured on your own traffic.

**Language:** F# | **Lines:** 1214 | **Added:** 2026-12-04

## What this solves

Every event time streaming job has the same three knobs. Apache Flink calls them `forBoundedOutOfOrderness`, `allowedLateness` and `withIdleness`. Kafka Streams, Spark Structured Streaming, Beam and Materialize have their own names for the same ideas. The watermark bound decides how long the job waits for stragglers before a window fires. Allowed lateness decides how long a fired window stays in state so a late event can still update it. The idle timeout decides when a quiet partition stops holding everyone else back.

Teams pick these values by feel. Set the bound too low and late events are silently dropped, which shows up weeks later as revenue numbers that do not match the warehouse. Set it too high and every dashboard is a minute behind. Forget idleness and one sparse Kafka partition freezes the watermark for the whole job. Turn idleness on with too short a timeout and that partition's events arrive behind the watermark when it wakes up. They get dropped.

The right values depend on how your data is actually disordered: per partition lag, ingest delay, quiet periods, producers with bad clocks. That information is sitting in your topic already. Event Time Watermark Planner reads a sample of it, simulates the watermark exactly as a periodic bounded out of orderness generator would compute it. Then it searches for the smallest bound that keeps drops under your target. Give it a latency target too and it finds the largest bound that still fires windows in time and works out how much allowed lateness you need to cover the rest.

## Why I built it

I kept seeing the same incident. A pipeline is green for months, then someone reconciles it against the source of truth and finds a fraction of a percent missing. The cause is always late events. The fix is always "raise the watermark delay", followed a week later by a complaint that the dashboards are slow. Nobody can say what the right number is because nobody has measured it against real arrival patterns.

The other recurring case was idleness. One partition of a topic gets very little traffic, the watermark sits on it and windows stop firing. Someone adds `withIdleness(Duration.ofSeconds(5))` and the problem moves: now the quiet partition's events are dropped when it resumes. I wanted a tool that shows both effects side by side before the change ships, using the actual data, so the conversation is about a measured trade off and not a guess.

## When to use it

- Before you choose the watermark bound for a new Flink, Beam or Kafka Streams job. Export an hour or a day of events with their event time and their broker or arrival time and run the planner.
- When a reconciliation shows missing rows and you suspect late data. The frontier table shows how many events each bound would have dropped.
- When dashboards lag and you want to know whether a smaller bound plus allowed lateness would be safe.
- When one partition holds the watermark back. The holder table names it and the planner suggests an idle timeout to try.
- In CI, as a gate on a recorded traffic sample. Exit code 1 means the drop, latency and state targets cannot all be met together.

It is not a stream processor. It does not attach to Kafka. It reads a file or stdin. Export with whatever you already use, for example `kcat` with `-f` to print the message timestamp next to the payload. Then reshape it into JSONL or CSV.

## How it works

The input path is `loadEvents`. JSONL records are parsed with `System.Text.Json` and fields are looked up with dotted paths through `tryPath`, so `--key meta.src` works on nested objects. CSV goes through `readCsvRecord`, a proper RFC 4180 reader that handles quoted commas, doubled quotes and newlines inside quotes. It fails loudly on an unterminated quote. Timestamps go through `parseTimeJson` or `parseTimeText`, which accept integers, decimals and ISO 8601 strings. Numbers are converted with `integerToMs` or `numberToMs` according to `--event-unit` and `--ingest-unit`. Anything beyond `MaxSaneMs` is rejected as a bad record. ISO strings with no UTC offset are read as UTC and counted so you know it happened. Bad records are counted with up to `BadSampleLimit` examples. The run stops if they exceed `--max-bad-rate`. Partition keys are interned to integers so the simulation never hashes strings.

`checkUnits` compares the median event time with the median ingest time. If they differ by more than 50x one of them is almost certainly in seconds and the other in milliseconds. The run stops instead of producing a confident nonsense plan. Events are then sorted by ingest time with input order as the tie breaker, which gives a deterministic arrival order.

`buildProfile` makes one pass in arrival order and measures what the bound has to absorb: lag within each partition (how far an event is behind the largest event time its partition has already shown), lag behind the global maximum, ingest delay and gaps between arrivals per partition. It also counts events whose event time is ahead of their ingest time by more than `--future-tolerance`. Those are the dangerous ones: a single producer with a clock an hour ahead pushes its partition watermark an hour forward.

`simulate` is the core. For a given bound it keeps the largest event time per partition in a `SortedSet` ordered by value, so the minimum across active partitions is always available in log time. On every emission tick (`--emit-interval`: 200 ms by default, per event when set to 0) `evaluate` computes the candidate watermark as that minimum minus the bound minus one millisecond. It only accepts it if it moves forward, the way Flink's generator and output multiplexer behave. Before each tick, `expireBefore` applies idleness: any partition silent for longer than `--idle-timeout` leaves the minimum at the first tick after its expiry. It rejoins when it sends again. When the watermark advances, `fire` closes every tumbling window whose last millisecond is now at or below it. It records the fire latency of each, the processing time of the firing tick minus the window end. Each incoming event is checked against the current watermark. If its window has already fired, the event is a drop. The simulation records exactly how much allowed lateness would have saved it.

Two details matter for honest numbers. Windows still open when the input runs out are not silently dropped from the latency figures, because that would make wider bounds look faster. A window that a watermark could have fired on this data is counted as censored, with the time until the last arrival as its latency. That is a lower bound. It keeps latency monotone in the bound. Windows that end after the last event time can never fire on this data and are reported as trailing. The second detail is that `NoWatermark` is a real state: events before the first watermark are never late, which matches a job that just started.

`plan` uses the fact that the emitted watermark at every tick can only go down as the bound goes up, so drops can only go down too. It finds the smallest bound meeting `--target-drop` by exponential growth from the largest observed lag followed by an exact binary search to the millisecond. With `--max-latency` it checks whether that bound also meets the p99 fire latency. If not, it binary searches for the largest bound that does. Then it reads the needed allowed lateness straight from the recorded needs: sort them, allow the configured number of drops, take the next largest. The late firing count is the number of events that lateness rescues, since each one updates an already emitted result. `--max-lateness` acts as a state budget and fails the plan if it is exceeded. Results are cached per bound so the frontier table reuses the searches.

The frontier always includes zero, the p50, p90, p99 and p99.9 within partition lag, the maximum lag, the chosen bound and any `--bounds` you add. `holders` shows which partitions were the watermark minimum and for what share of processing time, with gap and delay statistics next to them. When idleness is off, `suggestedIdleTimeout` proposes twice the worst per partition p99 gap as a starting value to simulate. It is a starting point, not a verdict, so run the planner again with it.

Output is `writeText` for people and `writeJson` for pipelines. Exit codes are `ExitOk` (0) when a plan meets every target, `ExitInfeasible` (1) when the targets cannot be met together and `ExitBadInput` (2) for usage or input errors.

## Usage

You need the .NET 8 SDK. From this folder:

```bash
dotnet build -c Release
dotnet run -c Release -- events.jsonl --window 1m --target-drop 0.001
```

Each JSONL line needs a partition key, an event time and an ingest time:

```json
{"partition":"orders-3","event_time":1764000000123,"ingest_time":1764000000301}
```

Plan for one minute windows with at most 0.1 percent dropped, a 10 second p99 fire latency target and a 5 second idle timeout:

```bash
dotnet run -c Release -- events.jsonl --window 1m --target-drop 0.001 \
  --max-latency 10s --idle-timeout 5s
```

CSV with custom column names, event time as ISO strings and arrival time in epoch seconds:

```bash
dotnet run -c Release -- events.csv --key source --event-time ts \
  --ingest-time arrived --ingest-unit s --window 10s --emit-interval 0
```

Nested JSON fields, a state budget and machine output for CI:

```bash
cat sample.jsonl | dotnet run -c Release -- - --key meta.src \
  --event-time t --event-unit s --max-lateness 30s --json > plan.json
```

All options:

| Option | Default | Meaning |
|---|---|---|
| `--format jsonl\|csv` | from extension | input format |
| `--key FIELD` | `partition` | partition or source field, dotted path in JSONL |
| `--no-key` | off | treat the input as one partition |
| `--event-time FIELD` | `event_time` | event time field |
| `--ingest-time FIELD` | `ingest_time` | arrival or broker time field |
| `--event-unit` / `--ingest-unit` | `ms` | `ms`, `s`, `us` or `ns` for numeric values |
| `--window DURATION` | `1m` | tumbling window size |
| `--target-drop RATE` | `0.001` | max fraction of events dropped |
| `--emit-interval DURATION` | `200ms` | watermark period, `0` for per event |
| `--idle-timeout DURATION` | off | idleness timeout |
| `--bounds LIST` | none | extra bounds to simulate, such as `2s,10s` |
| `--max-latency DURATION` | none | p99 window fire latency target |
| `--max-lateness DURATION` | none | largest allowed lateness you accept |
| `--future-tolerance DURATION` | `5s` | flag event times this far ahead of ingest |
| `--max-bad-rate RATE` | `0.001` | fail above this share of bad records |
| `--top N` | `10` | holder partitions to print |
| `--json` | off | JSON output |

Durations accept `ns`, `us`, `ms`, `s`, `m`, `h` and `d`. A bare number means milliseconds.

## Notes

- Ingest time stands in for processing time. That is right for live traffic where the broker timestamp is close to when the job reads the event. For a backfill, where the job reads hours of data in minutes, the real processing times differ and so will idleness and latency.
- A partition only joins the watermark after its first event. A Flink source that already knows about a split which has never sent anything holds the watermark at the start, so a brand new empty partition can look better here than in production.
- Fire latency is measured per window, so with long windows and short samples you get few data points and p99 equals the max. Use a sample with at least a few hundred windows or shorter windows when latency is the question.
- Late firings assume the default event time trigger, where each rescued element emits an update. Custom triggers can batch them.
- Everything is held in memory at 24 bytes per event plus the per partition profile. Ten million events fit comfortably on a laptop. Each simulation is O(n log p) for n events and p partitions. A full plan runs a few dozen of them, so budget roughly a minute for that size.
- Time resolution is one millisecond. Microsecond and nanosecond inputs are floored.
- The planner reports, it does not change your job. Copy the bound into `WatermarkStrategy.forBoundedOutOfOrderness`, the lateness into `allowedLateness` and the idle timeout into `withIdleness`. Other engines have equivalents for all three.
