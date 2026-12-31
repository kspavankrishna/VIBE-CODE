# Spark Wall Clock Auditor

Tells you why an Apache Spark job is slow and which fix is worth doing first. It reads the Spark event log, puts every millisecond of the run into exactly one named bucket, then replays the job with one problem removed at a time to see how much wall clock you would get back.

**Language:** Scala | **Lines:** 1786 | **Added:** 2026-12-30

## What this solves

A nightly Spark job used to take 40 minutes and now it takes 70. Someone doubles the executors. The bill doubles and the job takes 66 minutes.

This happens because the Spark UI shows you a lot of numbers and none of them answers the two questions you have:

- **Would more executors help?** If the job is waiting on one skewed partition or on driver code, no cluster size fixes it.
- **Which problem should I fix first?** A stage can have ugly data skew and still cost you nothing, because another stage was running next to it the whole time.

The Spark history server shows a stage with a max task time of 14 seconds and a median of 1 second. It does not tell you that fixing it saves 10 seconds of a 47 second run. This tool does, from the event log alone. No agent, no listener, no cluster access and no change to the job.

This is real output from a PySpark job I ran on Spark 4.3, trimmed to the first finding:

```text
nightly skew (local-1798699057574, Spark 4.3.0)
wall clock 47.6s, 5 jobs, 5 stages, peak 4 slots
slots were busy 45.1% of the time they were held, 40.0% of busy time was JVM CPU

Where the wall clock went
       1.0s    2.2%  startup        before the first executor and the first job
       7.3s   15.4%  driver         no job running, only driver code
      309ms    0.6%  scheduling     slots idle although tasks were pending
       94ms    0.2%  job-overhead   a job is open with nothing left to launch
      14.3s   30.2%  saturated      at least 90% of slots busy, more cores help here
      24.5s   51.4%  tail           slots idle, waiting for the last tasks

Replay 47.5s against 47.6s observed, off by 0.1%

What a different cluster size would do
   cores   slots       wall     change  slot hours
   0.25x       1      1m32s     +45.1s        0.03
    0.5x       2      1m00s     +13.0s        0.03
   0.75x       3      56.4s      +8.8s        0.05
      1x       4      47.5s        0ms        0.05
    1.5x       6      45.4s      -2.1s        0.07
      2x       8      44.7s      -2.8s        0.10
      4x      16      42.1s      -5.4s        0.18
     any              42.1s      -5.4s  floor, no cluster is faster than this

Fixes by simulated wall clock saved, each on its own, savings do not add up
  1. 10.3s (21.7%) data-skew, stage 3: collect at skew.py:14
       1 of 16 partitions ran at least 2.0x the median of 980ms
       worst: partition 13 on 192.0.2.2, 14.8s, 62x the median size, 299.1 MiB and 4872000 records in
       its run time: cpu 12.9s, gc 241ms, fetch wait 0ms, blocked 1.6s
       it spilled 244.7 MiB to disk
       -> Salt or split the hot key. For joins check that spark.sql.adaptive.skewJoin.enabled applies to this plan
```

Four times the cores buys 5 seconds. Splitting one hot key buys 10. That is the whole argument, on one screen.

## Why I built it

Most Spark tuning advice is a checklist: raise the shuffle partitions, add memory, turn on this flag. It is written without knowing what your job was waiting for. I wanted something that starts from the clock on the wall and works backwards.

I also wanted to be able to trust it. So there are two checks built in:

1. **The buckets must add up.** The time in the first table is exactly the run time of the application. If one millisecond is counted twice or missed, the tool throws instead of printing a report.
2. **The replay must match reality first.** Before it predicts anything, it replays your job unchanged and compares the result with what really happened. If the replay is off by more than 15 percent it says so, stops suggesting a smaller cluster and refuses to pass or fail the savings gate.

To see if the predictions hold on real Spark I ran the same small PySpark job on 4 slots, asked the tool what would change, then ran the changed version:

| Change | Predicted from the 4 slot log | Measured |
|---|---:|---:|
| 8 slots | 16.6s | 16.5s |
| 2 slots | 27.9s | 26.4s |
| Slow task fixed | 13.7s | 13.2s |

That job mostly sleeps, so its tasks do not compete for memory or disk. A heavy shuffle job will be further off. The Notes section says why.

## When to use it

- A Spark job on EMR, Dataproc, Databricks, Kubernetes or YARN got slower and you want to know what changed. Use `--baseline`.
- Someone wants to scale up the cluster and you want to know if it will help before you pay for it.
- You want to scale down. The report names the smallest simulated cluster that stays within 10 percent of the current run time.
- You have ten possible fixes for data skew, GC, small files or slow UDFs and time for one.
- You want a CI or nightly check that fails when a pipeline wastes most of its executors.

Skip it for Structured Streaming jobs that run for weeks. It will read the log, but idle time between micro batches shows up as driver time, which is correct and not very useful.

## How it works

**Reading the log.** `EventLog.load` takes a plain event log, a `.gz` or `.zstd` file or a rolling `eventlog_v2_*` directory. Spark 4 rolls and compresses event logs by default, so the last one is what you will probably have. Rolled files are sorted by number, not by name, so `events_10` comes after `events_9`. When Spark has compacted the log, `EventLog.parts` starts from the newest `.compact` file and warns you, because compaction throws away finished jobs.

`JsonLine` is a small JSON parser that can step over keys without building them. Query plans and accumulators are most of the bytes in a Spark log and none of them are needed here. A 940 MB log with 500,000 tasks took about 10 seconds with a 2 GB heap on a 4 core machine.

**Splitting the wall clock.** `WallClock.of` walks through every start, finish and executor change in time order. Between two events the state is constant, so the whole interval goes to one `Bucket`:

| Bucket | What was happening |
|---|---|
| `startup` | No executor has registered and no job has started |
| `driver` | No job is running, only your driver code |
| `no-executors` | Tasks are pending and there are no executors |
| `scheduling` | Tasks are pending and slots are idle |
| `job-overhead` | A job is open but nothing is left to launch |
| `saturated` | At least 90 percent of slots are busy |
| `narrow-stage` | The running stages have fewer partitions than the cluster has slots |
| `tail` | Slots are idle while the last tasks finish |

Only `saturated` time gets faster with more cores. If two stages run together, the time is charged to the older one.

**Replaying the job.** `SimModel.of` turns the log into a dependency graph. A job waits for the job that ended before it plus the driver time seen in between. A stage waits for its parents. A task waits for a free slot. `SimModel.run` then schedules it the way Spark's FIFO scheduler does, in lowest job and stage order. `scaled` changes the number of slots. `unbounded` gives every task its own slot, which is the floor no cluster can beat.

**Finding the cause.** `Diagnosis.candidates` compares each slow task with the median task of its stage. A task is a straggler when it takes at least twice the median and at least half a second more. Then `causeOf` asks if the extra data explains the extra time. If it does, that is data skew. If not, the cause is whatever grew the most:

- `data-skew`: more bytes or more records in or out, and enough of them to explain the time
- `compute-skew`: same size, far more CPU
- `gc-straggler`: garbage collection
- `fetch-straggler`: waiting for shuffle blocks
- `blocked-straggler`: waiting on something outside the JVM, like a database, S3, a disk or a Python worker
- `slow-start`: time spent before the task body ran

It also looks for `retries`, `gc-pressure`, `too-few-partitions`, `tiny-tasks`, `driver-gaps` and `slow-host`. A host is only called slow when its tasks ran at least 1.5 times as long as similar work elsewhere, pooled over all stages.

**Ranking.** Every finding carries a `fix`, which is a function from one `SimModel` to another. For data skew it cuts the hot partition into median sized pieces and keeps the total work the same. For a retry it keeps only the attempt that worked. `Audit.of` replays each fixed model and sorts by time saved. Anything under 1 percent of the run is dropped.

Jobs that loop get special care. If the same stage runs 500 times and each one wastes 0.2 percent, no single stage looks worth fixing. The tool groups stages by name and problem, so you see one finding covering all 500.

**Comparing two runs.** `Delta.between` matches buckets by job and stage name. The changes add up exactly to the difference in wall clock, so nothing can hide:

```text
Against the baseline: 13.2s then, 20.0s now, +6.8s
      +6.3s  tail           73ms -> 6.3s          count at val.py:7
     +170ms  startup        641ms -> 811ms
     +140ms  driver         3.7s -> 3.8s
```

## Usage

There are no dependencies. With Scala CLI:

```bash
scala-cli run SparkWallClockAuditor.scala -- /path/to/eventlog_v2_app-20261230-0001
```

If you have a Spark install you already have a Scala 2.13 compiler and the zstd library, so nothing else is needed:

```bash
mkdir -p out
java -cp "$SPARK_HOME/jars/*" scala.tools.nsc.Main -usejavacp -d out SparkWallClockAuditor.scala
java -cp "out:$SPARK_HOME/jars/*" SparkWallClockAuditor /path/to/eventlog
```

To get an event log, run your job with `spark.eventLog.enabled=true` and `spark.eventLog.dir` set. If the log lives in S3, GCS or HDFS, copy it to local disk first.

More examples:

```bash
# Why was last night slower than the night before?
SparkWallClockAuditor --baseline monday.zstd tuesday.zstd

# Simulate other cluster sizes and show ten findings
SparkWallClockAuditor --scale 0.5,1,3,8 --top 10 eventlog

# Fail a nightly check
SparkWallClockAuditor --min-utilization 40 --max-saving 25 --format json eventlog > report.json
```

Those three lines assume a small shell alias or wrapper around one of the commands above.

| Option | Meaning |
|---|---|
| `--baseline <log>` | An earlier run of the same application to compare with |
| `--format text\|json` | Report format, default text |
| `--top N` | Findings and baseline rows to print, default 5 |
| `--scale A,B,C` | Cluster sizes to simulate, as multiples |
| `--tolerance PCT` | Slowdown accepted when suggesting a smaller cluster, default 10 |
| `--min-utilization PCT` | Fail when slots were busy less than this |
| `--max-saving PCT` | Fail when one fix would save more than this share of the run |
| `--max-regression PCT` | Fail when the run is this much slower than the baseline |

| Exit code | Meaning |
|---:|---|
| 0 | Report printed, every gate passed |
| 1 | A gate failed |
| 2 | Bad arguments or a log that cannot be read |
| 3 | You set a gate but the log cannot answer it, for example because the run crashed halfway |

Code 3 exists so that a broken log never looks like a healthy job.

To run the tests:

```bash
scala-cli run SparkWallClockAuditor.scala SparkWallClockAuditorTest.scala --main-class SparkWallClockAuditorTest
```

## Notes

**What is tested.** The test file has its own scheduler that steps one millisecond at a time and shares no code with the tool. It generates 300 random applications, runs each one at several cluster sizes and checks that the predictions match exactly. Another 200 random runs check the bucket split against a slow version that classifies each millisecond from the definitions. All 3778 checks pass on Scala 2.13.18 and Scala 3.3.4. I compiled with the plain compilers, so the Scala CLI commands above are the standard form but not what I ran.

**Predictions assume tasks take as long as they did.** On a real cluster, more cores per machine means more fighting over memory, disk and network. Fewer executors can mean more spill. Treat the savings as an upper bound and the cluster rows as a good estimate, not a promise.

**Savings do not add up.** Each fix is replayed alone. Fix the first one, run the job again and read the new report.

**Data skew is treated as splittable.** The replay assumes a hot partition can be cut up. That holds for joins and for most aggregations once you salt the key. A `count(distinct)` or `collect_list` on one key needs a rewrite before you see that gain.

**Python time looks like waiting.** Spark does not count CPU used by Python workers, so a slow PySpark UDF appears as `blocked-straggler` and lowers the JVM CPU share.

**Dynamic allocation.** The recorded executor timeline is scaled up or down. The replay does not guess what the allocation policy would have done on a different run.

**FAIR scheduler and resource profiles.** The replay is FIFO and treats all slots as equal. You get a notice when the log says otherwise.

**Compression.** Logs in `lz4`, `lzf` and `snappy` use Spark's own block format, so the tool rejects them and tells you to use zstd. For `.zstd` files it uses the zstd library if it is on the classpath and the `zstd` command if not.

**Unfinished runs.** A log from a crashed or running job still gives you a report with warnings on top. Tasks that were running when the log stopped are not in it, because Spark only writes task metrics when a task ends.

**Privacy.** The report prints job descriptions, SQL descriptions, stage names and host names from your log. Check them before you paste a report in public.
