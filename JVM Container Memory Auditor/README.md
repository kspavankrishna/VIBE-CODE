# JVM Container Memory Auditor

A Java service gets OOMKilled with exit code 137 and there is no OutOfMemoryError, no heap dump and nothing in the logs. This is a single Groovy file that replays how HotSpot sizes itself inside a container, adds up everything that is not heap and tells you whether the JVM fits its Kubernetes memory limit before you deploy it.

**Language:** Groovy | **Lines:** 2618 | **Added:** 2026-12-14

## What this solves

The JVM does not use the memory you think it uses. `-Xmx` or `-XX:MaxRAMPercentage` only sets the heap. On top of that sit metaspace, the code cache, one stack per thread, direct buffers, the collector's own bookkeeping and a baseline of native memory for symbols, strings and the JIT. The kernel counts all of it against the container limit. When the total crosses the limit, the kernel kills the process. Java never gets a chance to throw anything.

The second half of the problem is that most of these numbers are chosen by JVM ergonomics. The rules are not obvious:

- With no heap flag the JVM takes 25% of the container limit. Below about 250 MiB it switches to 50%. Between about 250 and 500 MiB it uses a fixed floor near 126 MiB. A percentage you set can be swapped for these rules without a word.
- A container with fewer than 2 cpus or less than 1792 MiB of memory is not a "server class machine", so the JVM silently picks the Serial collector.
- `MaxDirectMemorySize` defaults to the max heap size. A service with a 1.5 GiB heap is allowed another 1.5 GiB of direct buffers.
- `MaxMetaspaceSize` has no default cap at all.
- With no cpu limit the JVM sees every cpu on the node and sizes GC threads, JIT threads and most framework pools from that number.
- JDK 11.0.15 on a cgroup v2 node cannot read the limit at all and sizes the heap from node memory. So does JDK 8 before 8u191.
- `JAVA_OPTS` is not read by the JVM. If the container command runs `java` directly, the flags in it are dead.

This tool knows those rules. You give it the limit, the flags and the JDK version. A `kubectl get -o json` export of a whole cluster works too. It prints what the JVM will actually do, a memory budget with an expected column and a ceiling column, findings ranked by severity and the largest heap setting that still fits.

It searches well under the phrases people type when this bites them: Java OOMKilled Kubernetes, JVM exit code 137, MaxRAMPercentage not working, JVM container memory limit, Java RSS higher than Xmx, JVM native memory tracking in Docker.

## Why I built it

I have watched the same incident several times. A team sets `MaxRAMPercentage=75` because a blog post said so. It works on the 8 GiB service. Someone copies the manifest to a 1 GiB service with 300 threads and a Netty client. It dies every few hours under load. The dashboards show heap usage at 60%, so everyone looks at the wrong thing. The heap was never the problem. The other 400 MiB was.

The usual advice is a rule of thumb: leave 25% for non heap. That is wrong in both directions. A 16 GiB container wastes gigabytes with that rule and a 512 MiB container does not survive it. Non heap memory is mostly fixed size. It does not scale with the limit, so a percentage cannot describe it.

What I wanted was the arithmetic done properly. Take the same inputs HotSpot takes, apply the same rules from `arguments.cpp` in the same order, then show the working. Where a number is an estimate, say so and let the user replace it with a measured one. Where the JVM will not even start, say that first.

Groovy fits because every team that runs a JVM can run it. It is one file with no build step and it needs only the Groovy runtime with its JSON module.

## When to use it

- Before a deploy: check that a new limit, a new heap flag or a JDK upgrade still fits.
- In CI: export manifests as JSON and fail the pipeline on `HIGH` or `CRITICAL` findings.
- Across a cluster: pipe `kubectl get deploy,sts,ds,cronjob -A -o json` in and get every JVM container audited in one pass.
- After an OOMKill: feed it the `jcmd VM.native_memory summary` output and the RSS from your metrics, then see which pool grew or whether the memory is outside the JVM altogether.
- During a JDK or node upgrade: cgroup v1 to v2 moves and JDK 8, 11 and 17 update releases change what the JVM can see.

Do not use it as a replacement for measuring. The expected column starts from stated assumptions. It gets accurate when you pass `--threads`, `--metaspace`, `--direct` or `--nmt`.

## How it works

Everything is in `JvmContainerMemoryAuditor.groovy`. The classes are small and each does one job.

**Reading the inputs.** `Units.parseQuantity` implements the Kubernetes quantity grammar with `BigDecimal`, including binary suffixes, decimal suffixes, exponents and the lowercase `m` that means milli. `Units.parseJvmSize` implements the stricter HotSpot size grammar, so `-Xmx2gb` and `-Xmx1.5g` come back as invalid, exactly as the JVM treats them. `JdkVersion.parse` reads `21.0.2`, `17`, `8u372`, `1.8.0_191` and image style strings such as `jdk-11.0.16.1+1`. Its `has` method answers three ways: yes, no or unknown when the update number is missing and the answer depends on it.

**Collecting flags in the order the JVM does.** `Auditor.collectFlags` feeds `JvmFlags.ingest` from `JAVA_TOOL_OPTIONS`, then `JDK_JAVA_OPTIONS`, then the command line, then `_JAVA_OPTIONS`. The last value wins and the losers are kept in `shadowed` so the report can name them. `CommandScan.scan` finds the `java` token in the container command, including inside `sh -c "exec java $JAVA_OPTS -jar app.jar"`, stops at `-jar` or the main class so application arguments are not mistaken for JVM flags, then expands environment references in place. That is how it knows whether `JAVA_OPTS` is live or dead.

**Replaying ergonomics.** `Ergonomics.plan` decides whether the JVM can see the cgroup at all, using `CONTAINER_SUPPORT_BACKPORTS`, `CGROUP_V2_BACKPORTS` and `SHARES_IGNORED_BACKPORTS`. It then works out the cpu count the JVM will see: `ActiveProcessorCount`, then the cpu limit rounded up, then cpu shares on older JDK builds, then the node. `Ergonomics.sizeHeap` follows the HotSpot heap logic: `DEFAULT_MAX_HEAP` as the floor, `MinRAMPercentage` for small memory, the `DEFAULT_MAX_RAM` clamp of 128 GiB, then the compressed oops rule that clips a default heap to about 30 GiB but lets an explicit percentage go past `COMPRESSED_OOPS_LIMIT` and turn compressed oops off. Collector choice uses `SERVER_CLASS_MEMORY`. Thread counts come from `defaultParallelGcThreads` and `defaultCompilerThreads`.

**Building the budget.** `Auditor.buildBudget` produces one `BudgetLine` per pool: Java heap, GC structures, metaspace, code cache, thread stacks, direct buffers, JVM baseline and memory backed emptyDir volumes. Each line has an expected value, a ceiling and a basis string that says where the number came from. GC overhead comes from `Ergonomics.gcFraction`, which differs by collector and JDK release. Stacks use `STACK_RESIDENT_FRACTION` because a 1 MiB stack is reserved, not resident. A ceiling of `unbounded` means nothing in the JVM stops that pool.

**Checking.** `Auditor.startupChecks` looks for flags that stop the JVM from starting. `Auditor.configChecks` covers container blindness, missing limits, dead flags, silent Serial GC, removed collectors, cpu count surprises, glibc malloc arenas and missing `ExitOnOutOfMemoryError`. `Auditor.budgetChecks` compares the budget with the limit and the request. `Auditor.recommend` solves for the largest heap that keeps the requested headroom and prints it as `-XX:MaxRAMPercentage` or as `-Xmx` when the limit is small enough that a percentage would be overridden. It stops at `RECOMMENDED_HEAP_SHARE_MAX` so it never suggests something the tool itself would flag.

**Reconciling with reality.** `NmtSummary.parse` reads Native Memory Tracking output in KB, MB or GB scale. When it is present, measured values replace the estimates line by line. `Auditor.nmtChecks` flags a nearly full metaspace or code cache, a heap reservation that does not match the flags you passed and resident memory that NMT cannot explain.

**Kubernetes input.** `KubernetesReader.read` walks a List, Pod, Deployment, StatefulSet, DaemonSet, ReplicaSet, Job, CronJob or Rollout, picks containers that look like a JVM with `looksLikeJvm`, then charges `medium: Memory` emptyDir mounts to the containers that mount them.

Finding ids:

| Id | Meaning |
|---|---|
| JCM001 | The JVM will refuse to start |
| JCM002 | The JVM cannot see the container limit |
| JCM003 | Expected memory exceeds the limit or the headroom |
| JCM004 | Bounded ceilings add up to more than the limit |
| JCM005 | Heap takes 80% or more of the limit |
| JCM006 | No memory limit |
| JCM007 | Metaspace has no cap |
| JCM008 | Direct memory defaults to the heap size |
| JCM009 | Serial GC chosen by ergonomics |
| JCM010 | Default 25% heap wastes the limit |
| JCM011 | No cpu limit, pools sized from the node |
| JCM012 | glibc malloc arenas |
| JCM013 | A flag is overridden or has no effect |
| JCM014 | An options variable never reaches the JVM |
| JCM015 | MaxRAM overrides the limit |
| JCM016 | Heap size loses compressed oops |
| JCM017 | Memory request below expected usage |
| JCM018 | Memory backed emptyDir counts against the limit |
| JCM019 | Heap exhaustion will not restart the container |
| JCM020 | Removed or deprecated flag |
| JCM021 | Memory quantity is a typo, such as 512m |
| JCM022 | JDK update number needed to be sure |
| JCM023 | Flags hidden in valueFrom or an argument file |
| JCM030 to JCM034 | Findings from NMT and RSS |

## Usage

You need Groovy 3 or 4 on a JDK 11 or newer. Nothing else.

Audit one container:

```bash
groovy JvmContainerMemoryAuditor.groovy --limit 2Gi --cpu-limit 2 --jdk 21.0.2 \
    --flags "-XX:MaxRAMPercentage=75 -Xss512k" --threads 250
```

Shortened output:

```text
== container ==
JVM view     JDK 21.0.2, memory 2.00 GiB (container limit, cgroup v2), cpus 2 (cpu limit 2)
Ergonomics   G1 GC (ergonomics, server class machine), max heap 1.50 GiB, stack 512 KiB, GC threads 5, JIT threads 2

  Budget               expected      ceiling  basis
  Java heap            1.50 GiB     1.50 GiB  max heap: 75.0% of 2.00 GiB, -XX:MaxRAMPercentage=75 from command line
  GC structures        45.4 MiB     45.4 MiB  estimate for G1, 3.0% of heap
  Metaspace           128.0 MiB    unbounded  assumed typical service, cap not set
  Code cache           64.0 MiB    240.0 MiB  assumed typical service, cap default
  Thread stacks        16.8 MiB    134.5 MiB  250 application and 19 JVM threads x 512 KiB stack, about an eighth resident
  Direct buffers            0 B     1.50 GiB  not measured, counted as zero, cap defaults to the max heap size
  JVM baseline         48.0 MiB     48.0 MiB  estimate: symbols, strings, class sharing and 2 JIT compiler arenas
  Total                1.80 GiB    unbounded
  Limit                2.00 GiB               expected is 90% of the limit

  [MEDIUM] JCM008 Direct memory may grow to 1.50 GiB
  [LOW] JCM007 Metaspace has no cap
  [LOW] JCM019 A Java heap OutOfMemoryError will not restart the container
```

Audit every JVM container in a cluster:

```bash
kubectl get deploy,sts,ds,cronjob -A -o json \
  | groovy JvmContainerMemoryAuditor.groovy --k8s - --node-cpus 32 --node-memory 128Gi
```

Audit a manifest file in CI and write JSON:

```bash
kubectl create --dry-run=client -o json -f deployment.yaml > deployment.json
groovy JvmContainerMemoryAuditor.groovy --k8s deployment.json --format json --out audit.json --fail-on high
```

Reconcile with a running process:

```bash
jcmd 1 VM.native_memory summary > nmt.txt
groovy JvmContainerMemoryAuditor.groovy --limit 2Gi --cpu-limit 4 --jdk 17.0.9 \
    --env JAVA_TOOL_OPTIONS="-Xmx1g -XX:MaxMetaspaceSize=256m" \
    --nmt nmt.txt --rss 1800Mi
```

Run the built in checks:

```bash
groovy JvmContainerMemoryAuditor.groovy --self-test
```

Options:

| Option | Meaning |
|---|---|
| `--limit`, `--request` | Memory limit and request as Kubernetes quantities |
| `--cpu-limit`, `--cpu-request` | CPU limit and request, such as `2` or `500m` |
| `--flags` | JVM flags on the java command line |
| `--env NAME=VALUE` | Container env var, repeatable |
| `--tmpfs` | sizeLimit of a memory backed emptyDir |
| `--name` | Label for the report |
| `--k8s <file or ->` | Kubernetes JSON |
| `--all-containers` | Audit containers that do not look like a JVM |
| `--jdk` | JDK version, default 21 |
| `--cgroup` | `v1` or `v2`, default `v2` |
| `--node-memory`, `--node-cpus` | Node size, used when there is no limit |
| `--arch` | `x86_64` or `aarch64` |
| `--libc` | `glibc` or `musl` |
| `--threads`, `--metaspace`, `--direct`, `--code-cache`, `--baseline` | Measured usage that replaces the assumptions |
| `--nmt <file or ->`, `--rss` | Native Memory Tracking summary and resident set size |
| `--headroom` | Percent of the limit to keep free, default 10 |
| `--format` | `text` or `json` |
| `--out` | Write the report to a file |
| `--fail-on` | `critical`, `high`, `medium`, `low`, `info` or `never`, default `high` |
| `--self-test`, `--version`, `--help` | What they say |

Exit codes: `0` clean, `1` findings at or above `--fail-on`, `2` usage error, `3` unreadable input.

## Notes

- Tool level sizes are Kubernetes quantities, so write `512Mi`. Sizes inside `--flags` use JVM syntax, so write `-Xmx512m`. The tool rejects `--metaspace 128m` with a hint, because in Kubernetes that means 0.128 bytes. The same typo in a manifest limit is reported as `JCM021`.
- YAML is not read. Groovy's YAML module does not handle multi document files well and I did not want a half working parser in a gate. Convert with `kubectl create --dry-run=client -o json -f file.yaml`.
- A Kubernetes export with zero JVM containers exits with code `3`, not `0`. A gate that audited nothing should not pass.
- Containers are detected as JVMs from their env vars and command. An image whose entrypoint hides `java` and sets no Java env var is skipped and counted in the summary line. Use `--all-containers` for those.
- `JAVA_VERSION` in the container env overrides `--jdk` for that container, since many base images set it.
- When the manifest shows no command, `JAVA_OPTS` is assumed to be expanded by the image entrypoint and the report lists that under Assumptions. When the command starts `java` directly without referencing it, the flags are reported as dead.
- The heap numbers follow HotSpot's rules and are checked in the self test against known values, for example 132120576 bytes for a 256 MiB container and 32178700288 bytes for an unconstrained large node. Real heaps can differ by a few MiB because of region alignment.
- GC overhead, the JVM baseline, the resident share of thread stacks and typical metaspace and code cache sizes are estimates. They are named constants at the top of `Auditor` and `Ergonomics`. Every assumption used in a run is printed under Assumptions. Pass measured values to replace them.
- Direct buffer use is counted as zero unless you pass `--direct` or `--nmt`. That is optimistic for Netty, gRPC and Kafka services, which is why the heap suggestion is capped at 75% of the limit.
- ZGC and Shenandoah overheads are rough. Virtual threads have no native stack and are not counted. OpenJ9 and GraalVM native images follow different rules and are out of scope.
- LimitRange defaults, pod level resources and `envFrom` are not resolved. Export live objects with `kubectl get` to get the defaults the API server applied.
- The glibc arena finding cannot know your libc. Pass `--libc musl` for Alpine images.
- Nothing is sent anywhere. The tool reads files or standard input and writes a report.
