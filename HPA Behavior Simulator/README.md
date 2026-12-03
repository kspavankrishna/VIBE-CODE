# HPA Behavior Simulator

A Kubernetes HorizontalPodAutoscaler simulator in Clojure that replays the real controller math against your traffic shape, so you can see flapping, slow scale up and wasted pod hours before you apply an HPA to a cluster. Feed it `kubectl get hpa -o json` and a short scenario file, get back every scaling decision with its reason. It can also fail CI when the config misbehaves.

**Language:** Clojure | **Lines:** 1088 | **Added:** 2026-12-03

## What this solves

Tuning a Kubernetes HPA is mostly guesswork done in production. You set `averageUtilization: 60`, copy a `behavior` block from a blog post, deploy and then watch replicas bounce between 5 and 9 every few minutes. Or the opposite: a flash sale arrives, the autoscaler adds 4 pods per minute while requests time out. The post incident review then discovers that a scale up policy period of 60 seconds was the real bottleneck.

The trouble is that the HPA is a feedback loop with several delays and several rules stacked on top of each other:

- metrics arrive late, because metrics-server scrapes on an interval and averages over a window
- new pods take time to schedule, pull images and pass readiness checks
- the replica calculator treats pods with missing metrics and pods that are not yet ready in special ways. Those rules can silently hold a scale up
- the stabilization window picks the max or min recommendation over a time range
- scaling policies limit how many pods can be added or removed per period. They also count events in both directions
- an HPA with no `behavior` block uses a completely different legacy path with a hard max(2x, 4) scale up cap

Nobody can hold all of that in their head while reading YAML. `kubectl describe hpa` only tells you what already happened. Load tests tell you something, but they are slow, expensive and they only test one config at a time.

This tool simulates the whole loop second by second. It reproduces the decision path in `kube-controller-manager` closely enough that the reasons it prints (`ScaleUpLimit`, `TooManyReplicas`, `ScaleDownStabilized` and so on) are the same reasons you would see in the HPA conditions. It then scores the run: how many times did replicas flap, how long was the Deployment saturated, how much demand went unserved, how many pod hours did it cost.

## Why I built it

I kept seeing the same two failures across teams. The first is flapping: a short scale down window plus noisy CPU makes the HPA remove pods, then add them back a minute later, which churns connections, warms caches again and triggers JVM startup spikes that make the noise worse. The second is the "why did it not scale" incident, where the HPA was clearly overloaded but held its replica count. Almost every time the cause was one of the less known rules in the replica calculator: unready pods counted as zero usage on scale up, missing metrics assumed at 100 percent on scale down or a ratio that flips direction once those assumptions are applied, which makes the controller keep the current count.

Those rules live in `replica_calculator.go` and `horizontal.go` in the Kubernetes source. I wanted a tool that follows them exactly, runs in two seconds, needs no cluster and can sweep a field across values to find the cheapest config that still passes. Clojure fits well because the whole simulation is pure data in and data out. Every step can be tested on its own.

## When to use it

- Before you add or change a `behavior` block on a production HPA
- When an HPA flaps and you want to know which window or policy to change and by how much
- When a traffic spike was not absorbed and you want to know if maxReplicas, the scale up policy or pod startup time was the limit
- In CI, as a gate on HPA manifests: fail the pull request if flaps or saturation exceed a budget for a known traffic shape
- When you are moving from the legacy path (no `behavior`) to explicit policies and want to see the difference
- When comparing costs: pod hours for a calmer config against seconds of saturation for a faster one

It is not a load testing tool and it does not talk to a cluster. It is a planning and review tool for the autoscaler logic itself.

## How it works

The code is one file, `HpaBehaviorSimulator.clj`, with no dependencies beyond Clojure itself.

**Input parsing.** `read-document` reads JSON with a small strict reader, `parse-json`, so the output of `kubectl get hpa NAME -o json` works as is. Anything else is read as EDN. `parse-quantity-milli` turns numbers and Kubernetes quantity strings such as `500m`, `1.5` or `2Gi` into integer milli values, rounding up the way `resource.Quantity.MilliValue` does. All internal math happens in milli values, like the metrics client.

**Normalization and validation.** `normalize-hpa` accepts a full HPA object or a bare spec with autoscaling/v2 field names. It supports `Resource`, `ContainerResource`, `Pods`, `Object` and `External` metrics with `Utilization`, `AverageValue` and `Value` targets. It rejects the combinations the API server would reject. When `behavior` is present, `normalize-rules` fills missing fields with the API defaults: scale up defaults to `default-scale-up` (max of +4 pods and +100 percent per 15 seconds, window 0), scale down defaults to `default-scale-down-policies` with the controller flag window. Windows must sit in 0 to `max-stabilization-window`, policy periods in 1 to `max-policy-period`, exactly like API validation. An HPA with no metrics gets `default-cpu-utilization` as the API does. `normalize-scenario` checks the scenario and reports every problem at once.

**Pods and time.** Each pod is just `{:id :created :deleted}`. `phase-at` derives pending, starting or ready from the scenario timings, which means the simulator can answer "what did this pod look like 30 seconds ago" exactly. That matters because metrics are lagged: `observe` samples per pod usage at `t` minus `metric-lag-seconds` and only reports a metric once a pod has been running for `metric-delay-seconds`. Ready pods share the load series evenly. Starting pods report their startup usage, which models JVM or model loading CPU spikes. `noise-factor` adds seeded noise from a stateless hash of seed, time, pod and metric, so runs are reproducible and adding a sweep variant never shifts another stream.

**Replica calculator.** `group-pods` follows `groupPods` from the controller: pending pods are ignored, pods without a metric are missing. For CPU only, pods inside `cpu-initialization-seconds` that are not ready or whose sample is older than readiness plus `metric-window-seconds` are unready. `calc-pod-replicas` then follows `GetResourceReplicas` and `calcPlainMetricReplicas`. The fast path is `ceil(ratio * readyPodCount)`, using ready pods and not spec replicas. When pods are missing or unready, it fills them in (zero usage on scale up, max(100 percent, target) on scale down), recomputes the ratio and keeps the current count if the ratio now falls inside tolerance or flips direction. `resource-utilization-ratio` truncates utilization to an integer percent before dividing, the same as upstream. `usage-ratio-replica-count` and `per-pod-replica-count` handle Object and External `Value` and `AverageValue` targets. `within-tolerance?` supports the newer per direction tolerance.

**Combining metrics.** `compute-replicas-for-metrics` takes the max across metrics. If every metric fails or some fail while the valid ones would scale down, the pass is skipped, matching the controller's safety rule.

**Stabilization and policies.** `reconcile` runs one controller pass. With a `behavior` block it calls `stabilize-with-behavior` (min over the scale up window, max over the scale down window, both against prior unstabilized recommendations) and then `rate-limit-with-behavior`, which uses `scale-up-limit` and `scale-down-limit`. Those count replicas added and removed in each policy period through `change-in-period`, apply `Max`, `Min` or `Disabled` selection, round percent scale up with ceil and truncate percent scale down toward zero. Without `behavior` it uses `stabilize-legacy` and `rate-limit-legacy` with `legacy-scale-up-factor` and `legacy-scale-up-minimum`. One small detail I kept: the legacy window includes a sample sitting exactly on the cutoff while the behavior path excludes it, because the Go code uses `Before` in one place and `After` in the other.

**Applying decisions.** `apply-decision` creates pods on scale up and on scale down deletes them in the order the ReplicaSet controller prefers, through `victim-order`: pending first, then starting, then the most recently ready, then the newest.

**Scoring.** `simulate` steps one second at a time and runs `reconcile` every sync period. Each second it compares demand on the serving series against ready pods times `pod.capacity`. It tracks saturated seconds, unserved demand, saturation episodes, pod seconds and time spent at maxReplicas. `count-flaps` counts direction reversals inside `flap-window-seconds`. `worst-of` takes the worst value across seeds and `check-gates` applies your limits. `static-findings` flags config traps that need no simulation, such as a policy period shorter than the sync period (the budget resets between passes), a scale down window under four sync periods, a disabled scale up or minReplicas equal to maxReplicas.

**Sweeps.** `parse-sweep` reads `path=v1,v2` and `run-all` evaluates the config as written plus one variant per value. `render-text` prints every variant and names the cheapest one that passes all gates.

## Usage

You need Java and Clojure. With the Clojure CLI:

```
clojure -M HpaBehaviorSimulator.clj --hpa ExampleHpa.json --scenario ExampleScenario.edn
```

With only the Clojure jar:

```
java -cp clojure-1.12.0.jar:spec.alpha-0.5.238.jar:core.specs.alpha-0.4.74.jar clojure.main HpaBehaviorSimulator.clj --hpa ExampleHpa.json --scenario ExampleScenario.edn
```

Run against a live HPA:

```
kubectl get hpa checkout-api -n shop -o json > hpa.json
clojure -M HpaBehaviorSimulator.clj --hpa hpa.json --scenario ExampleScenario.edn --seeds 5 --max-flaps 2 --max-saturation-seconds 300
```

Sweep a field and pick the cheapest passing value:

```
clojure -M HpaBehaviorSimulator.clj --hpa ExampleHpa.json --scenario ExampleScenario.edn --seeds 3 --max-flaps 2 --sweep behavior.scaleDown.stabilizationWindowSeconds=60,180,300,600
```

Paths use dots and numeric indexes, for example `behavior.scaleUp.policies.0.value=4,8,16` or `metrics.0.resource.target.averageUtilization=50,60,70`.

Other flags: `--timeline out.csv` writes every decision of the first seed (time, demand, current, proposal, stabilized, desired, reason, per metric ratios), `--format edn` prints machine readable results and `--max-pod-hours X` adds a cost gate.

Exit codes: `0` when every gate passes (with `--sweep`, when at least one variant passes), `1` when a gate fails, `2` for bad input or an invalid HPA.

The scenario file is EDN. `ExampleScenario.edn` shows every field: `duration-seconds`, `initial-replicas`, `seed`, `metric-noise` (0.12 means plus or minus 12 percent per sample), `metric-lag-seconds`, `flap-window-seconds`, `serving` (which load series measures saturation), `controller` overrides for the kube-controller-manager flags, `pod` timings with `requests`, `startup` usage and `capacity`. Last comes `load`: a map of series to `[seconds value]` points that are linearly interpolated. Resource series use the same units as requests, so CPU is in cores or quantity strings. Pods, Object and External series are named after the metric.

From a REPL:

```clojure
(load-file "HpaBehaviorSimulator.clj")
(require '[hpa-behavior-simulator :as hs])
(def r (hs/evaluate (hs/read-document "ExampleHpa.json") (hs/read-document "ExampleScenario.edn") {:seeds 3}))
(:worst r)
(:findings r)
```

Run the tests with `clojure -M HpaBehaviorSimulatorTest.clj` from this folder.

## Notes

- On the example, the config as written flaps 8 times over two hours because its scale down window is 30 seconds against 12 percent metric noise. A 60 second window brings that to 1 flap and 180 seconds to zero, at a cost of under two extra pod hours. That is the kind of trade this tool is for.
- Policies count scale events in both directions inside each period when working out where the period started, following the current controller code.
- Per direction `tolerance` in `behavior` needs the HPAConfigurableTolerance feature gate. The simulator honors it either way and prints a finding so you remember.
- Pods are modeled as identical and load is shared evenly across ready pods. Real load balancers are less fair, so treat saturation numbers as a lower bound.
- Scale down removes pods instantly from serving. Connection draining and preStop hooks are not modeled.
- ContainerResource metrics are treated as single container pods.
- The cluster autoscaler is not modeled. If new nodes are needed, add that time to `pending-seconds`.
- KEDA creates a normal HPA under the hood, so you can simulate a ScaledObject by exporting the HPA it generates.
- Same seed, same input, same output. Every run is deterministic, which makes the CI gate stable.
