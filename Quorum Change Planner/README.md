# Quorum Change Planner

Moving an etcd, Consul or KRaft cluster to new hosts or new zones is a sequence of single member changes. The order you pick decides whether a zone outage halfway through takes the whole control plane down. This V tool searches every legal order and hands back the one that never loses quorum and stays as failure tolerant as possible the whole way.

**Language:** V | **Lines:** 1297 | **Added:** 2026-12-10

## What this solves

Raft clusters change membership one server at a time. etcd, Consul, the KRaft controller quorum in Kafka and most Raft libraries all work this way, because a single member change is the only kind that is safe without joint consensus. That means any real migration (replace three hosts, move off a zone, grow from three voters to five, retire a broken node) turns into an ordered list of steps: add a learner, promote it, transfer leadership, remove a voter and so on.

Every intermediate configuration has its own quorum and its own failure tolerance. Some of those configurations are quietly dangerous:

- Four voters spread over three zones look fine, but losing the zone that holds two of them leaves two of four. Quorum is three. The cluster stops.
- Removing a voter while another voter is already down can leave you exactly at quorum, so the next blip is an outage.
- Adding a voter directly (no learner role) makes the new member count toward quorum before it has the log. Until it catches up, a four voter cluster can only lose zero members.
- etcd allows one learner at a time by default, so "add all the new nodes first" is often not even possible.
- Removing the leader needs a leadership transfer to a node that is staying, or the cluster runs an election in the middle of your change.
- Going over the voter limit you set (etcd recommends seven at most) blocks the next promotion.

People usually plan this by hand on a whiteboard or follow a runbook written for a different topology. Quorum Change Planner takes the current membership, the target membership, node health, zones and the learner rules of your system, then returns an exact step list where every configuration it passes through keeps quorum, plus a measure of how many node failures and how many whole zone failures each step can survive.

## Why I built it

I kept seeing the same failure in incident reviews: the migration plan itself was the outage. Someone replaced etcd hosts one for one, a zone had a short network partition during the window. A cluster that was healthy before and healthy after was unavailable for twenty minutes in the middle. Nobody did anything wrong step by step. The ordering simply passed through a configuration that could not survive one zone loss and nobody had checked.

The interesting part is that a safe order often exists but is not obvious. In the example below, three voters live in three zones and all three hosts must be replaced. Every hand written order dips to "survives 0 zones" at some point, because a fourth voter has to sit in one of the three zones. If you have one spare machine in a fourth zone, you can add it as a temporary witness, swap all three hosts underneath it and then remove it. The whole migration stays zone tolerant. I wanted a tool that finds tricks like that by itself instead of me remembering them at 2am.

## When to use it

- Replacing etcd members for a Kubernetes control plane, especially during host or instance type refreshes.
- Moving a Consul server cluster or a KRaft controller quorum between availability zones or regions.
- Growing a three voter cluster to five, or shrinking five to three, without passing through a fragile state.
- Planning around a member that is already down, where the safe first move is to remove the dead voter before touching anything else.
- As a CI gate on a migration runbook. Feed it the planned target and fail the pipeline when no order meets your zone and node tolerance floors.
- Before a change review, to show the difference between the hand written order and the safest order in plain numbers.

It is not a replacement for your system's own reconfiguration checks. etcd's strict reconfig check and similar guards still run. This tool decides the order so those guards never have to fire.

## How it works

The whole file is `QuorumChangePlanner.v`. The model is small and exact.

**State.** A configuration is a set of voters, a set of learners and one flag that says whether the original leader still has to hand over leadership. `encode` packs those into a single `u64` key (voters in the low 20 bits, learners in the next 20, the flag at bit 40). `key_voters`, `key_learners` and `key_pending` unpack it. That is why `max_nodes` is 20.

**Safety of a configuration.** `assess` computes quorum as `voters / 2 + 1`, counts voters that are up and returns a `Safety` value. `node_tol` is how many more voters can fail before quorum is lost. `zone_tol` is how many whole zones can fail: per zone counts are sorted largest first and zones are removed greedily, since the worst case for losing k zones is always the k largest. The two numbers fold into one ordered `score` as `zone_tol * zone_weight + node_tol`, so zone tolerance always dominates. A configuration without quorum gets `score_invalid`.

**Legal moves.** `check_move` is the single source of truth for what an operator can do from a state. It knows five operations listed in `op_names`: `add-learner`, `promote`, `add-voter`, `remove-voter` and `remove-learner`. It enforces `max_learners` and `max_voters`, refuses to add or promote a down node, refuses to remove the last voter and never removes a node the target wants to keep. When the original leader is removed, `pick_transfer` chooses the first healthy target voter in file order, the move costs an extra `transfer_seconds` and the step list shows a `transfer-leader` line. When learners are off, `add-voter` is evaluated twice: once with the new member counted as unavailable (the catch up window) and once after it has the log. The worse of the two counts.

**Search, phase one.** `widest_bottleneck` runs a widest path search with a binary heap (`heap_push`, `heap_pop`). It finds the best possible worst point across all orders: the highest score that the weakest configuration on the path can have. The starting state is excluded on purpose, since you cannot change where you start.

**Search, phase two.** `fastest_plan` runs Dijkstra again, restricted to moves that keep that best worst point. Its cost has three parts in strict priority. First is exposure, from `exposure`: for every step, the seconds spent in a configuration weaker than the target, multiplied by how much weaker, weighted by `exposure_weight`. Then wall clock time, weighted by `steps_weight`. Then step count. This is what makes the plan promote a new member and immediately remove the old one, instead of leaving a weak four voter state sitting around while unrelated learners catch up. Promotion time comes from `catchup_secs`, which is `data_gb` divided by `catchup_mb_per_s`, plus `step_seconds` for every action.

**Policy floors.** `search` first runs both phases using only moves where `meets` holds for `min_zone_tolerance` and `min_node_tolerance`. If no order can satisfy both floors it searches again without them and reports the safest plan that does exist, with a FAIL verdict. So a FAIL is a proof that no one change at a time order meets the floor from this starting point, not a weakness of the plan.

**Baselines.** `baseline_ops` builds the three orders people use by hand: add everything then remove, remove everything then add and one for one replacement. `simulate` replays each through the same `check_move`, so they hit the same learner limits, voter limits and leader rules. The report shows where each one bottoms out, gets blocked or loses quorum.

**When there is no plan.** If the cluster has no quorum at the start, or no order reaches the target, `diagnose` explains why: a target node that is down, a learner limit of zero or simply no path that keeps quorum. Input is parsed by `parse_cluster`, `parse_node` and `validate`, which reject unknown keys, duplicate nodes, a leader that is down or not a voter, targets above `max_voters` and learner roles on systems with learners off.

## Usage

Build with the V compiler:

```sh
v -prod -o quorum-change-planner QuorumChangePlanner.v
```

Describe the cluster in a plain text file. `ExampleCluster.conf` in this folder is the example used below:

```text
system etcd
learners on
max_voters 7
max_learners 1
leader old-a
data_gb 8
catchup_mb_per_s 100
step_seconds 30
transfer_seconds 10
min_zone_tolerance 1
min_node_tolerance 1

node old-a zone=eu-west-1a now=voter want=none
node old-b zone=eu-west-1b now=voter want=none
node old-c zone=eu-west-1c now=voter want=none
node new-a zone=eu-west-1a now=none  want=voter
node new-b zone=eu-west-1b now=none  want=voter
node new-c zone=eu-west-1c now=none  want=voter
node witness-d zone=eu-west-1d now=none want=none
```

Each node line takes `zone`, `status` (`up` or `down`), `now` and `want`. Roles are `voter`, `learner` or `none`. The names `nonvoter` and `observer` also mean learner. A node with `now=none want=none` is a spare the planner may use temporarily. Anything after `#` is a comment. Every setting except `leader` has a default.

Run it:

```sh
./quorum-change-planner ExampleCluster.conf
./quorum-change-planner --json ExampleCluster.conf
./quorum-change-planner --max-states 500000 ExampleCluster.conf
```

Text output for the example:

```text
QuorumChangePlanner 1.0.0  system etcd
voters 3 -> 3  zones 4  learners on  max_learners 1  max_voters 7
start: 3 of 3 voters up, quorum 2, survives 1 node, 1 zone

plan: 13 steps, about 11m38s, worst point survives 1 node, 1 zone
  #  action           node            zone            voters quorum avail nodes zones  elapsed
  1  add-learner      witness-d       eu-west-1d           3      2     3     1     1  0m30s
  2  promote          witness-d       eu-west-1d           4      3     4     1     1  2m22s
  3  remove-voter     old-c           eu-west-1c           3      2     3     1     1  2m52s
  4  add-learner      new-c           eu-west-1c           3      2     3     1     1  3m22s
  5  promote          new-c           eu-west-1c           4      3     4     1     1  5m14s
  6  remove-voter     old-b           eu-west-1b           3      2     3     1     1  5m44s
  7  add-learner      new-b           eu-west-1b           3      2     3     1     1  6m14s
  8  promote          new-b           eu-west-1b           4      3     4     1     1  8m06s
  9  add-learner      new-a           eu-west-1a           4      3     4     1     1  8m36s
 10  transfer-leader  new-b           eu-west-1b           4      3     4     1     1  8m46s
 11  remove-voter     old-a           eu-west-1a           3      2     3     1     1  9m16s
 12  promote          new-a           eu-west-1a           4      3     4     1     1  11m08s
 13  remove-voter     witness-d       eu-west-1d           3      2     3     1     1  11m38s

baselines (what an operator would do by hand):
  add then remove  9 steps, worst point survives 1 node, 0 zones at step 2 (promote new-a)
  remove then add  blocked at step 1 (remove-voter old-a): old-a leads and no healthy target voter is in the config to take over
  one for one      9 steps, worst point survives 1 node, 0 zones at step 2 (promote new-a)

policy: min_zone_tolerance 1, min_node_tolerance 1; plan holds at least 1 zones and 1 nodes: PASS
searched 284 configurations
```

The planner found the witness trick without being told: it promotes `witness-d` first, so every four voter state has one voter per zone, swaps the three hosts and removes the witness last. Delete the `witness-d` line and the verdict becomes FAIL with a worst point of 0 zones, because no order of single changes can avoid a doubled zone.

Exit codes are meant for CI: `0` the plan meets both floors, `1` a safe plan exists but breaks a floor, `2` no plan keeps quorum (or the cluster has no quorum now), `3` bad input or arguments. The `--json` output carries the same plan, every action with its `after` safety, `while_catching_up` safety for direct voter adds, the baselines and warnings.

## Notes

- The model assumes Raft style single member changes, where each change commits before the next starts. That matches etcd, Consul, KRaft controllers and hashicorp/raft. Systems that use joint consensus can do more in one step, so this plan is conservative for them.
- A promoted learner is assumed to be fully caught up, which is what etcd enforces before it allows promotion. Catch up time is estimated from data size and transfer rate. Treat the times as a schedule estimate, not a promise.
- Leadership transfer goes to the first healthy target voter in file order. Put your preferred leader first among the target voters.
- Nodes the target wants to keep are never removed, even temporarily. Spares are used freely and always removed by the end.
- The even voter count warning is there because four voters need three for quorum and still tolerate only one failure, the same as three voters.
- State space grows quickly with spares. `--max-states` (default 2,000,000) caps the search and the tool says so plainly if it is reached. Typical migrations of six to ten nodes search a few hundred configurations.
- This is a planner. It does not talk to your cluster. Read health and membership from `etcdctl member list`, `consul operator raft list-peers` or the KRaft describe quorum output, write the file and run the steps it prints.
