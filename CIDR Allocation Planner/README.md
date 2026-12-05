# CIDR Allocation Planner

A single file Nim CLI that audits an IPv4 and IPv6 address plan for overlapping CIDR blocks, then carves new subnets out of your pools without ever moving anything that already exists. One plain text inventory in, a conflict report plus a deterministic allocation plan out.

**Language:** Nim | **Lines:** 996 | **Added:** 2026-12-05

## What this solves

Every company that runs more than a couple of VPCs ends up with an IP address management problem that nobody owns. The address plan lives in a spreadsheet, a wiki page or the head of whoever set up the first VPC. Then a new team asks for a /16, someone picks one that looks free. Three months later VPC peering fails because the new range overlaps a staging network in another account. Or the new Kubernetes cluster collides with the Docker bridge on every laptop. Or the VPN pushes a route that swallows a subnet in GCP.

Overlapping CIDR ranges are cheap to prevent and very expensive to fix. You cannot renumber a running VPC. You end up with NAT between your own networks, which is the kind of thing that lives forever.

CIDR Allocation Planner gives you three things in one pass:

1. An audit of the plan you already have. It finds duplicate ranges, blocks that overlap a sibling, blocks that sit outside the pool they claim, used blocks that overlap reserved ranges and pools that are entirely covered by a reservation.
2. A plan for new requests. You ask for `/20` or `hosts=400` inside a named pool. It picks a free block using best fit, so small requests fill holes and large contiguous ranges stay available for later.
3. A capacity report per pool: utilization, free address count, largest free block, external fragmentation and how many more blocks of a given size still fit.

It handles IPv4 and IPv6 with real 128 bit arithmetic, including IPv4 mapped addresses and RFC 5952 output formatting. It runs offline, needs nothing beyond the Nim standard library and finishes a 5,000 line inventory in under a tenth of a second.

If you searched for a VPC CIDR planner, subnet calculator for multiple VPCs, overlapping CIDR checker, IPAM CLI, free subnet finder, AWS VPC IP address planning or IPv6 subnet allocation tool, this is that tool in one binary.

## Why I built it

I kept seeing the same failure. Terraform will happily create a VPC with a CIDR that overlaps another VPC, because Terraform only knows about the resources in its own state. Cloud consoles only check overlaps inside one VPC. AWS IPAM and the paid IPAM products solve this, but they want to own your whole network inventory, they cost money per address and they do not help the platform team that has three clouds, an on prem datacenter and a VPN all in one plan.

What I wanted was boring and strict: a text file in git that describes every pool and every allocation, a CI step that fails when two of them overlap and a command that tells me exactly which /20 to use next so I can paste it into a pull request. The file is the source of truth, reviews happen in pull requests and the tool never mutates anything. It only reads the file and prints a plan.

The other thing I wanted was determinism. Given the same inventory, the plan must be byte for byte identical on every machine, otherwise two engineers running it on the same branch get different answers and the review turns into an argument. Every sort in the code has a full tie break for that reason.

I wrote it in Nim because the output is one small static binary that starts instantly in a CI container. The language also makes the 128 bit unsigned arithmetic for IPv6 easy to write without a bignum library.

## When to use it

- You keep network allocations in a repo and want CI to block a pull request that introduces an overlap.
- You are about to create a new VPC, VNet or subnet and want the next free block that will not collide with anything, including on prem ranges.
- You run multi cloud or hybrid networking where AWS, Azure, GCP and a datacenter all share one RFC 1918 space.
- You are planning VPC peering, Transit Gateway or a mesh VPN and need proof that the ranges are disjoint.
- You are rolling out IPv6 and want /48 or /64 assignments handed out in order.
- You want an honest answer to "how many more /24 subnets fit in this VPC" before you promise one to a team.

It is not a DHCP server and it does not talk to cloud APIs. It plans address space. Export your existing ranges into the inventory format and let it check them.

## How it works

The whole program is one file, `CidrAllocationPlanner.nim`. The pipeline in `main` is parse, resolve parents, audit, plan, report.

**Addresses.** Every address is a `U128` (two `uint64` halves). IPv4 lives in the low 32 bits of the same type, so one code path handles both families. `pow2`, `lowMask`, `ctz`, `satAdd` and `divmod10` provide the arithmetic the planner needs, including decimal printing of IPv6 address counts that do not fit in 64 bits. A block is a `Blk` with `bits` (32 or 128), `start` and `prefix`. Because two CIDR blocks can only be nested or disjoint, `overlaps` is just `contains` in either direction.

**Parsing.** `parseV4` rejects octets with leading zeros, since `010` means octal to some parsers and decimal to others. `parseV6` and `parseV6Groups` handle `::` compression, a trailing dotted IPv4 part and reject zone IDs like `%eth0`. `parseCidr` refuses blocks with host bits set and suggests the canonical form, so `10.0.0.1/8` becomes an error that says "Did you mean 10.0.0.0/8". With `--normalize` it accepts and masks them with a warning. `fmtV6` prints addresses the way RFC 5952 says to, including the `::ffff:10.0.0.0` form for mapped addresses.

**Inventory.** `parseLine` reads four kinds of line: `pool`, `used`, `reserve` and `request`. All parse errors are collected with line numbers before anything else runs. A parse error exits with code 64 before any planning happens. Pool, used and reserve names share one namespace. Requests have their own, which matters for idempotency (see below).

**Hierarchy.** `resolveParents` gives every pool and used block a parent pool. An explicit `in=POOL` is validated by `explicitParent`: the pool must exist, be a pool, use the same address family and actually contain the block. Without `in=`, `inferParent` picks the smallest pool that contains the block. A pool never infers an identical pool as its parent, so two equal pools do not point at each other. A loop of explicit `in=` references is reported as a `cycle` conflict and broken.

**Audit.** `checkSiblings` groups blocks by parent, sorts each group by start address and sweeps once. Since blocks are nested or disjoint, any overlap shows up against the widest open block, so the check is O(n log n) per group. It reports `duplicate`, `overlap` and `nested-in-used`. That last one catches the common mistake of recording a VPC as `used` and then listing its subnets. It tells you to declare the VPC as a pool. Top level pools marked `isolated` may overlap each other, which models separate routing domains such as lab environments that never peer. `checkReserves` flags a used block that overlaps a reserve as a conflict, or a warning when the reserve is `soft`. It also warns when a pool is entirely covered by a reservation.

**Free space.** `computeFree` builds the free list for a pool. It collects everything that occupies the pool (children, other overlapping used blocks, reserves and blocks already planned in this run), merges them in address order and turns each gap into maximal aligned CIDR blocks with `rangeToBlocks`. Ancestors of the pool are skipped, so a VPC does not count its own parent as occupying it. Blocks under a different `isolated` root are skipped through `separateDomains`. On a conflicted inventory the planner stays conservative: anything that physically overlaps is treated as taken, so a new block never lands on top of a known one even when the plan itself is broken.

**Placement.** `plan` expands `count=K` into `name-1` to `name-K`, converts `hosts=N` with `prefixForHosts` and sorts instances largest block first, then by input order. Placing big blocks first is the classic way to keep fragmentation down. `pick` chooses the free block: with the default `bestfit` strategy it takes the smallest free block that fits and breaks ties by lowest address, with `lowest` it takes the lowest address that fits. The chosen block is split buddy style, so the remainder goes back into the free list as aligned halves. If another pool overlaps the new block, its cached free list is dropped so it sees the change.

**Idempotency.** Before placing a request instance, `plan` checks whether a pool or used line with that exact name already exists. If it does, has the same prefix and sits in the same pool, the request counts as satisfied and appears under "Already allocated". If the existing block differs, you get a `request-mismatch` conflict. This means you can append the `--emit` output to the inventory, commit it, rerun and get an empty plan. Existing allocations are never moved.

**Cloud rules.** `reservedPerSubnet` knows that AWS and Azure keep 5 IPv4 addresses per subnet, GCP keeps 4 and a plain network keeps 2 (except /31 and /32, per RFC 3021). `cloudPrefixWarning` warns when a request falls outside what the provider accepts, such as AWS only taking IPv4 blocks from /16 to /28.

**Reports.** `buildReports` computes per pool size, free count, largest free block, fragmentation as one minus largest free over total free and the `--capacity` counts. `renderText`, `renderJson` and `renderEmit` produce the three output modes.

## Usage

Build it once with the Nim compiler, version 1.6 or newer:

```bash
nim c -d:release -o:cidr-plan CidrAllocationPlanner.nim
```

Write an inventory. Comments start with `#`.

```text
# pools
pool corp-v4      10.0.0.0/8
pool vpc-prod     10.20.0.0/16 in=corp-v4
pool vpc-stage    10.30.0.0/16 in=corp-v4
pool corp-v6      2001:db8::/32

# what already exists
used prod-public  10.20.0.0/24  in=vpc-prod
used prod-app     10.20.4.0/22  in=vpc-prod
used stage-app    10.30.0.0/20  in=vpc-stage
used old-vpn      10.30.8.0/24
used prod-v6      2001:db8:100::/48

# never hand these out
reserve datacenter 10.128.0.0/9

# what we need
request prod-db   hosts=400 in=vpc-prod count=2
request analytics /16 in=corp-v4
request edge-v6   /48 in=corp-v6 count=2
```

Run it:

```bash
./cidr-plan --cloud=aws --capacity=24,20 network.txt
```

Real output for that file:

```text
CIDR Allocation Planner 1.0.0: 4 pools, 5 used, 1 reserved, 3 requests (strategy bestfit, cloud aws)

Conflicts (1)
  line 11   nested-in-used    used old-vpn 10.30.8.0/24 sits inside used stage-app 10.30.0.0/20 (both in pool vpc-stage). If stage-app is subdivided, declare it as a pool

Plan (5 new)
  analytics               10.21.0.0/16           in corp-v4  (carved from free 10.21.0.0/16)
  prod-db-1               10.20.2.0/23           in vpc-prod  (carved from free 10.20.2.0/23)
  prod-db-2               10.20.8.0/23           in vpc-prod  (carved from free 10.20.8.0/21)
  edge-v6-1               2001:db8:101::/48      in corp-v6  (carved from free 2001:db8:101::/48)
  edge-v6-2               2001:db8:102::/48      in corp-v6  (carved from free 2001:db8:102::/47)

Pools after plan
  corp-v4             10.0.0.0/8             used  51.2%  free 8192000 addrs in 8 blocks, largest /10, fragmentation 48.8%
                                            still fits: 32000 x /24, 2000 x /20
  vpc-prod            10.20.0.0/16           used   3.5%  free 63232 addrs in 7 blocks, largest /17, fragmentation 48.2%
                                            still fits: 247 x /24, 15 x /20
  ...
```

Notice `prod-db-1` went into the /23 hole between `prod-public` and `prod-app`. That is best fit doing its job: the big free /17 stays whole.

Freeze the plan by appending it to the inventory, then rerun. The second run prints every request under "Already allocated" and plans nothing new.

```bash
./cidr-plan --cloud=aws --emit network.txt >> network.txt
./cidr-plan --cloud=aws network.txt
```

For CI, use the exit code or the JSON report:

```bash
./cidr-plan --json network.txt > cidr-report.json
```

All options:

| Option | Meaning |
|---|---|
| `--json` | Machine readable report with `parseErrors`, `conflicts`, `warnings`, `plan`, `satisfied`, `unplaceable` and `pools` |
| `--emit` | Print only the new `used` lines, ready to append. Conflicts go to stderr |
| `--strategy=bestfit` or `--strategy=lowest` | How a free block is chosen |
| `--cloud=none`, `aws`, `azure` or `gcp` | Reserved addresses per subnet for `hosts=` and provider size warnings |
| `--capacity=24,20,64` | How many blocks of each prefix still fit per pool |
| `--warn-util=PCT` | Warn when a pool ends above this percentage, default 90 |
| `--well-known` | Add soft reserves for the Docker bridge and default pools, Kubernetes service range, Flannel pod range, CGNAT and link local |
| `--normalize` | Accept CIDRs with host bits set, masked, with a warning |

Inventory line reference:

```text
pool    NAME CIDR [in=POOL] [isolated]
used    NAME CIDR [in=POOL]
reserve NAME CIDR [soft]
request NAME /PREFIX|hosts=N in=POOL [count=K]
```

Exit codes: 0 clean, 1 conflicts, 2 unplaceable requests, 3 both, 64 usage or parse error, 66 cannot read the inventory.

## Notes

- The planner never moves an existing block. If a request cannot be placed it lands under "Unplaceable" with the reason, for example the largest free block left in the pool.
- Adding a new request can change where other new requests land, because larger blocks are placed first. Run `--emit` and commit the result to lock assignments in.
- IPv6 pools must be /1 or longer. `::/0` is rejected on purpose, since it is never a real allocation pool and its size does not fit in 128 bits.
- The `--well-known` reserves are soft. They keep the planner away from ranges like `172.17.0.0/16` and `10.96.0.0/12` but only warn, never fail, when an existing block overlaps them. If you really run on those ranges, that is your call.
- Cloud rules cover the per subnet reservations and size limits that bite most often. They are not a full model of every provider quota.
- Parent inference is quadratic in the number of entries. That is fine for tens of thousands of lines, which covers every real address plan I have seen.
- Fragmentation is measured against the largest free aligned block, so a pool with one used /24 at the front already shows around 50 percent. That is the honest number: you can no longer fit a block half the size of the pool.
