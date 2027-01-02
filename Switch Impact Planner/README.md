# Switch Impact Planner

`nixos-rebuild switch` decides which systemd services to restart while it is already running on your server. This Nix library tells you before the deploy: which units restart, which ones stop and never come back, which changes are silently ignored and whether the switch will be refused.

**Language:** Nix | **Lines:** 1567 | **Added:** 2027-01-01

## What this solves

You bump nixpkgs, CI is green, you deploy. Postgres restarts in the middle of the day because one line in its pre start script changed. Everybody who runs NixOS in production has met some version of this. The build is reproducible, the restart is a surprise.

The official answer is `nixos-rebuild dry-activate`. It is useful but it has three limits. It runs on the target host, so you need the new system copied there first and you can't put it in a pull request. It prints a list and exits zero, so it can't block anything. Most importantly it only prints what the switch tool itself asks for, not what systemd does as a result.

That last one is where outages come from. Say `worker.service` has `Requires=postgresql.service` and somebody started it by hand last week. The switch stops Postgres, so systemd stops the worker too. Then the switch starts Postgres again and restarts the boot targets. Nothing wants the worker, so it stays down. The dry run never mentioned it.

Two more problems are quieter:

- **Changes the switch can't see.** The NixOS switch tool compares unit files with a general INI parser that treats everything after a space and a `;` or `#` as a comment. systemd does not. So if you edit `ExecStart=/bin/sh -c 'migrate ; serve --port 80'` after the semicolon, the tool sees two identical units and the old process keeps running. I checked this against the real parser, it is not a guess.
- **Changes that are skipped on purpose.** A unit with `restartIfChanged = false` keeps running the old version. A changed `.socket` unit is left alone with its old listener. Fine when you know about it, bad when the change was a security fix.

This library reports all of these from two snapshots of a system, as JSON for machines, Markdown for a pull request comment and a gate that fails CI.

## Why I built it

I wanted one question answered in code review: what will this NixOS deploy interrupt? `nvd` and `nix store diff-closures` tell you which packages changed. `nix-diff` tells you why a derivation changed. Neither says "nginx restarts, sshd restarts, the worker goes down and stays down".

The rules are all written down in the source of `switch-to-configuration-ng`, the Rust program in nixpkgs that does the switch. So I read it and wrote the same decisions in Nix, including the odd ones, then added the part systemd does afterwards. It uses only `builtins`, there is no nixpkgs import and no import from derivation in the planner.

## When to use it

- You deploy NixOS with `nixos-rebuild`, colmena, deploy-rs or your own scripts and want a restart preview in the pull request.
- You run a database, a queue or a model server where an unplanned restart costs real money, so you want CI to block it unless somebody signs off with a reason.
- You are planning a NixOS release upgrade and want to know how much of the host goes down and whether you need `boot` plus a reboot instead of `switch`.
- You run several replicas, like three etcd nodes and need deploy waves that never restart two of them together.
- A fix was deployed but the old behaviour is still there and you suspect the service never restarted.

It is not a replacement for a NixOS VM test. It tells you what will be interrupted, not whether the service works afterwards.

## How it works

**Snapshots.** There are two ways to describe a system and both sides of a comparison must use the same one. `plan` throws if you mix them.

1. `snapshotOf config` reads an evaluated NixOS configuration. No build needed, a small host takes a few seconds. It only knows the units the module system wrote, so units shipped inside packages are reported as a `blind-spot`.
2. `CaptureSwitchState.sh` reads a built toplevel or a running host and writes one text file, which `readCapture` loads. This sees every unit, drop-in, mask, alias and `.wants` link on disk. With `--live` it also records which units are running and which generation was booted. The script is read only. The file ends with an `@end` marker so a capture cut short by a dropped SSH session is rejected, not half read.

**Parsing.** `parseFile` keeps two versions of every value. `cooked` is what the switch tool compares, with inline comments cut and quotes handled its way. `raw` is what systemd runs. If the cooked values match and the raw ones don't, that is a `hidden-change`.

**Comparing.** `compareUnits` returns `equal`, `reload` or `restart`. A new `X-Reload-Triggers` means reload, a new `Description` means nothing, a changed `ExecStart` means restart and so on.

**Deciding.** `decide` applies the unit flags in the order the real tool does: `X-ReloadIfChanged`, `X-RestartIfChanged`, `RefuseManualStop`, `X-StopIfChanged`, then the socket activation rules. It handles template instances like `getty@tty1.service`, drop-ins, masked units and `X-StopOnRemoval`. `decideMounts` does the same for `/etc/fstab`. The raw output is `result.switchSets`, the same stop, start, restart, reload and skip sets the tool builds.

**Spreading.** This is the part the dry run doesn't have. Starting from the stopped units, `plan` follows `Requires=`, `Requisite=`, `BindsTo=`, `PartOf=`, `StopPropagatedFrom=`, `PropagatesStopTo=` and the mounts a unit needs through `RequiresMountsFor=`, `WorkingDirectory=` or `StateDirectory=`. Then it works out what gets started again, by walking the `Wants=` and `Requires=` tree from the restarted targets. Each unit ends with one effect:

| Effect | Meaning |
|---|---|
| `restart` | goes down and comes back |
| `stop` | removed from the new configuration |
| `stranded` | goes down and nothing starts it again |
| `on-demand` | goes down until its socket, timer or path unit fires |
| `reload` | reloads in place |
| `stale` | changed but keeps running the old version on purpose |
| `unapplied` | a socket change the switch does not act on |
| `hidden` | changed where the switch can't see it |
| `orphaned` | removed but left running |
| `daemon-reload` | slices and paths, applied without a restart |

**Liveness.** The switch only touches units that are running. If the snapshot has a live list, each unit is `active` or `inactive`. Without one, `liveness` infers it: `likely` if boot pulls the unit in, `possible` if it is started by a socket, a timer or a person. Findings about `possible` units drop one severity level, so an error becomes a warning. Set `failOnPossible = true` to turn that off.

**Explaining.** `explainChange` splits store paths out of each value, so you read `openssh-10.3p1 -> openssh-10.6p2` and not two hashes. `result.causes` groups them, which shows when one tzdata update is behind thirty restarts. Literal values are not printed unless you set `showValues = true`, because a unit file can hold something you don't want in a pull request comment.

**Policy.** `checkPolicy` merges your options over `defaultPolicy` and `defaultRules`. An unknown option or rule name throws, since a typo in a gate means the gate is off. For the same reason a `protected` pattern that matches no unit is an error.

**Fleets.** `planFleet` plans every host and packs them into waves, most constrained hosts first. `concurrency."etcd.service" = 1` means no wave interrupts etcd on more than one host. Hosts that fail their own policy go to `blocked` and get no wave.

## Usage

Compare a running host with a new build. This is the most accurate mode:

```bash
ssh web-1 'bash -s -- --live' < CaptureSwitchState.sh > old.capture
./CaptureSwitchState.sh ./result > new.capture

nix eval --impure --raw --expr '
  let planner = import ./SwitchImpactPlanner.nix;
  in (planner.plan {
    old = planner.readCapture ./old.capture;
    new = planner.readCapture ./new.capture;
  }).markdown'
```

Compare two revisions in CI without building anything:

```nix
# impact.nix
{ oldFlake, newFlake, host }:
let
  planner = import ./SwitchImpactPlanner.nix;
  snap = ref: planner.snapshotOf (builtins.getFlake ref).nixosConfigurations.${host}.config;
in
planner.plan {
  old = snap oldFlake;
  new = snap newFlake;
  policy = {
    protected = [ "postgresql.service" "vllm-*.service" ];
    maxInterruptions = 15;
    rules.stale = "error";
    waivers = [
      { rule = "stale"; unit = "nix-gc.service"; reason = "runs from a timer, picks up the change next time"; }
    ];
  };
}
```

```bash
args=(--impure -f impact.nix --argstr oldFlake "$BASE" --argstr newFlake "$HEAD" --argstr host web-1)
nix eval --raw "${args[@]}" markdown > comment.md   # never fails on findings
nix eval --raw "${args[@]}" json > impact.json
nix eval "${args[@]}" gate                          # exits non zero when blocked
```

Roll out a cluster without losing quorum:

```nix
planner.planFleet {
  hosts = {
    etcd-1 = { old = planner.readCapture ./etcd-1.old; new = planner.readCapture ./etcd-1.new; };
    etcd-2 = { old = planner.readCapture ./etcd-2.old; new = planner.readCapture ./etcd-2.new; };
    etcd-3 = { old = planner.readCapture ./etcd-3.old; new = planner.readCapture ./etcd-3.new; };
  };
  concurrency."etcd.service" = 1;
  maxHostsPerWave = 10;
}
# .result.waves, .result.blocked, .plans.etcd-1.markdown, .gate
```

If you can't SSH from CI, import `planner.module` in your NixOS configuration. Every generation then carries its own snapshot at `/etc/switch-impact/snapshot.json` and you load it with `planner.readSnapshot`, next to a `snapshotOf` of the new configuration. Add `activeUnits = builtins.readFile ./units.txt` to `plan` if you have the output of `systemctl list-units --all --plain --no-legend`.

Run the tests, 63 cases in about a second:

```bash
nix eval --raw -f SwitchImpactPlannerTest.nix
```

The report starts like this, from a real pair of NixOS 26.11 systems:

```text
## Switch impact: blocked

3 interrupted, 0 possibly running and hit, 1 reloaded, 0 left on the old version. Reboot needed for the full change.

- **error** `worker.service` stops and nothing starts it again because postgresql.service goes down (Requires=) (`stranded`)
- **warn** kernelParams changed, not in effect until a reboot (`reboot-required`)
```

## Notes

**How I checked it.** I pulled the decision functions out of the nixpkgs 26.11 Rust source, compiled them on their own and ran both versions over 3,000 random pairs of unit directories with drop-ins, masks, templates, sockets and broken looking values. All five sets matched in every case. The random testing also found a parser quirk I had missed, where a repeated key is counted more than once, and that is now copied too. I tested the stop and restart spreading for `Requires=`, `BindsTo=`, `PartOf=` and `Wants=` on a live systemd 262 user manager. The mount and socket paths come from reading the source and the docs, they are covered by the regression cases but not by a live run.

**Versions.** The rules follow the switch tool in NixOS 26.11. Older releases differ in small ways, for example in how a removed `ExecReload` is treated.

**What it does not cover.**

- User units. The newer switch tool also restarts units in user sessions, this only plans system units.
- Restarts requested by activation scripts through `/run/nixos/activation-restart-list`. Nixpkgs has deprecated that path.
- Runtime conditions such as `ConditionPathExists=`, failed starts and units written to `/run` by generators, apart from the ones that come from fstab.
- A service that exits by itself when the socket or database it talks to goes away without any declared dependency. If it matters, declare the dependency.

**Reboot baseline.** A live capture takes the kernel, initrd and kernel parameters from the booted generation, so a reboot that is already pending is reported too. Other snapshots compare the two configurations only.

**Oneshots.** `result.reruns` lists oneshot services without `RemainAfterExit` that boot targets want. These run again on every single switch, even when nothing changed. Make sure they can take it.

**The gate is lazy.** Reading `markdown` or `json` never throws because of findings. Only `gate` does, so you can always post the report and then fail the job.
