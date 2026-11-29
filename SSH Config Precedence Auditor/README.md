# SSH Config Precedence Auditor

Your `~/.ssh/config` follows a first value wins rule that almost nobody keeps in their head. This Tcl tool resolves any destination the way OpenSSH does and shows which file and line set every value. It also lists the lines that were silently ignored and audits the whole config for the mistakes that actually bite: agent forwarding on `Host *`, ProxyJump loops, dead overrides, vendor keywords that break Linux and control sockets that collide.

**Language:** Tcl | **Lines:** 2024 | **Added:** 2026-11-29

## What this solves

OpenSSH reads `ssh_config` top to bottom and keeps the first value it finds for each keyword. Most other config formats work the opposite way, so people write a `Host *` block of defaults at the top and put specific overrides further down. Every one of those overrides is dead. `ssh` gives no warning. You find out when a deploy logs in as the wrong user or a key you thought was scoped to one box gets offered everywhere.

`ssh -G host` prints the final values, but it does not say where any of them came from. It also stays quiet about the lines that lost. Once a config grows past a screen, with `Include conf.d/*.conf`, `Match` blocks, a final pass and settings from the command line, you can no longer reason about it by reading the file.

This tool answers three questions for any destination:

- What is the effective value of every keyword that got set? Which file, line and block set it?
- Which lines applied to this host but were ignored because an earlier line already won? Which line beat them?
- Which of those effective values are risky, broken or not portable?

It covers the problems I have actually hit or seen in other people's dotfiles:

- `User` or `IdentityFile` overrides placed under a `Host *` default that already claimed the value.
- `ForwardAgent yes` inside `Host *`, which hands your agent to root on every machine you touch.
- `Host *` with `ProxyJump bastion` and no `ProxyJump none` for the bastion, so ssh tries to reach the bastion through itself and keeps spawning copies of itself until something fails.
- `ProxyCommand` and `ProxyJump` in different blocks. They share one slot and whichever comes first wins, so the other is ignored.
- `UseKeychain yes` from a macOS setup copied onto Linux, where upstream OpenSSH refuses to start with "Bad configuration option". The same goes for the GSSAPI keywords that only Debian and Red Hat builds accept.
- `IgnoreUnknown` written below the keyword it was meant to cover. It only works for lines after it.
- `Host MyServer` with a capital letter. ssh lowercases the destination and then compares Host patterns case sensitively, so that block never matches. I confirmed this against OpenSSH 9.6.
- `ControlPath` without `%C`, so two destinations can share one master connection. A path too long for a unix socket on macOS.
- `StrictHostKeyChecking no`, `UserKnownHostsFile /dev/null` and legacy algorithms like `+ssh-rsa` or `diffie-hellman-group1-sha1` leaking from one old device to every host.
- Include loops, unknown `%` tokens that only fail at connect time, wrong flag values, ports out of range and a config file that ssh rejects because of its permissions.

## Why I built it

I maintain one SSH config that has to work on a Mac laptop, a Linux workstation and a few CI runners. It grew to a few hundred lines with includes per client. Twice in one month I lost an hour to a line that was simply never applied. Both times `ssh -G` told me the wrong value without telling me why. I wanted `ssh -G` with blame, the way `git blame` explains a file.

Every linter I found treats ssh_config like an INI file. They check keyword spelling and stop there. The real bugs are in precedence: which block matched, in which pass, before or after which include. So the core of this tool is an evaluator that copies the OpenSSH rules closely enough that its answers match `ssh -G` line for line. The test file runs a differential check against the real client whenever `ssh` is installed. On OpenSSH 9.6 every resolved field matched.

Tcl was the right fit. It ships on most Linux and macOS machines, it is one file with no packages and its `string match` is close to the glob ssh uses once you escape brackets.

## When to use it

- Before you commit a change to shared dotfiles, run `audit` to catch dead overrides and portability breaks.
- When ssh connects as the wrong user, on the wrong port or through the wrong jump host, run `resolve` on that destination and read the Ignored section.
- In CI for a team repo that ships an `ssh_config` for bastions and fleets, run `audit -format json -fail-on medium` as a gate.
- During a security review of developer machines, check for agent forwarding, disabled host key checking and legacy crypto that reach more hosts than intended.
- When moving a config from macOS to Linux or the other way round.

It reads files and prints. It never opens a connection, runs a `Match exec` command or does DNS. Anything it cannot know is written out as an assumption.

## How it works

**Parsing.** `loadFile` reads each file and hands every line to `parseLine`. Keywords are split from values the same way OpenSSH does it: whitespace, an optional single `=`, then more whitespace. So `Port=22`, `Port = 22` and `Port 22` all parse the same. `argvSplit` copies OpenSSH's `argv_split`: single and double quotes, quotes in the middle of a word, backslash escapes for quotes, backslash and space. A `#` at the start of a word ends the line. `ProxyCommand`, `LocalCommand`, `RemoteCommand` and `KnownHostsCommand` keep the raw rest of the line, as ssh does. Keywords go through `canonKeyword`, which also maps old aliases like `PubkeyAcceptedKeyTypes` onto the current name so they share a slot.

`validateDirective` checks argument counts, flag values against `pureFlags` and `enumValues`, numbers, ports and `%` tokens against `validTokens`. `HostName` only allows `%h` and `%%`. `parseMatch` checks each criterion against `matchCriteria`, handles `!` negation and rejects `all` mixed with other criteria. Each block also tracks the slots it has set, so a keyword written twice in one block is reported as `repeated-in-block`, because the second line can never win.

**Includes.** `expandInclude` anchors relative paths to `~/.ssh` for user configs and to the system config directory otherwise, even when the user config came from `-F`. That catches people out. Globs are sorted and missing matches are skipped silently like ssh does. A `~` in a system config Include is an error. Recursion stops at `maxIncludeDepth` (16, the `READCONF_MAX_DEPTH` value) and a file that includes itself is reported as `include-cycle`.

**Evaluation.** `evaluate` resolves one destination. It accepts an alias, `user@alias` or `ssh://user@alias:port`. Command line values from `-l`, `-p`, `-P` and `-o` are applied first because they win in ssh. Then `walk` runs through the user config and then the system config. `hostLineMatches` follows the `Host` rule exactly: any matching negated pattern kills the line, otherwise one positive match is enough. The comparison is case sensitive against the lowercased destination. `matchLineMatches` handles `host` (matched against the HostName after `%h` substitution), `originalhost`, `user`, `localuser`, `tagged`, `canonical` and `final`. For `exec`, `localnetwork` and the newer criteria it uses the value you pass with `-assume-exec` or `-assume-localnetwork` and records the assumption.

An `Include` inside a block that did not match is still parsed but nothing in it can match. OpenSSH calls this `SSHCONF_NEVERMATCH` and `walk` passes the same flag down. After an included file returns, the outer block state comes back, exactly as in `readconf.c`.

`applyDirective` stores the first value for each slot and records every later line as shadowed, with a pointer to the line that won. Keywords in `accumulate` (`IdentityFile`, `CertificateFile`, the three forward types and `SendEnv`) add to a list instead. `sharedSlot` puts `ProxyCommand` and `ProxyJump` into one slot. `SetEnv` is first line wins as a whole, which I confirmed against real ssh. Unknown keywords are checked with `ignoredUnknown` against the `IgnoreUnknown` value in force at that point, so a late `IgnoreUnknown` is caught.

If `CanonicalizeHostname` is on or any `Match final` or `Match canonical` was evaluated, a second pass runs. In that pass Host patterns match the new hostname, while values set in the first pass keep winning. Pass `-canonical` to say what DNS canonicalisation would return.

**Checks.** `checkHost` looks at the effective values. `scopeOf` classifies the block that set each one as global, wildcard or specific. The severity follows that: agent forwarding from a specific Host block is low, from `Host *` it is high. The ControlPath check expands tokens with `expandTokens`, counts `%C` as its fixed 40 characters and adds `socketTempSuffix` (17) for the temporary name ssh binds first. It compares the total against `socketPathMax` (103, macOS and BSD) and `socketPathMaxLinux` (107). `jumpCycle` follows ProxyJump the way ssh spawns it. The hop nearest the target goes through the earlier hops. The first hop uses its own config, so it can jump again. Any repeated name is a loop. `maxJumpDepth` caps the walk.

**Audit.** `cmdAudit` runs `discoverHosts`, which collects every literal alias from Host lines and from `Match host` or `originalhost`. It adds anything from `-hosts` plus a probe destination that stands for "some host you never listed". Every target is resolved. Findings for the same line are merged with the list of hosts they affect. A line that applied to at least one audited host but never won for any of them becomes `dead-directive`. That is medium when the line sits in a block for a specific host, because someone meant it. It is low when it is an unused default under a wildcard.

## Usage

```
tclsh SshConfigPrecedenceAuditor.tcl resolve db1
tclsh SshConfigPrecedenceAuditor.tcl resolve deploy@db1 -o ForwardAgent=no
tclsh SshConfigPrecedenceAuditor.tcl resolve web -P prod -assume-exec true
tclsh SshConfigPrecedenceAuditor.tcl audit
tclsh SshConfigPrecedenceAuditor.tcl audit -F ./team/ssh_config -hosts bastion,build01 -format json -fail-on medium
tclsh TestSshConfigPrecedenceAuditor.tcl
```

Output from `resolve db1` on a small config with a `Host *` default block at the top, trimmed to the interesting lines:

```
Destination  db1
Resolves to  ops@10.0.0.5 port 22  (1 pass)
Files read   ~/.ssh/config

Effective settings, in the order they were set
  User                       ops                 ~/.ssh/config:4   Host *
  ForwardAgent               yes                 ~/.ssh/config:5   Host *
  ProxyJump                  bastion             ~/.ssh/config:7   Host *
  HostName                   10.0.0.5            ~/.ssh/config:12  Host db1

Ignored, an earlier line already set the value
  ~/.ssh/config:11   User   postgres   lost to ~/.ssh/config:4

Findings
HIGH    ~/.ssh/config:5    agent-forwarding
        ForwardAgent yes from Host * reaches every host it covers, root on any of them can use your keys while you are connected
HIGH    ~/.ssh/config:7    proxy-jump-cycle
        bastion jumps through itself: ProxyJump from Host * also covers the jump host, ssh spawns itself until it fails
```

Options worth knowing:

- `-F FILE` reads that file instead of `~/.ssh/config`. Like ssh, it then skips the system config unless you also pass `-system`. `-F none` reads nothing.
- `-system FILE` sets the system config. The default is `/etc/ssh/ssh_config`. `none` skips it.
- `-home DIR` sets the home directory used for `~`, `%d` and relative Include paths. It is useful in CI or when auditing someone else's config.
- `-l`, `-p`, `-P` and `-o KEYWORD=VALUE` act like the ssh flags of the same name and win over the files.
- `-local-user`, `-canonical`, `-assume-exec` and `-assume-localnetwork` fill in what the tool cannot observe.
- `-probe NAME` renames the stand in for unlisted hosts. Use `-probe ""` to drop it.
- `-format json` prints one JSON object. Resolve output carries `effective`, `ignored`, `assumptions` and `findings`. Audit output carries `hosts` and `findings`. Every finding has severity, code, file, line, hosts, message and hint.
- `-fail-on high|medium|low|none` sets the exit threshold. Exit code 0 means clean, 1 means findings at or above the threshold and 2 means bad usage or an unreadable file.
- `-verbose` also prints info findings, such as an Include inside a block or an Include that matched nothing.

## Notes

- The precedence rules are checked against OpenSSH 9.6 by the differential section of `TestSshConfigPrecedenceAuditor.tcl`. It writes a config full of edge cases and compares user, hostname, port, proxy, compression and log level with `ssh -G` for eight destinations. If your ssh is a different version, run the tests to see if anything moved.
- Nothing gets executed. `Match exec` is never run. The result you pass with `-assume-exec` is used for every exec line and printed under Assumptions.
- No DNS lookups happen. Canonicalisation only changes the hostname when you pass `-canonical`.
- Token expansion in ControlPath length checks is an estimate. `%l` and `%L` use this machine's hostname and `%i` uses a four digit uid.
- The keyword list follows the ssh_config man page for 9.x and 10.x. A keyword newer than that list shows up as unknown. Add it to `keywords` at the top of the file.
- `Host` patterns from `discoverHosts` are only literal names. A block like `Host *.prod` is exercised through the probe and through any names you add with `-hosts`.
- Tcl 8.6 or later is the only requirement. Run it with `tclsh` and it needs no packages, no network and no root.
