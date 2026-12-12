# Sudoers Escalation Path Auditor

A single file Perl tool that reads a real sudoers tree, follows every include and alias and tells you which accounts can actually reach root, including the ones that get there in two or three hops. It catches the pager escapes, writable scripts, environment leaks and negation blocklists that `visudo -c` happily accepts.

**Language:** Perl | **Lines:** 1585 | **Added:** 2026-12-12

## What this solves

`visudo -c` tells you a sudoers file parses. It does not tell you what the file means. A rule like `oncall ALL=(root) NOPASSWD: /usr/bin/journalctl -u app` looks narrow and safe in review. In practice journalctl opens `less`, `less` accepts `!sh` and the on call engineer now has a root shell without a password. The same thing happens with `systemctl status`, `git log`, `vim`, `man` and a long list of everyday tools.

Other gaps are harder to see because they live across lines or across files:

- A rule in `/etc/sudoers.d/ci` runs `/usr/bin/python3 /opt/deploy/release.py` as root. `/opt/deploy` is owned by the deploy user. Whoever can edit that script owns the box.
- `Defaults:%ci env_keep += "PYTHONPATH"` sits in one file while the CI rule sits in another. Together they hand root to anyone who can set an environment variable in a pipeline.
- `dev` can run `find` as `app`. `app` can run `cp` as root. Neither rule grants `dev` root on its own. The chain does.
- `helpdesk ALL=(ALL) ALL, !/bin/su` is meant to keep helpdesk out of a root shell. It does not, because `cp /bin/su /tmp/x` gets around any negated command.
- `(ALL, !root)` as a runas list was CVE-2019-14287 on older sudo. Even on a patched sudo it still lets the account become every other user, including ones that have their own sudo rights.

This tool is a sudoers security audit that works on the meaning of the rules. It parses the grammar the way sudo does, expands User_Alias, Runas_Alias, Host_Alias and Cmnd_Alias, applies Defaults in the same precedence order sudo uses, checks the filesystem behind every allowed path and then builds a graph of who can become whom. The output is a list of findings with file and line, plus a "who reaches root" table you can paste into an access review.

## Why I built it

Every Linux fleet I have worked on had the same story. sudoers started small, then cloud-init dropped a file into `sudoers.d`, a config management role dropped another, somebody added an on call alias during an incident and a CI runner got NOPASSWD for "just the deploy script". Nobody ever read all of it together. Privilege escalation checkers like linpeas will tell you after the fact that `sudo -l` shows something interesting, but they run as one user on one host and they pattern match on output text. I wanted something that reads the source of truth, runs in CI against the files in a config repo or a container image and fails the build before the rule ships.

I also wanted it to be honest about severity. Flagging `%admin ALL=(ALL) ALL` as critical is noise, because that rule is supposed to make admins root. What matters is the gap between what a rule looks like it grants and what it really grants. So the tool reports intended admin grants as info, reports NOPASSWD ALL as high and keeps critical for the narrow looking rule that turns out to be a root shell.

Perl was the obvious choice here. It is present on every Linux host and every base image that has sudo, the parsing is mostly careful string work and the whole tool uses only core modules: `Getopt::Long`, `File::Basename`, `File::Temp`, `Fcntl`, `JSON::PP` and `Sys::Hostname`. Nothing to install, nothing to pin.

## When to use it

- As a CI gate in the repository where Ansible, Puppet, Chef or Salt templates your sudoers files. Render them, run the auditor and fail on high.
- Against a container or VM image before you publish it, using `--root` on the unpacked filesystem, so ownership and writable directory checks run against the image and not the build machine.
- During an access review, to produce the "who reaches root" list with the exact rule and line behind every path.
- On a live host during incident response, to answer "could this compromised account have become root" in seconds.
- When you hand NOPASSWD sudo to an automation account, a CI runner or an AI coding agent sandbox. Those accounts run untrusted input by design, so every escape route matters.

It is not a replacement for central policy such as sudo LDAP or FreeIPA rules. It does not read them. It reads files.

## How it works

The pipeline is load, parse, expand, classify, chain and report.

**Loading.** `load_file` reads the main file, then follows `@include`, `#include`, `@includedir` and `#includedir` the way sudo does. Relative include paths resolve against the including file's directory, `%h` expands to the short hostname and `includedir` skips names that contain a dot or end in `~`, which is exactly why `README.txt` in `sudoers.d` is ignored by sudo. Cycles and depth past `MAX_INCLUDE_DEPTH` (128) are reported as SUDO015 rather than crashing. `read_logical_lines` joins backslash continuations and keeps the starting line number, so findings point at the line you would edit. `check_sudoers_perms` flags any sudoers file or include directory that a non root account can write.

**Parsing.** `strip_comment` removes comments but keeps `#1001` style uid principals, which naive parsers treat as comments. `tokenize` splits a line into words and the structural characters `, = : ( ) !` while honouring backslash escapes and quoted strings. It also special cases digest values after `sha256:` because base64 digests contain `=` and `/`. `parse_user_spec`, `parse_cmnd_list` and `parse_cmnd_spec` follow the sudoers grammar: user list, host list, `=`, then a command list where the runas spec and tags carry forward to later commands until something overrides them. That carry forward matters: in `NOPASSWD: /bin/true, PASSWD: /usr/bin/vi`, the vi entry needs a password and the tool reports it that way. Option specs such as `CWD=` and `TIMEOUT=` and digest lists are parsed and kept. `parse_defaults` handles all five Defaults forms (`Defaults`, `Defaults:user`, `Defaults@host`, `Defaults>runas`, `Defaults!cmnd`) with `=`, `+=`, `-=` and negation. A line that fails to parse becomes SUDO000 with the parser's reason. The run then exits 2 because sudo itself refuses to run with a broken file.

**Expansion.** `expand_names` and `expand_cmnds` resolve aliases recursively, flip polarity on negated aliases and stop at `MAX_ALIAS_DEPTH`. Undefined aliases and alias cycles become SUDO017. `effective_defaults` applies Defaults in sudo's order (global, host, user, runas, command) to produce the settings that really apply to one principal, one target and one command, including `env_keep`, `setenv`, `authenticate`, `noexec`, `intercept` and `runas_default`.

**Classification.** `classify` looks at each allowed command for each principal and target. `ALL` becomes SUDO001. A directory grant or a glob in the path becomes SUDO006. The `%RISKY` table, built with `_risk`, maps binary names to a class (shell, container, pkg, write, account, read) and a mode. Mode `always` covers editors, pagers and interactive prompts that escape whatever the arguments are. Mode `pager` covers tools like systemctl, journalctl and git. `%PAGER_CHECK` decides from the pinned arguments whether a pager opens at all, so `systemctl restart app` passes and `systemctl status app` does not, while `--no-pager` is respected. Mode `args` is dangerous only when the arguments are open or wildcarded, because in sudoers `*` matches spaces and slashes. Mode `interp` hands off to `interpreter_literal_issues`, which catches relative script paths, scripts under writable directories and the Python specific trap where `-m` or `-c` puts the caller's current directory first on `sys.path` (SUDO021), unless `-I` or `-P` is present. `lookup_risky` strips version suffixes so `python3.12` and `perl5.38` match. A NOEXEC tag or Defaults noexec lowers shell escapes by one level through `downgrade`, but never for interpreters, which can write files without calling exec.

**Filesystem checks.** `audit_path` walks every component of an allowed path, follows symlinks the way the kernel would (up to `MAX_SYMLINK_HOPS`) and uses `nonroot_writer` to report any file or directory owned by a non root account, world writable or group writable by a non root group. It understands that a root owned file inside a sticky directory like `/tmp` cannot be replaced, but a missing file there can be created. A writable binary becomes SUDO009, a missing binary in a writable location becomes SUDO010 and a `sha256:` digest pin downgrades the finding because sudo will refuse a swapped binary. With `--root` every path resolves inside the image, including absolute symlinks.

**Environment.** `analyze_defaults` reports `env_keep` entries that match `%DANGEROUS_ENV` (critical for loader and interpreter variables such as `LD_PRELOAD` and `PYTHONPATH`), `!env_reset`, `Defaults setenv`, `!authenticate`, negative or long `timestamp_timeout`, `timestamp_type=global`, `!use_pty`, `!sudoedit_checkdir`, `sudoedit_follow` and a missing global `secure_path`. A SETENV tag on a single command is SUDO008 at the rule itself.

**Chains.** `analyze_rules` turns every finding that grants code execution into an edge from principal to target. `analyze_reachability` runs a breadth first search from every user, using `/etc/group` and primary groups from `/etc/passwd` so `%deploy` rules apply to the members of deploy. It treats uid 0 aliases like `toor` as root. Paths of two or more hops become SUDO016. Grants already covered by an `ALL` grant with the same or weaker authentication are dropped to info, so one admin does not produce twenty duplicate findings.

**Versions.** `analyze_version` checks `--sudo-version` against `@KNOWN_CVES`: CVE-2021-3156, CVE-2019-14287, CVE-2023-22809, CVE-2025-32462 and CVE-2025-32463. A CVE that depends on a feature (runas exclusion, sudoedit, host specific rules) is critical only when the file uses that feature.

## Usage

Audit the live host:

```sh
sudo perl SudoersEscalationPathAuditor.pl
```

Audit an unpacked image, with version checks and JSON output for a pipeline:

```sh
perl SudoersEscalationPathAuditor.pl --root ./rootfs --sudo-version 1.9.15p5 --format json > sudo-audit.json
```

Audit rendered config management output with no filesystem checks, using the group file from the same repository:

```sh
perl SudoersEscalationPathAuditor.pl --no-fs --group-file build/etc/group --fail-on critical build/etc/sudoers
```

Only evaluate the rules that apply to one host in a shared sudoers file:

```sh
perl SudoersEscalationPathAuditor.pl --host web1.internal /etc/sudoers
```

Try it on the example in this folder, then run the built in tests:

```sh
perl SudoersEscalationPathAuditor.pl --no-fs ExampleSudoers.txt
perl SudoersEscalationPathAuditor.pl --self-test
```

All options:

| Option | Meaning |
|---|---|
| `-f`, `--file PATH` | sudoers file, default `/etc/sudoers`, `-` reads stdin |
| `-r`, `--root DIR` | resolve includes, passwd, group and file checks under DIR |
| `--host NAME` | only rules whose host list matches NAME |
| `--hostname NAME` | value for `%h` in include paths |
| `--passwd-file`, `--group-file` | identity databases for uid 0 and group membership |
| `--no-fs` | skip ownership and permission checks |
| `--sudo-version V` | check V against known CVEs, `auto` runs `sudo -V` |
| `--format text\|json` | output format |
| `--min-severity SEV` | hide lower text findings |
| `--fail-on SEV` | exit 1 at or above SEV, default high |
| `--ignore CODES` | drop codes such as `SUDO020,SUDO019` |

Exit codes are 0 for clean, 1 for findings at or above `--fail-on` and 2 for usage errors, unreadable input or a sudoers syntax error.

## Notes

- Group membership comes from files. Groups served by LDAP, SSSD or AD are invisible, so pass `--group-file` with a dump from `getent group` when that matters.
- Without `--host`, host restricted rules and `Defaults@host` lines are all treated as live. That is the safe reading for a shared sudoers file.
- The risky binary table is deliberately conservative and based on known shell escapes. An unknown binary with pinned arguments is trusted, but its path is still checked for write access.
- `git` with pinned arguments like `pull` is not flagged, yet git runs repository hooks. If the repository is writable by someone else, that is still a path to root.
- Netgroups, IP ranges and wildcard host names cannot be evaluated offline and are treated as matching.
- Findings are sorted by severity, then file and line, so the first screen is always the one to fix.
