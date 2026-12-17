# Checkout Portability Auditor

A PowerShell script that reads the index of a git repository and lists every tracked path that will fail to check out, check out as something else or stop working after checkout on Windows, macOS or Linux. It catches case collisions, Windows reserved names, paths over MAX_PATH, broken symlinks, CRLF shell scripts and lost executable bits before a teammate on another operating system finds them for you.

**Language:** PowerShell | **Lines:** 1227 | **Added:** 2026-12-17

## What this solves

A git repository is a list of byte strings. A working tree is whatever the local file system and the local git config make of that list. Linux accepts almost anything, so most repositories are only ever proven to work on Linux. The failures show up later, on someone else's machine and they rarely name the real cause:

- `README.md` and `Readme.md` both exist. On Windows and macOS one of them silently wins and `git status` shows a modified file right after a fresh clone.
- Someone commits `aux.h` or `logs/nul.txt`. Every Windows clone stops with `error: invalid path`.
- A generated test fixture sits 240 characters deep. It works on a laptop in `C:\src` and fails on a CI runner whose workspace prefix is longer.
- `entrypoint.sh` is committed with LF, a Windows developer clones with `core.autocrlf=true`, builds a Docker image and the container dies with `exec format error` or `bad interpreter: /bin/sh^M`.
- `build.bat` is committed with LF. `cmd.exe` then jumps to the wrong label or reports that a label cannot be found, depending on where the 512 byte read boundary falls.
- `* text` in `.gitattributes` quietly runs line ending conversion over a PNG.
- A symlink points to `../Shared/config` while the directory is `shared`. It works on macOS and dangles on Linux.
- A script was committed from Windows, so its mode is `100644` and CI fails with `Permission denied`.

Git has partial guards for a few of these (`core.protectNTFS`, the case collision warning on clone) but they fire on the victim's machine at clone time, not on the author's machine at commit time. This script moves the check to the author and to CI, where the fix is one `git mv`.

## Why I built it

I work on Windows and most of my CI runs on Linux. I kept hitting the same class of bug from both sides. A repository that cloned fine on the runner refused to clone on my laptop or a script that ran fine for me broke inside a container because my checkout had CRLF. Each time the fix took a minute and the diagnosis took an hour, because the error message talks about a missing interpreter or an invalid path and never about the commit that introduced it.

The existing tools each cover a corner. There are pre-commit hooks for case conflicts, a separate one for mixed line endings and a few scripts for long paths. None of them looks at the effective `.gitattributes` result per file, none of them tells a real collision apart from a harmless directory spelling split and none of them handles Unicode normalization, which is the macOS version of the case problem. I wanted one pass over the index that knows all of these rules, explains which platform each one breaks and can be adopted in an old repository without fixing two hundred findings on day one.

PowerShell is the right language for it because the people who suffer most from this are on Windows, where PowerShell is already installed. The script is written for Windows PowerShell 5.1 and PowerShell 7, so it is meant to run on the Linux CI runner too.

## When to use it

- As a required CI check on pull requests, with `-ChangedSince origin/main` so only new problems fail the build.
- Once, on a repository that is about to gain its first Windows or macOS contributor.
- Before moving a repository to a different CI provider, where the workspace prefix and so the MAX_PATH budget changes.
- Before open sourcing a project that so far only ran on Linux.
- When a clone "shows modified files that nobody touched". The `PhantomDiff`, `CaseCollision` and `DecomposedPath` rules cover the three usual causes.
- When a container built on Windows fails to start and you suspect line endings.

It is not a linter for file contents and it does not look at history. It audits what a checkout of the current index would produce.

## How it works

The script never walks the disk to find files. `Read-Index` runs one command, `git ls-files -s --eol -z`, which gives the mode, the object id, the line ending class of the committed content and the resolved text attributes for every tracked path. Git has already evaluated every `.gitattributes` file and its precedence rules by then, so the script does not reimplement attribute matching and cannot disagree with git about it.

`Invoke-Git` starts git through `System.Diagnostics.Process` and not through the PowerShell pipeline. The pipeline decodes native output with the console code page and splits it on newlines, which corrupts both non ASCII names and names that contain a newline. The function reads stdout as UTF-8, drains stderr on a task so a full pipe cannot deadlock the read and sets `GIT_OPTIONAL_LOCKS=0` so the audit never takes the index lock. `ConvertTo-ProcessArgument` does the argument quoting by hand because Windows PowerShell 5.1 has no `ArgumentList`. Records are parsed with `$script:IndexLineRegex` and an unparsed record aborts the run with exit code 2. A guard that silently skips what it cannot read is worse than no guard.

Four passes then run over the entries.

`Test-PathShapes` checks each path and each distinct component once through `Test-ComponentShape`. It reports characters Windows rejects, components that end in a dot or a space and device names from `$script:ReservedNames`. The device check follows the real Win32 rule: the text before the first dot with trailing spaces removed, so `nul.txt` and `COM1.tar.gz` are both caught. Path length is measured in UTF-16 units against `-MaxPath`, using `-CheckoutRoot` as the prefix. A file may use `MaxPath - 1` characters and a directory keeps a further `$script:DirectoryPathReserve` of 12 back, which is the `CreateDirectory` limit that produces failures at 248 characters and confuses everyone. Components over `$script:MaxComponentBytes` are flagged for every platform. A U+FFFD in a decoded path means the stored bytes were not UTF-8, which APFS refuses outright.

`Test-Collisions` builds a table keyed by `Get-FoldKey`, which applies NFC, invariant upper casing and NFC again. Every file path and every directory prefix goes into the table. A key with more than one spelling is a collision and `Get-CollisionKind` works out why: case alone (Windows and macOS), Unicode normalization alone (macOS) or both. Two files or a file and a directory, that fold to one name are an error because data is lost on checkout. Two spellings of one directory such as `Src/` and `src/` are only a warning, since the directories merge and nothing is lost and the finding is reported once at the level where the spelling actually differs and not again for every child. All path comparisons are ordinal. PowerShell's `-eq` is case insensitive and culture aware and a culture aware comparison treats composed and decomposed forms as equal, which would hide exactly the bug being looked for.

`Test-Symlinks` reads the target of each mode `120000` entry with `git cat-file blob`. `Resolve-LinkTarget` resolves it against the link's directory as pure string work, so it gives the same answer on Windows where the link may not exist as a link at all. Absolute targets, targets that climb above the repository root and targets that are not tracked each get their own rule. A target that only matches a tracked path when case is ignored is `SymlinkCaseMismatch`, an error for Linux.

`Test-ContentRules` handles line endings and modes for regular files. A file counts as a script when its extension is in `$script:ShellExtensions`, its name is in `$script:ShellFileNames` or `Test-WorktreeShebang` finds `#!` in the first two bytes of the working tree copy. The rules encode how git really behaves: checkout never converts CRLF to LF, so a script with CRLF in the index is broken for everyone whatever the attributes say (`ScriptCrlfInIndex`). A script with LF in the index and no `eol=lf` is fine on Linux and broken on any Windows clone with `core.autocrlf=true` (`ScriptEolUnpinned`). A bare `text` attribute on content git classifies as `-text` means conversion will rewrite binary bytes (`BinaryForcedText`), while `text=auto` is safe and is not flagged. CRLF in the index under a forced `text` attribute is the file that shows as modified after every clone (`PhantomDiff`).

After the passes, `Select-ChangedFindings` applies the `-ChangedSince` scope. It keeps a finding when its path or any related path changed since the merge base, so adding `readme.md` next to an old `README.md` still fails the pull request. If a `.gitattributes` file itself changed, attribute driven rules are kept for the whole tree, because one edited line there can change the verdict for files the diff never touched. `Read-Baseline` and `Write-Baseline` handle suppression by a `Rule|path` fingerprint. A full audit also reports baseline entries that no longer match anything.

`Get-SortedFindings` orders the result by severity, rule, path and message with an ordinal comparer, so the report is identical on every machine. `Format-TextReport`, `Format-JsonReport` and `Format-GitHubReport` render it. `Format-Visible` escapes control characters, bidirectional overrides and zero width characters in every printed name, so a hostile file name cannot forge a report line or hide in one.

## Usage

Audit the repository in the current directory:

```powershell
pwsh ./CheckoutPortabilityAuditor.ps1
```

On Windows PowerShell 5.1:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\CheckoutPortabilityAuditor.ps1 -Repository C:\src\myrepo
```

Fail a pull request only on problems it introduces and print GitHub annotations:

```powershell
pwsh ./CheckoutPortabilityAuditor.ps1 -ChangedSince origin/main -Format GitHub -FailOn Warning
```

Adopt it in an old repository. Record what exists today, then gate on anything new:

```powershell
pwsh ./CheckoutPortabilityAuditor.ps1 -BaselinePath .checkout-baseline.json -UpdateBaseline
pwsh ./CheckoutPortabilityAuditor.ps1 -BaselinePath .checkout-baseline.json
```

Check the path budget for a specific runner layout, write JSON for another tool and ignore symlink notices:

```powershell
pwsh ./CheckoutPortabilityAuditor.ps1 -CheckoutRoot 'C:\agent\_work\12\s' -MaxPath 260 -Format Json -OutputPath audit.json -DisableRule SymlinkOnWindows
```

A project that never targets Windows:

```powershell
pwsh ./CheckoutPortabilityAuditor.ps1 -Platform MacOS, Linux
```

Parameters:

| Parameter | Default | Meaning |
|---|---|---|
| `-Repository` | current location | Any directory inside the work tree |
| `-Platform` | `Windows, MacOS, Linux` | Checkout targets you care about. Rules for other targets are skipped |
| `-CheckoutRoot` | `D:\a\<repo>\<repo>` | Windows directory the repository is cloned into, used for path length |
| `-MaxPath` | `260` | Windows path limit including the terminator |
| `-ChangedSince` | none | Ref to diff against. Only findings that touch changed paths are reported |
| `-BaselinePath` | none | JSON file of accepted findings |
| `-UpdateBaseline` | off | Write the baseline from the current findings and exit 0 |
| `-DisableRule` | none | Rule names to switch off |
| `-Format` | `Text` | `Text`, `Json` or `GitHub` |
| `-OutputPath` | none | Write the report to a file and print nothing |
| `-FailOn` | `Error` | Lowest severity that gives exit code 1. `None` never fails |
| `-MaxPerRule` | `25` | Paths listed per rule in the text report |
| `-GitPath` | `git` | Git executable to run |
| `-NoWorktreeSniff` | off | Do not read working tree files to look for a shebang |

Exit codes: `0` clean or below the `-FailOn` level, `1` findings at or above it, `2` usage or runtime error such as a missing repository, an unknown rule, a missing merge base or an unreadable baseline.

Rules, in the order the report sorts them:

| Rule | Severity | Breaks on |
|---|---|---|
| `BinaryForcedText` | Error | all |
| `CaseCollision` | Error | Windows, macOS |
| `ComponentTooLong` | Error | all |
| `IllegalCharacter` | Error | Windows |
| `NonUtf8Path` | Error | Windows, macOS |
| `NormalizationCollision` | Error | macOS |
| `PathTooLong` | Error | Windows |
| `ReservedName` | Error | Windows |
| `ScriptCrlfInIndex` | Error | macOS, Linux |
| `ScriptEolCrlfPinned` | Error | all |
| `SymlinkCaseMismatch` | Error | Linux |
| `TrailingDotOrSpace` | Error | Windows |
| `BatchLfEndings` | Warning | Windows |
| `DecomposedPath` | Warning | macOS |
| `DirectoryCaseSplit` | Warning | Windows, macOS |
| `PhantomDiff` | Warning | all |
| `ScriptEolUnpinned` | Warning | Windows |
| `ScriptNotExecutable` | Warning | macOS, Linux |
| `SymlinkAbsolute` | Warning | all |
| `SymlinkDangling` | Warning | all |
| `SymlinkEscapesRepo` | Warning | all |
| `MixedLineEndings` | Info | all |
| `SpuriousExecBit` | Info | macOS, Linux |
| `SymlinkOnWindows` | Info | Windows |

## Notes

- I wrote this entry in an environment that had git but no PowerShell runtime, so the script was reviewed line by line and its git plumbing was checked against real `git ls-files` output, but it was not executed end to end there. Run it once on a repository you know before you make it a required check and open an issue if anything disagrees with what git does on your machine.
- It audits the index, not a commit and not the disk. In CI that is the checked out commit. Locally it includes whatever you have staged, which is what you want from a pre-commit check.
- It needs a work tree. A bare repository has no index to read.
- `-ChangedSince` needs the merge base to be present. With a shallow CI clone, fetch enough history first or the script exits with code 2 and says so. It does not fall back to a full audit behind your back.
- Case folding uses .NET invariant upper casing. NTFS uses its own upcase table and APFS uses full Unicode case folding. The three agree on everything you will meet in practice, but a handful of exotic code points can differ, so treat a clean report as strong evidence and not as proof for scripts outside Latin, Greek and Cyrillic.
- Shebang detection reads two bytes from the working tree copy of extensionless files, executable files and files with a shell extension. With `-NoWorktreeSniff` or when the file is missing from disk, detection falls back to names and the report says how many files were affected.
- `ScriptEolUnpinned` is a warning by design. The committed content is correct. The risk is a Windows clone with `core.autocrlf=true` and one line in `.gitattributes` removes it for good.
- `SymlinkDangling` fires for links into generated or ignored directories, which are often intentional. Baseline those paths or disable the rule.
- The path length rule cannot know whether every machine sets `core.longpaths` and the `LongPathsEnabled` policy. If you control all of them, raise `-MaxPath`. If you publish the repository, keep 260.
- Submodule entries get the path rules only. Their contents belong to another repository and need their own audit.
- With unmerged index entries each conflicted path is audited once and a note says so.
- The baseline is keyed by rule and path. Renaming a file invalidates its suppression, which is the right outcome because a rename is the moment to fix it.
- Nothing is written to the repository and no git command that changes state is run.
