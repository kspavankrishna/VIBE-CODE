# ELF Symbol Version Gate

`version GLIBC_2.34 not found` shows up after the deploy, on the one customer box running an older distro. This D command line tool reads the same ELF tables the Linux dynamic loader reads, tells you which symbols pull in which glibc or libstdc++ version and fails CI before a binary, Python wheel or shared library goes out with a floor that is too new.

**Language:** D | **Lines:** 1871 | **Added:** 2026-12-11

## What this solves

Every Linux binary that links against glibc carries a list of versioned requirements. When you build on Ubuntu 24.04 and call `pthread_create`, the binary does not just ask for `pthread_create`. It asks for `pthread_create@GLIBC_2.34`, because that is the version the newer glibc exports. Ship that binary to RHEL 8 or Amazon Linux 2 and the loader stops before `main` with a message like `version GLIBC_2.34 not found (required by ./app)`. Nothing in the compiler or the linker warns you. The build was green.

The same thing happens with C++. A shared library built with GCC 13 asks for `GLIBCXX_3.4.32` and refuses to load on a host with an older `libstdc++.so.6`. It happens to Python wheels that claim `manylinux_2_28` but were built in the wrong container. It happens to Node native addons, Rust `cdylib` plugins, CUDA extensions, JNI libraries inside a jar and Android `.so` files inside an apk.

The usual answers are partial. `objdump -T | grep GLIBC` gives you a list of strings with no ceiling, no attribution and no exit code. `ldd` runs the loader, which means it needs the target system and executes code from the file. `auditwheel` is good but it is Python only, wants a Python environment and only knows wheels. None of them answer the second question teams actually ask on release day: did this new version of our library remove or change a symbol that existing users depend on?

ELF Symbol Version Gate does both jobs in one static binary with no dependencies:

1. `check` reads every ELF file in a set of paths, directories or zip archives and compares each version requirement against a ceiling, either a named profile such as `manylinux_2_28` or `rhel8` or your own `--max GLIBC=2.28` rules. It reports the exact symbols behind each requirement and exits non zero on a violation.
2. `diff` compares the exported dynamic symbols of an old and a new build and flags removed symbols, function to object changes, data symbols that changed size, weakened bindings and raised version floors.

## Why I built it

I kept hitting the same failure across very different projects. A Python package with a compiled extension worked in CI and broke for users on older enterprise Linux. A Go service with cgo worked in the dev container and failed in the slim production image. A vendored C library got a minor bump and a symbol quietly disappeared, which nobody noticed until a downstream binary failed to start.

Each time the debugging went the same way: run `readelf --dyn-syms`, grep for version strings, read the highest one, then guess which call pulled it in. The information is all in the file. It just needed a tool that reads it the way the loader does, attributes each requirement to real symbols and turns the answer into an exit code.

I wrote it in D because the problem is mostly careful binary parsing plus some reporting. D gives me bounds checked slices, memory mapped files, a zip reader and JSON in the standard library. The output is one native executable you can drop into any CI runner, including the minimal containers where these problems actually show up.

## When to use it

Use it in the release job for anything that ships native code to machines you do not control:

- Python wheels with C, C++, Rust or Cython extensions, before uploading to a package index. Point it at the `.whl` file directly.
- Native Node addons, JNI libraries inside jars and `.so` files inside Android apks or aars.
- Self contained CLI tools and agents built in a newer container but meant to run on older servers.
- Shared libraries with external consumers, where `diff` against the previous release catches ABI breaks before a user does.
- Base image upgrades. Run `diff` on the old and new build output to see whether the toolchain bump raised your glibc or libstdc++ floor.

It is not a replacement for running your test suite on the oldest supported distro. It answers the loader question early and cheaply, so that test run stops being the first place you find out.

## How it works

**Parsing like the loader.** `parseElf` reads the ELF header through the `Bytes` struct, where every read goes through `need` and is bounds checked against the file size. Corrupt or truncated files raise `ElfError` instead of reading past the buffer. It handles ELF32 and ELF64, little and big endian and the extended numbering case where `e_phnum` is `PnXnum` and the real count lives in section header 0.

The important choice is that it walks program headers and `PT_DYNAMIC`, not section headers. The dynamic loader never looks at section headers and strip tools are free to remove or mangle them. Addresses from the dynamic table are turned into file offsets by the nested `resolve` function, which maps through the `PT_LOAD` segments and only falls back to section addresses when that fails.

**Sizing the symbol table.** The dynamic table tells you where `.dynsym` starts but not how long it is. The nested `countSymbols` function uses a matching `SHT_DYNSYM` section when it exists, otherwise walks `DT_GNU_HASH` (find the highest bucket, then follow the chain until the end bit) and finally falls back to `nchain` from `DT_HASH`. `MaxSymbols` caps the walk so a hostile hash table cannot spin forever.

**Version requirements and attribution.** The verneed records (`DtVerneed`) list each required version per library, for example `GLIBC_2.34` from `libc.so.6`. Each vernaux entry has an index. `DT_VERSYM` gives every dynamic symbol an index into the same space. Undefined symbols are matched back to their requirement, so the report says `GLIBC_2.34 from libc.so.6: 3 symbols: pthread_create, __libc_start_main, dlopen` instead of just the version string. `--symbols` controls how many names are kept per requirement.

Two loader details matter here. First, glibc checks every vernaux record when it loads the object, whether or not any symbol references it. A requirement with zero references still fails. The report says so plainly. Second, glibc compares the stored hash before the name. `elfHash` recomputes the SysV hash of each version name and a mismatch is reported as `hash-mismatch`, because that requirement can never be satisfied. Records marked with `VerFlagWeak` only make the loader warn, so they are reported as warnings instead of violations.

**Version comparison.** `parseTag` splits a version name at its last underscore, so `GLIBC_2.2.5` becomes namespace `GLIBC` with parts `2.2.5`, `CXXABI_TM_1` becomes namespace `CXXABI_TM` and `GLIBC_PRIVATE` is recognised as non numeric. `compareTags` compares the parts numerically with missing parts treated as zero, so `2.17` and `2.17.0` are equal and `3.4.9` sorts below `3.4.10`.

**Policy.** `buildPolicy` starts from an entry in `Profiles` and applies `--max NS=VERSION` overrides. The profiles cover the manylinux tags plus RHEL, Amazon Linux, Debian and Ubuntu releases, each with a GLIBC ceiling and the GLIBCXX version of the system libstdc++. Any namespace can be gated with `--max`, including `CXXABI`, `GCC`, `OPENSSL` or your own library's version script. `--allow-needed` adds an allowlist for `DT_NEEDED` entries.

**Bundled libraries.** Wheels and app bundles often ship their own copy of a library. `runCheck` records the SONAME and defined versions of every scanned file. When a requirement is satisfied by a bundled file it is marked `bundled` and left out of the floor. If the requiring file has no RUNPATH or RPATH, it adds a `bundled-no-runpath` warning, because the loader may pick the system copy anyway.

**Floors.** `floorOf` computes the highest numeric requirement per namespace for each file. `runCheck` merges those into a global floor and names the library and file that set it, which is the line you want in a release note.

**Inputs.** The `Collector` class takes files, directories and zip archives. Directories are walked in sorted order with symlinks skipped, so versioned library symlinks are not counted twice. Plain files are memory mapped. Zip based archives are opened in place and every member that starts with the ELF magic is parsed, so a wheel, jar or apk works without unpacking. `DefaultMaxBytes` (4 GiB) and `--max-bytes` stop a declared expanded size from turning into a memory blowup.

**ABI diff.** `diffPair` builds a key of `name@version` for every exported symbol, which is what old binaries actually bind to. A missing key is `symbol-removed`. A move between function, object and TLS is `type-changed`. A data or TLS symbol whose size changed is `size-changed`, because executables with a copy relocation reserved the old size. GLOBAL to WEAK and objects becoming PROTECTED are warnings. If the SONAME changed, the break findings drop to info, since a SONAME bump is the correct way to break. `runDiff` pairs files by SONAME first, then by relative path. Single files are paired directly so `libfoo.so.1.2` and `libfoo.so.1.3` compare without renaming.

**Reporting.** Text output groups findings by file and code. `printFindings` caps each group at `DefaultFindingLines` so a library that lost thousands of symbols does not bury the rest. `--json` prints everything, with a `schema` field of `elf-symbol-version-gate/1`, for dashboards and bots.

## Usage

Build with any D compiler:

```sh
ldc2 -O -release ElfSymbolVersionGate.d
# or
dmd -O -release ElfSymbolVersionGate.d
```

See the built in profiles:

```sh
./ElfSymbolVersionGate profiles
```

Gate a wheel against manylinux_2_28 before upload:

```sh
./ElfSymbolVersionGate check --profile manylinux_2_28 dist/mypkg-1.4.0-cp312-cp312-manylinux_2_28_x86_64.whl
```

Gate a build directory with custom ceilings and a needed library allowlist:

```sh
./ElfSymbolVersionGate check \
  --max GLIBC=2.31 --max GLIBCXX=3.4.28 --max CXXABI=1.3.12 \
  --allow-needed 'libc.so.*' --allow-needed 'libm.so.*' \
  --allow-needed 'libstdc++.so.*' --allow-needed 'libgcc_s.so.*' \
  build/out/
```

Just find out what your floor is, with no policy:

```sh
./ElfSymbolVersionGate check ./myapp
```

Compare two releases of a shared library or two wheel builds:

```sh
./ElfSymbolVersionGate diff libfoo.so.1.2.0 libfoo.so.1.3.0
./ElfSymbolVersionGate diff --fail-on-floor-raise old/mypkg.whl new/mypkg.whl
```

Machine readable output for CI annotations:

```sh
./ElfSymbolVersionGate check --profile rhel8 --json --symbols 0 build/ > elf-gate.json
```

Exit codes: `0` pass, `1` the gate failed, `2` usage or input error. `--strict` makes warnings fail the gate too.

A short example of the text report:

```
dist/mypkg.whl!mypkg/_core.cpython-312-x86_64-linux-gnu.so
  x86_64, ELF64 little endian, shared object
  needed libstdc++.so.6 libm.so.6 libc.so.6
    ok       libc.so.6              GLIBC_2.17               9 symbols: ...
    over     libc.so.6              GLIBC_2.34               2 symbols: pthread_create, dlopen
    over     libstdc++.so.6         GLIBCXX_3.4.30           1 symbol: _ZSt28__throw_bad_array_new_lengthv
  floor GLIBC 2.34, GLIBCXX 3.4.30
```

C++ names are printed in their mangled form. Pipe the JSON through `c++filt` if you want them readable.

## Notes

- The profile numbers are the glibc version of each distro plus the GLIBCXX version of its system libstdc++. If your target installs a newer libstdc++ from a toolset, override with `--max GLIBCXX=...`.
- musl linked files are detected through `PT_INTERP` or a `libc.musl` dependency. Under any policy with a GLIBC ceiling they are a `musl-under-glibc` violation, since version numbers cannot save them.
- A file that cannot be parsed is a violation in `check`. A gate that silently skips broken input is not a gate.
- Static binaries are reported as info and pass. The tool does not look inside them for statically linked glibc, which has its own problems with NSS and `dlopen`.
- Wheels are memory mapped, but each archive member is inflated into memory before parsing. Very large members are skipped above `--max-bytes`.
- `diff` only sees the dynamic symbol table. It cannot catch a struct layout change behind an unchanged function signature. Pair it with header based ABI tools if you need that level.
- Unversioned exports that become versioned are a warning, not a violation, because the loader can still bind old unversioned references in common cases. Test those consumers anyway.
- Nothing is executed. The tool never calls the loader, so it is safe to run on untrusted artifacts in a sandbox.
