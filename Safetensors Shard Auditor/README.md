# Safetensors Shard Auditor

A single binary Odin tool that checks safetensors model files and their `model.safetensors.index.json` shard map before anything loads them. It catches hidden bytes, overlapping tensors, truncated downloads, broken shard maps, parser confusion tricks and NaN weights. It exits nonzero so a CI job or a model registry can refuse the upload.

**Language:** Odin | **Lines:** 2175 | **Added:** 2026-12-09

## What this solves

Safetensors became the default format for open model weights because it cannot run code on load the way a pickle file can. That is a real improvement, but people stopped there. A safetensors file is an 8 byte length, a JSON header and a blob of bytes. Every loader in your stack trusts that header to describe the blob honestly. When it does not, you get one of these:

- A shard that downloaded halfway. The header says 4.9 GB of tensors, the file holds 3.1 GB. Some loaders fail late with an mmap error, some load garbage into the last layers.
- Bytes in the data section that no tensor points at. Nothing reads them, so nothing complains, which makes them a nice place to smuggle a payload past a scanner that only looks at tensors.
- Two tensors whose offsets overlap, so one storage region feeds two weights.
- A header with the same key twice, or the same key once plainly and once written with a `\u` escape. Different JSON parsers pick different copies, so the Python tool that scanned the file and the Rust or JavaScript runtime that serves it can see two different models.
- A shard index whose `weight_map` points at a tensor that is not in that shard, lists a shard path like `../something`, forgets a tensor that is sitting in a shard or names shard 3 of 5 when only four shards exist.
- A fine tune or a merge that wrote NaN or Inf into a layer, or a layer that came out all zeros because a pruning or export step failed. The file is perfectly valid and the model is broken.

Every one of these is something I have hit or seen reported in the last year of moving open weights between hubs, object storage and inference servers. The Safetensors Shard Auditor checks all of them in one pass and tells you exactly which tensor and which byte range is wrong.

## Why I built it

I wanted a gate I could put in front of a model registry and in CI for fine tuning jobs. The options I found were either "load it in PyTorch and see if it crashes", which needs the whole model in memory and a Python environment, or a hash check, which only tells you the file matches whatever the uploader hashed. Neither one tells you the header is honest.

The official safetensors library does validate offsets on load. This tool follows the same rules: tensors sorted by offset must be contiguous, each byte span must equal the element count times the dtype size and the last tensor must end exactly at the end of the file. But a library that refuses to load gives you one error and stops. I wanted every problem in every shard, the cross shard checks that no single file loader can do and a data scan for numerical damage, all from one static binary with no runtime.

Odin fits that well. The whole thing is plain procedures over byte slices, it compiles to a small native binary and the data scan runs at disk speed with a single 1 MiB buffer no matter how large the model is.

## When to use it

- As a CI step after a fine tuning or merge job writes its safetensors shards, before the upload.
- In a model registry or mirror, on every file pulled from a public hub, before it reaches an inference fleet.
- When a load fails with an offset or size error and you want to know which tensor and why.
- When an index and its shards came from different commits and you suspect they no longer agree.
- With `--scan` on checkpoints from long training runs, where a NaN in one layer is easy to miss until the evals come back bad.

It does not replace signature or provenance checks. Run it alongside them: a correctly signed file can still have a broken header if the producer was broken.

## How it works

The entry point is `main`, which parses flags into an `Options` struct and routes each path. Names ending in `.json` go to `audit_index`, everything else goes to `audit_shard_path`. Results land in a `Report` that holds one `File_Summary` per file. Each summary carries its own list of `Finding` values with a severity, a stable code, the tensor name and a message.

**Reading a shard.** `audit_shard_path` opens the file, reads the 8 byte little endian length with `le_u64` and refuses anything larger than `DEFAULT_MAX_HEADER` (100,000,000 bytes, the same ceiling the reference loader uses) before allocating. A header length that runs past the end of the file is `header-truncated`. Only then does it read the header bytes and hand them to `audit_header_bytes`, which is a pure function over a byte slice so the tests can drive it without files.

**A strict JSON parser.** I did not use a general JSON library on purpose. `valid_utf8` rejects overlong encodings and encoded surrogates first. Then `parse_json`, `parse_object`, `parse_array`, `parse_string` and `parse_number` implement the grammar with the header threat model in mind. Object keys are compared after unescaping, so `"a"` and `"a"` collide and fail as `json-duplicate-key`. A high surrogate without its pair is `json-lone-surrogate`, because some parsers replace it and some reject it. Nesting is capped at `MAX_JSON_DEPTH`. `parse_number` keeps the integer text exact: a value only counts as an offset or a dimension if it is a plain non negative integer that fits in u64, so `8.0`, `8e0`, `-1` and `18446744073709551616` are all refused instead of being rounded through a double.

**Interpreting the header.** `interpret_tensor` requires `dtype`, `shape` and `data_offsets`, warns on unknown fields and looks the dtype up in the `DTYPES` table, which includes the newer F8, F6 and F4 types with their bit widths. Element counts and byte sizes go through `mul_u64`, which reports overflow instead of wrapping (`shape-overflow`). Sub byte types must add up to whole bytes (`subbyte-misaligned`). The declared span has to equal the computed size (`size-mismatch`). `check_metadata` enforces that `__metadata__` is a flat map of strings.

**Layout.** `check_layout` sorts every tensor with valid offsets by `span_less` and walks them with a cursor. A tensor that starts before the cursor is `offset-overlap`. One that starts after it is `offset-gap`, with the exact byte count and the neighbouring tensor. After the walk, a cursor past the data length is `data-truncated` and a cursor short of it is `data-trailing`. `check_alignment` then warns when the data section does not start on an 8 byte boundary (`header-unpadded`) or when a tensor's absolute file offset is not a multiple of its element size (`tensor-misaligned`), because zero copy loaders that mmap straight into torch or numpy have to copy or fault in that case.

**Data scan.** With `--scan` and a clean layout, `scan_data` streams the data section once in file order, `SCAN_CHUNK` bytes at a time. `classify` decodes F16, BF16, F32, F64, F8_E4M3 and F8_E5M2 at the bit level. It counts NaN, Inf and zeros per tensor and tracks the largest finite magnitude. NaN and Inf are errors (`tensor-nan`, `tensor-inf`). A tensor that is entirely zero is a `tensor-all-zero` warning. Integer and sub byte types are read through but not classified. If the read comes up short, for example because the file changed underneath, that is `scan-read`.

**Shard indexes.** `audit_index` reads the index with a 64 MiB cap (`MAX_INDEX_BYTES`), parses it with the same strict parser and requires `weight_map` to be an object of strings. Each shard name goes through `safe_relative`, which rejects absolute paths, `..` components, empty components, backslashes and colons (`index-path-unsafe`) before anything is opened. Every referenced shard is audited once through `audit_shard_path`. Then it cross checks in both directions: a mapped tensor missing from its shard is `index-tensor-missing` (and it says which shard actually holds it), a tensor present in two shards is `index-tensor-duplicate` and a tensor in a shard that the map never mentions is `index-tensor-orphan`. `metadata.total_size` is compared with the real tensor byte total. `shard_number` and `check_shard_sequence` parse names like `model-00002-of-00005.safetensors` and warn when a shard number in the sequence is never referenced, which is the usual sign of a partial upload.

**Output.** `add_finding` caps each code at `DEFAULT_MAX_PER_CODE` entries per file so one systematic problem does not bury the rest. `finish_file` adds a line saying how many were held back. `print_text` gives a readable report. `print_json` gives one JSON document with per file sizes, dtype counts, scan totals and every finding, for CI annotations or a registry database.

## Usage

Build it with the Odin compiler:

```bash
odin build "Safetensors Shard Auditor" -out:safetensors-audit -o:speed
odin test "Safetensors Shard Auditor"
```

Check a sharded model through its index. Every shard the index names is audited and cross checked:

```bash
./safetensors-audit models/my-model/model.safetensors.index.json
```

Check single files, scan the weights for NaN and Inf and fail on warnings too:

```bash
./safetensors-audit --scan --strict model.safetensors adapter_model.safetensors
```

Machine readable output for CI:

```bash
./safetensors-audit --json --scan models/my-model/model.safetensors.index.json > audit.json
```

All flags:

```text
--scan               stream every tensor and count NaN, Inf and all zero tensors
--json               print one JSON report on stdout
--strict             exit 1 on warnings as well as errors
--max-header=BYTES   largest header to accept (default 100000000)
--max-per-code=N     findings listed per code per file, 0 for all (default 20)
--version            print the version
-h, --help           show this help
```

Exit codes are 0 when there are no errors, 1 when there are errors (or warnings under `--strict`) and 2 for a usage error or an input named on the command line that could not be read. A text report looks like this:

```text
safetensors shard audit: 3 files, 2 errors, 0 warnings

INDEX models/my-model/model.safetensors.index.json
  291 mapped tensors across 2 shards, declared total 4.63 GiB
  ERROR index-tensor-missing   "lm_head.weight": weight_map points to "model-00001-of-00002.safetensors" but that shard has no such tensor; it actually lives in "model-00002-of-00002.safetensors"

SHARD models/my-model/model-00001-of-00002.safetensors
  3.51 GiB file, header 21.86 KiB, 244 tensors, 3.51 GiB tensor data, 1 metadata keys
  dtypes BF16 x244
  ok

SHARD models/my-model/model-00002-of-00002.safetensors
  1.12 GiB file, header 11.20 KiB, 47 tensors, 1.12 GiB tensor data, 1 metadata keys
  dtypes BF16 x47
  ERROR data-truncated         "model.layers.27.mlp.down_proj.weight": tensors need 1207959552 data bytes but the file holds 1073741824 (134217728 missing); the download is incomplete or the header lies
```

## Notes

- The rules follow the reference safetensors loader: contiguous tensors, exact sizes, the last tensor ending at the end of the file, string only metadata and a 100 MB header ceiling. Gaps, overlaps and trailing bytes are errors here because the reference loader rejects them too. Alignment problems are warnings because the file still loads, just not zero copy.
- The `total_size` check is a warning, not an error. Hub tooling computes it as the sum of tensor bytes, which is what this tool compares against, but some converters write the file size instead.
- Paths that end in `.json` are treated as indexes. Shard paths inside an index are resolved relative to the index file's directory. A shard named on the command line and also reached through an index is audited once, as long as the path string is the same.
- The scan reads every byte, so it costs one sequential read of the model. Without `--scan` the tool only reads headers and finishes in milliseconds even for very large models.
- The process allocates freely and lets the OS reclaim memory on exit. Memory use is the header size plus one 1 MiB scan buffer.
- I wrote this in a sandbox without an Odin compiler. I checked the layout, size and float classification rules against a separate reference port on the same fixtures the Odin tests use. The expected codes matched. Run `odin test` once on your toolchain before you wire it into a gate. The code uses only `core:fmt`, `core:os`, `core:slice` and `core:strings`.
