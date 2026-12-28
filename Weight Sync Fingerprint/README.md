# Weight Sync Fingerprint

Proves that your trainer and your inference servers hold the same model weights, even when they shard the model differently, store it in different dtypes and never see each other's tensors. When they do not match it names the tensor, the kind of damage and often the exact element and bit.

**Language:** CUDA | **Lines:** 2062 | **Added:** 2026-12-27

## What this solves

Modern LLM training moves weights between systems all day. In an RL loop the trainer pushes new weights into the inference engine every few steps. A checkpoint gets loaded into a cluster with a different tensor parallel size. A LoRA merge gets rolled out to forty replicas. Each of these steps can go wrong without raising an error:

- One inference rank misses an update and keeps serving the previous weights.
- A slice is copied to the wrong offset, so the shapes are right and the content is swapped.
- A buffer is allocated and never written.
- One replica in a data parallel group drifts away from the others.
- A single bit flips in GPU memory or on the wire.

None of this crashes. You see a reward curve that looks slightly wrong. Or one replica gives odd answers. You lose days to it.

The usual check is to hash each tensor on both sides. That fails right away because the sides are sharded differently. The trainer may have four fp32 column shards while the server has two bf16 row shards with the query, key and value matrices fused together. A normal checksum such as SHA-256 or CRC of those buffers can never match. The other option is to gather every full tensor to one place, which is slow and for a large model may not fit.

Weight Sync Fingerprint computes a digest that does not depend on how the tensor is cut. Each rank hashes only what it holds, on its own GPU, then writes a small manifest file. Comparing manifests needs no GPU, no gather and no access to the weights.

## Why I built it

I wanted one yes or no answer after every weight sync, cheap enough to leave on. I also wanted the no to be useful. "Checksum mismatch" on a 70B model is a bad place to start debugging. "Rank 1 still holds the previous version of k_proj" is a good one.

The maths turned out to be a good fit. A polynomial hash is a sum over elements. Sums do not care about order, so it can be split over any shards and any number of threads with an exact result. It is also linear, which means the difference of two digests is the digest of the difference. That is what makes it possible to locate a single damaged element without ever looking at the weights.

## When to use it

- After every weight sync between an RL trainer and an inference engine.
- When loading a checkpoint into a different tensor parallel, pipeline or FSDP layout.
- To check that all data parallel replicas still agree with each other.
- To verify a checkpoint conversion script that renames, fuses, transposes or casts tensors.
- As a health gate before a new model replica takes traffic.

Do not use it as a security control. The seed is in the manifest, so somebody who wants to forge a match can. It is built to catch faults, not attackers.

## How it works

**The digest.** Every element of the full, unsharded tensor has a position `i`. Its raw bits, read as an integer, are the coefficient `c_i`. The digest is the sum of `c_i * r^i` in the field of integers modulo `2^61 - 1`. A shard only sums its own elements but uses their positions in the full tensor. Add the shard digests and you get the digest of the whole tensor, whatever the split was.

This is computed at two points that `derive_points` draws from your seed. Two different tensors with `m` coefficients collide at one random point with probability of at most `(m - 1) / (2^61 - 1)`. For a tensor of 8 billion elements that is about 2^-28 for one point and 2^-56 for both, treating the seeded points as random. 64 bit elements do not fit in the field so they take two coefficients each.

**Exact arithmetic.** `madd` does a lazy Mersenne reduction with no division. There is no floating point anywhere in the hash, so the result cannot depend on the GPU model, the grid size or the order of atomics.

**Dtypes.** `to_wire` turns memory bits into the format both sides are compared in, called the wire dtype. A trainer with fp32 master weights can hash them as bf16. `f32_to_bf16` and `f32_to_f16` round to nearest even with integer operations only. NaN payloads are folded to one pattern because casts do not keep them. Minus zero stays different from plus zero.

**Shard geometry.** You describe a shard as a box: the full shape, an offset and an extent, plus memory strides. `make_view` folds neighbouring dimensions together where it can and finds the longest runs of consecutive positions. Because strides are free, a transposed tensor or a slice of a fused tensor is hashed in place with no copy.

**The kernel.** `digest_kernel` gives one warp a tile of up to `kTileElems` = 2048 elements. Inside `lane_digest`, lane L reads elements L, L+32, L+64 and so on, which keeps loads coalesced for dense data. It runs Horner's rule in powers of `r^32`, then multiplies by the starting power from a small lookup table. The 32 lanes are combined with shuffles and one lane adds the result to its bucket. Each 61 bit value is added as two halves in separate 64 bit counters, so they cannot overflow. The kernel also counts elements. If it did not see exactly the number the shard should hold, `unpack_accum` throws.

**Buckets.** One digest per tensor would only say yes or no. Every tensor is cut into at most 256 buckets by position and each gets its own pair of digests. Both sides derive the same bucket size from the full tensor size.

**The comparison.** `merge_side` puts the shards of one side back together. Before it compares any content it checks the geometry exactly: copies of the same box must agree, boxes must not overlap and nothing may be missing. `find_gap` subtracts the boxes from the full tensor to name the first hole. Then `diff_sides` labels each range that differs:

| Label | Meaning |
|---|---|
| `STALE` | The right side still equals the previous version you passed with `--prev` |
| `ELEMENT` | One coefficient differs, with its coordinates, the change in raw bits and the rank that holds it |
| `ZERO` | The right side is all zero bits |
| `MOVED` | The right side holds content that belongs at another position |
| `CHANGED` | None of the above |
| `MISSING`, `OVERLAP`, `REPLICA` | The shards on one side do not form one clean tensor |
| `SHAPE`, `ABSENT` | The two sides do not describe the same tensor |

The `ELEMENT` label comes from `decode_single`. If one coefficient changed by `delta` at position `e`, the two digest differences are `delta * r1^e` and `delta * r2^e`. Two equations and two unknowns, so it solves for the position and the change. This is the same idea as syndrome decoding in error correcting codes.

## Usage

Build it. The library is what you load from Python, the `wsf` binary compares manifests.

```
nvcc -O3 -std=c++17 WeightSyncFingerprint.cu -o wsf
nvcc -O3 -std=c++17 -DWSF_NO_MAIN -shared -Xcompiler -fPIC WeightSyncFingerprint.cu -o libwsf.so
```

On each trainer rank, with the PyTorch wrapper:

```python
import torch
from WeightSyncFingerprint import Fingerprint, diff

# seed: one integer shared by every rank. Keep it for the whole run if you want STALE detection.
with Fingerprint(seed, f"trainer{rank}") as f:
    f.add("layers.0.q_proj", q_shard,
          shape=(4096, 4096), offset=(rank * 1024, 0), wire=torch.bfloat16)
    f.save(f"/shared/step120/trainer{rank}.wsf")
```

On each inference rank, where q, k and v are fused in one bf16 tensor and split over two GPUs:

```python
with Fingerprint(seed, f"infer{rank}") as f:
    for i, name in enumerate(["q_proj", "k_proj", "v_proj"]):
        f.add(f"layers.0.{name}", qkv.narrow(0, i * 2048, 2048),
              shape=(4096, 4096), offset=(rank * 2048, 0))
    f.save(f"/shared/step120/infer{rank}.wsf")
```

`source` is the label that shows up in reports. Pass `device="cpu"` to hash host tensors, for example a checkpoint before upload. Then compare anywhere:

```
wsf diff --left step120/trainer*.wsf --right step120/infer*.wsf --prev step119/trainer*.wsf
```

This is real output from a test where rank 1 kept its old k matrix and one sign bit was flipped in v:

```
k
  STALE    elements 524288..1048575 of 1048576: still holds the previous version, right shards: infer1
v
  ELEMENT  only [700, 33] differs, right minus left is -32768 in raw bf16 bits, consistent with a flip of bit 15, held by infer1
MISMATCH 2 of 4 tensors identical
```

The exit status is 0 for the same weights, 1 for different and 2 for an error, so it drops straight into a deploy script. From Python, `diff(left, right, prev)` returns `(same, report)`. `wsf show FILE` prints one manifest and `wsf bench 4096` measures the kernel on your GPU over 4096 MiB.

From C or C++ use `wsf_open`, `wsf_add`, `wsf_save`, `wsf_close` and `wsf_diff`. In C++ you can also include the file and use `wsf::Session` directly.

Run the tests on a GPU or on any Linux machine with no CUDA installed:

```
nvcc -O3 -std=c++17 WeightSyncFingerprintTest.cu -o wsf_test && ./wsf_test
g++ -O2 -std=c++17 -DWSF_CPU_SHIM -x c++ WeightSyncFingerprintTest.cu -o wsf_test_cpu && ./wsf_test_cpu
```

The second build uses `CudaCpuShim.h`, which runs every CUDA thread as a fiber with a real warp barrier. It takes about half a minute in one process. Name sections such as `kernel0 kernel1` to split it over CI jobs.

## Notes

- **What I tested.** There was no GPU in the environment where I wrote this. The code compiles cleanly with nvcc 13.5 and the kernels pass on the CPU shim against a separate slow implementation of the formula, over random shapes, partitions, strides and all supported dtype pairs. The fp16 rounding was checked over all 2^32 inputs against the CPU's own conversion instruction. The Python wrapper was tested with CPU tensors. It has not run on real hardware yet, so run `wsf_test` on your GPU first. I quote no speed numbers for the same reason, use `wsf bench`.
- **Streams.** `add` queues work on the current stream and returns. The tensor must not change until `save` returns. If another stream wrote the weights, make this one wait for it first.
- **Matching names is your job.** Both sides must use the same logical name, full shape and wire dtype. The tool will not guess that two differently named tensors are the same one.
- **Same rounding.** Hashing fp32 as bf16 matches a consumer that rounds to nearest even, which is what PyTorch does. A converter that truncates will show up as `CHANGED`. That is a real difference.
- **Quantized weights** such as FP8 or int4 blocks can be hashed as `u8`, but only against the same quantized bytes.
- **The labels are a diagnosis.** The match or mismatch verdict carries the probability bound above. `ELEMENT` is very unlikely to be wrong on a wide mismatch but it does not have the same formal bound. It is only tried when at most 8 buckets of a tensor differ, because the search is linear in bucket size.
- **`MOVED` needs alignment.** It finds content that moved by whole buckets. Smaller shifts are reported as `CHANGED`.
- **Shards one element wide** along the last dimension work but use a full warp per element, so they are slow. Wider shards do not have this cost.
- **Limits.** 8 dimensions and 2^46 elements per tensor. Manifests take up to about 45 bytes per bucket, are checksummed and are written with a rename, so a reader never sees half a file.
