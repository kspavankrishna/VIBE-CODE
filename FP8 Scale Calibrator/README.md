# FP8 Scale Calibrator

A CUDA tool that tells you, exactly and before you ship, what FP8 quantization will do to a real tensor: how many values saturate, how many flush to zero, the true MSE and SQNR. It also tells you whether delayed scaling would have blown up on the step where amax jumped. Bit identical on every GPU and on the CPU reference path.

**Language:** CUDA | **Lines:** 1255 | **Added:** 2026-12-01

## What this solves

FP8 training and FP8 inference are normal now. E4M3 for weights and activations, E5M2 for gradients, one fp32 scale per tensor. The scale is usually picked one of two ways. Just in time scaling uses the current amax: `scale = fmax / amax`. Delayed scaling, which is what most training stacks do, uses the max amax over a window of previous steps so the scale is known before the matmul runs.

Both approaches hide failures that are hard to see from a loss curve:

1. **Delayed scaling saturates on amax jumps.** If a layer's activations suddenly grow by 50x, the scale from the history window is now 50x too large. Every value above the old amax gets clipped to 448. Training does not crash. The loss just gets a spike you cannot explain or quietly drifts.
2. **One outlier ruins the scale for everyone else.** amax scaling is set by the single largest value. If that value is 100x the typical magnitude, most of the tensor ends up in the FP8 subnormal range or flushes to zero. Clipping a handful of outliers is often far better for total error, but nobody measures it.
3. **The usual estimate is wrong.** Most quick calibration scripts simulate FP8 with `torch.round` or a float formula that ignores round to nearest even, the subnormal grid, the fp32 multiply that happens before the cast or the E4M3 rule that there is no infinity. The numbers they print are close, not exact. For a gate that decides whether a layer may run in FP8, close is not good enough.
4. **Results that change between machines.** Floating point sums reduced with atomics or with a grid sized to the current GPU, give slightly different MSE on an A100 and an H100. Then the CI gate flips for no reason.

FP8 Scale Calibrator takes a sequence of dumps of the same tensor over consecutive steps, replays delayed scaling over them. For every step it evaluates several candidate scales by quantizing every single element with an exact model of the hardware cast. It prints one JSON line per step and exits non zero when a flag you care about fires, so it can gate a CI job or a nightly calibration run.

## Why I built it

I kept seeing the same post mortem. Someone turns on FP8 for a model, things look fine for a few thousand steps, then a loss spike. Rolling back to bf16 fixes it. Was it overflow? Underflow? A bad history length? The tooling to answer that question either did not exist or gave approximate answers.

I wanted three things. First, the FP8 rounding had to be exactly what NVIDIA hardware does, proven, not assumed. The self test in this file compares my rounding against NVIDIA's own `__nv_cvt_float_to_fp8` from `cuda_fp8.h`. I ran that comparison over all 4,278,190,458 finite float32 inputs for E4M3 and again for E5M2 with zero mismatches. Second, the answer had to be identical everywhere, down to the last bit of the MSE, so it can be committed as a baseline and diffed. Third, it had to say which scale to use, not just dump statistics.

## When to use it

- You are moving a model or a layer to FP8 and want to know which tensors are safe in E4M3, which need E5M2 and which should stay in bf16.
- You are choosing an amax history length and margin for delayed scaling and want evidence instead of folklore.
- You have a loss spike in an FP8 run and a set of activation or gradient dumps around it. You want to know whether delayed scaling saturated on that step.
- You want a calibration gate in CI that fails when a tensor's FP8 error or saturation crosses a budget.
- You want to compare amax scaling with clipped scaling on real data and pick the one with the lower error.

It is not a training framework and it does not change your model. It reads tensors and tells you what FP8 would do to them.

## How it works

The program runs two passes over each step's tensor. Both passes are written once as host plus device functions and called from the CUDA kernels and from the CPU reference, so there is one definition of the math.

**Exact FP8 rounding.** `fp8_quantize_mag` takes a non negative fp32 value that has already been multiplied by the scale and rounds it onto the FP8 grid. It works only with integer bit operations. For the normal range it keeps the top `mbits` of the fp32 mantissa with round to nearest even. A carry into the exponent falls out naturally. For the subnormal range it counts whole steps of the smallest subnormal with round to nearest even on the remainder. Anything whose rounded value would exceed `fmax` is clamped to `fmax` and counted as saturated, which matches `__NV_SATFINITE`. I avoided `ldexpf` and `frexpf` on purpose: device libm can lower `ldexpf` to `ex2.approx.ftz`, which is approximate and flushes subnormals. The format constants live in `Fp8Params`, built by `fp8_params`: E4M3 has 3 mantissa bits, minimum normal exponent -6 and `fmax` 448. E5M2 has 2 mantissa bits, minimum normal exponent -14 and `fmax` 57344.

**Pass 1, range scan.** `scan_kernel` runs `scan_element` on every value. It counts NaN, infinity, zeros and finite nonzero values and tracks the max and min nonzero magnitude as raw uint32 bits, since for non negative floats integer order equals numeric order. This pass is integer only, so it is exact and order free. Results merge with `scan_merge`.

**Scale policy.** On the host, `scale_for` computes `fmax / (amax_ref * 2^margin)`, optionally floors it to a power of two with `--pow2` and clamps it to a finite nonzero range, raising `scale_clamped` if it had to. The candidates for a step are:

- `delayed`: the scale from the max amax in the history window, which is what a delayed scaling recipe would have used on this step. At cold start it equals `jit`.
- `jit`: the scale from this step's own amax.
- `clip+1` to `clip+K`: the jit scale times 2^k, which deliberately clips the largest values in exchange for more resolution everywhere else. `--sweep` sets K, up to `kMaxCandidates - 2`.

**Pass 2, exact quantization.** `quant_kernel` runs `quant_element` for every finite nonzero value and every candidate in one read of the tensor. Each element is multiplied by the scale in fp32 with `fmul_exact`, exactly like a real cast kernel does, so the double rounding of the hardware path is reproduced. Then it is rounded with `fp8_quantize_mag`, dequantized and compared with the original in double. Per candidate it counts saturated, flushed and subnormal results and sums squared error. It also sums signal energy so SQNR can be reported.

**Determinism.** The launch geometry is a fixed constant, `kGridBlocks` = 512 blocks of `kBlockThreads` = 256 threads, not something sized to the device. Every double add and multiply on the device goes through `__dadd_rn` and `__dmul_rn` so the compiler cannot fuse them into FMA. Block sums use a fixed shared memory tree in `block_sum_d` and `block_sum_u`. Block partials come back to the host and `combine_quant` adds them in block order, chunk by chunk. `CpuBackend` reproduces that order exactly: element `i` belongs to slot `i % kSlots`, slots are summed in their own element order, then the same tree runs over each block. That is why `--verify` can demand bit identical results between `GpuBackend` and `CpuBackend` instead of a tolerance. Tensors larger than `kChunkElems` (16M elements) are processed in fixed size chunks. `GpuBackend` keeps the current chunk resident between pass 1 and pass 2 so small tensors are uploaded once.

**Recommendation.** Among candidates whose saturated fraction is within `--sat-budget`, the one with the lowest squared error wins. Ties go to the smaller scale, which keeps more headroom. If nothing qualifies it falls back to `jit`, which by construction cannot saturate.

**History.** After a step, its amax is pushed into the window, trimmed to `--history` entries. A step containing NaN or infinity is not pushed and gets `history_skipped`, because in a real run the loss scaler would have skipped that step and a poisoned amax would wreck every later scale.

**Flags.** Each step can raise `empty`, `nan`, `inf`, `zero_tensor`, `cold_start`, `delayed_saturation`, `amax_jump` (amax above `--jump-ratio` times the history max), `underflow` (jit flushes more than `--underflow-warn` of nonzero values), `scale_clamped`, `history_skipped` and `range_exceeds_format` (the tensor's dynamic range in powers of two is wider than the format can hold, from smallest subnormal to `fmax`).

**Inputs.** `load_tensor` reads `.npy` files with float16, float32 or float64 data in either byte order, via `load_npy`, which checks that the payload size matches the shape. Anything else is treated as raw little endian data of the type given by `--dtype`: `f32`, `f16` or `bf16`. `synthetic_tensor` generates deterministic heavy tailed data with rare outliers and one planted amax spike, which is handy for trying the tool before you have dumps.

**Self test.** `selftest` checks that every FP8 code decoded by `fp8_decode` is a fixed point of the rounding, that every midpoint between neighbours rounds to the even code, that the floats either side of each midpoint go the right way, that overflow and infinity saturate and that tiny values flush. When `cuda_fp8.h` is on the include path it also compares against `__nv_cvt_float_to_fp8` on about a million float32 bit patterns per format plus every tie probe. When a GPU is present it checks GPU and CPU parity bit for bit.

## Usage

Build for the GPU:

```bash
nvcc -O3 -std=c++17 -Xcompiler -ffp-contract=off -o fp8cal Fp8ScaleCalibrator.cu
```

Or build the CPU reference only, no CUDA needed:

```bash
g++ -O3 -std=c++17 -ffp-contract=off -x c++ -o fp8cal Fp8ScaleCalibrator.cu
```

Check the rounding model first:

```bash
./fp8cal --selftest
```

Replay delayed scaling over activation dumps from consecutive steps and fail the job if any step saturates under delayed scaling:

```bash
./fp8cal --format e4m3 --history 16 --fail-on delayed_saturation,nan,inf \
  dumps/layer12_act_step0100.npy dumps/layer12_act_step0101.npy dumps/layer12_act_step0102.npy
```

Gradients usually want E5M2 with power of two scales:

```bash
./fp8cal --format e5m2 --pow2 --margin 1 grads/*.npy
```

Raw bf16 dumps, with GPU and CPU cross checked on every step:

```bash
./fp8cal --dtype bf16 --verify act_step0.bin act_step1.bin
```

Try it with synthetic data, one million values over six steps:

```bash
./fp8cal --synthetic 1000000:6:7 --fail-on delayed_saturation
```

On the step with the planted spike that run reports, trimmed:

```text
{"step":4,"amax":19828.9805,"history_amax":404.891388,
 "candidates":[{"label":"delayed","saturated":827,"flushed":722,"sqnr_db":0.75},
               {"label":"jit","saturated":0,"flushed":35004,"sqnr_db":31.6}, ...],
 "recommended":"jit","flags":["delayed_saturation","amax_jump","underflow","range_exceeds_format"]}
```

That single line is the whole story of an FP8 loss spike: delayed scaling clipped 827 values and SQNR fell from about 31 dB to under 1 dB.

Exit codes: `0` success, `1` bad arguments or unreadable input, `2` CUDA or backend failure, `3` self test failure or a `--verify` mismatch, `4` a flag listed in `--fail-on` fired on at least one step. The last stdout line is always a JSON summary with `flags_seen`, `failing_steps` and `worst_delayed_saturation_fraction`.

## Notes

- Never build with `--use_fast_math`, `-ftz=true` or `-ffast-math`. Flushing subnormals changes the answer. The file refuses to compile when it can detect fast math.
- Keep `-ffp-contract=off` on the host side. The device side already blocks FMA with explicit round to nearest intrinsics. The host reference needs the same guarantee for `--verify` to stay bit exact.
- E4M3 here is the OCP `e4m3fn` variant used by NVIDIA Hopper and Blackwell: no infinity, a single NaN pattern, max 448. Saturation follows `__NV_SATFINITE`. If your cast does not saturate, every `saturated` count is a count of values that would have become NaN.
- MSE is averaged over all finite values, zeros included. NaN and infinity are reported by count and kept out of the error sums.
- `--fail-on` accepts any flag name from the list above, comma separated.
- The whole tensor is held in host memory as fp32, so a dump needs four bytes per element of RAM. GPU memory use is fixed at one 16M element chunk plus small partial buffers.
- Changing `kBlockThreads`, `kGridBlocks` or `kChunkElems` changes the low bits of MSE and SQNR. Counts never change. Keep them fixed if you store baselines.
- This repository has no GPU in CI, so the device code was compile checked with clang CUDA for sm_80 and the CPU reference was run on real inputs. Run `./fp8cal --selftest` once on your GPU: it ends with a GPU and CPU parity check.
