// Fp8ScaleCalibrator.cu
//
// Exact FP8 (E4M3 / E5M2) scale calibration and delayed scaling replay for
// tensor dumps. Bitwise identical results on every GPU and on the CPU
// reference path. See README.md in this folder for the full write up.
//
// Build (GPU):  nvcc -O3 -std=c++17 -Xcompiler -ffp-contract=off -o fp8cal Fp8ScaleCalibrator.cu
// Build (CPU):  g++ -O3 -std=c++17 -ffp-contract=off -x c++ -o fp8cal Fp8ScaleCalibrator.cu
//
// Never build with --use_fast_math, -ftz=true or -ffast-math. Flushing
// subnormals changes the answer, and the build refuses to compile if it can
// detect those flags.

#include <float.h>
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <algorithm>
#include <cerrno>
#include <deque>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#if (defined(__USE_FAST_MATH__) && __USE_FAST_MATH__) || defined(__FAST_MATH__)
#error "Fp8ScaleCalibrator must not be built with fast math: it flushes subnormals and breaks exactness."
#endif

#if defined(__CUDACC__)
#include <cuda_runtime.h>
#define FC_HD __host__ __device__
#define FC_HAVE_CUDA 1
#else
#define FC_HD
#define FC_HAVE_CUDA 0
#endif

#if defined(__has_include)
#if __has_include(<cuda_fp8.h>)
#include <cuda_fp8.h>
#define FC_HAVE_CUDA_FP8 1
#endif
#endif
#ifndef FC_HAVE_CUDA_FP8
#define FC_HAVE_CUDA_FP8 0
#endif

// ---------------------------------------------------------------------------
// Fixed launch geometry. These are part of the numerical contract: the double
// sums are reduced in an order defined by these numbers, so changing them
// changes the low bits of MSE and SQNR. They are not tuned per device on
// purpose, which is what makes results identical across GPUs.
// ---------------------------------------------------------------------------
constexpr int kBlockThreads = 256;
constexpr int kGridBlocks = 512;
constexpr int kSlots = kBlockThreads * kGridBlocks;
constexpr int kMaxCandidates = 12;
constexpr size_t kChunkElems = size_t(1) << 24;
constexpr uint32_t kInfBits = 0x7f800000u;

static_assert((kBlockThreads & (kBlockThreads - 1)) == 0, "block size must be a power of two");
static_assert(kChunkElems / kSlots < 0xffffffffull, "per thread counters are 32 bit");

// ---------------------------------------------------------------------------
// FP8 format description and exact software rounding.
// ---------------------------------------------------------------------------
struct Fp8Params {
  int mbits;          // stored mantissa bits
  int emin;           // exponent of the smallest normal value
  float fmax;         // largest finite magnitude
  float min_normal;   // 2^emin
  float min_subnormal;// 2^(emin - mbits)
  int ieee_specials;  // 1 for E5M2 (inf and NaN codes), 0 for E4M3fn
};

static Fp8Params fp8_params(bool e5m2) {
  Fp8Params p;
  if (e5m2) {
    p.mbits = 2; p.emin = -14; p.fmax = 57344.0f; p.ieee_specials = 1;
  } else {
    p.mbits = 3; p.emin = -6; p.fmax = 448.0f; p.ieee_specials = 0;
  }
  p.min_normal = ldexpf(1.0f, p.emin);
  p.min_subnormal = ldexpf(1.0f, p.emin - p.mbits);
  return p;
}

FC_HD inline uint32_t f2u(float x) {
#if defined(__CUDA_ARCH__)
  return __float_as_uint(x);
#else
  uint32_t u;
  memcpy(&u, &x, sizeof u);
  return u;
#endif
}

FC_HD inline float u2f(uint32_t u) {
#if defined(__CUDA_ARCH__)
  return __uint_as_float(u);
#else
  float x;
  memcpy(&x, &u, sizeof x);
  return x;
#endif
}

// Arithmetic helpers that forbid FMA contraction on the device. The host side
// relies on -ffp-contract=off. Both paths then perform the same IEEE
// operations in the same order.
FC_HD inline float fmul_exact(float a, float b) {
#if defined(__CUDA_ARCH__)
  return __fmul_rn(a, b);
#else
  return a * b;
#endif
}
FC_HD inline double dadd_exact(double a, double b) {
#if defined(__CUDA_ARCH__)
  return __dadd_rn(a, b);
#else
  return a + b;
#endif
}
FC_HD inline double dsub_exact(double a, double b) {
#if defined(__CUDA_ARCH__)
  return __dsub_rn(a, b);
#else
  return a - b;
#endif
}
FC_HD inline double dmul_exact(double a, double b) {
#if defined(__CUDA_ARCH__)
  return __dmul_rn(a, b);
#else
  return a * b;
#endif
}
FC_HD inline double ddiv_exact(double a, double b) {
#if defined(__CUDA_ARCH__)
  return __ddiv_rn(a, b);
#else
  return a / b;
#endif
}

struct QuantOutcome {
  float q;      // quantized magnitude in the scaled domain
  int sat;      // round to nearest even would have overflowed the format
  int flush;    // nonzero input rounded to zero
  int sub;      // result landed in the subnormal range
};

// Quantize a non negative scaled magnitude y to the FP8 grid with round to
// nearest even and saturation to fmax. This matches a cast with
// __NV_SATFINITE. NaN must be filtered by the caller.
//
// Pure integer bit work on purpose. Device libm ldexpf can lower to
// ex2.approx.ftz, which is neither exact nor subnormal safe. Integer rounding
// is exact on every compiler and every architecture.
FC_HD inline QuantOutcome fp8_quantize_mag(float y, const Fp8Params& f) {
  QuantOutcome o;
  o.q = 0.0f; o.sat = 0; o.flush = 0; o.sub = 0;
  const uint32_t b = f2u(y) & 0x7fffffffu;
  if (b >= kInfBits) { o.q = f.fmax; o.sat = 1; return o; }
  if (b == 0) return o;
  const int e = (int)(b >> 23) - 127;  // float subnormals give e = -127, far below any FP8 grid
  if (e >= f.emin) {
    // Normal FP8 range: keep the top mbits of the float mantissa with RNE.
    // A carry out of the mantissa bumps the exponent, which is the right answer.
    const int shift = 23 - f.mbits;
    const uint32_t lsb = (b >> shift) & 1u;
    const uint32_t r = (b + ((1u << (shift - 1)) - 1u) + lsb) & ~((1u << shift) - 1u);
    const float q = u2f(r);
    if (q > f.fmax) { o.q = f.fmax; o.sat = 1; return o; }
    o.q = q;
    return o;
  }
  // Subnormal FP8 range: count whole steps of min_subnormal with RNE.
  // y = sig * 2^(e - 23), step = 2^(emin - mbits), so y / step = sig >> sh.
  const uint32_t sig = (b >> 23) ? ((b & 0x7fffffu) | 0x800000u) : (b & 0x7fffffu);
  const int sh = 23 + f.emin - f.mbits - (b >> 23 ? e : -126);
  uint32_t k;
  if (sh >= 26) {
    k = 0;  // y < step / 4
  } else {
    const uint32_t half = 1u << (sh - 1);
    const uint32_t rem = sig & ((1u << sh) - 1u);
    k = sig >> sh;
    if (rem > half || (rem == half && (k & 1u))) ++k;
  }
  const float q = fmul_exact((float)k, f.min_subnormal);  // k <= 2^mbits, exact
  o.q = q;
  if (k == 0) o.flush = 1;
  else if (q < f.min_normal) o.sub = 1;
  return o;
}

// Decode an 8 bit code. Used by the self test, never on the hot path.
static float fp8_decode(unsigned code, const Fp8Params& f) {
  const int ebits = 7 - f.mbits;
  const int bias = 1 - f.emin;
  const unsigned sign = (code >> 7) & 1u;
  const unsigned e = (code >> f.mbits) & ((1u << ebits) - 1u);
  const unsigned m = code & ((1u << f.mbits) - 1u);
  float v;
  if (f.ieee_specials && e == (1u << ebits) - 1u) {
    v = m ? NAN : INFINITY;
  } else if (!f.ieee_specials && e == (1u << ebits) - 1u && m == (1u << f.mbits) - 1u) {
    v = NAN;
  } else if (e == 0) {
    v = ldexpf((float)m, f.emin - f.mbits);
  } else {
    v = ldexpf((float)((1u << f.mbits) + m), (int)e - bias - f.mbits);
  }
  return sign ? -v : v;
}

// ---------------------------------------------------------------------------
// Pass 1: range scan. Integer only, so trivially order independent.
// ---------------------------------------------------------------------------
struct ScanPartial {
  unsigned long long nan;
  unsigned long long inf;
  unsigned long long zero;
  unsigned long long finite_nonzero;
  uint32_t amax_bits;    // bits of max |x| over finite nonzero values
  uint32_t min_nz_bits;  // bits of min |x| over finite nonzero values, kInfBits if none
};

FC_HD inline ScanPartial scan_identity() {
  ScanPartial p;
  p.nan = 0; p.inf = 0; p.zero = 0; p.finite_nonzero = 0;
  p.amax_bits = 0; p.min_nz_bits = kInfBits;
  return p;
}

FC_HD inline void scan_element(float x, ScanPartial& p) {
  const uint32_t b = f2u(x) & 0x7fffffffu;
  if (b > kInfBits) { ++p.nan; return; }
  if (b == kInfBits) { ++p.inf; return; }
  if (b == 0) { ++p.zero; return; }
  ++p.finite_nonzero;
  // For non negative IEEE floats, unsigned bit order equals numeric order.
  if (b > p.amax_bits) p.amax_bits = b;
  if (b < p.min_nz_bits) p.min_nz_bits = b;
}

FC_HD inline void scan_merge(ScanPartial& a, const ScanPartial& b) {
  a.nan += b.nan; a.inf += b.inf; a.zero += b.zero; a.finite_nonzero += b.finite_nonzero;
  if (b.amax_bits > a.amax_bits) a.amax_bits = b.amax_bits;
  if (b.min_nz_bits < a.min_nz_bits) a.min_nz_bits = b.min_nz_bits;
}

// ---------------------------------------------------------------------------
// Pass 2: exact quantization of every finite value for every candidate scale.
// ---------------------------------------------------------------------------
struct QuantJob {
  float scale[kMaxCandidates];
  int count;
  Fp8Params fmt;
};

struct ThreadAcc {
  double err2[kMaxCandidates];
  double sig2;
  uint32_t sat[kMaxCandidates];
  uint32_t flush[kMaxCandidates];
  uint32_t sub[kMaxCandidates];
};

FC_HD inline void thread_acc_init(ThreadAcc& t) {
  for (int c = 0; c < kMaxCandidates; ++c) { t.err2[c] = 0.0; t.sat[c] = 0; t.flush[c] = 0; t.sub[c] = 0; }
  t.sig2 = 0.0;
}

// The single source of truth for per element work. GPU threads and the CPU
// reference both call this, in the same element order per slot.
FC_HD inline void quant_element(float x, const QuantJob& job, ThreadAcc& t) {
  const uint32_t b = f2u(x) & 0x7fffffffu;
  if (b == 0 || b >= kInfBits) return;  // zeros are exact, non finite values are reported by pass 1
  const float a = u2f(b);
  const double ad = (double)a;
  t.sig2 = dadd_exact(t.sig2, dmul_exact(ad, ad));
#if defined(__CUDA_ARCH__)
#pragma unroll
#endif
  for (int c = 0; c < kMaxCandidates; ++c) {
    if (c < job.count) {
      const float s = job.scale[c];
      // The scaled value is computed in fp32 exactly like a real FP8 cast
      // kernel does before conversion, so double rounding is reproduced.
      const QuantOutcome o = fp8_quantize_mag(fmul_exact(a, s), job.fmt);
      t.sat[c] += (uint32_t)o.sat;
      t.flush[c] += (uint32_t)o.flush;
      t.sub[c] += (uint32_t)o.sub;
      const double deq = ddiv_exact((double)o.q, (double)s);
      const double err = dsub_exact(deq, ad);
      t.err2[c] = dadd_exact(t.err2[c], dmul_exact(err, err));
    }
  }
}

// Per block results, laid out [block][candidate].
struct QuantBlockPartials {
  std::vector<double> err2;              // kGridBlocks * kMaxCandidates
  std::vector<double> sig2;              // kGridBlocks
  std::vector<unsigned long long> sat;   // kGridBlocks * kMaxCandidates
  std::vector<unsigned long long> flush; // kGridBlocks * kMaxCandidates
  std::vector<unsigned long long> sub;   // kGridBlocks * kMaxCandidates
  QuantBlockPartials()
      : err2(kGridBlocks * kMaxCandidates), sig2(kGridBlocks), sat(kGridBlocks * kMaxCandidates),
        flush(kGridBlocks * kMaxCandidates), sub(kGridBlocks * kMaxCandidates) {}
};

// Running totals over every chunk of a tensor.
struct QuantTotals {
  double err2[kMaxCandidates];
  double sig2;
  unsigned long long sat[kMaxCandidates];
  unsigned long long flush[kMaxCandidates];
  unsigned long long sub[kMaxCandidates];
  QuantTotals() : sig2(0.0) {
    for (int c = 0; c < kMaxCandidates; ++c) { err2[c] = 0.0; sat[c] = 0; flush[c] = 0; sub[c] = 0; }
  }
};

// Shared combine step, run on the host for both backends, in fixed order:
// chunk order, then block order.
static void combine_quant(const QuantBlockPartials& p, int count, QuantTotals& tot) {
  for (int b = 0; b < kGridBlocks; ++b) {
    tot.sig2 = tot.sig2 + p.sig2[b];
    for (int c = 0; c < count; ++c) {
      const size_t k = (size_t)b * kMaxCandidates + c;
      tot.err2[c] = tot.err2[c] + p.err2[k];
      tot.sat[c] += p.sat[k];
      tot.flush[c] += p.flush[k];
      tot.sub[c] += p.sub[k];
    }
  }
}

// ---------------------------------------------------------------------------
// Backends
// ---------------------------------------------------------------------------
class Backend {
 public:
  virtual ~Backend() {}
  virtual const char* name() const = 0;
  // tensor_id changes whenever the host buffer holds a new tensor, so a
  // backend may keep a chunk resident between pass 1 and pass 2.
  virtual void scan_chunk(uint64_t tensor_id, size_t chunk_index, const float* x, size_t n,
                          std::vector<ScanPartial>& out) = 0;
  virtual void quant_chunk(uint64_t tensor_id, size_t chunk_index, const float* x, size_t n,
                           const QuantJob& job, QuantBlockPartials& out) = 0;
};

class CpuBackend : public Backend {
 public:
  CpuBackend() : acc_(kSlots), tmp_d_(kBlockThreads), tmp_u_(kBlockThreads) {}
  const char* name() const override { return "cpu-reference"; }

  void scan_chunk(uint64_t, size_t, const float* x, size_t n, std::vector<ScanPartial>& out) override {
    out.assign(kGridBlocks, scan_identity());
    for (size_t i = 0; i < n; ++i) scan_element(x[i], out[(i % kSlots) / kBlockThreads]);
  }

  void quant_chunk(uint64_t, size_t, const float* x, size_t n, const QuantJob& job,
                   QuantBlockPartials& out) override {
    for (int s = 0; s < kSlots; ++s) thread_acc_init(acc_[s]);
    // Slot s is GPU thread (s / kBlockThreads, s % kBlockThreads). Walking i
    // upward visits each slot's elements in that thread's loop order.
    for (size_t i = 0; i < n; ++i) quant_element(x[i], job, acc_[i % kSlots]);
    for (int b = 0; b < kGridBlocks; ++b) {
      const ThreadAcc* blk = &acc_[(size_t)b * kBlockThreads];
      for (int t = 0; t < kBlockThreads; ++t) tmp_d_[t] = blk[t].sig2;
      out.sig2[b] = tree_sum(tmp_d_);
      for (int c = 0; c < job.count; ++c) {
        const size_t k = (size_t)b * kMaxCandidates + c;
        for (int t = 0; t < kBlockThreads; ++t) tmp_d_[t] = blk[t].err2[c];
        out.err2[k] = tree_sum(tmp_d_);
        for (int t = 0; t < kBlockThreads; ++t) tmp_u_[t] = blk[t].sat[c];
        out.sat[k] = tree_sum(tmp_u_);
        for (int t = 0; t < kBlockThreads; ++t) tmp_u_[t] = blk[t].flush[c];
        out.flush[k] = tree_sum(tmp_u_);
        for (int t = 0; t < kBlockThreads; ++t) tmp_u_[t] = blk[t].sub[c];
        out.sub[k] = tree_sum(tmp_u_);
      }
    }
  }

 private:
  // Mirrors the shared memory tree in the CUDA kernel step for step.
  template <class T>
  static T tree_sum(std::vector<T>& v) {
    for (int s = kBlockThreads / 2; s > 0; s >>= 1)
      for (int t = 0; t < s; ++t) v[t] = v[t] + v[t + s];
    return v[0];
  }
  std::vector<ThreadAcc> acc_;
  std::vector<double> tmp_d_;
  std::vector<unsigned long long> tmp_u_;
};

#if FC_HAVE_CUDA

struct CudaError : std::runtime_error {
  explicit CudaError(const std::string& m) : std::runtime_error(m) {}
};

#define FC_CUDA_CHECK(expr)                                                                     \
  do {                                                                                          \
    cudaError_t fc_err_ = (expr);                                                               \
    if (fc_err_ != cudaSuccess)                                                                 \
      throw CudaError(std::string(#expr) + " failed: " + cudaGetErrorString(fc_err_) + " at " + \
                      __FILE__ + ":" + std::to_string(__LINE__));                               \
  } while (0)

__device__ inline double block_sum_d(double v, double* sh) {
  __syncthreads();
  sh[threadIdx.x] = v;
  __syncthreads();
  for (int s = kBlockThreads / 2; s > 0; s >>= 1) {
    if ((int)threadIdx.x < s) sh[threadIdx.x] = __dadd_rn(sh[threadIdx.x], sh[threadIdx.x + s]);
    __syncthreads();
  }
  return sh[0];
}

__device__ inline unsigned long long block_sum_u(unsigned long long v, unsigned long long* sh) {
  __syncthreads();
  sh[threadIdx.x] = v;
  __syncthreads();
  for (int s = kBlockThreads / 2; s > 0; s >>= 1) {
    if ((int)threadIdx.x < s) sh[threadIdx.x] += sh[threadIdx.x + s];
    __syncthreads();
  }
  return sh[0];
}

__global__ void __launch_bounds__(kBlockThreads)
scan_kernel(const float* __restrict__ x, size_t n, ScanPartial* __restrict__ out) {
  ScanPartial p = scan_identity();
  const size_t stride = (size_t)kSlots;
  for (size_t i = (size_t)blockIdx.x * kBlockThreads + threadIdx.x; i < n; i += stride) scan_element(x[i], p);

  __shared__ ScanPartial sh[kBlockThreads];
  sh[threadIdx.x] = p;
  __syncthreads();
  for (int s = kBlockThreads / 2; s > 0; s >>= 1) {
    if ((int)threadIdx.x < s) scan_merge(sh[threadIdx.x], sh[threadIdx.x + s]);
    __syncthreads();
  }
  if (threadIdx.x == 0) out[blockIdx.x] = sh[0];
}

__global__ void __launch_bounds__(kBlockThreads)
quant_kernel(const float* __restrict__ x, size_t n, QuantJob job, double* __restrict__ err2,
             double* __restrict__ sig2, unsigned long long* __restrict__ sat,
             unsigned long long* __restrict__ flush, unsigned long long* __restrict__ sub) {
  ThreadAcc t;
  thread_acc_init(t);
  const size_t stride = (size_t)kSlots;
  for (size_t i = (size_t)blockIdx.x * kBlockThreads + threadIdx.x; i < n; i += stride) quant_element(x[i], job, t);

  __shared__ double shd[kBlockThreads];
  __shared__ unsigned long long shu[kBlockThreads];
  const double s2 = block_sum_d(t.sig2, shd);
  if (threadIdx.x == 0) sig2[blockIdx.x] = s2;
#pragma unroll
  for (int c = 0; c < kMaxCandidates; ++c) {
    if (c < job.count) {  // job.count is uniform across the block, so barriers stay converged
      const size_t k = (size_t)blockIdx.x * kMaxCandidates + c;
      const double e = block_sum_d(t.err2[c], shd);
      const unsigned long long a = block_sum_u(t.sat[c], shu);
      const unsigned long long f = block_sum_u(t.flush[c], shu);
      const unsigned long long u = block_sum_u(t.sub[c], shu);
      if (threadIdx.x == 0) { err2[k] = e; sat[k] = a; flush[k] = f; sub[k] = u; }
    }
  }
}

class GpuBackend : public Backend {
 public:
  explicit GpuBackend(int device) {
    FC_CUDA_CHECK(cudaSetDevice(device));
    cudaDeviceProp prop;
    FC_CUDA_CHECK(cudaGetDeviceProperties(&prop, device));
    label_ = std::string("cuda:") + std::to_string(device) + " " + prop.name;
    FC_CUDA_CHECK(cudaMalloc(&d_x_, kChunkElems * sizeof(float)));
    FC_CUDA_CHECK(cudaMalloc(&d_scan_, kGridBlocks * sizeof(ScanPartial)));
    FC_CUDA_CHECK(cudaMalloc(&d_err2_, kGridBlocks * kMaxCandidates * sizeof(double)));
    FC_CUDA_CHECK(cudaMalloc(&d_sig2_, kGridBlocks * sizeof(double)));
    FC_CUDA_CHECK(cudaMalloc(&d_sat_, kGridBlocks * kMaxCandidates * sizeof(unsigned long long)));
    FC_CUDA_CHECK(cudaMalloc(&d_flush_, kGridBlocks * kMaxCandidates * sizeof(unsigned long long)));
    FC_CUDA_CHECK(cudaMalloc(&d_sub_, kGridBlocks * kMaxCandidates * sizeof(unsigned long long)));
  }
  ~GpuBackend() override {
    cudaFree(d_x_); cudaFree(d_scan_); cudaFree(d_err2_); cudaFree(d_sig2_);
    cudaFree(d_sat_); cudaFree(d_flush_); cudaFree(d_sub_);
  }
  const char* name() const override { return label_.c_str(); }

  void scan_chunk(uint64_t tensor_id, size_t chunk_index, const float* x, size_t n,
                  std::vector<ScanPartial>& out) override {
    upload(tensor_id, chunk_index, x, n);
    scan_kernel<<<kGridBlocks, kBlockThreads>>>(d_x_, n, d_scan_);
    FC_CUDA_CHECK(cudaGetLastError());
    out.resize(kGridBlocks);
    FC_CUDA_CHECK(cudaMemcpy(out.data(), d_scan_, kGridBlocks * sizeof(ScanPartial), cudaMemcpyDeviceToHost));
  }

  void quant_chunk(uint64_t tensor_id, size_t chunk_index, const float* x, size_t n, const QuantJob& job,
                   QuantBlockPartials& out) override {
    upload(tensor_id, chunk_index, x, n);
    quant_kernel<<<kGridBlocks, kBlockThreads>>>(d_x_, n, job, d_err2_, d_sig2_, d_sat_, d_flush_, d_sub_);
    FC_CUDA_CHECK(cudaGetLastError());
    const size_t nc = (size_t)kGridBlocks * kMaxCandidates;
    FC_CUDA_CHECK(cudaMemcpy(out.err2.data(), d_err2_, nc * sizeof(double), cudaMemcpyDeviceToHost));
    FC_CUDA_CHECK(cudaMemcpy(out.sig2.data(), d_sig2_, kGridBlocks * sizeof(double), cudaMemcpyDeviceToHost));
    FC_CUDA_CHECK(cudaMemcpy(out.sat.data(), d_sat_, nc * sizeof(unsigned long long), cudaMemcpyDeviceToHost));
    FC_CUDA_CHECK(cudaMemcpy(out.flush.data(), d_flush_, nc * sizeof(unsigned long long), cudaMemcpyDeviceToHost));
    FC_CUDA_CHECK(cudaMemcpy(out.sub.data(), d_sub_, nc * sizeof(unsigned long long), cudaMemcpyDeviceToHost));
  }

 private:
  void upload(uint64_t tensor_id, size_t chunk_index, const float* x, size_t n) {
    if (resident_valid_ && resident_tensor_ == tensor_id && resident_chunk_ == chunk_index) return;
    resident_valid_ = false;
    if (n) FC_CUDA_CHECK(cudaMemcpy(d_x_, x, n * sizeof(float), cudaMemcpyHostToDevice));
    resident_tensor_ = tensor_id;
    resident_chunk_ = chunk_index;
    resident_valid_ = true;
  }
  std::string label_;
  float* d_x_ = nullptr;
  ScanPartial* d_scan_ = nullptr;
  double* d_err2_ = nullptr;
  double* d_sig2_ = nullptr;
  unsigned long long* d_sat_ = nullptr;
  unsigned long long* d_flush_ = nullptr;
  unsigned long long* d_sub_ = nullptr;
  bool resident_valid_ = false;
  uint64_t resident_tensor_ = 0;
  size_t resident_chunk_ = 0;
};

#endif  // FC_HAVE_CUDA

// ---------------------------------------------------------------------------
// Tensor level drivers
// ---------------------------------------------------------------------------
struct ScanStats {
  size_t n = 0;
  ScanPartial p = scan_identity();
  float amax() const { return u2f(p.amax_bits); }
  float min_nonzero() const { return p.min_nz_bits == kInfBits ? 0.0f : u2f(p.min_nz_bits); }
  unsigned long long finite() const { return p.zero + p.finite_nonzero; }
};

static ScanStats run_scan(Backend& be, uint64_t id, const std::vector<float>& x) {
  ScanStats s;
  s.n = x.size();
  std::vector<ScanPartial> part;
  for (size_t off = 0, ci = 0; off < x.size(); off += kChunkElems, ++ci) {
    const size_t len = std::min(kChunkElems, x.size() - off);
    be.scan_chunk(id, ci, x.data() + off, len, part);
    for (int b = 0; b < kGridBlocks; ++b) scan_merge(s.p, part[b]);
  }
  return s;
}

static QuantTotals run_quant(Backend& be, uint64_t id, const std::vector<float>& x, const QuantJob& job) {
  QuantTotals tot;
  QuantBlockPartials part;
  for (size_t off = 0, ci = 0; off < x.size(); off += kChunkElems, ++ci) {
    const size_t len = std::min(kChunkElems, x.size() - off);
    be.quant_chunk(id, ci, x.data() + off, len, job, part);
    combine_quant(part, job.count, tot);
  }
  return tot;
}

static bool same_bits(double a, double b) { return memcmp(&a, &b, sizeof a) == 0; }

static std::string diff_scan(const ScanStats& a, const ScanStats& b) {
  if (a.p.nan != b.p.nan || a.p.inf != b.p.inf || a.p.zero != b.p.zero ||
      a.p.finite_nonzero != b.p.finite_nonzero || a.p.amax_bits != b.p.amax_bits ||
      a.p.min_nz_bits != b.p.min_nz_bits)
    return "range scan differs";
  return "";
}

static std::string diff_quant(const QuantTotals& a, const QuantTotals& b, int count) {
  if (!same_bits(a.sig2, b.sig2)) return "signal energy differs";
  for (int c = 0; c < count; ++c) {
    if (a.sat[c] != b.sat[c] || a.flush[c] != b.flush[c] || a.sub[c] != b.sub[c])
      return "candidate " + std::to_string(c) + " counts differ";
    if (!same_bits(a.err2[c], b.err2[c])) {
      char buf[160];
      snprintf(buf, sizeof buf, "candidate %d squared error differs: %.17g vs %.17g", c, a.err2[c], b.err2[c]);
      return buf;
    }
  }
  return "";
}

// ---------------------------------------------------------------------------
// Input loading: .npy (float16, float32, float64, either byte order) or raw
// little endian f32, f16 or bf16.
// ---------------------------------------------------------------------------
enum class RawDtype { F32, F16, BF16 };

static float half_to_float(uint16_t h) {
  const uint32_t sign = (uint32_t)(h & 0x8000u) << 16;
  const uint32_t exp = (h >> 10) & 0x1fu;
  const uint32_t man = h & 0x3ffu;
  if (exp == 0) {
    float v = ldexpf((float)man, -24);  // exact: subnormal halves are normal floats
    return (h & 0x8000u) ? -v : v;
  }
  if (exp == 31) return u2f(sign | kInfBits | (man << 13));
  return u2f(sign | ((exp + 112u) << 23) | (man << 13));
}

static std::vector<unsigned char> read_file(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  if (!in) throw std::runtime_error("cannot open " + path + ": " + strerror(errno));
  in.seekg(0, std::ios::end);
  const std::streamoff size = in.tellg();
  if (size < 0) throw std::runtime_error("cannot size " + path);
  in.seekg(0, std::ios::beg);
  std::vector<unsigned char> buf((size_t)size);
  if (size > 0 && !in.read(reinterpret_cast<char*>(buf.data()), size))
    throw std::runtime_error("short read on " + path);
  return buf;
}

static uint32_t load_u32(const unsigned char* p, bool big) {
  return big ? ((uint32_t)p[0] << 24 | (uint32_t)p[1] << 16 | (uint32_t)p[2] << 8 | p[3])
             : ((uint32_t)p[3] << 24 | (uint32_t)p[2] << 16 | (uint32_t)p[1] << 8 | p[0]);
}
static uint16_t load_u16(const unsigned char* p, bool big) {
  return big ? (uint16_t)(p[0] << 8 | p[1]) : (uint16_t)(p[1] << 8 | p[0]);
}

static std::vector<float> decode_elements(const unsigned char* p, size_t bytes, int width, char kind, bool big,
                                          const std::string& path) {
  if (bytes % (size_t)width) throw std::runtime_error(path + ": size is not a multiple of the element width");
  const size_t n = bytes / width;
  std::vector<float> out(n);
  for (size_t i = 0; i < n; ++i) {
    const unsigned char* e = p + i * width;
    if (width == 4) {
      out[i] = u2f(load_u32(e, big));
    } else if (width == 2 && kind == 'h') {
      out[i] = half_to_float(load_u16(e, big));
    } else if (width == 2 && kind == 'b') {
      out[i] = u2f((uint32_t)load_u16(e, big) << 16);
    } else {
      uint64_t u = 0;
      for (int k = 0; k < 8; ++k) u = (u << 8) | e[big ? k : 7 - k];
      double d;
      memcpy(&d, &u, sizeof d);
      out[i] = (float)d;  // RNE narrowing, overflow becomes inf and is reported as such
    }
  }
  return out;
}

static std::vector<float> load_npy(const std::vector<unsigned char>& buf, const std::string& path) {
  if (buf.size() < 10 || memcmp(buf.data(), "\x93NUMPY", 6) != 0) throw std::runtime_error(path + ": not an .npy file");
  const int major = buf[6];
  size_t hlen, hoff;
  if (major == 1) { hlen = (size_t)buf[8] | (size_t)buf[9] << 8; hoff = 10; }
  else if (major == 2 || major == 3) {
    if (buf.size() < 12) throw std::runtime_error(path + ": truncated .npy header");
    hlen = load_u32(&buf[8], false); hoff = 12;
  } else throw std::runtime_error(path + ": unsupported .npy version " + std::to_string(major));
  if (hoff + hlen > buf.size()) throw std::runtime_error(path + ": truncated .npy header");
  const std::string h(reinterpret_cast<const char*>(&buf[hoff]), hlen);

  const size_t dk = h.find("'descr'");
  if (dk == std::string::npos) throw std::runtime_error(path + ": .npy header has no descr");
  const size_t q1 = h.find('\'', h.find(':', dk) + 1);
  const size_t q2 = q1 == std::string::npos ? q1 : h.find('\'', q1 + 1);
  if (q2 == std::string::npos) throw std::runtime_error(path + ": malformed descr");
  const std::string descr = h.substr(q1 + 1, q2 - q1 - 1);
  if (descr.size() != 3) throw std::runtime_error(path + ": unsupported dtype " + descr);
  const bool big = descr[0] == '>';
  if (descr[0] != '<' && descr[0] != '>' && descr[0] != '|' && descr[0] != '=')
    throw std::runtime_error(path + ": unsupported byte order in " + descr);
  int width;
  char kind;
  if (descr.substr(1) == "f4") { width = 4; kind = 'f'; }
  else if (descr.substr(1) == "f2") { width = 2; kind = 'h'; }
  else if (descr.substr(1) == "f8") { width = 8; kind = 'd'; }
  else throw std::runtime_error(path + ": unsupported dtype " + descr + " (need f2, f4 or f8)");

  const size_t sk = h.find("'shape'");
  if (sk == std::string::npos) throw std::runtime_error(path + ": .npy header has no shape");
  const size_t lp = h.find('(', sk), rp = h.find(')', sk);
  if (lp == std::string::npos || rp == std::string::npos || rp < lp) throw std::runtime_error(path + ": malformed shape");
  size_t count = 1;
  const char* s = h.c_str() + lp + 1;
  const char* end = h.c_str() + rp;
  while (s < end) {
    while (s < end && (*s == ' ' || *s == ',')) ++s;
    if (s >= end) break;
    char* stop = nullptr;
    const unsigned long long d = strtoull(s, &stop, 10);
    if (stop == s) throw std::runtime_error(path + ": malformed shape");
    if (d && count > SIZE_MAX / d) throw std::runtime_error(path + ": shape overflows size_t");
    count *= (size_t)d;
    s = stop;
  }
  const size_t data_off = hoff + hlen;
  const size_t bytes = buf.size() - data_off;
  if (bytes != count * (size_t)width)
    throw std::runtime_error(path + ": payload is " + std::to_string(bytes) + " bytes but shape needs " +
                             std::to_string(count * (size_t)width));
  return decode_elements(buf.data() + data_off, bytes, width, kind, big, path);
}

static std::vector<float> load_tensor(const std::string& path, RawDtype raw) {
  const std::vector<unsigned char> buf = read_file(path);
  if (buf.size() >= 6 && memcmp(buf.data(), "\x93NUMPY", 6) == 0) return load_npy(buf, path);
  switch (raw) {
    case RawDtype::F32: return decode_elements(buf.data(), buf.size(), 4, 'f', false, path);
    case RawDtype::F16: return decode_elements(buf.data(), buf.size(), 2, 'h', false, path);
    case RawDtype::BF16: return decode_elements(buf.data(), buf.size(), 2, 'b', false, path);
  }
  return {};
}

// Deterministic heavy tailed activations with rare outliers and one planted
// amax spike, so delayed scaling has something real to get wrong.
static uint64_t splitmix64(uint64_t z) {
  z += 0x9e3779b97f4a7c15ull;
  z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
  z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
  return z ^ (z >> 31);
}

static std::vector<float> synthetic_tensor(size_t n, int step, int steps, uint64_t seed) {
  std::vector<float> x(n);
  const bool spike = steps >= 3 && step == (2 * steps) / 3;
  const double drift = 1.0 + 0.05 * step;
  for (size_t i = 0; i < n; ++i) {
    const uint64_t h = splitmix64(seed ^ splitmix64((uint64_t)step * 0x100000001b3ull + i));
    const double u = ((h >> 11) + 0.5) * (1.0 / 9007199254740992.0);
    double v = -log(u) * drift * ((h & 1) ? 1.0 : -1.0);
    if (((h >> 1) & 0xffff) < 7) v *= 50.0;
    if (spike && ((h >> 20) & 0x3ff) == 0) v *= 2000.0;
    if (((h >> 40) & 0xff) == 0) v = 0.0;
    x[i] = (float)v;
  }
  return x;
}

// ---------------------------------------------------------------------------
// Scale policy
// ---------------------------------------------------------------------------
enum Flag : unsigned {
  kFlagEmpty = 1u << 0,
  kFlagNan = 1u << 1,
  kFlagInf = 1u << 2,
  kFlagZeroTensor = 1u << 3,
  kFlagColdStart = 1u << 4,
  kFlagDelayedSaturation = 1u << 5,
  kFlagAmaxJump = 1u << 6,
  kFlagUnderflow = 1u << 7,
  kFlagScaleClamped = 1u << 8,
  kFlagHistorySkipped = 1u << 9,
  kFlagRangeExceedsFormat = 1u << 10,
};

static const struct { unsigned bit; const char* name; } kFlagNames[] = {
    {kFlagEmpty, "empty"},
    {kFlagNan, "nan"},
    {kFlagInf, "inf"},
    {kFlagZeroTensor, "zero_tensor"},
    {kFlagColdStart, "cold_start"},
    {kFlagDelayedSaturation, "delayed_saturation"},
    {kFlagAmaxJump, "amax_jump"},
    {kFlagUnderflow, "underflow"},
    {kFlagScaleClamped, "scale_clamped"},
    {kFlagHistorySkipped, "history_skipped"},
    {kFlagRangeExceedsFormat, "range_exceeds_format"},
};

struct Options {
  bool e5m2 = false;
  RawDtype raw = RawDtype::F32;
  int history = 16;
  int margin = 0;
  int sweep = 4;
  double sat_budget = 1e-4;
  double jump_ratio = 4.0;
  double underflow_warn = 0.01;
  bool pow2 = false;
  bool force_cpu = false;
  bool verify = false;
  int device = 0;
  unsigned fail_mask = 0;
  bool synthetic = false;
  size_t syn_n = 0;
  int syn_steps = 0;
  uint64_t syn_seed = 0;
  bool selftest = false;
  std::vector<std::string> inputs;
};

// fmax / (amax_ref * 2^margin), optionally floored to a power of two, kept
// finite and nonzero.
static float scale_for(float amax_ref, const Options& o, const Fp8Params& f, unsigned& flags) {
  float s = ldexpf(f.fmax / amax_ref, -o.margin);
  if (o.pow2 && s > 0.0f && s < INFINITY) {
    int e;
    (void)frexpf(s, &e);
    s = ldexpf(1.0f, e - 1);
  }
  const float hi = ldexpf(1.0f, 127);
  if (!(s <= hi)) { s = hi; flags |= kFlagScaleClamped; }
  if (s < FLT_MIN) { s = FLT_MIN; flags |= kFlagScaleClamped; }
  return s;
}

// ---------------------------------------------------------------------------
// JSON output
// ---------------------------------------------------------------------------
static std::string json_str(const std::string& s) {
  std::string o = "\"";
  for (unsigned char c : s) {
    if (c == '"' || c == '\\') { o += '\\'; o += (char)c; }
    else if (c < 0x20) { char b[8]; snprintf(b, sizeof b, "\\u%04x", c); o += b; }
    else o += (char)c;
  }
  return o + "\"";
}

static std::string json_num(double v, int digits = 9) {
  if (!isfinite(v)) return "null";
  char b[40];
  snprintf(b, sizeof b, "%.*g", digits, v);
  return b;
}

static std::string json_flags(unsigned flags) {
  std::string o = "[";
  bool first = true;
  for (const auto& f : kFlagNames)
    if (flags & f.bit) { o += first ? "" : ","; o += json_str(f.name); first = false; }
  return o + "]";
}

// ---------------------------------------------------------------------------
// Self test: exhaustive grid checks, tie cases, and when cuda_fp8.h is on the
// include path, a sweep against NVIDIA's own conversion routine.
// ---------------------------------------------------------------------------
static int selftest() {
  int failures = 0;
  auto fail = [&](const char* fmt, float a, float b) {
    if (failures < 20) fprintf(stderr, "selftest: %s: got %.9g want %.9g\n", fmt, a, b);
    ++failures;
  };
  for (int which = 0; which < 2; ++which) {
    const Fp8Params f = fp8_params(which == 1);
    std::vector<float> grid;
    for (unsigned code = 0; code < 128; ++code) {
      const float v = fp8_decode(code, f);
      if (!isfinite(v)) continue;
      grid.push_back(v);
      const QuantOutcome o = fp8_quantize_mag(v, f);
      if (o.q != v || o.sat) fail("grid value not a fixed point", o.q, v);
    }
    if (grid.back() != f.fmax) fail("largest code is not fmax", grid.back(), f.fmax);
    if (grid[1] != f.min_subnormal) fail("smallest code is not min_subnormal", grid[1], f.min_subnormal);
    for (size_t i = 0; i + 1 < grid.size(); ++i) {
      if (!(grid[i] < grid[i + 1])) fail("grid not increasing", grid[i], grid[i + 1]);
      const float mid = (grid[i] + grid[i + 1]) * 0.5f;  // exact for these magnitudes
      const float want = (i % 2 == 0) ? grid[i] : grid[i + 1];  // even code wins the tie
      const QuantOutcome o = fp8_quantize_mag(mid, f);
      if (o.q != want) fail("tie not rounded to even", o.q, want);
      const float above = nextafterf(mid, INFINITY), below = nextafterf(mid, 0.0f);
      if (fp8_quantize_mag(above, f).q != grid[i + 1]) fail("above midpoint", fp8_quantize_mag(above, f).q, grid[i + 1]);
      if (fp8_quantize_mag(below, f).q != grid[i]) fail("below midpoint", fp8_quantize_mag(below, f).q, grid[i]);
    }
    const QuantOutcome big = fp8_quantize_mag(f.fmax * 4.0f, f);
    if (!big.sat || big.q != f.fmax) fail("overflow did not saturate", big.q, f.fmax);
    const QuantOutcome inf = fp8_quantize_mag(INFINITY, f);
    if (!inf.sat || inf.q != f.fmax) fail("inf did not saturate", inf.q, f.fmax);
    const QuantOutcome tiny = fp8_quantize_mag(f.min_subnormal * 0.5f, f);
    if (!tiny.flush) fail("half min_subnormal should flush to zero", tiny.q, 0.0f);
    const QuantOutcome den = fp8_quantize_mag(1e-45f, f);
    if (!den.flush) fail("float subnormal input should flush", den.q, 0.0f);

#if FC_HAVE_CUDA_FP8
    const __nv_fp8_interpretation_t interp = which ? __NV_E5M2 : __NV_E4M3;
    unsigned long long checked = 0;
    for (uint64_t bits = 0; bits <= 0xffffffffull; bits += 4093) {
      const float x = u2f((uint32_t)bits);
      if (!isfinite(x)) continue;
      const __nv_fp8_storage_t code = __nv_cvt_float_to_fp8(x, __NV_SATFINITE, interp);
      const float nv = fp8_decode(code, f);
      const QuantOutcome o = fp8_quantize_mag(fabsf(x), f);
      const float mine = signbit(x) ? -o.q : o.q;
      if (f2u(mine) != f2u(nv)) fail(which ? "E5M2 differs from __nv_cvt_float_to_fp8" : "E4M3 differs from __nv_cvt_float_to_fp8", mine, nv);
      ++checked;
    }
    for (size_t i = 0; i + 1 < grid.size(); ++i) {
      const float mid = (grid[i] + grid[i + 1]) * 0.5f;
      const float probes[3] = {mid, nextafterf(mid, 0.0f), nextafterf(mid, INFINITY)};
      for (float x : probes) {
        const float nv = fp8_decode(__nv_cvt_float_to_fp8(x, __NV_SATFINITE, interp), f);
        if (fp8_quantize_mag(x, f).q != nv) fail("tie probe differs from __nv_cvt_float_to_fp8", fp8_quantize_mag(x, f).q, nv);
        ++checked;
      }
    }
    fprintf(stderr, "selftest: %s matched __nv_cvt_float_to_fp8 on %llu inputs\n", which ? "E5M2" : "E4M3", checked);
#else
    fprintf(stderr, "selftest: cuda_fp8.h not available, skipped the NVIDIA cross check for %s\n", which ? "E5M2" : "E4M3");
#endif
  }

  // Backend parity on a small synthetic tensor that spans several chunks'
  // worth of slots and includes NaN, inf, zeros and subnormals.
  std::vector<float> x = synthetic_tensor(kSlots * 3 + 777, 1, 3, 42);
  x[5] = NAN; x[6] = -INFINITY; x[7] = 1e-42f; x[8] = -0.0f;
  CpuBackend cpu;
  QuantJob job;
  job.fmt = fp8_params(false);
  job.count = 3;
  job.scale[0] = 1.0f; job.scale[1] = 7.5f; job.scale[2] = 1024.0f;
  const ScanStats s = run_scan(cpu, 1, x);
  const QuantTotals t = run_quant(cpu, 1, x, job);
  if (s.p.nan != 1 || s.p.inf != 1) fail("scan did not count specials", (float)s.p.nan, 1.0f);
  if (t.sat[2] == 0) fail("large scale should saturate something", 0.0f, 1.0f);
#if FC_HAVE_CUDA
  int ndev = 0;
  if (cudaGetDeviceCount(&ndev) == cudaSuccess && ndev > 0) {
    GpuBackend gpu(0);
    const ScanStats gs = run_scan(gpu, 1, x);
    const QuantTotals gt = run_quant(gpu, 1, x, job);
    std::string d = diff_scan(s, gs);
    if (d.empty()) d = diff_quant(t, gt, job.count);
    if (!d.empty()) { fprintf(stderr, "selftest: gpu/cpu parity: %s\n", d.c_str()); ++failures; }
    else fprintf(stderr, "selftest: gpu and cpu agree bit for bit\n");
  }
#endif
  fprintf(stderr, "selftest: %s (%d failures)\n", failures ? "FAILED" : "passed", failures);
  return failures ? 3 : 0;
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------
static void usage(FILE* out) {
  fprintf(out,
          "usage: fp8cal [options] <step0> [step1 ...]\n"
          "       fp8cal [options] --synthetic N:STEPS[:SEED]\n"
          "       fp8cal --selftest\n"
          "\n"
          "Each input is one dump of the same tensor at consecutive steps (.npy f2/f4/f8, or raw).\n"
          "\n"
          "  --format e4m3|e5m2     FP8 format (default e4m3)\n"
          "  --dtype f32|f16|bf16   element type of raw (non .npy) inputs (default f32)\n"
          "  --history N            delayed scaling amax window in steps (default 16)\n"
          "  --margin M             headroom in powers of two (default 0)\n"
          "  --sweep K              clipping candidates jit*2^1..jit*2^K (default 4, max %d)\n"
          "  --sat-budget F         max saturated fraction a recommendation may have (default 1e-4)\n"
          "  --jump-ratio R         flag amax_jump when amax > R * history max (default 4)\n"
          "  --underflow-warn F     flag underflow when jit flushes more than F of nonzeros (default 0.01)\n"
          "  --pow2                 floor every scale to a power of two\n"
          "  --cpu                  use the CPU reference even if a GPU is present\n"
          "  --device N             CUDA device ordinal (default 0)\n"
          "  --verify               run GPU and CPU and require bit identical results\n"
          "  --fail-on LIST         exit 4 if any step raises one of these flags (comma list)\n"
          "  --selftest             check the FP8 rounding model and backend parity, then exit\n",
          kMaxCandidates - 2);
}

static unsigned parse_flag_list(const std::string& list) {
  unsigned mask = 0;
  size_t pos = 0;
  while (pos <= list.size()) {
    const size_t comma = list.find(',', pos);
    const std::string tok = list.substr(pos, comma == std::string::npos ? std::string::npos : comma - pos);
    if (!tok.empty()) {
      bool found = false;
      for (const auto& f : kFlagNames)
        if (tok == f.name) { mask |= f.bit; found = true; }
      if (!found) throw std::invalid_argument("unknown flag in --fail-on: " + tok);
    }
    if (comma == std::string::npos) break;
    pos = comma + 1;
  }
  return mask;
}

static double parse_double(const char* s, const char* what) {
  char* end = nullptr;
  errno = 0;
  const double v = strtod(s, &end);
  if (errno || end == s || *end || !isfinite(v)) throw std::invalid_argument(std::string("bad value for ") + what + ": " + s);
  return v;
}

static long parse_long(const char* s, const char* what, long lo, long hi) {
  char* end = nullptr;
  errno = 0;
  const long v = strtol(s, &end, 10);
  if (errno || end == s || *end || v < lo || v > hi)
    throw std::invalid_argument(std::string("bad value for ") + what + ": " + s + " (range " + std::to_string(lo) +
                                ".." + std::to_string(hi) + ")");
  return v;
}

static Options parse_args(int argc, char** argv) {
  Options o;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    auto next = [&](const char* what) -> const char* {
      if (i + 1 >= argc) throw std::invalid_argument(std::string("missing value for ") + what);
      return argv[++i];
    };
    if (a == "--format") {
      const std::string v = next("--format");
      if (v == "e4m3") o.e5m2 = false;
      else if (v == "e5m2") o.e5m2 = true;
      else throw std::invalid_argument("--format must be e4m3 or e5m2");
    } else if (a == "--dtype") {
      const std::string v = next("--dtype");
      if (v == "f32") o.raw = RawDtype::F32;
      else if (v == "f16") o.raw = RawDtype::F16;
      else if (v == "bf16") o.raw = RawDtype::BF16;
      else throw std::invalid_argument("--dtype must be f32, f16 or bf16");
    } else if (a == "--history") o.history = (int)parse_long(next(a.c_str()), "--history", 1, 1 << 20);
    else if (a == "--margin") o.margin = (int)parse_long(next(a.c_str()), "--margin", -64, 64);
    else if (a == "--sweep") o.sweep = (int)parse_long(next(a.c_str()), "--sweep", 0, kMaxCandidates - 2);
    else if (a == "--sat-budget") o.sat_budget = parse_double(next(a.c_str()), "--sat-budget");
    else if (a == "--jump-ratio") o.jump_ratio = parse_double(next(a.c_str()), "--jump-ratio");
    else if (a == "--underflow-warn") o.underflow_warn = parse_double(next(a.c_str()), "--underflow-warn");
    else if (a == "--pow2") o.pow2 = true;
    else if (a == "--cpu") o.force_cpu = true;
    else if (a == "--verify") o.verify = true;
    else if (a == "--device") o.device = (int)parse_long(next(a.c_str()), "--device", 0, 1024);
    else if (a == "--fail-on") o.fail_mask = parse_flag_list(next("--fail-on"));
    else if (a == "--selftest") o.selftest = true;
    else if (a == "--synthetic") {
      const std::string v = next("--synthetic");
      unsigned long long n = 0, seed = 1;
      int steps = 0;
      if (sscanf(v.c_str(), "%llu:%d:%llu", &n, &steps, &seed) < 2 || n == 0 || steps <= 0 || n > (1ull << 34))
        throw std::invalid_argument("--synthetic needs N:STEPS[:SEED] with N and STEPS positive");
      o.synthetic = true; o.syn_n = (size_t)n; o.syn_steps = steps; o.syn_seed = seed;
    } else if (a == "-h" || a == "--help") { usage(stdout); exit(0); }
    else if (!a.empty() && a[0] == '-' && a != "-") throw std::invalid_argument("unknown option " + a);
    else o.inputs.push_back(a);
  }
  if (o.sat_budget < 0 || o.sat_budget > 1) throw std::invalid_argument("--sat-budget must be in [0, 1]");
  if (o.jump_ratio < 1) throw std::invalid_argument("--jump-ratio must be at least 1");
  if (!o.selftest && !o.synthetic && o.inputs.empty()) throw std::invalid_argument("no inputs given");
  if (o.synthetic && !o.inputs.empty()) throw std::invalid_argument("--synthetic and file inputs are exclusive");
  if (o.verify && o.force_cpu) throw std::invalid_argument("--verify and --cpu are exclusive");
  return o;
}

struct Candidate {
  std::string label;
  float scale;
};

int main(int argc, char** argv) {
  Options opt;
  try {
    opt = parse_args(argc, argv);
  } catch (const std::exception& e) {
    fprintf(stderr, "fp8cal: %s\n", e.what());
    usage(stderr);
    return 1;
  }
  if (opt.selftest) {
    try { return selftest(); }
    catch (const std::exception& e) { fprintf(stderr, "fp8cal: selftest error: %s\n", e.what()); return 2; }
  }

  std::unique_ptr<Backend> primary, reference;
  try {
#if FC_HAVE_CUDA
    int ndev = 0;
    const bool have_gpu = cudaGetDeviceCount(&ndev) == cudaSuccess && ndev > opt.device;
    if (opt.verify && !have_gpu) { fprintf(stderr, "fp8cal: --verify needs a CUDA device\n"); return 2; }
    if (!opt.force_cpu && have_gpu) primary.reset(new GpuBackend(opt.device));
    else if (!opt.force_cpu) fprintf(stderr, "fp8cal: no usable CUDA device, using the CPU reference\n");
#else
    if (opt.verify) { fprintf(stderr, "fp8cal: --verify needs a build made with nvcc\n"); return 2; }
#endif
    if (!primary) primary.reset(new CpuBackend());
    if (opt.verify) reference.reset(new CpuBackend());
  } catch (const std::exception& e) {
    fprintf(stderr, "fp8cal: backend init failed: %s\n", e.what());
    return 2;
  }

  const Fp8Params fmt = fp8_params(opt.e5m2);
  const double format_range_log2 = log2((double)fmt.fmax / (double)fmt.min_subnormal);
  std::deque<float> history;
  const int steps = opt.synthetic ? opt.syn_steps : (int)opt.inputs.size();
  unsigned seen_flags = 0;
  unsigned long long flagged_steps = 0;
  double worst_delayed_sat = 0.0;

  for (int step = 0; step < steps; ++step) {
    std::vector<float> x;
    std::string source;
    try {
      if (opt.synthetic) {
        x = synthetic_tensor(opt.syn_n, step, opt.syn_steps, opt.syn_seed);
        source = "synthetic:" + std::to_string(step);
      } else {
        source = opt.inputs[step];
        x = load_tensor(source, opt.raw);
      }
    } catch (const std::exception& e) {
      fprintf(stderr, "fp8cal: %s\n", e.what());
      return 1;
    }

    const uint64_t tensor_id = (uint64_t)step + 1;
    unsigned flags = 0;
    ScanStats sc;
    try {
      sc = run_scan(*primary, tensor_id, x);
      if (reference) {
        const std::string d = diff_scan(sc, run_scan(*reference, tensor_id, x));
        if (!d.empty()) { fprintf(stderr, "fp8cal: verify failed at step %d: %s\n", step, d.c_str()); return 3; }
      }
    } catch (const std::exception& e) {
      fprintf(stderr, "fp8cal: scan failed at step %d: %s\n", step, e.what());
      return 2;
    }

    if (sc.n == 0) flags |= kFlagEmpty;
    if (sc.p.nan) flags |= kFlagNan;
    if (sc.p.inf) flags |= kFlagInf;
    const float amax = sc.amax();
    if (sc.n && sc.p.finite_nonzero == 0) flags |= kFlagZeroTensor;

    float hist_max = 0.0f;
    for (float h : history) hist_max = std::max(hist_max, h);
    const bool have_history = !history.empty() && hist_max > 0.0f;
    if (!have_history) flags |= kFlagColdStart;
    if (have_history && amax > 0.0f && (double)amax > opt.jump_ratio * (double)hist_max) flags |= kFlagAmaxJump;

    double dyn_range_log2 = NAN;
    if (sc.p.finite_nonzero) {
      dyn_range_log2 = log2((double)amax / (double)sc.min_nonzero());
      if (dyn_range_log2 > format_range_log2) flags |= kFlagRangeExceedsFormat;
    }

    std::vector<Candidate> cands;
    if (sc.p.finite_nonzero) {
      const float jit = scale_for(amax, opt, fmt, flags);
      const float delayed = have_history ? scale_for(hist_max, opt, fmt, flags) : jit;
      cands.push_back({"delayed", delayed});
      cands.push_back({"jit", jit});
      for (int k = 1; k <= opt.sweep; ++k) {
        float s = ldexpf(jit, k);
        if (!(s <= ldexpf(1.0f, 127))) break;  // further clipping candidates would overflow the scale itself
        cands.push_back({"clip+" + std::to_string(k), s});
      }
    }

    QuantTotals qt;
    QuantJob job;
    job.fmt = fmt;
    job.count = (int)cands.size();
    for (int c = 0; c < kMaxCandidates; ++c) job.scale[c] = c < job.count ? cands[c].scale : 1.0f;
    if (job.count) {
      try {
        qt = run_quant(*primary, tensor_id, x, job);
        if (reference) {
          const std::string d = diff_quant(qt, run_quant(*reference, tensor_id, x, job), job.count);
          if (!d.empty()) { fprintf(stderr, "fp8cal: verify failed at step %d: %s\n", step, d.c_str()); return 3; }
        }
      } catch (const std::exception& e) {
        fprintf(stderr, "fp8cal: quantization pass failed at step %d: %s\n", step, e.what());
        return 2;
      }
    }

    const double nz = (double)sc.p.finite_nonzero;
    const double finite = (double)sc.finite();
    int rec = -1;
    if (job.count) {
      if (qt.sat[0] && have_history) flags |= kFlagDelayedSaturation;
      if (nz > 0 && (double)qt.flush[1] / nz > opt.underflow_warn) flags |= kFlagUnderflow;
      worst_delayed_sat = std::max(worst_delayed_sat, nz > 0 ? (double)qt.sat[0] / nz : 0.0);
      for (int c = 0; c < job.count; ++c) {
        const double sat_frac = nz > 0 ? (double)qt.sat[c] / nz : 0.0;
        if (sat_frac > opt.sat_budget) continue;
        if (rec < 0 || qt.err2[c] < qt.err2[rec] || (qt.err2[c] == qt.err2[rec] && cands[c].scale < cands[rec].scale))
          rec = c;
      }
      if (rec < 0) rec = 1;  // nothing met the budget: jit cannot saturate, fall back to it
    }

    // History update follows the usual training rule: a step with non finite
    // values is skipped by the loss scaler, so its amax must not poison the window.
    if (sc.n) {
      if (flags & (kFlagNan | kFlagInf)) flags |= kFlagHistorySkipped;
      else {
        history.push_back(amax);
        while ((int)history.size() > opt.history) history.pop_front();
      }
    }

    std::string line = "{\"step\":" + std::to_string(step) + ",\"source\":" + json_str(source) +
                       ",\"backend\":" + json_str(primary->name()) + ",\"format\":\"" + (opt.e5m2 ? "e5m2" : "e4m3") +
                       "\",\"n\":" + std::to_string(sc.n) + ",\"nan\":" + std::to_string(sc.p.nan) +
                       ",\"inf\":" + std::to_string(sc.p.inf) + ",\"zero\":" + std::to_string(sc.p.zero) +
                       ",\"amax\":" + json_num(amax) + ",\"min_nonzero\":" + json_num(sc.min_nonzero()) +
                       ",\"history_amax\":" + (have_history ? json_num(hist_max) : std::string("null")) +
                       ",\"dynamic_range_log2\":" + json_num(dyn_range_log2, 6) +
                       ",\"format_range_log2\":" + json_num(format_range_log2, 6) + ",\"candidates\":[";
    for (int c = 0; c < job.count; ++c) {
      const double mse = finite > 0 ? qt.err2[c] / finite : NAN;
      const double sqnr = qt.err2[c] > 0 ? 10.0 * log10(qt.sig2 / qt.err2[c]) : NAN;
      line += (c ? "," : "") + std::string("{\"label\":") + json_str(cands[c].label) +
              ",\"scale\":" + json_num(cands[c].scale) + ",\"saturated\":" + std::to_string(qt.sat[c]) +
              ",\"flushed\":" + std::to_string(qt.flush[c]) + ",\"subnormal\":" + std::to_string(qt.sub[c]) +
              ",\"mse\":" + json_num(mse, 17) + ",\"sqnr_db\":" + json_num(sqnr, 6) + "}";
    }
    line += "],\"recommended\":";
    line += rec >= 0 ? json_str(cands[rec].label) : std::string("null");
    line += ",\"recommended_scale\":" + (rec >= 0 ? json_num(cands[rec].scale) : std::string("null"));
    line += ",\"flags\":" + json_flags(flags) + "}";
    printf("%s\n", line.c_str());
    fflush(stdout);

    seen_flags |= flags;
    if (flags & opt.fail_mask) ++flagged_steps;
  }

  const int code = flagged_steps ? 4 : 0;
  printf("{\"summary\":true,\"steps\":%d,\"flags_seen\":%s,\"failing_steps\":%llu,\"worst_delayed_saturation_fraction\":%s,\"exit_code\":%d}\n",
         steps, json_flags(seen_flags).c_str(), flagged_steps, json_num(worst_delayed_sat).c_str(), code);
  return code;
}
