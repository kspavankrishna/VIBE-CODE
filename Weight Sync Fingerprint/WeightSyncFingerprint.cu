// WeightSyncFingerprint.cu
// Proves that two differently sharded copies of a model hold the same weights, without moving them.
//
// Build (GPU):      nvcc -O3 -std=c++17 WeightSyncFingerprint.cu -o wsf
// Build (library):  nvcc -O3 -std=c++17 -DWSF_NO_MAIN -shared -Xcompiler -fPIC WeightSyncFingerprint.cu -o libwsf.so
// Build (no CUDA):  g++ -O2 -std=c++17 -DWSF_CPU_SHIM -x c++ WeightSyncFingerprint.cu -o wsf_cpu
//
// Digest of a tensor with wire coefficients c_0 .. c_(m-1), for two evaluation points r in GF(2^61 - 1):
//     D(r) = sum over i of c_i * r^i
// i is the position in the logical, unsharded tensor. Any partition of the tensor therefore sums to the
// same D, and two different tensors collide on one point with probability at most (m - 1) / (2^61 - 1).

#ifdef WSF_CPU_SHIM
#include "CudaCpuShim.h"
#else
#include <cuda_runtime.h>
#endif

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cinttypes>
#include <climits>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

#ifdef WSF_CPU_SHIM
#define WSF_LAUNCH(kernel, blocks, threads, stream, ...) \
  cuda_shim::run((blocks), (threads), [&] { kernel(__VA_ARGS__); })
#else
#define WSF_LAUNCH(kernel, blocks, threads, stream, ...) \
  kernel<<<(blocks), (threads), 0, (stream)>>>(__VA_ARGS__)
#endif

#ifndef WSF_MAX_BLOCKS
#define WSF_MAX_BLOCKS 65536
#endif

namespace wsf {

using u32 = unsigned int;
using u64 = unsigned long long;
using i64 = long long;

constexpr int kMaxDims = 8;
constexpr int kPoints = 2;
constexpr int kPowWindows = 6;
constexpr int kPowWindowSize = 256;
constexpr int kTileLog2 = 11;
constexpr i64 kTileElems = i64{1} << kTileLog2;
constexpr int kLanes = 32;
constexpr int kWarpsPerBlock = 8;
constexpr int kBlockThreads = kLanes * kWarpsPerBlock;
constexpr u64 kMaxBlocks = WSF_MAX_BLOCKS;  // larger work loops inside the kernel
constexpr i64 kMaxElements = i64{1} << 46;
constexpr int kAccumWords = 6;  // lo0 hi0 lo1 hi1 count nonfinite
constexpr int kDefaultMaxBuckets = 256;
constexpr int kMaxMaxBuckets = 1 << 16;
constexpr size_t kMaxDecodedBuckets = 8;
constexpr size_t kArenaBytes = size_t{4} << 20;

// ---------------------------------------------------------------- field GF(2^61 - 1)

constexpr u64 kP = (u64{1} << 61) - 1;

__host__ __device__ inline u64 mul_hi(u64 a, u64 b) {
#ifdef __CUDA_ARCH__
  return __umul64hi(a, b);
#else
  return static_cast<u64>((static_cast<unsigned __int128>(a) * b) >> 64);
#endif
}

// Lazy reduction. Requires a < 2^61 + 8, b < 2^61 + 8 and c < 2^62. Returns a value congruent to
// a * b + c that is at most kP + 3, so the result can be fed straight back in as a.
__host__ __device__ inline u64 madd(u64 a, u64 b, u64 c) {
  const u64 lo = a * b;
  const u64 hi = mul_hi(a, b);
  const u64 s = (lo & kP) + ((hi << 3) | (lo >> 61)) + c;
  return (s & kP) + (s >> 61);
}

__host__ __device__ inline u64 canon(u64 x) {
  x = (x & kP) + (x >> 61);
  return x >= kP ? x - kP : x;
}

__host__ __device__ inline u64 mul(u64 a, u64 b) { return canon(madd(a, b, 0)); }
__host__ __device__ inline u64 add(u64 a, u64 b) { return canon(a + b); }
inline u64 sub(u64 a, u64 b) { return canon(canon(a) + kP - canon(b)); }

inline u64 pow_slow(u64 base, u64 e) {
  u64 r = 1;
  for (; e; e >>= 1, base = mul(base, base))
    if (e & 1) r = mul(r, base);
  return r;
}
inline u64 inverse(u64 a) { return pow_slow(a, kP - 2); }

struct PowTable {
  u64 t[kPoints][kPowWindows][kPowWindowSize];
};

__host__ __device__ inline u64 power(const PowTable* tab, int q, u64 e) {
  u64 r = tab->t[q][0][e & 255];
  e >>= 8;
  for (int w = 1; e; ++w, e >>= 8) {
    const u32 d = static_cast<u32>(e & 255);
    if (d) r = madd(r, tab->t[q][w][d], 0);
  }
  return r;
}

// Two distinct points in [2, kP). The seed is public to both sides of a comparison. Draw a fresh random
// one per run so the points are independent of whatever corrupted the weights.
inline void derive_points(u64 seed, u64 out[kPoints]) {
  u64 state = seed;
  int n = 0;
  while (n < kPoints) {
    state += 0x9E3779B97F4A7C15ull;
    u64 z = state;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    z = (z ^ (z >> 31)) >> 3;
    if (z < 2 || z >= kP || (n && z == out[0])) continue;
    out[n++] = z;
  }
}

inline void build_table(const u64 r[kPoints], PowTable* tab) {
  for (int q = 0; q < kPoints; ++q) {
    u64 base = r[q];
    for (int w = 0; w < kPowWindows; ++w) {
      u64 x = 1;
      for (int i = 0; i < kPowWindowSize; ++i, x = mul(x, base)) tab->t[q][w][i] = x;
      base = x;
    }
  }
}

// ---------------------------------------------------------------- element types

enum DType : int { kU8 = 0, kU16, kU32, kU64, kBF16, kF16, kF32, kF64, kDTypeCount };

inline const char* dtype_name(int d) {
  static const char* names[] = {"u8", "u16", "u32", "u64", "bf16", "f16", "f32", "f64"};
  return d >= 0 && d < kDTypeCount ? names[d] : "?";
}
inline int dtype_from_name(const std::string& s) {
  for (int d = 0; d < kDTypeCount; ++d)
    if (s == dtype_name(d)) return d;
  return -1;
}
inline int dtype_bytes(int d) {
  static const int b[] = {1, 2, 4, 8, 2, 2, 4, 8};
  return b[d];
}
// A 64 bit element does not fit in the field, so it occupies two consecutive coefficients.
__host__ __device__ inline int wire_words(int d) { return d == kU64 || d == kF64 ? 2 : 1; }

// Integer only float narrowing, round to nearest even. No FPU, so no flush to zero mode can change it.
__host__ __device__ inline u32 f32_to_bf16(u32 x) {
  if ((x & 0x7fffffffu) > 0x7f800000u) return 0x7fc0u;
  return (x + 0x7fffu + ((x >> 16) & 1u)) >> 16;
}

__host__ __device__ inline u32 f32_to_f16(u32 x) {
  const u32 sign = (x >> 16) & 0x8000u;
  const u32 a = x & 0x7fffffffu;
  if (a > 0x7f800000u) return 0x7e00u;
  if (a >= 0x477ff000u) return sign | 0x7c00u;
  if (a >= 0x38800000u) {
    const u32 v = a - 0x38000000u;
    return sign | ((v + 0xfffu + ((v >> 13) & 1u)) >> 13);
  }
  if (a < 0x33000000u) return sign;
  const u32 shift = 126u - (a >> 23);
  const u32 mant = (a & 0x7fffffu) | 0x800000u;
  u32 h = mant >> shift;
  const u32 rest = mant & ((1u << shift) - 1u);
  const u32 half = 1u << (shift - 1u);
  if (rest > half || (rest == half && (h & 1u))) ++h;
  return sign | h;
}

template <int D> struct Raw;
template <> struct Raw<kU8> { using type = unsigned char; };
template <> struct Raw<kU16> { using type = unsigned short; };
template <> struct Raw<kU32> { using type = unsigned int; };
template <> struct Raw<kU64> { using type = unsigned long long; };
template <> struct Raw<kBF16> { using type = unsigned short; };
template <> struct Raw<kF16> { using type = unsigned short; };
template <> struct Raw<kF32> { using type = unsigned int; };
template <> struct Raw<kF64> { using type = unsigned long long; };

// Wire bits of one element. Every NaN collapses to one pattern because NaN payloads are not preserved by
// casts and collectives. Minus zero is kept distinct from plus zero.
template <int From, int To>
__host__ __device__ inline u64 to_wire(typename Raw<From>::type raw, bool* nonfinite) {
  u64 x = raw;
  if constexpr (From == kF32 && To == kBF16) x = f32_to_bf16(static_cast<u32>(raw));
  if constexpr (From == kF32 && To == kF16) x = f32_to_f16(static_cast<u32>(raw));
  if constexpr (From == kBF16 && To == kF32) x = static_cast<u64>(raw) << 16;
  bool special = false, nan = false;
  if constexpr (To == kBF16) {
    special = (x & 0x7f80u) == 0x7f80u;
    nan = special && (x & 0x7fu);
    if (nan) x = 0x7fc0u;
  } else if constexpr (To == kF16) {
    special = (x & 0x7c00u) == 0x7c00u;
    nan = special && (x & 0x3ffu);
    if (nan) x = 0x7e00u;
  } else if constexpr (To == kF32) {
    special = (x & 0x7f800000u) == 0x7f800000u;
    nan = special && (x & 0x7fffffu);
    if (nan) x = 0x7fc00000u;
  } else if constexpr (To == kF64) {
    special = (x & 0x7ff0000000000000ull) == 0x7ff0000000000000ull;
    nan = special && (x & 0xfffffffffffffull);
    if (nan) x = 0x7ff8000000000000ull;
  }
  *nonfinite = special;
  return x;
}

// Every supported (memory dtype, wire dtype) pair.
#define WSF_FOR_EACH_CONVERSION(X) \
  X(kU8, kU8) X(kU16, kU16) X(kU32, kU32) X(kU64, kU64) X(kBF16, kBF16) X(kF16, kF16) \
  X(kF32, kF32) X(kF64, kF64) X(kF32, kBF16) X(kF32, kF16) X(kBF16, kF32)

inline bool conversion_supported(int from, int to) {
#define WSF_CASE(F, T) if (from == F && to == T) return true;
  WSF_FOR_EACH_CONVERSION(WSF_CASE)
#undef WSF_CASE
  return false;
}

// ---------------------------------------------------------------- shard geometry

// A shard is a box inside the logical tensor plus the memory strides that hold it. make_view folds it to
// runs: stretches where the logical index grows by one and the memory index grows by run_stride.
struct View {
  const void* data;
  int outer_dims;
  i64 outer_ext[kMaxDims];
  i64 outer_global[kMaxDims];
  i64 outer_mem[kMaxDims];
  i64 run_len;
  i64 run_stride;
  i64 global0;
  u64 items;  // runs * slots
  u32 slots;  // tiles a run can touch
  int bucket_log2;
  i64 first_bucket;
  int words;
};

struct Shard {
  std::string name;
  int wire = 0;
  std::vector<i64> shape, offset, extent;
  i64 total = 0;   // elements in the logical tensor
  i64 volume = 0;  // elements in this shard
  int bucket_log2 = kTileLog2;
  i64 first_bucket = 0;
  struct Bucket {
    u64 d[kPoints];
    u64 count;
    u64 nonfinite;
  };
  std::vector<Bucket> buckets;
};

inline i64 checked_product(const std::vector<i64>& v, const char* what) {
  i64 p = 1;
  bool zero = false;
  for (i64 x : v) {
    if (x < 0) throw std::invalid_argument(std::string(what) + " has a negative size");
    if (x == 0) zero = true;
    else if (p > kMaxElements / x) throw std::invalid_argument(std::string(what) + " exceeds 2^46 elements");
    else p *= x;
  }
  return zero ? 0 : p;
}

inline int bucket_log2_for(i64 total, int max_buckets) {
  int s = kTileLog2;
  while (total > 0 && ((total - 1) >> s) + 1 > max_buckets) ++s;
  return s;
}

// Fills the derived fields of a shard and checks that the box is inside the tensor.
inline void finish_geometry(Shard* s, int max_buckets) {
  const size_t nd = s->shape.size();
  if (nd > static_cast<size_t>(kMaxDims)) throw std::invalid_argument("more than 8 dimensions");
  if (s->offset.size() != nd || s->extent.size() != nd)
    throw std::invalid_argument("shape, offset and extent must have the same rank");
  s->total = checked_product(s->shape, "shape");
  s->volume = checked_product(s->extent, "extent");
  for (size_t d = 0; d < nd; ++d)
    if (s->offset[d] < 0 || s->offset[d] > s->shape[d] || s->extent[d] > s->shape[d] - s->offset[d])
      throw std::invalid_argument("shard box leaves the tensor in dimension " + std::to_string(d));
  s->bucket_log2 = bucket_log2_for(s->total, max_buckets);
  s->first_bucket = 0;
  s->buckets.clear();
  if (s->volume == 0) return;
  i64 lo = 0, hi = 0, g = 1;
  for (size_t d = nd; d-- > 0;) {
    lo += s->offset[d] * g;
    hi += (s->offset[d] + s->extent[d] - 1) * g;
    g *= s->shape[d];
  }
  s->first_bucket = lo >> s->bucket_log2;
  s->buckets.assign(static_cast<size_t>((hi >> s->bucket_log2) - s->first_bucket + 1), Shard::Bucket{});
}

inline View make_view(const Shard& s, const void* data, const std::vector<i64>& strides) {
  struct Dim { i64 ext, global, mem; };
  std::vector<Dim> dims;  // outermost first
  View v{};
  v.data = data;
  v.bucket_log2 = s.bucket_log2;
  v.first_bucket = s.first_bucket;
  v.words = wire_words(s.wire);
  i64 g = 1;
  std::vector<i64> gs(s.shape.size());
  for (size_t d = s.shape.size(); d-- > 0; g *= s.shape[d]) gs[d] = g;
  for (size_t d = 0; d < s.shape.size(); ++d) {
    v.global0 += s.offset[d] * gs[d];
    if (s.extent[d] == 1) continue;
    const Dim cur{s.extent[d], gs[d], strides[d]};
    if (!dims.empty() && dims.back().global == cur.ext * cur.global && dims.back().mem == cur.ext * cur.mem)
      dims.back() = Dim{dims.back().ext * cur.ext, cur.global, cur.mem};
    else
      dims.push_back(cur);
  }
  v.run_len = 1;
  v.run_stride = 1;
  if (!dims.empty() && dims.back().global == 1) {
    v.run_len = dims.back().ext;
    v.run_stride = dims.back().mem;
    dims.pop_back();
  }
  u64 runs = 1;
  v.outer_dims = static_cast<int>(dims.size());
  for (int d = 0; d < v.outer_dims; ++d) {
    v.outer_ext[d] = dims[d].ext;
    v.outer_global[d] = dims[d].global;
    v.outer_mem[d] = dims[d].mem;
    runs *= static_cast<u64>(dims[d].ext);
  }
  v.slots = static_cast<u32>((v.run_len + kTileElems - 2) / kTileElems + 1);
  if (v.outer_dims == 0)  // a single run has a known start, so no slot has to be speculative
    v.slots = static_cast<u32>(((v.global0 + v.run_len - 1) >> kTileLog2) - (v.global0 >> kTileLog2) + 1);
  v.items = runs * v.slots;
  return v;
}

struct Tile {
  i64 global;  // logical index of the first element
  i64 mem;     // memory index of the first element
  int n;
};

// Tiles are aligned to kTileElems in logical index space, so a tile never straddles a bucket.
__host__ __device__ inline bool locate_tile(const View& v, u64 item, Tile* t) {
  u64 run = item / v.slots;
  const i64 slot = static_cast<i64>(item % v.slots);
  i64 g = v.global0, m = 0;
  for (int d = v.outer_dims - 1; d >= 0; --d) {
    const u64 ext = static_cast<u64>(v.outer_ext[d]);
    const i64 c = static_cast<i64>(d ? run % ext : run);
    if (d) run /= ext;
    g += c * v.outer_global[d];
    m += c * v.outer_mem[d];
  }
  const i64 cell = (g >> kTileLog2) + slot;
  const i64 cell_lo = cell << kTileLog2, cell_hi = (cell + 1) << kTileLog2;
  const i64 lo = g > cell_lo ? g : cell_lo;
  const i64 hi = g + v.run_len < cell_hi ? g + v.run_len : cell_hi;
  if (lo >= hi) return false;
  t->global = lo;
  t->mem = m + (lo - g) * v.run_stride;
  t->n = static_cast<int>(hi - lo);
  return true;
}

struct Partial {
  u64 d[kPoints];
  u32 nonfinite;
};

// Lane L of a warp owns elements L, L+32, L+64 ... of the tile, so a warp reads 32 neighbours at a time.
// Horner runs from the far end in powers of r^32 and the lane offset is multiplied in once at the end.
template <int From, int To>
__host__ __device__ inline Partial lane_digest(const View& v, const PowTable* tab, const Tile& t, int lane) {
  using R = typename Raw<From>::type;
  constexpr int words = To == kU64 || To == kF64 ? 2 : 1;
  Partial out;
  out.nonfinite = 0;
  u64 acc0 = 0, acc1 = 0;
  if (lane < t.n) {
    const R* base = static_cast<const R*>(v.data) + t.mem;
    const u64 step0 = tab->t[0][0][kLanes * words];
    const u64 step1 = tab->t[1][0][kLanes * words];
    const u64 r0 = tab->t[0][0][1];
    const u64 r1 = tab->t[1][0][1];
    for (int e = lane + ((t.n - 1 - lane) / kLanes) * kLanes; e >= 0; e -= kLanes) {
      bool bad;
      const u64 x = to_wire<From, To>(base[e * v.run_stride], &bad);
      out.nonfinite += bad ? 1u : 0u;
      if constexpr (words == 2) {
        const u64 lo = x & 0xffffffffull, hi = x >> 32;
        acc0 = madd(acc0, step0, madd(hi, r0, lo));
        acc1 = madd(acc1, step1, madd(hi, r1, lo));
      } else {
        acc0 = madd(acc0, step0, x);
        acc1 = madd(acc1, step1, x);
      }
    }
    const u64 e0 = static_cast<u64>(t.global + lane) * words;
    acc0 = canon(madd(acc0, power(tab, 0, e0), 0));
    acc1 = canon(madd(acc1, power(tab, 1, e0), 0));
  }
  out.d[0] = acc0;
  out.d[1] = acc1;
  return out;
}

// ---------------------------------------------------------------- kernel

// One warp per tile. Modular addition commutes and the halves of each value are accumulated in separate
// 64 bit counters that cannot overflow before 2^32 additions, so atomic ordering cannot change the result.
template <int From, int To>
__global__ void digest_kernel(View v, const PowTable* tab, u64* accum) {
  const int lane = threadIdx.x & (kLanes - 1);
  const int warp = threadIdx.x / kLanes;
  const u64 stride = static_cast<u64>(gridDim.x) * kWarpsPerBlock;
  for (u64 item = static_cast<u64>(blockIdx.x) * kWarpsPerBlock + warp; item < v.items; item += stride) {
    Tile t;
    if (!locate_tile(v, item, &t)) continue;
    Partial p = lane_digest<From, To>(v, tab, t, lane);
    for (int m = kLanes / 2; m > 0; m >>= 1) {
      p.d[0] = add(p.d[0], __shfl_xor_sync(0xffffffffu, p.d[0], m));
      p.d[1] = add(p.d[1], __shfl_xor_sync(0xffffffffu, p.d[1], m));
      p.nonfinite += __shfl_xor_sync(0xffffffffu, p.nonfinite, m);
    }
    if (lane == 0) {
      u64* a = accum + ((t.global >> v.bucket_log2) - v.first_bucket) * kAccumWords;
      atomicAdd(a + 0, p.d[0] & 0xffffffffull);
      atomicAdd(a + 1, p.d[0] >> 32);
      atomicAdd(a + 2, p.d[1] & 0xffffffffull);
      atomicAdd(a + 3, p.d[1] >> 32);
      atomicAdd(a + 4, static_cast<u64>(t.n));
      if (p.nonfinite) atomicAdd(a + 5, static_cast<u64>(p.nonfinite));
    }
  }
}

template <int From, int To>
void digest_host(const View& v, const PowTable* tab, u64* accum) {
  for (u64 item = 0; item < v.items; ++item) {
    Tile t;
    if (!locate_tile(v, item, &t)) continue;
    u64* a = accum + ((t.global >> v.bucket_log2) - v.first_bucket) * kAccumWords;
    for (int lane = 0; lane < kLanes && lane < t.n; ++lane) {
      const Partial p = lane_digest<From, To>(v, tab, t, lane);
      a[0] += p.d[0] & 0xffffffffull;
      a[1] += p.d[0] >> 32;
      a[2] += p.d[1] & 0xffffffffull;
      a[3] += p.d[1] >> 32;
      a[5] += p.nonfinite;
    }
    a[4] += static_cast<u64>(t.n);
  }
}

inline void unpack_accum(const u64* accum, Shard* s) {
  u64 seen = 0;
  for (size_t b = 0; b < s->buckets.size(); ++b) {
    const u64* a = accum + b * kAccumWords;
    for (int q = 0; q < kPoints; ++q)
      s->buckets[b].d[q] = canon(madd(canon(a[2 * q + 1]), u64{1} << 32, canon(a[2 * q])));
    s->buckets[b].count = a[4];
    s->buckets[b].nonfinite = a[5];
    seen += a[4];
  }
  if (seen != static_cast<u64>(s->volume))
    throw std::runtime_error("internal: tensor '" + s->name + "' hashed " + std::to_string(seen) + " of " +
                             std::to_string(s->volume) + " elements");
}

// ---------------------------------------------------------------- manifest

struct Manifest {
  u64 seed = 0;
  int max_buckets = kDefaultMaxBuckets;
  std::string source;
  std::vector<Shard> shards;
};

inline std::string escape(const std::string& s) {
  static const char* hex = "0123456789abcdef";
  std::string o;
  for (unsigned char c : s) {
    if (c > 32 && c < 127 && c != '%') o += static_cast<char>(c);
    else { o += '%'; o += hex[c >> 4]; o += hex[c & 15]; }
  }
  return o.empty() ? "%" : o;
}

inline std::string unescape(const std::string& s) {
  if (s == "%") return "";
  auto nib = [](char c) -> int {
    return c >= '0' && c <= '9' ? c - '0' : c >= 'a' && c <= 'f' ? c - 'a' + 10 : -1;
  };
  std::string o;
  for (size_t i = 0; i < s.size(); ++i) {
    if (s[i] != '%') { o += s[i]; continue; }
    if (i + 2 >= s.size() || nib(s[i + 1]) < 0 || nib(s[i + 2]) < 0) throw std::runtime_error("bad escape");
    o += static_cast<char>(nib(s[i + 1]) * 16 + nib(s[i + 2]));
    i += 2;
  }
  return o;
}

inline u64 fnv1a(const char* p, size_t n) {
  u64 h = 0xcbf29ce484222325ull;
  for (size_t i = 0; i < n; ++i) h = (h ^ static_cast<unsigned char>(p[i])) * 0x100000001b3ull;
  return h;
}

inline std::string serialize(const Manifest& m) {
  char buf[128];
  std::string o;
  snprintf(buf, sizeof buf, "WSF1 %llx %d ", m.seed, m.max_buckets);
  o += buf + escape(m.source) + "\n";
  for (const Shard& s : m.shards) {
    o += "T " + escape(s.name) + " " + dtype_name(s.wire) + " " + std::to_string(s.shape.size());
    for (const auto* v : {&s.shape, &s.offset, &s.extent})
      for (i64 x : *v) o += " " + std::to_string(x);
    for (const auto& b : s.buckets) {
      snprintf(buf, sizeof buf, " %llx:%llx:%llx:%llx", b.d[0], b.d[1], b.count, b.nonfinite);
      o += buf;
    }
    o += "\n";
  }
  snprintf(buf, sizeof buf, "E %zu %llx\n", m.shards.size(), fnv1a(o.data(), o.size()));
  return o + buf;
}

class Tokens {
 public:
  Tokens(const char* p, const char* end) : p_(p), end_(end) {}
  std::string next() {
    while (p_ < end_ && *p_ == ' ') ++p_;
    const char* s = p_;
    while (p_ < end_ && *p_ != ' ') ++p_;
    if (s == p_) throw std::runtime_error("line ends early");
    return std::string(s, p_);
  }
  static u64 number(const std::string& t, int base) {
    u64 v = 0;
    if (t.empty()) throw std::runtime_error("empty number");
    for (char c : t) {
      int d = c >= '0' && c <= '9' ? c - '0' : c >= 'a' && c <= 'f' ? c - 'a' + 10 : 99;
      if (d >= base || v > (ULLONG_MAX - static_cast<u64>(d)) / static_cast<u64>(base))
        throw std::runtime_error("bad number '" + t + "'");
      v = v * static_cast<u64>(base) + static_cast<u64>(d);
    }
    return v;
  }
  u64 next_number(int base) { return number(next(), base); }
  bool done() {
    while (p_ < end_ && *p_ == ' ') ++p_;
    return p_ == end_;
  }

 private:
  const char* p_;
  const char* end_;
};

inline Manifest parse_manifest(const std::string& text) {
  if (text.compare(0, 5, "WSF1 ") != 0) throw std::runtime_error("not a WSF1 manifest");
  const size_t tail = text.size() < 2 ? std::string::npos : text.rfind('\n', text.size() - 2);
  if (text.empty() || text.back() != '\n' || tail == std::string::npos || text[tail + 1] != 'E')
    throw std::runtime_error("truncated: no end record");
  Tokens end(text.data() + tail + 1, text.data() + text.size() - 1);
  end.next();
  const u64 records = end.next_number(10);
  if (end.next_number(16) != fnv1a(text.data(), tail + 1)) throw std::runtime_error("checksum mismatch");

  Manifest m;
  size_t pos = 0, line_no = 0;
  while (pos <= tail) {
    const size_t nl = text.find('\n', pos);
    Tokens tk(text.data() + pos, text.data() + nl);
    pos = nl + 1;
    ++line_no;
    try {
      const std::string kind = tk.next();
      if (line_no == 1) {
        m.seed = tk.next_number(16);
        const u64 mb = tk.next_number(10);
        if (mb < 1 || mb > static_cast<u64>(kMaxMaxBuckets)) throw std::runtime_error("bad bucket limit");
        m.max_buckets = static_cast<int>(mb);
        m.source = unescape(tk.next());
        continue;
      }
      if (kind != "T") throw std::runtime_error("unknown record '" + kind + "'");
      Shard s;
      s.name = unescape(tk.next());
      s.wire = dtype_from_name(tk.next());
      if (s.wire < 0) throw std::runtime_error("unknown dtype");
      const u64 nd = tk.next_number(10);
      if (nd > static_cast<u64>(kMaxDims)) throw std::runtime_error("too many dimensions");
      for (auto* v : {&s.shape, &s.offset, &s.extent})
        for (u64 d = 0; d < nd; ++d) {
          const u64 x = tk.next_number(10);
          if (x > static_cast<u64>(kMaxElements)) throw std::runtime_error("dimension too large");
          v->push_back(static_cast<i64>(x));
        }
      finish_geometry(&s, m.max_buckets);
      u64 seen = 0;
      for (auto& b : s.buckets) {
        const std::string t = tk.next();
        const size_t c1 = t.find(':'), c2 = t.find(':', c1 + 1), c3 = t.find(':', c2 + 1);
        if (c1 == std::string::npos || c2 == std::string::npos || c3 == std::string::npos)
          throw std::runtime_error("bad bucket");
        b.d[0] = Tokens::number(t.substr(0, c1), 16);
        b.d[1] = Tokens::number(t.substr(c1 + 1, c2 - c1 - 1), 16);
        b.count = Tokens::number(t.substr(c2 + 1, c3 - c2 - 1), 16);
        b.nonfinite = Tokens::number(t.substr(c3 + 1), 16);
        if (b.d[0] >= kP || b.d[1] >= kP || b.count > (u64{1} << s.bucket_log2) || b.nonfinite > b.count)
          throw std::runtime_error("bucket out of range");
        seen += b.count;
      }
      if (seen != static_cast<u64>(s.volume)) throw std::runtime_error("bucket counts do not match the shard");
      if (!tk.done()) throw std::runtime_error("trailing data");
      m.shards.push_back(std::move(s));
    } catch (const std::exception& e) {
      throw std::runtime_error("line " + std::to_string(line_no) + ": " + e.what());
    }
  }
  if (records != m.shards.size()) throw std::runtime_error("record count mismatch");
  return m;
}

inline Manifest load_manifest(const std::string& path) {
  std::unique_ptr<FILE, int (*)(FILE*)> f(fopen(path.c_str(), "rb"), fclose);
  if (!f) throw std::runtime_error(path + ": " + strerror(errno));
  std::string text;
  char buf[1 << 16];
  while (size_t n = fread(buf, 1, sizeof buf, f.get())) text.append(buf, n);
  if (ferror(f.get())) throw std::runtime_error(path + ": read error");
  try {
    Manifest m = parse_manifest(text);
    if (m.source.empty()) m.source = path;
    return m;
  } catch (const std::exception& e) {
    throw std::runtime_error(path + ": " + e.what());
  }
}

// Written beside the target, synced and renamed, so a reader sees a whole manifest or none.
inline void save_manifest(const Manifest& m, const std::string& path) {
  const std::string text = serialize(m), tmp = path + ".tmp." + std::to_string(getpid());
  const int fd = open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) throw std::runtime_error(tmp + ": " + strerror(errno));
  size_t done = 0;
  int err = 0;
  while (done < text.size()) {
    const ssize_t n = write(fd, text.data() + done, text.size() - done);
    if (n < 0 && errno == EINTR) continue;
    if (n < 0) { err = errno; break; }
    done += static_cast<size_t>(n);
  }
  if (!err && fsync(fd) != 0) err = errno;
  if (close(fd) != 0 && !err) err = errno;
  if (!err && rename(tmp.c_str(), path.c_str()) != 0) err = errno;
  if (err) {
    unlink(tmp.c_str());
    throw std::runtime_error(path + ": " + strerror(err));
  }
}

// ---------------------------------------------------------------- session

inline void check(cudaError_t rc, const char* what) {
  if (rc != cudaSuccess) throw std::runtime_error(std::string(what) + ": " + cudaGetErrorString(rc));
}

// Collects fingerprints for one rank. With a device, add() only queues kernels on the given stream and
// finish() does a single synchronisation for the whole model. Without a device it hashes host memory.
class Session {
 public:
  Session(u64 seed, std::string source, int max_buckets, bool on_device, cudaStream_t stream)
      : on_device_(on_device), stream_(stream), table_(new PowTable) {
    if (max_buckets < 1 || max_buckets > kMaxMaxBuckets) throw std::invalid_argument("max_buckets out of range");
    manifest_.seed = seed;
    manifest_.source = std::move(source);
    manifest_.max_buckets = max_buckets;
    u64 r[kPoints];
    derive_points(seed, r);
    build_table(r, table_.get());
    if (on_device_) {
      check(cudaGetDevice(&device_), "cudaGetDevice");
      check(cudaMalloc(reinterpret_cast<void**>(&d_table_), sizeof(PowTable)), "allocate power table");
      const cudaError_t rc = cudaMemcpy(d_table_, table_.get(), sizeof(PowTable), cudaMemcpyHostToDevice);
      if (rc != cudaSuccess) {
        cudaFree(d_table_);
        check(rc, "upload power table");
      }
    }
  }
  Session(const Session&) = delete;
  Session& operator=(const Session&) = delete;
  ~Session() {
    if (!on_device_) return;
    cudaStreamSynchronize(stream_);
    for (const Arena& a : arenas_) cudaFree(a.ptr);
    cudaFree(d_table_);
  }

  // strides are in elements of the memory dtype. Empty means densely packed row major. The memory must
  // stay unchanged until finish() returns, or until later work on the same stream overwrites it.
  void add(const std::string& name, const void* data, int dtype, int wire, std::vector<i64> shape,
           std::vector<i64> offset, std::vector<i64> extent, std::vector<i64> strides) {
    if (finished_) throw std::logic_error("add after finish");
    if (dtype < 0 || dtype >= kDTypeCount || wire < 0 || wire >= kDTypeCount || !conversion_supported(dtype, wire))
      throw std::invalid_argument(name + ": cannot hash " + dtype_name(dtype) + " memory as " + dtype_name(wire));
    Shard s;
    s.name = name;
    s.wire = wire;
    s.shape = std::move(shape);
    s.offset = std::move(offset);
    s.extent = std::move(extent);
    try {
      finish_geometry(&s, manifest_.max_buckets);
    } catch (const std::exception& e) {
      throw std::invalid_argument(name + ": " + e.what());
    }
    if (strides.empty()) {
      strides.assign(s.extent.size(), 1);
      for (size_t d = s.extent.size(); d-- > 1;) strides[d - 1] = strides[d] * std::max<i64>(1, s.extent[d]);
    }
    if (strides.size() != s.extent.size()) throw std::invalid_argument(name + ": strides have the wrong rank");
    Pending p{};
    if (s.volume > 0) {
      if (!data) throw std::invalid_argument(name + ": null data pointer");
      if (reinterpret_cast<uintptr_t>(data) % static_cast<uintptr_t>(dtype_bytes(dtype)))
        throw std::invalid_argument(name + ": misaligned data pointer");
      const View v = make_view(s, data, strides);
      if (on_device_) p = launch(v, dtype, wire, s.buckets.size());
      else run_host(v, dtype, wire, &s);
    }
    manifest_.shards.push_back(std::move(s));
    pending_.push_back(p);
  }

  const Manifest& finish() {
    if (finished_) return manifest_;
    if (on_device_) {
      require_device();
      std::vector<std::vector<u64>> host(arenas_.size());
      for (size_t i = 0; i < arenas_.size(); ++i) {
        host[i].resize(arenas_[i].used);
        if (arenas_[i].used)
          check(cudaMemcpyAsync(host[i].data(), arenas_[i].ptr, arenas_[i].used * sizeof(u64),
                                cudaMemcpyDeviceToHost, stream_), "read back digests");
      }
      check(cudaStreamSynchronize(stream_), "wait for digests");
      for (size_t i = 0; i < pending_.size(); ++i)
        if (pending_[i].words) unpack_accum(host[pending_[i].arena].data() + pending_[i].offset, &manifest_.shards[i]);
    }
    finished_ = true;
    return manifest_;
  }

 private:
  struct Arena { u64* ptr; size_t capacity, used; };
  struct Pending { size_t arena, offset, words; };

  void require_device() const {
    int now = -1;
    check(cudaGetDevice(&now), "cudaGetDevice");
    if (now != device_)
      throw std::logic_error("session was opened on device " + std::to_string(device_) + " but device " +
                             std::to_string(now) + " is current");
  }

  Pending launch(const View& v, int dtype, int wire, size_t buckets) {
    require_device();
    const size_t words = buckets * kAccumWords;
    if (arenas_.empty() || arenas_.back().capacity - arenas_.back().used < words) {
      Arena a{nullptr, std::max(kArenaBytes / sizeof(u64), words), 0};
      check(cudaMalloc(reinterpret_cast<void**>(&a.ptr), a.capacity * sizeof(u64)), "allocate digest arena");
      arenas_.push_back(a);
    }
    Arena& a = arenas_.back();
    const Pending p{arenas_.size() - 1, a.used, words};
    u64* accum = a.ptr + a.used;
    check(cudaMemsetAsync(accum, 0, words * sizeof(u64), stream_), "clear digests");
    const unsigned blocks = static_cast<unsigned>(std::min((v.items + kWarpsPerBlock - 1) / kWarpsPerBlock, kMaxBlocks));
#define WSF_CASE(F, T) \
    if (dtype == F && wire == T) WSF_LAUNCH((digest_kernel<F, T>), blocks, kBlockThreads, stream_, v, d_table_, accum);
    WSF_FOR_EACH_CONVERSION(WSF_CASE)
#undef WSF_CASE
    check(cudaGetLastError(), "launch digest kernel");
    a.used += words;
    return p;
  }

  void run_host(const View& v, int dtype, int wire, Shard* s) {
    std::vector<u64> accum(s->buckets.size() * kAccumWords);
#define WSF_CASE(F, T) \
    if (dtype == F && wire == T) digest_host<F, T>(v, table_.get(), accum.data());
    WSF_FOR_EACH_CONVERSION(WSF_CASE)
#undef WSF_CASE
    unpack_accum(accum.data(), s);
  }

  bool on_device_;
  bool finished_ = false;
  int device_ = -1;
  cudaStream_t stream_;
  std::unique_ptr<PowTable> table_;
  PowTable* d_table_ = nullptr;
  Manifest manifest_;
  std::vector<Arena> arenas_;
  std::vector<Pending> pending_;
};

// ---------------------------------------------------------------- comparison

struct Box { std::vector<i64> lo, hi; };

inline Box box_of(const Shard& s) {
  Box b{s.offset, s.offset};
  for (size_t d = 0; d < s.extent.size(); ++d) b.hi[d] += s.extent[d];
  return b;
}
inline bool boxes_intersect(const Box& a, const Box& b) {
  for (size_t d = 0; d < a.lo.size(); ++d)
    if (std::max(a.lo[d], b.lo[d]) >= std::min(a.hi[d], b.hi[d])) return false;
  return true;
}
inline std::string box_text(const Box& b) {
  std::string o = "[";
  for (size_t d = 0; d < b.lo.size(); ++d)
    o += (d ? ", " : "") + std::to_string(b.lo[d]) + ":" + std::to_string(b.hi[d]);
  return o + "]";
}
inline std::string list_text(const std::vector<i64>& v) {
  std::string o = "[";
  for (size_t d = 0; d < v.size(); ++d) o += (d ? ", " : "") + std::to_string(v[d]);
  return o + "]";
}

// Subtracts every shard box from the full tensor. Returns how many elements nobody holds and the first
// box of them. Exact, and still right when shards overlap.
inline i64 find_gap(const std::vector<i64>& shape, const std::vector<Box>& held, Box* first) {
  std::vector<Box> left{Box{std::vector<i64>(shape.size(), 0), shape}};
  for (const Box& h : held) {
    std::vector<Box> next;
    for (Box piece : left) {
      if (!boxes_intersect(piece, h)) { next.push_back(piece); continue; }
      for (size_t d = 0; d < shape.size(); ++d) {
        if (piece.lo[d] < h.lo[d]) { Box s = piece; s.hi[d] = h.lo[d]; next.push_back(s); piece.lo[d] = h.lo[d]; }
        if (piece.hi[d] > h.hi[d]) { Box s = piece; s.lo[d] = h.hi[d]; next.push_back(s); piece.hi[d] = h.hi[d]; }
      }
    }
    left.swap(next);
  }
  i64 absent = 0;
  for (const Box& b : left) {
    i64 v = 1;
    for (size_t d = 0; d < shape.size(); ++d) v *= b.hi[d] - b.lo[d];
    if (v && (!absent || b.lo < first->lo)) *first = b;
    absent += v;
  }
  return absent;
}

// One tensor reassembled from every manifest of one side.
struct Merged {
  struct Piece { const Shard* shard; std::string sources; };
  const Shard* first = nullptr;
  std::vector<Piece> pieces;  // one per distinct box
  std::vector<Shard::Bucket> buckets;
  std::vector<std::string> problems;
  bool shape_conflict = false;
};
using Side = std::map<std::string, Merged>;

inline Side merge_side(const std::vector<Manifest>& manifests) {
  struct Copy { const Shard* shard; const Manifest* from; };
  std::map<std::string, std::vector<Copy>> by_name;
  for (const Manifest& m : manifests)
    for (const Shard& s : m.shards) by_name[s.name].push_back({&s, &m});

  Side side;
  for (auto& [name, copies] : by_name) {
    Merged& t = side[name];
    t.first = copies[0].shard;
    std::map<std::pair<std::vector<i64>, std::vector<i64>>, std::vector<Copy>> boxes;
    for (const Copy& c : copies) {
      if (c.shard->shape != t.first->shape || c.shard->wire != t.first->wire) {
        t.problems.push_back("SHAPE    " + c.from->source + " declares " + dtype_name(c.shard->wire) + " " +
                             list_text(c.shard->shape) + ", " + copies[0].from->source + " declares " +
                             dtype_name(t.first->wire) + " " + list_text(t.first->shape));
        t.shape_conflict = true;
        break;
      }
      if (c.shard->volume > 0) boxes[{c.shard->offset, c.shard->extent}].push_back(c);
    }
    if (t.shape_conflict) continue;

    for (auto& [key, replicas] : boxes) {
      // Copies of the same box must agree. The largest agreeing group represents it in the comparison.
      std::vector<std::vector<Copy>> groups;
      for (const Copy& c : replicas) {
        auto same = [&](const std::vector<Copy>& g) {
          const auto &a = g[0].shard->buckets, &b = c.shard->buckets;
          for (size_t i = 0; i < a.size(); ++i)
            if (a[i].d[0] != b[i].d[0] || a[i].d[1] != b[i].d[1]) return false;
          return true;
        };
        auto it = std::find_if(groups.begin(), groups.end(), same);
        if (it == groups.end()) groups.push_back({c});
        else it->push_back(c);
      }
      std::stable_sort(groups.begin(), groups.end(), [](const auto& a, const auto& b) { return a.size() > b.size(); });
      auto names = [](const std::vector<Copy>& g) {
        std::string o;
        for (size_t i = 0; i < g.size() && i < 4; ++i) o += (i ? "," : "") + g[i].from->source;
        return g.size() > 4 ? o + ",+" + std::to_string(g.size() - 4) : o;
      };
      if (groups.size() > 1) {
        std::string msg = "REPLICA  copies of " + box_text(box_of(*replicas[0].shard)) + " disagree:";
        for (size_t g = 0; g < groups.size() && g < 4; ++g) msg += (g ? " | " : " ") + names(groups[g]);
        t.problems.push_back(msg);
      }
      t.pieces.push_back({groups[0][0].shard, names(groups[0])});
    }

    const i64 total = t.first->total;
    std::vector<Box> held;
    i64 volume = 0;
    bool overlap = false;
    for (const auto& p : t.pieces) {
      const Box b = box_of(*p.shard);
      for (size_t i = 0; i < held.size() && !overlap; ++i)
        if (boxes_intersect(held[i], b)) {
          t.problems.push_back("OVERLAP  " + box_text(held[i]) + " from " + t.pieces[i].sources +
                               " intersects " + box_text(b) + " from " + p.sources);
          overlap = true;
        }
      held.push_back(b);
      volume += p.shard->volume;
    }
    if (overlap || volume != total) {
      Box gap;
      const i64 absent = find_gap(t.first->shape, held, &gap);
      if (absent)
        t.problems.push_back("MISSING  no shard holds " + box_text(gap) + ", " + std::to_string(absent) + " of " +
                             std::to_string(total) + " elements absent");
    }

    const size_t n = total ? static_cast<size_t>(((total - 1) >> t.first->bucket_log2) + 1) : 0;
    t.buckets.assign(n, Shard::Bucket{});
    for (const auto& p : t.pieces)
      for (size_t i = 0; i < p.shard->buckets.size(); ++i) {
        Shard::Bucket& dst = t.buckets[static_cast<size_t>(p.shard->first_bucket) + i];
        const Shard::Bucket& src = p.shard->buckets[i];
        for (int q = 0; q < kPoints; ++q) dst.d[q] = add(dst.d[q], src.d[q]);
        dst.count += src.count;
        dst.nonfinite += src.nonfinite;
      }
  }
  return side;
}

// If exactly one coefficient differs in a bucket then D1 = delta * r1^e and D2 = delta * r2^e, so e is the
// exponent that satisfies D1 * r2^e = D2 * r1^e and delta follows. This is single error syndrome decoding.
struct SingleFault { bool found = false; i64 element = 0; int word = 0; i64 delta = 0; };

inline SingleFault decode_single(const u64 r[kPoints], const u64 diff[kPoints], i64 first, i64 count, int words) {
  SingleFault f;
  if (!diff[0] || !diff[1]) return f;
  const u64 start = static_cast<u64>(first) * static_cast<u64>(words);
  u64 lhs = mul(diff[0], pow_slow(r[1], start)), rhs = mul(diff[1], pow_slow(r[0], start));
  const u64 end = start + static_cast<u64>(count) * static_cast<u64>(words);
  for (u64 e = start; e < end; ++e, lhs = mul(lhs, r[1]), rhs = mul(rhs, r[0])) {
    if (lhs != rhs) continue;
    const u64 delta = mul(diff[0], inverse(pow_slow(r[0], e)));
    const u64 mag = std::min(delta, kP - delta);
    if (mag >> 32) return f;
    f.found = true;
    f.element = static_cast<i64>(e / static_cast<u64>(words));
    f.word = static_cast<int>(e % static_cast<u64>(words));
    f.delta = delta == mag ? static_cast<i64>(mag) : -static_cast<i64>(mag);
    return f;
  }
  return f;
}

inline std::vector<i64> coords_of(i64 index, const std::vector<i64>& shape) {
  std::vector<i64> c(shape.size());
  for (size_t d = shape.size(); d-- > 0; index /= shape[d]) c[d] = index % shape[d];
  return c;
}

struct DiffResult {
  std::string report;
  size_t tensors = 0, bad_tensors = 0;
  bool same() const { return bad_tensors == 0; }
};

inline DiffResult diff_sides(const std::vector<Manifest>& left, const std::vector<Manifest>& right,
                             const std::vector<Manifest>& prev) {
  if (left.empty() || right.empty()) throw std::invalid_argument("both sides need at least one manifest");
  const Manifest& ref = left[0];
  for (const auto* set : {&left, &right, &prev})
    for (const Manifest& m : *set)
      if (m.seed != ref.seed || m.max_buckets != ref.max_buckets)
        throw std::invalid_argument(m.source + " was taken with a different seed or bucket limit than " + ref.source);

  u64 r[kPoints], rinv[kPoints];
  derive_points(ref.seed, r);
  for (int q = 0; q < kPoints; ++q) rinv[q] = inverse(r[q]);

  const Side a = merge_side(left), b = merge_side(right), old = merge_side(prev);
  std::set<std::string> names;
  for (const auto& kv : a) names.insert(kv.first);
  for (const auto& kv : b) names.insert(kv.first);

  DiffResult res;
  for (const std::string& name : names) {
    ++res.tensors;
    std::vector<std::string> lines;
    const auto ia = a.find(name), ib = b.find(name);
    if (ia == a.end() || ib == b.end()) {
      lines.push_back(std::string("ABSENT   only the ") + (ia == a.end() ? "right" : "left") + " side has this tensor");
    } else {
      const Merged &L = ia->second, &R = ib->second;
      for (const auto& p : L.problems) lines.push_back("left  " + p);
      for (const auto& p : R.problems) lines.push_back("right " + p);
      if (L.shape_conflict || R.shape_conflict) {
      } else if (L.first->shape != R.first->shape || L.first->wire != R.first->wire) {
        lines.push_back(std::string("SHAPE    left is ") + dtype_name(L.first->wire) + " " + list_text(L.first->shape) +
                        ", right is " + dtype_name(R.first->wire) + " " + list_text(R.first->shape));
      } else {
        const int words = wire_words(L.first->wire), blog = L.first->bucket_log2;
        const i64 total = L.first->total;
        const Merged* P = nullptr;
        const auto ip = old.find(name);
        if (ip != old.end() && !ip->second.shape_conflict && ip->second.first->shape == L.first->shape &&
            ip->second.first->wire == L.first->wire)
          P = &ip->second;
        auto eq = [](const Shard::Bucket& x, const Shard::Bucket& y) { return x.d[0] == y.d[0] && x.d[1] == y.d[1]; };
        auto size_of = [&](size_t i) { return std::min<i64>(i64{1} << blog, total - (static_cast<i64>(i) << blog)); };

        // Digest with the bucket's own position divided out, so equal content matches at any bucket.
        std::map<std::pair<u64, u64>, size_t> content;
        auto normal = [&](const Shard::Bucket& x, size_t i) {
          const u64 e = (static_cast<u64>(i) << blog) * static_cast<u64>(words);
          return std::make_pair(mul(x.d[0], pow_slow(rinv[0], e)), mul(x.d[1], pow_slow(rinv[1], e)));
        };
        size_t differing = 0;
        for (size_t i = 0; i < L.buckets.size(); ++i) differing += !eq(L.buckets[i], R.buckets[i]);
        const bool any = differing > 0;
        if (any)
          for (size_t i = 0; i < L.buckets.size(); ++i)
            if (L.buckets[i].count == static_cast<u64>(size_of(i)) && (L.buckets[i].d[0] | L.buckets[i].d[1]))
              content.emplace(normal(L.buckets[i], i), i);

        struct Run { std::string kind, detail; size_t begin, end; i64 shift; u64 nonfinite; };
        std::vector<Run> runs;
        for (size_t i = 0; any && i < L.buckets.size(); ++i) {
          const Shard::Bucket &x = L.buckets[i], &y = R.buckets[i];
          const u64 full = static_cast<u64>(size_of(i));
          if (x.count != full || y.count != full || eq(x, y)) continue;
          Run run{"CHANGED ", "", i, i + 1, 0, y.nonfinite > x.nonfinite ? y.nonfinite - x.nonfinite : 0};
          const u64 d[kPoints] = {sub(y.d[0], x.d[0]), sub(y.d[1], x.d[1])};
          SingleFault f;  // the scan is linear in the bucket, so skip it when the damage is clearly wide
          if (differing <= kMaxDecodedBuckets) f = decode_single(r, d, static_cast<i64>(i) << blog, size_of(i), words);
          const auto hit = (y.d[0] | y.d[1]) ? content.find(normal(y, i)) : content.end();
          if (P && i < P->buckets.size() && P->buckets[i].count == full && eq(P->buckets[i], y)) {
            run.kind = "STALE   ";
            run.detail = "still holds the previous version";
          } else if (f.found) {
            run.kind = "ELEMENT ";
            const std::vector<i64> c = coords_of(f.element, L.first->shape);
            const u64 mag = static_cast<u64>(f.delta < 0 ? -f.delta : f.delta);
            run.detail = "only " + list_text(c) + " differs, right minus left is " + std::to_string(f.delta) +
                         " in raw " + dtype_name(L.first->wire) + " bits";
            if (words == 2) run.detail += f.word ? " (high half)" : " (low half)";
            if ((mag & (mag - 1)) == 0) {
              int bit = f.word * 32;
              for (u64 k = mag; k > 1; k >>= 1) ++bit;
              run.detail += ", consistent with a flip of bit " + std::to_string(bit);
            }
            for (const auto& p : R.pieces) {
              const Box bx = box_of(*p.shard);
              bool inside = true;
              for (size_t k = 0; k < c.size(); ++k) inside = inside && c[k] >= bx.lo[k] && c[k] < bx.hi[k];
              if (inside) run.detail += ", held by " + p.sources;
            }
          } else if (!(y.d[0] | y.d[1])) {
            run.kind = "ZERO    ";
            run.detail = "right is all zero bits, never written";
          } else if (hit != content.end()) {
            run.kind = "MOVED   ";
            run.shift = (static_cast<i64>(hit->second) - static_cast<i64>(i)) * (i64{1} << blog);
          } else {
            run.detail = "contents differ";
          }
          if (!runs.empty() && runs.back().end == i && runs.back().kind == run.kind && runs.back().shift == run.shift &&
              runs.back().detail == run.detail && run.kind != "ELEMENT ") {
            runs.back().end = i + 1;
            runs.back().nonfinite += run.nonfinite;
          } else {
            runs.push_back(run);
          }
        }
        for (size_t k = 0; k < runs.size() && k < 8; ++k) {
          const Run& run = runs[k];
          const i64 lo = static_cast<i64>(run.begin) << blog;
          const i64 hi = std::min<i64>(total, static_cast<i64>(run.end) << blog);
          std::string where = "elements " + std::to_string(lo) + ".." + std::to_string(hi - 1) + " of " + std::to_string(total) + ": ";
          if (run.kind == "ELEMENT ") where.clear();
          std::string detail = run.detail;
          if (run.kind == "MOVED   ")
            detail = "right holds what left has at " + std::to_string(lo + run.shift) + ".." + std::to_string(hi - 1 + run.shift);
          if (run.nonfinite) detail += ", " + std::to_string(run.nonfinite) + " extra NaN or inf on the right";
          if (run.kind != "ELEMENT ") {
            std::string owners;
            int shown = 0, touching = 0;
            for (const auto& p : R.pieces) {
              bool touches = false;
              for (size_t i = run.begin; i < run.end && !touches; ++i) {
                const i64 j = static_cast<i64>(i) - p.shard->first_bucket;
                touches = j >= 0 && j < static_cast<i64>(p.shard->buckets.size()) && p.shard->buckets[static_cast<size_t>(j)].count;
              }
              if (!touches) continue;
              if (++touching <= 4) owners += (shown++ ? " " : "") + p.sources;
            }
            if (touching > 4) owners += " and " + std::to_string(touching - 4) + " more";
            detail += ", right shards: " + owners;
          }
          lines.push_back(run.kind + " " + where + detail);
        }
        if (runs.size() > 8) lines.push_back("...      " + std::to_string(runs.size() - 8) + " more differing ranges");
      }
    }
    if (lines.empty()) continue;
    ++res.bad_tensors;
    res.report += name + "\n";
    for (const auto& l : lines) res.report += "  " + l + "\n";
  }
  res.report += (res.same() ? "MATCH " : "MISMATCH ") + std::to_string(res.tensors - res.bad_tensors) + " of " +
                std::to_string(res.tensors) + " tensors identical\n";
  return res;
}

}  // namespace wsf

// ---------------------------------------------------------------- C ABI

struct wsf_session {
  std::unique_ptr<wsf::Session> impl;
  std::string error;
};

namespace {

void copy_text(const std::string& s, char* out, size_t cap) {
  if (!out || !cap) return;
  const size_t n = std::min(cap - 1, s.size());
  memcpy(out, s.data(), n);
  out[n] = 0;
}

std::vector<wsf::Manifest> load_all(const char* const* paths, int n) {
  std::vector<wsf::Manifest> v;
  for (int i = 0; i < n; ++i) v.push_back(wsf::load_manifest(paths[i]));
  return v;
}

}  // namespace

extern "C" {

// stream is a cudaStream_t, or null for the default stream. Pass on_device = 0 to hash host memory.
// Returns null and fills err on failure.
wsf_session* wsf_open(unsigned long long seed, const char* source, int max_buckets, int on_device, void* stream,
                      char* err, size_t err_cap) {
  try {
    std::unique_ptr<wsf_session> h(new wsf_session);
    h->impl.reset(new wsf::Session(seed, source ? source : "", max_buckets > 0 ? max_buckets : wsf::kDefaultMaxBuckets,
                                   on_device != 0, static_cast<cudaStream_t>(stream)));
    return h.release();
  } catch (const std::exception& e) {
    copy_text(e.what(), err, err_cap);
    return nullptr;
  }
}

// dtype and wire are names: u8 u16 u32 u64 bf16 f16 f32 f64. strides may be null for dense row major.
int wsf_add(wsf_session* h, const char* name, const void* data, const char* dtype, const char* wire, int ndim,
            const long long* shape, const long long* offset, const long long* extent, const long long* strides) {
  if (!h) return 1;
  try {
    if (!name || !dtype || !wire || ndim < 0 || ndim > wsf::kMaxDims || (ndim && (!shape || !offset || !extent)))
      throw std::invalid_argument("bad argument");
    auto vec = [&](const long long* p) { return p ? std::vector<long long>(p, p + ndim) : std::vector<long long>(); };
    h->impl->add(name, data, wsf::dtype_from_name(dtype), wsf::dtype_from_name(wire), vec(shape), vec(offset),
                 vec(extent), vec(strides));
    return 0;
  } catch (const std::exception& e) {
    h->error = e.what();
    return 1;
  }
}

// Waits for the queued kernels and writes the manifest.
int wsf_save(wsf_session* h, const char* path) {
  if (!h) return 1;
  try {
    wsf::save_manifest(h->impl->finish(), path);
    return 0;
  } catch (const std::exception& e) {
    h->error = e.what();
    return 1;
  }
}

const char* wsf_error(const wsf_session* h) { return h ? h->error.c_str() : "null session"; }
void wsf_close(wsf_session* h) { delete h; }

// Returns 0 when both sides hold the same weights, 1 when they do not, 2 on error.
int wsf_diff(const char* const* left, int n_left, const char* const* right, int n_right, const char* const* prev,
             int n_prev, char* report, size_t report_cap) {
  try {
    const wsf::DiffResult r = wsf::diff_sides(load_all(left, n_left), load_all(right, n_right), load_all(prev, n_prev));
    copy_text(r.report, report, report_cap);
    return r.same() ? 0 : 1;
  } catch (const std::exception& e) {
    copy_text(std::string("error: ") + e.what() + "\n", report, report_cap);
    return 2;
  }
}

}  // extern "C"

// ---------------------------------------------------------------- command line

#ifndef WSF_NO_MAIN

static int usage() {
  fputs(
      "usage:\n"
      "  wsf diff --left FILE... --right FILE... [--prev FILE...]\n"
      "  wsf show FILE\n"
      "  wsf bench [MIB]\n"
      "exit status: 0 same weights, 1 different, 2 error\n",
      stderr);
  return 2;
}

static int cmd_diff(int argc, char** argv) {
  std::vector<wsf::Manifest> sides[3];
  int side = -1;
  for (int i = 2; i < argc; ++i) {
    const std::string a = argv[i];
    if (a == "--left") side = 0;
    else if (a == "--right") side = 1;
    else if (a == "--prev") side = 2;
    else if (side < 0 || a.compare(0, 2, "--") == 0) return usage();
    else sides[side].push_back(wsf::load_manifest(a));
  }
  if (sides[0].empty() || sides[1].empty()) return usage();
  const wsf::DiffResult r = wsf::diff_sides(sides[0], sides[1], sides[2]);
  fputs(r.report.c_str(), stdout);
  return r.same() ? 0 : 1;
}

static int cmd_show(const char* path) {
  const wsf::Manifest m = wsf::load_manifest(path);
  printf("source %s  seed %llx  bucket limit %d  shards %zu\n", m.source.c_str(), m.seed, m.max_buckets, m.shards.size());
  for (const wsf::Shard& s : m.shards) {
    wsf::u64 d[2] = {0, 0}, bad = 0;
    for (const auto& b : s.buckets) {
      d[0] = wsf::add(d[0], b.d[0]);
      d[1] = wsf::add(d[1], b.d[1]);
      bad += b.nonfinite;
    }
    printf("%016llx%016llx  %-4s %s of %s  %s", d[0], d[1], wsf::dtype_name(s.wire),
           wsf::box_text(wsf::box_of(s)).c_str(), wsf::list_text(s.shape).c_str(), s.name.c_str());
    if (bad) printf("  nonfinite=%llu", bad);
    printf("\n");
  }
  return 0;
}

// Measures the kernel on this machine. bf16 is the worst case per byte because each element costs the same.
static int cmd_bench(long long mib) {
  if (mib < 1 || mib > (1 << 20)) return usage();
  int devices = 0;
  if (cudaGetDeviceCount(&devices) != cudaSuccess || devices == 0) throw std::runtime_error("no CUDA device");
  void* mem = nullptr;
  wsf::check(cudaMalloc(&mem, static_cast<size_t>(mib) << 20), "allocate bench buffer");
  std::unique_ptr<void, void (*)(void*)> guard(mem, [](void* p) { cudaFree(p); });
  wsf::check(cudaMemset(mem, 0x3c, static_cast<size_t>(mib) << 20), "fill bench buffer");
  for (int dtype : {wsf::kBF16, wsf::kF32, wsf::kF64}) {
    const long long n = (mib << 20) / wsf::dtype_bytes(dtype);
    double best = 1e30;
    for (int rep = 0; rep < 5; ++rep) {
      wsf::Session s(1, "bench", wsf::kDefaultMaxBuckets, true, nullptr);
      const auto t0 = std::chrono::steady_clock::now();
      s.add("x", mem, dtype, dtype, {n}, {0}, {n}, {});
      s.finish();
      best = std::min(best, std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count());
    }
    printf("%-4s %lld MiB  %.3f ms  %.2f GiB/s\n", wsf::dtype_name(dtype), mib, best * 1e3,
           static_cast<double>(mib) / 1024.0 / best);
  }
  return 0;
}

int main(int argc, char** argv) {
  try {
    const std::string cmd = argc > 1 ? argv[1] : "";
    if (cmd == "diff") return cmd_diff(argc, argv);
    if (cmd == "show" && argc == 3) return cmd_show(argv[2]);
    if (cmd == "bench" && argc <= 3) return cmd_bench(argc == 3 ? atoll(argv[2]) : 1024);
    return usage();
  } catch (const std::exception& e) {
    fprintf(stderr, "wsf: %s\n", e.what());
    return 2;
  }
}

#endif  // WSF_NO_MAIN
