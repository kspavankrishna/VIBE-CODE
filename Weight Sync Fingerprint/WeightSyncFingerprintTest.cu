// WeightSyncFingerprintTest.cu
// Build (GPU):      nvcc -O3 -std=c++17 WeightSyncFingerprintTest.cu -o wsf_test
// Build (no CUDA):  g++ -O2 -std=c++17 -DWSF_CPU_SHIM -x c++ WeightSyncFingerprintTest.cu -o wsf_test_cpu
// Exit status: 0 all passed, 1 failure, 3 host tests passed but there was no device to run the kernels on.

#define WSF_NO_MAIN
#define WSF_MAX_BLOCKS 5  // small enough that the kernels have to loop over the grid
#include "WeightSyncFingerprint.cu"

#include <cmath>
#include <functional>
#include <numeric>

using namespace wsf;

static int g_failures = 0;
static std::string g_section;
#define EXPECT(cond, ...)                                                             \
  do {                                                                                \
    if (!(cond)) {                                                                    \
      if (++g_failures <= 20) {                                                       \
        fprintf(stderr, "FAIL %s line %d: %s  ", g_section.c_str(), __LINE__, #cond); \
        fprintf(stderr, __VA_ARGS__);                                                 \
        fputc('\n', stderr);                                                          \
      }                                                                               \
    }                                                                                 \
  } while (0)

static std::mt19937_64 rng(20261227);
static i64 pick(i64 lo, i64 hi) { return lo + static_cast<i64>(rng() % static_cast<u64>(hi - lo + 1)); }

// ---- the definition from the header comment, written the slow way, sharing no code with the kernel

static u64 slow_mul(u64 a, u64 b) { return static_cast<u64>(static_cast<unsigned __int128>(a) * b % kP); }
static u64 slow_pow(u64 b, u64 e) {
  u64 r = 1;
  for (; e; e >>= 1, b = slow_mul(b, b)) if (e & 1) r = slow_mul(r, b);
  return r;
}

static u32 narrow_reference(u32 bits, int mant_bits, int min_exp, int max_exp, u32 inf, u32 qnan) {
  float f;
  memcpy(&f, &bits, 4);
  const u32 sign = bits >> 31 << 15;
  if (std::isnan(f)) return qnan;
  const double a = std::fabs(static_cast<double>(f));
  if (a == 0) return sign;
  if (std::isinf(f)) return sign | inf;
  const int e = std::max(std::ilogb(a), min_exp);
  double q = std::nearbyint(std::ldexp(a, mant_bits - e));  // default mode is ties to even
  const double value = std::ldexp(q, e - mant_bits);
  if (value >= std::ldexp(1.0, max_exp + 1)) return sign | inf;
  const u32 scaled = static_cast<u32>(q);
  return sign | (static_cast<u32>(e - min_exp) * (1u << mant_bits) + scaled);
}

static u64 wire_reference(int from, int to, const void* p) {
  u64 raw = 0;
  memcpy(&raw, p, static_cast<size_t>(dtype_bytes(from)));
  if (from == kF32 && to == kBF16) return narrow_reference(static_cast<u32>(raw), 7, -126, 127, 0x7f80, 0x7fc0);
  if (from == kF32 && to == kF16) return narrow_reference(static_cast<u32>(raw), 10, -14, 15, 0x7c00, 0x7e00);
  if (from == kBF16 && to == kF32) raw <<= 16;
  if (to == kF32) { float f; const u32 b = static_cast<u32>(raw); memcpy(&f, &b, 4); return std::isnan(f) ? 0x7fc00000u : raw; }
  if (to == kF64) { double f; memcpy(&f, &raw, 8); return std::isnan(f) ? 0x7ff8000000000000ull : raw; }
  if (to == kBF16 && (raw & 0x7fff) > 0x7f80) return 0x7fc0;
  if (to == kF16 && (raw & 0x7fff) > 0x7c00) return 0x7e00;
  return raw;
}

struct Tensor {  // logical row major content
  int dtype;
  std::vector<i64> shape;
  std::vector<unsigned char> bytes;
  i64 count() const { return std::accumulate(shape.begin(), shape.end(), i64{1}, std::multiplies<i64>()); }
  unsigned char* at(i64 i) { return bytes.data() + i * dtype_bytes(dtype); }
  const unsigned char* at(i64 i) const { return bytes.data() + i * dtype_bytes(dtype); }
};

static Tensor random_tensor(int dtype, std::vector<i64> shape) {
  Tensor t{dtype, std::move(shape), {}};
  t.bytes.resize(static_cast<size_t>(t.count() * dtype_bytes(dtype)) + 1);
  for (auto& b : t.bytes) b = static_cast<unsigned char>(rng());
  if (dtype == kF32)  // half of the values in a normal weight range, the rest arbitrary bit patterns
    for (i64 i = 0; i < t.count(); i += 2) {
      const float f = static_cast<float>(static_cast<double>(rng() % 2000001) / 1e6 - 1.0);
      memcpy(t.at(i), &f, 4);
    }
  return t;
}

// Copies one box out of the logical tensor into memory laid out in a random axis order with padding.
struct Piece {
  std::vector<i64> offset, extent, strides;
  std::vector<unsigned char> memory;
};

static Piece cut(const Tensor& t, std::vector<i64> offset, std::vector<i64> extent, bool scramble) {
  const size_t nd = t.shape.size();
  Piece p{std::move(offset), std::move(extent), std::vector<i64>(nd), {}};
  std::vector<size_t> axes(nd);
  std::iota(axes.begin(), axes.end(), size_t{0});
  if (scramble) std::shuffle(axes.begin(), axes.end(), rng);
  i64 size = 1;
  for (size_t k = nd; k-- > 0;) {
    p.strides[axes[k]] = size;
    size *= std::max<i64>(1, p.extent[axes[k]]) + (scramble ? pick(0, 2) : 0);
  }
  const int w = dtype_bytes(t.dtype);
  p.memory.assign(static_cast<size_t>(size * w), 0xEE);
  const i64 vol = std::accumulate(p.extent.begin(), p.extent.end(), i64{1}, std::multiplies<i64>());
  for (i64 i = 0; i < vol; ++i) {
    const std::vector<i64> c = coords_of(i, p.extent);
    i64 g = 0, m = 0;
    for (size_t d = 0; d < nd; ++d) { g = g * t.shape[d] + p.offset[d] + c[d]; m += c[d] * p.strides[d]; }
    memcpy(p.memory.data() + m * w, t.at(g), static_cast<size_t>(w));
  }
  return p;
}

static std::vector<std::pair<std::vector<i64>, std::vector<i64>>> random_partition(const std::vector<i64>& shape, int splits) {
  std::vector<std::pair<std::vector<i64>, std::vector<i64>>> parts{{std::vector<i64>(shape.size(), 0), shape}};
  for (int s = 0; s < splits && !shape.empty(); ++s) {
    const size_t i = static_cast<size_t>(pick(0, static_cast<i64>(parts.size()) - 1));
    const size_t d = static_cast<size_t>(pick(0, static_cast<i64>(shape.size()) - 1));
    if (parts[i].second[d] < 2) continue;
    auto upper = parts[i];
    const i64 at = pick(1, parts[i].second[d] - 1);
    parts[i].second[d] = at;
    upper.first[d] += at;
    upper.second[d] -= at;
    parts.push_back(upper);
  }
  return parts;
}

// Device memory on a GPU build, plain memory on the shim. Freed when it goes out of scope.
class DeviceCopy {
 public:
  explicit DeviceCopy(const std::vector<unsigned char>& host) {
    check(cudaMalloc(&ptr_, std::max<size_t>(1, host.size())), "test allocation");
    check(cudaMemcpy(ptr_, host.data(), host.size(), cudaMemcpyHostToDevice), "test upload");
  }
  ~DeviceCopy() { cudaFree(ptr_); }
  DeviceCopy(const DeviceCopy&) = delete;
  DeviceCopy& operator=(const DeviceCopy&) = delete;
  const void* get() const { return ptr_; }

 private:
  void* ptr_ = nullptr;
};

static Manifest fingerprint(const Tensor& t, const Piece& p, int wire, bool device, const std::string& source,
                            u64 seed = 77, int max_buckets = 256) {
  Session s(seed, source, max_buckets, device, nullptr);
  std::unique_ptr<DeviceCopy> copy;
  if (device) copy.reset(new DeviceCopy(p.memory));
  s.add("w", device ? copy->get() : p.memory.data(), t.dtype, wire, t.shape, p.offset, p.extent, p.strides);
  return s.finish();
}

static std::vector<Manifest> whole(const Tensor& t, int wire, const std::string& source) {
  return {fingerprint(t, cut(t, std::vector<i64>(t.shape.size(), 0), t.shape, false), wire, false, source)};
}

static bool contains(const std::string& s, const char* what) { return s.find(what) != std::string::npos; }

static void test_field() {
  g_section = "field";
  const std::vector<u64> edge{0, 1, 2, 7, kP - 2, kP - 1, kP, kP + 1, kP + 3, u64{1} << 60, (u64{1} << 32) - 1};
  auto one = [](u64 a, u64 b, u64 c) {
    const u64 got = madd(a, b, c);
    const u64 want = static_cast<u64>((static_cast<unsigned __int128>(a) * b + c) % kP);
    EXPECT(got <= kP + 3, "%llu", got);
    EXPECT(canon(got) == want, "%llu %llu %llu", a, b, c);
  };
  for (u64 a : edge) for (u64 b : edge) for (u64 c : edge) one(a, b, c);
  for (int i = 0; i < 2000000; ++i) one(rng() >> 3, rng() >> 3, rng() >> 2);
  for (int i = 0; i < 100; ++i) { const u64 a = rng() % (kP - 1) + 1; EXPECT(slow_mul(a, inverse(a)) == 1, "%llu", a); }
  u64 r[2];
  derive_points(5, r);
  PowTable tab;
  build_table(r, &tab);
  for (int i = 0; i < 20000; ++i) {
    const u64 e = rng() >> (16 + rng() % 48);
    for (int q = 0; q < 2; ++q) EXPECT(canon(power(&tab, q, e)) == slow_pow(r[q], e), "%llu", e);
  }
}

static void test_conversion() {
  g_section = "conversion";
  auto one = [](u32 x) {
    bool bad;
    EXPECT((to_wire<kF32, kBF16>(x, &bad)) == wire_reference(kF32, kBF16, &x), "bf16 of %08x", x);
    EXPECT((to_wire<kF32, kF16>(x, &bad)) == wire_reference(kF32, kF16, &x), "f16 of %08x", x);
  };
  for (u32 hi = 0; hi < 0x10000; ++hi)  // every exponent and tie pattern
    for (u32 lo : {0x0000u, 0x0001u, 0x0fffu, 0x1000u, 0x1001u, 0x7fffu, 0x8000u, 0x8001u, 0xffffu}) one(hi << 16 | lo);
  for (int i = 0; i < 4000000; ++i) one(static_cast<u32>(rng()));
}

// Random tensor, random partition, random memory layout: every path must equal the slow definition.
// The conversions are dealt out over `parts` so that CI can run the kernel sections side by side.
static void test_digest(bool device, size_t part, size_t parts) {
  g_section = device ? "digest kernel" : "digest host";
  const std::vector<std::pair<int, int>> kinds{
#define WSF_CASE(F, T) {F, T},
      WSF_FOR_EACH_CONVERSION(WSF_CASE)
#undef WSF_CASE
  };
  const std::vector<std::vector<i64>> shapes{{}, {1}, {31}, {2048}, {2049}, {9000}, {64, 1}, {1, 64}, {3, 4100}, {97, 53},
                                             {5000, 3}, {2, 3, 4, 5, 6}, {2, 1, 3, 1, 2, 2, 2, 2}, {16, 8, 40}, {0, 4}};
  for (size_t k = part; k < kinds.size(); k += parts)
    for (const auto& shape : shapes) {
      const auto [from, to] = kinds[k];
      const Tensor t = random_tensor(from, shape);
      u64 r[2];
      const u64 seed = rng();
      derive_points(seed, r);
      const int words = wire_words(to);
      const int max_buckets = static_cast<int>(pick(1, 6));
      const int blog = bucket_log2_for(t.count(), max_buckets);
      std::vector<u64> want(static_cast<size_t>(t.count() ? ((t.count() - 1) >> blog) + 1 : 0) * 2);
      for (int q = 0; q < 2; ++q) {
        u64 x = 1;
        for (i64 i = 0; i < t.count(); ++i) {
          const u64 v = wire_reference(from, to, t.at(i));
          u64& dst = want[static_cast<size_t>(i >> blog) * 2 + static_cast<size_t>(q)];
          for (int w = 0; w < words; ++w, x = slow_mul(x, r[q]))
            dst = (dst + slow_mul(words == 2 ? (v >> (32 * w)) & 0xffffffffu : v, x)) % kP;
        }
      }
      std::vector<Manifest> parts;
      for (const auto& [off, ext] : random_partition(shape, static_cast<int>(pick(0, 9))))
        parts.push_back(fingerprint(t, cut(t, off, ext, true), to, device, "p" + std::to_string(parts.size()), seed, max_buckets));
      const Merged m = merge_side(parts).at("w");
      EXPECT(m.problems.empty(), "%s", m.problems.empty() ? "" : m.problems[0].c_str());
      EXPECT(m.buckets.size() * 2 == want.size(), "bucket count");
      for (size_t i = 0; i < m.buckets.size(); ++i)
        EXPECT(m.buckets[i].d[0] == want[2 * i] && m.buckets[i].d[1] == want[2 * i + 1], "%s to %s %s bucket %zu",
               dtype_name(from), dtype_name(to), list_text(shape).c_str(), i);
    }
}

// Many tensors in one session, enough to spill into a second arena.
static void test_batched_session(bool device) {
  g_section = "batched session";
  // Two elements at opposite ends of a wide tensor span 2049 buckets, so arenas fill quickly.
  const Tensor t = random_tensor(kBF16, {2, 1});
  const std::vector<i64> shape{2, 4096 * 1024};
  const DeviceCopy copy(t.bytes);
  Session host(9, "one", 4096, false, nullptr);
  host.add("t", t.bytes.data(), kBF16, kBF16, shape, {0, 7}, {2, 1}, {});
  const Manifest& one = host.finish();
  Session s(9, "many", 4096, device, nullptr);
  for (int i = 0; i < 60; ++i) s.add("t" + std::to_string(i), copy.get(), kBF16, kBF16, shape, {0, 7}, {2, 1}, {});
  const Manifest& m = s.finish();
  EXPECT(m.shards.size() == 60 && one.shards[0].buckets.size() == 2049, "%zu", m.shards.size());
  for (const Shard& x : m.shards)
    for (size_t b = 0; b < x.buckets.size(); ++b)
      EXPECT(x.buckets[b].d[0] == one.shards[0].buckets[b].d[0] && x.buckets[b].d[1] == one.shards[0].buckets[b].d[1], "%s", x.name.c_str());
}

static void test_diagnosis() {
  g_section = "diagnosis";
  const std::vector<i64> shape{64, 1024};
  const Tensor good = random_tensor(kF32, shape);
  const auto left = whole(good, kBF16, "trainer");
  auto column = [&](const Tensor& t, int k, const std::string& src) {
    return fingerprint(t, cut(t, {0, k * 256}, {64, 256}, true), kBF16, false, src);
  };
  std::vector<Manifest> right;
  for (int k = 0; k < 4; ++k) right.push_back(column(good, k, "infer" + std::to_string(k)));
  EXPECT(diff_sides(left, right, {}).same(), "reshard must match");

  // one flipped bit is named exactly, with the rank that holds it
  for (int trial = 0; trial < 200; ++trial) {
    Tensor bad = good;
    const i64 at = pick(0, bad.count() - 1);
    const int bit = static_cast<int>(pick(16, 31));
    u32 v;
    memcpy(&v, bad.at(at), 4);
    if (((v ^ (1u << bit)) & 0x7f800000u) == 0x7f800000u || (v & 0x7f800000u) == 0x7f800000u) continue;
    v ^= 1u << bit;
    memcpy(bad.at(at), &v, 4);
    const int k = static_cast<int>(at % 1024 / 256);
    auto r = right;
    r[static_cast<size_t>(k)] = column(bad, k, "infer" + std::to_string(k));
    const DiffResult d = diff_sides(left, r, {});
    const std::string want = "ELEMENT  only [" + std::to_string(at / 1024) + ", " + std::to_string(at % 1024) + "] differs";
    EXPECT(contains(d.report, want.c_str()), "%s", d.report.c_str());
    EXPECT(contains(d.report, ("flip of bit " + std::to_string(bit - 16) + ",").c_str()), "%s", d.report.c_str());
    EXPECT(contains(d.report, ("held by infer" + std::to_string(k) + "\n").c_str()), "%s", d.report.c_str());
  }

  {  // two damaged elements in one bucket must not decode as one
    int wrong = 0;
    for (int trial = 0; trial < 300; ++trial) {
      Tensor bad = good;
      for (i64 at : {pick(0, 500) * 2, pick(501, 1023) * 2})  // even positions hold finite values
        bad.at(at)[2] = static_cast<unsigned char>(bad.at(at)[2] ^ (1 << pick(0, 6)));
      const DiffResult d = diff_sides(left, whole(bad, kBF16, "r"), {});
      wrong += contains(d.report, "ELEMENT");
      EXPECT(!d.same(), "missed double fault");
    }
    EXPECT(wrong == 0, "%d", wrong);
  }
  {  // stale rows, zeroed rows and swapped rows
    Tensor fresh = random_tensor(kF32, shape), stale = fresh, zero = fresh, swapped = fresh;
    memcpy(stale.at(16 * 1024), good.at(16 * 1024), 16 * 1024 * 4);
    memset(zero.at(16 * 1024), 0, 16 * 1024 * 4);
    memcpy(swapped.at(0), fresh.at(32 * 1024), 32 * 1024 * 4);
    memcpy(swapped.at(32 * 1024), fresh.at(0), 32 * 1024 * 4);
    const auto l = whole(fresh, kBF16, "trainer");
    std::string rep = diff_sides(l, whole(stale, kBF16, "infer"), left).report;
    EXPECT(contains(rep, "STALE    elements 16384..32767 of 65536: still holds the previous version"), "%s", rep.c_str());
    rep = diff_sides(l, whole(zero, kBF16, "infer"), left).report;
    EXPECT(contains(rep, "ZERO     elements 16384..32767 of 65536"), "%s", rep.c_str());
    rep = diff_sides(l, whole(swapped, kBF16, "infer"), {}).report;
    EXPECT(contains(rep, "MOVED    elements 0..32767 of 65536: right holds what left has at 32768..65535"), "%s", rep.c_str());
    EXPECT(contains(rep, "MOVED    elements 32768..65535 of 65536: right holds what left has at 0..32767"), "%s", rep.c_str());
  }
  {  // coverage
    auto r = right;
    r.erase(r.begin() + 2);
    std::string rep = diff_sides(left, r, {}).report;
    EXPECT(contains(rep, "MISSING  no shard holds [0:64, 512:768], 16384 of 65536 elements absent"), "%s", rep.c_str());
    r = right;
    r[2] = fingerprint(good, cut(good, {0, 500}, {64, 256}, false), kBF16, false, "shifted");
    rep = diff_sides(left, r, {}).report;
    EXPECT(contains(rep, "OVERLAP") && contains(rep, "MISSING  no shard holds [0:64, 756:768]"), "%s", rep.c_str());
  }
  {  // replicas
    Tensor bad = good;
    bad.at(5)[3] ^= 1;
    auto r = right;
    r.push_back(column(good, 0, "infer0b"));
    EXPECT(diff_sides(left, r, {}).same(), "agreeing replicas");
    r.push_back(column(bad, 0, "infer0c"));
    const std::string rep = diff_sides(left, r, {}).report;
    EXPECT(contains(rep, "REPLICA") && contains(rep, "infer0,infer0b | infer0c"), "%s", rep.c_str());
  }
  {  // incompatible inputs are refused or reported, never compared
    std::string rep = diff_sides(left, whole(good, kF32, "r"), {}).report;
    EXPECT(contains(rep, "SHAPE"), "%s", rep.c_str());
    bool threw = false;
    try { diff_sides(left, {fingerprint(good, cut(good, {0, 0}, shape, false), kBF16, false, "x", 78)}, {}); }
    catch (const std::invalid_argument&) { threw = true; }
    EXPECT(threw, "seed mismatch accepted");
  }
}

static void test_manifest() {
  g_section = "manifest";
  const Tensor t = random_tensor(kF64, {7, 900});
  Session s(0xfeed, "rank 0 of 100%", 16, false, nullptr);
  s.add("a b/\xc3\xa9%", t.bytes.data(), kF64, kF64, {7, 900}, {0, 0}, {7, 900}, {});
  s.add("", t.bytes.data(), kF64, kF64, {}, {}, {}, {});
  s.add("empty", nullptr, kU8, kU8, {4}, {4}, {0}, {});
  const std::string text = serialize(s.finish());
  const Manifest m = parse_manifest(text);
  EXPECT(serialize(m) == text && m.source == "rank 0 of 100%" && m.shards[0].name == "a b/\xc3\xa9%", "round trip");
  auto rejects = [](const std::string& x) { try { parse_manifest(x); } catch (const std::exception&) { return true; } return false; };
  for (size_t i = 0; i < text.size(); ++i) EXPECT(rejects(text.substr(0, i)), "accepted a %zu byte prefix", i);
  for (size_t i = 0; i < text.size(); ++i) {
    std::string bad = text;
    bad[i] = static_cast<char>(bad[i] ^ (1 << pick(0, 6)));
    EXPECT(rejects(bad), "accepted damage at byte %zu", i);
  }
  for (const auto& f : std::vector<std::function<void(Session&)>>{
           [&](Session& x) { x.add("w", t.bytes.data(), kF64, kBF16, {4}, {0}, {4}, {}); },
           [&](Session& x) { x.add("w", t.bytes.data(), kU8, kU8, {4}, {1}, {4}, {}); },
           [&](Session& x) { x.add("w", t.bytes.data(), kU8, kU8, {4}, {-1}, {4}, {}); },
           [&](Session& x) { x.add("w", t.bytes.data(), kU8, kU8, {i64{1} << 40, i64{1} << 40}, {0, 0}, {1, 1}, {}); },
           [&](Session& x) { x.add("w", t.bytes.data() + 1, kF32, kF32, {4}, {0}, {4}, {}); },
           [&](Session& x) { x.add("w", nullptr, kF32, kF32, {4}, {0}, {4}, {}); }}) {
    Session x(1, "", 16, false, nullptr);
    bool threw = false;
    try { f(x); } catch (const std::invalid_argument&) { threw = true; }
    EXPECT(threw, "bad arguments accepted");
  }
}

// With no argument every section runs. Name sections to run a subset, for example in parallel CI jobs.
int main(int argc, char** argv) {
  struct Section { const char* name; bool needs_device; std::function<void()> run; };
  const std::vector<Section> sections{
      {"field", false, test_field},
      {"conversion", false, test_conversion},
      {"host", false, [] { test_digest(false, 0, 1); }},
      {"diagnosis", false, test_diagnosis},
      {"manifest", false, test_manifest},
      {"kernel0", true, [] { test_digest(true, 0, 4); }},
      {"kernel1", true, [] { test_digest(true, 1, 4); }},
      {"kernel2", true, [] { test_digest(true, 2, 4); }},
      {"kernel3", true, [] { test_digest(true, 3, 4); }},
      {"batched", true, [] { test_batched_session(true); }},
  };
  for (int i = 1; i < argc; ++i)
    if (std::none_of(sections.begin(), sections.end(), [&](const Section& s) { return !strcmp(s.name, argv[i]); })) {
      fprintf(stderr, "unknown section %s\n", argv[i]);
      return 1;
    }
  int devices = 0;
  const bool have = cudaGetDeviceCount(&devices) == cudaSuccess && devices > 0;
  bool skipped = false;
  try {
    for (const Section& s : sections) {
      if (argc > 1 && std::none_of(argv + 1, argv + argc, [&](const char* a) { return !strcmp(a, s.name); })) continue;
      if (s.needs_device && !have) { skipped = true; continue; }
      s.run();
    }
  } catch (const std::exception& e) {
    printf("aborted in %s: %s\n", g_section.c_str(), e.what());
    return 1;
  }
  if (g_failures) { printf("%d checks failed\n", g_failures); return 1; }
  puts(skipped ? "host tests passed, no CUDA device so the kernels did not run" : "all requested tests passed");
  return skipped ? 3 : 0;
}
