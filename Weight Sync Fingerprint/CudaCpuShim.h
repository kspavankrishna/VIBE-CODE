// CudaCpuShim.h
// Runs the kernels in WeightSyncFingerprint.cu on a CPU, so CI without a GPU can execute them.
//
// Every CUDA thread is a fiber. A block runs its fibers in a shuffled order and __shfl_xor_sync is a real
// warp barrier, so a kernel in which some lanes skip a shuffle aborts here instead of hanging on hardware.
// It models only what these kernels use. It says nothing about speed or about weak memory ordering.
#pragma once

#include <ucontext.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <numeric>
#include <random>
#include <vector>

#define __host__
#define __device__
#define __global__

struct cuda_shim_dim { unsigned x = 0, y = 0, z = 0; };
inline cuda_shim_dim threadIdx, blockIdx, blockDim, gridDim;

namespace cuda_shim {

constexpr size_t kStackBytes = 64 * 1024;

struct Warp {
  int arrived = 0;
  unsigned generation = 0;
  uint64_t in[32], out[32];
};

struct Fiber {
  ucontext_t ctx;
  bool done = false;
};

struct Machine {
  std::vector<Fiber> fibers;
  std::vector<Warp> warps;
  std::vector<char> stacks;
  ucontext_t scheduler;
  unsigned current = 0;
  bool progressed = false;
  const std::function<void()>* body = nullptr;
  std::mt19937 rng{12345};
};
inline Machine machine;

inline void yield() { swapcontext(&machine.fibers[machine.current].ctx, &machine.scheduler); }

inline void fiber_main() {
  (*machine.body)();
  machine.fibers[machine.current].done = true;
  machine.progressed = true;
}

inline void run(unsigned blocks, unsigned threads, const std::function<void()>& body) {
  Machine& m = machine;
  m.body = &body;
  m.fibers.resize(threads);
  m.stacks.resize(threads * kStackBytes);
  gridDim = {blocks, 1, 1};
  blockDim = {threads, 1, 1};
  std::vector<unsigned> block_order(blocks), order(threads);
  std::iota(block_order.begin(), block_order.end(), 0u);
  std::iota(order.begin(), order.end(), 0u);
  std::shuffle(block_order.begin(), block_order.end(), m.rng);
  for (unsigned b : block_order) {
    m.warps.assign((threads + 31) / 32, Warp{});
    for (unsigned t = 0; t < threads; ++t) {
      Fiber& f = m.fibers[t];
      f.done = false;
      getcontext(&f.ctx);
      f.ctx.uc_stack.ss_sp = m.stacks.data() + t * kStackBytes;
      f.ctx.uc_stack.ss_size = kStackBytes;
      f.ctx.uc_link = &m.scheduler;
      makecontext(&f.ctx, fiber_main, 0);
    }
    std::shuffle(order.begin(), order.end(), m.rng);
    for (unsigned left = threads; left;) {
      m.progressed = false;
      left = 0;
      for (unsigned t : order) {
        if (m.fibers[t].done) continue;
        m.current = t;
        blockIdx = {b, 0, 0};
        threadIdx = {t, 0, 0};
        swapcontext(&m.scheduler, &m.fibers[t].ctx);
        left += !m.fibers[t].done;
      }
      if (left && !m.progressed) {
        fprintf(stderr, "cuda_shim: deadlock in block %u, some lanes of a warp skipped a shuffle\n", b);
        abort();
      }
    }
  }
}

}  // namespace cuda_shim

template <typename T>
T __shfl_xor_sync(unsigned mask, T value, int distance) {
  static_assert(sizeof(T) <= 8, "shuffle of a wide type");
  if (mask != 0xffffffffu) { fprintf(stderr, "cuda_shim: only full warp shuffles are modelled\n"); abort(); }
  const unsigned lane = threadIdx.x & 31;
  cuda_shim::Warp& w = cuda_shim::machine.warps[threadIdx.x / 32];
  const unsigned generation = w.generation;
  w.in[lane] = 0;
  memcpy(&w.in[lane], &value, sizeof(T));
  cuda_shim::machine.progressed = true;
  if (++w.arrived == 32) {
    memcpy(w.out, w.in, sizeof w.in);
    w.arrived = 0;
    ++w.generation;
  }
  while (w.generation == generation) cuda_shim::yield();
  T result;
  memcpy(&result, &w.out[lane ^ static_cast<unsigned>(distance)], sizeof(T));
  return result;
}

inline unsigned long long atomicAdd(unsigned long long* p, unsigned long long v) {
  const unsigned long long old = *p;
  *p = old + v;
  return old;
}

// ---------------------------------------------------------------- runtime API

using cudaError_t = int;
using cudaStream_t = void*;
constexpr cudaError_t cudaSuccess = 0;
constexpr cudaError_t cudaErrorMemoryAllocation = 2;
enum { cudaMemcpyHostToDevice = 1, cudaMemcpyDeviceToHost = 2 };

inline const char* cudaGetErrorString(cudaError_t e) { return e == cudaSuccess ? "no error" : "out of memory"; }
inline cudaError_t cudaGetLastError() { return cudaSuccess; }
inline cudaError_t cudaGetDevice(int* d) { *d = 0; return cudaSuccess; }
inline cudaError_t cudaGetDeviceCount(int* n) { *n = 1; return cudaSuccess; }
inline cudaError_t cudaMalloc(void** p, size_t n) {
  *p = malloc(n);
  if (*p) memset(*p, 0xa5, n);  // device memory is not zeroed, make a missing clear visible
  return *p ? cudaSuccess : cudaErrorMemoryAllocation;
}
inline cudaError_t cudaFree(void* p) { free(p); return cudaSuccess; }
inline cudaError_t cudaMemcpy(void* d, const void* s, size_t n, int) { memcpy(d, s, n); return cudaSuccess; }
inline cudaError_t cudaMemcpyAsync(void* d, const void* s, size_t n, int, cudaStream_t) { memcpy(d, s, n); return cudaSuccess; }
inline cudaError_t cudaMemset(void* p, int v, size_t n) { memset(p, v, n); return cudaSuccess; }
inline cudaError_t cudaMemsetAsync(void* p, int v, size_t n, cudaStream_t) { memset(p, v, n); return cudaSuccess; }
inline cudaError_t cudaStreamSynchronize(cudaStream_t) { return cudaSuccess; }
