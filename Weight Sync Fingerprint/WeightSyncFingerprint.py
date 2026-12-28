"""PyTorch binding for libwsf.so. Build the library first, see README.md."""

import ctypes
import os

import torch

_DTYPES = {
    torch.float32: "f32", torch.float64: "f64", torch.float16: "f16", torch.bfloat16: "bf16",
    torch.int64: "u64", torch.int32: "u32", torch.int16: "u16",
    torch.int8: "u8", torch.uint8: "u8", torch.bool: "u8",
}


def _load():
    path = os.environ.get("WSF_LIBRARY") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "libwsf.so")
    lib = ctypes.CDLL(path)
    p, c, i, z = ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int, ctypes.c_size_t
    dims = ctypes.POINTER(ctypes.c_longlong)
    paths = ctypes.POINTER(ctypes.c_char_p)
    lib.wsf_open.argtypes, lib.wsf_open.restype = [ctypes.c_ulonglong, c, i, i, p, c, z], p
    lib.wsf_add.argtypes, lib.wsf_add.restype = [p, c, p, c, c, i, dims, dims, dims, dims], i
    lib.wsf_save.argtypes, lib.wsf_save.restype = [p, c], i
    lib.wsf_error.argtypes, lib.wsf_error.restype = [p], c
    lib.wsf_close.argtypes, lib.wsf_close.restype = [p], None
    lib.wsf_diff.argtypes, lib.wsf_diff.restype = [paths, i, paths, i, paths, i, c, z], i
    return lib


_lib = None


def _library():
    global _lib
    if _lib is None:
        _lib = _load()
    return _lib


class Fingerprint:
    """One rank's digests. Tensors must all live on `device` and stay unchanged until save() returns."""

    def __init__(self, seed, source, device="cuda", max_buckets=0):
        self._lib = _library()
        device = torch.device(device)
        if device.type == "cuda" and device.index is None:
            device = torch.device("cuda", torch.cuda.current_device())
        if device.type not in ("cuda", "cpu"):
            raise ValueError(f"unsupported device {device}")
        self._device = device
        self._keep = []
        err = ctypes.create_string_buffer(512)
        with self._current():
            stream = torch.cuda.current_stream().cuda_stream if device.type == "cuda" else None
            self._handle = self._lib.wsf_open(
                seed, source.encode(), max_buckets, int(device.type == "cuda"), stream, err, len(err))
        if not self._handle:
            raise RuntimeError(err.value.decode())

    def _current(self):
        return torch.cuda.device(self._device if self._device.type == "cuda" else -1)

    def _check(self, rc):
        if rc:
            raise RuntimeError(self._lib.wsf_error(self._handle).decode())

    def add(self, name, tensor, shape=None, offset=None, wire=None):
        """Hash `tensor` as the box at `offset` of a logical tensor of `shape`.

        `wire` is the dtype both sides are compared in, for example torch.bfloat16 for an fp32 master copy.
        Views from narrow, transpose and select work without a copy.
        """
        if not self._handle:
            raise RuntimeError("fingerprint is closed")
        t = tensor.detach()
        if t.device != self._device:
            raise ValueError(f"{name} is on {t.device}, this fingerprint reads {self._device}")
        if t.layout != torch.strided or t.dtype not in _DTYPES or t.is_neg() or t.is_conj():
            raise TypeError(f"{name}: cannot hash {t.dtype} with layout {t.layout}")
        shape = tuple(t.shape) if shape is None else tuple(shape)
        offset = (0,) * t.dim() if offset is None else tuple(offset)
        if len(shape) != t.dim() or len(offset) != t.dim():
            raise ValueError(f"{name}: shape and offset need {t.dim()} dimensions")
        dims = ctypes.c_longlong * t.dim()
        dtype = _DTYPES[t.dtype]
        with self._current():
            self._check(self._lib.wsf_add(
                self._handle, name.encode(), t.data_ptr(), dtype.encode(),
                (_DTYPES[wire] if wire is not None else dtype).encode(), t.dim(),
                dims(*shape), dims(*offset), dims(*t.shape), dims(*t.stride())))
        self._keep.append(t)

    def save(self, path):
        """Wait for the kernels and write the manifest atomically."""
        if not self._handle:
            raise RuntimeError("fingerprint is closed")
        with self._current():
            self._check(self._lib.wsf_save(self._handle, os.fspath(path).encode()))
        self._keep.clear()

    def close(self):
        if self._handle:
            with self._current():
                self._lib.wsf_close(self._handle)
            self._handle = None
        self._keep.clear()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def diff(left, right, prev=(), report_bytes=1 << 20):
    """Compare manifest files. Returns (same, report). Raises ValueError when a manifest is unusable."""
    def pack(paths):
        paths = [os.fspath(p).encode() for p in paths]
        return (ctypes.c_char_p * len(paths))(*paths), len(paths)

    out = ctypes.create_string_buffer(report_bytes)
    rc = _library().wsf_diff(*pack(left), *pack(right), *pack(prev), out, report_bytes)
    report = out.value.decode(errors="replace")
    if rc == 2:
        raise ValueError(report.strip())
    return rc == 0, report
