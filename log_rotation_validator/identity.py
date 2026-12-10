from __future__ import annotations

import ctypes
import hashlib
import os
import sys
from dataclasses import dataclass
from pathlib import Path


STATX_BTIME = 0x00000800
AT_FDCWD = -100
AT_SYMLINK_NOFOLLOW = 0x00000100


class _StatxTimestamp(ctypes.Structure):
    _fields_ = [
        ("tv_sec", ctypes.c_int64),
        ("tv_nsec", ctypes.c_uint32),
        ("reserved", ctypes.c_uint32),
    ]


class _Statx(ctypes.Structure):
    _fields_ = [
        ("stx_mask", ctypes.c_uint32),
        ("stx_blksize", ctypes.c_uint32),
        ("stx_attributes", ctypes.c_uint64),
        ("stx_nlink", ctypes.c_uint32),
        ("stx_uid", ctypes.c_uint32),
        ("stx_gid", ctypes.c_uint32),
        ("stx_mode", ctypes.c_uint16),
        ("stx_spare0", ctypes.c_uint16),
        ("stx_ino", ctypes.c_uint64),
        ("stx_size", ctypes.c_uint64),
        ("stx_blocks", ctypes.c_uint64),
        ("stx_attributes_mask", ctypes.c_uint64),
        ("stx_atime", _StatxTimestamp),
        ("stx_btime", _StatxTimestamp),
        ("stx_ctime", _StatxTimestamp),
        ("stx_mtime", _StatxTimestamp),
        ("stx_rdev_major", ctypes.c_uint32),
        ("stx_rdev_minor", ctypes.c_uint32),
        ("stx_dev_major", ctypes.c_uint32),
        ("stx_dev_minor", ctypes.c_uint32),
        ("stx_mnt_id", ctypes.c_uint64),
        ("stx_dio_mem_align", ctypes.c_uint64),
        ("stx_dio_offset_align", ctypes.c_uint64),
        ("stx_spare3", ctypes.c_uint64 * 12),
    ]


_libc: ctypes.CDLL | None = None


def _libc_statx():
    global _libc
    if _libc is not None:
        return _libc
    if sys.platform != "linux":
        return None
    try:
        libc = ctypes.CDLL("libc.so.6", use_errno=True)
        libc.statx.argtypes = [
            ctypes.c_int,
            ctypes.c_char_p,
            ctypes.c_int,
            ctypes.c_uint,
            ctypes.POINTER(_Statx),
        ]
        libc.statx.restype = ctypes.c_int
        _libc = libc
        return libc
    except (AttributeError, OSError):
        return None


def birth_time_ns(path: str | os.PathLike[str]) -> int | None:
    """Return the inode birth time when statx exposes it."""
    libc = _libc_statx()
    if libc is None:
        return None
    statx = _Statx()
    encoded = os.fsencode(path)
    rc = libc.statx(AT_FDCWD, encoded, AT_SYMLINK_NOFOLLOW, STATX_BTIME, ctypes.byref(statx))
    if rc != 0:
        return None
    if not (statx.stx_mask & STATX_BTIME):
        return None
    return statx.stx_btime.tv_sec * 1_000_000_000 + statx.stx_btime.tv_nsec


@dataclass(frozen=True)
class PhysicalIdentity:
    device: int
    inode: int
    birth_ns: int
    ctime_ns: int

    def key(self) -> tuple[int, int, int]:
        return (self.device, self.inode, self.birth_ns)

    def canonical(self) -> str:
        return f"{self.device}:{self.inode}:{self.birth_ns}"


def fingerprint_path(path: str | os.PathLike[str]) -> PhysicalIdentity:
    path = Path(path)
    stat_result = os.stat(path)
    birth = birth_time_ns(path)
    if birth is None:
        birth = stat_result.st_ctime_ns
    return PhysicalIdentity(
        device=stat_result.st_dev,
        inode=stat_result.st_ino,
        birth_ns=birth,
        ctime_ns=stat_result.st_ctime_ns,
    )


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def make_batch_id(
    file_uid: str,
    incarnation_id: str,
    generation: int,
    start_offset: int,
    end_offset: int,
    payload_sha: str,
) -> str:
    canonical = "\0".join(
        [file_uid, incarnation_id, str(generation), str(start_offset), str(end_offset), payload_sha]
    ).encode("utf-8")
    return "batch-" + hashlib.sha256(canonical).hexdigest()


def fsync_directory(path: str | os.PathLike[str]) -> None:
    directory = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
