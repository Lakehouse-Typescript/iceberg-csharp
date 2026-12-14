"""Parquet LZO (Hadoop block framing over LZO1X) checked against the system liblzo2.

    python -I tools/parquet/lzo_hadoop.py generate tests/Iceberg.Parquet.Tests/Fixtures
        writes lzo/<name>.bin plus liblzo2-compressed .hadoop (64 KiB blocks), .hadoop2 (blocks split in two
        compressed chunks) and .raw (one unframed LZO1X block) for the C# decoder tests.
    python -I tools/parquet/lzo_hadoop.py verify tests/Iceberg.Parquet.Tests/Fixtures/csharp
        decompresses every page of lzo.parquet (written by Iceberg.Parquet) with liblzo2 and compares it with the
        same page of lzo_uncompressed.parquet; writes lzo.parquet.liblzo2.json.
"""

from __future__ import annotations

import ctypes
import json
import random
import struct
import sys
from pathlib import Path

import pyarrow.parquet as pq

lib = ctypes.CDLL("liblzo2.so.2")
assert lib.__lzo_init_v2(0x20a0, ctypes.sizeof(ctypes.c_short), ctypes.sizeof(ctypes.c_int), ctypes.sizeof(ctypes.c_long),
                         ctypes.sizeof(ctypes.c_uint32), ctypes.sizeof(ctypes.c_ulong), ctypes.sizeof(ctypes.c_void_p),
                         ctypes.sizeof(ctypes.c_char_p), ctypes.sizeof(ctypes.c_void_p), -1) == 0
_sig = [ctypes.c_char_p, ctypes.c_ulong, ctypes.c_char_p, ctypes.POINTER(ctypes.c_ulong), ctypes.c_void_p]
for _fn in (lib.lzo1x_1_compress, lib.lzo1x_decompress_safe):
    _fn.argtypes = _sig
    _fn.restype = ctypes.c_int


def lzo_compress(data: bytes) -> bytes:
    out = ctypes.create_string_buffer(len(data) + len(data) // 16 + 64 + 3)
    out_len = ctypes.c_ulong(len(out))
    wrk = ctypes.create_string_buffer(1 << 17)
    assert lib.lzo1x_1_compress(data, len(data), out, ctypes.byref(out_len), wrk) == 0
    return out.raw[: out_len.value]


def lzo_decompress(data: bytes, size: int) -> bytes:
    out = ctypes.create_string_buffer(size + 16)
    out_len = ctypes.c_ulong(len(out))
    rc = lib.lzo1x_decompress_safe(data, len(data), out, ctypes.byref(out_len), None)
    assert rc == 0, f"liblzo2 rejected the block (rc={rc})"
    return out.raw[: out_len.value]


def hadoop_frame(data: bytes, block: int, chunks: int) -> bytes:
    out = bytearray()
    for start in range(0, len(data), block):
        piece = data[start:start + block]
        out += struct.pack(">i", len(piece))
        step = (len(piece) + chunks - 1) // chunks
        for c in range(0, len(piece), step):
            compressed = lzo_compress(piece[c:c + step])
            out += struct.pack(">i", len(compressed)) + compressed
    return bytes(out)


def hadoop_unframe(data: bytes, size: int) -> bytes:
    out = bytearray()
    pos = 0
    while pos < len(data):
        (block,) = struct.unpack_from(">i", data, pos)
        pos += 4
        end = len(out) + block
        while len(out) < end:
            (n,) = struct.unpack_from(">i", data, pos)
            pos += 4
            out += lzo_decompress(data[pos:pos + n], end - len(out))
            pos += n
    assert len(out) == size, (len(out), size)
    return bytes(out)


# ---- a minimal Thrift compact reader: enough to walk page headers.

def _varint(b: bytes, p: int):
    shift = result = 0
    while True:
        x = b[p]
        p += 1
        result |= (x & 0x7F) << shift
        if not x & 0x80:
            return result, p
        shift += 7


def _skip(b: bytes, p: int, t: int) -> int:
    if t in (1, 2):
        return p
    if t == 3:
        return p + 1
    if t in (4, 5, 6):
        return _varint(b, p)[1]
    if t == 7:
        return p + 8
    if t == 8:
        n, p = _varint(b, p)
        return p + n
    if t in (9, 10):
        h = b[p]
        p += 1
        n, et = h >> 4, h & 0x0F
        if n == 15:
            n, p = _varint(b, p)
        for _ in range(n):
            p = p + 1 if et in (1, 2) else _skip(b, p, et)
        return p
    if t == 12:
        return _struct(b, p)[1]
    raise ValueError(f"thrift type {t}")


def _struct(b: bytes, p: int):
    fields = {}
    last = 0
    while True:
        h = b[p]
        p += 1
        if h == 0:
            return fields, p
        t = h & 0x0F
        if h >> 4:
            fid = last + (h >> 4)
        else:
            v, p = _varint(b, p)
            fid = (v >> 1) ^ -(v & 1)
        last = fid
        if t == 5:
            v, p = _varint(b, p)
            fields[fid] = (v >> 1) ^ -(v & 1)
        else:
            p = _skip(b, p, t)


def pages(path: Path):
    """(page type, uncompressed size, page body) of every page of every column chunk."""
    data = path.read_bytes()
    md = pq.ParquetFile(path).metadata
    for g in range(md.num_row_groups):
        for c in range(md.num_columns):
            col = md.row_group(g).column(c)
            start = col.dictionary_page_offset if col.has_dictionary_page and col.dictionary_page_offset else col.data_page_offset
            pos, end = start, start + col.total_compressed_size
            while pos < end:
                header, body = _struct(data, pos)
                size = header[3]
                yield header[1], header[2], data[body:body + size]
                pos = body + size


def generate(fixtures: Path) -> None:
    out = fixtures / "lzo"
    out.mkdir(parents=True, exist_ok=True)
    rnd = random.Random(11)
    inputs = {
        "text": b"Iceberg tables keep their metadata in manifests and manifest lists. " * 4000,
        "random": bytes(rnd.randrange(256) for _ in range(150_000)),
        "runs": b"\x00" * 300_000 + bytes(range(256)) * 300,
        "small": b"tiny page",
    }
    for name, data in inputs.items():
        (out / f"{name}.bin").write_bytes(data)
        (out / f"{name}.hadoop").write_bytes(hadoop_frame(data, 64 * 1024, 1))
        (out / f"{name}.hadoop2").write_bytes(hadoop_frame(data, 64 * 1024, 2))
        (out / f"{name}.raw").write_bytes(lzo_compress(data))
    print("generated", len(inputs), "inputs")


def verify(directory: Path) -> None:
    lzo = list(pages(directory / "lzo.parquet"))
    plain = list(pages(directory / "lzo_uncompressed.parquet"))
    assert len(lzo) == len(plain), (len(lzo), len(plain))
    for (t1, size, body), (t2, size2, raw) in zip(lzo, plain):
        assert t1 == t2 and size == size2
        assert hadoop_unframe(body, size) == raw
    (directory / "lzo.parquet.liblzo2.json").write_text(json.dumps({"pages": len(lzo), "verified": True}) + "\n")
    print("verified", len(lzo), "pages")


if __name__ == "__main__":
    {"generate": generate, "verify": verify}[sys.argv[1]](Path(sys.argv[2]))
