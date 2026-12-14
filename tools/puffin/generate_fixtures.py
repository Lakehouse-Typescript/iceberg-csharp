#!/usr/bin/env python3
"""Generates cross-implementation fixtures for tests/Iceberg.Puffin.Tests.

Run with a Python that has `pyroaring`, `datasketches` and `lz4` installed:

    python -I tools/puffin/generate_fixtures.py tests/Iceberg.Puffin.Tests/Fixtures

Every input is produced by a deterministic generator that the C# tests re-implement (see
`FixtureInputs.cs`), so the JSON manifests only describe inputs; the binary files hold what the
reference libraries produced:

* roaring/<case>.bin  -- pyroaring BitMap64(...).run_optimize().serialize() (CRoaring portable 64-bit format)
* theta/<case>.bin    -- datasketches (C++) compact theta sketch .serialize(); <case>.v4.bin is
                         .serialize(True) (compressed, serial version 4); cases.json records estimates and bounds
* lz4/<case>.lz4      -- lz4.frame.compress(...) with various frame options; liblz4 (through ctypes) frames with
                         dictionaries and dictionary IDs; a multi-frame stream with skippable and legacy frames

Java-written fixtures (datasketches-java, iceberg-core) come from tools/puffin/java/generate.sh.
"""

import ctypes
import ctypes.util
import hashlib
import json
import os
import struct
import sys

import datasketches
import lz4.block
import lz4.frame
from pyroaring import BitMap64

MASK64 = (1 << 64) - 1


def lcg(seed, count, modulus):
    """64-bit LCG (Knuth MMIX constants); values are (state >> 33) % modulus."""
    state = seed & MASK64
    for _ in range(count):
        state = (state * 6364136223846793005 + 1442695040888963407) & MASK64
        yield (state >> 33) % modulus


def roaring_positions(case):
    positions = set(case.get("values", []))
    for start, end in case.get("ranges", []):
        positions.update(range(start, end))
    if "lcg" in case:
        g = case["lcg"]
        positions.update(g["offset"] + v for v in lcg(g["seed"], g["count"], g["mod"]))
    return positions


ROARING_CASES = [
    {"name": "empty"},
    {"name": "alternating", "values": [1, 3, 5, 7, 9]},
    # One container per tie case: (3 values, 1 run) and (5 values, 2 runs) stay arrays, (4 values, 1 run) becomes a run.
    {"name": "array-tie", "values": [10, 11, 12, 65636, 65637, 65638, 65639, 132072, 132073, 132075, 132076, 132077]},
    {"name": "dense-bitmap", "ranges": [], "lcg": {"seed": 7, "count": 20000, "mod": 65536, "offset": 0}},
    {"name": "runs", "ranges": [[0, 1000], [5000, 70000], [200000, 200001]]},
    {"name": "full-container", "ranges": [[65536, 131072]]},
    {
        "name": "mixed-with-offsets",
        "values": [3, 77, 9000],
        "ranges": [[131072, 140000], [262144, 262150], [400000, 400100]],
        "lcg": {"seed": 11, "count": 9000, "mod": 65536, "offset": 65536},
    },
    {
        "name": "multi-key",
        "values": [5, (1 << 32) + 7, (1 << 40) + 1, (1 << 62) + 12345],
        "ranges": [[(1 << 33) - 10, (1 << 33) + 10]],
    },
    {"name": "random-large", "lcg": {"seed": 42, "count": 50000, "mod": 10_000_000, "offset": 0}},
]


def string_values(prefix, count):
    return [f"{prefix}{i}" for i in range(count)]


def unicode_values(count):
    # Varying UTF-8 lengths (1..~45 bytes) exercise every MurmurHash3 tail length.
    return ["ü" * (i % 17) + "€" * (i % 5) + str(i) for i in range(count)]


def theta_inputs(case):
    kind = case["kind"]
    if kind == "none":
        return []
    if kind == "strings":
        return string_values(case["prefix"], case["count"])
    if kind == "unicode":
        return unicode_values(case["count"])
    if kind == "longs":
        return [i * case["step"] for i in range(case["count"])]
    raise ValueError(kind)


THETA_CASES = [
    {"name": "empty", "kind": "none"},
    {"name": "single", "kind": "strings", "prefix": "only-", "count": 1},
    {"name": "strings-1000", "kind": "strings", "prefix": "value-", "count": 1000},
    {"name": "longs-7680", "kind": "longs", "step": 7919, "count": 7680},
    {"name": "longs-7681", "kind": "longs", "step": 7919, "count": 7681},
    {"name": "strings-100000", "kind": "strings", "prefix": "value-", "count": 100000},
    {"name": "longs-200000", "kind": "longs", "step": -3, "count": 200000},
    {"name": "unicode-3000", "kind": "unicode", "count": 3000},
    {"name": "lgk5-strings-1000", "kind": "strings", "prefix": "k5-", "count": 1000, "lg_k": 5},
    {"name": "p05-empty", "kind": "none", "p": 0.5},
    {"name": "p01-single", "kind": "strings", "prefix": "only-", "count": 1, "p": 0.1},
    {"name": "p05-strings-1000", "kind": "strings", "prefix": "value-", "count": 1000, "p": 0.5},
    {"name": "p001-longs-100000", "kind": "longs", "step": -3, "count": 100000, "p": 0.01},
    {"name": "p02-unicode-20000", "kind": "unicode", "count": 20000, "p": 0.2},
]

THETA_UNIONS = [
    {"name": "union-exact-overflow", "inputs": [
        {"kind": "strings", "prefix": "a-", "count": 3000},
        {"kind": "strings", "prefix": "b-", "count": 3000},
    ]},
    {"name": "union-estimation", "inputs": [
        {"kind": "strings", "prefix": "value-", "count": 100000},
        {"kind": "longs", "step": -3, "count": 200000},
        {"kind": "strings", "prefix": "value-", "count": 50},
    ]},
]


def build_sketch(case):
    sketch = datasketches.update_theta_sketch(case.get("lg_k", 12), case.get("p", 1.0))
    for v in theta_inputs(case):
        sketch.update(v)
    return sketch


def bounds(sketch):
    return {f"{kind}{sd}": (sketch.get_lower_bound(sd) if kind == "lb" else sketch.get_upper_bound(sd))
            for kind in ("lb", "ub") for sd in (1, 2, 3)}


def text_data(lines):
    return "".join(f"line {i}: the quick brown fox jumps over {i * i % 97} lazy dogs\n" for i in range(lines)).encode()


def random_data(size):
    return bytes(v & 0xFF for v in lcg(99, size, 256))


LZ4_CASES = [
    {"name": "linked-64k", "data": {"text": 8000}, "options": {"block_size": lz4.frame.BLOCKSIZE_MAX64KB, "block_linked": True, "content_checksum": True, "store_size": True}},
    {"name": "independent-block-checksum", "data": {"text": 3000}, "options": {"block_size": lz4.frame.BLOCKSIZE_MAX64KB, "block_linked": False, "block_checksum": True, "store_size": True}},
    {"name": "no-content-size", "data": {"text": 5000}, "options": {"block_size": lz4.frame.BLOCKSIZE_MAX256KB, "block_linked": True, "store_size": False}},
    {"name": "incompressible", "data": {"random": 70000}, "options": {"block_size": lz4.frame.BLOCKSIZE_MAX64KB, "store_size": True, "content_checksum": True}},
    {"name": "empty", "data": {"text": 0}, "options": {"store_size": True, "content_checksum": True}},
]


def lz4_data(spec):
    return text_data(spec["text"]) if "text" in spec else random_data(spec["random"])


# --- The reference LZ4 frame library (liblz4) through ctypes, for features python-lz4 does not expose:
# dictionaries and dictionary IDs.

class _FrameInfo(ctypes.Structure):
    _fields_ = [("blockSizeID", ctypes.c_int), ("blockMode", ctypes.c_int), ("contentChecksumFlag", ctypes.c_int),
                ("frameType", ctypes.c_int), ("contentSize", ctypes.c_ulonglong), ("dictID", ctypes.c_uint),
                ("blockChecksumFlag", ctypes.c_int)]


class _Preferences(ctypes.Structure):
    _fields_ = [("frameInfo", _FrameInfo), ("compressionLevel", ctypes.c_int), ("autoFlush", ctypes.c_uint),
                ("favorDecSpeed", ctypes.c_uint), ("reserved", ctypes.c_uint * 3)]


def _liblz4():
    lib = ctypes.CDLL(ctypes.util.find_library("lz4") or "liblz4.so.1")
    p, size, u = ctypes.c_void_p, ctypes.c_size_t, ctypes.c_uint
    lib.LZ4F_isError.argtypes, lib.LZ4F_isError.restype = [size], u
    lib.LZ4F_createCompressionContext.argtypes, lib.LZ4F_createCompressionContext.restype = [ctypes.POINTER(p), u], size
    lib.LZ4F_freeCompressionContext.argtypes, lib.LZ4F_freeCompressionContext.restype = [p], size
    lib.LZ4F_createDecompressionContext.argtypes, lib.LZ4F_createDecompressionContext.restype = [ctypes.POINTER(p), u], size
    lib.LZ4F_freeDecompressionContext.argtypes, lib.LZ4F_freeDecompressionContext.restype = [p], size
    lib.LZ4F_createCDict.argtypes, lib.LZ4F_createCDict.restype = [ctypes.c_char_p, size], p
    lib.LZ4F_freeCDict.argtypes, lib.LZ4F_freeCDict.restype = [p], None
    lib.LZ4F_compressFrameBound.argtypes, lib.LZ4F_compressFrameBound.restype = [size, ctypes.POINTER(_Preferences)], size
    lib.LZ4F_compressFrame_usingCDict.argtypes = [p, ctypes.c_char_p, size, ctypes.c_char_p, size, p, ctypes.POINTER(_Preferences)]
    lib.LZ4F_compressFrame_usingCDict.restype = size
    lib.LZ4F_decompress_usingDict.argtypes = [p, ctypes.c_void_p, ctypes.POINTER(size), ctypes.c_void_p, ctypes.POINTER(size),
                                              ctypes.c_char_p, size, p]
    lib.LZ4F_decompress_usingDict.restype = size
    return lib


def liblz4_compress(data, dictionary, dict_id=0, block_size_id=4, linked=True, content_checksum=True,
                    block_checksum=False, content_size=True):
    lib = _liblz4()
    prefs = _Preferences()
    prefs.frameInfo.blockSizeID = block_size_id
    prefs.frameInfo.blockMode = 0 if linked else 1
    prefs.frameInfo.contentChecksumFlag = 1 if content_checksum else 0
    prefs.frameInfo.blockChecksumFlag = 1 if block_checksum else 0
    prefs.frameInfo.contentSize = 1 if content_size else 0  # non-zero means "record the size"
    prefs.frameInfo.dictID = dict_id
    cctx = ctypes.c_void_p()
    assert not lib.LZ4F_isError(lib.LZ4F_createCompressionContext(ctypes.byref(cctx), 100))
    cdict = lib.LZ4F_createCDict(dictionary, len(dictionary))
    bound = lib.LZ4F_compressFrameBound(len(data), ctypes.byref(prefs))
    dst = ctypes.create_string_buffer(bound)
    n = lib.LZ4F_compressFrame_usingCDict(cctx, dst, bound, data, len(data), cdict, ctypes.byref(prefs))
    lib.LZ4F_freeCDict(cdict)
    lib.LZ4F_freeCompressionContext(cctx)
    assert not lib.LZ4F_isError(n), "LZ4F compression failed"
    return dst.raw[:n]


def liblz4_decompress(frame, dictionary=b""):
    """Decodes one frame with liblz4 (LZ4F_decompress_usingDict)."""
    lib = _liblz4()
    dctx = ctypes.c_void_p()
    assert not lib.LZ4F_isError(lib.LZ4F_createDecompressionContext(ctypes.byref(dctx), 100))
    src = ctypes.create_string_buffer(frame, len(frame))
    out = bytearray()
    chunk = ctypes.create_string_buffer(1 << 20)
    pos = 0
    while True:
        dst_size = ctypes.c_size_t(len(chunk))
        src_size = ctypes.c_size_t(len(frame) - pos)
        hint = lib.LZ4F_decompress_usingDict(dctx, chunk, ctypes.byref(dst_size), ctypes.addressof(src) + pos,
                                             ctypes.byref(src_size), dictionary, len(dictionary), None)
        assert not lib.LZ4F_isError(hint), "LZ4F decompression failed"
        out += chunk.raw[:dst_size.value]
        pos += src_size.value
        if hint == 0:
            break
        assert src_size.value or dst_size.value, "LZ4F decompression made no progress"
    lib.LZ4F_freeDecompressionContext(dctx)
    assert pos == len(frame), "trailing bytes after the frame"
    return bytes(out)


LZ4_DICTIONARY = text_data(3000)  # ~150 KB; frames use its last 64 KB

LIBLZ4_CASES = [
    {"name": "dict-id-linked", "data": {"text": 5000}, "dict_id": 0xC0FFEE, "options": {"block_size_id": 4, "linked": True}},
    {"name": "dict-id-independent-block-checksum", "data": {"text": 5000}, "dict_id": 7,
     "options": {"block_size_id": 4, "linked": False, "block_checksum": True, "content_checksum": False}},
    {"name": "dict-no-id-1mb", "data": {"text": 20000}, "dict_id": 0,
     "options": {"block_size_id": 6, "linked": True, "content_size": False}},
]


def legacy_frame(data):
    """Legacy frame (magic 0x184C2102): independent blocks of up to 8 MiB, each prefixed by its compressed size."""
    out = struct.pack("<I", 0x184C2102)
    for start in range(0, len(data), 8 << 20):
        block = lz4.block.compress(data[start:start + (8 << 20)], store_size=False)
        out += struct.pack("<I", len(block)) + block
    return out


def multi_frame_stream():
    """Skippable frame, two LZ4 frames, another skippable frame, and a legacy frame, as the lz4 CLI accepts."""
    parts = [
        struct.pack("<II", 0x184D2A50, 10) + b"0123456789",
        lz4.frame.compress(text_data(100), store_size=True),
        struct.pack("<II", 0x184D2A5F, 0),
        lz4.frame.compress(text_data(200), block_linked=True, block_size=lz4.frame.BLOCKSIZE_MAX64KB),
        legacy_frame(text_data(300)),
    ]
    return b"".join(parts), text_data(100) + text_data(200) + text_data(300)


def main(out_dir):
    os.makedirs(os.path.join(out_dir, "roaring"), exist_ok=True)
    os.makedirs(os.path.join(out_dir, "theta"), exist_ok=True)
    os.makedirs(os.path.join(out_dir, "lz4"), exist_ok=True)

    roaring_manifest = []
    for case in ROARING_CASES:
        bitmap = BitMap64(sorted(roaring_positions(case)))
        bitmap.run_optimize()
        data = bitmap.serialize()
        with open(os.path.join(out_dir, "roaring", case["name"] + ".bin"), "wb") as f:
            f.write(data)
        roaring_manifest.append({**case, "cardinality": len(bitmap), "size": len(data)})
    with open(os.path.join(out_dir, "roaring", "cases.json"), "w") as f:
        json.dump(roaring_manifest, f, indent=2)

    theta_manifest = []
    for case in THETA_CASES:
        compact = build_sketch(case).compact()
        with open(os.path.join(out_dir, "theta", case["name"] + ".bin"), "wb") as f:
            f.write(compact.serialize())
        with open(os.path.join(out_dir, "theta", case["name"] + ".v4.bin"), "wb") as f:
            f.write(compact.serialize(True))
        theta_manifest.append({
            **case,
            "estimate": compact.get_estimate(),
            "retained": compact.num_retained,
            "theta64": compact.theta64,
            "estimation_mode": compact.is_estimation_mode(),
            **bounds(compact),
        })
    for case in THETA_UNIONS:
        union = datasketches.theta_union(12)
        for spec in case["inputs"]:
            union.update(build_sketch(spec))
        result = union.get_result()
        with open(os.path.join(out_dir, "theta", case["name"] + ".bin"), "wb") as f:
            f.write(result.serialize())
        with open(os.path.join(out_dir, "theta", case["name"] + ".v4.bin"), "wb") as f:
            f.write(result.serialize(True))
        theta_manifest.append({
            **case,
            **bounds(result),
            "kind": "union",
            "estimate": result.get_estimate(),
            "retained": result.num_retained,
            "theta64": result.theta64,
            "estimation_mode": result.is_estimation_mode(),
        })
    with open(os.path.join(out_dir, "theta", "cases.json"), "w") as f:
        json.dump(theta_manifest, f, indent=2)

    lz4_manifest = []
    for case in LZ4_CASES:
        data = lz4_data(case["data"])
        frame = lz4.frame.compress(data, **case["options"])
        with open(os.path.join(out_dir, "lz4", case["name"] + ".lz4"), "wb") as f:
            f.write(frame)
        lz4_manifest.append({"name": case["name"], "data": case["data"], "length": len(data),
                             "sha256": hashlib.sha256(data).hexdigest()})

    with open(os.path.join(out_dir, "lz4", "dictionary.bin"), "wb") as f:
        f.write(LZ4_DICTIONARY)
    for case in LIBLZ4_CASES:
        data = lz4_data(case["data"])
        frame = liblz4_compress(data, LZ4_DICTIONARY, case["dict_id"], **case["options"])
        assert liblz4_decompress(frame, LZ4_DICTIONARY) == data
        with open(os.path.join(out_dir, "lz4", case["name"] + ".lz4"), "wb") as f:
            f.write(frame)
        lz4_manifest.append({"name": case["name"], "data": case["data"], "length": len(data), "dictionary": True,
                             "dict_id": case["dict_id"], "sha256": hashlib.sha256(data).hexdigest()})

    stream, content = multi_frame_stream()
    with open(os.path.join(out_dir, "lz4", "multi-frame.lz4"), "wb") as f:
        f.write(stream)
    lz4_manifest.append({"name": "multi-frame", "length": len(content), "sha256": hashlib.sha256(content).hexdigest(),
                         "stream": True})
    with open(os.path.join(out_dir, "lz4", "legacy.lz4"), "wb") as f:
        f.write(legacy_frame(text_data(2000)))
    lz4_manifest.append({"name": "legacy", "data": {"text": 2000}, "length": len(text_data(2000)), "stream": True,
                         "sha256": hashlib.sha256(text_data(2000)).hexdigest()})

    # A Puffin file whose footer is a multi-block, block-linked LZ4 frame.
    footer = json.dumps({
        "blobs": [{"type": "some-blob", "fields": [1], "snapshot-id": 2, "sequence-number": 1,
                   "offset": 4, "length": 9}],
        "properties": {"created-by": "lz4 python fixture", "padding": text_data(4000).decode()},
    }, separators=(",", ":")).encode()
    payload = lz4.frame.compress(footer, block_size=lz4.frame.BLOCKSIZE_MAX64KB, block_linked=True, store_size=True)
    puffin = b"PFA1" + b"abcdefghi" + b"PFA1" + payload + struct.pack("<ii", len(payload), 1) + b"PFA1"
    with open(os.path.join(out_dir, "lz4", "compressed-footer-linked.puffin"), "wb") as f:
        f.write(puffin)
    lz4_manifest.append({"name": "compressed-footer-linked.puffin", "length": len(footer),
                         "sha256": hashlib.sha256(footer).hexdigest()})
    with open(os.path.join(out_dir, "lz4", "cases.json"), "w") as f:
        json.dump(lz4_manifest, f, indent=2)

    print(f"wrote {len(roaring_manifest)} roaring, {len(theta_manifest)} theta, {len(lz4_manifest)} lz4 fixtures to {out_dir}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "tests/Iceberg.Puffin.Tests/Fixtures")
