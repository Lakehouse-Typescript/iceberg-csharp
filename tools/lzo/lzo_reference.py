"""Reference LZO1X vectors from the system liblzo2 (ctypes), and verification of C#-compressed blocks.

    python -I tools/lzo/lzo_reference.py generate tests/Iceberg.Tests/Fixtures/lzo
    python -I tools/lzo/lzo_reference.py verify <dir-with-*.bin-and-*.cs.lzo>
"""
import ctypes
import os
import random
import sys
from pathlib import Path

lib = ctypes.CDLL("liblzo2.so.2")
assert lib.__lzo_init_v2(0x20a0, ctypes.sizeof(ctypes.c_short), ctypes.sizeof(ctypes.c_int), ctypes.sizeof(ctypes.c_long),
                         ctypes.sizeof(ctypes.c_uint32), ctypes.sizeof(ctypes.c_ulong), ctypes.sizeof(ctypes.c_void_p),
                         ctypes.sizeof(ctypes.c_char_p), ctypes.sizeof(ctypes.c_void_p), -1) == 0


_sig = [ctypes.c_char_p, ctypes.c_ulong, ctypes.c_char_p, ctypes.POINTER(ctypes.c_ulong), ctypes.c_void_p]
for _fn in (lib.lzo1x_1_compress, lib.lzo1x_999_compress, lib.lzo1x_decompress_safe):
    _fn.argtypes = _sig
    _fn.restype = ctypes.c_int


def compress(data: bytes, level: str) -> bytes:
    out = ctypes.create_string_buffer(len(data) + len(data) // 16 + 64 + 3)
    out_len = ctypes.c_ulong(len(out))
    wrk = ctypes.create_string_buffer(1 << 21)
    fn = lib.lzo1x_999_compress if level == "999" else lib.lzo1x_1_compress
    assert fn(data, len(data), out, ctypes.byref(out_len), wrk) == 0
    return out.raw[: out_len.value]


def decompress(data: bytes, size: int) -> bytes:
    out = ctypes.create_string_buffer(size + 16)
    out_len = ctypes.c_ulong(len(out))
    rc = lib.lzo1x_decompress_safe(data, len(data), out, ctypes.byref(out_len), None)
    assert rc == 0, f"liblzo2 rejected block (rc={rc})"
    return out.raw[: out_len.value]


def inputs():
    rnd = random.Random(7)
    yield "empty", b""
    yield "tiny", b"abc"
    yield "text", (b"Iceberg tables keep metadata in manifests. " * 300)
    yield "random", bytes(rnd.randrange(256) for _ in range(20000))
    yield "runs", b"\x00" * 70000 + b"\x01" * 3000 + bytes(range(256)) * 40
    yield "mixed", b"".join(bytes(rnd.randrange(8) for _ in range(rnd.randrange(1, 300))) * rnd.randrange(1, 5) for _ in range(400))


if __name__ == "__main__":
    mode, root = sys.argv[1], Path(sys.argv[2])
    if mode == "generate":
        root.mkdir(parents=True, exist_ok=True)
        for name, data in inputs():
            (root / f"{name}.bin").write_bytes(data)
            for level in ("1", "999"):
                (root / f"{name}.lzo{level}").write_bytes(compress(data, level))
        print("generated", len(list(inputs())), "inputs")
    else:
        bad = 0
        for f in sorted(root.glob("*.cs.lzo")):
            original = (root / f.name.replace(".cs.lzo", ".bin")).read_bytes()
            ok = decompress(f.read_bytes(), len(original)) == original
            bad += not ok
            print(f.name, "ok" if ok else "MISMATCH")
        print("OK" if bad == 0 else f"{bad} failure(s)")
