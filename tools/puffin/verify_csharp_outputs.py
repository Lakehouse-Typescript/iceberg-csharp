#!/usr/bin/env python3
"""Checks C#-written Puffin artifacts with the reference Python libraries.

    PUFFIN_EXPORT_DIR=/tmp/puffin-export dotnet test tests/Iceberg.Puffin.Tests --filter PythonExportTests
    python -I tools/puffin/verify_csharp_outputs.py /tmp/puffin-export tests/Iceberg.Puffin.Tests/Fixtures

Needs pyroaring, datasketches, lz4, pyiceberg and the system liblz4. Verifies that:
* pyroaring deserializes every C# Roaring 64-bit bitmap (sparse and Java bucket layouts) to the expected positions,
  byte-identical to its own output;
* datasketches deserializes every C# compact theta sketch (serial versions 1-4, sampled sketches) with the expected
  estimate, bounds, retained count and theta, and re-compresses v4 sketches to the same bytes;
* pyiceberg reads the C# deletion-vector Puffin file and the zstd-compressed NDV statistics file;
* liblz4 and python-lz4 decompress C# LZ4 frames for every frame option (dictionaries and dictionary IDs included),
  an LZ4-compressed Puffin footer, and a legacy frame.
"""

import importlib.util
import json
import os
import struct
import sys

import datasketches
import lz4.block
import lz4.frame
from pyroaring import BitMap64
from pyiceberg.table.deletion_vector import deletion_vectors_from_puffin_file
from pyiceberg.table.puffin import PuffinFile


def load_generator():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "generate_fixtures.py")
    spec = importlib.util.spec_from_file_location("generate_fixtures", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main(export_dir, fixtures_dir):
    gen = load_generator()
    checks = 0

    with open(os.path.join(fixtures_dir, "roaring", "cases.json")) as f:
        roaring_cases = json.load(f)
    for case in roaring_cases:
        with open(os.path.join(export_dir, "roaring", case["name"] + ".bin"), "rb") as f:
            data = f.read()
        expected = BitMap64(sorted(gen.roaring_positions(case)))
        actual = BitMap64.deserialize(data)
        assert actual == expected, f"roaring {case['name']}: positions differ"
        expected.run_optimize()
        assert expected.serialize() == data, f"roaring {case['name']}: bytes differ from pyroaring"
        checks += 1
        java_layout = os.path.join(export_dir, "roaring", case["name"] + ".java.bin")
        if os.path.exists(java_layout):  # Java's layout: a bucket for every key, empty ones included
            with open(java_layout, "rb") as f:
                assert BitMap64.deserialize(f.read()) == expected, f"roaring {case['name']}: Java layout positions differ"
            checks += 1

    with open(os.path.join(fixtures_dir, "theta", "cases.json")) as f:
        theta_cases = json.load(f)
    for case in theta_cases:
        # .v1/.v2: the legacy layouts the C# tests feed to CompactThetaSketch.Deserialize, read here by datasketches.
        for suffix in (".bin", ".v4.bin", ".v1.bin", ".v2.bin"):
            with open(os.path.join(export_dir, "theta", case["name"] + suffix), "rb") as f:
                data = f.read()
            sketch = datasketches.compact_theta_sketch.deserialize(data)
            label = f"theta {case['name']}{suffix}"
            assert sketch.get_estimate() == case["estimate"], f"{label}: estimate {sketch.get_estimate()} != {case['estimate']}"
            assert sketch.num_retained == case["retained"], f"{label}: retained"
            assert sketch.theta64 == case["theta64"], f"{label}: theta"
            assert sketch.is_empty() == (case["kind"] == "none"), f"{label}: empty"
            for sd in (1, 2, 3):
                assert sketch.get_lower_bound(sd) == case[f"lb{sd}"], f"{label}: lower bound {sd}"
                assert sketch.get_upper_bound(sd) == case[f"ub{sd}"], f"{label}: upper bound {sd}"
            if suffix == ".v4.bin" and data[1] == 4:  # unsuitable sketches fall back to the (Java-layout) v3 form
                assert sketch.serialize(True) == data, f"{label}: compressed bytes differ from datasketches"
            checks += 1

    with open(os.path.join(export_dir, "dv.puffin"), "rb") as f:
        puffin = PuffinFile(f.read())
    with open(os.path.join(export_dir, "dv.json")) as f:
        expected_dvs = json.load(f)
    vectors = deletion_vectors_from_puffin_file(puffin)
    assert len(vectors) == len(expected_dvs), "deletion vector count"
    for dv in vectors:
        positions = dv.to_vector().to_pylist()
        assert positions == expected_dvs[dv.referenced_data_file], f"dv {dv.referenced_data_file}: positions differ"
        checks += 1
    for blob in puffin.footer.blobs:
        assert blob.snapshot_id == -1 and blob.sequence_number == -1 and blob.compression_codec is None
        assert blob.fields == [2147483645]
        assert int(blob.properties["cardinality"]) == len(expected_dvs[blob.properties["referenced-data-file"]])

    with open(os.path.join(export_dir, "stats.json")) as f:
        expected_ndv = json.load(f)
    with open(os.path.join(export_dir, "stats-zstd.puffin"), "rb") as f:
        stats = PuffinFile(f.read())
    for blob in stats.footer.blobs:
        assert blob.type == "apache-datasketches-theta-v1" and blob.compression_codec == "zstd"
        sketch = datasketches.compact_theta_sketch.deserialize(stats.get_blob_payload(blob))
        estimate = expected_ndv[str(blob.fields[0])]
        assert sketch.get_estimate() == estimate, f"ndv field {blob.fields[0]}: {sketch.get_estimate()} != {estimate}"
        assert int(blob.properties["ndv"]) == int(estimate)  # Java truncates
        checks += 1

    with open(os.path.join(export_dir, "stats-lz4-footer.puffin"), "rb") as f:
        data = f.read()
    payload_size, flags = struct.unpack("<ii", data[-12:-4])
    assert flags == 1 and data[-4:] == b"PFA1" and data[:4] == b"PFA1"
    footer = json.loads(lz4.frame.decompress(data[-12 - payload_size:-12]))
    for blob in footer["blobs"]:
        raw = data[blob["offset"]:blob["offset"] + blob["length"]]
        sketch = datasketches.compact_theta_sketch.deserialize(lz4.frame.decompress(raw))
        assert sketch.get_estimate() == expected_ndv[str(blob["fields"][0])]
        checks += 1

    for name, expected in [("text", gen.text_data(8000)), ("random", gen.random_data(70000)), ("empty", b"")]:
        with open(os.path.join(export_dir, "lz4", name + ".lz4"), "rb") as f:
            assert lz4.frame.decompress(f.read()) == expected, f"lz4 {name}"
        checks += 1

    # Every frame option, decoded by the reference library (liblz4), with the dictionary where one was used.
    dictionary = gen.LZ4_DICTIONARY
    with open(os.path.join(fixtures_dir, "lz4", "dictionary.bin"), "rb") as f:
        assert f.read() == dictionary
    expected = gen.text_data(5000)
    for name in sorted(os.listdir(os.path.join(export_dir, "lz4"))):
        if not name.startswith("options-"):
            continue
        with open(os.path.join(export_dir, "lz4", name), "rb") as f:
            frame = f.read()
        uses_dictionary = not name.endswith("-none.lz4")
        assert gen.liblz4_decompress(frame, dictionary if uses_dictionary else b"") == expected, f"lz4 {name}"
        if not uses_dictionary:
            assert lz4.frame.decompress(frame) == expected, f"lz4 {name} (python-lz4)"
        checks += 1

    # Legacy frame: magic, then blocks prefixed by their compressed size, decoded with the reference block decoder.
    with open(os.path.join(export_dir, "lz4", "legacy.lz4"), "rb") as f:
        legacy = f.read()
    assert struct.unpack("<I", legacy[:4])[0] == 0x184C2102
    pos, content = 4, b""
    while pos < len(legacy):
        (size,) = struct.unpack("<I", legacy[pos:pos + 4])
        content += lz4.block.decompress(legacy[pos + 4:pos + 4 + size], uncompressed_size=8 << 20)
        pos += 4 + size
    assert content == gen.text_data(2000), "lz4 legacy"
    checks += 1

    print(f"OK: {checks} C# outputs verified with pyroaring, datasketches, pyiceberg and lz4")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "tests/Iceberg.Puffin.Tests/Fixtures")
