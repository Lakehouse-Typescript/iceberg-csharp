"""Writes pyarrow fixtures for page indexes, bloom filters, external column chunks and modular encryption.

Usage:
    python -I tools/parquet/gen_feature_fixtures.py <parquet-testing dir> tests/Iceberg.Parquet.Tests/Fixtures

Outputs under features/:
  page_index.parquet       sorted columns, small pages, page index (ColumnIndex/OffsetIndex)
  bloom.parquet            bloom filters on several columns (ndv/fpp in bloom.expected.json)
  external/                part-0/1.parquet plus a _metadata file whose column chunks point at them
  large_string_map.brotli.parquet   parquet-testing's file with 2 GiB of uncompressed column data
  encryption/              parquet-testing *.parquet.encrypted (+ aes256/ and the external key material),
                           and pyarrow-written encrypted files (explicit keys and an in-memory KMS)
Every *.parquet gets a <name>.expected.json with the Iceberg schema and canonical rows (see canonical.py).
The KMS wraps keys as base64(key XOR master key); kms.json records the master keys for the C# tests.
"""

from __future__ import annotations

import base64
import json
import os
import shutil
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import pyarrow.parquet.encryption as pe  # noqa: E402

from canonical import canonical_rows  # noqa: E402

MASTER_KEYS = {
    "footer_key": "0123456789012345",
    "col_key_1": "1234567890123450",
    "col_key_2": "1234567890123451",
}


def fid(name, type_, field_id, nullable=True):
    return pa.field(name, type_, nullable, metadata={"PARQUET:field_id": str(field_id)})


def ice(fid_, name, type_, required=False):
    return {"id": fid_, "name": name, "type": type_, "required": required}


def write_expected(path: Path, table: pa.Table, schema: dict, **extra):
    data = {"schema": schema, "rows": canonical_rows(table), **extra}
    path.with_name(path.name + ".expected.json").write_text(json.dumps(data, separators=(",", ":")) + "\n")


def base_table(n: int):
    """A table with field ids covering primitives, nesting and nulls."""
    nested = pa.struct([fid("a", pa.int32(), 7), fid("b", pa.string(), 8)])
    schema = pa.schema([
        fid("id", pa.int64(), 1, False),
        fid("name", pa.string(), 2),
        fid("score", pa.float64(), 3),
        fid("tags", pa.list_(fid("element", pa.string(), 5)), 4),
        fid("nested", nested, 6),
        fid("code", pa.binary(4), 9),
        fid("day", pa.date32(), 10),
    ])
    rows = []
    for i in range(n):
        rows.append({
            "id": i,
            "name": None if i % 11 == 3 else f"name-{i:05d}",
            "score": None if i % 13 == 5 else i * 0.5,
            "tags": None if i % 7 == 2 else [f"t{i % 5}", f"u{i % 3}"][: i % 3],
            "nested": None if i % 9 == 4 else {"a": i % 1000, "b": None if i % 2 else f"b{i}"},
            "code": i.to_bytes(4, "big"),
            "day": None if i % 17 == 1 else i // 10,
        })
    iceberg = {"type": "struct", "schema-id": 0, "fields": [
        ice(1, "id", "long", True),
        ice(2, "name", "string"),
        ice(3, "score", "double"),
        ice(4, "tags", {"type": "list", "element-id": 5, "element": "string", "element-required": False}),
        ice(6, "nested", {"type": "struct", "fields": [ice(7, "a", "int"), ice(8, "b", "string")]}),
        ice(9, "code", "fixed[4]"),
        ice(10, "day", "date"),
    ]}
    return pa.Table.from_pylist(rows, schema=schema), iceberg


class XorKms(pe.KmsClient):
    """A tiny in-memory KMS: wrapped = base64(key XOR master key)."""

    def __init__(self, config):
        pe.KmsClient.__init__(self)
        self.master = {k: v.encode() for k, v in config.custom_kms_conf.items()}

    def _xor(self, data: bytes, master_id: str) -> bytes:
        m = self.master[master_id]
        return bytes(b ^ m[i % len(m)] for i, b in enumerate(data))

    def wrap_key(self, key_bytes, master_key_identifier):
        return base64.b64encode(self._xor(bytes(key_bytes), master_key_identifier)).decode()

    def unwrap_key(self, wrapped_key, master_key_identifier):
        return self._xor(base64.b64decode(wrapped_key), master_key_identifier)


def kms():
    config = pe.KmsConnectionConfig(custom_kms_conf=MASTER_KEYS)
    return pe.CryptoFactory(lambda c: XorKms(c)), config


def main(src: Path, fixtures: Path) -> None:
    out = fixtures / "features"
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)

    # Page index: sorted id, small pages, several row groups.
    table, iceberg = base_table(5000)
    pq.write_table(table, out / "page_index.parquet", write_page_index=True, max_rows_per_page=100,
                   row_group_size=2000, compression="snappy")
    write_expected(out / "page_index.parquet", table, iceberg)

    # Bloom filters (long strings exercise xxHash64's 32-byte stripes).
    long_text = pa.table({"long_text": pa.array([("abcdefghij" * (3 + i % 20)) + str(i) for i in range(3000)])})
    long_text = long_text.cast(pa.schema([fid("long_text", pa.string(), 1)]))
    pq.write_table(long_text, out / "bloom_long_strings.parquet", bloom_filter_options={"long_text": {"ndv": 3000, "fpp": 0.01}})
    write_expected(out / "bloom_long_strings.parquet", long_text, {"type": "struct", "schema-id": 0, "fields": [ice(1, "long_text", "string")]})

    # Bloom filters on several columns.
    bloom = {"id": {"ndv": 5000, "fpp": 0.01}, "name": {"ndv": 5000, "fpp": 0.05}, "score": {"ndv": 5000, "fpp": 0.01},
             "code": {"ndv": 5000, "fpp": 0.01}, "nested.a": {"ndv": 1000, "fpp": 0.01}}
    pq.write_table(table, out / "bloom.parquet", bloom_filter_options=bloom, row_group_size=2500, compression="zstd")
    write_expected(out / "bloom.parquet", table, iceberg, bloom=bloom)

    # External column chunks: a _metadata file whose chunks live in part files.
    ext = out / "external"
    ext.mkdir()
    collector = []
    parts = [table.slice(0, 1200), table.slice(1200, 800)]
    for i, part in enumerate(parts):
        pq.write_table(part, ext / f"part-{i}.parquet", metadata_collector=collector, row_group_size=500)
        collector[-1].set_file_path(f"part-{i}.parquet")
    pq.write_metadata(table.schema, ext / "_metadata", metadata_collector=collector)
    write_expected(ext / "_metadata", pa.concat_tables(parts), iceberg)

    # The > 2 GiB (uncompressed) corpus file: two map keys of exactly 2^30 bytes each.
    shutil.copyfile(src / "data" / "large_string_map.brotli.parquet", out / "large_string_map.brotli.parquet")

    # Bloom filter test vectors (header + bitset; "hello", "parquet", "bloom", "filter" inserted).
    for name in ("bloom_filter.bin", "bloom_filter.xxhash.bin"):
        shutil.copyfile(src / "data" / name, out / name)

    # Encryption: parquet-testing files.
    enc = out / "encryption"
    enc.mkdir()
    for f in sorted((src / "data").glob("*.parquet.encrypted")):
        shutil.copyfile(f, enc / f.name)
    shutil.copyfile(src / "data" / "_KEY_MATERIAL_FOR_external_key_material_java.parquet.encrypted.json",
                    enc / "_KEY_MATERIAL_FOR_external_key_material_java.parquet.encrypted.json")
    shutil.copytree(src / "data" / "aes256", enc / "aes256")

    # pyarrow, explicit keys (uniform encryption, as Iceberg does).
    small, small_schema = base_table(300)
    key = MASTER_KEYS["footer_key"].encode()
    explicit = {
        "pa_uniform_gcm": dict(aad_prefix=b"pa-prefix", store_aad_prefix=True),
        "pa_uniform_supplied_aad": dict(aad_prefix=b"iceberg-aad", store_aad_prefix=False),
        "pa_uniform_ctr_plaintext_footer": dict(encryption_algorithm="AES_GCM_CTR_V1", plaintext_footer=True),
    }
    for name, options in explicit.items():
        props = pe.create_encryption_properties(key, **options)
        path = enc / f"{name}.parquet.encrypted"
        # (pyarrow cannot write bloom filters into encrypted files; parquet-testing has such a file.)
        pq.write_table(small, path, encryption_properties=props, write_page_index=True, max_rows_per_page=50,
                       row_group_size=200)
        aad = options.get("aad_prefix")
        write_expected(path, small, small_schema, footer_key=key.decode(),
                       aad_prefix=aad.decode() if aad and not options.get("store_aad_prefix", True) else None)

    # pyarrow, in-memory KMS with column keys (key metadata is PKMT1 key material).
    factory, config = kms()
    kms_files = {
        "pa_kms_columns": pe.EncryptionConfiguration(footer_key="footer_key", column_keys={
            "col_key_1": ["score", "nested.a"], "col_key_2": ["name"]}, double_wrapping=True),
        "pa_kms_columns_ctr_plaintext": pe.EncryptionConfiguration(footer_key="footer_key", column_keys={
            "col_key_1": ["score"]}, encryption_algorithm="AES_GCM_CTR_V1", plaintext_footer=True, double_wrapping=False),
        "pa_kms_uniform": pe.EncryptionConfiguration(footer_key="footer_key", uniform_encryption=True, double_wrapping=True),
    }
    for name, encryption_config in kms_files.items():
        props = factory.file_encryption_properties(config, encryption_config)
        path = enc / f"{name}.parquet.encrypted"
        pq.write_table(small, path, encryption_properties=props, write_page_index=True, row_group_size=150)
        write_expected(path, small, small_schema)
    (enc / "kms.json").write_text(json.dumps({"master_keys": MASTER_KEYS, "wrap": "base64(key XOR master)"}, indent=1) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
