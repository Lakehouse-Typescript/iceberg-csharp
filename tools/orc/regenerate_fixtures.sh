#!/usr/bin/env bash
# Regenerates the ORC test fixtures in tests/Iceberg.Orc.Tests/Fixtures.
#
#   [ORC_TOOLS_JAR=orc-tools.jar] tools/orc/regenerate_fixtures.sh <python-with-pyarrow> [<corpus-root>] [<orc-rust-testdata>] [<orc-go-testdata>]
#
# 1. Copies a reference corpus of ORC files (Java, C++, Go writers; all codecs; nested types,
#    decimals, timestamps, dictionaries, RLE v2 patched base, ...) into Fixtures/corpus.
# 2. Writes pyarrow's canonical reading of each corpus file as <name>.expected.
# 3. Has the C# writer produce Fixtures/csharp-written/*.orc (the WriteInteropFixtures test, enabled
#    by ORC_WRITE_FIXTURES) and records pyarrow's reading of them as <name>.pyarrow.expected.
# 4. With ORC_TOOLS_JAR (Apache ORC Java tools uber jar): compares ORC Java's reading of those files with
#    pyarrow's, records ORC Java's decryption of encrypted.orc, its search-argument results over our row
#    indexes and bloom filters, its redaction of the same data as our redact masks, and its own behaviour for
#    the (-1 s, 0) timestamp quirk.
set -euo pipefail

PY=${1:?python interpreter with pyarrow}
CORPUS=${2:-$HOME/Documents/Codex/2026-11-21/wha/work}
RUST=${3:-$HOME/Documents/Codex/2026-11-23/i-x20/outputs/projects/orc-rust/testdata}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
FIX="$ROOT/tests/Iceberg.Orc.Tests/Fixtures"
mkdir -p "$FIX/corpus" "$FIX/csharp-written"

GO_AND_CURRENT=(
  cpp-columns cpp-patched cpp-zlib cpp current-apache-indexed-bloom current-apache-indexed-stripes
  current-apache-java-zlib current-empty-struct current-indexed-multistripe current-indexed-nested
  current-indexed-wide-decimal current-int-bloom current-lz4 current-lzo current-snappy current-zlib current-zstd
  current-spatial-collection current-spatial-shapes current-spatial current-string-bloom
  current-timestamp-boundary current-wall-clock current-wide-decimal dictionary direct
  encrypted-sample1 encrypted-sample2 go-lzo go-binary-date go-bloom go-boolean go-bounded-string go-collections go-columns
  go-date-statistics go-decimal-stats go-decimal go-dictionary go-float-stats go-floats
  go-indexed-dictionary go-indexed-nested go-indexed-scalars go-indexed-variable go-integers go-metadata
  go-mixed go-patched go-rlev2 go-root go-streaming go-string-bloom go-stripes go-struct
  go-timestamp go-union go-variable-delta go-wall-clock go reference-indexed-text
)
for f in "${GO_AND_CURRENT[@]}"; do cp "$CORPUS/$f.orc" "$FIX/corpus/"; done

APACHE=(
  TestOrcFile.test1 TestOrcFile.testDate1900 TestOrcFile.testDate2038 TestOrcFile.emptyFile
  TestOrcFile.metaData TestOrcFile.testMemoryManagementV11 TestOrcFile.testPredicatePushdown
  TestOrcFile.testSnappy TestOrcFile.testStringAndBinaryStatistics TestOrcFile.testStripeLevelStats
  TestOrcFile.testTimestamp TestOrcFile.testUnionAndTimestamp TestOrcFile.testWithoutCompressionBlockSize
  TestOrcFile.testSargSkipPickupGroupWithoutIndexCPlusPlus TestStringDictionary.testRowIndex
  TestVectorOrcFile.testLz4 TestVectorOrcFile.testLzo TestVectorOrcFile.testZstd.0.12
  bad_bloom_filter_1.6.0 complextypes_iceberg decimal decimal64_v2 decimal64_v2_cplusplus demo-12-zlib
  nulls-at-end-snappy orc-file-11-format orc_index_int_string orc_no_format orc_split_elim_cpp
  orc_split_elim_new over1k_bloom version1999
)
for f in "${APACHE[@]}"; do cp "$CORPUS/apache-orc-fixtures/$f.orc" "$FIX/corpus/apache-$f.orc"; done
cp "$RUST/apache-orc-brotli.orc" "$FIX/corpus/"
# ORC Java 2.3.1 files from orc-go's test data: column encryption (master key 0x31 x 16) and bloom filters.
GO_TESTDATA=${4:-$HOME/Documents/Codex/2026-11-23/i-x20/outputs/projects/orc-go/testdata}
cp "$GO_TESTDATA/apache-encrypted.orc" "$FIX/corpus/java-encrypted.orc"
cp "$GO_TESTDATA/apache-bloom-filters.orc" "$FIX/corpus/java-bloom-filters.orc"

TZ=UTC "$PY" -I "$ROOT/tools/orc/generate_expected.py" "$FIX/corpus"

export PATH="$HOME/.dotnet:$PATH" DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1
ORC_WRITE_FIXTURES="$FIX/csharp-written" dotnet test "$ROOT/tests/Iceberg.Orc.Tests" \
  --artifacts-path "${ORC_ARTIFACTS:-/tmp/orc-fixture-artifacts}" --filter "FullyQualifiedName~WriteInteropFixtures"
TZ=UTC "$PY" -I "$ROOT/tools/orc/generate_expected.py" "$FIX/csharp-written" .pyarrow.expected 0
rm -f "$FIX/csharp-written/pyarrow-errors.txt"

# Optional: ORC Java 2.3.1 cross-checks (needs java + orc-tools.jar). snappy-java may pick a musl build of its
# native library; ORC_SNAPPY_LIB can point at a directory holding the glibc libsnappyjava.so from the jar.
if [[ -n "${ORC_TOOLS_JAR:-}" ]]; then
  CW="$FIX/csharp-written"
  OUT=$(mktemp -d)
  javac -cp "$ORC_TOOLS_JAR" -d "$OUT" "$ROOT/tools/orc/OrcJavaCheck.java"
  JOPTS=(-Duser.timezone=UTC)
  if [[ -n "${ORC_SNAPPY_LIB:-}" ]]; then
    JOPTS+=(-Dorg.xerial.snappy.lib.path="$ORC_SNAPPY_LIB" -Dorg.xerial.snappy.lib.name=libsnappyjava.so)
  fi
  check() { java "${JOPTS[@]}" -cp "$OUT:$ORC_TOOLS_JAR" org.apache.orc.tools.OrcJavaCheck "$@" 2>/dev/null; }

  # 1. ORC Java decodes the same values as pyarrow (not the encrypted file: pyarrow only sees its masks).
  ORC_JAVA_OPTS="${JOPTS[*]:1}" TZ=UTC "$PY" -I "$ROOT/tools/orc/verify_with_orc_java.py" "$ORC_TOOLS_JAR" \
    $(ls "$CW"/*.orc | grep -v -e encrypted -e timestamp-quirk -e redact)

  # 2. Column encryption: with an InMemoryKeystore holding the file key, and without keys (masks).
  check data "$CW/encrypted.orc" iceberg-file-key 0 404142434445464748494a4b4c4d4e4f > "$CW/encrypted.java-with-key.jsonl"
  check data "$CW/encrypted.orc" > "$CW/encrypted.java-without-key.jsonl"

  # 3. Search arguments evaluated by ORC Java against our row indexes and bloom filters.
  {
    for args in "id long 1234" "id long 77" "name string name-1046" "name string name-absent" \
                "amount decimal 287.49" "ts timestamp-micros 1600002598000000"; do
      set -- $args
      echo "$args $(check sarg "$CW/indexed-bloom.orc" "$1" "$2" "$3")"
    done
  } > "$CW/indexed-bloom.java-sarg.txt"

  # 4. Redact masks: ORC Java's RedactMaskFactory applied to redact-source.orc (java-redact-K.*) and ORC Java's
  #    keyless reading of our redact-K.orc (redact-K.java.jsonl) must agree. The masks are InteropTests.RedactMasks.
  MASKS=("redact" 'redact,`Zz7#!-Ωm5?`' 'redact,`Xx9`,`2000 6 15 12 30 45`' 'redact,`Xx3`,`_ 3 _ 5 _ _`,`0:1,-2:-1`' \
         'redact,`Xx_`' 'redact,`Xx0`,`_ _ _ _ _ _`')
  for k in "${!MASKS[@]}"; do
    check applymask "$CW/redact-source.orc" "$CW/java-redact-$k.orc" "${MASKS[$k]}" > "$CW/java-redact-$k.jsonl"
    rm -f "$CW/java-redact-$k.orc" "$CW/.java-redact-$k.orc.crc"
    check data "$CW/redact-$k.orc" > "$CW/redact-$k.java.jsonl"
  done

  # 5. The (-1 s, 0) timestamp quirk in ORC Java itself, and ORC Java reading our file.
  {
    echo "# ORC Java wrote and read"
    check timestamps "$OUT/java-ts.orc" -500000 -1 -999999 -1000500 -1500000 0 1 1700000000123456
    echo "# ORC Java read timestamp-quirk.orc"
    check readts "$CW/timestamp-quirk.orc" 0
  } > "$CW/timestamp-quirk.java.txt"
fi
