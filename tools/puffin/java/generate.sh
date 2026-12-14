#!/usr/bin/env bash
# Generates the Java-written fixtures (theta sketches from datasketches-java 6.2.0, deletion vectors and Roaring
# bitmaps from iceberg-core 1.12.0) into tests/Iceberg.Puffin.Tests/Fixtures/java. Uses jars already present in the
# local Maven repository; nothing is downloaded.
#
#   tools/puffin/java/generate.sh [fixtures-dir] [build-dir]
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
fixtures="${1:-$here/../../../tests/Iceberg.Puffin.Tests/Fixtures}"
build="${2:-$(mktemp -d)}"
m2="${M2_REPO:-$HOME/.m2/repository}"

cp="$m2/org/apache/datasketches/datasketches-java/6.2.0/datasketches-java-6.2.0.jar"
cp="$cp:$m2/org/apache/datasketches/datasketches-memory/3.0.2/datasketches-memory-3.0.2.jar"
cp="$cp:$m2/org/apache/iceberg/iceberg-core/1.12.0/iceberg-core-1.12.0.jar"
cp="$cp:$m2/org/apache/iceberg/iceberg-api/1.12.0/iceberg-api-1.12.0.jar"
cp="$cp:$m2/org/apache/iceberg/iceberg-bundled-guava/1.12.0/iceberg-bundled-guava-1.12.0.jar"
cp="$cp:$m2/org/roaringbitmap/RoaringBitmap/1.6.23/RoaringBitmap-1.6.23.jar"
cp="$cp:$m2/org/apache/iceberg/iceberg-common/1.12.0/iceberg-common-1.12.0.jar"
cp="$cp:$m2/io/airlift/aircompressor/2.0.3/aircompressor-2.0.3.jar"
cp="$cp:$m2/org/apache/avro/avro/1.12.2/avro-1.12.2.jar"
cp="$cp:$m2/com/github/ben-manes/caffeine/caffeine/3.2.4/caffeine-3.2.4.jar"
cp="$cp:$m2/org/slf4j/slf4j-api/2.0.18/slf4j-api-2.0.18.jar"
cp="$cp:$m2/com/fasterxml/jackson/core/jackson-core/2.22.2/jackson-core-2.22.2.jar"
cp="$cp:$m2/com/fasterxml/jackson/core/jackson-databind/2.22.2/jackson-databind-2.22.2.jar"
cp="$cp:$m2/com/fasterxml/jackson/core/jackson-annotations/2.22/jackson-annotations-2.22.jar"

# datasketches-memory 3.0.2 only runs on JDK 8, 11, 17 or 21.
if [[ -z "${JAVA_HOME:-}" ]]; then
  for candidate in /usr/lib/jvm/java-21-openjdk-amd64 /usr/lib/jvm/java-17-openjdk-amd64; do
    [[ -x "$candidate/bin/java" ]] && JAVA_HOME="$candidate" && break
  done
fi
javac="${JAVA_HOME:+$JAVA_HOME/bin/}javac"
java="${JAVA_HOME:+$JAVA_HOME/bin/}java"

mkdir -p "$build/classes"
"$javac" -nowarn -d "$build/classes" -cp "$cp" \
  "$here/puffin/ThetaFixtures.java" "$here/puffin/PuffinFixtures.java" "$here/org/apache/iceberg/deletes/RoaringFixtures.java"
"$java" -cp "$build/classes:$cp" puffin.ThetaFixtures "$fixtures/java/theta"
"$java" -cp "$build/classes:$cp" org.apache.iceberg.deletes.RoaringFixtures "$fixtures/java/roaring"
"$java" -cp "$build/classes:$cp" puffin.PuffinFixtures "$fixtures/java/puffin"
