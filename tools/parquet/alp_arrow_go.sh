#!/usr/bin/env bash
# Cross-checks ALP with arrow-go (offline, against a local arrow-go checkout that has ALP support).
#
#   tools/parquet/alp_arrow_go.sh <arrow-go checkout> tests/Iceberg.Parquet.Tests/Fixtures/alp
#
# 1. Reads every csharp_alp_*.parquet (written by AlpTests, ICEBERG_PARQUET_REGENERATE=1) with arrow-go and writes
#    <file>.arrow-go.json with the bits arrow-go decoded; AlpTests compares them with the values written.
# 2. Writes arrow_go_alp_*.parquet with arrow-go's ALP writer plus <file>.expected.json; AlpTests reads them.
set -euo pipefail
shopt -s nullglob
arrow_go=$(cd "$1" && pwd)
fixtures=$(cd "$2" && pwd)
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

cp "$here/alp_arrow_go/main.go" "$work/"
cp "$arrow_go/go.sum" "$work/go.sum"
go_version=$(sed -n 's/^go \([0-9.]*\)$/\1/p' "$arrow_go/go.mod")
cat > "$work/go.mod" <<MOD
module alpcheck

go $go_version

require github.com/apache/arrow-go/v18 v18.0.0

replace github.com/apache/arrow-go/v18 => $arrow_go
MOD

(cd "$work" && GOFLAGS=-mod=mod GOPROXY=off GOTOOLCHAIN=local go build -o alpcheck .)

for f in "$fixtures"/csharp_alp_*.parquet; do
  "$work/alpcheck" read "$f" "$f.arrow-go.json"
  echo "arrow-go read $(basename "$f")"
done
"$work/alpcheck" write "$fixtures"
echo "arrow-go wrote $(cd "$fixtures" && ls arrow_go_alp_*.parquet | tr '\n' ' ')"
