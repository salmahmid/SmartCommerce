#!/usr/bin/env bash
# Download the official UCI Online Retail II archive and check both checksums.
# The workbook stays in data/raw and is ignored by Git.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEST_DIR="$ROOT/data/raw"
DEST="$DEST_DIR/online_retail_II.xlsx"
URL="https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"
EXPECTED_ZIP_SHA256="572e36277c2390fbfde10664750731e0a86f55e33470d91919085f0408e67bfb"
EXPECTED_XLSX_SHA256="bcbe73b35f5b7babf197fb0cb983a11f5d9ff929078d4aa53d171b1f2df2e980"

sha256_file() {
  shasum -a 256 "$1" | awk '{print $1}'
}

if [[ -f "$DEST" ]]; then
  actual="$(sha256_file "$DEST")"
  if [[ "$actual" == "$EXPECTED_XLSX_SHA256" ]]; then
    echo "Workbook already present and checksum matches: $DEST"
    exit 0
  fi
  echo "Existing workbook checksum does not match the audited file: $DEST" >&2
  exit 1
fi

workdir="$(mktemp -d)"
trap 'rm -rf "$workdir"' EXIT

curl -fL --retry 3 -A "SmartCommerce-academic" \
  -o "$workdir/online_retail_ii.zip" \
  "$URL"

actual_zip="$(sha256_file "$workdir/online_retail_ii.zip")"
if [[ "$actual_zip" != "$EXPECTED_ZIP_SHA256" ]]; then
  echo "Zip checksum mismatch." >&2
  echo "Expected: $EXPECTED_ZIP_SHA256" >&2
  echo "Actual:   $actual_zip" >&2
  exit 1
fi

unzip -q "$workdir/online_retail_ii.zip" -d "$workdir/extract"
xlsx="$workdir/extract/online_retail_II.xlsx"
if [[ ! -f "$xlsx" ]]; then
  echo "online_retail_II.xlsx was not found in the archive." >&2
  exit 1
fi

actual_xlsx="$(sha256_file "$xlsx")"
if [[ "$actual_xlsx" != "$EXPECTED_XLSX_SHA256" ]]; then
  echo "Workbook checksum mismatch." >&2
  echo "Expected: $EXPECTED_XLSX_SHA256" >&2
  echo "Actual:   $actual_xlsx" >&2
  exit 1
fi

mkdir -p "$DEST_DIR"
cp "$xlsx" "$DEST"
echo "Wrote $DEST"
echo "SHA-256 $actual_xlsx"
