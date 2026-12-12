#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Usage: $0 <release-tag> <distributions-dir>" >&2
  exit 1
fi

tag="$1"
dist_dir="$2"

if [[ ! "$tag" =~ ^v[^/[:space:]]+$ ]]; then
  echo "ERROR: release tag '$tag' must be a bare v<version> tag" >&2
  exit 1
fi

if [[ "$tag" =~ ^v(483|484)- ]]; then
  echo "ERROR: release tag '$tag' must use the shared connector version without a Trino target prefix" >&2
  exit 1
fi

if [[ ! -d "$dist_dir" ]]; then
  echo "ERROR: distributions directory not found: $dist_dir" >&2
  exit 1
fi

version="${tag#v}"
targets=(483 484)

expected_files="$(
  for trino in "${targets[@]}"; do
    printf '%s\n' \
      "trino-ducklake-${trino}-${version}.tar.gz" \
      "trino-ducklake-${trino}-${version}.tar.gz.sha256" \
      "trino-ducklake-${trino}-${version}.zip" \
      "trino-ducklake-${trino}-${version}.zip.sha256"
  done | LC_ALL=C sort
)"

actual_files="$(find "$dist_dir" -mindepth 1 -maxdepth 1 -printf '%f\n' | LC_ALL=C sort)"

if [[ "$actual_files" != "$expected_files" ]]; then
  echo "ERROR: staged release files in '$dist_dir' do not match tag '$tag'" >&2
  echo "Expected:" >&2
  printf '%s\n' "$expected_files" >&2
  echo "Actual:" >&2
  printf '%s\n' "$actual_files" >&2
  exit 1
fi

verify_archive_contents() {
  local trino="$1"
  local ext="$2"
  local archive_path="$3"
  local expected_root="trino-ducklake-${trino}-${version}"
  local expected_main_jar="${expected_root}/trino-ducklake-${trino}-${version}.jar"
  local entries
  if [[ "$ext" == "zip" ]]; then
    entries="$(unzip -Z1 "$archive_path")"
  else
    entries="$(tar -tzf "$archive_path")"
  fi

  local found_main_jar=0
  local found_catalog_jar=0
  local entry base
  while IFS= read -r entry; do
    [[ -z "$entry" ]] && continue
    if [[ "$entry" == /* || "$entry" == *..* ]]; then
      echo "ERROR: unsafe archive entry '$entry' in '$archive_path'" >&2
      exit 1
    fi
    if [[ "$entry" != "$expected_root" && "$entry" != "${expected_root}/" && "$entry" != "${expected_root}/"* ]]; then
      echo "ERROR: unexpected archive entry '$entry' in '$archive_path' (expected root '${expected_root}/')" >&2
      exit 1
    fi
    if [[ "$entry" == "$expected_main_jar" ]]; then
      found_main_jar=1
    fi
    base="${entry##*/}"
    case "$base" in
      trino-spi-*.jar|\
      duckdb_jdbc-*.jar|\
      quack-jdbc-*.jar|\
      ducklake-test-corpus-replay-*.jar|\
      slt-format-*.jar|\
      ducklake-catalog-*-test-fixtures.jar|\
      brikk-sql-*.jar)
        echo "ERROR: forbidden jar '$base' packaged in '$archive_path'" >&2
        exit 1
        ;;
      ducklake-catalog-*.jar)
        found_catalog_jar=1
        ;;
    esac
  done <<< "$entries"

  if [[ "$found_main_jar" -ne 1 ]]; then
    echo "ERROR: missing main connector jar '$expected_main_jar' in '$archive_path'" >&2
    exit 1
  fi
  if [[ "$found_catalog_jar" -ne 1 ]]; then
    echo "ERROR: missing ducklake-catalog jar in '$archive_path'" >&2
    exit 1
  fi
}

for trino in "${targets[@]}"; do
  for ext in zip tar.gz; do
    archive="trino-ducklake-${trino}-${version}.${ext}"
    sidecar="${archive}.sha256"
    archive_path="${dist_dir}/${archive}"
    sidecar_path="${dist_dir}/${sidecar}"

    if [[ ! -f "$archive_path" || ! -s "$archive_path" ]]; then
      echo "ERROR: archive is missing or empty: $archive_path" >&2
      exit 1
    fi
    if [[ ! -f "$sidecar_path" || ! -s "$sidecar_path" ]]; then
      echo "ERROR: checksum sidecar is missing or empty: $sidecar_path" >&2
      exit 1
    fi

    line_count="$(wc -l < "$sidecar_path")"
    sidecar_line="$(<"$sidecar_path")"
    expected_suffix="  ${archive}"
    sha_part="${sidecar_line%"$expected_suffix"}"
    if [[ "$line_count" -ne 1 || "$sidecar_line" != *"$expected_suffix" || ! "$sha_part" =~ ^[0-9a-f]{64}$ ]]; then
      echo "ERROR: malformed checksum sidecar '$sidecar_path': '$sidecar_line'" >&2
      exit 1
    fi

    (cd "$dist_dir" && sha256sum -c "$sidecar")
    verify_archive_contents "$trino" "$ext" "$archive_path"
  done
done

echo "RELEASE ARCHIVES OK $tag (Trino 483, 484)"
