#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_root"

verify_script="$repo_root/.github/scripts/verify-release-archives.sh"
gradlew_cmd="${GRADLEW_CMD:-./gradlew}"

connector_version="$(sed -n 's/^val connectorVersion = "\([^"]*\)"$/\1/p' build.gradle.kts)"
if [[ -z "$connector_version" ]]; then
  echo "ERROR: could not read connectorVersion from build.gradle.kts" >&2
  exit 1
fi

echo "==> Checking workflow YAML structure and intentional JDK matrix"
python3 - "$repo_root" <<'PY'
import pathlib, sys, yaml

root = pathlib.Path(sys.argv[1])
workflows = {}
for name in ("release.yml", "ci.yml", "corpus-nightly.yml"):
    data = yaml.safe_load((root / ".github/workflows" / name).read_text())
    assert isinstance(data, dict), f"{name} did not parse to mapping"
    workflows[name] = data

release = workflows["release.yml"]
on_cfg = release.get("on", release.get(True))
assert on_cfg["push"]["tags"] == ["v*"], f"unexpected release push tags: {on_cfg}"
assert "workflow_dispatch" in on_cfg
assert release["permissions"] == {"contents": "read"}

verify = release["jobs"]["verify"]
assert verify["strategy"]["matrix"]["trino"] == ["483", "484"]
verify_steps = verify["steps"]
assert any(
    s.get("uses", "").startswith("actions/checkout@")
    and s.get("with", {}).get("submodules") == "recursive"
    for s in verify_steps
), "release verify job must check out submodules"
assert any(
    s.get("uses", "").startswith("actions/setup-java@")
    and s.get("with", {}).get("java-version") == "25"
    for s in verify_steps
), "release verify job must keep JDK 25"
run_cmds = [s.get("run", "") for s in verify_steps]
assert any("verifyReleaseTag" in c for c in run_cmds)
assert any("./gradlew detekt" in c for c in run_cmds)
assert any("./gradlew test" in c for c in run_cmds)
assert any("./gradlew pluginDist" in c for c in run_cmds)
assert not any("./gradlew verifyCatalogRelease" in c for c in run_cmds), (
    "verifyCatalogRelease should run via tasks.test dependency, not as a duplicate step"
)
verify_tag_steps = [s for s in verify_steps if "verifyReleaseTag" in s.get("run", "")]
assert len(verify_tag_steps) == 1
assert verify_tag_steps[0].get("env", {}).get("RELEASE_TAG") == "${{ github.ref_name }}", (
    "verifyReleaseTag must pass github.ref_name via step-level env RELEASE_TAG"
)
assert '-PreleaseTag="$RELEASE_TAG"' in verify_tag_steps[0]["run"]

publish = release["jobs"]["publish"]
assert publish["needs"] == "verify" or publish["needs"] == ["verify"]
assert "github.ref_type == 'tag'" in publish["if"]
assert "refs/tags/v" in publish["if"]
assert publish["permissions"] == {"contents": "write"}
assert any(
    s.get("uses", "").startswith("softprops/action-gh-release@")
    for s in publish["steps"]
)
verify_archive_steps = [
    s for s in publish["steps"]
    if ".github/scripts/verify-release-archives.sh" in s.get("run", "")
]
assert len(verify_archive_steps) == 1
assert verify_archive_steps[0].get("env", {}).get("RELEASE_TAG") == "${{ github.ref_name }}", (
    "verify-release-archives.sh must pass github.ref_name via step-level env RELEASE_TAG"
)
assert '"$RELEASE_TAG"' in verify_archive_steps[0]["run"]
assert not any("./gradlew pluginDist" in s.get("run", "") for s in publish["steps"])

for job_name, job in release["jobs"].items():
    for step in job.get("steps", []):
        run_block = step.get("run", "")
        assert "${{ github." not in run_block, (
            f"unsafe direct github.* shell interpolation in {job_name} step {step.get('name')!r}"
        )

ci = workflows["ci.yml"]
ci_steps = ci["jobs"]["build-and-test"]["steps"]
assert any(
    s.get("uses", "").startswith("actions/setup-java@")
    and s.get("with", {}).get("java-version") == "26"
    for s in ci_steps
), "ci.yml must preserve intentional JDK 26"
assert any("-PtestJavaVersion=26" in s.get("run", "") for s in ci_steps)

nightly = workflows["corpus-nightly.yml"]
nightly_steps = nightly["jobs"]["full-corpus-replay"]["steps"]
assert any(
    s.get("uses", "").startswith("actions/setup-java@")
    and s.get("with", {}).get("java-version") == "25"
    for s in nightly_steps
), "corpus-nightly.yml must preserve intentional JDK 25"

print("YAML CONTRACT OK")
PY

echo "==> Testing verify-release-archives.sh with synthetic fixtures"
tmp_root="$(mktemp -d "${TMPDIR:-/tmp}/release-workflow-test.XXXXXX")"
trap 'rm -rf "$tmp_root"' EXIT

build_fixture() {
  local out_dir="$1"
  local ver="$2"
  local extra_483_jar="${3:-}"
  local extra_484_jar="${4:-}"
  local custom_root_483="${5:-}"
  local omit_main_483="${6:-0}"
  local omit_catalog_483="${7:-0}"

  mkdir -p "$out_dir"
  local stage="$tmp_root/stage-$(basename "$out_dir")"
  rm -rf "$stage"

  for trino in 483 484; do
    local root_name="trino-ducklake-${trino}-${ver}"
    if [[ "$trino" == "483" && -n "$custom_root_483" ]]; then
      root_name="$custom_root_483"
    fi
    local dir="$stage/$trino/$root_name"
    mkdir -p "$dir"
    if [[ "$trino" != "483" || "$omit_main_483" -ne 1 ]]; then
      printf 'main-jar' > "$dir/trino-ducklake-${trino}-${ver}.jar"
    fi
    if [[ "$trino" != "483" || "$omit_catalog_483" -ne 1 ]]; then
      printf 'catalog-jar' > "$dir/ducklake-catalog-0.20.0.jar"
    fi
    if [[ "$trino" == "483" && -n "$extra_483_jar" ]]; then
      printf 'bad-jar' > "$dir/$extra_483_jar"
    fi
    if [[ "$trino" == "484" && -n "$extra_484_jar" ]]; then
      printf 'bad-jar' > "$dir/$extra_484_jar"
    fi

    local zip_name="trino-ducklake-${trino}-${ver}.zip"
    local tar_name="trino-ducklake-${trino}-${ver}.tar.gz"
    (cd "$stage/$trino" && zip -q -r "$out_dir/$zip_name" "$root_name")
    (cd "$stage/$trino" && tar -czf "$out_dir/$tar_name" "$root_name")
    (cd "$out_dir" && sha256sum "$zip_name" > "${zip_name}.sha256")
    (cd "$out_dir" && sha256sum "$tar_name" > "${tar_name}.sha256")
  done
}

expect_fail() {
  local label="$1"
  shift
  if "$@" >/dev/null 2>&1; then
    echo "ERROR: expected failure but succeeded: $label" >&2
    exit 1
  fi
  echo "  PASS (rejected as expected): $label"
}

good_dir="$tmp_root/good"
build_fixture "$good_dir" "$connector_version"
"$verify_script" "v${connector_version}" "$good_dir" >/dev/null
echo "  PASS: valid 483 + 484 archives and checksums"

expect_fail "wrong tag version" "$verify_script" "v9.9.9" "$good_dir"
expect_fail "legacy target-prefixed tag" "$verify_script" "v483-${connector_version}" "$good_dir"
expect_fail "missing v prefix" "$verify_script" "${connector_version}" "$good_dir"
expect_fail "full ref path instead of bare tag" "$verify_script" "refs/tags/v${connector_version}" "$good_dir"

injection_marker="$tmp_root/pwned"
metachar_tag="v${connector_version}\$(touch ${injection_marker})"
expect_fail "shell metacharacter tag via RELEASE_TAG" \
  env RELEASE_TAG="$metachar_tag" bash -c '"$1" "$RELEASE_TAG" "$2"' _ "$verify_script" "$good_dir"
if [[ -e "$injection_marker" ]]; then
  echo "ERROR: shell metacharacters in RELEASE_TAG executed unexpectedly" >&2
  exit 1
fi

missing_dir="$tmp_root/missing-484"
cp -r "$good_dir" "$missing_dir"
rm -f "$missing_dir/trino-ducklake-484-${connector_version}.tar.gz"
expect_fail "missing 484 tar.gz" "$verify_script" "v${connector_version}" "$missing_dir"

bad_sha_dir="$tmp_root/bad-sha"
cp -r "$good_dir" "$bad_sha_dir"
printf '%s  trino-ducklake-483-%s.zip\n' "0000000000000000000000000000000000000000000000000000000000000000" "$connector_version" \
  > "$bad_sha_dir/trino-ducklake-483-${connector_version}.zip.sha256"
expect_fail "corrupted sha256 sidecar" "$verify_script" "v${connector_version}" "$bad_sha_dir"

extra_file_dir="$tmp_root/extra-file"
cp -r "$good_dir" "$extra_file_dir"
printf 'stray' > "$extra_file_dir/trino-ducklake-483-0.5.3.zip"
expect_fail "stray extra archive in distributions dir" "$verify_script" "v${connector_version}" "$extra_file_dir"

spi_dir="$tmp_root/with-spi"
build_fixture "$spi_dir" "$connector_version" "trino-spi-483.jar"
expect_fail "forbidden trino-spi jar in archive" "$verify_script" "v${connector_version}" "$spi_dir"

test_jar_dir="$tmp_root/with-test-jar"
build_fixture "$test_jar_dir" "$connector_version" "" "duckdb_jdbc-2.0.1.0.jar"
expect_fail "forbidden test-only duckdb_jdbc jar in archive" "$verify_script" "v${connector_version}" "$test_jar_dir"

wrong_root_dir="$tmp_root/wrong-root"
build_fixture "$wrong_root_dir" "$connector_version" "" "" "trino-ducklake-483-0.0.0"
expect_fail "mismatched archive top-level directory" "$verify_script" "v${connector_version}" "$wrong_root_dir"

no_main_dir="$tmp_root/no-main-jar"
build_fixture "$no_main_dir" "$connector_version" "" "" "" 1 0
expect_fail "missing main connector jar" "$verify_script" "v${connector_version}" "$no_main_dir"

no_catalog_dir="$tmp_root/no-catalog-jar"
build_fixture "$no_catalog_dir" "$connector_version" "" "" "" 0 1
expect_fail "missing ducklake-catalog jar" "$verify_script" "v${connector_version}" "$no_catalog_dir"

echo "==> Testing Gradle task graphs (--dry-run) and verifyReleaseTag"
for trino in 483 484; do
  plugin_graph="$($gradlew_cmd pluginDist -PtrinoVersion="$trino" --dry-run --no-daemon)"
  grep -qx ":pluginAssemble SKIPPED" <<< "$plugin_graph"
  grep -qx ":pluginDistZip SKIPPED" <<< "$plugin_graph"
  grep -qx ":pluginDistTar SKIPPED" <<< "$plugin_graph"
  grep -qx ":pluginDist SKIPPED" <<< "$plugin_graph"
  if grep -Eq "^:(verifyCatalogRelease|test|detekt) SKIPPED$" <<< "$plugin_graph"; then
    echo "ERROR: pluginDist task graph unexpectedly includes duplicate verification tasks for Trino $trino" >&2
    exit 1
  fi

  test_graph="$($gradlew_cmd test -PtrinoVersion="$trino" --dry-run --no-daemon)"
  verify_line="$(grep -nx ":verifyCatalogRelease SKIPPED" <<< "$test_graph" | cut -d: -f1)"
  test_line="$(grep -nx ":test SKIPPED" <<< "$test_graph" | cut -d: -f1)"
  if [[ -z "$verify_line" || -z "$test_line" || "$verify_line" -ge "$test_line" ]]; then
    echo "ERROR: :verifyCatalogRelease must run before :test for Trino $trino" >&2
    exit 1
  fi

  tag_out="$($gradlew_cmd verifyReleaseTag -PtrinoVersion="$trino" -PreleaseTag="v${connector_version}" --no-daemon)"
  grep -q "RELEASE TAG OK v${connector_version} -> ${trino}-${connector_version}" <<< "$tag_out"
  echo "  PASS: Trino ${trino} task graph + verifyReleaseTag (v${connector_version})"
done

expect_fail "verifyReleaseTag without -PreleaseTag" \
  "$gradlew_cmd" verifyReleaseTag --no-daemon
expect_fail "verifyReleaseTag with mismatched version" \
  "$gradlew_cmd" verifyReleaseTag -PreleaseTag=v0.0.0 --no-daemon
expect_fail "verifyReleaseTag with legacy target-prefixed tag" \
  "$gradlew_cmd" verifyReleaseTag -PreleaseTag="v483-${connector_version}" --no-daemon
expect_fail "verifyReleaseTag without v prefix" \
  "$gradlew_cmd" verifyReleaseTag -PreleaseTag="${connector_version}" --no-daemon
expect_fail "verifyReleaseTag with full refs/tags path" \
  "$gradlew_cmd" verifyReleaseTag -PreleaseTag="refs/tags/v${connector_version}" --no-daemon
expect_fail "verifyReleaseTag with -Pr07CatalogCandidate enabled" \
  "$gradlew_cmd" verifyReleaseTag -Pr07CatalogCandidate -PreleaseTag="v${connector_version}" --no-daemon
expect_fail "verifyReleaseTag with shell metacharacters via RELEASE_TAG" \
  env RELEASE_TAG="$metachar_tag" bash -c '"$1" verifyReleaseTag -PreleaseTag="$RELEASE_TAG" --no-daemon' _ "$gradlew_cmd"
if [[ -e "$injection_marker" ]]; then
  echo "ERROR: shell metacharacters in RELEASE_TAG executed during verifyReleaseTag" >&2
  exit 1
fi

echo "ALL RELEASE WORKFLOW TESTS PASSED"
