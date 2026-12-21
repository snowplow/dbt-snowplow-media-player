#!/usr/bin/env bash
set -euo pipefail

# Verifies snowplow_media_player's snowplow_utils.check_dbt_v2_support() registration, hook ordering,
# grant hook wiring, runtime warehouse & Databricks catalog checks, model-level +database overrides,
# and zero dbt1506 warnings on dbt v2 (Fusion) without requiring warehouse credentials or touching
# caller's target/ directory.
DBT_BIN="${DBT_BIN:-dbt}"
SKIP_DEPS="${SKIP_DEPS:-false}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INTEGRATION_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$INTEGRATION_DIR"

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

cat <<'EOF' > "$TMP_DIR/profiles.yml"
integration_tests:
  target: snowflake_valid
  outputs:
    postgres_unsupported:
      type: postgres
      host: localhost
      user: dummy_user
      pass: dummy_pass
      port: 5432
      dbname: dummy_db
      schema: dummy_schema
      threads: 1

    redshift_valid:
      type: redshift
      host: localhost
      user: dummy_user
      pass: dummy_pass
      port: 5439
      dbname: dummy_db
      schema: dummy_schema
      threads: 1

    databricks_hive_default:
      type: databricks
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_hive_explicit:
      type: databricks
      catalog: hive_metastore
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_hive_mixed_case:
      type: databricks
      catalog: "  HIVE_METASTORE  "
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_spark_catalog:
      type: databricks
      catalog: spark_catalog
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_uc:
      type: databricks
      catalog: unity_dest_catalog
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    snowflake_valid:
      type: snowflake
      account: dummy_account
      user: dummy_user
      password: dummy_password
      role: dummy_role
      database: dummy_db
      warehouse: dummy_wh
      schema: dummy_schema
      threads: 1

    bigquery_valid:
      type: bigquery
      method: oauth
      project: dummy_project
      location: US
      schema: dummy_schema
      threads: 1
EOF

if [ "$SKIP_DEPS" != "true" ]; then
  "$DBT_BIN" deps --profiles-dir "$TMP_DIR"
fi

GUARD_HOOK_FILE="$TMP_DIR/guard_hook_raw_code.txt"

for parse_target in snowflake_valid bigquery_valid databricks_uc redshift_valid; do
  echo "=== Guard test: verify hook registration, ordering, and zero dbt1506 warnings ($parse_target) ==="
  PARSE_TARGET="$TMP_DIR/target_parse_$parse_target"
  set +e
  PARSE_OUT=$(DATABRICKS_TEST_CATALOG="unity_source_catalog" DBT_ALLOW_EXPERIMENTAL_ADAPTERS="false" "$DBT_BIN" parse --profiles-dir "$TMP_DIR" --target-path "$PARSE_TARGET" --target "$parse_target" 2>&1)
  PARSE_STATUS=$?
  set -e
  if [ "$PARSE_STATUS" -ne 0 ]; then
    echo "FAIL [dbt parse ($parse_target)]: exited $PARSE_STATUS"
    echo "$PARSE_OUT"
    exit 1
  fi
  if [[ "$PARSE_OUT" == *"dbt1506"* ]]; then
    echo "FAIL [dbt1506 warning check ($parse_target)]: found dbt1506 warning:"
    echo "$PARSE_OUT"
    exit 1
  fi
  python3 - "$PARSE_TARGET/manifest.json" "$parse_target" "$GUARD_HOOK_FILE" <<'PY'
import json, pathlib, sys

manifest = json.loads(pathlib.Path(sys.argv[1]).read_text())
target_name = sys.argv[2]
guard_hook_file = pathlib.Path(sys.argv[3])
nodes = manifest.get("nodes", {})

prefix = "operation.snowplow_media_player.snowplow_media_player-on-run-start-"
on_run_start_ops = sorted(
    (
        (int(key.removeprefix(prefix)), key, node)
        for key, node in nodes.items()
        if key.startswith(prefix)
    ),
    key=lambda item: item[0],
)
assert len(on_run_start_ops) == 4, f"Expected 4 on-run-start hooks, found {len(on_run_start_ops)}: {[(i, k) for i, k, _ in on_run_start_ops]}"
expected_order = [
    "license_check",
    "snowplow_utils.check_dbt_v2_support",
    "snowplow_delete_from_manifest",
    "config_check",
]
for idx, expected_token in enumerate(expected_order):
    hook_idx, unique_id, node = on_run_start_ops[idx]
    raw_code = node.get("raw_code") or ""
    assert expected_token in raw_code, (
        f"Expected hook index {idx} ({unique_id}) to call '{expected_token}', got: {raw_code!r}"
    )

guard_node = on_run_start_ops[1][2]
guard_raw_code = guard_node.get("raw_code") or ""
assert "package_name='snowplow_media_player'" in guard_raw_code, (
    f"Expected check_dbt_v2_support hook to pass package_name='snowplow_media_player', got: {guard_raw_code!r}"
)
assert "ref('snowplow_media_player_incremental_manifest')" in guard_raw_code, (
    f"Expected check_dbt_v2_support hook to pass ref('snowplow_media_player_incremental_manifest'), got: {guard_raw_code!r}"
)
assert "'redshift'" in guard_raw_code, (
    f"Expected check_dbt_v2_support hook to include 'redshift' in supported_warehouses, got: {guard_raw_code!r}"
)
deps = guard_node.get("depends_on", {}).get("nodes", [])
assert "model.snowplow_media_player.snowplow_media_player_incremental_manifest" in deps, (
    f"Expected check_dbt_v2_support hook to depend on manifest model, got: {deps}"
)
guard_hook_file.write_text(guard_raw_code)

end_prefix = "operation.snowplow_media_player.snowplow_media_player-on-run-end-"
on_run_end_ops = [
    node.get("raw_code") or ""
    for key, node in nodes.items()
    if key.startswith(end_prefix)
]
assert any(
    "snowplow__grant_schema_usage" in code and "snowplow__grant_schemas" in code
    for code in on_run_end_ops
), f"Expected on-run-end grant hook to honor snowplow__grant_schema_usage and snowplow__grant_schemas, got: {on_run_end_ops}"
print(f"PASS [on-run-start hook order, grant hook, zero dbt1506 ({target_name})]: " + " -> ".join(expected_order))
PY
done

make_harness_project() {
  local harness_dir="$1"
  local model_block="${2:-}"

  mkdir -p "$harness_dir/dbt_packages"
  for item in models macros data tests; do
    if [ -e "$INTEGRATION_DIR/$item" ]; then
      ln -s "$INTEGRATION_DIR/$item" "$harness_dir/$item"
    fi
  done
  for pkg in "$INTEGRATION_DIR"/dbt_packages/*; do
    if [ -e "$pkg" ]; then
      pkg_name="$(basename "$pkg")"
      pkg_target="$(cd "$pkg" && pwd -P)"
      if [ "$pkg_name" = "snowplow_media_player" ]; then
        local pkg_dir="$harness_dir/dbt_packages/snowplow_media_player"
        mkdir -p "$pkg_dir/macros"
        for entry in "$pkg_target"/*; do
          local entry_name
          entry_name="$(basename "$entry")"
          if [ "$entry_name" != "macros" ] && [ "$entry_name" != "integration_tests" ] && [ "$entry_name" != "target" ] && [ "$entry_name" != "dbt_packages" ]; then
            ln -s "$entry" "$pkg_dir/$entry_name"
          fi
        done
        for macro_entry in "$pkg_target"/macros/*; do
          if [ -e "$macro_entry" ]; then
            ln -s "$macro_entry" "$pkg_dir/macros/$(basename "$macro_entry")"
          fi
        done
        {
          echo "{% macro _invoke_media_player_v2_guard() %}"
          echo "  $(cat "$GUARD_HOOK_FILE")"
          echo "{% endmacro %}"
        } > "$pkg_dir/macros/_invoke_media_player_v2_guard.sql"
      else
        ln -s "$pkg_target" "$harness_dir/dbt_packages/$pkg_name"
      fi
    fi
  done

  if [ -n "$model_block" ]; then
    python3 - "$INTEGRATION_DIR/dbt_project.yml" "$harness_dir/dbt_project.yml" "$model_block" <<'PY'
import pathlib, sys
src, dst, block = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), sys.argv[3]
text = src.read_text()
anchor = "  snowplow_media_player:\n    +persist_docs:\n"
assert text.count(anchor) == 1, f"Expected unique anchor in {src}, found {text.count(anchor)}"
updated = text.replace(anchor, "  snowplow_media_player:\n" + block + "\n    +persist_docs:\n", 1)
assert updated != text
dst.write_text(updated)
PY
  else
    cp "$INTEGRATION_DIR/dbt_project.yml" "$harness_dir/dbt_project.yml"
  fi
}

BASE_HARNESS_DIR="$TMP_DIR/base_harness"
make_harness_project "$BASE_HARNESS_DIR"

CASE_NUM=0

assert_fails_with() {
  local label="$1"
  local target_name="$2"
  local catalog_env="$3"
  local experimental_env="$4"
  local expected_substring="$5"
  local project_dir="${6:-$BASE_HARNESS_DIR}"

  CASE_NUM=$((CASE_NUM + 1))
  local target_dir="$TMP_DIR/target_$CASE_NUM"

  echo "=== Guard test (expect fail): $label ==="
  set +e
  output=$(DATABRICKS_TEST_CATALOG="$catalog_env" DBT_ALLOW_EXPERIMENTAL_ADAPTERS="$experimental_env" "$DBT_BIN" run-operation snowplow_media_player._invoke_media_player_v2_guard --project-dir "$project_dir" --profiles-dir "$TMP_DIR" --target-path "$target_dir" --target "$target_name" 2>&1)
  status=$?
  set -e

  if [ "$status" -eq 0 ]; then
    echo "FAIL [$label]: expected guard to fail, but it exited 0"
    echo "$output"
    exit 1
  fi

  if [[ "$output" != *"$expected_substring"* ]]; then
    echo "FAIL [$label]: expected error containing: $expected_substring"
    echo "Actual output:"
    echo "$output"
    exit 1
  fi

  echo "PASS [$label]"
}

assert_passes() {
  local label="$1"
  local target_name="$2"
  local catalog_env="$3"
  local project_dir="${4:-$BASE_HARNESS_DIR}"

  CASE_NUM=$((CASE_NUM + 1))
  local target_dir="$TMP_DIR/target_$CASE_NUM"

  echo "=== Guard test (expect pass): $label ==="
  set +e
  output=$(DATABRICKS_TEST_CATALOG="$catalog_env" DBT_ALLOW_EXPERIMENTAL_ADAPTERS="false" "$DBT_BIN" run-operation snowplow_media_player._invoke_media_player_v2_guard --project-dir "$project_dir" --profiles-dir "$TMP_DIR" --target-path "$target_dir" --target "$target_name" 2>&1)
  status=$?
  set -e

  if [ "$status" -ne 0 ]; then
    echo "FAIL [$label]: expected guard to pass, exited $status"
    echo "$output"
    exit 1
  fi

  if [[ "$output" == *"dbt1506"* ]]; then
    echo "FAIL [$label]: unexpected dbt1506 warning:"
    echo "$output"
    exit 1
  fi

  echo "PASS [$label]"
}

assert_fails_with \
  "Postgres unsupported on dbt v2 (with experimental adapter enabled)" \
  "postgres_unsupported" \
  "" \
  "true" \
  "Snowplow Error: dbt v2 (Fusion) is not currently supported by snowplow_media_player on 'postgres'. Supported warehouses on dbt v2 are Snowflake, BigQuery, Databricks (Unity Catalog only), and Redshift."

assert_fails_with \
  "Databricks omitted target catalog with valid UC source" \
  "databricks_hive_default" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_media_player"

assert_fails_with \
  "Databricks explicit hive_metastore target with UC source" \
  "databricks_hive_explicit" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_media_player"

assert_fails_with \
  "Databricks mixed-case/whitespace HIVE_METASTORE target with UC source" \
  "databricks_hive_mixed_case" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_media_player"

assert_fails_with \
  "Databricks spark_catalog target with UC source" \
  "databricks_spark_catalog" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_media_player"

assert_fails_with \
  "Databricks UC target with hive_metastore source" \
  "databricks_uc" \
  "hive_metastore" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_media_player"

assert_fails_with \
  "Databricks UC target with spark_catalog source" \
  "databricks_uc" \
  "spark_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_media_player"

assert_fails_with \
  "Databricks UC target with literal none source" \
  "databricks_uc" \
  "none" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_media_player"

# Model-level +database override routing manifest to hive_metastore despite valid UC profile & UC source
make_harness_project "$TMP_DIR/override_hive_manifest" \
"    base:
      manifest:
        +database: hive_metastore"

assert_fails_with \
  "Databricks UC profile + UC source with +database: hive_metastore on manifest" \
  "databricks_uc" \
  "unity_source_catalog" \
  "false" \
  "snowplow_media_player_incremental_manifest (hive_metastore)" \
  "$TMP_DIR/override_hive_manifest"

# Model-level +database override routing media_base model to spark_catalog despite valid UC profile & UC source
make_harness_project "$TMP_DIR/override_spark_media_base" \
"    media_base:
      +database: spark_catalog"

assert_fails_with \
  "Databricks UC profile + UC source with +database: spark_catalog on media_base" \
  "databricks_uc" \
  "unity_source_catalog" \
  "false" \
  "snowplow_media_player_base (spark_catalog)" \
  "$TMP_DIR/override_spark_media_base"

assert_passes \
  "Databricks UC target with distinct UC source" \
  "databricks_uc" \
  "unity_source_catalog"

assert_passes \
  "Databricks UC target with identical UC source" \
  "databricks_uc" \
  "unity_dest_catalog"

assert_passes \
  "Snowflake supported on dbt v2" \
  "snowflake_valid" \
  ""

assert_passes \
  "BigQuery supported on dbt v2" \
  "bigquery_valid" \
  ""

assert_passes \
  "Redshift supported on dbt v2 (DBT_ALLOW_EXPERIMENTAL_ADAPTERS=false)" \
  "redshift_valid" \
  ""

echo "All dbt v2 guard checks passed."
