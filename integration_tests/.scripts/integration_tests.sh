#!/bin/bash

# Expected input:
# -d (database) target database for dbt

while getopts 'd:' opt
do
  case $opt in
    d) DATABASE=$OPTARG
  esac
done

declare -a SUPPORTED_DATABASES=("bigquery" "databricks" "postgres" "redshift" "snowflake" "spark_iceberg")

# set to lower case
DATABASE="$(echo "$DATABASE" | tr '[:upper:]' '[:lower:]')"

if [[ "$DATABASE" == "all" ]]; then
  DATABASES=( "${SUPPORTED_DATABASES[@]}" )
else
  DATABASES=( "$DATABASE" )
fi

for db in "${DATABASES[@]}"; do

  echo "Snowplow media player integration tests: Seeding data"

  dbt seed --target "$db" --full-refresh || exit 1

  # This run and the subsequent incremental ones exist just to make sure that the models work with the newer contexts disabled
  echo "Snowplow media player integration tests (v1 only): Execute models - run 1/2"

  dbt run --target "$db" --full-refresh --vars '{snowplow__allow_refresh: true, snowplow__enable_media_player_v2: false, snowplow__enable_media_session: false, snowplow__enable_media_ad: false, snowplow__enable_media_ad_break: false, snowplow__enable_ad_quartile_event: false, snowplow__enable_mobile_events: false}' || exit 1

  echo "Snowplow media player integration tests (v1 only): Execute models - run 2/2"

  dbt run --target "$db" --vars '{snowplow__allow_refresh: true, snowplow__enable_media_player_v2: false, snowplow__enable_media_session: false, snowplow__enable_media_ad: false, snowplow__enable_media_ad_break: false, snowplow__enable_ad_quartile_event: false, snowplow__enable_mobile_events: false}' || exit 1

  # This run and the subsequent incremental ones exist just to make sure that the models work with the older contexts disabled
  echo "Snowplow media player integration tests (v2 only): Execute models - run 1/2"

  dbt run --target "$db" --full-refresh --vars '{snowplow__allow_refresh: true, snowplow__backfill_limit_days: 3000, snowplow__enable_youtube: false, snowplow__enable_whatwg_media: false, snowplow__enable_whatwg_video: false, snowplow__enable_media_player_v1: false}' || exit 1

  echo "Snowplow media player integration tests (v2 only): Execute models - run 2/2"

  dbt run --target "$db" --vars '{snowplow__enable_youtube: false, snowplow__enable_whatwg_media: false, snowplow__enable_whatwg_video: false, snowplow__enable_media_player_v1: false}' || exit 1

  echo "Snowplow media player integration tests: Execute models - run 1/6"

  if [[ "${REQUIRE_V1_BOOTSTRAP:-false}" == "true" ]]; then
    if [[ -z "${DBT_INITIAL_RUN:-}" || ! -x "${DBT_INITIAL_RUN}" ]]; then
      echo "ERROR: REQUIRE_V1_BOOTSTRAP=true but DBT_INITIAL_RUN is unset or not executable."
      exit 1
    fi
    initial_version=$("${DBT_INITIAL_RUN}" --version 2>&1 || true)
    if ! echo "$initial_version" | grep -Eq "installed:[[:space:]]*1\." || echo "$initial_version" | grep -Eq "^dbt 2\."; then
      echo "ERROR: Expected DBT_INITIAL_RUN to be dbt Core 1.x, got:"
      echo "$initial_version"
      exit 1
    fi
  fi

  # The v2 jobs resume incrementally from a manifest and derived tables built with dbt Core 1.x.
  "${DBT_INITIAL_RUN:-dbt}" run --target "$db" --full-refresh --vars '{snowplow__allow_refresh: true}' || exit 1

  for i in {2..3}
  do
    echo "Snowplow media player integration tests: Execute models - run $i/6"

    dbt run --target "$db" || exit 1
  done

  for i in {4..6}
  do
    echo "Snowplow media player integration tests: Execute models - run $i/6"

    dbt run --target "$db" --vars '{snowplow__backfill_limit_days: 300}' || exit 1
  done

  echo "Snowplow media player integration tests: Test models"

  dbt test --target "$db" || exit 1

  echo "Snowplow media player integration tests: Testing ad views passthrough - mixed configuration"
  dbt run --select +snowplow_media_player_media_ad_views_this_run --target "$db" --full-refresh --vars '{
    snowplow__allow_refresh: true,
    snowplow__enable_media_ad: true,
    snowplow__backfill_limit_days: 999,
    snowplow__ad_views_passthroughs: [
      "v_collector",
      {"sql": "v_tracker || app_id", "alias": "tracker_app_id", "agg": "max"},
      {"sql": "v_tracker || app_id", "alias": "tracker_app_id_1", "agg": "min"},
      {"sql": "v_collector", "alias": "tracker_app_id_2", "agg": "min"}
    ]
  }' || exit 1

  dbt test --target "$db" --select snowplow_media_player_media_ad_views_this_run || exit 1

  echo "Snowplow media player integration tests: All tests passed"

done
