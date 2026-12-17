#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

generator_stopped=0
load_started=0
cleanup() {
  local status=$?
  trap - EXIT
  if (( load_started )); then
    docker rm -f gen-load >/dev/null 2>&1 || { printf 'Failed to remove gen-load\n' >&2; status=1; }
  fi
  if (( generator_stopped )); then
    docker compose --profile app start generator >/dev/null || { printf 'Failed to restart the normal generator\n' >&2; status=1; }
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

query() {
  local expression=$1 timestamp=$2 response value
  response=$(curl --fail --silent --show-error --get \
    --data-urlencode "query=$expression" \
    --data-urlencode "time=$timestamp" \
    http://localhost:19090/api/v1/query) || return 1
  if ! value=$(jq -er '
    if .status == "success" and .data.resultType == "vector" and
       (.data.result | length) == 1 then
      .data.result[0].value[1] | tonumber |
      if isnan or isinfinite then error("non-finite metric") else . end
    else error("expected one Prometheus result") end
  ' <<<"$response"); then
    printf 'Prometheus returned no usable value for: %s\n' "$expression" >&2
    return 1
  fi
  printf '%s\n' "$value"
}

running_generators() {
  docker ps --format '{{.Names}}' | grep -iE 'generator|gen-load' || true
}

docker compose --profile app stop generator >/dev/null
generator_stopped=1
docker ps -aq --filter "name=generator-run" | xargs -r docker rm -f >/dev/null
docker rm -f gen-load >/dev/null 2>&1 || true

printf '%10s | %12s | %13s | %12s | %12s | %s\n' \
  'Target/s' 'Kafka in/s' 'Spark input/s' 'Processing/s' 'Max batch ms' 'Lag trend'
for rate in 2000 4000 6000 8000; do
  docker compose --profile app run -d --no-deps --name gen-load \
    -e EVENTS_PER_SEC="$rate" generator >/dev/null
  load_started=1
  sleep 90

  if [[ $(docker inspect -f '{{.State.Running}}' gen-load) != true ]]; then
    printf 'Load generator stopped unexpectedly at %s events/s\n' "$rate" >&2
    exit 1
  fi
  others=$(running_generators | grep -v '^gen-load$' || true)
  if [[ -n $others ]]; then
    printf 'WARNING: other generators running: %s\n' "$others" >&2
  fi

  now=$(date +%s)
  prefix='metrics_hotel_streaming_driver_spark_streaming_destination_stats'
  kafka_in=$(query 'sum(rate(kafka_topic_partition_current_offset{topic=~"hotel.*"}[60s]))' "$now")
  input=$(query "max(avg_over_time(${prefix}_inputRate_total_Value[60s]))" "$now")
  processing=$(query "max(avg_over_time(${prefix}_processingRate_total_Value[60s]))" "$now")
  latency=$(query "max(max_over_time(${prefix}_latency_Value[60s]))" "$now")
  lag_now=$(query 'sum(kafka_consumergroup_lag{consumergroup="hotel-streaming"})' "$now")
  lag_before=$(query 'sum(kafka_consumergroup_lag{consumergroup="hotel-streaming"} offset 60s)' "$now")

  awk -v target="$rate" -v kafka_in="$kafka_in" -v input="$input" -v processing="$processing" \
    -v latency="$latency" -v lag_now="$lag_now" -v lag_before="$lag_before" \
    'BEGIN { printf "%10s | %12.0f | %13.0f | %12.0f | %12.0f | %s\n",
      target, kafka_in, input, processing, latency,
      (lag_now > lag_before * 1.5 + 1000 ? "growing" : "flat") }'

  docker rm -f gen-load >/dev/null
  load_started=0
done