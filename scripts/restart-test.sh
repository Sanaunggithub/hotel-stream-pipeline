#!/usr/bin/env bash
# Usage: TOTAL_EVENTS=60000 EVENTS_PER_SEC=500 KILL_AFTER=40 DOWN_FOR=20 scripts/restart-test.sh
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
TOTAL_EVENTS=${TOTAL_EVENTS:-60000}
EVENTS_PER_SEC=${EVENTS_PER_SEC:-500}
KILL_AFTER=${KILL_AFTER:-40}
DOWN_FOR=${DOWN_FOR:-20}
generator_log=$(mktemp)
generator_pid=

cleanup() {
  if [[ -n "$generator_pid" ]] && kill -0 "$generator_pid" 2>/dev/null; then
    kill "$generator_pid" 2>/dev/null || true
  fi
  rm -f "$generator_log"
}

wait_completed() {
  local service=$1 id state
  for _ in $(seq 1 180); do
    id=$(docker compose ps -aq "$service")
    if [[ -n "$id" ]]; then
      state=$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$id")
      if [[ "$state" == "exited 0" ]]; then return 0; fi
      if [[ "$state" == exited* ]]; then
        printf '%s failed: %s\n' "$service" "$state" >&2
        return 1
      fi
    fi
    sleep 5
  done
  printf 'Timed out waiting for %s\n' "$service" >&2
  return 1
}

wait_streaming_ready() {
  local id state started_at started_epoch
  for _ in $(seq 1 180); do
    id=$(docker compose ps -q streaming)
    if [[ -z "$id" ]]; then
      sleep 5
      continue
    fi
    read -r state started_at <<<"$(docker inspect -f '{{.State.Status}} {{.State.StartedAt}}' "$id")"
    if [[ "$state" != "running" ]]; then
      printf 'Streaming service is not running: %s\n' "$state" >&2
      return 1
    fi
    if docker compose --profile app logs --no-color streaming 2>&1 | grep -q 'Exception'; then
      printf 'Streaming service logs contain an Exception\n' >&2
      return 1
    fi
    started_epoch=$(date -d "$started_at" +%s)
    if (( $(date +%s) - started_epoch >= 20 )); then return 0; fi
    sleep 5
  done
  printf 'Timed out waiting for streaming to run cleanly for 20 seconds\n' >&2
  return 1
}

cassandra_totals() {
  docker compose exec -T cassandra cqlsh -e \
    'SELECT SUM(searches), SUM(bookings) FROM hotel_stream.destination_stats_by_minute;' |
    awk -F'|' '/^[[:space:]]*[0-9]+[[:space:]]*\|[[:space:]]*[0-9]+/ {
      gsub(/[[:space:]]/, "", $1); gsub(/[[:space:]]/, "", $2); print $1, $2; exit
    }'
}

topic_total() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server kafka:29092 --topic "$1" --time -1 |
    awk -F: '{ total += $NF } END { print total + 0 }'
}

trap cleanup EXIT
docker compose down -v
docker compose up -d
wait_completed kafka-init
wait_completed cassandra-init
docker compose --profile app build generator
docker compose --profile app up -d --build streaming
wait_streaming_ready
docker compose --profile app run --rm \
  -e TOTAL_EVENTS="$TOTAL_EVENTS" \
  -e EVENTS_PER_SEC="$EVENTS_PER_SEC" \
  -e SEED=42 \
  -e LATE_MAX_SECONDS=60 \
  generator >"$generator_log" 2>&1 &
generator_pid=$!
sleep "$KILL_AFTER"
docker compose exec -T streaming sh -c '
  offset=$(ls -1 /checkpoints/destination-stats/offsets | sort -n | tail -1)
  printf "Latest offsets batch %s: " "$offset"
  cat "/checkpoints/destination-stats/offsets/$offset"
  printf "Commit batch IDs: "
  ls -1 /checkpoints/destination-stats/commits | sort -n | paste -sd, -
'
docker compose kill streaming
sleep "$DOWN_FOR"
docker compose start streaming
wait "$generator_pid"
generator_pid=
summary=$(grep -Eo 'SUMMARY sent=[0-9]+ uniqueSearches=[0-9]+ uniqueBookings=[0-9]+ duplicates=[0-9]+ failures=[0-9]+' "$generator_log" | tail -1 || true)
if [[ ! $summary =~ ^SUMMARY\ sent=([0-9]+)\ uniqueSearches=([0-9]+)\ uniqueBookings=([0-9]+)\ duplicates=([0-9]+)\ failures=([0-9]+)$ ]]; then
  printf 'Could not parse generator summary:\n' >&2
  tail -40 "$generator_log" >&2
  exit 1
fi
sent=${BASH_REMATCH[1]}
expected_searches=${BASH_REMATCH[2]}
expected_bookings=${BASH_REMATCH[3]}
generator_failures=${BASH_REMATCH[5]}
stable=0
previous=
while (( stable < 3 )); do
  current=$(cassandra_totals)
  if [[ -z "$current" ]]; then current='0 0'; fi
  if [[ "$current" == "$previous" ]]; then
    ((stable += 1))
  else
    stable=0
    previous=$current
  fi
  if (( stable < 3 )); then sleep 10; fi
done
read -r actual_searches actual_bookings <<<"$current"
kafka_total=$(($(topic_total hotel.searches) + $(topic_total hotel.bookings)))
printf '%-20s | %12s | %12s\n' Metric Expected Actual
printf '%-20s-+-%12s-+-%12s\n' '--------------------' '------------' '------------'
printf '%-20s | %12s | %12s\n' 'Kafka messages' "$sent" "$kafka_total"
printf '%-20s | %12s | %12s\n' 'Unique searches' "$expected_searches" "$actual_searches"
printf '%-20s | %12s | %12s\n' 'Unique bookings' "$expected_bookings" "$actual_bookings"
if [[ "$kafka_total" == "$sent" && "$actual_searches" == "$expected_searches" && "$actual_bookings" == "$expected_bookings" ]]; then
  printf 'PASS\n'
else
  printf 'FAIL (generator failures: %s)\n' "$generator_failures"
  exit 1
fi
