#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

overall=0
printf '%10s | %12s | %9s | %9s | %9s | %8s | %s\n' \
  'Target/s' 'Achieved/s' 'p50 ms' 'p95 ms' 'p99 ms' 'Error %' 'Result'
for rate in 100 200 400 800; do
  result="loadtest/results/api-${rate}rps.json"
  rm -f -- "$result"
  status=0
  docker compose --profile app --profile loadtest run --rm \
    --user "$(id -u):$(id -g)" -e RATE="$rate" k6 || status=$?
  if (( status != 0 && status != 99 )); then
    printf 'k6 failed at %s requests/s with exit code %s\n' "$rate" "$status" >&2
    exit "$status"
  fi

    if ! row=$(jq -er --arg rate "$rate" '
    .metrics as $m |
    [$m.http_reqs.values.rate, $m.http_req_duration.values.med,
     $m.http_req_duration.values["p(95)"], $m.http_req_duration.values["p(99)"],
     $m.http_req_failed.values.rate] as $v |
    if ($v | all(type == "number")) then
      ($v[2] < 50 and $v[4] < 0.01) as $pass |
      [$rate, ($v[]), (if $pass then "PASS" else "FAIL" end)] | @tsv
    else error("missing metrics") end
  ' "$result"); then
    printf 'Invalid or missing k6 summary: %s\n' "$result" >&2
    exit 1
  fi
  IFS=$'\t' read -r target achieved p50 p95 p99 errors verdict <<<"$row"
  if (( status == 99 )); then verdict=FAIL; fi
  if [[ $verdict == FAIL ]]; then overall=1; fi
  awk -v target="$target" -v achieved="$achieved" -v p50="$p50" \
    -v p95="$p95" -v p99="$p99" -v errors="$errors" -v verdict="$verdict" \
    'BEGIN { printf "%10s | %12.2f | %9.2f | %9.2f | %9.2f | %8.2f | %s\n",
      target, achieved, p50, p95, p99, errors * 100, verdict }'
done
exit "$overall"
