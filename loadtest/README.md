# Load tests

From the repository root, build the application JARs and start the application
stack as described in [the streaming README](../streaming/README.md). Wait for
the API, streaming job, Prometheus, Kafka exporter, and generator to be ready
and for streaming and consumer-lag metrics to appear in Prometheus. The host
needs Docker Compose, Bash, jq, awk, and curl; the k6 image also needs network
access to download the pinned k6 summary helper from jslib.k6.io.

Run the API test with:

```sh
bash scripts/load-api.sh
```

It runs 100, 200, 400, and 800 requests/s for two minutes each, prints k6's
summary and a comparison table, and writes the full k6 summaries to
`loadtest/results/api-<RATE>rps.json`. These small result files can be
committed; none are supplied until measurements have actually been taken. The
script exits nonzero if any threshold fails, or if a run or summary is invalid.
The per-endpoint p95 limit is 50 ms, the same as the overall p95 limit, and all
responses must pass the status-200 check. Achieved requests/s may differ from
the target, for example if k6 exhausts its virtual users. The script runs the
container with the invoking user's UID and GID so it can write the bind mount.

For a single run, pass any desired settings through Compose, for example:

```sh
docker compose --profile app --profile loadtest run --rm \
  --user "$(id -u):$(id -g)" -e RATE=200 -e DURATION=2m k6
```

`RATE` defaults to 200, `DURATION` to `2m`, and `BASE_URL` to
`http://api:8080`. Pass `-e BASE_URL=...` to Compose to override the URL from
inside the k6 container.

Run the pipeline test with:

```sh
bash scripts/load-pipeline.sh
```

It stops the normal generator, runs a temporary `gen-load` container for 90
seconds at each of 500, 1000, 2000, and 4000 events/s, and restores the normal
generator on exit, including on failure or interruption. A pre-existing
container named `gen-load` must be removed by its owner before running. The
script queries Prometheus on localhost:19090 for the last 60 seconds of Spark
input/processing rates and maximum batch latency. Lag is summed across the
`hotel-streaming` consumer group; it is **growing** if the current sum exceeds
the sum 60 seconds earlier, otherwise **flat** (including decreasing lag).
Missing or non-finite metrics fail the run rather than being reported as zero.
Rates run sequentially without draining the backlog, so later runs can include
the effects of earlier ones. Generator rates are targets, not guaranteed sends.
