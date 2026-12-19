[![CI](https://github.com/Sanaunggithub/hotel-stream-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Sanaunggithub/hotel-stream-pipeline/actions/workflows/ci.yml)

# hotel-stream

hotel-stream is a real-time pipeline that streams simulated hotel search and booking events through Kafka and Spark Structured Streaming into Cassandra, served by a Scala HTTP API, with Prometheus/Grafana monitoring. Built with Scala 2.13, it runs locally with Docker Compose.

## Architecture

```mermaid
flowchart LR
    Generator --> Kafka["Kafka topics<br/>hotel.searches<br/>hotel.bookings"]
    Kafka --> Spark["Spark Structured Streaming<br/>parse, 2-minute watermark,<br/>dedup by eventId, 1-minute windows"]
    Spark --> Cassandra["Cassandra<br/>destination_stats_by_minute<br/>destinations_by_day"]
    Cassandra --> API["Cask API"]
    Exporter["kafka-exporter"] --> Kafka
    Prometheus -->|scrapes| Spark
    Prometheus -->|scrapes| Exporter
    Prometheus -->|scrapes| API
    Grafana -->|reads| Prometheus
```

- Cassandra tables are query-first and partitioned by `(destination, day)`.
- `foreachBatch` performs idempotent upserts, so replays overwrite identical totals.
- Checkpointed Kafka offsets provide at-least-once input; idempotent output produces exactly-once results.
- A `StreamingQueryListener` commits Spark offsets to a consumer group only to make consumer lag visible.

## Results

### Correctness

In the restart test, Spark was sent `SIGKILL` after 40 seconds and remained down for 20 seconds. Of 60,000 events, 610 were deliberate duplicates. Cassandra contained 56,373 searches and 3,017 bookings, totaling 59,390 unique events: 60,000 − 610 = 59,390, an exact match with no loss and no double counting.

```sh
./scripts/restart-test.sh
```

### Pipeline throughput

| Events/s (Kafka in) | Max batch | Consumer lag |
|---:|---:|---|
| 2,000 | 3.3 s | flat |
| 4,000 | 5.4 s | flat |
| 6,000 | 6.1 s | flat |
| 8,000 | 5.4 s | flat |

The first run plateaued at 2,000 events/s; batch times showed Spark was mostly idle. This traced to `maxOffsetsPerTrigger=20000` per 10-second trigger. Raising it to 100,000 lifted sustained throughput to at least 8,000 events/s.

```sh
./scripts/load-pipeline.sh
```

### API latency

k6 at a constant arrival rate inside the Compose network: 800 requests/s, p50 1.35 ms, p95 9.3 ms, p99 21.9 ms, 0% errors.

```sh
./scripts/load-api.sh 800
```

Measured on <CPU>, <cores> cores, <RAM> GB RAM, with all services on one machine.

## Monitoring

![Spark metrics](docs/images/grafana-spark.png)
After a restart, Spark drained an 84K-message backlog in under a minute, and batch latency settled at about 3 s.

![Kafka metrics](docs/images/grafana-kafka.png)
Kafka ingest rate and consumer lag by topic.

![API metrics](docs/images/grafana-api.png)
API request rate, p95 latency per route, and 5xx share.

Alert rules ([alerts.yml](infra/prometheus/alerts.yml)):
- Consumer lag: above 10,000 messages for 1 minute.
- Streaming job down: Spark driver scrape unavailable for 30 seconds.
- API error rate: 5xx responses above 5% for 2 minutes.

## Run it locally

Prerequisites: JDK 17, sbt, and Docker.

```sh
sbt generator/assembly streaming/assembly api/assembly
docker compose --profile app up -d --build
```

| Service | URL |
|---|---|
| API | http://localhost:18080 |
| Grafana | http://localhost:13000/d/hotel-pipeline (admin/admin) |
| Prometheus | http://localhost:19090 |
| Spark UI | http://localhost:4040 |

```sh
curl 'http://localhost:18080/destinations'
curl 'http://localhost:18080/destinations/Bangkok/summary?minutes=60'
```

Stop and clean up:

```sh
docker compose --profile app down -v --remove-orphans
```

## Testing

```sh
sbt test
sbt integration/test
```

`sbt test` runs unit tests without Docker. `sbt integration/test` uses Testcontainers and requires Docker. CI runs both and pushes images to GHCR on pushes to `main`: `ghcr.io/sanaunggithub/hotel-stream-{generator,streaming,api}`.

## Project layout

```text
api/          Scala HTTP API
common/       Shared event types and JSON handling
docs/         Monitoring screenshots
generator/    Simulated event producer
infra/        Cassandra, Prometheus, and Grafana configuration
integration/  Container-backed integration tests
loadtest/     k6 API load test and result data
scripts/      Restart, load, and monitoring test scripts
streaming/    Spark Structured Streaming application
```
