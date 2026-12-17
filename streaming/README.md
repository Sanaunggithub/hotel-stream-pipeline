# Streaming job

Build the application JARs, start the infrastructure, and run the applications:

```sh
sbt generator/assembly streaming/assembly api/assembly
docker compose up -d
docker compose --profile app up -d --build
docker compose logs -f streaming
```

The `app` profile contains the generator, streaming job, API, Kafka exporter,
Prometheus, and Grafana; without it, Compose starts only Kafka, Cassandra, and their
initialization services. The job waits
for both initialization services and stores Spark checkpoints in the
`streaming_checkpoints` volume. The Spark UI is available on port 4040.
Spark exposes driver and streaming metrics at
`http://localhost:4040/metrics/prometheus` and Spark UI metrics at
`http://localhost:4040/metrics/prometheus/` (as provided by the Spark UI).
The metrics namespace is `hotel_streaming` and the query is named
`destination_stats`.
Prometheus is available at `http://localhost:19090` and scrapes Spark, Kafka,
and the API every 5 seconds. Its data is retained for two days in the
`prometheus_data` volume.
Prometheus evaluates the rules in `infra/prometheus/alerts.yml` every 15 seconds.
Alerts appear in the Prometheus UI and the Grafana dashboard; no Alertmanager
or notification delivery is configured. From the repository root, validate the
Prometheus configuration and rules with `sh scripts/check-monitoring.sh`.
Grafana is available at `http://localhost:13000`, with the Hotel Event Pipeline
dashboard and Prometheus datasource provisioned from the repository. Anonymous
access is read-only. The development administrator login is `admin` / `admin`;
change the password and restrict access before exposing Grafana beyond a trusted
environment.

To run outside Docker, start the infrastructure and run `sbt streaming/run`.
The job reads both Kafka topics and writes destination-window aggregates to
`hotel_stream.destination_stats_by_minute` and `hotel_stream.destinations_by_day`.
Invalid events are dropped, and event IDs are deduplicated within the
watermark. Window boundaries and day buckets use UTC. Events older than the
watermark can be dropped, and duplicates arriving beyond it are not guaranteed
to be detected.

Cassandra writes are upserts. The two tables are not updated atomically, but
failures propagate so Spark can retry a batch from its checkpoint. The checkpoint
also preserves offsets and aggregation state across restarts; `STARTING_OFFSETS`
is used only for a new checkpoint. Keep the checkpoint volume when restarting.
After successful query progress, the job also commits Kafka end offsets to the
`hotel-streaming` consumer group for lag monitoring. These commits are
best-effort and do not control Spark recovery, which uses the checkpoint.
Run only one active job using this monitoring group to avoid misleading offsets.

| Environment variable | Default | Description |
| --- | --- | --- |
| `BOOTSTRAP_SERVERS` | `localhost:19092` | Kafka bootstrap servers |
| `SPARK_MASTER` | `local[*]` | Spark master URL |
| `STARTING_OFFSETS` | `earliest` | Kafka source starting offsets for a new checkpoint |
| `TRIGGER_SECONDS` | `10` | Positive processing-time interval in seconds |
| `WATERMARK` | `2 minutes` | Event-time lateness threshold for state and deduplication |
| `WINDOW` | `1 minute` | Tumbling event-time window duration |
| `CASSANDRA_HOST` | `localhost` | Cassandra host |
| `CASSANDRA_PORT` | `9042` | Cassandra native transport port |
| `CHECKPOINT_DIR` | `./checkpoints/destination-stats` | Spark checkpoint path |
| `MAX_OFFSETS_PER_TRIGGER` | `20000` | Maximum Kafka offsets per micro-batch |

Run the streaming tests with `sbt streaming/test`.
