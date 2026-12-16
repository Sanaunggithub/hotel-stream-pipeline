# Streaming job

Start Kafka and initialize its topics, then run the job locally:

```sh
docker compose up -d kafka-init
sbt streaming/run
```

The job reads both Kafka topics, drops invalid events, deduplicates event IDs
within the watermark, and prints up to 20 updated destination-window aggregates
per micro-batch. Window boundaries and day buckets use UTC. Watermark-based
deduplication and aggregation keep bounded state and can drop events older than
the watermark; duplicates arriving beyond it are not guaranteed to be detected.
The job writes to the console and does not provide a persistent checkpoint, so
state is not recovered after restart.

| Environment variable | Default | Description |
| --- | --- | --- |
| `BOOTSTRAP_SERVERS` | `localhost:19092` | Kafka bootstrap servers |
| `SPARK_MASTER` | `local[*]` | Spark master URL |
| `STARTING_OFFSETS` | `earliest` | Kafka source starting offsets |
| `TRIGGER_SECONDS` | `10` | Positive processing-time interval in seconds |
| `WATERMARK` | `2 minutes` | Event-time lateness threshold for state and deduplication |
| `WINDOW` | `1 minute` | Tumbling event-time window duration |

Run the parser and configuration tests with `sbt streaming/test`.
