# Streaming job

Start Kafka and initialize its topics, then run the job locally:

```sh
docker compose up -d kafka-init
sbt streaming/run
```

The job reads both Kafka topics and prints up to 20 parsed events per
micro-batch. Invalid JSON and rows without an event ID or valid event timestamp
are dropped. This first version writes to the console and does not provide a
persistent checkpoint.

| Environment variable | Default | Description |
| --- | --- | --- |
| `BOOTSTRAP_SERVERS` | `localhost:19092` | Kafka bootstrap servers |
| `SPARK_MASTER` | `local[*]` | Spark master URL |
| `STARTING_OFFSETS` | `earliest` | Kafka source starting offsets |
| `TRIGGER_SECONDS` | `10` | Positive processing-time interval in seconds |

Run the parser and configuration tests with `sbt streaming/test`.
