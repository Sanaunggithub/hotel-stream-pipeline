# Event generator

Build the executable JAR before building or starting the Compose service:

```sh
sbt generator/assembly
docker compose --profile app up --build generator
```

The generator is in the `app` profile, so plain `docker compose up -d`
starts only infrastructure.

Run the end-to-end checkpoint restart test with:

```sh
scripts/restart-test.sh
```

It removes the Compose volumes before testing. `TOTAL_EVENTS`, `EVENTS_PER_SEC`,
`KILL_AFTER`, and `DOWN_FOR` can be set in the environment to adjust the run.

The generator can also run locally with `java -jar generator/target/scala-2.13/generator.jar`.
It uses the following environment variables:

| Variable | Default | Description |
| --- | --- | --- |
| `BOOTSTRAP_SERVERS` | `localhost:19092` | Kafka bootstrap servers |
| `EVENTS_PER_SEC` | `100` | Positive maximum number of sends per one-second tick |
| `TOTAL_EVENTS` | `0` | Number of sends, including duplicates; `0` runs indefinitely |
| `SEED` | unset | Optional Long seed for the random generator |
| `BOOKING_RATIO` | `0.05` | Probability of a booking when a recent search is available |
| `LATE_RATIO` | `0.02` | Probability of shifting a new event's timestamp backwards |
| `LATE_MAX_SECONDS` | `90` | Maximum age in seconds of a newly generated late event |
| `DUPLICATE_RATIO` | `0.01` | Probability of re-sending the previous event unchanged |

Ratios must be between 0 and 1, and `LATE_MAX_SECONDS` and `TOTAL_EVENTS` must
be non-negative. A booking reuses one of the most recent 256 searches. Repeated
events retain their original timestamps, so their age can exceed
`LATE_MAX_SECONDS`. A fixed seed and identical input times reproduce the same
events; a live run uses the current time. Final search and booking totals count
unique generated events only. The final `SUMMARY` line reports sent attempts,
unique searches, unique bookings, duplicate re-emissions, and failed sends.
