# Stats API

Build the executable JAR before starting the Compose service:

```sh
sbt api/assembly
docker compose --profile app up --build api
```

The API listens on port 8080. It can also run locally with
`java -jar api/target/scala-2.13/api.jar` after Cassandra and its schema are ready.

| Variable | Default |
| --- | --- |
| `PORT` | `8080` |
| `CASSANDRA_HOST` | `localhost` |
| `CASSANDRA_PORT` | `9042` |
| `CASSANDRA_DC` | `datacenter1` |
| `KEYSPACE` | `hotel_stream` |

`GET /health` checks Cassandra connectivity. `GET /destinations?day=YYYY-MM-DD`
lists destinations for that UTC day (default: today UTC). The
`/destinations/:destination/stats` and `/destinations/:destination/summary`
endpoints accept `minutes` from 1 to 1440 (default: 60). Their window includes
its start and excludes the request time; summary conversion rate is total
bookings divided by total searches, or zero when searches are zero.

`GET /metrics` exposes Prometheus text-format JVM metrics and HTTP request
counts and durations. HTTP metrics use route templates rather than destination
names; the metrics endpoint itself is excluded. With Compose, scrape
`http://localhost:18080/metrics`.
