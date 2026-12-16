# Integration tests

Run the container-backed tests separately from the unit tests:

```sh
sbt integration/test
```

Docker must be running and able to pull `apache/kafka:3.9.1`, `cassandra:4.1`,
and the Testcontainers helper images. Each suite owns and stops its containers.
The pipeline test runs a local Spark session and needs enough memory for Spark,
Kafka, and Cassandra together.
