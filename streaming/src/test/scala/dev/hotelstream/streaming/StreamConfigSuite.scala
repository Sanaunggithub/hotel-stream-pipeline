package dev.hotelstream.streaming

class StreamConfigSuite extends munit.FunSuite {
  test("configuration defaults and environment overrides") {
    assertEquals(StreamConfig.fromEnv(Map.empty), StreamConfig())
    assertEquals(
      StreamConfig.fromEnv(
        Map(
          "BOOTSTRAP_SERVERS" -> "kafka:29092",
          "SPARK_MASTER" -> "local[2]",
          "STARTING_OFFSETS" -> "latest",
          "TRIGGER_SECONDS" -> "3",
          "WATERMARK" -> "4 minutes",
          "WINDOW" -> "5 minutes",
          "CASSANDRA_HOST" -> "cassandra",
          "CASSANDRA_PORT" -> "9142",
          "CHECKPOINT_DIR" -> "/checkpoints/test",
          "MAX_OFFSETS_PER_TRIGGER" -> "500"
        )
      ),
      StreamConfig(
        "kafka:29092",
        "local[2]",
        "latest",
        3L,
        "4 minutes",
        "5 minutes",
        "cassandra",
        9142,
        "/checkpoints/test",
        500L
      )
    )
  }

  test("invalid configuration is rejected") {
    Seq(
      Map("BOOTSTRAP_SERVERS" -> ""),
      Map("SPARK_MASTER" -> " "),
      Map("STARTING_OFFSETS" -> ""),
      Map("TRIGGER_SECONDS" -> "0"),
      Map("TRIGGER_SECONDS" -> "bad"),
      Map("WATERMARK" -> " "),
      Map("WINDOW" -> ""),
      Map("CASSANDRA_HOST" -> " "),
      Map("CASSANDRA_PORT" -> "0"),
      Map("CASSANDRA_PORT" -> "65536"),
      Map("CASSANDRA_PORT" -> "bad"),
      Map("CHECKPOINT_DIR" -> ""),
      Map("MAX_OFFSETS_PER_TRIGGER" -> "0"),
      Map("MAX_OFFSETS_PER_TRIGGER" -> "bad")
    ).foreach(env => intercept[IllegalArgumentException](StreamConfig.fromEnv(env)))
  }
}
