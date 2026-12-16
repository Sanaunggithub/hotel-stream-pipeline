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
          "WINDOW" -> "5 minutes"
        )
      ),
      StreamConfig("kafka:29092", "local[2]", "latest", 3L, "4 minutes", "5 minutes")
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
      Map("WINDOW" -> "")
    ).foreach(env => intercept[IllegalArgumentException](StreamConfig.fromEnv(env)))
  }
}
