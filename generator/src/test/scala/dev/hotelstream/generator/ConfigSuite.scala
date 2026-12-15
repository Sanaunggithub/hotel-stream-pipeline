package dev.hotelstream.generator

class ConfigSuite extends munit.FunSuite {
  test("defaults and environment overrides") {
    assertEquals(Config.fromEnv(Map.empty), Config())
    assertEquals(
      Config.fromEnv(
        Map(
          "BOOTSTRAP_SERVERS" -> "kafka:29092",
          "EVENTS_PER_SEC" -> "200",
          "TOTAL_EVENTS" -> "300",
          "SEED" -> "42",
          "BOOKING_RATIO" -> "0.3",
          "LATE_RATIO" -> "0.4",
          "LATE_MAX_SECONDS" -> "15",
          "DUPLICATE_RATIO" -> "0.5"
        )
      ),
      Config("kafka:29092", 200, 300L, Some(42L), 0.3, 0.4, 15, 0.5)
    )
  }

  test("invalid values fail rather than silently falling back") {
    Seq(
      Map("EVENTS_PER_SEC" -> "0"),
      Map("TOTAL_EVENTS" -> "-1"),
      Map("SEED" -> "bad"),
      Map("BOOKING_RATIO" -> "NaN"),
      Map("LATE_RATIO" -> "1.1"),
      Map("LATE_MAX_SECONDS" -> "-1"),
      Map("DUPLICATE_RATIO" -> "-0.1"),
      Map("BOOTSTRAP_SERVERS" -> " ")
    ).foreach(env => intercept[IllegalArgumentException](Config.fromEnv(env)))
  }
}
