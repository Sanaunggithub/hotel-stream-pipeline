package dev.hotelstream.streaming

import dev.hotelstream.common.{BookingEvent, Json, SearchEvent, Topics}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.sql.Timestamp
import java.time.{Instant, LocalDate}

class ParseSuite extends munit.FunSuite {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession
      .builder()
      .appName("parse-suite")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit =
    try {
      if (spark != null) spark.stop()
    } finally super.afterAll()

  private def raw(rows: Seq[(String, String)]) = {
    val schema = StructType(
      Seq(
        StructField("topic", StringType, nullable = false),
        StructField("value", BinaryType, nullable = true)
      )
    )
    spark.createDataFrame(
      spark.sparkContext.parallelize(rows.map { case (topic, value) =>
        Row(topic, if (value == null) null else value.getBytes(UTF_8))
      }),
      schema
    )
  }

  test("parse both event types and discard malformed JSON") {
    val searchTime = Instant.parse("2026-12-15T08:00:00.123Z")
    val bookingTime = Instant.parse("2026-12-15T09:30:45Z")
    val search = SearchEvent(
      "search-1",
      searchTime,
      "user-1",
      "session-1",
      "Tokyo",
      LocalDate.parse("2026-12-20"),
      3,
      2
    )
    val booking = BookingEvent(
      "booking-1",
      bookingTime,
      "user-1",
      "session-1",
      "Tokyo",
      "hotel-1",
      3,
      BigDecimal("499.95"),
      "USD"
    )
    val result = Parse.parseEvents(
      raw(
        Seq(
          Topics.Searches -> Json.toJson(search),
          Topics.Bookings -> Json.toJson(booking),
          Topics.Searches -> "{not valid json"
        )
      )
    )

    assertEquals(result.columns.toSeq, Seq("eventId", "eventTime", "eventType", "destination", "sessionId"))
    assertEquals(result.schema("eventTime").dataType, TimestampType)
    val events = result.collect().map(row => row.getAs[String]("eventId") -> row).toMap
    assertEquals(events.size, 2)
    assertEquals(events("search-1").getAs[String]("eventType"), "search")
    assertEquals(events("search-1").getAs[String]("destination"), "Tokyo")
    assertEquals(events("search-1").getAs[String]("sessionId"), "session-1")
    assertEquals(events("search-1").getAs[Timestamp]("eventTime").toInstant, searchTime)
    assertEquals(events("booking-1").getAs[String]("eventType"), "booking")
    assertEquals(events("booking-1").getAs[String]("destination"), "Tokyo")
    assertEquals(events("booking-1").getAs[String]("sessionId"), "session-1")
    assertEquals(events("booking-1").getAs[Timestamp]("eventTime").toInstant, bookingTime)
  }

  test("reject missing IDs, invalid timestamps, null values and unrelated topics") {
    val valid = """{"eventId":"ok","eventTime":"2026-12-15T09:00:00+01:00","destination":"Bali"}"""
    val rows = Seq(
      Topics.Bookings -> valid,
      Topics.Searches -> """{"eventTime":"2026-12-15T08:00:00Z"}""",
      Topics.Searches -> """{"eventId":"no-time"}""",
      Topics.Bookings -> """{"eventId":"bad-time","eventTime":"not-a-time"}""",
      Topics.Bookings -> null,
      "other-topic" -> valid
    )
    val result = Parse.parseEvents(raw(rows)).collect()
    assertEquals(result.length, 1)
    assertEquals(result.head.getAs[String]("eventId"), "ok")
    assertEquals(result.head.getAs[Timestamp]("eventTime").toInstant, Instant.parse("2026-12-15T08:00:00Z"))
  }

  test("parse both branches in a streaming micro-batch") {
    val directory = Files.createTempDirectory("hotel-streaming-parse-")
    val inputFile = directory.resolve("events.json")
    val search = SearchEvent(
      "stream-search",
      Instant.parse("2026-12-15T08:00:00Z"),
      "user",
      "session",
      "Osaka",
      LocalDate.parse("2026-12-20"),
      2,
      1
    )
    val booking = BookingEvent(
      "stream-booking",
      search.eventTime,
      "user",
      "session",
      "Osaka",
      "hotel",
      2,
      BigDecimal("200"),
      "USD"
    )
    val rows = Seq(
      ujson.Obj("topic" -> Topics.Searches, "value" -> Json.toJson(search)),
      ujson.Obj("topic" -> Topics.Bookings, "value" -> Json.toJson(booking))
    )
    val inputSchema = StructType(
      Seq(
        StructField("topic", StringType),
        StructField("value", StringType)
      )
    )
    try {
      Files.write(inputFile, rows.map(_.toString).mkString("\n").getBytes(UTF_8))
      val input = spark.readStream
        .schema(inputSchema)
        .json(directory.toString)
        .select(col("topic"), col("value").cast(BinaryType).as("value"))
      val query = Parse
        .parseEvents(input)
        .writeStream
        .format("memory")
        .queryName("parsed_events_test")
        .trigger(Trigger.AvailableNow())
        .start()
      try {
        assert(query.awaitTermination(60000L), "streaming query did not terminate")
        val results = spark
          .table("parsed_events_test")
          .collect()
          .map(row => row.getAs[String]("eventId") -> row.getAs[String]("eventType"))
          .toMap
        assertEquals(results, Map("stream-search" -> "search", "stream-booking" -> "booking"))
      } finally query.stop()
    } finally {
      Files.deleteIfExists(inputFile)
      Files.deleteIfExists(directory)
    }

  }

  test("Kafka source can be parsed as a streaming DataFrame") {
    val kafka = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:19092")
      .option("subscribe", s"${Topics.Searches},${Topics.Bookings}")
      .option("startingOffsets", "earliest")
      .load()
    val parsed = Parse.parseEvents(kafka)
    assert(parsed.isStreaming)
    assertEquals(parsed.columns.toSeq, Seq("eventId", "eventTime", "eventType", "destination", "sessionId"))
  }
}
