package dev.hotelstream.streaming

import dev.hotelstream.common.{BookingEvent, Json, SearchEvent, Topics}
import org.apache.spark.sql.Encoders
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.types.{DateType, DoubleType, LongType, TimestampType}

import java.sql.{Date, Timestamp}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.{Instant, LocalDate}

final case class TestEvent(
    eventId: String,
    eventTime: Timestamp,
    eventType: String,
    destination: String,
    sessionId: String
)

final case class TestRawEvent(topic: String, value: Array[Byte])

class AggregateSuite extends SparkSessionSuite {
  test("deduplicate, aggregate windows, and drop events older than the watermark") {
    implicit val sqlContext: org.apache.spark.sql.SQLContext = spark.sqlContext
    implicit val encoder: org.apache.spark.sql.Encoder[TestEvent] = Encoders.product[TestEvent]
    val input = MemoryStream[TestEvent]
    val output = Aggregate.destinationStats(input.toDF(), "2 minutes", "1 minute")
    assertEquals(
      output.columns.toSeq,
      Seq("destination", "day", "window_start", "searches", "bookings", "conversion_rate", "updated_at")
    )
    assertEquals(output.schema("day").dataType, DateType)
    assertEquals(output.schema("window_start").dataType, TimestampType)
    assertEquals(output.schema("searches").dataType, LongType)
    assertEquals(output.schema("bookings").dataType, LongType)
    assertEquals(output.schema("conversion_rate").dataType, DoubleType)
    assertEquals(output.schema("updated_at").dataType, TimestampType)

    def event(id: String, time: String, eventType: String, destination: String = "Bangkok"): TestEvent =
      TestEvent(id, Timestamp.from(Instant.parse(time)), eventType, destination, s"session-$id")

    val query = output.writeStream
      .format("memory")
      .queryName("destination_stats_test")
      .outputMode("update")
      .start()
    try {
      val first = event("s1", "2026-12-15T23:59:10Z", "search")
      input.addData(
        first,
        event("s2", "2026-12-15T23:59:20Z", "search"),
        event("s3", "2026-12-15T23:59:30Z", "search"),
        event("s4", "2026-12-15T23:59:40Z", "search"),
        event("b1", "2026-12-15T23:59:50Z", "booking"),
        first,
        event("s5", "2026-12-16T00:00:10Z", "search"),
        event("b2", "2026-12-16T00:00:10Z", "booking", "Tokyo")
      )
      query.processAllAvailable()

      def results = spark.table("destination_stats_test").collect().toSeq
      val initial = results
      assertEquals(initial.size, 3)
      val firstWindow = initial
        .find(row =>
          row.getAs[String]("destination") == "Bangkok" &&
            row.getAs[Timestamp]("window_start").toInstant == Instant.parse("2026-12-15T23:59:00Z")
        )
        .getOrElse(fail("missing Bangkok first window"))
      assertEquals(firstWindow.getAs[Date]("day").toLocalDate.toString, "2026-12-15")
      assertEquals(firstWindow.getAs[Long]("searches"), 4L)
      assertEquals(firstWindow.getAs[Long]("bookings"), 1L)
      assertEquals(firstWindow.getAs[Double]("conversion_rate"), 0.25)
      assert(firstWindow.getAs[Timestamp]("updated_at") != null)
      val secondWindow = initial
        .find(row =>
          row.getAs[String]("destination") == "Bangkok" &&
            row.getAs[Timestamp]("window_start").toInstant == Instant.parse("2026-12-16T00:00:00Z")
        )
        .getOrElse(fail("missing Bangkok second window"))
      assertEquals(secondWindow.getAs[Date]("day").toLocalDate.toString, "2026-12-16")
      assertEquals(secondWindow.getAs[Long]("searches"), 1L)
      val bookingOnly = initial.find(_.getAs[String]("destination") == "Tokyo").get
      assertEquals(bookingOnly.getAs[Long]("searches"), 0L)
      assertEquals(bookingOnly.getAs[Long]("bookings"), 1L)
      assertEquals(bookingOnly.getAs[Double]("conversion_rate"), 0.0)

      input.addData(first)
      query.processAllAvailable()
      assertEquals(results.size, initial.size)

      input.addData(event("s6", "2026-12-15T23:59:55Z", "search"))
      query.processAllAvailable()
      val updated = results
      assertEquals(updated.size, 4)
      val updatedFirst = updated.last
      assertEquals(
        updatedFirst.getAs[Timestamp]("window_start").toInstant,
        Instant.parse("2026-12-15T23:59:00Z")
      )
      assertEquals(updatedFirst.getAs[Long]("searches"), 5L)
      assertEquals(updatedFirst.getAs[Long]("bookings"), 1L)
      assertEquals(updatedFirst.getAs[Double]("conversion_rate"), 0.2)

      input.addData(event("advance", "2026-12-16T00:04:30Z", "search"))
      query.processAllAvailable()
      val afterAdvance = results
      assertEquals(afterAdvance.size, 5)
      input.addData(event("late", "2026-12-15T23:59:55Z", "search"))
      query.processAllAvailable()
      assertEquals(results, afterAdvance)
      assert(query.recentProgress.exists(_.stateOperators.exists(_.numRowsDroppedByWatermark > 0)))
    } finally query.stop()
  }

  test("parse both Kafka topics and aggregate in a single streaming query") {
    implicit val sqlContext: org.apache.spark.sql.SQLContext = spark.sqlContext
    implicit val encoder: org.apache.spark.sql.Encoder[TestRawEvent] = Encoders.product[TestRawEvent]
    val input = MemoryStream[TestRawEvent]
    val time = Instant.parse("2026-12-15T08:00:00Z")
    val search =
      SearchEvent("search", time, "user", "session", "Bangkok", LocalDate.parse("2026-12-20"), 1, 1)
    val booking =
      BookingEvent("booking", time, "user", "session", "Bangkok", "hotel", 1, BigDecimal(100), "USD")
    val query = Aggregate
      .destinationStats(Parse.parseEvents(input.toDF()), "2 minutes", "1 minute")
      .writeStream
      .format("memory")
      .queryName("parsed_destination_stats_test")
      .outputMode("update")
      .start()
    try {
      input.addData(
        TestRawEvent(Topics.Searches, Json.toJson(search).getBytes(UTF_8)),
        TestRawEvent(Topics.Bookings, Json.toJson(booking).getBytes(UTF_8))
      )
      query.processAllAvailable()
      val rows = spark.table("parsed_destination_stats_test").collect()
      assertEquals(rows.length, 1)
      assertEquals(rows.head.getAs[String]("destination"), "Bangkok")
      assertEquals(rows.head.getAs[Long]("searches"), 1L)
      assertEquals(rows.head.getAs[Long]("bookings"), 1L)
    } finally query.stop()
  }
}
