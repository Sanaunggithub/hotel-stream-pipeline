package dev.hotelstream.common

import java.time.{Instant, LocalDate}

class EventJsonSuite extends munit.FunSuite {
  private val eventTime = Instant.parse("2026-12-15T08:00:00.123Z")

  test("SearchEvent round trips") {
    val event = SearchEvent(
      "search-1",
      eventTime,
      "user-1",
      "session-1",
      "Tokyo",
      LocalDate.parse("2026-12-20"),
      3,
      2
    )

    assertEquals(Json.fromJson[SearchEvent](Json.toJson(event)), event)
  }

  test("BookingEvent round trips") {
    val event = BookingEvent(
      "booking-1",
      eventTime,
      "user-1",
      "session-1",
      "Tokyo",
      "hotel-1",
      3,
      BigDecimal("1234567890.1234567890123456789"),
      "USD"
    )

    val encoded = Json.toJson(event)
    assert(encoded.contains("\"totalPrice\":1234567890.1234567890123456789"))
    assertEquals(Json.fromJson[BookingEvent](encoded), event)
  }

  test("SearchEvent JSON contract") {
    val json =
      """{"eventId":"search-1","eventTime":"2026-12-15T08:00:00.123Z","userId":"user-1","sessionId":"session-1","destination":"Tokyo","checkIn":"2026-12-20","nights":3,"guests":2}"""
    val expected = SearchEvent(
      "search-1",
      eventTime,
      "user-1",
      "session-1",
      "Tokyo",
      LocalDate.parse("2026-12-20"),
      3,
      2
    )

    assertEquals(Json.fromJson[SearchEvent](json), expected)
  }

  test("BookingEvent JSON contract") {
    val json =
      """{"eventId":"booking-1","eventTime":"2026-12-15T08:00:00.123Z","userId":"user-1","sessionId":"session-1","destination":"Tokyo","hotelId":"hotel-1","nights":3,"totalPrice":499.95,"currency":"USD"}"""
    val expected = BookingEvent(
      "booking-1",
      eventTime,
      "user-1",
      "session-1",
      "Tokyo",
      "hotel-1",
      3,
      BigDecimal("499.95"),
      "USD"
    )

    assertEquals(Json.fromJson[BookingEvent](json), expected)
  }

  test("encoded events have no type field and use UTC event time strings") {
    val search = Json.toJson(
      SearchEvent(
        "search-1",
        eventTime,
        "user-1",
        "session-1",
        "Tokyo",
        LocalDate.parse("2026-12-20"),
        3,
        2
      )
    )
    val booking = Json.toJson(
      BookingEvent(
        "booking-1",
        eventTime,
        "user-1",
        "session-1",
        "Tokyo",
        "hotel-1",
        3,
        BigDecimal("499.95"),
        "USD"
      )
    )

    Seq(search, booking).foreach { encoded =>
      val value = ujson.read(encoded)
      assert(!value.obj.contains("$type"))
      assert(value("eventTime").isInstanceOf[ujson.Str])
      assert(value("eventTime").str.endsWith("Z"))
    }
  }
}
