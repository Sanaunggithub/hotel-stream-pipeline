package dev.hotelstream.generator

import dev.hotelstream.common.{BookingEvent, Json, SearchEvent, Topics}

import java.time.Instant
import scala.util.Random

class EventFactorySuite extends munit.FunSuite {
  private val now = Instant.parse("2026-12-15T08:00:00Z")

  test("same seed and time produce identical events") {
    val config = Config()
    val first = new EventFactory(config, new Random(42L))
    val second = new EventFactory(config, new Random(42L))
    (0 until 1000).foreach { i =>
      val time = now.plusSeconds(i.toLong)
      assertEquals(first.next(time), second.next(time))
    }
  }

  test("booking share is close to configured ratio and bookings reuse recent searches") {
    val config = Config(bookingRatio = 0.2, duplicateRatio = 0.0)
    val factory = new EventFactory(config, new Random(123L))
    var searches = Vector.empty[SearchEvent]
    var bookings = 0
    (0 until 10000).foreach { _ =>
      factory.next(now).event match {
        case search: SearchEvent   => searches = (searches :+ search).takeRight(256)
        case booking: BookingEvent =>
          bookings += 1
          assert(
            searches.exists(s =>
              s.sessionId == booking.sessionId && s.userId == booking.userId &&
                s.destination == booking.destination && s.nights == booking.nights
            )
          )
      }
    }
    assert(math.abs(bookings.toDouble / 10000 - config.bookingRatio) < 0.015)
  }

  test("late events stay within the configured interval") {
    val config = Config(lateRatio = 1.0, lateMaxSeconds = 90, duplicateRatio = 0.0)
    val factory = new EventFactory(config, new Random(12L))
    val ages = (0 until 10000).map { _ =>
      val event = factory.next(now).event
      assert(!event.eventTime.isAfter(now))
      val age = java.time.Duration.between(event.eventTime, now).getSeconds
      assert(age >= 1 && age <= config.lateMaxSeconds)
      age
    }
    assert(ages.contains(1L))
    assert(ages.contains(90L))
  }

  test("duplicates exactly match the previous event") {
    val factory = new EventFactory(Config(duplicateRatio = 0.4), new Random(456L))
    var previous = factory.next(now).event
    var duplicates = 0
    (1 until 10000).foreach { i =>
      val generated = factory.next(now.plusSeconds(i.toLong))
      if (generated.isDuplicate) {
        duplicates += 1
        assertEquals(generated.event, previous)
        assertEquals(generated.event.eventId, previous.eventId)
      } else {
        assertNotEquals(generated.event.eventId, previous.eventId)
      }
      previous = generated.event
    }
    assert(math.abs(duplicates.toDouble / 9999 - 0.4) < 0.02)
  }

  test("event counts distinguish unique events from re-emitted duplicates") {
    val factory = new EventFactory(Config(bookingRatio = 1.0, duplicateRatio = 0.5), new Random(91L))
    val generated = (0 until 200).map(_ => factory.next(now))
    val counts = generated.foldLeft(EventCounts())(_.add(_))
    val unique = generated.filterNot(_.isDuplicate)
    assertEquals(counts.sent, 200L)
    assertEquals(counts.duplicates, generated.count(_.isDuplicate).toLong)
    assertEquals(counts.uniqueSearches, unique.count(_.event.isInstanceOf[SearchEvent]).toLong)
    assertEquals(counts.uniqueBookings, unique.count(_.event.isInstanceOf[BookingEvent]).toLong)
    assertEquals(counts.uniqueSearches + counts.uniqueBookings + counts.duplicates, counts.sent)
  }

  test("zero late maximum and extreme booking and duplicate ratios work") {
    val factory = new EventFactory(
      Config(bookingRatio = 1.0, lateRatio = 1.0, lateMaxSeconds = 0, duplicateRatio = 0.0),
      new Random(1L)
    )
    assert(factory.next(now).event.isInstanceOf[SearchEvent])
    val booking = factory.next(now).event
    assert(booking.isInstanceOf[BookingEvent])
    assertEquals(booking.eventTime, now)
    val duplicates = new EventFactory(Config(duplicateRatio = 1.0), new Random(1L))
    val first = duplicates.next(now)
    assert(!first.isDuplicate)
    assertEquals(duplicates.next(now.plusSeconds(1)), GeneratedEvent(first.event, isDuplicate = true))
  }

  test("records use the session key, correct topic and common JSON format") {
    val factory = new EventFactory(Config(bookingRatio = 1.0, duplicateRatio = 0.0), new Random(9L))
    val search = factory.next(now).event match {
      case event: SearchEvent => event
      case other              => fail(s"Expected search, got $other")
    }
    val booking = factory.next(now).event match {
      case event: BookingEvent => event
      case other               => fail(s"Expected booking, got $other")
    }
    val searchRecord = Main.record(search)
    val bookingRecord = Main.record(booking)
    assertEquals(searchRecord.topic(), Topics.Searches)
    assertEquals(searchRecord.key(), search.sessionId)
    assertEquals(Json.fromJson[SearchEvent](searchRecord.value()), search)
    assertEquals(bookingRecord.topic(), Topics.Bookings)
    assertEquals(bookingRecord.key(), booking.sessionId)
    assertEquals(Json.fromJson[BookingEvent](bookingRecord.value()), booking)
  }
}
