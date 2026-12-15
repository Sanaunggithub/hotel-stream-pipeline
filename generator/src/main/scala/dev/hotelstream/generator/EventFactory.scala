package dev.hotelstream.generator

import dev.hotelstream.common.{BookingEvent, HotelEvent, SearchEvent}

import java.time.{Instant, ZoneOffset}
import java.util.UUID
import scala.util.Random

final case class GeneratedEvent(event: HotelEvent, isDuplicate: Boolean)

final class EventFactory(config: Config, random: Random) {
  private val destinations = Vector(
    "Bangkok" -> 18,
    "Tokyo" -> 15,
    "Singapore" -> 12,
    "Bali" -> 11,
    "Seoul" -> 10,
    "Phuket" -> 9,
    "Chiang Mai" -> 8,
    "Hong Kong" -> 7,
    "Osaka" -> 6,
    "Kuala Lumpur" -> 4
  )
  private val totalWeight = destinations.map(_._2).sum
  private val maxRecentSearches = 256
  private var recentSearches = Vector.empty[SearchEvent]
  private var previous: Option[HotelEvent] = None

  def next(now: Instant): GeneratedEvent = {
    if (previous.nonEmpty && random.nextDouble() < config.duplicateRatio) {
      GeneratedEvent(previous.get, isDuplicate = true)
    } else {
      val eventTime =
        if (random.nextDouble() < config.lateRatio && config.lateMaxSeconds > 0)
          now.minusSeconds(random.nextLong(config.lateMaxSeconds.toLong) + 1)
        else now
      val event =
        if (random.nextDouble() < config.bookingRatio && recentSearches.nonEmpty)
          booking(eventTime)
        else search(eventTime)
      previous = Some(event)
      GeneratedEvent(event, isDuplicate = false)
    }
  }

  private def uuid(): String = {
    val most = (random.nextLong() & 0xffffffffffff0fffL) | 0x0000000000004000L
    val least = (random.nextLong() & 0x3fffffffffffffffL) | 0x8000000000000000L
    new UUID(most, least).toString
  }

  private def search(eventTime: Instant): SearchEvent = {
    val selectedWeight = random.nextInt(totalWeight)
    var cumulative = 0
    val destination = destinations
      .find { case (_, weight) =>
        cumulative += weight
        selectedWeight < cumulative
      }
      .get
      ._1
    val event = SearchEvent(
      eventId = uuid(),
      eventTime = eventTime,
      userId = uuid(),
      sessionId = uuid(),
      destination = destination,
      checkIn = eventTime.atZone(ZoneOffset.UTC).toLocalDate.plusDays(random.nextInt(90) + 1L),
      nights = random.nextInt(7) + 1,
      guests = random.nextInt(4) + 1
    )
    recentSearches = (recentSearches :+ event).takeRight(maxRecentSearches)
    event
  }

  private def booking(eventTime: Instant): BookingEvent = {
    val search = recentSearches(random.nextInt(recentSearches.size))
    BookingEvent(
      eventId = uuid(),
      eventTime = eventTime,
      userId = search.userId,
      sessionId = search.sessionId,
      destination = search.destination,
      hotelId = s"hotel-${random.nextInt(1000) + 1}",
      nights = search.nights,
      totalPrice = BigDecimal((random.nextInt(25000) + 5000) * search.nights, 2),
      currency = "USD"
    )
  }
}
