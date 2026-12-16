package dev.hotelstream.generator

import dev.hotelstream.common.{BookingEvent, SearchEvent}

final case class EventCounts(
    sent: Long = 0L,
    uniqueSearches: Long = 0L,
    uniqueBookings: Long = 0L,
    duplicates: Long = 0L
) {
  def add(generated: GeneratedEvent): EventCounts =
    if (generated.isDuplicate) copy(sent = sent + 1, duplicates = duplicates + 1)
    else
      generated.event match {
        case _: SearchEvent  => copy(sent = sent + 1, uniqueSearches = uniqueSearches + 1)
        case _: BookingEvent => copy(sent = sent + 1, uniqueBookings = uniqueBookings + 1)
      }
}
