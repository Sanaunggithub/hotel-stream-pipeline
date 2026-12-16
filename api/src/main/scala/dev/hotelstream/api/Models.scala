package dev.hotelstream.api

import upickle.default.{ReadWriter, macroRW}

final case class StatRow(windowStart: String, searches: Long, bookings: Long, conversionRate: Double)
object StatRow {
  implicit val rw: ReadWriter[StatRow] = macroRW
}

final case class Summary(
    destination: String,
    minutes: Int,
    searches: Long,
    bookings: Long,
    conversionRate: Double
)
object Summary {
  implicit val rw: ReadWriter[Summary] = macroRW
}
