package dev.hotelstream.generator

final case class Config(
    bootstrapServers: String = "localhost:19092",
    eventsPerSec: Int = 100,
    totalEvents: Long = 0L,
    seed: Option[Long] = None,
    bookingRatio: Double = 0.05,
    lateRatio: Double = 0.02,
    lateMaxSeconds: Int = 90,
    duplicateRatio: Double = 0.01
) {
  require(bootstrapServers.trim.nonEmpty, "BOOTSTRAP_SERVERS must not be empty")
  require(eventsPerSec > 0, "EVENTS_PER_SEC must be positive")
  require(totalEvents >= 0, "TOTAL_EVENTS must be non-negative")
  require(bookingRatio >= 0 && bookingRatio <= 1, "BOOKING_RATIO must be between 0 and 1")
  require(lateRatio >= 0 && lateRatio <= 1, "LATE_RATIO must be between 0 and 1")
  require(lateMaxSeconds >= 0, "LATE_MAX_SECONDS must be non-negative")
  require(duplicateRatio >= 0 && duplicateRatio <= 1, "DUPLICATE_RATIO must be between 0 and 1")
}

object Config {
  def fromEnv(env: Map[String, String] = sys.env): Config = Config(
    bootstrapServers = env.getOrElse("BOOTSTRAP_SERVERS", "localhost:19092"),
    eventsPerSec = env.get("EVENTS_PER_SEC").fold(100)(_.toInt),
    totalEvents = env.get("TOTAL_EVENTS").fold(0L)(_.toLong),
    seed = env.get("SEED").map(_.toLong),
    bookingRatio = env.get("BOOKING_RATIO").fold(0.05)(_.toDouble),
    lateRatio = env.get("LATE_RATIO").fold(0.02)(_.toDouble),
    lateMaxSeconds = env.get("LATE_MAX_SECONDS").fold(90)(_.toInt),
    duplicateRatio = env.get("DUPLICATE_RATIO").fold(0.01)(_.toDouble)
  )
}
