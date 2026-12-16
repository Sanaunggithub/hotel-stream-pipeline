package dev.hotelstream.api

import java.time.{Clock, LocalDate, ZoneOffset}
import java.time.format.DateTimeParseException

import upickle.default.write

final class StatsRoutes(repo: StatsRepository, clock: Clock) extends cask.Routes {
  private def json(body: String, status: Int = 200): cask.Response[String] =
    cask.Response(body, statusCode = status, headers = Seq("Content-Type" -> "application/json"))

  private def error(message: String): cask.Response[String] =
    json(write(ujson.Obj("error" -> message)), 400)

  private def withMinutes(minutes: String)(f: Int => cask.Response[String]): cask.Response[String] =
    minutes.toIntOption.filter(n => n >= 1 && n <= 1440) match {
      case Some(value) => f(value)
      case None        => error("minutes must be an integer between 1 and 1440")
    }

  private def rows(destination: String, minutes: Int): Seq[StatRow] = {
    val to = clock.instant()
    repo.stats(destination, to.minusSeconds(minutes.toLong * 60), to)
  }

  @measured("/health")
  @cask.get("/health")
  def health(): cask.Response[String] =
    if (repo.healthy()) json("""{"status":"ok"}""")
    else json("""{"status":"unavailable"}""", 503)

  @measured("/destinations")
  @cask.get("/destinations")
  def destinations(day: Option[String] = None): cask.Response[String] = {
    val invalidDay = error("day must be a valid date in YYYY-MM-DD format")
    val parsed = day match {
      case None => Right(LocalDate.now(clock.withZone(ZoneOffset.UTC)))
      case Some(value) if value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}") =>
        try Right(LocalDate.parse(value))
        catch { case _: DateTimeParseException => Left(invalidDay) }
      case Some(_) => Left(invalidDay)
    }
    parsed.fold(identity, date => json(write(repo.destinations(date))))
  }

  @measured("/destinations/:destination/stats")
  @cask.get("/destinations/:destination/stats")
  def stats(destination: String, minutes: String = "60"): cask.Response[String] =
    withMinutes(minutes)(value => json(write(rows(destination, value))))

  @measured("/destinations/:destination/summary")
  @cask.get("/destinations/:destination/summary")
  def summary(destination: String, minutes: String = "60"): cask.Response[String] =
    withMinutes(minutes) { value =>
      val data = rows(destination, value)
      val searches = data.iterator.map(_.searches).sum
      val bookings = data.iterator.map(_.bookings).sum
      val rate = if (searches == 0) 0.0 else bookings.toDouble / searches
      json(write(Summary(destination, value, searches, bookings, rate)))
    }

  @cask.get("/metrics") 
  def metrics(): cask.Response[String] =
    cask.Response(Metrics.scrape(), headers = Seq("Content-Type" -> "text/plain; version=0.0.4"))

  initialize()
}
