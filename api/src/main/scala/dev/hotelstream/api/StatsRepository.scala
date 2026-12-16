package dev.hotelstream.api

import java.net.InetSocketAddress
import java.time.{Instant, LocalDate, ZoneOffset}

import com.datastax.oss.driver.api.core.{CqlSession, DriverException}
import org.slf4j.LoggerFactory

import scala.jdk.CollectionConverters._

trait StatsRepository {
  def destinations(day: LocalDate): Seq[String]
  def stats(destination: String, from: Instant, to: Instant): Seq[StatRow]
  def healthy(): Boolean
}

private[api] trait StatsBackend extends AutoCloseable {
  def destinations(day: LocalDate): Seq[String]
  def stats(destination: String, day: LocalDate, from: Instant, to: Instant): Seq[StatRow]
  def healthy(): Boolean
}

final class CassandraStatsRepository private[api] (backend: StatsBackend)
    extends StatsRepository
    with AutoCloseable {
  def this(config: ApiConfig) = this(CassandraStatsRepository.connect(config))

  override def destinations(day: LocalDate): Seq[String] = backend.destinations(day)

  override def stats(destination: String, from: Instant, to: Instant): Seq[StatRow] = {
    if (!from.isBefore(to)) Seq.empty
    else {
      val firstDay = from.atZone(ZoneOffset.UTC).toLocalDate
      val lastDay = to.minusNanos(1).atZone(ZoneOffset.UTC).toLocalDate
      val rows = Seq.newBuilder[StatRow]
      var day = lastDay
      while (!day.isBefore(firstDay)) {
        rows ++= backend.stats(destination, day, from, to)
        day = day.minusDays(1)
      }
      rows.result().sortBy(row => Instant.parse(row.windowStart))(Ordering[Instant].reverse)
    }
  }

  override def healthy(): Boolean = backend.healthy()
  override def close(): Unit = backend.close()
}

object CassandraStatsRepository {
  private def connect(config: ApiConfig): StatsBackend = {
    val session = CqlSession
      .builder()
      .addContactPoint(new InetSocketAddress(config.cassandraHost, config.cassandraPort))
      .withLocalDatacenter(config.cassandraDc)
      .build()
    try new CassandraBackend(session, config.keyspace)
    catch {
      case e: Exception =>
        session.close()
        throw e
    }
  }

  private final class CassandraBackend(session: CqlSession, keyspace: String) extends StatsBackend {
    private val logger = LoggerFactory.getLogger(classOf[CassandraStatsRepository])
    private val destinationsStatement =
      session.prepare(s"SELECT destination FROM $keyspace.destinations_by_day WHERE day = ?")
    private val statsStatement = session.prepare(
      s"SELECT window_start, searches, bookings, conversion_rate FROM $keyspace.destination_stats_by_minute " +
        "WHERE destination = ? AND day = ? AND window_start >= ? AND window_start < ?"
    )
    private val healthStatement = session.prepare("SELECT now() FROM system.local")

    override def destinations(day: LocalDate): Seq[String] =
      session
        .execute(destinationsStatement.bind(day))
        .iterator()
        .asScala
        .map(_.getString("destination"))
        .toVector

    override def stats(destination: String, day: LocalDate, from: Instant, to: Instant): Seq[StatRow] =
      session
        .execute(statsStatement.bind(destination, day, from, to))
        .iterator()
        .asScala
        .map { row =>
          StatRow(
            row.getInstant("window_start").toString,
            row.getLong("searches"),
            row.getLong("bookings"),
            row.getDouble("conversion_rate")
          )
        }
        .toVector

    override def healthy(): Boolean =
      try {
        session.execute(healthStatement.bind())
        true
      } catch {
        case e: DriverException =>
          logger.warn("Cassandra health check failed", e)
          false
      }

    override def close(): Unit = session.close()
  }
}
