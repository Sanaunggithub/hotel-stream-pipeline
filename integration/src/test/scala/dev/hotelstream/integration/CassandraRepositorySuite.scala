package dev.hotelstream.integration

import java.time.{Instant, LocalDate}

import dev.hotelstream.api.{CassandraStatsRepository, StatRow}
import org.testcontainers.cassandra.CassandraContainer
import org.testcontainers.lifecycle.Startable

import scala.concurrent.duration._

class CassandraRepositorySuite extends ContainerSuite {
  override type Containers = CassandraContainer
  override protected lazy val containers: Containers = Containers.cassandra()
  override protected def allContainers: Seq[Startable] = Seq(containers)
  override def munitTimeout: scala.concurrent.duration.Duration = 10.minutes

  test("repository reads destination rows across UTC day partitions") {
    withContainers { cassandra =>
      val session = Containers.session(cassandra)
      try {
        Containers.applySchema(session)
        val insertStats = session.prepare(
          "INSERT INTO hotel_stream.destination_stats_by_minute " +
            "(destination, day, window_start, searches, bookings, conversion_rate) VALUES (?, ?, ?, ?, ?, ?)"
        )
        val insertDestination = session.prepare(
          "INSERT INTO hotel_stream.destinations_by_day (day, destination) VALUES (?, ?)"
        )
        val before = LocalDate.parse("2026-12-15")
        val after = before.plusDays(1)
        session.execute(insertStats.bind("Bangkok", before, Instant.parse("2026-12-15T23:59:00Z"),
          Long.box(4), Long.box(1), Double.box(0.25)))
        session.execute(insertStats.bind("Bangkok", after, Instant.parse("2026-12-16T00:00:00Z"),
          Long.box(2), Long.box(1), Double.box(0.5)))
        Seq(before, after).foreach(day => session.execute(insertDestination.bind(day, "Bangkok")))

        val repo = new CassandraStatsRepository(Containers.config(cassandra))
        try {
          assertEquals(
            repo.stats("Bangkok", Instant.parse("2026-12-15T23:58:00Z"), Instant.parse("2026-12-16T00:01:00Z")),
            Seq(StatRow("2026-12-16T00:00:00Z", 2, 1, 0.5), StatRow("2026-12-15T23:59:00Z", 4, 1, 0.25))
          )
          assertEquals(repo.destinations(before), Seq("Bangkok"))
          assertEquals(repo.destinations(after), Seq("Bangkok"))
        } finally repo.close()
      } finally session.close()
    }
  }
}
