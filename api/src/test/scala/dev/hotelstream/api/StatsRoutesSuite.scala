package dev.hotelstream.api

import java.net.InetSocketAddress
import java.time.{Clock, Instant, LocalDate, ZoneId}

import io.undertow.Undertow
import scala.collection.mutable.ArrayBuffer
import upickle.default.read

class StatsRoutesSuite extends munit.FunSuite {
  private val now = Instant.parse("2025-01-02T00:30:00Z")
  private val clock = Clock.fixed(now, ZoneId.of("America/Los_Angeles"))

  private final class FakeBackend extends StatsBackend {
    @volatile var available = true
    @volatile var requestedDay: Option[LocalDate] = None
    val calls: ArrayBuffer[(String, LocalDate, Instant, Instant)] = ArrayBuffer.empty
    val data: Map[LocalDate, Seq[StatRow]] = Map(
      LocalDate.parse("2025-01-01") -> Seq(
        StatRow("2025-01-01T23:45:00Z", 10, 2, 0.2),
        StatRow("2025-01-01T23:29:00Z", 100, 100, 1.0)
      ),
      LocalDate.parse("2025-01-02") -> Seq(
        StatRow("2025-01-02T00:15:00Z", 30, 8, 8.0 / 30),
        StatRow("2025-01-02T00:30:00Z", 100, 100, 1.0)
      )
    )
    override def destinations(day: LocalDate): Seq[String] = {
      requestedDay = Some(day)
      Seq("Paris", "Tokyo")
    }
    override def stats(destination: String, day: LocalDate, from: Instant, to: Instant): Seq[StatRow] = {
      calls.synchronized { calls += ((destination, day, from, to)) }
      val candidates =
        if (destination == "Zero" && day == LocalDate.parse("2025-01-02"))
          Seq(StatRow("2025-01-02T00:29:30Z", 0, 2, 0.0))
        else if (destination == "Zero") Seq.empty
        else data.getOrElse(day, Seq.empty)
      candidates.filter { row =>
        val instant = Instant.parse(row.windowStart)
        !instant.isBefore(from) && instant.isBefore(to)
      }
    }
    override def healthy(): Boolean = available
    override def close(): Unit = ()
  }

  private final class FakeStatsRepository(backend: FakeBackend) extends StatsRepository with AutoCloseable {
    private val partitioned = new CassandraStatsRepository(backend)
    override def destinations(day: LocalDate): Seq[String] = partitioned.destinations(day)
    override def stats(destination: String, from: Instant, to: Instant): Seq[StatRow] =
      partitioned.stats(destination, from, to)
    override def healthy(): Boolean = partitioned.healthy()
    override def close(): Unit = partitioned.close()
  }

  private val backend = new FakeBackend
  private val repo = new FakeStatsRepository(backend)
  private val app = new cask.Main {
    override val allRoutes: Seq[cask.Routes] = Seq(new StatsRoutes(repo, clock))
  }
  private var server: Undertow = _
  private var baseUrl: String = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    server = Undertow.builder().addHttpListener(0, "127.0.0.1").setHandler(app.defaultHandler).build()
    server.start()
    val port = server.getListenerInfo.get(0).getAddress.asInstanceOf[InetSocketAddress].getPort
    baseUrl = s"http://127.0.0.1:$port"
  }

  override def afterAll(): Unit =
    try {
      if (server != null) server.stop()
      repo.close()
    } finally super.afterAll()

  private def get(path: String): requests.Response =
    requests.get(baseUrl + path, check = false)

  test("health reports availability") {
    backend.available = true
    val ok = get("/health")
    assertEquals(ok.statusCode, 200)
    assertEquals(ujson.read(ok.text())("status").str, "ok")
    backend.available = false
    val unavailable = get("/health")
    assertEquals(unavailable.statusCode, 503)
    assertEquals(ujson.read(unavailable.text())("status").str, "unavailable")
    backend.available = true
  }

  test("destinations uses UTC today or a supplied day") {
    val response = get("/destinations")
    assertEquals(response.statusCode, 200)
    assertEquals(read[Seq[String]](response.text()), Seq("Paris", "Tokyo"))
    assertEquals(backend.requestedDay, Some(LocalDate.parse("2025-01-02")))
    assertEquals(get("/destinations?day=2024-12-30").statusCode, 200)
    assertEquals(backend.requestedDay, Some(LocalDate.parse("2024-12-30")))
    Seq("2025-02-30", "2025-1-02", "%2B10000-01-01").foreach { day =>
      val invalid = get(s"/destinations?day=$day")
      assertEquals(invalid.statusCode, 400)
      assert(ujson.read(invalid.text())("error").str.nonEmpty)
    }
  }

  test("stats queries both UTC partitions for a midnight crossing and orders rows newest first") {
    backend.calls.synchronized { backend.calls.clear() }
    val response = get("/destinations/Paris/stats")
    assertEquals(response.statusCode, 200)
    assertEquals(
      read[Seq[StatRow]](response.text()).map(_.windowStart),
      Seq("2025-01-02T00:15:00Z", "2025-01-01T23:45:00Z")
    )
    assertEquals(
      backend.calls.synchronized { backend.calls.toVector },
      Vector(
        ("Paris", LocalDate.parse("2025-01-02"), Instant.parse("2025-01-01T23:30:00Z"), now),
        ("Paris", LocalDate.parse("2025-01-01"), Instant.parse("2025-01-01T23:30:00Z"), now)
      )
    )
  }

  test("summary computes a weighted conversion rate and handles empty data") {
    val result = get("/destinations/Paris/summary?minutes=60")
    assertEquals(result.statusCode, 200)
    assertEquals(read[Summary](result.text()), Summary("Paris", 60, 40, 10, 0.25))
    val empty = get("/destinations/Paris/summary?minutes=1")
    assertEquals(read[Summary](empty.text()), Summary("Paris", 1, 0, 0, 0.0))
    val noSearches = get("/destinations/Zero/summary?minutes=1")
    assertEquals(read[Summary](noSearches.text()), Summary("Zero", 1, 0, 2, 0.0))
  }

  test("minutes validation is consistent for both endpoints") {
    for {
      endpoint <- Seq("stats", "summary")
      minutes <- Seq("0", "-1", "1441", "bad", "999999999999999")
    } {
      val response = get(s"/destinations/Paris/$endpoint?minutes=$minutes")
      assertEquals(response.statusCode, 400)
      assert(ujson.read(response.text())("error").str.nonEmpty)
    }
    for (minutes <- Seq(1, 1440)) {
      assertEquals(get(s"/destinations/Paris/stats?minutes=$minutes").statusCode, 200)
      assertEquals(get(s"/destinations/Paris/summary?minutes=$minutes").statusCode, 200)
    }
  }

  test("Prometheus metrics record requests using route templates") {
    val statsRoute = """route="/destinations/:destination/stats""""
    val summaryRoute = """route="/destinations/:destination/summary""""
    val method = """method="GET""""
    val success = """status="200""""

    def samples(body: String, name: String, labels: String*): Vector[String] =
      body.linesIterator.filter(line => line.startsWith(name + "{") && labels.forall(line.contains)).toVector

    def count(body: String, route: String): Double =
      samples(body, "http_requests_total", route, method, success).headOption
        .map(_.split(" ").last.toDouble)
        .getOrElse(0.0)

    val before = get("/metrics").text()
    val statsBefore = count(before, statsRoute)
    val summaryBefore = count(before, summaryRoute)
    assertEquals(get("/destinations/MetricsParis/stats").statusCode, 200)
    assertEquals(get("/destinations/MetricsTokyo/summary").statusCode, 200)

    val deadline = System.nanoTime() + 3000000000L
    var response = get("/metrics")
    while (
      (count(response.text(), statsRoute) < statsBefore + 1 ||
        count(response.text(), summaryRoute) < summaryBefore + 1) && System.nanoTime() < deadline
    ) {
      Thread.sleep(10)
      response = get("/metrics")
    }

    val body = response.text()
    assertEquals(response.statusCode, 200)
    assertEquals(count(body, statsRoute), statsBefore + 1)
    assertEquals(count(body, summaryRoute), summaryBefore + 1)
    assert(samples(body, "http_request_duration_seconds_count", statsRoute, method).nonEmpty)
    assert(body.contains("jvm_memory"))
    assert(!body.contains("MetricsParis"))
    assert(!body.contains("MetricsTokyo"))
    assert(!body.contains("""route="/metrics""""))
  }

  test("exclusive midnight endpoint does not query the following partition") {
    backend.calls.synchronized { backend.calls.clear() }
    repo.stats("Paris", Instant.parse("2025-01-01T23:00:00Z"), Instant.parse("2025-01-02T00:00:00Z"))
    assertEquals(
      backend.calls.synchronized { backend.calls.map(_._2).toVector },
      Vector(LocalDate.parse("2025-01-01"))
    )
    backend.calls.synchronized { backend.calls.clear() }
    assertEquals(repo.stats("Paris", now, now), Seq.empty)
    assertEquals(backend.calls.synchronized { backend.calls.size }, 0)
  }

  test("configuration defaults, overrides, and invalid inputs") {
    assertEquals(ApiConfig.fromEnv(Map.empty), ApiConfig())
    assertEquals(
      ApiConfig.fromEnv(
        Map(
          "PORT" -> "8081",
          "CASSANDRA_HOST" -> "cassandra",
          "CASSANDRA_PORT" -> "9142",
          "CASSANDRA_DC" -> "dc2",
          "KEYSPACE" -> "other_space"
        )
      ),
      ApiConfig(8081, "cassandra", 9142, "dc2", "other_space")
    )
    Seq(
      Map("PORT" -> "0"),
      Map("PORT" -> "bad"),
      Map("CASSANDRA_PORT" -> "65536"),
      Map("CASSANDRA_HOST" -> " "),
      Map("CASSANDRA_DC" -> ""),
      Map("KEYSPACE" -> "bad; DROP KEYSPACE hotel_stream")
    ).foreach(env => intercept[IllegalArgumentException](ApiConfig.fromEnv(env)))
  }
}
