package dev.hotelstream.integration

import java.net.InetSocketAddress
import java.nio.file.{Files, Path}
import java.time.{Clock, Instant, LocalDate, ZoneOffset}
import java.util.Properties
import java.util.concurrent.TimeUnit

import dev.hotelstream.api.{CassandraStatsRepository, StatsRoutes, Summary}
import dev.hotelstream.common.{BookingEvent, Json, SearchEvent, Topics}
import dev.hotelstream.streaming.{Pipeline, StreamConfig}
import io.undertow.Undertow
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.Trigger
import org.testcontainers.cassandra.CassandraContainer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.lifecycle.Startable

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import upickle.default.read

class PipelineSuite extends ContainerSuite {
  override type Containers = (KafkaContainer, CassandraContainer)
  override protected lazy val containers: Containers = (Containers.kafka(), Containers.cassandra())
  override protected def allContainers: Seq[Startable] = Seq(containers._1, containers._2)
  override def munitTimeout: scala.concurrent.duration.Duration = 15.minutes

  private def deleteCheckpoint(path: Path): Unit = {
    val paths = Files.walk(path)
    try paths.iterator().asScala.toVector.sortBy(_.getNameCount).reverse.foreach(Files.delete)
    finally paths.close()
  }

  test("Kafka events flow through Spark and Cassandra to the HTTP summary") {
    withContainers { case (kafka, cassandra) =>
      Containers.createTopics(kafka)
      val session = Containers.session(cassandra)
      try {
        Containers.applySchema(session)
        val time = Instant.parse("2026-12-15T23:59:10Z")
        def search(id: String, destination: String): SearchEvent =
          SearchEvent(id, time, s"user-$id", s"session-$id", destination, LocalDate.parse("2026-12-20"), 1, 1)
        val bangkok = (1 to 4).map(i => search(s"bangkok-$i", "Bangkok"))
        val tokyo = (1 to 2).map(i => search(s"tokyo-$i", "Tokyo"))
        val booking = BookingEvent("booking-1", time, "user-1", "session-1", "Bangkok", "hotel", 1,
          BigDecimal(100), "USD")

        val properties = new Properties()
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers)
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
        properties.put(ProducerConfig.ACKS_CONFIG, "all")
        val producer = new KafkaProducer[String, String](properties)
        try {
          (bangkok ++ Seq(bangkok.head) ++ tokyo).foreach { event =>
            producer.send(new ProducerRecord[String, String](Topics.Searches, event.sessionId, Json.toJson(event)))
              .get(30, TimeUnit.SECONDS)
          }
          producer.send(new ProducerRecord[String, String](Topics.Bookings, booking.sessionId, Json.toJson(booking)))
            .get(30, TimeUnit.SECONDS)
        } finally producer.close()

        val checkpoint = Files.createTempDirectory("hotel-stream-integration-")
        try {
          val config = StreamConfig(
            bootstrapServers = kafka.getBootstrapServers,
            sparkMaster = "local[2]",
            cassandraHost = cassandra.getHost,
            cassandraPort = cassandra.getMappedPort(9042),
            checkpointDir = checkpoint.toString
          )
          val spark = SparkSession.builder()
            .appName("hotel-stream-integration")
            .master(config.sparkMaster)
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.cassandra.connection.host", config.cassandraHost)
            .config("spark.cassandra.connection.port", config.cassandraPort.toString)
            .getOrCreate()
          try {
            spark.sparkContext.setLogLevel("WARN")
            val query = Pipeline.start(spark, config, Trigger.AvailableNow())
            try assert(query.awaitTermination(TimeUnit.MINUTES.toMillis(5)), "Streaming query timed out")
            finally if (query.isActive) query.stop()
          } finally spark.stop()
        } finally deleteCheckpoint(checkpoint)

        val select = session.prepare(
          "SELECT searches, bookings, conversion_rate FROM hotel_stream.destination_stats_by_minute " +
            "WHERE destination = ? AND day = ? AND window_start = ?"
        )
        val day = LocalDate.parse("2026-12-15")
        val window = Instant.parse("2026-12-15T23:59:00Z")
        val bangkokRow = Option(session.execute(select.bind("Bangkok", day, window)).one())
          .getOrElse(fail("Missing Bangkok aggregate"))
        assertEquals(bangkokRow.getLong("searches"), 4L)
        assertEquals(bangkokRow.getLong("bookings"), 1L)
        assertEquals(bangkokRow.getDouble("conversion_rate"), 0.25)
        val tokyoRow = Option(session.execute(select.bind("Tokyo", day, window)).one())
          .getOrElse(fail("Missing Tokyo aggregate"))
        assertEquals(tokyoRow.getLong("searches"), 2L)
        assertEquals(tokyoRow.getLong("bookings"), 0L)

        val repo = new CassandraStatsRepository(Containers.config(cassandra))
        try {
          val app = new cask.Main {
            override val allRoutes: Seq[cask.Routes] =
              Seq(new StatsRoutes(repo, Clock.fixed(Instant.parse("2026-12-16T00:00:30Z"), ZoneOffset.UTC)))
          }
          val server = Undertow.builder().addHttpListener(0, "127.0.0.1").setHandler(app.defaultHandler).build()
          server.start()
          try {
            val port = server.getListenerInfo.get(0).getAddress.asInstanceOf[InetSocketAddress].getPort
            val response = requests.get(s"http://127.0.0.1:$port/destinations/Bangkok/summary?minutes=5")
            assertEquals(response.statusCode, 200)
            assertEquals(read[Summary](response.text()), Summary("Bangkok", 5, 4L, 1L, 0.25))
          } finally server.stop()
        } finally repo.close()
      } finally session.close()
    }
  }
}
