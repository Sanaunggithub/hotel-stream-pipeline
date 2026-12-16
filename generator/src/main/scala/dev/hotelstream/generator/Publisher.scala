package dev.hotelstream.generator

import dev.hotelstream.common.{BookingEvent, HotelEvent, Json, SearchEvent, Topics}
import org.apache.kafka.clients.producer.{
  Callback,
  KafkaProducer,
  ProducerConfig,
  ProducerRecord,
  RecordMetadata
}
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory

import java.time.Instant
import java.util.Properties
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.util.Random

final case class Summary(
    sent: Long,
    uniqueSearches: Long,
    uniqueBookings: Long,
    duplicates: Long,
    failures: Long
)

object Publisher {
  private val logger = LoggerFactory.getLogger(getClass)

  private[generator] def record(event: HotelEvent): ProducerRecord[String, String] = {
    val (topic, value) = event match {
      case search: SearchEvent   => (Topics.Searches, Json.toJson(search))
      case booking: BookingEvent => (Topics.Bookings, Json.toJson(booking))
    }
    new ProducerRecord[String, String](topic, event.sessionId, value)
  }

  def run(config: Config): Summary = {
    val properties = new Properties()
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers)
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    properties.put(ProducerConfig.ACKS_CONFIG, "all")
    properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    properties.put(ProducerConfig.LINGER_MS_CONFIG, "10")
    properties.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")

    val producer = new KafkaProducer[String, String](properties)
    val random = config.seed.fold(new Random())(new Random(_))
    val factory = new EventFactory(config, random)
    val running = new AtomicBoolean(true)
    val failures = new AtomicLong()
    val lock = new Object
    var closed = false
    var counts = EventCounts()

    def closeProducer(): Unit = lock.synchronized {
      if (!closed) {
        closed = true
        try producer.flush()
        finally {
          try producer.close()
          finally
            logger.info(
              s"Final summary: sent=${counts.sent} uniqueSearches=${counts.uniqueSearches} uniqueBookings=${counts.uniqueBookings} duplicates=${counts.duplicates} failures=${failures.get()}"
            )
          System.out.println(
            s"SUMMARY sent=${counts.sent} uniqueSearches=${counts.uniqueSearches} uniqueBookings=${counts.uniqueBookings} duplicates=${counts.duplicates} failures=${failures.get()}"
          )
        }
      }
    }

    val shutdownHook = new Thread(
      () => {
        running.set(false)
        closeProducer()
      },
      "generator-shutdown"
    )
    Runtime.getRuntime.addShutdownHook(shutdownHook)

    val callback = new Callback {
      override def onCompletion(metadata: RecordMetadata, exception: Exception): Unit =
        if (exception != null) {
          failures.incrementAndGet()
          logger.error("Kafka send failed", exception)
        }
    }

    val tickNanos = TimeUnit.SECONDS.toNanos(1)
    val reportNanos = TimeUnit.SECONDS.toNanos(5)
    var lastReport = System.nanoTime()
    var lastReportTotal = 0L
    try {
      while (running.get() && (config.totalEvents == 0 || counts.sent < config.totalEvents)) {
        val tickStart = System.nanoTime()
        var tickCount = 0
        while (
          running.get() && tickCount < config.eventsPerSec &&
          (config.totalEvents == 0 || counts.sent < config.totalEvents)
        ) {
          lock.synchronized {
            if (running.get() && !closed) {
              val generated = factory.next(Instant.now())
              val message = record(generated.event)
              counts = counts.add(generated)
              try producer.send(message, callback)
              catch {
                case error: RuntimeException =>
                  failures.incrementAndGet()
                  logger.error("Kafka send failed synchronously", error)
                  throw error
              }
              tickCount += 1
            }
          }
          val now = System.nanoTime()
          val elapsed = now - lastReport
          if (elapsed >= reportNanos) {
            val rate = (counts.sent - lastReportTotal).toDouble * TimeUnit.SECONDS.toNanos(1) / elapsed
            logger.info(f"Sent/sec=$rate%.2f failures=${failures.get()}")
            lastReport = now
            lastReportTotal = counts.sent
          }
        }
        val remaining = tickNanos - (System.nanoTime() - tickStart)
        if (running.get() && (config.totalEvents == 0 || counts.sent < config.totalEvents) && remaining > 0)
          TimeUnit.NANOSECONDS.sleep(remaining)
      }
    } finally {
      running.set(false)
      try closeProducer()
      finally {
        try Runtime.getRuntime.removeShutdownHook(shutdownHook)
        catch {
          case _: IllegalStateException => logger.debug("JVM shutdown already in progress")
        }
      }
    }
    Summary(counts.sent, counts.uniqueSearches, counts.uniqueBookings, counts.duplicates, failures.get())
  }
}
