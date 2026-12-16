package dev.hotelstream.integration

import java.time.Duration
import java.util.Properties
import java.util.concurrent.TimeUnit

import dev.hotelstream.common.{BookingEvent, Json, SearchEvent, Topics}
import dev.hotelstream.generator.{Config, Publisher}
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.lifecycle.Startable

import scala.jdk.CollectionConverters._
import scala.concurrent.duration._

class GeneratorKafkaSuite extends ContainerSuite {
  override type Containers = KafkaContainer
  override protected lazy val containers: Containers = Containers.kafka()
  override protected def allContainers: Seq[Startable] = Seq(containers)
  override def munitTimeout: scala.concurrent.duration.Duration = 10.minutes

  test("publisher sends valid events to Kafka") {
    withContainers { kafka =>
      Containers.createTopics(kafka)
      val summary = Publisher.run(Config(
        bootstrapServers = kafka.getBootstrapServers,
        eventsPerSec = 500,
        totalEvents = 500,
        seed = Some(1L)
      ))
      assertEquals(summary.sent, 500L)
      assertEquals(summary.failures, 0L)

      val properties = new Properties()
      properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers)
      properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
      properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
      properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
      val consumer = new KafkaConsumer[String, String](properties)
      try {
        val partitions = Seq(Topics.Searches, Topics.Bookings).map(new TopicPartition(_, 0))
        consumer.assign(partitions.asJava)
        consumer.seekToBeginning(partitions.asJava)
        val ends = consumer.endOffsets(partitions.asJava).asScala.toMap
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
        var count = 0L
        while (partitions.exists(p => consumer.position(p) < ends(p)) && System.nanoTime() < deadline) {
          consumer.poll(Duration.ofSeconds(1)).iterator().asScala.foreach { record =>
            record.topic() match {
              case Topics.Searches => Json.fromJson[SearchEvent](record.value())
              case Topics.Bookings => Json.fromJson[BookingEvent](record.value())
              case other => fail(s"Unexpected topic: $other")
            }
            count += 1
          }
        }
        assert(partitions.forall(p => consumer.position(p) >= ends(p)), "Timed out consuming Kafka records")
        assertEquals(count, summary.sent)
      } finally consumer.close()
    }
  }
}
