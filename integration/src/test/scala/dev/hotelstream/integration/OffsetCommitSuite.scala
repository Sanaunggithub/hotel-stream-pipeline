package dev.hotelstream.integration

import java.util.Properties
import java.util.concurrent.TimeUnit

import dev.hotelstream.common.Topics
import dev.hotelstream.streaming.OffsetCommitListener
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.Trigger
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.lifecycle.Startable

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

class OffsetCommitSuite extends ContainerSuite {
  override type Containers = KafkaContainer
  override protected lazy val containers: Containers = Containers.kafka()
  override protected def allContainers: Seq[Startable] = Seq(containers)
  override def munitTimeout: scala.concurrent.duration.Duration = 10.minutes

  test("Spark progress commits Kafka end offsets for monitoring") {
    withContainers { kafka =>
      Containers.createTopics(kafka)
      val properties = new Properties()
      properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers)
      properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
      properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
      val producer = new KafkaProducer[String, String](properties)
      try {
        Seq(Topics.Searches, Topics.Bookings).foreach { topic =>
          producer.send(new ProducerRecord[String, String](topic, 0, "key", "value"))
            .get(30, TimeUnit.SECONDS)
        }
      } finally producer.close()

      val spark = SparkSession.builder().appName("offset-commit-test").master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
      val listener = new OffsetCommitListener(kafka.getBootstrapServers)
      try {
        spark.sparkContext.setLogLevel("WARN")
        spark.streams.addListener(listener)
        val query = spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", kafka.getBootstrapServers)
          .option("subscribe", s"${Topics.Searches},${Topics.Bookings}")
          .option("startingOffsets", "earliest")
          .load()
          .writeStream.format("memory")
          .queryName("offset_commit_test")
          .trigger(Trigger.AvailableNow())
          .start()
        try assert(query.awaitTermination(TimeUnit.MINUTES.toMillis(5)), "Streaming query timed out")
        finally if (query.isActive) query.stop()
      } finally {
        try spark.stop()
        finally listener.close()
      }

      val adminProperties = new Properties()
      adminProperties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers)
      val admin = AdminClient.create(adminProperties)
      try {
        val offsets = admin.listConsumerGroupOffsets("hotel-streaming")
          .partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS).asScala
        Seq(Topics.Searches, Topics.Bookings).foreach { topic =>
          val partition = new TopicPartition(topic, 0)
          assertEquals(offsets.get(partition).map(_.offset()), Some(1L))
        }
      } finally admin.close()
    }
  }
}
