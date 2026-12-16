package dev.hotelstream.integration

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.Properties
import java.util.concurrent.TimeUnit

import com.datastax.oss.driver.api.core.CqlSession
import dev.hotelstream.api.ApiConfig
import dev.hotelstream.common.Topics
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig, NewTopic}
import org.testcontainers.cassandra.CassandraContainer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName

import scala.jdk.CollectionConverters._

object Containers {
  def kafka(): KafkaContainer = new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))

  def cassandra(): CassandraContainer =
    new CassandraContainer(DockerImageName.parse("cassandra:4.1"))
      .withEnv("MAX_HEAP_SIZE", "512M")
      .withEnv("HEAP_NEWSIZE", "128M")

  def createTopics(kafka: KafkaContainer): Unit = {
    val properties = new Properties()
    properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers)
    val admin = AdminClient.create(properties)
    try {
      val topics = Seq(Topics.Searches, Topics.Bookings).map(new NewTopic(_, 1, 1.toShort))
      admin.createTopics(topics.asJava).all().get(60, TimeUnit.SECONDS)
    } finally admin.close()
  }

  def config(cassandra: CassandraContainer): ApiConfig =
    ApiConfig(cassandraHost = cassandra.getHost, cassandraPort = cassandra.getMappedPort(9042))

  def session(cassandra: CassandraContainer): CqlSession =
    CqlSession.builder()
      .addContactPoint(new InetSocketAddress(cassandra.getHost, cassandra.getMappedPort(9042)))
      .withLocalDatacenter("datacenter1")
      .build()

  def applySchema(session: CqlSession): Unit = {
    val path = Paths.get(sys.props("hotelstream.schema"))
    val schema = new String(Files.readAllBytes(path), StandardCharsets.UTF_8)
    schema.split(';').iterator.map(_.trim).filter(_.nonEmpty).foreach(session.execute)
  }
}
