package dev.hotelstream.streaming

import java.util.Properties
import java.util.concurrent.atomic.AtomicBoolean

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig}
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.slf4j.LoggerFactory

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

final class OffsetCommitListener(bootstrapServers: String) extends StreamingQueryListener with AutoCloseable {
  private val log = LoggerFactory.getLogger(getClass)
  private val properties = new Properties()
  properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
  properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000")
  properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "30000")
  private val admin = AdminClient.create(properties)
  private val closed = new AtomicBoolean(false)

  override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = ()

  override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {
    try {
      val offsets = event.progress.sources.iterator
        .flatMap(source => Option(source.endOffset).iterator.flatMap(OffsetCommitListener.parseEndOffset))
        .toMap
      if (offsets.nonEmpty)
        admin.alterConsumerGroupOffsets("hotel-streaming", offsets.asJava).all().get()
    } catch {
      case error: InterruptedException =>
        Thread.currentThread().interrupt()
        log.warn("Interrupted while committing Kafka offsets for monitoring", error)
      case NonFatal(error) => log.warn("Failed to commit Kafka offsets for monitoring", error)
    }
  }

  override def onQueryIdle(event: StreamingQueryListener.QueryIdleEvent): Unit = ()

  override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit = close()

  override def close(): Unit =
    if (closed.compareAndSet(false, true)) {
      try admin.close()
      catch {
        case NonFatal(error) => log.warn("Failed to close Kafka AdminClient", error)
      }
    }
}

object OffsetCommitListener {
  private val mapper = new ObjectMapper()

  private[streaming] def parseEndOffset(json: String): Map[TopicPartition, OffsetAndMetadata] = {
    val root = mapper.readTree(json)
    require(root != null && root.isObject, "End offset must be a JSON object")
    root
      .fields()
      .asScala
      .flatMap { topic =>
        require(topic.getValue.isObject, s"Partitions for ${topic.getKey} must be a JSON object")
        topic.getValue.fields().asScala.map { partition =>
          val number = partition.getKey.toInt
          val offset = partition.getValue
          require(number >= 0, "Partition must be non-negative")
          require(
            offset.isIntegralNumber && offset.canConvertToLong && offset.longValue() >= 0,
            "Offset must be a non-negative 64-bit integer"
          )
          new TopicPartition(topic.getKey, number) -> new OffsetAndMetadata(offset.longValue())
        }
      }
      .toMap
  }
}
