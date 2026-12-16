package dev.hotelstream.streaming

import org.apache.spark.sql.{DataFrame, SaveMode}
import org.slf4j.LoggerFactory

object CassandraSink {
  private val logger = LoggerFactory.getLogger("dev.hotelstream.streaming.CassandraSink")
  private val keyspace = "hotel_stream"

  def writeBatch(batch: DataFrame, batchId: Long): Unit = {
    val cached = batch.persist()
    try {
      val count = cached.count()
      cached.write
        .format("org.apache.spark.sql.cassandra")
        .options(Map("keyspace" -> keyspace, "table" -> "destination_stats_by_minute"))
        .mode(SaveMode.Append)
        .save()
      cached
        .select("day", "destination")
        .distinct()
        .write
        .format("org.apache.spark.sql.cassandra")
        .options(Map("keyspace" -> keyspace, "table" -> "destinations_by_day"))
        .mode(SaveMode.Append)
        .save()
      logger.info(s"Wrote batch $batchId: $count rows")
    } finally cached.unpersist()
  }
}
