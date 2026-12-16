package dev.hotelstream.streaming

import dev.hotelstream.common.Topics
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

object Pipeline {
  def start(spark: SparkSession, config: StreamConfig, trigger: Trigger): StreamingQuery = {
    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", config.bootstrapServers)
      .option("subscribe", s"${Topics.Searches},${Topics.Bookings}")
      .option("startingOffsets", config.startingOffsets)
      .option("maxOffsetsPerTrigger", config.maxOffsetsPerTrigger.toString)
      .load()

    Aggregate
      .destinationStats(Parse.parseEvents(raw), config.watermark, config.window)
      .writeStream
      .outputMode("update")
      .queryName("destination_stats")
      .option("checkpointLocation", config.checkpointDir)
      .foreachBatch(CassandraSink.writeBatch _)
      .trigger(trigger)
      .start()
  }
}
