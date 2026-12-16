package dev.hotelstream.streaming

import dev.hotelstream.common.Topics
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.Trigger

object Main {
  def main(args: Array[String]): Unit = {
    val config = StreamConfig.fromEnv()
    val spark = SparkSession
      .builder()
      .appName("hotel-streaming")
      .master(config.sparkMaster)
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.cassandra.connection.host", config.cassandraHost)
      .config("spark.cassandra.connection.port", config.cassandraPort.toString)
      .getOrCreate()

    try {
      spark.sparkContext.setLogLevel("WARN")
      val raw = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrapServers)
        .option("subscribe", s"${Topics.Searches},${Topics.Bookings}")
        .option("startingOffsets", config.startingOffsets)
        .option("maxOffsetsPerTrigger", config.maxOffsetsPerTrigger.toString)
        .load()

      val events = Parse.parseEvents(raw)
      Aggregate
        .destinationStats(events, config.watermark, config.window)
        .writeStream
        .outputMode("update")
        .option("checkpointLocation", config.checkpointDir)
        .foreachBatch(CassandraSink.writeBatch _)
        .trigger(Trigger.ProcessingTime(s"${config.triggerSeconds} seconds"))
        .start()
        .awaitTermination()
    } finally spark.stop()
  }
}
