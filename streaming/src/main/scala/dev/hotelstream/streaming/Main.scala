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
      .getOrCreate()

    try {
      spark.sparkContext.setLogLevel("WARN")
      val raw = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrapServers)
        .option("subscribe", s"${Topics.Searches},${Topics.Bookings}")
        .option("startingOffsets", config.startingOffsets)
        .load()

      val events = Parse.parseEvents(raw)
      Aggregate
        .destinationStats(events, config.watermark, config.window)
        .writeStream
        .format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("numRows", "20")
        .trigger(Trigger.ProcessingTime(s"${config.triggerSeconds} seconds"))
        .start()
        .awaitTermination()
    } finally spark.stop()
  }
}
