package dev.hotelstream.streaming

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
      Pipeline.start(spark, config, Trigger.ProcessingTime(s"${config.triggerSeconds} seconds"))
        .awaitTermination()
    } finally spark.stop()
  }
}
