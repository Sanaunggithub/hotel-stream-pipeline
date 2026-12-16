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
      .config("spark.ui.prometheus.enabled", "true")
      .config(
        "spark.metrics.conf.*.sink.prometheusServlet.class",
        "org.apache.spark.metrics.sink.PrometheusServlet"
      )
      .config("spark.metrics.conf.*.sink.prometheusServlet.path", "/metrics/prometheus")
      .config("spark.sql.streaming.metricsEnabled", "true")
      .config("spark.metrics.namespace", "hotel_streaming")
      .config("spark.cassandra.connection.host", config.cassandraHost)
      .config("spark.cassandra.connection.port", config.cassandraPort.toString)
      .getOrCreate()

    var offsetListener: Option[OffsetCommitListener] = None
    try {
      spark.sparkContext.setLogLevel("WARN")
      val listener = new OffsetCommitListener(config.bootstrapServers)
      offsetListener = Some(listener)
      spark.streams.addListener(listener)
      Pipeline
        .start(spark, config, Trigger.ProcessingTime(s"${config.triggerSeconds} seconds"))
        .awaitTermination()
    } finally {
      try spark.stop()
      finally offsetListener.foreach(_.close())
    }
  }
}
