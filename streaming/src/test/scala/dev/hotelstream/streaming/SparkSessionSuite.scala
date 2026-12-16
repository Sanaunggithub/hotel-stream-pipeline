package dev.hotelstream.streaming

import org.apache.spark.sql.SparkSession

trait SparkSessionSuite extends munit.FunSuite {
  protected var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession
      .builder()
      .appName(getClass.getSimpleName)
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit =
    try {
      if (spark != null) spark.stop()
    } finally super.afterAll()
}
