package dev.hotelstream.streaming

import org.apache.spark.sql.types._

object Schemas {
  val searchEvent: StructType = StructType(
    Seq(
      StructField("eventId", StringType),
      StructField("eventTime", StringType),
      StructField("userId", StringType),
      StructField("sessionId", StringType),
      StructField("destination", StringType),
      StructField("checkIn", StringType),
      StructField("nights", IntegerType),
      StructField("guests", IntegerType)
    )
  )

  val bookingEvent: StructType = StructType(
    Seq(
      StructField("eventId", StringType),
      StructField("eventTime", StringType),
      StructField("userId", StringType),
      StructField("sessionId", StringType),
      StructField("destination", StringType),
      StructField("hotelId", StringType),
      StructField("nights", IntegerType),
      StructField("totalPrice", DecimalType(38, 18)),
      StructField("currency", StringType)
    )
  )
}
