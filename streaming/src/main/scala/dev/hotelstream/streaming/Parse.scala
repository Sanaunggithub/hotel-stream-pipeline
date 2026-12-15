package dev.hotelstream.streaming

import dev.hotelstream.common.Topics
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, from_json, lit, to_timestamp}
import org.apache.spark.sql.types.StructType

object Parse {
  def parseEvents(raw: DataFrame): DataFrame = {
    def parseTopic(topic: String, eventType: String, schema: StructType): DataFrame =
      raw
        .filter(col("topic") === lit(topic))
        .select(from_json(col("value").cast("string"), schema).as("event"))
        .select(
          col("event.eventId").as("eventId"),
          to_timestamp(col("event.eventTime")).as("eventTime"),
          lit(eventType).as("eventType"),
          col("event.destination").as("destination"),
          col("event.sessionId").as("sessionId")
        )
        .filter(col("eventId").isNotNull && col("eventTime").isNotNull)

    parseTopic(Topics.Searches, "search", Schemas.searchEvent)
      .unionByName(parseTopic(Topics.Bookings, "booking", Schemas.bookingEvent))
  }
}
