package dev.hotelstream.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{
  col,
  count,
  current_timestamp,
  lit,
  to_date,
  when,
  window => timeWindow
}

object Aggregate {
  def destinationStats(events: DataFrame, watermark: String, window: String): DataFrame = {
    events
      .withWatermark("eventTime", watermark)
      .dropDuplicatesWithinWatermark("eventId")
      .groupBy(timeWindow(col("eventTime"), window).as("event_window"), col("destination"))
      .agg(
        count(when(col("eventType") === "search", 1)).as("searches"),
        count(when(col("eventType") === "booking", 1)).as("bookings")
      )
      .select(
        col("destination"),
        to_date(col("event_window.start")).as("day"),
        col("event_window.start").as("window_start"),
        col("searches"),
        col("bookings"),
        when(col("searches") === 0, lit(0.0))
          .otherwise(col("bookings").cast("double") / col("searches"))
          .as("conversion_rate"),
        current_timestamp().as("updated_at")
      )
  }
}
