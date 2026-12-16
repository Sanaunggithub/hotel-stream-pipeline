package dev.hotelstream.streaming

import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition

class OffsetCommitListenerSuite extends munit.FunSuite {
  test("parse Kafka end offsets across topics and partitions without losing precision") {
    val offsets = OffsetCommitListener.parseEndOffset(
      """{"hotel.searches":{"0":123,"2":9007199254740993},"hotel.bookings":{"1":0}}"""
    )
    assertEquals(
      offsets,
      Map(
        new TopicPartition("hotel.searches", 0) -> new OffsetAndMetadata(123L),
        new TopicPartition("hotel.searches", 2) -> new OffsetAndMetadata(9007199254740993L),
        new TopicPartition("hotel.bookings", 1) -> new OffsetAndMetadata(0L)
      )
    )
    assertEquals(OffsetCommitListener.parseEndOffset("{}"), Map.empty[TopicPartition, OffsetAndMetadata])
  }

  test("reject malformed or invalid offsets") {
    Seq(
      "not json",
      "[]",
      """{"topic":1}""",
      """{"topic":{"bad":1}}""",
      """{"topic":{"-1":1}}""",
      """{"topic":{"0":-1}}""",
      """{"topic":{"0":1.5}}""",
      """{"topic":{"0":9223372036854775808}}"""
    ).foreach(json => intercept[Exception](OffsetCommitListener.parseEndOffset(json)))
  }
}
