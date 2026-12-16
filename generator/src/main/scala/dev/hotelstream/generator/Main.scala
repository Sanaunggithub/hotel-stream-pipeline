package dev.hotelstream.generator

import dev.hotelstream.common.HotelEvent
import org.apache.kafka.clients.producer.ProducerRecord

object Main {
  private[generator] def record(event: HotelEvent): ProducerRecord[String, String] = Publisher.record(event)

  def main(args: Array[String]): Unit = {
    Publisher.run(Config.fromEnv())
    ()
  }
}
