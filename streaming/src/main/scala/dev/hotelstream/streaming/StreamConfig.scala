package dev.hotelstream.streaming

final case class StreamConfig(
    bootstrapServers: String = "localhost:19092",
    sparkMaster: String = "local[*]",
    startingOffsets: String = "earliest",
    triggerSeconds: Long = 10L
) {
  require(bootstrapServers.trim.nonEmpty, "BOOTSTRAP_SERVERS must not be empty")
  require(sparkMaster.trim.nonEmpty, "SPARK_MASTER must not be empty")
  require(startingOffsets.trim.nonEmpty, "STARTING_OFFSETS must not be empty")
  require(triggerSeconds > 0, "TRIGGER_SECONDS must be positive")
}

object StreamConfig {
  def fromEnv(env: Map[String, String] = sys.env): StreamConfig = StreamConfig(
    bootstrapServers = env.getOrElse("BOOTSTRAP_SERVERS", "localhost:19092"),
    sparkMaster = env.getOrElse("SPARK_MASTER", "local[*]"),
    startingOffsets = env.getOrElse("STARTING_OFFSETS", "earliest"),
    triggerSeconds = env.get("TRIGGER_SECONDS").fold(10L)(_.toLong)
  )
}
