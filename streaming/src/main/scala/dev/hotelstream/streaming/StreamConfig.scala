package dev.hotelstream.streaming

final case class StreamConfig(
    bootstrapServers: String = "localhost:19092",
    sparkMaster: String = "local[*]",
    startingOffsets: String = "earliest",
    triggerSeconds: Long = 10L,
    watermark: String = "2 minutes",
    window: String = "1 minute",
    cassandraHost: String = "localhost",
    cassandraPort: Int = 9042,
    checkpointDir: String = "./checkpoints/destination-stats",
    maxOffsetsPerTrigger: Long = 20000L
) {
  require(bootstrapServers.trim.nonEmpty, "BOOTSTRAP_SERVERS must not be empty")
  require(sparkMaster.trim.nonEmpty, "SPARK_MASTER must not be empty")
  require(startingOffsets.trim.nonEmpty, "STARTING_OFFSETS must not be empty")
  require(triggerSeconds > 0, "TRIGGER_SECONDS must be positive")
  require(watermark.trim.nonEmpty, "WATERMARK must not be empty")
  require(window.trim.nonEmpty, "WINDOW must not be empty")
  require(cassandraHost.trim.nonEmpty, "CASSANDRA_HOST must not be empty")
  require(cassandraPort > 0 && cassandraPort <= 65535, "CASSANDRA_PORT must be between 1 and 65535")
  require(checkpointDir.trim.nonEmpty, "CHECKPOINT_DIR must not be empty")
  require(maxOffsetsPerTrigger > 0, "MAX_OFFSETS_PER_TRIGGER must be positive")
}

object StreamConfig {
  def fromEnv(env: Map[String, String] = sys.env): StreamConfig = StreamConfig(
    bootstrapServers = env.getOrElse("BOOTSTRAP_SERVERS", "localhost:19092"),
    sparkMaster = env.getOrElse("SPARK_MASTER", "local[*]"),
    startingOffsets = env.getOrElse("STARTING_OFFSETS", "earliest"),
    triggerSeconds = env.get("TRIGGER_SECONDS").fold(10L)(_.toLong),
    watermark = env.getOrElse("WATERMARK", "2 minutes"),
    window = env.getOrElse("WINDOW", "1 minute"),
    cassandraHost = env.getOrElse("CASSANDRA_HOST", "localhost"),
    cassandraPort = env.get("CASSANDRA_PORT").fold(9042)(_.toInt),
    checkpointDir = env.getOrElse("CHECKPOINT_DIR", "./checkpoints/destination-stats"),
    maxOffsetsPerTrigger = env.get("MAX_OFFSETS_PER_TRIGGER").fold(20000L)(_.toLong)
  )
}
