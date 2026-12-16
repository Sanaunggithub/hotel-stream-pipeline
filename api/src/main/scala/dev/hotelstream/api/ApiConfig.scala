package dev.hotelstream.api

final case class ApiConfig(
    port: Int = 8080,
    cassandraHost: String = "localhost",
    cassandraPort: Int = 9042,
    cassandraDc: String = "datacenter1",
    keyspace: String = "hotel_stream"
) {
  require(port > 0 && port <= 65535, "PORT must be between 1 and 65535")
  require(cassandraHost.trim.nonEmpty, "CASSANDRA_HOST must not be empty")
  require(cassandraPort > 0 && cassandraPort <= 65535, "CASSANDRA_PORT must be between 1 and 65535")
  require(cassandraDc.trim.nonEmpty, "CASSANDRA_DC must not be empty")
  require(keyspace.matches("[a-z][a-z0-9_]{0,47}"), "KEYSPACE must be a lowercase Cassandra identifier")
}

object ApiConfig {
  def fromEnv(env: Map[String, String] = sys.env): ApiConfig = ApiConfig(
    port = env.get("PORT").fold(8080)(_.toInt),
    cassandraHost = env.getOrElse("CASSANDRA_HOST", "localhost"),
    cassandraPort = env.get("CASSANDRA_PORT").fold(9042)(_.toInt),
    cassandraDc = env.getOrElse("CASSANDRA_DC", "datacenter1"),
    keyspace = env.getOrElse("KEYSPACE", "hotel_stream")
  )
}
