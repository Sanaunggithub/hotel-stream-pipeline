package dev.hotelstream.api

import java.time.Clock

object Main extends cask.Main {
  private val config = ApiConfig.fromEnv()
  private val repository = new CassandraStatsRepository(config)

  sys.addShutdownHook(repository.close())

  override val host: String = "0.0.0.0"
  override val port: Int = config.port
  override val allRoutes: Seq[cask.Routes] = Seq(new StatsRoutes(repository, Clock.systemUTC()))
}
