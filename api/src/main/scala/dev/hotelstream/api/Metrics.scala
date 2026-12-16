package dev.hotelstream.api

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets

import io.prometheus.metrics.core.metrics.{Counter, Histogram}
import io.prometheus.metrics.expositionformats.PrometheusTextFormatWriter
import io.prometheus.metrics.instrumentation.jvm.JvmMetrics
import io.prometheus.metrics.model.registry.PrometheusRegistry
import io.undertow.server.{ExchangeCompletionListener, HttpServerExchange}

object Metrics {
  private val registry = new PrometheusRegistry()
  JvmMetrics.builder().register(registry)

  private val requests = Counter
    .builder()
    .name("http_requests_total")
    .help("Total HTTP requests.")
    .labelNames("route", "method", "status")
    .register(registry)

  private val duration = Histogram
    .builder()
    .name("http_request_duration_seconds")
    .help("HTTP request duration in seconds.")
    .labelNames("route", "method")
    .classicOnly()
    .classicUpperBounds(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0)
    .register(registry)

  private val writer = PrometheusTextFormatWriter.create()

  def record(route: String, method: String, status: Int, elapsedSeconds: Double): Unit = {
    requests.labelValues(route, method, status.toString).inc()
    duration.labelValues(route, method).observe(elapsedSeconds)
  }

  def scrape(): String = {
    val output = new ByteArrayOutputStream()
    writer.write(output, registry.scrape())
    new String(output.toByteArray, StandardCharsets.UTF_8)
  }
}

final class measured(route: String) extends cask.RawDecorator {
  override def wrapFunction(ctx: cask.Request, delegate: Delegate): cask.router.Result[cask.Response.Raw] = {
    val started = System.nanoTime()
    val method = ctx.exchange.getRequestMethod.toString
    ctx.exchange.addExchangeCompleteListener(new ExchangeCompletionListener {
      override def exchangeEvent(
          exchange: HttpServerExchange,
          next: ExchangeCompletionListener.NextListener
      ): Unit =
        try Metrics.record(route, method, exchange.getStatusCode, (System.nanoTime() - started) / 1e9)
        finally next.proceed()
    })
    delegate(ctx, Map.empty)
  }
}
