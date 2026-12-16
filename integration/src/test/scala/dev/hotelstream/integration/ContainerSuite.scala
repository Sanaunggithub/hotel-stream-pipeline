package dev.hotelstream.integration

import org.testcontainers.lifecycle.Startable

import scala.util.control.NonFatal

trait ContainerSuite extends munit.FunSuite {
  type Containers
  protected def containers: Containers
  protected def allContainers: Seq[Startable]

  private var started = Vector.empty[Startable]

  protected def withContainers[A](f: Containers => A): A = f(containers)

  private def stopContainers(): Unit = {
    val toStop = started.reverse
    started = Vector.empty
    var failure: Option[Throwable] = None
    toStop.foreach { container =>
      try container.stop()
      catch {
        case NonFatal(error) =>
          failure match {
            case Some(first) => first.addSuppressed(error)
            case None => failure = Some(error)
          }
      }
    }
    failure.foreach(throw _)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    try {
      allContainers.foreach { container =>
        started :+= container
        container.start()
      }
    } catch {
      case NonFatal(error) =>
        try stopContainers()
        catch { case NonFatal(stopError) => error.addSuppressed(stopError) }
        throw error
    }
  }

  override def afterAll(): Unit =
    try stopContainers()
    finally super.afterAll()
}
