package dev.hotelstream.common

import java.time.{Instant, LocalDate}
import upickle.core.{Annotator, ObjVisitor, Visitor}

sealed trait HotelEvent {
  def eventId: String
  def eventTime: Instant
  def sessionId: String
  def destination: String
}

final case class SearchEvent(
    eventId: String,
    eventTime: Instant,
    userId: String,
    sessionId: String,
    destination: String,
    checkIn: LocalDate,
    nights: Int,
    guests: Int
) extends HotelEvent

object SearchEvent {
  import EventJsonCodecs._

  implicit val rw: ReadWriter[SearchEvent] = macroRW
}

final case class BookingEvent(
    eventId: String,
    eventTime: Instant,
    userId: String,
    sessionId: String,
    destination: String,
    hotelId: String,
    nights: Int,
    totalPrice: BigDecimal,
    currency: String
) extends HotelEvent

object BookingEvent {
  import EventJsonCodecs._

  implicit val rw: ReadWriter[BookingEvent] = macroRW
}

// Keep macro-derived codecs for sealed-trait subtypes untagged in the event JSON format.
object EventJsonCodecs extends upickle.Api {
  override def taggedExpectedMsg: String = "expected event object"

  override def annotate[V](
      rw: Reader[V],
      key: String,
      value: String,
      shortValue: String
  ): TaggedReader[V] =
    new TaggedReader.Leaf[V](key, value, shortValue, rw) {
      override def findReader(s: String): Reader[V] = rw

      override def visitObject(length: Int, jsonableKeys: Boolean, index: Int) =
        rw.visitObject(length, jsonableKeys, index)
    }

  override def annotate[V](
      rw: ObjectWriter[V],
      key: String,
      value: String,
      shortValue: String,
      checker: Annotator.Checker
  ): TaggedWriter[V] =
    new TaggedWriter.Leaf[V](checker, key, value, rw)

  override def taggedObjectContext[T](reader: TaggedReader[T], index: Int): ObjVisitor[Any, T] =
    reader.findReader("").visitObject(-1, true, index)

  override def taggedWrite[T, R](
      writer: ObjectWriter[T],
      tagKey: String,
      tagValue: String,
      out: Visitor[_, R],
      value: T
  ): R = writer.write(out, value)

  implicit val instantReadWriter: ReadWriter[Instant] =
    readwriter[String]
      .bimap[Instant]((value: Instant) => value.toString, (value: String) => Instant.parse(value))

  implicit val localDateReadWriter: ReadWriter[LocalDate] =
    readwriter[String]
      .bimap[LocalDate]((value: LocalDate) => value.toString, (value: String) => LocalDate.parse(value))

  private val bigDecimalReader: Reader[BigDecimal] = new SimpleReader[BigDecimal] {
    override def expectedMsg: String = "expected number"

    override def visitFloat64StringParts(
        value: CharSequence,
        decimalIndex: Int,
        exponentIndex: Int,
        index: Int
    ): BigDecimal = BigDecimal(value.toString)

    override def visitFloat64(value: Double, index: Int): BigDecimal = BigDecimal.decimal(value)

    override def visitInt32(value: Int, index: Int): BigDecimal = BigDecimal(value)

    override def visitInt64(value: Long, index: Int): BigDecimal = BigDecimal(value)

    override def visitUInt64(value: Long, index: Int): BigDecimal = BigDecimal(
      java.lang.Long.toUnsignedString(value)
    )
  }

  private val bigDecimalWriter: Writer[BigDecimal] = new Writer[BigDecimal] {
    override def write0[V](out: Visitor[_, V], value: BigDecimal): V =
      out.visitFloat64String(value.bigDecimal.toString, -1)
  }

  implicit val bigDecimalReadWriter: ReadWriter[BigDecimal] =
    ReadWriter.join[BigDecimal](bigDecimalReader, bigDecimalWriter)
}
