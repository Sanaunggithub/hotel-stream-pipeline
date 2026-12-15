package dev.hotelstream.common

object Json {
  def toJson[T](e: T)(implicit writer: EventJsonCodecs.Writer[T]): String = EventJsonCodecs.write(e)

  def fromJson[T](s: String)(implicit reader: EventJsonCodecs.Reader[T]): T = EventJsonCodecs.read[T](s)
}
