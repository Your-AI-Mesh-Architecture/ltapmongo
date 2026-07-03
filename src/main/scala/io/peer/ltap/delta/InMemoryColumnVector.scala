package io.peer.ltap.delta

import io.delta.kernel.data.{ArrayValue, ColumnVector, MapValue}
import io.delta.kernel.types.DataType

import java.math.BigDecimal

/** Minimal in-memory [[ColumnVector]] backed by a plain Java/Scala array.
  *
  * Delta Kernel's write path needs data handed to it as `ColumnarBatch`/`ColumnVector`
  * instances — there is no Spark-style DataFrame here, so this is the small amount of
  * "glue" every non-Spark Kernel connector has to write once. We only implement the
  * value accessors we actually use (string + long for our simple message schema);
  * everything else throws, by design, so a schema change fails loudly instead of
  * silently returning wrong data.
  *
  * @param values nullable array of Scala objects, one per row, matching `dataType`
  */
final class InMemoryColumnVector(dataType: DataType, values: Array[AnyRef]) extends ColumnVector {

  override def getDataType: DataType = dataType

  override def getSize: Int = values.length

  override def close(): Unit = ()

  override def isNullAt(rowId: Int): Boolean = values(rowId) == null

  override def getString(rowId: Int): String = values(rowId).asInstanceOf[String]

  override def getLong(rowId: Int): Long = values(rowId).asInstanceOf[Long]

  override def getInt(rowId: Int): Int = values(rowId).asInstanceOf[Int]

  override def getBoolean(rowId: Int): Boolean = values(rowId).asInstanceOf[Boolean]

  override def getDouble(rowId: Int): Double = values(rowId).asInstanceOf[Double]

  override def getFloat(rowId: Int): Float = values(rowId).asInstanceOf[Float]

  override def getByte(rowId: Int): Byte = values(rowId).asInstanceOf[Byte]

  override def getShort(rowId: Int): Short = values(rowId).asInstanceOf[Short]

  override def getBinary(rowId: Int): Array[Byte] = values(rowId).asInstanceOf[Array[Byte]]

  override def getDecimal(rowId: Int): BigDecimal = values(rowId).asInstanceOf[BigDecimal]

  override def getChild(ordinal: Int): ColumnVector =
    throw new UnsupportedOperationException("Nested/struct columns not supported by InMemoryColumnVector")

  override def getArray(rowId: Int): ArrayValue =
    throw new UnsupportedOperationException("Array columns not supported by InMemoryColumnVector")

  override def getMap(rowId: Int): MapValue =
    throw new UnsupportedOperationException("Map columns not supported by InMemoryColumnVector")
}
