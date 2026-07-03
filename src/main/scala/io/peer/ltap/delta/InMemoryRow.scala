package io.peer.ltap.delta

import io.delta.kernel.data.{ArrayValue, ColumnVector, MapValue, Row}
import io.delta.kernel.types.StructType

import java.math.BigDecimal

/** A single-row view over a set of [[ColumnVector]]s at a fixed row index.
  * Used by [[InMemoryColumnarBatch.getRows]]; Kernel's write path doesn't need this
  * for our flow (we hand it batches, not rows), but it's required to satisfy the
  * `ColumnarBatch` interface.
  */
final class InMemoryRow(schema: StructType, columns: Array[ColumnVector], rowId: Int) extends Row {

  override def getSchema: StructType = schema

  override def isNullAt(ordinal: Int): Boolean = columns(ordinal).isNullAt(rowId)

  override def getString(ordinal: Int): String = columns(ordinal).getString(rowId)

  override def getLong(ordinal: Int): Long = columns(ordinal).getLong(rowId)

  override def getInt(ordinal: Int): Int = columns(ordinal).getInt(rowId)

  override def getBoolean(ordinal: Int): Boolean = columns(ordinal).getBoolean(rowId)

  override def getDouble(ordinal: Int): Double = columns(ordinal).getDouble(rowId)

  override def getFloat(ordinal: Int): Float = columns(ordinal).getFloat(rowId)

  override def getByte(ordinal: Int): Byte = columns(ordinal).getByte(rowId)

  override def getShort(ordinal: Int): Short = columns(ordinal).getShort(rowId)

  override def getBinary(ordinal: Int): Array[Byte] = columns(ordinal).getBinary(rowId)

  override def getDecimal(ordinal: Int): BigDecimal = columns(ordinal).getDecimal(rowId)

  override def getStruct(ordinal: Int): Row =
    throw new UnsupportedOperationException("Nested structs not supported")

  override def getArray(ordinal: Int): ArrayValue =
    throw new UnsupportedOperationException("Arrays not supported")

  override def getMap(ordinal: Int): MapValue =
    throw new UnsupportedOperationException("Maps not supported")
}
