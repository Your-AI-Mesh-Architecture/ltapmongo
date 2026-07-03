package io.peer.ltap.delta

import io.delta.kernel.data.{ColumnarBatch, ColumnVector, Row}
import io.delta.kernel.types.StructType
import io.delta.kernel.utils.CloseableIterator

/** Minimal in-memory [[ColumnarBatch]] wrapping a fixed array of [[ColumnVector]]s,
  * one per column, all the same length (= number of rows in the batch).
  *
  * See [[InMemoryColumnVector]] for why this glue exists at all.
  */
final class InMemoryColumnarBatch(schema: StructType, columns: Array[ColumnVector]) extends ColumnarBatch {

  require(columns.nonEmpty, "ColumnarBatch must have at least one column")
  private val numRows: Int = columns(0).getSize
  require(columns.forall(_.getSize == numRows), "All columns in a batch must have the same row count")

  override def getSchema: StructType = schema

  override def getColumnVector(ordinal: Int): ColumnVector = columns(ordinal)

  override def getSize: Int = numRows

  /** Kernel's `Transaction.transformLogicalData` uses this to strip partition columns out of the
    * physical data (their values travel via the file path / add-action `partitionValues` instead).
    * The interface default throws, so partitioned writes need this override.
    */
  override def withDeletedColumnAt(ordinal: Int): ColumnarBatch = {
    val newSchema = (0 until schema.length())
      .filter(_ != ordinal)
      .foldLeft(new StructType()) { (st, i) =>
        val f = schema.at(i)
        st.add(f.getName, f.getDataType, f.isNullable)
      }
    new InMemoryColumnarBatch(newSchema, columns.zipWithIndex.collect { case (c, i) if i != ordinal => c })
  }

  override def getRows: CloseableIterator[Row] = {
    // Not needed for our write-only path (Kernel only calls getRows() when reading),
    // but implemented simply for completeness / future-proofing.
    new CloseableIterator[Row] {
      private var idx = 0
      override def hasNext: Boolean = idx < numRows
      override def next(): Row = {
        val row = new InMemoryRow(schema, columns, idx)
        idx += 1
        row
      }
      override def close(): Unit = ()
    }
  }
}
