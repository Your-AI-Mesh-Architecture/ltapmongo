package io.peer.ltap.delta

import io.delta.kernel.data.ColumnVector
import io.delta.kernel.types.{BooleanType, DataType, DoubleType, IntegerType, LongType, StringType, StructType}
import io.peer.ltap.model.ProcessedMessage
import io.peer.ltap.queue.ConsumerOffsetStore
import io.peer.ltap.writer.{ColumnType, DeclaredSchema}
import org.json4s._
import org.json4s.native.JsonMethods.{compact, render}

import scala.jdk.CollectionConverters._

/** The typed (RDBMS-style) writer: the transformed document lands as real typed columns declared
  * in the sink's `schema` config, instead of one JSON-string `payload` column.
  *
  * Table schema = the meta columns, then the declared data columns in declaration order:
  *   _id                 STRING   (source document's _id from documentKey — retained by default,
  *                                 so a delete row always identifies the deleted document)
  *   _event_id           STRING   (ProcessedMessage.id, for tracing)
  *   _original_timestamp LONG
  *   _processed_at       LONG
  *   _source_event_id    STRING   (stable source event id, for dedup of producer replays)
  *   _operation          STRING   (CDC op: insert | update | replace | delete)
  *   <declared columns...>
  *
  * The meta columns are underscore-prefixed to stay out of the user's data namespace; the tradeoff
  * is that typed and legacy tables name their meta columns differently. The table is an append-only
  * CDC changelog: every event is a new row, deletes land with null data columns and
  * `_operation = "delete"` (Kernel has no MERGE), and the latest row per key is the current state.
  *
  * Cell conversion is lenient: a value that doesn't fit its declared type becomes NULL with a
  * warning rather than failing the batch — CDC feeds routinely carry stray shapes, and one bad
  * field shouldn't stall the stream. `json` columns take any value, serialized compactly.
  */
class TypedDeltaBatchWriter(
    tablePath: String,
    declared: DeclaredSchema,
    offsetStore: Option[ConsumerOffsetStore] = None,
    appId: String = "ltapmongo",
    hadoopConf: Map[String, String] = Map.empty,
    partitionColumns: Seq[String] = Nil
) extends DeltaBatchWriterBase(tablePath, offsetStore, appId, hadoopConf, partitionColumns) {

  import TypedDeltaBatchWriter._

  override protected val tableSchema: StructType =
    declared.columns.foldLeft(
      new StructType()
        .add("_id", StringType.STRING)
        .add("_event_id", StringType.STRING)
        .add("_original_timestamp", LongType.LONG)
        .add("_processed_at", LongType.LONG)
        .add("_source_event_id", StringType.STRING)
        .add("_operation", StringType.STRING)
    )((st, c) => st.add(c.name, kernelType(c.tpe)))

  @volatile private var existingTableVerified = false

  /** `withSchema` only applies at table creation, so writing a typed batch into a pre-existing
    * table with different columns would fail obscurely inside the Kernel. Check the column names
    * once up front and fail with a config-level message instead.
    */
  override protected def verifyExistingTable(): Unit = {
    if (existingTableVerified) return
    val actual   = table.getLatestSnapshot(engine).getSchema(engine).fieldNames().asScala.toList
    val expected = tableSchema.fieldNames().asScala.toList
    if (actual != expected)
      throw new IllegalStateException(
        s"Delta table at '$tablePath' already exists with columns [${actual.mkString(", ")}], " +
          s"but the configured schema expects [${expected.mkString(", ")}]. " +
          "Point the sink at a fresh path or align the declared schema with the existing table."
      )
    existingTableVerified = true
  }

  override protected def buildColumnarBatch(messages: Seq[ProcessedMessage]): InMemoryColumnarBatch = {
    val n = messages.size

    val metaColumns: Array[ColumnVector] = Array(
      new InMemoryColumnVector(StringType.STRING, messages.map(_.docId.orNull: AnyRef).toArray),
      new InMemoryColumnVector(StringType.STRING, messages.map(_.id: AnyRef).toArray),
      new InMemoryColumnVector(LongType.LONG, messages.map(m => java.lang.Long.valueOf(m.originalTimestamp): AnyRef).toArray),
      new InMemoryColumnVector(LongType.LONG, messages.map(m => java.lang.Long.valueOf(m.processedAt): AnyRef).toArray),
      new InMemoryColumnVector(StringType.STRING, messages.map(_.sourceEventId: AnyRef).toArray),
      new InMemoryColumnVector(StringType.STRING, messages.map(_.operation: AnyRef).toArray)
    )

    val dataColumns: Array[ColumnVector] = declared.columns.map { col =>
      val cells = new Array[AnyRef](n)
      messages.zipWithIndex.foreach { case (m, i) =>
        cells(i) = convertCell(m.document \ col.name, col.tpe, col.name, m.id)
      }
      new InMemoryColumnVector(kernelType(col.tpe), cells): ColumnVector
    }.toArray

    new InMemoryColumnarBatch(tableSchema, metaColumns ++ dataColumns)
  }

  /** Any table column — meta or declared — as a boxed cell, for partition grouping. Declared
    * columns go through the same [[convertCell]] as the data batch, so a row's partition value
    * always agrees with what would land in its columns.
    */
  override protected def partitionCell(m: ProcessedMessage, column: String): AnyRef = column match {
    case "_id"                 => m.docId.orNull
    case "_event_id"           => m.id
    case "_original_timestamp" => java.lang.Long.valueOf(m.originalTimestamp)
    case "_processed_at"       => java.lang.Long.valueOf(m.processedAt)
    case "_source_event_id"    => m.sourceEventId
    case "_operation"          => m.operation
    case name =>
      declared.columns.find(_.name == name) match {
        case Some(col) => convertCell(m.document \ col.name, col.tpe, col.name, m.id)
        case None      => throw new IllegalArgumentException(s"unknown partition column '$name'")
      }
  }

  /** Convert one JSON value to a boxed cell for its declared column type; lenient NULL + warn on a
    * shape that doesn't fit (see class doc). Nulls/missing fields are silent — that is the normal
    * delete / partial-document case.
    */
  private def convertCell(v: JValue, tpe: ColumnType, col: String, msgId: String): AnyRef =
    v match {
      case JNull | JNothing => null
      case _ =>
        tpe match {
          case ColumnType.JsonT => compact(render(v))
          case ColumnType.StringT =>
            v match {
              case JString(s) => s
              case JInt(b)    => b.toString
              case JLong(l)   => l.toString
              case JDouble(d) => d.toString
              case JDecimal(d)=> d.toString
              case JBool(b)   => b.toString
              case other      => mismatch(col, tpe, other, msgId)
            }
          case ColumnType.IntT =>
            v match {
              case JInt(b) if b.isValidInt                             => java.lang.Integer.valueOf(b.toInt)
              case JLong(l) if l >= Int.MinValue && l <= Int.MaxValue  => java.lang.Integer.valueOf(l.toInt)
              case other                                               => mismatch(col, tpe, other, msgId)
            }
          case ColumnType.LongT =>
            v match {
              case JInt(b) if b.isValidLong => java.lang.Long.valueOf(b.toLong)
              case JLong(l)                 => java.lang.Long.valueOf(l)
              case other                    => mismatch(col, tpe, other, msgId)
            }
          case ColumnType.DoubleT =>
            v match {
              case JDouble(d)  => java.lang.Double.valueOf(d)
              case JDecimal(d) => java.lang.Double.valueOf(d.toDouble)
              case JInt(b)     => java.lang.Double.valueOf(b.toDouble)
              case JLong(l)    => java.lang.Double.valueOf(l.toDouble)
              case other       => mismatch(col, tpe, other, msgId)
            }
          case ColumnType.BooleanT =>
            v match {
              case JBool(b) => java.lang.Boolean.valueOf(b)
              case other    => mismatch(col, tpe, other, msgId)
            }
        }
    }

  private def mismatch(col: String, tpe: ColumnType, v: JValue, msgId: String): AnyRef = {
    logger.warn(
      s"Column '$col' (${tpe.name}) got incompatible value ${compact(render(v))} for message $msgId; storing NULL"
    )
    null
  }
}

object TypedDeltaBatchWriter {

  /** Declared column type -> Delta Kernel physical type. `json` is a STRING column holding the
    * compact serialization of whatever JSON value sat at the field.
    */
  def kernelType(tpe: ColumnType): DataType = tpe match {
    case ColumnType.StringT | ColumnType.JsonT => StringType.STRING
    case ColumnType.IntT                       => IntegerType.INTEGER
    case ColumnType.LongT                      => LongType.LONG
    case ColumnType.DoubleT                    => DoubleType.DOUBLE
    case ColumnType.BooleanT                   => BooleanType.BOOLEAN
  }
}
