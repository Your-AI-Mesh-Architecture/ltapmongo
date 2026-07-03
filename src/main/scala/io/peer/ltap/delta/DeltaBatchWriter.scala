package io.peer.ltap.delta

import com.typesafe.scalalogging.LazyLogging
import io.delta.kernel.data.{ColumnVector, FilteredColumnarBatch}
import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.engine.Engine
import io.delta.kernel.exceptions.{ConcurrentTransactionException, TableNotFoundException}
import io.delta.kernel.expressions.Literal
import io.delta.kernel.types.{LongType, StringType, StructType}
import io.delta.kernel.utils.CloseableIterator
import io.delta.kernel.{Operation, Table, Transaction, TransactionCommitResult}
import io.peer.ltap.model.ProcessedMessage
import io.peer.ltap.queue.ConsumerOffsetStore
import org.apache.hadoop.conf.Configuration

import java.util
import java.util.Collections
import scala.jdk.CollectionConverters._

/** Appends batches of [[ProcessedMessage]]s to a Delta table on local disk using Delta Kernel's
  * write API (no Spark).
  *
  * Each call to `appendBatch` is one Delta Kernel transaction: it builds the physical Parquet
  * file(s) for the batch, generates the corresponding Delta log "add file" actions, and commits
  * them as a single new table version. This is the natural place where our queue consumer's
  * "flush buffer" event becomes "one Delta commit" — see ProcessingPipeline.
  *
  * == Crash-safe, exactly-once on the queue→Delta leg ==
  * Each commit carries a transaction identifier `(applicationId, transactionVersion)` via
  * `withTransactionId`. Delta records the highest committed version per application id and silently
  * ignores any commit whose version is ≤ the last committed one. We pass the batch's **max Chronicle
  * index** as the version, so re-emitting an already-committed batch after a crash is a no-op — no
  * duplicate rows. Right after a successful commit we fsync that index to the [[ConsumerOffsetStore]]
  * so the source can resume from `index + 1` on restart.
  */
trait BatchWriter {
  def appendBatch(messages: Seq[ProcessedMessage], transactionVersion: Long): Unit
}

/** The Kernel transaction machinery shared by the legacy ([[DeltaBatchWriter]]) and typed
  * ([[TypedDeltaBatchWriter]]) writers. Concrete writers supply the table schema and how a batch of
  * messages becomes a columnar batch; everything about committing (idempotent txn id, offset
  * persistence, checkpointing) lives here once.
  *
  * @param offsetStore optional; when supplied, the committed index is persisted after each commit
  * @param hadoopConf  extra Hadoop properties (credentials, endpoints, ...) from the target's
  *                    `hadoopConf` config section — how cloud FileSystems (s3a://, gs://, abfss://)
  *                    are configured without code changes. The matching connector jar must be on
  *                    the classpath (see README).
  * @param partitionColumns Hive-style partition columns from the target's `partitionBy` config,
  *                    applied at table creation. Empty (the default) → un-partitioned. Kernel
  *                    writes one physical file set per distinct partition-value tuple, so a batch
  *                    is grouped by its partition cells and written group by group — still as a
  *                    single commit, so idempotency is unaffected.
  */
abstract class DeltaBatchWriterBase(
    tablePath: String,
    offsetStore: Option[ConsumerOffsetStore],
    appId: String,
    hadoopConf: Map[String, String] = Map.empty,
    partitionColumns: Seq[String] = Nil
) extends BatchWriter with LazyLogging {

  /** Full table schema (meta + data columns), applied when the table is first created. */
  protected def tableSchema: StructType

  /** Turn one batch of messages into a columnar batch matching [[tableSchema]]. */
  protected def buildColumnarBatch(messages: Seq[ProcessedMessage]): InMemoryColumnarBatch

  /** The boxed cell value of `column` for this message — used to group a batch by partition
    * values. Only called for columns in `partitionColumns` (validated against [[tableSchema]]).
    */
  protected def partitionCell(m: ProcessedMessage, column: String): AnyRef

  private val conf = new Configuration()
  hadoopConf.foreach { case (k, v) => conf.set(k, v) }
  protected val engine: Engine = DefaultEngine.create(conf)

  private val fullTablePath: String = DeltaBatchWriterBase.resolveTablePath(tablePath)

  protected val table: Table = Table.forPath(engine, fullTablePath)

  /** Appends one batch of messages to the table, creating the table on first write.
    *
    * @param transactionVersion monotonically-increasing idempotency key (the batch's max Chronicle
    *                           index). Replays with a version ≤ the last committed one are ignored
    *                           by Delta, making the commit exactly-once.
    */
  final override def appendBatch(messages: Seq[ProcessedMessage], transactionVersion: Long): Unit = {
    if (messages.isEmpty) {
      logger.debug("appendBatch called with no messages; skipping")
      return
    }

    validatePartitionColumns()

    val isNewTable = !tableExists()
    if (!isNewTable) verifyExistingTable()

    val txnBuilder = table
      .createTransactionBuilder(
        engine,
        appId, // engineInfo, recorded in the Delta log
        Operation.WRITE
      )
      // Idempotency key: Delta ignores a commit whose version <= last committed for this appId.
      .withTransactionId(engine, appId, transactionVersion)

    val builtTxnBuilder =
      if (!isNewTable) txnBuilder
      else if (partitionColumns.isEmpty) txnBuilder.withSchema(engine, tableSchema)
      else txnBuilder.withSchema(engine, tableSchema).withPartitionColumns(engine, partitionColumns.asJava)

    // build() throws ConcurrentTransactionException when this transactionVersion was already
    // committed for our appId (Kernel rejects version <= last committed). That is exactly the
    // replay-after-crash case: the data is already durably in Delta, so we treat it as a
    // successful no-op and (re)persist the offset, rather than failing the stream.
    val txn: Transaction =
      try builtTxnBuilder.build(engine)
      catch {
        case _: ConcurrentTransactionException =>
          logger.info(
            s"Batch (txnVersion=$transactionVersion) already committed; skipping as idempotent replay"
          )
          offsetStore.foreach(_.save(transactionVersion))
          return
      }

    // A pre-existing table must be partitioned the way this writer expects — withPartitionColumns
    // only applies at creation, so a mismatch would otherwise surface as an obscure Kernel error.
    if (!isNewTable) verifyPartitioning(txn)

    val txnState = txn.getTransactionState(engine)

    // Kernel writes one physical file set per partition-value tuple: transformLogicalData /
    // getWriteContext take a single Map of partition values, so group the batch by its partition
    // cells and run the write flow once per group. Un-partitioned → one group, empty map.
    val groups: Seq[(Seq[AnyRef], Seq[ProcessedMessage])] =
      if (partitionColumns.isEmpty) Seq(Seq.empty[AnyRef] -> messages)
      else messages.groupBy(m => partitionColumns.map(c => partitionCell(m, c))).toSeq

    val allActions = List.newBuilder[io.delta.kernel.data.Row]
    groups.foreach { case (cells, group) =>
      val partitionValues: util.Map[String, io.delta.kernel.expressions.Literal] =
        if (partitionColumns.isEmpty) Collections.emptyMap()
        else {
          val m = new util.HashMap[String, io.delta.kernel.expressions.Literal]()
          partitionColumns.zip(cells).foreach { case (col, cell) => m.put(col, literalFor(col, cell)) }
          m
        }

      val batch = buildColumnarBatch(group)
      val filteredBatch = new FilteredColumnarBatch(batch, java.util.Optional.empty())
      val dataIter: CloseableIterator[FilteredColumnarBatch] =
        toCloseableIterator(List(filteredBatch).iterator)

      // transformLogicalData strips the partition columns out of the physical data; their values
      // travel via partitionValues into the file paths (<col>=<value>/) and the add actions.
      val physicalData = Transaction.transformLogicalData(engine, txnState, dataIter, partitionValues)
      val writeContext = Transaction.getWriteContext(engine, txnState, partitionValues)

      val dataFiles = engine.getParquetHandler.writeParquetFiles(
        writeContext.getTargetDirectory,
        physicalData,
        writeContext.getStatisticsColumns
      )

      val dataActions = Transaction.generateAppendActions(engine, txnState, dataFiles, writeContext)
      try while (dataActions.hasNext) allActions += dataActions.next()
      finally dataActions.close()
    }

    val dataActionsIterable =
      io.delta.kernel.utils.CloseableIterable.inMemoryIterable(toCloseableIterator(allActions.result().iterator))

    val commitResult: TransactionCommitResult = txn.commit(engine, dataActionsIterable)

    logger.info(
      s"Committed Delta version ${commitResult.getVersion} with ${messages.size} row(s) " +
        s"(table=${if (isNewTable) "created" else "appended"}, txnVersion=$transactionVersion)"
    )

    // Persist the committed high-water mark AFTER the commit succeeds. On restart the source
    // resumes from transactionVersion + 1. A crash between here and the next line only makes the
    // offset lag, which re-emits already-committed messages whose duplicate commit Delta rejects.
    offsetStore.foreach(_.save(transactionVersion))

    if (commitResult.isReadyForCheckpoint) {
      logger.info(s"Table is ready for checkpoint at version ${commitResult.getVersion}; checkpointing")
      table.checkpoint(engine, commitResult.getVersion)
    }
  }

  /** Hook for concrete writers to sanity-check a pre-existing table before writing to it.
    * `withSchema` only applies at table creation, so a mismatched table would otherwise fail
    * deep inside the Kernel write path. Default: no check (legacy behavior).
    */
  protected def verifyExistingTable(): Unit = ()

  @volatile private var partitionColumnsValidated = false

  /** Every configured partition column must be a real table column. Checked on the first append
    * (not in the constructor: subclass `tableSchema` vals initialize after this base class).
    */
  private def validatePartitionColumns(): Unit = {
    if (partitionColumnsValidated || partitionColumns.isEmpty) return
    val known   = tableSchema.fieldNames().asScala.toSet
    val unknown = partitionColumns.filterNot(known.contains)
    if (unknown.nonEmpty)
      throw new IllegalArgumentException(
        s"partitionBy column(s) not in the table schema: ${unknown.mkString(", ")} " +
          s"(schema columns: ${tableSchema.fieldNames().asScala.mkString(", ")})"
      )
    partitionColumnsValidated = true
  }

  /** A pre-existing table's partition columns must match the configured `partitionBy` exactly. */
  private def verifyPartitioning(txn: Transaction): Unit = {
    val actual = txn.getPartitionColumns(engine).asScala.toList
    if (actual != partitionColumns.toList)
      throw new IllegalStateException(
        s"Delta table at '$tablePath' is partitioned by [${actual.mkString(", ")}], but the " +
          s"configured partitionBy is [${partitionColumns.mkString(", ")}]. " +
          "Point the sink at a fresh path or align partitionBy with the existing table."
      )
  }

  /** Boxed cell value -> Kernel partition literal, typed by the column's schema type. */
  private def literalFor(column: String, cell: AnyRef): Literal = {
    val dataType = tableSchema.at(tableSchema.fieldNames().indexOf(column)).getDataType
    cell match {
      case null                  => Literal.ofNull(dataType)
      case s: String             => Literal.ofString(s)
      case i: java.lang.Integer  => Literal.ofInt(i)
      case l: java.lang.Long     => Literal.ofLong(l)
      case d: java.lang.Double   => Literal.ofDouble(d)
      case b: java.lang.Boolean  => Literal.ofBoolean(b)
      case other =>
        throw new IllegalArgumentException(
          s"partition column '$column': unsupported cell type ${other.getClass.getName}"
        )
    }
  }

  private def tableExists(): Boolean =
    try {
      table.getLatestSnapshot(engine)
      true
    } catch {
      case _: TableNotFoundException => false
    }

  protected def toCloseableIterator[T](it: Iterator[T]): CloseableIterator[T] = new CloseableIterator[T] {
    override def hasNext: Boolean = it.hasNext
    override def next(): T = it.next()
    override def close(): Unit = ()
  }
}

object DeltaBatchWriterBase {

  /** Matches a URI scheme prefix like `s3a://`, `gs://`, `abfss://`, `file://`, `hdfs://`. */
  private val SchemePattern = "^[A-Za-z][A-Za-z0-9+.-]*:.*".r

  /** Resolve the configured table path into the URI form Hadoop FileSystems need: a path that
    * already carries a scheme (cloud storage, or an explicit `file:`) passes through untouched;
    * a bare local path is absolutized to `file://` (required by Kernel/Hadoop's LocalFileSystem).
    */
  def resolveTablePath(path: String): String =
    if (SchemePattern.matches(path)) path
    else s"file://${new java.io.File(path).getAbsolutePath}"
}

/** The legacy (schema-less) writer: the whole processed document as one JSON-string column.
  *
  * Table schema (flat, un-partitioned):
  *   id                 STRING
  *   original_timestamp LONG
  *   processed_at       LONG
  *   payload            STRING   (the processed JSON, stored as a string column)
  *   source_event_id    STRING   (stable id of the originating source event, for dedup)
  */
class DeltaBatchWriter(
    tablePath: String,
    offsetStore: Option[ConsumerOffsetStore] = None,
    appId: String = "ltapmongo",
    hadoopConf: Map[String, String] = Map.empty,
    partitionColumns: Seq[String] = Nil
) extends DeltaBatchWriterBase(tablePath, offsetStore, appId, hadoopConf, partitionColumns) {

  override protected val tableSchema: StructType = new StructType()
    .add("id", StringType.STRING)
    .add("original_timestamp", LongType.LONG)
    .add("processed_at", LongType.LONG)
    .add("payload", StringType.STRING)
    .add("source_event_id", StringType.STRING)

  override protected def partitionCell(m: ProcessedMessage, column: String): AnyRef = column match {
    case "id"                 => m.id
    case "original_timestamp" => java.lang.Long.valueOf(m.originalTimestamp)
    case "processed_at"       => java.lang.Long.valueOf(m.processedAt)
    case "payload"            => m.payload
    case "source_event_id"    => m.sourceEventId
    case other                => throw new IllegalArgumentException(s"unknown partition column '$other'")
  }

  override protected def buildColumnarBatch(messages: Seq[ProcessedMessage]): InMemoryColumnarBatch = {
    val n = messages.size
    val ids        = new Array[AnyRef](n)
    val origTs     = new Array[AnyRef](n)
    val procAt     = new Array[AnyRef](n)
    val payloads   = new Array[AnyRef](n)
    val sourceIds  = new Array[AnyRef](n)

    messages.zipWithIndex.foreach { case (m, i) =>
      ids(i) = m.id
      origTs(i) = java.lang.Long.valueOf(m.originalTimestamp)
      procAt(i) = java.lang.Long.valueOf(m.processedAt)
      payloads(i) = m.payload
      sourceIds(i) = m.sourceEventId
    }

    val columns: Array[ColumnVector] = Array(
      new InMemoryColumnVector(StringType.STRING, ids),
      new InMemoryColumnVector(LongType.LONG, origTs),
      new InMemoryColumnVector(LongType.LONG, procAt),
      new InMemoryColumnVector(StringType.STRING, payloads),
      new InMemoryColumnVector(StringType.STRING, sourceIds)
    )

    new InMemoryColumnarBatch(tableSchema, columns)
  }
}
