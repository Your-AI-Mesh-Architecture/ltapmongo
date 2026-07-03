package io.peer.ltap

import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.types.{BooleanType, DoubleType, IntegerType, LongType, StringType, StructType}
import io.delta.kernel.utils.{CloseableIterator, FileStatus}
import io.peer.ltap.delta.TypedDeltaBatchWriter
import io.peer.ltap.model.ProcessedMessage
import io.peer.ltap.writer.{ColumnDef, ColumnType, DeclaredSchema}
import org.apache.hadoop.conf.Configuration
import org.json4s._
import org.json4s.native.JsonMethods.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.Files
import scala.io.Source

/** The typed (RDBMS-style) write path: declared columns land as real Delta types, meta columns are
  * underscore-prefixed, deletes are null-data changelog rows, and the exactly-once machinery of the
  * shared base class is preserved.
  */
class TypedDeltaWriterSpec extends AnyFlatSpec with Matchers with org.scalatest.LoneElement {

  private val schema = DeclaredSchema(
    List(
      ColumnDef("order_id", ColumnType.StringT),
      ColumnDef("qty", ColumnType.IntT),
      ColumnDef("epoch", ColumnType.LongT),
      ColumnDef("amount", ColumnType.DoubleT),
      ColumnDef("active", ColumnType.BooleanT),
      ColumnDef("items", ColumnType.JsonT)
    )
  )

  private val kernelSchema: StructType = new StructType()
    .add("_id", StringType.STRING)
    .add("_event_id", StringType.STRING)
    .add("_original_timestamp", LongType.LONG)
    .add("_processed_at", LongType.LONG)
    .add("_source_event_id", StringType.STRING)
    .add("_operation", StringType.STRING)
    .add("order_id", StringType.STRING)
    .add("qty", IntegerType.INTEGER)
    .add("epoch", LongType.LONG)
    .add("amount", DoubleType.DOUBLE)
    .add("active", BooleanType.BOOLEAN)
    .add("items", StringType.STRING)

  private def msg(id: String, doc: JValue, operation: String = "insert", docId: Option[String] = None) =
    ProcessedMessage(
      id = id,
      originalTimestamp = 1L,
      processedAt = 2L,
      payload = "{}",
      sourceEventId = s"src-$id",
      operation = operation,
      document = doc,
      docId = docId
    )

  private def commitZeroSchemaFields(tablePath: String): List[(String, String)] = {
    val src  = Source.fromFile(new File(new File(tablePath, "_delta_log"), "00000000000000000000.json"))
    val text = try src.mkString finally src.close()
    // The metaData action carries the table schema as an embedded JSON string.
    val schemaString = text.linesIterator
      .map(parse(_))
      .map(_ \ "metaData" \ "schemaString")
      .collectFirst { case JString(s) => s }
      .getOrElse(fail("no metaData action in commit 0"))
    parse(schemaString) \ "fields" match {
      case JArray(fields) => fields.map(f => ((f \ "name").values.toString, (f \ "type").values.toString))
      case other          => fail(s"unexpected schemaString shape: $other")
    }
  }

  /** Read every data row back out of the table's Parquet files (physical schema == logical here:
    * no partitioning, no column mapping), as one Map per row keyed by column name.
    */
  private def readRows(tablePath: String): List[Map[String, Any]] = {
    val engine = DefaultEngine.create(new Configuration())
    val parquetFiles = new File(tablePath)
      .listFiles()
      .filter(f => f.isFile && f.getName.endsWith(".parquet"))
      .sortBy(_.getName)
      .iterator
      .map(f => FileStatus.of(f.getAbsolutePath, f.length(), f.lastModified()))

    val fileIter = new CloseableIterator[FileStatus] {
      override def hasNext: Boolean = parquetFiles.hasNext
      override def next(): FileStatus = parquetFiles.next()
      override def close(): Unit = ()
    }

    val batches = engine.getParquetHandler.readParquetFiles(fileIter, kernelSchema, java.util.Optional.empty())
    val rows = List.newBuilder[Map[String, Any]]
    while (batches.hasNext) {
      val batch = batches.next()
      val names = (0 until kernelSchema.length()).map(kernelSchema.at(_).getName)
      (0 until batch.getSize).foreach { row =>
        rows += names.zipWithIndex.map { case (name, ord) =>
          val vec = batch.getColumnVector(ord)
          val value: Any =
            if (vec.isNullAt(row)) null
            else
              vec.getDataType match {
                case _: StringType  => vec.getString(row)
                case _: IntegerType => vec.getInt(row)
                case _: LongType    => vec.getLong(row)
                case _: DoubleType  => vec.getDouble(row)
                case _: BooleanType => vec.getBoolean(row)
                case other          => fail(s"unexpected type $other")
              }
          name -> value
        }.toMap
      }
    }
    batches.close()
    rows.result()
  }

  "TypedDeltaBatchWriter" should "create the table with meta columns then declared columns, in declaration order" in {
    val tablePath = Files.createTempDirectory("jqp-typed-schema").resolve("delta").toString
    val writer    = new TypedDeltaBatchWriter(tablePath, schema)

    writer.appendBatch(Seq(msg("a", parse("""{"order_id":"o-1"}"""))), transactionVersion = 1L)

    commitZeroSchemaFields(tablePath) shouldBe List(
      "_id"                 -> "string",
      "_event_id"           -> "string",
      "_original_timestamp" -> "long",
      "_processed_at"       -> "long",
      "_source_event_id"    -> "string",
      "_operation"          -> "string",
      "order_id"            -> "string",
      "qty"                 -> "integer",
      "epoch"               -> "long",
      "amount"              -> "double",
      "active"              -> "boolean",
      "items"               -> "string" // json columns are physically STRING
    )
  }

  it should "round-trip every primitive type and store json columns as compact JSON" in {
    val tablePath = Files.createTempDirectory("jqp-typed-values").resolve("delta").toString
    val writer    = new TypedDeltaBatchWriter(tablePath, schema)

    val doc = parse(
      """{"order_id":"o-1","qty":3,"epoch":1719800000000,"amount":12.5,"active":true,
        |"items":[{"sku":"x","qty":1},{"sku":"y","qty":2}]}""".stripMargin
    )
    writer.appendBatch(Seq(msg("a", doc, docId = Some("65f0a1b2c3d4e5f6a7b8c9d0"))), transactionVersion = 1L)

    val row = readRows(tablePath).loneElement
    row("_id") shouldBe "65f0a1b2c3d4e5f6a7b8c9d0"
    row("_event_id") shouldBe "a"
    row("_original_timestamp") shouldBe 1L
    row("_processed_at") shouldBe 2L
    row("_source_event_id") shouldBe "src-a"
    row("_operation") shouldBe "insert"
    row("order_id") shouldBe "o-1"
    row("qty") shouldBe 3
    row("epoch") shouldBe 1719800000000L
    row("amount") shouldBe 12.5
    row("active") shouldBe true
    row("items") shouldBe """[{"sku":"x","qty":1},{"sku":"y","qty":2}]"""
  }

  it should "land delete events as rows with null data columns and _operation=delete" in {
    val tablePath = Files.createTempDirectory("jqp-typed-delete").resolve("delta").toString
    val writer    = new TypedDeltaBatchWriter(tablePath, schema)

    // A delete envelope has no `document`, so the transform's j/fld expressions all yield
    // JNothing — the output document is effectively empty. The _id from documentKey survives.
    writer.appendBatch(
      Seq(msg("d", JObject(), operation = "delete", docId = Some("65f0deleted0000000000000"))),
      transactionVersion = 1L
    )

    val row = readRows(tablePath).loneElement
    row("_operation") shouldBe "delete"
    row("_id") shouldBe "65f0deleted0000000000000" // the delete row still identifies the document
    schema.columns.foreach(c => assert(row(c.name) == null, s"expected null for ${c.name}"))
  }

  it should "store NULL for a type-mismatched cell without failing the batch" in {
    val tablePath = Files.createTempDirectory("jqp-typed-mismatch").resolve("delta").toString
    val writer    = new TypedDeltaBatchWriter(tablePath, schema)

    // amount is declared double but arrives as a string; active declared boolean, arrives numeric.
    val doc = parse("""{"order_id":"o-2","qty":1,"epoch":5,"amount":"12.50","active":1}""")
    writer.appendBatch(Seq(msg("m", doc)), transactionVersion = 1L)

    val row = readRows(tablePath).loneElement
    row("order_id") shouldBe "o-2" // good cells still land
    assert(row("amount") == null)
    assert(row("active") == null)
  }

  it should "keep the exactly-once guarantee: a replayed transactionVersion is a no-op" in {
    val tablePath = Files.createTempDirectory("jqp-typed-idem").resolve("delta").toString
    val writer    = new TypedDeltaBatchWriter(tablePath, schema)

    val batch = Seq(msg("a", parse("""{"order_id":"o-1"}""")))
    writer.appendBatch(batch, transactionVersion = 5L)
    writer.appendBatch(batch, transactionVersion = 5L) // replay
    writer.appendBatch(batch, transactionVersion = 3L) // stale

    readRows(tablePath) should have size 1
  }

  // --- partitioning ---

  /** All add actions in a commit json: (file path, partitionValues). */
  private def addActions(tablePath: String, version: Int): List[(String, Map[String, String])] = {
    val name = f"$version%020d.json"
    val src  = Source.fromFile(new File(new File(tablePath, "_delta_log"), name))
    val text = try src.mkString finally src.close()
    text.linesIterator
      .map(parse(_) \ "add")
      .collect { case add: JObject =>
        val path = (add \ "path").values.toString
        val parts = add \ "partitionValues" match {
          case JObject(fields) => fields.map { case (k, v) => k -> (if (v == JNull) null else v.values.toString) }.toMap
          case _               => Map.empty[String, String]
        }
        (path, parts)
      }
      .toList
  }

  private def partitionColumnsOfCommitZero(tablePath: String): List[String] = {
    val src  = Source.fromFile(new File(new File(tablePath, "_delta_log"), "00000000000000000000.json"))
    val text = try src.mkString finally src.close()
    text.linesIterator
      .map(parse(_) \ "metaData" \ "partitionColumns")
      .collectFirst { case JArray(cols) => cols.map(_.values.toString) }
      .getOrElse(fail("no metaData action in commit 0"))
  }

  it should "write one batch spanning several partitions as a single partitioned commit" in {
    val tablePath = Files.createTempDirectory("jqp-typed-part").resolve("delta").toString
    val writer    = new TypedDeltaBatchWriter(tablePath, schema, partitionColumns = Seq("order_id"))

    writer.appendBatch(
      Seq(
        msg("a", parse("""{"order_id":"o-1","qty":1}""")),
        msg("b", parse("""{"order_id":"o-2","qty":2}""")),
        msg("c", parse("""{"order_id":"o-1","qty":3}"""))
      ),
      transactionVersion = 1L
    )

    partitionColumnsOfCommitZero(tablePath) shouldBe List("order_id")

    val adds = addActions(tablePath, 0)
    adds.map(_._2("order_id")).toSet shouldBe Set("o-1", "o-2") // one file set per partition value
    adds.foreach { case (path, parts) => path should startWith(s"order_id=${parts("order_id")}") }
    new File(tablePath, "order_id=o-1").isDirectory shouldBe true
    new File(tablePath, "order_id=o-2").isDirectory shouldBe true

    // Still exactly one commit — grouping happens inside the transaction.
    new File(new File(tablePath, "_delta_log"), "00000000000000000001.json").exists() shouldBe false
  }

  it should "land a null partition value in the Hive default partition" in {
    val tablePath = Files.createTempDirectory("jqp-typed-part-null").resolve("delta").toString
    val writer    = new TypedDeltaBatchWriter(tablePath, schema, partitionColumns = Seq("order_id"))

    // order_id missing from the document -> null partition cell (the delete-row case).
    writer.appendBatch(Seq(msg("d", JObject(), operation = "delete")), transactionVersion = 1L)

    val adds = addActions(tablePath, 0)
    adds should have size 1
    adds.head._2("order_id") shouldBe null
  }

  it should "keep idempotent replays a no-op for partitioned tables" in {
    val tablePath = Files.createTempDirectory("jqp-typed-part-idem").resolve("delta").toString
    val writer    = new TypedDeltaBatchWriter(tablePath, schema, partitionColumns = Seq("order_id"))

    val batch = Seq(msg("a", parse("""{"order_id":"o-1"}""")))
    writer.appendBatch(batch, transactionVersion = 5L)
    writer.appendBatch(batch, transactionVersion = 5L) // replay
    new File(new File(tablePath, "_delta_log"), "00000000000000000001.json").exists() shouldBe false
  }

  it should "refuse to append when partitionBy does not match the existing table's partitioning" in {
    val tablePath = Files.createTempDirectory("jqp-typed-part-guard").resolve("delta").toString
    new TypedDeltaBatchWriter(tablePath, schema, partitionColumns = Seq("order_id"))
      .appendBatch(Seq(msg("a", parse("""{"order_id":"o-1"}"""))), transactionVersion = 1L)

    val unpartitioned = new TypedDeltaBatchWriter(tablePath, schema)
    val ex = the[IllegalStateException] thrownBy
      unpartitioned.appendBatch(Seq(msg("b", parse("""{"order_id":"o-2"}"""))), transactionVersion = 2L)
    ex.getMessage should include("order_id")
  }

  it should "reject a partitionBy column that is not in the table schema" in {
    val tablePath = Files.createTempDirectory("jqp-typed-part-badcol").resolve("delta").toString
    val writer    = new TypedDeltaBatchWriter(tablePath, schema, partitionColumns = Seq("nope"))
    val ex = the[IllegalArgumentException] thrownBy
      writer.appendBatch(Seq(msg("a", JObject())), transactionVersion = 1L)
    ex.getMessage should include("nope")
  }

  it should "refuse to append into an existing table whose columns do not match the declared schema" in {
    val tablePath = Files.createTempDirectory("jqp-typed-guard").resolve("delta").toString
    new TypedDeltaBatchWriter(tablePath, schema)
      .appendBatch(Seq(msg("a", parse("""{"order_id":"o-1"}"""))), transactionVersion = 1L)

    val other  = DeclaredSchema(List(ColumnDef("something_else", ColumnType.StringT)))
    val writer = new TypedDeltaBatchWriter(tablePath, other)
    val ex = the[IllegalStateException] thrownBy
      writer.appendBatch(Seq(msg("b", JObject())), transactionVersion = 2L)
    ex.getMessage should include("something_else")
  }
}
