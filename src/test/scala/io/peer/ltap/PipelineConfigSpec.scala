package io.peer.ltap

import io.peer.ltap.config.PipelineConfig
import io.peer.ltap.producer.{DemoSource, FileCheckpointDef, MongoCheckpointDef, MongoSource}
import io.peer.ltap.transform.{ExplodeTransform, FieldMapTransform}
import io.peer.ltap.writer.{ColumnDef, ColumnType, DeclaredSchema, DeltaWriter}
import org.json4s.native.JsonMethods.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class PipelineConfigSpec extends AnyFlatSpec with Matchers {

  private val arrayForm =
    """[
      |  {
      |    "name": "orders",
      |    "source": { "type": "demo", "count": 5, "intervalMillis": 100 },
      |    "sinks": [
      |      { "name": "a",
      |        "transform": { "type": "map",
      |                       "fields": { "order_id": {"type":"j/fld","field":"orderId"} } },
      |        "target": { "type": "delta", "path": "data/delta-a" } },
      |      { "name": "b",
      |        "transform": { "type": "explode", "path": "items", "as": "item",
      |                       "fields": { "sku": {"type":"j/fld","field":"item.sku"} } },
      |        "target": { "type": "delta", "path": "data/delta-b", "appId": "custom-app" } }
      |    ]
      |  }
      |]""".stripMargin

  "PipelineConfig" should "parse the array form with a demo source and two sinks" in {
    val defs = PipelineConfig.parse(arrayForm)
    defs should have size 1
    val p = defs.head
    p.name shouldBe "orders"
    p.source shouldBe DemoSource(Some(5), Some(100))
    p.queuePath shouldBe "data/queues/orders" // default derived from name
    p.maxBatchSize shouldBe 10                  // default
    p.sinks.map(_.name) shouldBe List("a", "b")
    p.sinks(1).target shouldBe DeltaWriter("data/delta-b")
  }

  it should "parse each sink's transform via type hints (map / explode)" in {
    val sinks = PipelineConfig.parse(arrayForm).head.sinks
    sinks.head.transform shouldBe a[FieldMapTransform]
    sinks(1).transform shouldBe an[ExplodeTransform]

    // the parsed map transform actually evaluates its jflow expressions
    val out = sinks.head.transform.transform(parse("""{"orderId": 42}"""))
    out should have size 1
    (out.head \ "order_id").values shouldBe BigInt(42)

    // the parsed explode transform fans one doc into one per array element
    val exploded = sinks(1).transform.transform(parse("""{"items":[{"sku":"x"},{"sku":"y"}]}"""))
    exploded.map(j => (j \ "sku").values) shouldBe List("x", "y")
  }

  it should "accept the { pipelines: [...] } object form" in {
    val objForm = s"""{ "pipelines": $arrayForm }"""
    PipelineConfig.parse(objForm) should have size 1
  }

  it should "parse a mongodb source via its type hint and resolve uri from uriEnv" in {
    val cfg =
      """[{ "name": "m", "source": { "type": "mongodb", "uriEnv": "MY_MONGO", "database": "db", "collection": "c" },
        |   "sinks": [{ "name": "o", "transform": { "type": "map", "fields": { "x": {"type":"j/fld","field":"x"} } },
        |              "target": { "type": "delta", "path": "p" } }] }]""".stripMargin
    val src = PipelineConfig.parse(cfg).head.source.asInstanceOf[MongoSource]
    src shouldBe MongoSource("db", uri = None, uriEnv = Some("MY_MONGO"), collection = Some("c"))
    src.connectionUri(Map("MY_MONGO" -> "mongodb://host:27017")) shouldBe "mongodb://host:27017"
  }

  it should "fail clearly when a mongodb source has neither uri nor uriEnv" in {
    val cfg =
      """[{ "name": "m", "source": { "type": "mongodb", "database": "db" },
        |   "sinks": [{ "name": "o", "transform": { "type": "map", "fields": { "x": {"type":"j/fld","field":"x"} } },
        |              "target": { "type": "delta", "path": "p" } }] }]""".stripMargin
    val src = PipelineConfig.parse(cfg).head.source.asInstanceOf[MongoSource]
    val ex = the[IllegalArgumentException] thrownBy src.connectionUri(Map.empty)
    ex.getMessage should include("uri")
  }

  it should "reject an unknown source type" in {
    val cfg =
      """[{ "name": "m", "source": { "type": "kafka", "topic": "t" },
        |   "sinks": [{ "name": "o", "transform": { "type": "map", "fields": { "x": {"type":"j/fld","field":"x"} } },
        |              "target": { "type": "delta", "path": "p" } }] }]""".stripMargin
    an[IllegalArgumentException] should be thrownBy PipelineConfig.parse(cfg)
  }

  it should "accept 'outputs' as an alias for 'sinks'" in {
    val cfg = arrayForm.replace("\"sinks\"", "\"outputs\"")
    PipelineConfig.parse(cfg).head.sinks.map(_.name) shouldBe List("a", "b")
  }

  // --- typed delta targets (declared `schema`) ---

  private def cfgWithTargetSchema(schemaJson: String) =
    s"""[{ "name": "t", "source": { "type": "demo" },
       |   "sinks": [{ "name": "o", "transform": { "type": "map", "fields": { "x": {"type":"j/fld","field":"x"} } },
       |              "target": { "type": "delta", "path": "p", "schema": $schemaJson } }] }]""".stripMargin

  it should "leave schema as None when a delta target declares none (legacy mode)" in {
    PipelineConfig.parse(arrayForm).head.sinks.head.target shouldBe DeltaWriter("data/delta-a", schema = None)
  }

  it should "parse a delta target's schema preserving declaration order" in {
    // enough columns that a Map-based extraction would visibly scramble them
    val cfg = cfgWithTargetSchema(
      """{ "z_last": "string", "amount": "double", "qty": "int",
        |  "epoch": "long", "active": "boolean", "items": "json", "a_first": "string" }""".stripMargin
    )
    val target = PipelineConfig.parse(cfg).head.sinks.head.target.asInstanceOf[DeltaWriter]
    target.schema.get.columns shouldBe List(
      ColumnDef("z_last", ColumnType.StringT),
      ColumnDef("amount", ColumnType.DoubleT),
      ColumnDef("qty", ColumnType.IntT),
      ColumnDef("epoch", ColumnType.LongT),
      ColumnDef("active", ColumnType.BooleanT),
      ColumnDef("items", ColumnType.JsonT),
      ColumnDef("a_first", ColumnType.StringT)
    )
  }

  it should "reject an unknown column type in a delta target schema" in {
    val ex = the[IllegalArgumentException] thrownBy
      PipelineConfig.parse(cfgWithTargetSchema("""{ "x": "varchar" }"""))
    ex.getMessage should include("varchar")
  }

  it should "reject a schema column that collides with a reserved meta column" in {
    val ex = the[IllegalArgumentException] thrownBy
      PipelineConfig.parse(cfgWithTargetSchema("""{ "_operation": "string" }"""))
    ex.getMessage should include("_operation")
  }

  it should "reject duplicate schema columns" in {
    an[IllegalArgumentException] should be thrownBy
      DeclaredSchema(List(ColumnDef("x", ColumnType.StringT), ColumnDef("x", ColumnType.LongT)))
  }

  it should "parse partitionBy on a delta target, defaulting to None" in {
    val cfg =
      s"""[{ "name": "t", "source": { "type": "demo" },
         |   "sinks": [{ "name": "o", "transform": { "type": "map", "fields": { "x": {"type":"j/fld","field":"x"} } },
         |              "target": { "type": "delta", "path": "p",
         |                          "schema": { "x": "string", "day": "string" },
         |                          "partitionBy": ["day", "x"] } }] }]""".stripMargin
    val target = PipelineConfig.parse(cfg).head.sinks.head.target.asInstanceOf[DeltaWriter]
    target.partitionBy shouldBe Some(List("day", "x")) // order preserved
    // absent -> None (un-partitioned)
    PipelineConfig.parse(arrayForm).head.sinks.head.target.asInstanceOf[DeltaWriter].partitionBy shouldBe None
  }

  it should "reject a schema column named _id (retained by default)" in {
    val ex = the[IllegalArgumentException] thrownBy
      PipelineConfig.parse(cfgWithTargetSchema("""{ "_id": "string" }"""))
    ex.getMessage should include("_id")
  }

  // --- top-level checkpointStore section ---

  it should "default to a file checkpoint store when the section is absent" in {
    PipelineConfig.parseTopology(arrayForm).checkpointStore shouldBe FileCheckpointDef()
    val objForm = s"""{ "pipelines": $arrayForm }"""
    PipelineConfig.parseTopology(objForm).checkpointStore shouldBe FileCheckpointDef()
  }

  it should "parse a file checkpoint store with an explicit path" in {
    val cfg = s"""{ "checkpointStore": { "type": "file", "path": "/var/ckpt" }, "pipelines": $arrayForm }"""
    PipelineConfig.parseTopology(cfg).checkpointStore shouldBe FileCheckpointDef(Some("/var/ckpt"))
  }

  it should "parse a mongodb checkpoint store and resolve its uri from uriEnv" in {
    val cfg =
      s"""{ "checkpointStore": { "type": "mongodb", "uriEnv": "CKPT_MONGO", "database": "meta", "collection": "ckpts" },
         |  "pipelines": $arrayForm }""".stripMargin
    val def_ = PipelineConfig.parseTopology(cfg).checkpointStore.asInstanceOf[MongoCheckpointDef]
    def_ shouldBe MongoCheckpointDef("meta", uri = None, uriEnv = Some("CKPT_MONGO"), collection = Some("ckpts"))
    def_.connectionUri(Map("CKPT_MONGO" -> "mongodb://host:27017")) shouldBe "mongodb://host:27017"
    an[IllegalArgumentException] should be thrownBy def_.connectionUri(Map.empty)
  }

  it should "reject an unknown checkpointStore type" in {
    val cfg = s"""{ "checkpointStore": { "type": "redis" }, "pipelines": $arrayForm }"""
    val ex  = the[IllegalArgumentException] thrownBy PipelineConfig.parseTopology(cfg)
    ex.getMessage should include("redis")
  }

  it should "parse a YAML config (k8s ConfigMap shape) via the YAML->JSON bridge" in {
    val yaml =
      """checkpointStore:
        |  type: mongodb
        |  uriEnv: MONGO_URI
        |  database: meta
        |pipelines:
        |  - name: orders
        |    source:
        |      type: mongodb
        |      uriEnv: MONGO_URI
        |      database: test
        |      collection: orders
        |    sinks:
        |      - name: typed
        |        transform:
        |          type: map
        |          fields:
        |            customer: { type: j/fld, field: document.customer }
        |            amount:   { type: j/fld, field: document.amount }
        |        target:
        |          type: delta
        |          path: /app/data/delta/orders
        |          schema:
        |            zz_first: string
        |            customer: string
        |            amount: double
        |          partitionBy: [_operation]
        |""".stripMargin

    val topology = PipelineConfig.parseTopology(io.peer.ltap.config.YamlConfig.toJsonText(yaml))
    topology.checkpointStore shouldBe MongoCheckpointDef("meta", uriEnv = Some("MONGO_URI"))
    val p = topology.pipelines.head
    p.name shouldBe "orders"
    val target = p.sinks.head.target.asInstanceOf[DeltaWriter]
    target.partitionBy shouldBe Some(List("_operation"))
    // YAML mapping order survives the conversion -> schema column order preserved
    target.schema.get.columns.map(_.name) shouldBe List("zz_first", "customer", "amount")
  }
}
