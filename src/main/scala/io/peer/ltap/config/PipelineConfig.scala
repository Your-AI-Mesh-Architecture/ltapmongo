package io.peer.ltap.config

import io.peer.ltap.producer.{CheckpointStoreDef, FileCheckpointDef, MongoCheckpointDef, Source}
import io.peer.ltap.sink.Sink
import org.json4s._
import org.json4s.native.JsonMethods

/** Declarative description of the whole topology, loaded from a single JSON file.
  *
  * The file is a JSON array of pipelines (an object `{ "pipelines": [...] }` is also accepted). Each
  * pipeline has one `source` and a list of `sinks`; one source read fans out to every sink, and
  * each sink runs as its own Pekko stream (see `Main`). A sink bundles a `transform` and a `target`
  * (writer):
  *
  * {{{
  * [
  *   {
  *     "name": "orders",
  *     "source": { "type": "mongodb", "uriEnv": "MONGO_URI", "database": "test", "collection": "orders" },
  *     "sinks": [
  *       { "name": "a",
  *         "transform": { "type": "map", "fields": { ... } },
  *         "target": { "type": "delta", "path": "data/delta-a",
  *                     "schema": { "order_id": "long", "amount": "double", "items": "json" } } },
  *       { "name": "b",
  *         "transform": { "type": "explode", "path": "items", "as": "item", "fields": { ... } },
  *         "target": { "type": "delta", "path": "data/delta-b" } }
  *     ]
  *   }
  * ]
  * }}}
  *
  * Every polymorphic section — `source` ([[io.peer.ltap.producer.Source]]), each sink's `transform`
  * ([[io.peer.ltap.transform.Transform]]) and `target` ([[io.peer.ltap.writer.Writer]]), and the
  * jflow `j/...` expressions inside a transform — is parsed via json4s `@JsonTypeHint` extraction on
  * the `type` attribute, using the single [[PipelineFormats]] (which merges the pipeline hints with
  * the jflow expression hints). Only the array/object envelope and the pipeline-level knobs are read
  * by hand here.
  */
object PipelineConfig {

  private implicit val formats: Formats = PipelineFormats.instance

  final case class PipelineDef(
      name: String,
      source: Source,
      sinks: List[Sink],
      queuePath: String,
      maxBatchSize: Int,
      maxBatchAgeMillis: Long,
      pollIntervalMillis: Long
  )

  /** The whole config file: the pipelines plus the topology-wide checkpoint store (file by
    * default; a `checkpointStore` section in the object form selects the MongoDB backend).
    */
  final case class Topology(checkpointStore: CheckpointStoreDef, pipelines: List[PipelineDef])

  /** The raw shape json4s extracts straight from JSON via the implicit [[PipelineFormats]] — the
    * whole tree (source, each sink's transform/target, and the nested jflow expressions) is resolved
    * by `@JsonTypeHint` dispatch. Optional scalars stay `Option` so [[normalize]] can apply the
    * cross-field / constant defaults json4s can't express on its own. */
  private final case class PipelineDefRaw(
      name: String,
      source: Source,
      sinks: Option[List[Sink]] = None,
      outputs: Option[List[Sink]] = None, // alias for sinks
      queuePath: Option[String] = None,
      maxBatchSize: Option[Int] = None,
      maxBatchAgeMillis: Option[Long] = None,
      pollIntervalMillis: Option[Long] = None
  )

  // --- pipeline-level defaults ---
  private val DefaultMaxBatchSize       = 10
  private val DefaultMaxBatchAgeMillis  = 5000L
  private val DefaultPollIntervalMillis = 200L

  /** Parse the config text into pipeline definitions (ignores the `checkpointStore` section —
    * use [[parseTopology]] for the full picture).
    */
  def parse(text: String): List[PipelineDef] = parseTopology(text).pipelines

  /** Parse the whole config: the pipelines plus the optional top-level `checkpointStore`.
    *
    * Each pipeline entry is produced by a single `extract[PipelineDefRaw]` through the implicit
    * [[PipelineFormats]]; only the array-or-`{pipelines}` envelope, the `checkpointStore` section,
    * and the field-derived defaults (which json4s cannot express) are handled here.
    */
  def parseTopology(text: String): Topology = {
    val root    = parseJson(text)
    val entries = envelope(root)
    if (entries.isEmpty) throw err("config contains no pipelines")
    val pipelines = entries.zipWithIndex.map { case (j, i) =>
      val raw =
        try j.extract[PipelineDefRaw]
        catch { case e: Exception => throw err(s"pipeline #${i + 1}: ${rootMessage(e)}") }
      normalize(raw)
    }
    Topology(checkpointStoreDef(root), pipelines)
  }

  /** Read the optional top-level `checkpointStore` section (object form only). Parsed by hand —
    * the flat type-hint map already claims `"mongodb"` for the source — with a plain match on
    * `type`: `"file"` (the default when the section is absent) or `"mongodb"`.
    */
  private def checkpointStoreDef(root: JValue): CheckpointStoreDef =
    root \ "checkpointStore" match {
      case JNothing | JNull => FileCheckpointDef()
      case section: JObject =>
        section \ "type" match {
          case JString("file") | JNothing => FileCheckpointDef((section \ "path").extractOpt[String])
          case JString("mongodb") | JString("mongo") =>
            MongoCheckpointDef(
              database = (section \ "database")
                .extractOpt[String]
                .getOrElse(throw err("checkpointStore of type 'mongodb' needs a 'database'")),
              uri = (section \ "uri").extractOpt[String],
              uriEnv = (section \ "uriEnv").extractOpt[String],
              collection = (section \ "collection").extractOpt[String]
            )
          case JString(other) => throw err(s"unknown checkpointStore type '$other' (expected 'file' or 'mongodb')")
          case other          => throw err(s"checkpointStore 'type' must be a string, got $other")
        }
      case other => throw err(s"'checkpointStore' must be an object, got $other")
    }

  /** Unwrap the top level: a bare array of pipelines, or `{ "pipelines": [...] }`. */
  private def envelope(root: JValue): List[JValue] = root match {
    case JArray(items) => items
    case obj: JObject =>
      obj \ "pipelines" match {
        case JArray(items) => items
        case _             => throw err("top-level object must have a 'pipelines' array")
      }
    case _ => throw err("config must be a JSON array of pipelines or { \"pipelines\": [...] }")
  }

  /** Apply the defaults json4s can't: the `name`-derived `queuePath`, the `sinks`/`outputs` alias,
    * and the constant scalar defaults. */
  private def normalize(raw: PipelineDefRaw): PipelineDef = {
    val sinks = raw.sinks
      .orElse(raw.outputs)
      .filter(_.nonEmpty)
      .getOrElse(throw err(s"pipeline '${raw.name}' needs a non-empty 'sinks' array"))
    PipelineDef(
      name = raw.name,
      source = raw.source,
      sinks = sinks,
      queuePath = raw.queuePath.getOrElse(s"data/queues/${raw.name}"),
      maxBatchSize = raw.maxBatchSize.getOrElse(DefaultMaxBatchSize),
      maxBatchAgeMillis = raw.maxBatchAgeMillis.getOrElse(DefaultMaxBatchAgeMillis),
      pollIntervalMillis = raw.pollIntervalMillis.getOrElse(DefaultPollIntervalMillis)
    )
  }

  /** json4s wraps exceptions thrown inside custom serializers as MappingException("unknown error",
    * cause) — walk the cause chain so the config error the user sees is the meaningful one (e.g. a
    * DeclaredSchema validation message), not the wrapper's.
    */
  private def rootMessage(e: Throwable): String =
    Iterator
      .iterate[Throwable](e)(_.getCause)
      .takeWhile(_ != null)
      .map(_.getMessage)
      .filter(m => m != null && m != "unknown error")
      .foldLeft(Option.empty[String])((_, m) => Some(m)) // last meaningful message = deepest cause
      .getOrElse(String.valueOf(e.getMessage))

  private def parseJson(text: String): JValue =
    try JsonMethods.parse(text)
    catch { case e: Exception => throw err(s"invalid JSON: ${e.getMessage}") }

  private def err(msg: String): IllegalArgumentException =
    new IllegalArgumentException(s"Invalid pipeline config: $msg")
}
