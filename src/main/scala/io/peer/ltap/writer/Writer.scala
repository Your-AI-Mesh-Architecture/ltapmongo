package io.peer.ltap.writer

import io.peer.ltap.delta.{BatchWriter, DeltaBatchWriter, TypedDeltaBatchWriter}
import io.peer.ltap.jflow.annotation.JsonTypeHint
import io.peer.ltap.queue.ConsumerOffsetStore

/** Declarative config for a pipeline target (the writer side).
  *
  * Parsed from the `target` section of the pipeline config via json4s `@JsonTypeHint` dispatch on
  * the `type` attribute — the same type-hint mechanism the jflow transform DSL uses (see
  * `io.peer.ltap.config.PipelineFormats`). Each concrete writer maps to a runtime sink in `Main`.
  */
sealed trait Writer {
  def batchWriter(consumerOffsetStore: Option[ConsumerOffsetStore],appId : String): BatchWriter
}



/** Append to a Delta table at `path`. `appId` overrides the idempotency application id (defaults
  * to a per-output id wired in `Main`); it namespaces the exactly-once transaction log per leg.
  *
  * With a declared `schema` (an ordered `{ "column": "type", ... }` object — see [[DeclaredSchema]])
  * the transformed document lands as real typed columns plus underscore-prefixed meta columns.
  * Without one, the legacy behavior applies: the whole document as a single JSON-string `payload`
  * column.
  *
  * `path` may be a bare local path (testing) or any Hadoop FileSystem URI — `s3a://`, `gs://`,
  * `abfss://` — with the matching connector jar on the classpath. `hadoopConf` passes FileSystem
  * properties (credentials, endpoints, ...) straight to the Hadoop Configuration.
  *
  * `partitionBy` lists table columns (declared or meta, e.g. `_operation`) to Hive-partition the
  * table by, applied at table creation; absent → un-partitioned. For derived partitions (a date
  * from a timestamp, ...), compute the value as a transform field and partition on that column.
  */
@JsonTypeHint("delta")
final case class DeltaWriter(
    path: String,
    schema: Option[DeclaredSchema] = None,
    hadoopConf: Option[Map[String, String]] = None,
    partitionBy: Option[List[String]] = None
) extends Writer {
  override def batchWriter(consumerOffsetStore: Option[ConsumerOffsetStore], appId: String): BatchWriter = {
    val conf  = hadoopConf.getOrElse(Map.empty)
    val parts = partitionBy.getOrElse(Nil)
    schema match {
      case Some(declared) => new TypedDeltaBatchWriter(path, declared, consumerOffsetStore, appId, conf, parts)
      case None           => new DeltaBatchWriter(path, consumerOffsetStore, appId, conf, parts)
    }
  }
}
