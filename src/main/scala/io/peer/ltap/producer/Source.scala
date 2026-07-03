package io.peer.ltap.producer

import io.peer.ltap.jflow.annotation.JsonTypeHint
import io.peer.ltap.queue.JsonQueueStore

/** Declarative config for a pipeline source (the producer side).
  *
  * Parsed from the `source` section of the pipeline config via json4s `@JsonTypeHint` dispatch on
  * the `type` attribute — the same type-hint mechanism the jflow transform DSL uses (see
  * `io.peer.ltap.config.PipelineFormats`). Each concrete source maps to a runtime [[Producer]] in
  * `Main`.
  */
sealed trait Source {
  def writer(jsonQueueStore: JsonQueueStore,checkpointStore: CheckpointStore):Producer
}

/** Resolve a connection string from an inline `uri`, else the env var named by `uriEnv` — the
  * shared "keep secrets out of the committed config" pattern used by [[MongoSource]] and
  * [[MongoCheckpointDef]].
  */
object EnvUri {
  def resolve(uri: Option[String], uriEnv: Option[String], what: String, env: Map[String, String]): String =
    uri
      .orElse(uriEnv.map(k =>
        env.getOrElse(k, throw new IllegalArgumentException(s"$what: env var '$k' (uriEnv) is not set"))))
      .getOrElse(throw new IllegalArgumentException(s"$what needs 'uri' or 'uriEnv'"))
}

/** A MongoDB change-stream source. The connection string is given either inline as `uri` or,
  * to keep secrets out of the committed config, as the name of an env var via `uriEnv`. */
@JsonTypeHint("mongodb")
final case class MongoSource(
    database: String,
    uri: Option[String] = None,
    uriEnv: Option[String] = None,
    collection: Option[String] = None
) extends Source {

  /** Resolve the connection string from `uri`, else the env var named by `uriEnv`. */
  def connectionUri(env: Map[String, String]): String =
    EnvUri.resolve(uri, uriEnv, what = "mongodb source", env)

  override def writer(queueStore: JsonQueueStore, checkpointStore: CheckpointStore): Producer =
    new MongoChangeStreamProducer(
      uri = connectionUri(sys.env),
      database = database,
      collection = collection,
      queueStore = queueStore,
      checkpointStore = checkpointStore
    )
}

/** A built-in publisher of synthetic order documents, for running without a real source. */
@JsonTypeHint("demo")
final case class DemoSource(count: Option[Int] = None, intervalMillis: Option[Long] = None) extends Source {
  def countOrDefault: Int          = count.getOrElse(25)
  def intervalOrDefault: Long      = intervalMillis.getOrElse(300L)

  override def writer(jsonQueueStore: JsonQueueStore, checkpointStore: CheckpointStore): Producer = {
    new DemoProducer(jsonQueueStore, countOrDefault, intervalOrDefault)
  }
}
