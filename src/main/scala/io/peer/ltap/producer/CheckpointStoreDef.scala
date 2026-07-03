package io.peer.ltap.producer

/** Declarative config for the topology-wide checkpoint store, from the optional top-level
  * `checkpointStore` section of the pipeline config:
  *
  * {{{
  * { "checkpointStore": { "type": "mongodb", "uriEnv": "MONGO_URI",
  *                        "database": "test", "collection": "pipeline_checkpoints" },
  *   "pipelines": [ ... ] }
  * }}}
  *
  * or `{ "type": "file", "path": "data/checkpoints" }`. When the section is absent, the default is
  * a file store at the `CHECKPOINT_PATH` env var (or `data/checkpoints`).
  *
  * Parsed by hand in `PipelineConfig` rather than via `@JsonTypeHint` dispatch — the flat hint map
  * already claims `"mongodb"` for [[MongoSource]].
  */
sealed trait CheckpointStoreDef {
  def build(env: Map[String, String]): CheckpointStore
}

/** Local one-file-per-key store; `path` defaults to `CHECKPOINT_PATH` env or `data/checkpoints`. */
final case class FileCheckpointDef(path: Option[String] = None) extends CheckpointStoreDef {
  override def build(env: Map[String, String]): CheckpointStore =
    new FileCheckpointStore(path.orElse(env.get("CHECKPOINT_PATH")).getOrElse("data/checkpoints"))
}

/** MongoDB collection store; connection string inline as `uri` or via the env var named `uriEnv`. */
final case class MongoCheckpointDef(
    database: String,
    uri: Option[String] = None,
    uriEnv: Option[String] = None,
    collection: Option[String] = None
) extends CheckpointStoreDef {

  def connectionUri(env: Map[String, String]): String =
    EnvUri.resolve(uri, uriEnv, what = "mongodb checkpointStore", env)

  override def build(env: Map[String, String]): CheckpointStore =
    new MongoCheckpointStore(
      uri = connectionUri(env),
      database = database,
      collection = collection.getOrElse("pipeline_checkpoints")
    )
}
