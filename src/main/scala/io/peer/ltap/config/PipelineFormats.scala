package io.peer.ltap.config

import io.peer.ltap.jflow.config.{CustomTypeHints, JFlowFormats}
import io.peer.ltap.producer.{DemoSource, MongoSource}
import io.peer.ltap.transform.{ExplodeTransform, FieldMapTransform}
import io.peer.ltap.writer.{DeclaredSchemaSerializer, DeltaWriter}
import org.json4s.{DefaultFormats, Formats, TypeHints}

/** json4s formats for the pipeline config's polymorphic `source` (producer) and `target` (writer)
  * sections. Dispatch is on the `type` attribute via the same `@JsonTypeHint` / [[CustomTypeHints]]
  * mechanism the jflow transform DSL uses — so adding a new source/writer kind is just a new
  * annotated case class plus one entry here.
  *
  * Keep [[hintsMap]] in sync with the `@JsonTypeHint` annotations on the [[io.peer.ltap.producer.Source]]
  * and [[io.peer.ltap.writer.Writer]] subclasses.
  */
object PipelineFormats {

  val hintsMap: Map[String, Class[_]] = Map(
    "mongodb" -> classOf[MongoSource],
    "mongo"   -> classOf[MongoSource], // alias
    "demo"    -> classOf[DemoSource],
    "map" -> classOf[FieldMapTransform],
    "explode" -> classOf[ExplodeTransform],
    "delta"   -> classOf[DeltaWriter]
  )

  val exprHintsMap  = JFlowFormats.hintsMap

  val instance: Formats = new DefaultFormats {
    override val typeHints: TypeHints = CustomTypeHints(hintsMap ++ exprHintsMap)
  } + DeclaredSchemaSerializer // typed delta targets: ordered `schema` object -> DeclaredSchema
}
