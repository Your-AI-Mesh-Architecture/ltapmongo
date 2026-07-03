package io.peer.ltap.jflow.config

import io.peer.ltap.jflow.json._
import org.json4s.{DefaultFormats, Formats, TypeHints}

/** json4s type-hint dispatch for the pure-JSON jflow transform DSL.
  *
  * This is a trimmed, dependency-light replacement for jflow's original
  * `io.peer.ltap.jflow.config.CustomFormats`. The original discovered `@JsonTypeHint`-annotated
  * classes at runtime via `org.reflections` (scanning packages listed in application.conf) and
  * also wired in the Mongo query/aggregation expression types. Here we only need the pure
  * `FieldExpr` DSL, so we declare a **static** hint -> class map: no reflection, no extra
  * dependency, and it stays robust inside an assembled fat jar where classpath scanning is fragile.
  *
  * Keep [[hintsMap]] in sync with the `@JsonTypeHint` annotations in
  * [[io.peer.ltap.jflow.json.FieldExpr]].
  */
case class CustomTypeHints(hintsMap: Map[String, Class[_]]) extends TypeHints {

  override val typeHintFieldName: String = "type"

  override val hints: List[Class[_]] = hintsMap.values.toList

  override def hintFor(classVal: Class[_]): Option[String] =
    hintsMap.map(_.swap).get(classVal)

  override def classFor(hint: String, parent: Class[_]): Option[Class[_]] =
    hintsMap.get(hint)
}

object JFlowFormats {

  /** Every `FieldExpr` subclass in [[io.peer.ltap.jflow.json.FieldExpr]], keyed by its `@JsonTypeHint`. */
  val hintsMap: Map[String, Class[_]] = Map(
    "j/fld"          -> classOf[JPathExpr],
    "j/const"        -> classOf[ConstExpr],
    "j/upper"        -> classOf[ToUpperExpr],
    "j/lower"        -> classOf[ToLowerExpr],
    "j/trim"         -> classOf[TrimExpr],
    "j/length"       -> classOf[LengthExpr],
    "j/substring"    -> classOf[SubstringExpr],
    "j/replace"      -> classOf[ReplaceExpr],
    "j/replaceRegex" -> classOf[ReplaceRegexExpr],
    "j/concat"       -> classOf[ConcatWSExpr],
    "j/prefix"       -> classOf[PrefixExpr],
    "j/obj"          -> classOf[ObjectExpr],
    "j/toNumber"     -> classOf[toNumberExpr],
    "j/add"          -> classOf[AddExpr],
    "j/arr"          -> classOf[ArrayExpr],
    "j/arrayReduce"  -> classOf[ArrayReduceExpr]
  )

  /** Shared, immutable json4s formats for extracting `FieldExpr` configs. */
  val instance: Formats = new DefaultFormats {
    override val typeHints: TypeHints = CustomTypeHints(hintsMap)
  }
}
