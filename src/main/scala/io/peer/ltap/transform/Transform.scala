package io.peer.ltap.transform

import io.peer.ltap.jflow.annotation.JsonTypeHint
import io.peer.ltap.jflow.json.FieldExpr
import org.json4s.{JArray, JObject, JValue}

/** A JSON-to-JSON transform: maps one input document to zero, one, or many output documents.
  *
  * Parsed from a `transform` config section via json4s `@JsonTypeHint` dispatch on the `type`
  * attribute (see `io.peer.ltap.config.PipelineFormats`), the same mechanism the jflow `j/...`
  * expression DSL uses. The fields are jflow [[FieldExpr]]s, so a transform composes the expression
  * language with the document-shaping (map / explode) logic.
  */
trait Transform {
  def transform(input: JValue): List[JValue]
}

/** `map`: one output document, built by evaluating each `fields` expression against the input. */
@JsonTypeHint("map")
case class FieldMapTransform(fields: Map[String, FieldExpr]) extends Transform {
  override def transform(input: JValue): List[JValue] =
    List(JObject(fields.map { case (key, expr) => key -> expr.eval(input) }.toList))
}

/** `explode`: one output document per element of the array at `path`. Each element is bound under
  * the alias key `as` (merged into the original document) before `fields` is evaluated, so repeated
  * fields read from the root and element fields read via the alias. An empty / missing / non-array
  * path yields **zero** documents (Spark `explode()` semantics). */
@JsonTypeHint("explode")
case class ExplodeTransform(path: String, as: String, fields: Map[String, FieldExpr]) extends Transform {
  override def transform(input: JValue): List[JValue] =
    path.split('.').foldLeft(input)((acc, key) => acc \ key) match {
      case JArray(items) => items.map(item => evalFields(input merge JObject(as -> item)))
      case _             => Nil
    }

  private def evalFields(in: JValue): JValue =
    JObject(fields.map { case (key, expr) => key -> expr.eval(in) }.toList)
}
