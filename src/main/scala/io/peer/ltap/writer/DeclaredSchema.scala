package io.peer.ltap.writer

import org.json4s._

/** The column type vocabulary for a typed delta target's declared `schema`.
  *
  * Primitives map 1:1 onto Delta Kernel types; `json` means "whatever JSON value sits at this
  * field — subdocument, array, or scalar — serialized compactly into a STRING column". That is
  * the escape hatch for the non-primitive parts of a change-stream document.
  */
sealed abstract class ColumnType(val name: String)

object ColumnType {
  case object StringT  extends ColumnType("string")
  case object IntT     extends ColumnType("int")
  case object LongT    extends ColumnType("long")
  case object DoubleT  extends ColumnType("double")
  case object BooleanT extends ColumnType("boolean")
  case object JsonT    extends ColumnType("json")

  val all: Seq[ColumnType] = Seq(StringT, IntT, LongT, DoubleT, BooleanT, JsonT)

  def parse(s: String): ColumnType =
    all
      .find(_.name == s.trim.toLowerCase)
      .getOrElse(
        throw new IllegalArgumentException(
          s"unknown column type '$s' (expected one of: ${all.map(_.name).mkString(", ")})"
        )
      )
}

final case class ColumnDef(name: String, tpe: ColumnType)

/** The user-declared data columns of a typed delta target, **in declaration order** — the order of
  * the fields in the config's `schema` object becomes the column order of the created table.
  *
  * Validated eagerly so a bad schema fails at config-parse time, not on the first write:
  * non-empty, no duplicate names, and no collision with the writer's reserved meta columns
  * (see [[DeclaredSchema.MetaColumns]]).
  */
final case class DeclaredSchema(columns: List[ColumnDef]) {
  require(columns.nonEmpty, "schema must declare at least one column")

  {
    val dups = columns.groupBy(_.name).collect { case (n, cs) if cs.sizeIs > 1 => n }
    require(dups.isEmpty, s"schema declares duplicate column(s): ${dups.mkString(", ")}")

    val reserved = columns.map(_.name).filter(DeclaredSchema.MetaColumns.contains)
    require(
      reserved.isEmpty,
      s"schema declares reserved meta column(s): ${reserved.mkString(", ")} " +
        s"(reserved: ${DeclaredSchema.MetaColumns.mkString(", ")})"
    )
  }
}

object DeclaredSchema {

  /** Meta columns the typed writer adds ahead of the declared data columns. Underscore-prefixed to
    * keep them out of the user's data namespace. `_id` is the source document's id (from the
    * change-stream `documentKey`), retained by default so delete rows always carry it; `_event_id`
    * is the pipeline's own per-message id.
    */
  val MetaColumns: Seq[String] =
    Seq("_id", "_event_id", "_original_timestamp", "_processed_at", "_source_event_id", "_operation")
}

/** Reads the `schema` object off the raw json4s AST instead of extracting a `Map[String, String]`
  * — `JObject` holds its fields as an ordered `List`, so this is what preserves the user's
  * declaration order as the table's column order.
  */
object DeclaredSchemaSerializer
    extends CustomSerializer[DeclaredSchema](_ =>
      (
        { case JObject(fields) =>
          DeclaredSchema(fields.map {
            case (name, JString(t)) => ColumnDef(name, ColumnType.parse(t))
            case (name, other) =>
              throw new MappingException(s"schema column '$name': expected a type string, got $other")
          })
        },
        { case s: DeclaredSchema =>
          JObject(s.columns.map(c => JField(c.name, JString(c.tpe.name))))
        }
      )
    )
