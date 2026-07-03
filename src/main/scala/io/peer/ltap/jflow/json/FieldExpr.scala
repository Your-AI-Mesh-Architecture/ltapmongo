package io.peer.ltap.jflow.json

import io.peer.ltap.jflow.annotation.JsonTypeHint
import io.peer.ltap.jflow.base.Expr
import org.json4s._

trait FieldExpr extends Expr{
  def eval(input: JValue): JValue
}

object FieldExpr{
  def eval(transformExpr: FieldExpr, in: JValue): JValue = {
    transformExpr.eval(in)
  }
}

@JsonTypeHint("j/fld")
case class JPathExpr(field: String) extends FieldExpr {
  def eval(input: JValue): JValue =
    field.split('.').foldLeft(input)((acc, key) => acc \ key)
}

@JsonTypeHint("j/const")
case class ConstExpr( const: JValue) extends FieldExpr {
  def eval(input: JValue): JValue = const
}

@JsonTypeHint("j/upper")
case class ToUpperExpr(value: FieldExpr) extends FieldExpr {
  def eval(input: JValue): JValue = value.eval(input) match {
    case JString(str) => JString(str.toUpperCase)
    case other        => other
  }
}

@JsonTypeHint("j/lower")
case class ToLowerExpr(value: FieldExpr) extends FieldExpr {
  def eval(input: JValue): JValue = value.eval(input) match {
    case JString(str) => JString(str.toLowerCase)
    case other        => other
  }
}
@JsonTypeHint("j/trim")
case class TrimExpr(value: FieldExpr) extends FieldExpr {
  def eval(input: JValue): JValue = value.eval(input) match {
    case JString(str) => JString(str.trim)
    case other        => other
  }
}
@JsonTypeHint("j/length")
case class LengthExpr(value: FieldExpr) extends FieldExpr {
  def eval(input: JValue): JValue = value.eval(input) match {
    case JString(str) => JInt(str.length)
    case JArray(arr)  => JInt(arr.length)
    case JNull       => JInt(0)
    case JNothing    => JInt(0)
    case other       => other
  }
}

@JsonTypeHint("j/substring")
case class SubstringExpr(value: FieldExpr, start: Int, length: Int) extends FieldExpr {
  def eval(input: JValue): JValue = value.eval(input) match {
    case JString(str) =>
      val end = (start + length) min str.length
      if (start >= 0 && start < str.length && length > 0) {
        JString(str.substring(start, end))
      } else {
        JString("")
      }
    case other => other
  }
  }

  @JsonTypeHint("j/replace")
  case class ReplaceExpr(value: FieldExpr, target: String, replacement: String) extends FieldExpr {
    def eval(input: JValue): JValue = value.eval(input) match {
      case JString(str) => JString(str.replace(target, replacement))
      case other => other
    }
  }

  @JsonTypeHint("j/replaceRegex")
case class ReplaceRegexExpr(value: FieldExpr, pattern: String, replacement: String) extends FieldExpr {
    private val regex = pattern.r

    def eval(input: JValue): JValue = value.eval(input) match {
      case JString(str) => JString(regex.replaceAllIn(str, replacement))
      case other => other
    }
  }

  @JsonTypeHint("j/concat")
  case class ConcatWSExpr(separator: String, values: List[FieldExpr]) extends FieldExpr {
    def eval(input: JValue): JValue = {
      val evaluatedValues = values.map(_.eval(input))
      evaluatedValues.collect { case JString(str) => str } match {
        case Nil => JNothing
        case strs => JString(strs.mkString(separator))
      }
    }
  }

  @JsonTypeHint("j/prefix")
  case class PrefixExpr(prefix: String, value: FieldExpr) extends FieldExpr {
    def eval(input: JValue): JValue = value.eval(input) match {
      case JString(str) => JString(prefix + str)
      case other => other
    }
  }

  @JsonTypeHint("j/obj")
  case class ObjectExpr(mapping: Map[String, FieldExpr]) extends FieldExpr {
    def eval(input: JValue): JValue =
      JObject(mapping.map { case (k, expr) => k -> expr.eval(input) }.toList)
  }

  @JsonTypeHint("j/toNumber")
  case class toNumberExpr(value: FieldExpr) extends FieldExpr {
    def eval(input: JValue): JValue = value.eval(input) match {
      case JString(str) =>
        try {
          if (str.contains('.')) JDouble(str.toDouble)
          else JInt(str.toInt)
        } catch {
          case _: NumberFormatException => JNothing
        }
      case JLong(num) => JLong(num)
      case JInt(num) => JInt(num)
      case JDouble(num) => JDouble(num)
      case other => other
    }
  }

  @JsonTypeHint("j/add")
  case class AddExpr(left: FieldExpr, right: FieldExpr) extends FieldExpr {
    def eval(input: JValue): JValue = {
      (toNumberExpr(left).eval(input), toNumberExpr(right).eval(input)) match {
        case (JInt(l), JInt(r)) => JInt(l + r)
        case (JDouble(l), JDouble(r)) => JDouble(l + r)
        case (JInt(l), JDouble(r)) => JDouble(l.toDouble + r)
        case (JDouble(l), JInt(r)) => JDouble(l + r.toDouble)
        case _ => JNothing
      }
    }
  }

  @JsonTypeHint("j/arr")
  case class ArrayExpr(source: String, mapping: Map[String, FieldExpr]) extends FieldExpr {
    def eval(input: JValue): JValue = {
      val array = source.split('.').foldLeft(input)((acc, key) => acc \ key)
      array match {
        case JArray(items) =>
          val objectExpr = ObjectExpr(mapping = mapping)
          JArray(items.map(item => objectExpr.eval(item)))
        case _ => JNothing
      }
    }
  }

@JsonTypeHint("j/arrayReduce")
  case class ArrayReduceExpr(source: String, initial: FieldExpr, mapping: Map[String, FieldExpr]) extends FieldExpr {
    def eval(input: JValue): JValue = {
      val array = source.split('.').foldLeft(input)((acc, key) => acc \ key)
      array match {
        case JArray(items) =>
          val initialValue = initial.eval(input)
          val reducedValue = items.foldLeft(initialValue) { (acc, item) =>
            val combinedInput = JObject("item" -> item, "acc" -> acc)
            val objectExpr = ObjectExpr(mapping = mapping)
            objectExpr.eval(combinedInput)
          }
          reducedValue
        case _ => JNothing
      }
    }

}
