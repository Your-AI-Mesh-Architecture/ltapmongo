package io.peer.ltap

import io.peer.ltap.transform.{ExplodeTransform, FieldMapTransform}
import io.peer.ltap.jflow.json.{JPathExpr, ToUpperExpr}
import org.json4s.native.JsonMethods.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TransformSpec extends AnyFlatSpec with Matchers {

  private val sample = """{"orderId": 1, "customer": "acme", "amount": 9.5}"""

  "FieldMapTransform" should "produce exactly one reshaped document" in {
    val t = FieldMapTransform(Map(
      "order_id"       -> JPathExpr("orderId"),
      "customer_upper" -> ToUpperExpr(JPathExpr("customer"))
    ))
    val out = t.transform(parse(sample))
    out should have size 1
    (out.head \ "order_id").values shouldBe BigInt(1)
    (out.head \ "customer_upper").values shouldBe "ACME"
  }

  private val withItems =
    """{"orderId": 7, "customer": "acme",
      | "items": [ {"sku":"a"}, {"sku":"b"}, {"sku":"c"} ]}""".stripMargin

  "ExplodeTransform" should "fan one document into one per array element, repeating root fields" in {
    val t = ExplodeTransform("items", "item", Map(
      "order_id" -> JPathExpr("orderId"),
      "sku"      -> JPathExpr("item.sku")
    ))
    val out = t.transform(parse(withItems))
    out should have size 3
    out.foreach(d => (d \ "order_id").values shouldBe BigInt(7))
    out.map(d => (d \ "sku").values) shouldBe List("a", "b", "c")
  }

  it should "emit nothing for an empty or missing array" in {
    val t = ExplodeTransform("items", "item", Map("sku" -> JPathExpr("item.sku")))
    t.transform(parse("""{"items": []}""")) shouldBe empty
    t.transform(parse("""{"orderId": 7}""")) shouldBe empty
  }
}
