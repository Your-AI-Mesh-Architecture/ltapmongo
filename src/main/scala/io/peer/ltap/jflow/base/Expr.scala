package io.peer.ltap.jflow.base

trait Expr {

}

object Expr {
  def apply(expr: Expr): Expr = {
    expr match {
      case e: Expr => e
      case _ => throw new IllegalArgumentException("Invalid expression type")
    }
  }
}
