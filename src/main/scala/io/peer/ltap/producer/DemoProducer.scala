package io.peer.ltap.producer

import io.peer.ltap.queue.JsonQueueStore
import com.typesafe.scalalogging.LazyLogging

/** A [[Producer]] that publishes a fixed number of synthetic order documents to the queue, then
  * idles. It exists so the pipeline can be exercised end-to-end without a real MongoDB — selected
  * via a `{ "type": "demo" }` source in the pipeline config.
  *
  * Each message carries an `items` array so explode transforms have something to fan out:
  * {{{ {"orderId": i, "customer": "customer-i", "amount": ..., "items": [ {sku, qty}, ... ]} }}}
  *
  * @param count         how many messages to publish
  * @param intervalMillis pause between publishes (ms)
  */
final class DemoProducer(queueStore: JsonQueueStore, count: Int, intervalMillis: Long)
    extends Producer
    with LazyLogging {

  override val name: String = "demo"

  @volatile private var running: Boolean = false
  private var thread: Thread = _

  override def start(): Unit = {
    running = true
    thread = new Thread(() => run(), s"$name-producer")
    thread.setDaemon(false)
    thread.start()
    logger.info(s"[$name] publishing $count demo message(s) every ${intervalMillis}ms")
  }

  private def run(): Unit = {
    var i = 1
    while (running && i <= count) {
      val items = s"""[{"sku":"sku-$i-1","qty":1},{"sku":"sku-$i-2","qty":2},{"sku":"sku-$i-3","qty":3}]"""
      val json  = s"""{"orderId": $i, "customer": "customer-$i", "amount": ${i * 9.5}, "items": $items}"""
      val id = queueStore.publish(json)
      logger.debug(s"[$name] published message $id")
      i += 1
      if (running && i <= count) {
        try Thread.sleep(intervalMillis)
        catch { case _: InterruptedException => running = false }
      }
    }
    logger.info(s"[$name] finished publishing demo messages")
  }

  override def close(): Unit = {
    if (!running && thread == null) return
    running = false
    if (thread != null) {
      thread.interrupt()
      thread.join(5000)
    }
  }
}
