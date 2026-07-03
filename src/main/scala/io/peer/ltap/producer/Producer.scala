package io.peer.ltap.producer

import io.peer.ltap.jflow.annotation.JsonTypeHint

/** A source that feeds the Chronicle Queue.
  *
  * Producers are the "write" side of the pipeline: each one watches some upstream
  * system and calls [[io.peer.ltap.queue.JsonQueueStore.publish]] with a
  * JSON payload whenever something changes. They run independently of the consumer
  * stream ([[io.peer.ltap.ProcessingPipeline]]) — many producers can fan
  * in to the same queue, which then fans back out to the single consumer.
  *
  * Contract:
  *   - [[start]] is non-blocking; it spins up whatever background thread / listener the
  *     producer needs and returns immediately.
  *   - [[close]] stops that background work and releases the upstream connection. It must
  *     be idempotent and safe to call from a JVM shutdown hook.
  */
@JsonTypeHint("mongochanges")
trait Producer extends AutoCloseable {

  /** Human-readable name, used in logs (e.g. "mongo-changestream", "demo"). */
  def name: String

  /** Start watching the upstream source. Non-blocking. */
  def start(): Unit

  /** Stop watching and release resources. Idempotent. */
  override def close(): Unit
}
