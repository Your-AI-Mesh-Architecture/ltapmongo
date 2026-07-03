package io.peer.ltap

import com.typesafe.scalalogging.LazyLogging
import io.peer.ltap.delta.BatchWriter
import io.peer.ltap.model.{Indexed, ProcessedMessage, QueueMessage}
import io.peer.ltap.queue.{ChronicleQueueSource, ConsumerOffsetStore, JsonQueueStore}
import io.peer.ltap.transform.Transform
import org.apache.pekko.Done
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Keep, Sink}
import org.apache.pekko.stream.{ActorAttributes, KillSwitches, UniqueKillSwitch}
import org.json4s.native.JsonMethods.{compact, parse, render}

import scala.concurrent.duration._
import scala.concurrent.{Await, Future}
import scala.util.{Failure, Success, Try}

/** Wires together: ChronicleQueue tailer -> Transform -> batching -> BatchWriter, as a single
  * Pekko Streams graph:
  *
  * {{{
  *   ChronicleQueueSource           // durable Chronicle Queue, adapted to a demand-driven source
  *     -> mapConcat(transform)      // apply the Transform to each message (0..N output docs)
  *     -> groupedWithin(size, age)  // batch by count OR elapsed time, whichever trips first
  *     -> Sink.foreach(appendBatch) // one batch == one Delta commit
  * }}}
  *
  * Chronicle Queue stays the persistent, crash-recoverable store; Pekko replaces the old
  * hand-rolled poll/`BatchBuffer`/flush loop with a backpressured stream. `groupedWithin`
  * subsumes the previous BatchBuffer entirely, and because it emits the final partial
  * group when upstream completes, a clean [[stop]] still drains everything buffered.
  *
  * Blocking work (Chronicle reads + the synchronous Delta commit) runs on the dedicated
  * `blocking-io` dispatcher configured in application.conf.
  *
  * @param pollIntervalMillis  how long the source waits before re-checking an empty queue
  */
class ProcessingPipeline(
    queueStore: JsonQueueStore,
    transform: Transform,
    batchWriter: BatchWriter,
    maxBatchSize: Int,
    maxBatchAgeMillis: Long,
    pollIntervalMillis: Long = 200L,
    tailerName: String = "delta-writer",
    offsetStore: Option[ConsumerOffsetStore] = None
)(implicit system: ActorSystem)
    extends LazyLogging {

  @volatile private var killSwitch: Option[UniqueKillSwitch] = None
  @volatile private var stopped: Boolean = false

  /** Materializes and runs the stream, blocking the calling thread until the stream
    * completes (either via [[stop]] or a terminal failure). Typically run on its own thread.
    */
  def run(): Unit = {
    logger.info("ProcessingPipeline started")

    val (ks, done): (UniqueKillSwitch, Future[Done]) =
      ChronicleQueueSource(queueStore, tailerName, pollIntervalMillis.millis, offsetStore)
        .viaMat(KillSwitches.single)(Keep.right)
        .mapConcat(process)
        .groupedWithin(maxBatchSize, maxBatchAgeMillis.millis)
        .toMat(Sink.foreach(writeBatch))(Keep.both)
        .withAttributes(ActorAttributes.dispatcher("blocking-io"))
        .run()

    killSwitch = Some(ks)
    // If stop() was called before we finished materializing, honor it now.
    if (stopped) ks.shutdown()

    Try(Await.result(done, Duration.Inf)) match {
      case Success(_) => logger.info("ProcessingPipeline stopped")
      case Failure(exception) =>
        logger.error(s"ProcessingPipeline stream failed: ${exception.getMessage}", exception)
    }
  }

  /** Signals the stream to complete gracefully: upstream stops, `groupedWithin` flushes
    * its final partial batch, the Delta sink commits it, and [[run]] returns.
    */
  def stop(): Unit = {
    stopped = true
    killSwitch.foreach(_.shutdown())
  }

  private def process(indexed: Indexed[QueueMessage]): List[Indexed[ProcessedMessage]] = {
    val msg = indexed.value
    try {
      val envelope = parse(msg.payload)
      // CDC operation from the change-stream envelope; sources without one (demo) are inserts.
      val operation = envelope \ "operation" match {
        case org.json4s.JString(op) => op
        case _                      => "insert"
      }
      // The source document's _id: documentKey is present for every op *including deletes*,
      // which is what lets a delete row still identify the deleted document.
      val docId = extractDocId(envelope)
      // One input message may "explode" into several output documents (see ExplodeTransform).
      val outputs = transform.transform(envelope)
      val now = System.currentTimeMillis()
      outputs.zipWithIndex.map { case (out, i) =>
        Indexed(
          // All exploded rows share the source excerpt index, so batch maxIndex / idempotency
          // are unaffected (a replayed source message re-emits the same rows in the same batch).
          indexed.index,
          ProcessedMessage(
            // Keep ids unique per row when one message fans out into many.
            id = if (outputs.lengthCompare(1) == 0) msg.id else s"${msg.id}#$i",
            originalTimestamp = msg.timestamp,
            processedAt = now,
            payload = compact(render(out)),
            sourceEventId = msg.sourceEventId,
            operation = operation,
            document = out,
            docId = docId
          )
        )
      }.toList
    } catch {
      case e: Exception =>
        // Single-message failures shouldn't take down the whole pipeline.
        // For now we log and drop; a production version would dead-letter
        // this (e.g. append to a separate "failed" Chronicle queue or file)
        // rather than silently discard it.
        logger.error(s"Failed to process message id=${msg.id}: ${e.getMessage}", e)
        Nil
    }
  }

  /** The source document's `_id` from the envelope, rendered to a string: `documentKey._id`
    * first (present for every change-stream op including deletes), `document._id` as fallback.
    * ObjectIds arrive in relaxed extended JSON (`{"$oid": "..."}`) — unwrap to the hex string;
    * plain strings pass through; any other id shape is kept as compact JSON.
    */
  private def extractDocId(envelope: org.json4s.JValue): Option[String] = {
    import org.json4s._
    (envelope \ "documentKey" \ "_id", envelope \ "document" \ "_id") match {
      case (JNothing | JNull, JNothing | JNull) => None
      case (fromKey, fromDoc) =>
        val id = if (fromKey == JNothing || fromKey == JNull) fromDoc else fromKey
        id match {
          case JString(s)                        => Some(s)
          case JObject(List(("$oid", JString(hex)))) => Some(hex)
          case other                             => Some(compact(render(other)))
        }
    }
  }

  private def writeBatch(batch: Seq[Indexed[ProcessedMessage]]): Unit = {
    if (batch.isEmpty) return
    // The batch's max Chronicle index is the idempotency key AND the committed high-water mark.
    // groupedWithin preserves order, so this rises monotonically across batches.
    val maxIndex = batch.iterator.map(_.index).max
    logger.info(s"Flushing batch of ${batch.size} message(s) to Delta (maxIndex=$maxIndex)")
    batchWriter.appendBatch(batch.map(_.value), maxIndex)
  }
}
