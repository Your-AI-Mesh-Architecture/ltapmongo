package io.peer.ltap.queue

import io.peer.ltap.model.{Indexed, QueueMessage}
import com.typesafe.scalalogging.LazyLogging
import net.openhft.chronicle.queue.ExcerptTailer
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.stream.stage.{GraphStage, GraphStageLogic, OutHandler, TimerGraphStageLogic}
import org.apache.pekko.stream.{Attributes, Outlet, SourceShape}

import scala.concurrent.duration.FiniteDuration

/** A Pekko Streams [[Source]] that emits [[Indexed]] [[QueueMessage]]s read from a Chronicle Queue
  * tailer, one per unit of downstream demand. Each emitted element carries the Chronicle index of
  * the excerpt it was read from, so a committed Delta batch can record its high-water mark.
  *
  * This is the streaming replacement for the old hand-rolled poll loop: Chronicle Queue remains the
  * durable, persistent store, and this stage adapts its pull-based tailer into a demand-driven Pekko
  * source. Because emission only happens in response to `onPull`, the rest of the graph
  * backpressures naturally — there is no busy-spin.
  *
  * On start, if a [[ConsumerOffsetStore]] reports a previously-committed index, the tailer is moved
  * to `lastCommitted + 1` so we resume from the first message not yet in Delta (crash-safe resume).
  * Without it, the tailer stays at its named-tailer default position.
  *
  * Chronicle tailers are not thread-safe, but Pekko guarantees a `GraphStageLogic`'s callbacks are
  * never invoked concurrently, so the tailer is safely confined to this stage.
  */
final class ChronicleQueueSource(
    queueStore: JsonQueueStore,
    tailerName: String,
    pollInterval: FiniteDuration,
    offsetStore: Option[ConsumerOffsetStore]
) extends GraphStage[SourceShape[Indexed[QueueMessage]]] {

  private val out: Outlet[Indexed[QueueMessage]] = Outlet("ChronicleQueueSource.out")
  override val shape: SourceShape[Indexed[QueueMessage]] = SourceShape(out)

  override def createLogic(inheritedAttributes: Attributes): GraphStageLogic =
    new TimerGraphStageLogic(shape) with OutHandler with LazyLogging {

      private var tailer: ExcerptTailer = _
      private var lastCommitted: Long   = -1L
      private case object Poll

      override def preStart(): Unit = {
        tailer = queueStore.createTailer(tailerName)
        // Crash-safe resume: jump past everything already committed to Delta.
        offsetStore.flatMap(_.load()).foreach { committed =>
          lastCommitted = committed
          val resumeAt  = committed + 1
          val moved     = tailer.moveToIndex(resumeAt)
          if (!moved) {
            // resumeAt doesn't exist. Either the queue is drained exactly at the committed
            // boundary, or — after a cycle roll (Chronicle starts a new file per day) — the next
            // message lives in a later cycle, so committed+1 falls in a gap and the tailer would
            // otherwise be stranded. Rewind to the start; [[tryEmit]] skips everything already
            // committed (and Delta's transaction id rejects any replay that slips through).
            tailer.toStart()
          }
          logger.info(
            s"Resuming tailer '$tailerName' (last committed=$lastCommitted, " +
              s"${if (moved) s"moved to index $resumeAt" else "index gap/drained — rewound to start, skipping committed"})"
          )
        }
      }

      override def onPull(): Unit = tryEmit()

      override protected def onTimer(timerKey: Any): Unit = tryEmit()

      /** Push the next uncommitted message if one is available; otherwise poll again shortly.
        * Messages at or below the committed high-water mark are already durably in Delta — skip.
        */
      private def tryEmit(): Unit = {
        while (true) {
          queueStore.readMessageWithIndex(tailer) match {
            case Some((idx, _)) if idx <= lastCommitted => // already committed; keep scanning
            case Some((idx, msg))                       => push(out, Indexed(idx, msg)); return
            case None                                   => scheduleOnce(Poll, pollInterval); return
          }
        }
      }

      setHandler(out, this)
    }
}

object ChronicleQueueSource {

  /** Build a [[Source]] over `queueStore`'s named tailer. The named tailer persists its read
    * position to disk; `offsetStore`, when supplied, additionally resumes from the last index that
    * was actually committed to Delta (crash-safe, exactly-once on the queue→Delta leg).
    */
  def apply(
      queueStore: JsonQueueStore,
      tailerName: String,
      pollInterval: FiniteDuration,
      offsetStore: Option[ConsumerOffsetStore] = None
  ): Source[Indexed[QueueMessage], NotUsed] =
    Source.fromGraph(new ChronicleQueueSource(queueStore, tailerName, pollInterval, offsetStore))
}
