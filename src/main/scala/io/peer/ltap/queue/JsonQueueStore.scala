package io.peer.ltap.queue

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import io.peer.ltap.model.QueueMessage
import com.typesafe.scalalogging.LazyLogging
import net.openhft.chronicle.queue.{ChronicleQueue, ExcerptAppender, ExcerptTailer}
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder

import java.io.File
import java.util.UUID

/** Thin wrapper around a Chronicle Queue that knows how to push/pull [[QueueMessage]]s.
  *
  * Chronicle Queue is an embedded, persistent, memory-mapped append log:
  *   - `path` is a directory on disk (not a single file) — Chronicle manages its own
  *     "cycle" files (e.g. one file per day) inside it.
  *   - A single writer (appender) and one-or-more readers (tailers) can run in the
  *     same process or across processes on the same machine.
  *   - Tailers track their read position via an index that can be persisted, so a
  *     consumer can crash and resume from where it left off (see [[QueueConsumer]]).
  *
  * This class is intentionally just a wrapper over raw bytes (JSON text) — no broker,
  * no network, single node, single process by design.
  */
class JsonQueueStore(queuePath: String) extends AutoCloseable with LazyLogging {

  private val mapper = new ObjectMapper().registerModule(DefaultScalaModule)

  private val dir = new File(queuePath)
  if (!dir.exists()) dir.mkdirs()

  private val queue: ChronicleQueue =
    SingleChronicleQueueBuilder.binary(dir).build()

  logger.info(s"Chronicle queue opened at ${dir.getAbsolutePath}")

  /** Append a raw JSON payload to the queue. Returns the generated message id.
    *
    * @param sourceEventId stable id of the originating source event, carried through to Delta for
    *                      downstream de-duplication of producer-level replays. Defaults to empty for
    *                      producers (like the demo publisher) that have no stable source id.
    */
  def publish(jsonPayload: String, sourceEventId: String = ""): String = {
    val id  = UUID.randomUUID().toString
    val msg = QueueMessage(
      id = id,
      payload = jsonPayload,
      timestamp = System.currentTimeMillis(),
      sourceEventId = sourceEventId
    )
    val appender: ExcerptAppender = queue.createAppender()
    try {
      val bytes = mapper.writeValueAsString(msg)
      appender.writeText(bytes)
    } finally {
      appender.close()
    }
    id
  }

  /** Create a new tailer positioned at the start of the queue (or wherever its
    * persisted index says, if using a named/durable tailer — see [[createTailer]]).
    */
  def createTailer(): ExcerptTailer = queue.createTailer()

  /** Create a named tailer. Chronicle persists named tailers' read position to disk,
    * so re-creating a tailer with the same name after a restart resumes from where
    * it left off rather than re-reading from the start.
    */
  def createTailer(name: String): ExcerptTailer = queue.createTailer(name)

  def readMessage(tailer: ExcerptTailer): Option[QueueMessage] = {
    val text = tailer.readText()
    if (text == null) None
    else Some(mapper.readValue(text, classOf[QueueMessage]))
  }

  /** Read the next message together with the Chronicle index of the excerpt it came from.
    *
    * We must use an explicit `readingDocument()` block rather than `readText()` because
    * `tailer.index()` only returns the index of the *current* excerpt while a reading
    * DocumentContext is open — outside the block it returns the *next* index, which would be
    * off-by-one for our offset bookkeeping. The text is read exactly the way `readText()` /
    * `writeText()` pair it: through the wire's text value.
    */
  def readMessageWithIndex(tailer: ExcerptTailer): Option[(Long, QueueMessage)] = {
    val dc = tailer.readingDocument()
    try {
      if (!dc.isPresent) None
      else {
        val idx  = tailer.index() // index of THIS excerpt — valid only inside the open context
        val text = dc.wire().getValueIn.text()
        if (text == null) None
        else Some((idx, mapper.readValue(text, classOf[QueueMessage])))
      }
    } finally {
      dc.close()
    }
  }

  override def close(): Unit = queue.close()
}
