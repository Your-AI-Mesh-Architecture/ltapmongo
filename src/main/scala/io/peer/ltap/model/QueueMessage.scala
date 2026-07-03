package io.peer.ltap.model

/** A single JSON message as it moves through the pipeline.
  *
  * @param id            unique id, assigned at produce time (used for tracing)
  * @param payload       the raw JSON string as received
  * @param timestamp     epoch millis when the message was produced
  * @param sourceEventId stable identifier of the originating source event (e.g. the Mongo change
  *                      stream resume token). Carried all the way to Delta so that
  *                      producer-level replays — which mint a fresh [[id]] each time — remain
  *                      de-dupable downstream. Empty string when the source has no stable id
  *                      (e.g. the demo publisher).
  */
final case class QueueMessage(
    id: String,
    payload: String,
    timestamp: Long,
    sourceEventId: String = ""
)

/** Result of running a QueueMessage through the transform.
  *
  * @param payload   the transformed document rendered as compact JSON — what the legacy
  *                  (schema-less) Delta writer stores; always populated (cheap, log-friendly)
  * @param operation CDC operation from the change-stream envelope ("insert" | "update" |
  *                  "replace" | "delete"); defaults to "insert" for sources without one
  * @param document  the transformed document as a json4s AST — what the typed Delta writer
  *                  reads its declared columns from
  * @param docId     the source document's `_id`, from the envelope's `documentKey` (present for
  *                  every op **including deletes**) with `document._id` as fallback. Retained by
  *                  default as the typed table's `_id` column, so a delete row always identifies
  *                  the deleted document. None for sources without one (demo)
  */
final case class ProcessedMessage(
    id: String,
    originalTimestamp: Long,
    processedAt: Long,
    payload: String,        // processed JSON, ready to land in Delta
    sourceEventId: String = "",
    operation: String = "insert",
    document: org.json4s.JValue = org.json4s.JNothing,
    docId: Option[String] = None
)

/** Pairs a value with the Chronicle Queue index of the excerpt it was read from.
  *
  * The index is the durable, monotonically-increasing position of the message in the queue. It is
  * threaded through the stream so a committed batch can record "everything up to this index is now
  * in Delta" — which is what makes crash-resume exactly-once on the queue→Delta leg.
  */
final case class Indexed[A](index: Long, value: A)
