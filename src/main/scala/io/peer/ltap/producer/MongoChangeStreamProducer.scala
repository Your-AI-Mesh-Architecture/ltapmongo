package io.peer.ltap.producer

import com.mongodb.client.model.changestream.{ChangeStreamDocument, FullDocument}
import com.mongodb.client.{ChangeStreamIterable, MongoChangeStreamCursor, MongoClient, MongoClients}
import io.peer.ltap.queue.JsonQueueStore
import com.typesafe.scalalogging.LazyLogging
import org.bson.{BsonDocument, Document}

/** Producer that tails a MongoDB Change Stream and publishes each change event to the
  * Chronicle Queue as a JSON envelope.
  *
  * A Change Stream is MongoDB's native CDC feed (backed by the oplog): `collection.watch()`
  * returns a cursor that blocks until the next insert/update/replace/delete on the watched
  * scope, then yields a [[ChangeStreamDocument]] describing it. We open it with
  * `UPDATE_LOOKUP` so update events carry the full post-image document, not just the diff.
  *
  * Each event is turned into a flat JSON envelope and published verbatim — the downstream
  * pipeline stores `payload` as a string column, so the shape is up to us:
  *
  * {{{
  *   { "source": "mongodb",
  *     "operation": "insert" | "update" | "replace" | "delete",
  *     "db": "...", "collection": "...",
  *     "documentKey": { "_id": ... },
  *     "document": { ...full document... }   // absent for deletes
  *   }
  * }}}
  *
  * Scope: if `collection` is set we watch that one collection; otherwise we watch the whole
  * `database`.
  *
  * Crash-safe resume: after each successful publish we checkpoint the change event's resume token to
  * the [[CheckpointStore]]. On restart, if a token exists, the stream is opened with `startAfter`
  * (chosen over `resumeAfter` because it survives `invalidate` events), so changes that occurred
  * while the process was down are not missed. The resume token also serves as the message's stable
  * `sourceEventId`, so a producer-level replay is de-dupable downstream.
  *
  * @param uri        Mongo connection string, e.g. "mongodb://localhost:27017"
  * @param database   database to watch
  * @param collection optional collection; if empty, the whole database is watched
  */
case class MongoChangeStreamProducer(
    uri: String,
    database: String,
    collection: Option[String],
    queueStore: JsonQueueStore,
    checkpointStore: CheckpointStore
) extends Producer
    with LazyLogging {

  override val name: String = "mongo-changestream"

  private val checkpointKey: String =
    s"mongo-$database${collection.map("." + _).getOrElse("")}"

  private val client: MongoClient = MongoClients.create(uri)

  @volatile private var running: Boolean = false
  @volatile private var cursor: MongoChangeStreamCursor[ChangeStreamDocument[Document]] = _
  private var thread: Thread = _

  override def start(): Unit = {
    running = true
    thread = new Thread(() => run(), s"$name-producer")
    thread.setDaemon(false)
    thread.start()
    logger.info(
      s"[$name] watching ${collection.map(c => s"$database.$c").getOrElse(s"$database (all collections)")} on $uri"
    )
  }

  private def run(): Unit = {
    val db = client.getDatabase(database)
    val base: ChangeStreamIterable[Document] =
      collection match {
        case Some(c) => db.getCollection(c).watch()
        case None    => db.watch()
      }
    // Resume from the last checkpointed token, if any.
    val watch =
      checkpointStore.load(checkpointKey) match {
        case Some(tokenJson) =>
          logger.info(s"[$name] resuming after checkpointed resume token")
          base.startAfter(BsonDocument.parse(tokenJson))
        case None => base
      }
    try {
      cursor = watch.fullDocument(FullDocument.UPDATE_LOOKUP).cursor()
      // tryNext() blocks up to the server's maxAwaitTime and returns null when idle,
      // so this loop is demand-paced, not a busy-spin.
      while (running) {
        val change = cursor.tryNext()
        if (change != null) {
          val resumeToken = change.getResumeToken // stable across replays of this event
          val sourceEventId = if (resumeToken != null) resumeToken.toJson else ""
          val id = queueStore.publish(toJson(change), sourceEventId)
          // Checkpoint AFTER the publish succeeds (at-least-once from the source).
          if (resumeToken != null) checkpointStore.save(checkpointKey, resumeToken.toJson)
          logger.debug(s"[$name] published change as $id (op=${change.getOperationType.getValue})")
        }
      }
    } catch {
      case _: InterruptedException                 => // shutting down
      case e: IllegalStateException if !running     => // cursor closed under us during shutdown
        logger.debug(s"[$name] cursor closed during shutdown: ${e.getMessage}")
      case e: Exception if running =>
        logger.error(s"[$name] change stream failed: ${e.getMessage}", e)
    } finally {
      closeCursorQuietly()
    }
  }

  private def toJson(change: ChangeStreamDocument[Document]): String = {
    val envelope = new Document("io/peer/ltap/source", "mongodb")
      .append("operation", change.getOperationType.getValue)

    Option(change.getNamespace).foreach { ns =>
      envelope.append("db", ns.getDatabaseName).append("collection", ns.getCollectionName)
    }
    // documentKey is a BsonDocument; round-trip through its own relaxed JSON to embed it cleanly.
    Option(change.getDocumentKey).foreach(k => envelope.append("documentKey", Document.parse(k.toJson())))
    Option(change.getFullDocument).foreach(doc => envelope.append("document", doc))

    envelope.toJson()
  }

  private def closeCursorQuietly(): Unit =
    try if (cursor != null) cursor.close()
    catch { case _: Exception => () }

  override def close(): Unit = {
    if (!running) return
    running = false
    logger.info(s"[$name] stopping")
    closeCursorQuietly() // unblocks tryNext()
    if (thread != null) thread.join(5000)
    try client.close()
    catch { case _: Exception => () }
  }
}
