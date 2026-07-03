package io.peer.ltap.producer

import com.mongodb.WriteConcern
import com.mongodb.client.model.{Filters, ReplaceOptions}
import com.mongodb.client.{MongoClient, MongoClients, MongoCollection}
import com.typesafe.scalalogging.LazyLogging
import org.bson.Document

/** MongoDB-backed [[CheckpointStore]]: one document per key in a small collection.
  *
  * A natural external store for this pipeline — MongoDB is already running as the CDC source, so
  * checkpoints gain node-loss durability with zero new infrastructure. Single-document replaces
  * are atomic, and `WriteConcern.MAJORITY` ensures an acknowledged checkpoint survives a primary
  * failover — matching the file backend's "after save returns, a restart reads it back" contract.
  *
  * Document shape: `{ "_id": <key>, "value": <value>, "updatedAt": <epoch millis> }`.
  *
  * Latency note: producers checkpoint after every published event, so saves sit on the hot path;
  * a same-region Mongo keeps this at ~ms. If that ever dominates, debounce checkpoint saves —
  * the recovery contract only requires the stored value to *lag*, never to lead.
  */
class MongoCheckpointStore(
    uri: String,
    database: String,
    collection: String = "pipeline_checkpoints"
) extends CheckpointStore with LazyLogging {

  private val client: MongoClient = MongoClients.create(uri)

  private val coll: MongoCollection[Document] =
    client
      .getDatabase(database)
      .getCollection(collection)
      .withWriteConcern(WriteConcern.MAJORITY)

  logger.info(s"Mongo checkpoint store ready: $database.$collection")

  override def save(key: String, value: String): Unit = {
    val doc = new Document("_id", key)
      .append("value", value)
      .append("updatedAt", java.lang.Long.valueOf(System.currentTimeMillis()))
    coll.replaceOne(Filters.eq("_id", key), doc, new ReplaceOptions().upsert(true))
  }

  override def load(key: String): Option[String] =
    Option(coll.find(Filters.eq("_id", key)).first()).map(_.getString("value"))

  override def close(): Unit =
    try client.close()
    catch { case _: Exception => () }
}
