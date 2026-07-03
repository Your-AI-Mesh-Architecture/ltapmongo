package io.peer.ltap.queue

import io.peer.ltap.producer.CheckpointStore

/** Durable record of the highest Chronicle Queue index that has been **committed to Delta**.
  *
  * Kernel 3.2.1 gives us no way to read back the last committed transaction version from the Delta
  * log, so we keep our own conservative high-water mark here. The contract is strict:
  *   - [[save]] is called **after** the Delta commit for a batch succeeds — so the stored value
  *     never claims an index that Delta did not actually persist.
  *   - On restart, [[load]] tells [[ChronicleQueueSource]] to resume from `lastCommitted + 1`.
  *
  * A crash between the Delta commit and [[save]] only makes this value lag, which re-emits a few
  * already-committed messages on restart; their duplicate commit is rejected by Delta's
  * `withTransactionId` idempotency, so there is no loss and no duplicate row.
  */
class ConsumerOffsetStore(checkpointStore: CheckpointStore, key: String = "consumer-offset") {

  /** The last Chronicle index durably committed to Delta, or `None` if nothing has committed yet. */
  def load(): Option[Long] = checkpointStore.load(key).map(_.trim.toLong)

  /** Record `index` as durably committed. Called right after a successful Delta commit. */
  def save(index: Long): Unit = checkpointStore.save(key, index.toString)
}
