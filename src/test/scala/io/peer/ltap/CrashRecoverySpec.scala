package io.peer.ltap

import io.peer.ltap.delta.DeltaBatchWriter
import io.peer.ltap.model.ProcessedMessage
import io.peer.ltap.producer.FileCheckpointStore
import io.peer.ltap.queue.{ConsumerOffsetStore, JsonQueueStore}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.Files

/** Unit-level tests for the crash-safe / exactly-once machinery, independent of a running stream:
  *   - Delta idempotency (the no-duplicate-on-replay guarantee),
  *   - Chronicle index capture + moveToIndex resume (the no-loss-on-restart guarantee),
  *   - the durable offset store round-trip.
  */
class CrashRecoverySpec extends AnyFlatSpec with Matchers {

  private def deltaLogDir(tablePath: String): File = new File(new File(tablePath), "_delta_log")

  private def commitVersions(tablePath: String): Seq[Int] = {
    val dir = deltaLogDir(tablePath)
    if (!dir.exists()) Seq.empty
    else
      dir
        .listFiles()
        .toSeq
        .map(_.getName)
        .filter(n => n.endsWith(".json") && n.stripSuffix(".json").forall(_.isDigit))
        .map(_.stripSuffix(".json").toInt)
        .sorted
  }

  private def msg(id: String, src: String) =
    ProcessedMessage(id = id, originalTimestamp = 1L, processedAt = 2L, payload = s"""{"id":"$id"}""", sourceEventId = src)

  "DeltaBatchWriter" should "reject a replayed batch with the same txnVersion (idempotent, no dup)" in {
    val tmp       = Files.createTempDirectory("jqp-idem")
    val tablePath = tmp.resolve("delta").toString
    val writer    = new DeltaBatchWriter(tablePath)

    val batch = Seq(msg("a", "src-a"), msg("b", "src-b"))

    writer.appendBatch(batch, transactionVersion = 5L) // commits version 0
    commitVersions(tablePath) shouldBe Seq(0)

    // Replay with the SAME txnVersion -> ConcurrentTransactionException, caught, no new version.
    writer.appendBatch(batch, transactionVersion = 5L)
    commitVersions(tablePath) shouldBe Seq(0)

    // A lower txnVersion is also rejected (Kernel uses version <= last committed).
    writer.appendBatch(Seq(msg("c", "src-c")), transactionVersion = 3L)
    commitVersions(tablePath) shouldBe Seq(0)

    // A strictly higher txnVersion commits a new version.
    writer.appendBatch(Seq(msg("d", "src-d")), transactionVersion = 6L)
    commitVersions(tablePath) shouldBe Seq(0, 1)
  }

  "DeltaBatchWriter" should "support partitioning on its fixed columns" in {
    val tmp       = Files.createTempDirectory("jqp-legacy-part")
    val tablePath = tmp.resolve("delta").toString
    val writer    = new DeltaBatchWriter(tablePath, partitionColumns = Seq("source_event_id"))

    writer.appendBatch(Seq(msg("a", "src-a"), msg("b", "src-b"), msg("c", "src-a")), transactionVersion = 1L)

    commitVersions(tablePath) shouldBe Seq(0) // one commit despite two partition groups
    new File(tablePath, "source_event_id=src-a").isDirectory shouldBe true
    new File(tablePath, "source_event_id=src-b").isDirectory shouldBe true
  }

  "DeltaBatchWriter" should "persist the committed index to the ConsumerOffsetStore after commit" in {
    val tmp        = Files.createTempDirectory("jqp-offset")
    val tablePath  = tmp.resolve("delta").toString
    val ckptStore  = new FileCheckpointStore(tmp.resolve("ckpt").toString)
    val offset     = new ConsumerOffsetStore(ckptStore)
    val writer     = new DeltaBatchWriter(tablePath, Some(offset))

    offset.load() shouldBe None
    writer.appendBatch(Seq(msg("a", "src-a")), transactionVersion = 42L)
    offset.load() shouldBe Some(42L)

    // Even an idempotent replay (rejected commit) keeps the offset at the committed mark.
    writer.appendBatch(Seq(msg("a", "src-a")), transactionVersion = 42L)
    offset.load() shouldBe Some(42L)
  }

  "JsonQueueStore.readMessageWithIndex" should "return strictly increasing indices and support moveToIndex resume" in {
    val tmp        = Files.createTempDirectory("jqp-index")
    val queuePath  = tmp.resolve("queue").toString
    val queueStore = new JsonQueueStore(queuePath)

    queueStore.publish("""{"n":1}""")
    queueStore.publish("""{"n":2}""")
    queueStore.publish("""{"n":3}""")

    val t1   = queueStore.createTailer("reader-1")
    val idx1 = queueStore.readMessageWithIndex(t1).get._1
    val idx2 = queueStore.readMessageWithIndex(t1).get._1
    val idx3 = queueStore.readMessageWithIndex(t1).get._1
    idx1 should be < idx2
    idx2 should be < idx3

    // A fresh tailer resumed at idx2 must re-read starting from message 2.
    val t2 = queueStore.createTailer("reader-2")
    t2.moveToIndex(idx2) shouldBe true
    val (resumedIdx, resumedMsg) = queueStore.readMessageWithIndex(t2).get
    resumedIdx shouldBe idx2
    resumedMsg.payload should include("\"n\":2")

    queueStore.close()
  }

  "FileCheckpointStore" should "round-trip values durably across instances" in {
    val tmp = Files.createTempDirectory("jqp-ckpt")
    val a   = new FileCheckpointStore(tmp.toString)
    a.load("k") shouldBe None
    a.save("k", "value-1")
    a.save("k", "value-2") // overwrite
    // A new instance over the same dir sees the latest durable value.
    val b = new FileCheckpointStore(tmp.toString)
    b.load("k") shouldBe Some("value-2")
  }

  "DeltaBatchWriterBase.resolveTablePath" should "pass URIs through and absolutize bare paths to file://" in {
    import io.peer.ltap.delta.DeltaBatchWriterBase.resolveTablePath
    resolveTablePath("s3a://bucket/tables/orders") shouldBe "s3a://bucket/tables/orders"
    resolveTablePath("gs://bucket/tables/orders") shouldBe "gs://bucket/tables/orders"
    resolveTablePath("abfss://fs@acct.dfs.core.windows.net/t") shouldBe "abfss://fs@acct.dfs.core.windows.net/t"
    resolveTablePath("file:///tmp/t") shouldBe "file:///tmp/t"
    resolveTablePath("data/delta-table") shouldBe s"file://${new File("data/delta-table").getAbsolutePath}"
  }
}
