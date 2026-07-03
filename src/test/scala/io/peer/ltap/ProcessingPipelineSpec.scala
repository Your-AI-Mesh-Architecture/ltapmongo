package io.peer.ltap

import io.peer.ltap.delta.DeltaBatchWriter
import io.peer.ltap.queue.JsonQueueStore
import io.peer.ltap.transform.Transform
import org.apache.pekko.actor.ActorSystem
import org.json4s.JValue
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import java.io.File
import java.nio.file.Files

/** End-to-end test of the Pekko-Streams pipeline against a temp Chronicle queue and a
  * temp Delta table. The key behavior under test is graceful drain on [[ProcessingPipeline.stop]].
  */
class ProcessingPipelineSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll with Eventually {

  implicit val system: ActorSystem = ActorSystem("processing-pipeline-spec")

  override def afterAll(): Unit = {
    system.terminate()
    super.afterAll()
  }

  private def firstCommitFile(tablePath: String): File =
    new File(new File(tablePath, "_delta_log"), "00000000000000000000.json")

  "ProcessingPipeline" should "drain buffered messages to Delta on stop()" in {
    val tmp       = Files.createTempDirectory("jqp-drain")
    val queuePath = tmp.resolve("queue").toString
    val tablePath = tmp.resolve("delta").toString

    val queueStore = new JsonQueueStore(queuePath)
    // Identity transform: one output document per input, payload unchanged.
    val transform  = new Transform { def transform(input: JValue): List[JValue] = List(input) }
    val writer     = new DeltaBatchWriter(tablePath)

    val n = 7
    (1 to n).foreach(i => queueStore.publish(s"""{"orderId": $i}"""))

    // Thresholds high enough that nothing auto-flushes; only stop() can drain.
    val pipeline = new ProcessingPipeline(
      queueStore,
      transform,
      writer,
      maxBatchSize = 1000,
      maxBatchAgeMillis = 600000L,
      pollIntervalMillis = 50L
    )

    val t = new Thread(() => pipeline.run(), "spec-pipeline")
    t.start()

    // Give the source time to read all n messages into groupedWithin's buffer.
    Thread.sleep(1500)
    firstCommitFile(tablePath).exists() shouldBe false // nothing committed yet

    pipeline.stop()
    t.join(15000)
    t.isAlive shouldBe false

    // Graceful drain must have produced exactly one commit (version 0).
    eventually(timeout(Span(10, Seconds)), interval(Span(200, Millis))) {
      firstCommitFile(tablePath).exists() shouldBe true
    }

    queueStore.close()
  }

  it should "carry the envelope's CDC operation and documentKey._id into ProcessedMessage" in {
    val tmp        = Files.createTempDirectory("jqp-op")
    val queueStore = new JsonQueueStore(tmp.resolve("queue").toString)
    val transform  = new Transform { def transform(input: JValue): List[JValue] = List(input) }

    // Stub writer capturing what reaches the sink, instead of a real Delta table.
    val captured = new java.util.concurrent.CopyOnWriteArrayList[io.peer.ltap.model.ProcessedMessage]()
    val writer = new io.peer.ltap.delta.BatchWriter {
      def appendBatch(messages: Seq[io.peer.ltap.model.ProcessedMessage], transactionVersion: Long): Unit =
        messages.foreach(captured.add)
    }

    queueStore.publish("""{"operation":"delete","documentKey":{"_id":{"$oid":"65f0a1b2c3d4e5f6a7b8c9d0"}}}""")
    queueStore.publish("""{"operation":"update","documentKey":{"_id":"user-42"},"document":{"_id":"user-42","x":1}}""")
    queueStore.publish("""{"orderId": 7}""") // no operation / documentKey -> insert, no _id

    val pipeline = new ProcessingPipeline(
      queueStore, transform, writer,
      maxBatchSize = 3, maxBatchAgeMillis = 500L, pollIntervalMillis = 50L
    )
    val t = new Thread(() => pipeline.run(), "spec-op-pipeline")
    t.start()

    eventually(timeout(Span(10, Seconds)), interval(Span(100, Millis))) {
      captured.size shouldBe 3
    }
    pipeline.stop()
    t.join(15000)

    import scala.jdk.CollectionConverters._
    captured.asScala.map(_.operation).toList shouldBe List("delete", "update", "insert")
    // _id retained even for the delete (from documentKey); ObjectId unwrapped to its hex string.
    captured.asScala.map(_.docId).toList shouldBe
      List(Some("65f0a1b2c3d4e5f6a7b8c9d0"), Some("user-42"), None)
    captured.asScala.head.document shouldBe org.json4s.native.JsonMethods.parse(
      """{"operation":"delete","documentKey":{"_id":{"$oid":"65f0a1b2c3d4e5f6a7b8c9d0"}}}"""
    )

    queueStore.close()
  }
}
