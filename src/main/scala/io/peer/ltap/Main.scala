package io.peer.ltap

import com.typesafe.scalalogging.LazyLogging
import io.peer.ltap.config.PipelineConfig
import io.peer.ltap.config.PipelineConfig.PipelineDef
import io.peer.ltap.producer.{CheckpointStore, Producer}
import io.peer.ltap.queue.{ConsumerOffsetStore, JsonQueueStore}
import io.peer.ltap.sink.Sink
import org.apache.pekko.actor.ActorSystem

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.io.{Codec, Source}

/** Config-driven entry point.
  *
  * The entire topology is declared in one JSON file (see [[config.PipelineConfig]]): an array of
  * pipelines, each with a `source` (MongoDB change stream or a `demo` publisher) and one or more
  * `sinks`. Each sink bundles a transform and a writer (target) and runs as its **own Pekko stream**
  * over the shared Chronicle queue, so one source read fans out to several independent legs.
  *
  *   source ─> Chronicle queue ┬─> sink "a": transform ─> Delta table A   (one Pekko stream)
  *                             └─> sink "b": transform ─> Delta table B   (another Pekko stream)
  *
  * The config path comes from `PIPELINES_CONFIG` (a file path or classpath resource; default
  * `pipelines.json`). Stop cleanly with SIGTERM (`kill <pid>`) — Chronicle Queue's own SIGINT
  * handler bypasses JVM shutdown hooks, so Ctrl-C will not drain gracefully.
  */
object Main extends LazyLogging {

  /** One running sink: its Pekko pipeline and consumer thread. */
  private final case class Leg(name: String, pipeline: ProcessingPipeline, thread: Thread)

  /** One running pipeline: a queue, the source producer feeding it, and one leg per sink. */
  private final case class Running(queueStore: JsonQueueStore, producer: Producer, legs: Seq[Leg])

  def main(args: Array[String]): Unit = {
    val configPath = sys.env.getOrElse("PIPELINES_CONFIG", "pipelines.json")

    val topology = PipelineConfig.parseTopology(readConfig(configPath))
    val defs: List[PipelineDef] = topology.pipelines
    logger.info(s"Loaded ${defs.size} pipeline(s) from $configPath: ${defs.map(_.name).mkString(", ")}")

    implicit val system: ActorSystem = ActorSystem("ltapmongo")
    // File store at CHECKPOINT_PATH (default data/checkpoints) unless the config's top-level
    // `checkpointStore` section selects the MongoDB backend.
    val checkpointStore = topology.checkpointStore.build(sys.env)

    val running: Seq[Running] = defs.map(buildPipeline(_, checkpointStore))

    // Start consumer legs first so nothing is missed, then the producers.
    running.foreach(_.legs.foreach(_.thread.start()))
    running.foreach(_.producer.start())

    sys.addShutdownHook {
      logger.info("Shutdown signal received, stopping pipelines...")
      // Stop producers first so no new messages arrive while the legs drain.
      running.foreach { r =>
        try r.producer.close()
        catch { case e: Exception => logger.error(s"Error stopping producer ${r.producer.name}: ${e.getMessage}", e) }
      }
      val allLegs = running.flatMap(_.legs)
      allLegs.foreach(_.pipeline.stop())
      allLegs.foreach(_.thread.join(10000))
      running.foreach(_.queueStore.close())
      try checkpointStore.close()
      catch { case e: Exception => logger.error(s"Error closing checkpoint store: ${e.getMessage}", e) }
      Await.ready(system.terminate(), 10.seconds)
    }

    running.foreach(_.legs.foreach(_.thread.join()))
  }

  private def buildPipeline(p: PipelineDef, checkpointStore: CheckpointStore)(implicit system: ActorSystem): Running = {
    val queueStore = new JsonQueueStore(p.queuePath)

    val producer: Producer = p.source.writer(queueStore, checkpointStore)

    val legs = p.sinks.map(buildLeg(p, _, queueStore, checkpointStore))
    Running(queueStore, producer, legs)
  }

  /** Wire one sink as its own Pekko stream: transform processor + Delta writer + committed-offset
    * store + a dedicated ProcessingPipeline/thread reading the shared queue via its own tailer. */
  private def buildLeg(p: PipelineDef, sink: Sink, queueStore: JsonQueueStore, checkpointStore: CheckpointStore)(
      implicit system: ActorSystem
  ): Leg = {
    val id          = s"${p.name}-${sink.name}"
    val offsetStore = new ConsumerOffsetStore(checkpointStore, key = s"consumer-offset-$id")
    val batchWriter = sink.target.batchWriter(Some(offsetStore), s"ltapmongo-$id")

    val pipeline = new ProcessingPipeline(
      queueStore = queueStore,
      transform = sink.transform,
      batchWriter = batchWriter,
      maxBatchSize = p.maxBatchSize,
      maxBatchAgeMillis = p.maxBatchAgeMillis,
      pollIntervalMillis = p.pollIntervalMillis,
      tailerName = s"delta-writer-$id",
      offsetStore = Some(offsetStore)
    )

    val thread = new Thread(() => pipeline.run(), s"pipeline-consumer-$id")
    thread.setDaemon(false)
    Leg(id, pipeline, thread)
  }

  /** Read the config from disk if the path exists, otherwise from the classpath. `.yaml`/`.yml`
    * configs (the natural shape inside a Kubernetes ConfigMap) are converted to JSON first.
    */
  private def readConfig(path: String): String = {
    val file = new java.io.File(path)
    val text =
      if (file.isFile) {
        val src = Source.fromFile(file)(Codec.UTF8)
        try src.mkString
        finally src.close()
      } else {
        val resource = if (path.startsWith("/")) path else s"/$path"
        val stream = Option(getClass.getResourceAsStream(resource))
          .getOrElse(throw new IllegalArgumentException(s"Pipeline config not found as file or classpath resource: $path"))
        val src = Source.fromInputStream(stream)(Codec.UTF8)
        try src.mkString
        finally src.close()
      }
    val lower = path.toLowerCase
    if (lower.endsWith(".yaml") || lower.endsWith(".yml")) config.YamlConfig.toJsonText(text) else text
  }
}
