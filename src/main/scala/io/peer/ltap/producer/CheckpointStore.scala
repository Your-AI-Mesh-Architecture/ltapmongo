package io.peer.ltap.producer

import com.typesafe.scalalogging.LazyLogging

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardCopyOption}

/** A tiny durable key→value store used to checkpoint resume positions: the Mongo change-stream
  * resume token on the producer side, and the consumer's committed offset (see
  * [[io.peer.ltap.queue.ConsumerOffsetStore]]).
  *
  * Backends: [[FileCheckpointStore]] (local disk, the default — good for testing) and
  * [[MongoCheckpointStore]] (a small collection, for durable external storage). Selected via the
  * optional top-level `checkpointStore` section of the pipeline config.
  *
  * Writes must be durable and atomic per key: after [[save]] returns, a crash-restart must read
  * back the saved value (or a newer one), never a torn write.
  */
trait CheckpointStore extends AutoCloseable {

  /** Durably write `value` for `key`. */
  def save(key: String, value: String): Unit

  /** Read the value for `key`, or `None` if no checkpoint exists yet. */
  def load(key: String): Option[String]

  /** Release any backend resources. Idempotent; default no-op. */
  override def close(): Unit = ()
}

/** File-backed [[CheckpointStore]]: one small file per key under `baseDir`.
  *
  * Writes are crash-safe: the value is written to a temp file, fsync'd to disk, then atomically
  * renamed over the target. A reader therefore always sees either the old value or the new value,
  * never a torn write. This is deliberately the simplest thing that is actually durable — no extra
  * dependencies, just JDK NIO.
  */
class FileCheckpointStore(baseDir: String) extends CheckpointStore with LazyLogging {

  private val dir: Path = Paths.get(baseDir)
  Files.createDirectories(dir)

  /** Sanitize a key into a safe filename. */
  private def fileFor(key: String): Path =
    dir.resolve(key.replaceAll("[^A-Za-z0-9._-]", "_") + ".ckpt")

  /** Durably write `value` for `key` (fsync + atomic rename). */
  override def save(key: String, value: String): Unit = {
    val target = fileFor(key)
    val tmp    = dir.resolve(target.getFileName.toString + ".tmp")
    val bytes  = value.getBytes(StandardCharsets.UTF_8)

    val channel = Files.newByteChannel(
      tmp,
      java.util.EnumSet.of(
        java.nio.file.StandardOpenOption.CREATE,
        java.nio.file.StandardOpenOption.WRITE,
        java.nio.file.StandardOpenOption.TRUNCATE_EXISTING
      )
    )
    try {
      channel.write(java.nio.ByteBuffer.wrap(bytes))
      channel match {
        case fc: java.nio.channels.FileChannel => fc.force(true) // fsync data + metadata
        case _                                 => ()
      }
    } finally channel.close()

    Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
  }

  /** Read the value for `key`, or `None` if no checkpoint exists yet. */
  override def load(key: String): Option[String] = {
    val target = fileFor(key)
    if (!Files.exists(target)) None
    else Some(new String(Files.readAllBytes(target), StandardCharsets.UTF_8))
  }
}
