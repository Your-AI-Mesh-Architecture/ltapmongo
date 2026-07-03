package io.peer.ltap.sink

import io.peer.ltap.transform.Transform
import io.peer.ltap.writer.Writer

/** One output leg of a pipeline: a [[Transform]] applied to each source document, written to a
  * [[Writer]] (the target).
  *
  * A pipeline has one source and many sinks; each sink runs as its **own Pekko stream** over the
  * shared Chronicle queue (wired in `Main`), so one source read fans out to several independent
  * transform→write legs. Parsed via json4s `@JsonTypeHint` extraction — see
  * `io.peer.ltap.config.PipelineFormats`.
  */
case class Sink(name: String, transform: Transform, target: Writer)
