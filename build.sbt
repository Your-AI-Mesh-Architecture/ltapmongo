// 2.13.15+ required: Pekko 1.1.x pulls in scala-library 2.13.15, and SIP-51 forbids the
// compiler being older than scala-library on the classpath.
ThisBuild / scalaVersion := "2.13.15"
ThisBuild / version      := "0.1.0"
ThisBuild / organization := "com.peerislands"

// Chronicle Queue needs these JVM opens on Java 17+ (module system access to internals).
// Shared by `run` and `test` (both touch Chronicle) and baked into the assembly manifest.
lazy val chronicleJvmOpts = Seq(
  "--add-exports=java.base/jdk.internal.ref=ALL-UNNAMED",
  "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED"
)

lazy val root = (project in file("."))
  .settings(
    name := "ltapmongo",

    libraryDependencies ++= Seq(
      // --- Embedded queue (durable, persistent store) ---
      "net.openhft" % "chronicle-queue" % "2026.4",

      // --- Producers (CDC sources that publish into the queue) ---
      // MongoDB Change Stream watcher; also backs the MongoDB checkpoint store
      "org.mongodb" % "mongodb-driver-sync" % "5.2.1",

      // --- Streaming runtime (Apache-2.0 fork of Akka 2.6) ---
      "org.apache.pekko" %% "pekko-stream" % "1.1.5",
      "org.apache.pekko" %% "pekko-slf4j"  % "1.1.5",

      // --- Delta Kernel (write API) ---
      "io.delta" % "delta-kernel-api"      % "3.2.1",
      "io.delta" % "delta-kernel-defaults" % "3.2.1",

      // Kernel-defaults needs a Hadoop FileSystem implementation even for local disk
      "org.apache.hadoop" % "hadoop-client-api"     % "3.3.6",
      "org.apache.hadoop" % "hadoop-client-runtime"  % "3.3.6",

      // --- JSON handling ---
      "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.17.2",
      "com.fasterxml.jackson.core"    % "jackson-databind"     % "2.17.2",
      // YAML pipeline configs (k8s ConfigMaps) — converted to JSON, then parsed as usual
      "com.fasterxml.jackson.dataformat" % "jackson-dataformat-yaml" % "2.17.2",
      // json4s powers the ported jflow transform DSL (FieldExpr config -> JValue transforms)
      "org.json4s" %% "json4s-native" % "4.0.7",

      // --- Logging ---
      "ch.qos.logback" % "logback-classic" % "1.5.6",
      "com.typesafe.scala-logging" %% "scala-logging" % "3.9.5",

      // --- Testing ---
      "org.scalatest"    %% "scalatest"            % "3.2.18" % Test,
      "org.apache.pekko" %% "pekko-stream-testkit" % "1.1.5"  % Test
    ),

    Compile / run / javaOptions ++= chronicleJvmOpts,
    // Tests exercise Chronicle too, so they need the same opens.
    Test / javaOptions ++= chronicleJvmOpts,
    Test / fork := true,
    fork := true,

    assembly / mainClass := Some("io.peer.ltap.Main"),
    // Bake the module-system flags into the fat-jar manifest so `java -jar` honors
    // them automatically — otherwise Chronicle Queue can't reach JDK internals on
    // Java 17+ and logs "Chronicle products may require command line arguments...".
    // (The Compile/run javaOptions above only cover `sbt run`.)
    assembly / packageOptions += Package.ManifestAttributes(
      "Add-Exports" -> "java.base/jdk.internal.ref java.base/sun.nio.ch",
      "Add-Opens"   -> "java.base/java.lang java.base/java.lang.reflect java.base/java.io java.base/java.util"
    ),
    assembly / assemblyMergeStrategy := {
      // Keep service-provider registrations from every jar by concatenating them.
      // Discarding these breaks the java.util.ServiceLoader lookups that Hadoop
      // (org.apache.hadoop.fs.FileSystem -> the file:// scheme) and SLF4J/Logback
      // rely on, which is what caused "No FileSystem for scheme file" and
      // "No SLF4J providers were found" when running the fat jar.
      case PathList("META-INF", "services", _ @ _*) => MergeStrategy.concat
      // Pekko ships a reference.conf in every module; keeping only one (via the
      // catch-all `first` below) makes the ActorSystem fail at startup with
      // "No configuration setting found". Concatenate them instead.
      case "reference.conf" | "application.conf" => MergeStrategy.concat
      // Drop per-jar signatures and manifests (assembly writes its own manifest).
      case PathList("META-INF", xs @ _*)
          if xs.lastOption.exists { n =>
            val l = n.toLowerCase
            l.endsWith(".sf") || l.endsWith(".dsa") || l.endsWith(".rsa") || l == "manifest.mf"
          } =>
        MergeStrategy.discard
      case PathList("META-INF", _ @ _*) => MergeStrategy.first
      // Multiple deps ship a module-info.class; none are usable on the flat classpath.
      case "module-info.class" => MergeStrategy.discard
      case _ => MergeStrategy.first
    }
  )
