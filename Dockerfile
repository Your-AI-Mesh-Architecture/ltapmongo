# ---------------------------------------------------------------------------
# Build stage: sbt + JDK 21 -> self-contained fat jar (sbt-assembly).
# Dependencies are resolved in their own layer (build.sbt + project/ only), so
# source-only changes rebuild fast.
# ---------------------------------------------------------------------------
FROM sbtscala/scala-sbt:eclipse-temurin-jammy-21.0.2_13_1.10.4_2.13.15 AS build
WORKDIR /build

COPY build.sbt .
COPY project/build.properties project/plugins.sbt project/
RUN sbt update

COPY src/ src/
RUN sbt assembly

# ---------------------------------------------------------------------------
# Runtime stage: JRE only, non-root.
#
# Chronicle Queue's required --add-opens/--add-exports flags are baked into the
# fat jar's manifest (Add-Opens / Add-Exports, see build.sbt), so a plain
# `java -jar` is enough. JVM sizing is injected at deploy time via the
# JDK_JAVA_OPTIONS env var (the exec-form ENTRYPOINT cannot expand env vars).
#
# Graceful shutdown: SIGTERM (Docker's and Kubernetes' stop signal) triggers the
# shutdown hook that drains the final batch to Delta before exit.
# ---------------------------------------------------------------------------
FROM eclipse-temurin:21-jre-jammy

RUN useradd --uid 1001 --create-home --shell /usr/sbin/nologin app \
    && mkdir -p /app/data /app/config \
    && chown -R app:app /app
WORKDIR /app
USER app

COPY --from=build --chown=app:app /build/target/scala-2.13/ltapmongo-assembly-*.jar /app/app.jar

# Pipeline topology (JSON or YAML) — in Kubernetes this comes from the ConfigMap
# mounted at /app/config. Chronicle queue + checkpoints live under /app/data
# (mount a persistent volume there).
ENV PIPELINES_CONFIG=/app/config/pipelines.yaml \
    CHECKPOINT_PATH=/app/data/checkpoints

VOLUME ["/app/data"]

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
