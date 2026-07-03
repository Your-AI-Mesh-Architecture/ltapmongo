# ltapmongo

Single-node, config-driven CDC pipeline: a **MongoDB change stream** (or demo publisher) feeds an
embedded, durable **Chronicle Queue**; each configured sink runs as its own backpressured
**Apache Pekko Streams** graph over that queue — transform (jflow JSON DSL) → count/age batching →
one **Delta Kernel** commit per batch (no Spark). Exactly-once on the queue→Delta leg.

```
source (mongodb change stream | demo)
   │  publish(json, sourceEventId)                 producer checkpoints its resume token
   ▼
Chronicle Queue  (data/queues/<pipeline>/)         durable, memory-mapped append log
   │  fan-out: one named tailer per sink
   ├──────────────────────────┬─────────────────────────────
   ▼ sink "a" (own stream)    ▼ sink "b" (own stream)
transform (map | explode)   transform
   ▼                          ▼
groupedWithin(count, age)   groupedWithin
   ▼                          ▼
Delta table A               Delta table B          1 batch = 1 idempotent commit
```

## Run

```bash
sbt compile
sbt run          # uses src/main/resources/pipelines.json (demo source) by default
```

Stop with **SIGTERM** (`kill <pid>`) for a graceful drain — Chronicle Queue installs its own SIGINT
handler that bypasses JVM shutdown hooks, so Ctrl-C will not flush the final batch.

Env vars: `PIPELINES_CONFIG` (config path or classpath resource, default `pipelines.json`),
`CHECKPOINT_PATH` (file checkpoint dir, default `data/checkpoints`).

Configs may be **JSON or YAML** — a `.yaml`/`.yml` `PIPELINES_CONFIG` is converted internally and
supports everything the JSON form does (schema order included).

## Configuration

One JSON file declares the whole topology — an array of pipelines, or an object form that can also
select the checkpoint store:

```json
{
  "checkpointStore": { "type": "mongodb", "uriEnv": "MONGO_URI",
                       "database": "test", "collection": "pipeline_checkpoints" },
  "pipelines": [
    {
      "name": "orders",
      "source": { "type": "mongodb", "uriEnv": "MONGO_URI", "database": "test", "collection": "orders" },
      "maxBatchSize": 10,
      "maxBatchAgeMillis": 5000,
      "sinks": [
        {
          "name": "flat",
          "transform": {
            "type": "map",
            "fields": {
              "customer": { "type": "j/upper", "value": { "type": "j/fld", "field": "document.customer" } },
              "amount":   { "type": "j/fld", "field": "document.amount" },
              "items":    { "type": "j/fld", "field": "document.items" }
            }
          },
          "target": {
            "type": "delta",
            "path": "data/delta-orders",
            "schema": { "customer": "string", "amount": "double", "items": "json" },
            "partitionBy": ["_operation"]
          }
        }
      ]
    }
  ]
}
```

- **source**: `mongodb` (change stream; `uri` or `uriEnv`) or `demo` (synthetic orders).
- **transform**: `map` (1→1 document) or `explode` (1→N, one per array element); fields are jflow
  `j/...` expressions (`j/fld`, `j/upper`, `j/concat`, `j/arr`, `j/add`, ...).
- **target**: `delta` with a `path` and, optionally, a typed `schema`, `partitionBy`, and
  `hadoopConf` (below).

### Partitioning

`partitionBy` lists table columns to Hive-partition by (`<col>=<value>/` directories), applied
when the table is created; absent → un-partitioned. Any table column works — declared data columns
or meta columns (`_operation` is a natural choice for a CDC changelog). A batch spanning several
partition values still commits as **one** Delta version. For derived partitions (e.g. a date from
a timestamp), compute the value as a transform field, declare it in the schema, and partition on
it. Changing `partitionBy` for an existing table is rejected with a clear error — repartitioning
means writing to a fresh path.

### Typed output (RDBMS-style)

With a `schema` — an **ordered** `{ "column": "type" }` object; types `string`, `int`, `long`,
`double`, `boolean`, `json` (subdocument/array stored as compact JSON text) — each event lands as
one typed row. Without it, the legacy shape applies: the whole document in a single JSON-string
`payload` column.

Typed tables are append-only CDC changelogs. Meta columns precede the declared ones:

| column | meaning |
|---|---|
| `_id` | source document's `_id` (from the change-stream `documentKey`) — **retained by default, present even on deletes** |
| `_event_id` | pipeline's per-message id |
| `_original_timestamp` / `_processed_at` | event / processing epoch millis |
| `_source_event_id` | Mongo resume token (dedup of producer replays) |
| `_operation` | `insert` \| `update` \| `replace` \| `delete` |

Delete events land with `_operation = "delete"`, `_id` populated, and null data columns (Delta
Kernel has no MERGE; the latest row per `_id` is the current state). Note: `explode` sinks emit
zero rows for deletes (the array is absent) — deletes surface through `map` sinks.

### Cloud output

`path` accepts any Hadoop FileSystem URI — local paths are for testing. Add the connector for your
cloud to `build.sbt` and pass credentials via `hadoopConf`:

| cloud | dependency | path |
|---|---|---|
| AWS S3 | `"org.apache.hadoop" % "hadoop-aws" % "3.3.6"` | `s3a://bucket/tables/orders` |
| GCS | `"com.google.cloud.bigdataoss" % "gcs-connector" % "hadoop3-2.2.x"` | `gs://bucket/tables/orders` |
| Azure ADLS | `"org.apache.hadoop" % "hadoop-azure" % "3.3.6"` | `abfss://fs@acct.dfs.core.windows.net/orders` |

```json
"target": {
  "type": "delta",
  "path": "s3a://my-bucket/tables/orders",
  "schema": { ... },
  "hadoopConf": { "fs.s3a.aws.credentials.provider": "com.amazonaws.auth.DefaultAWSCredentialsProviderChain" }
}
```

Prefer ambient credentials (instance profiles, workload identity, `AWS_*` env vars) over literal
secrets in `hadoopConf`.

### Checkpoint store

Checkpoints hold the producer's resume position (Mongo resume token) and each sink's committed
offset. Backends:

- **file** (default): one fsync'd file per key under `CHECKPOINT_PATH` — fine for testing.
- **mongodb**: one document per key, `WriteConcern.MAJORITY` — durable external storage with zero
  new infrastructure since Mongo is already the source. Configure via the top-level
  `checkpointStore` section (see above).

Saves sit on the producer's hot path (checkpoint per published event), so a same-region Mongo is
recommended.

## Deploy (Docker / Kubernetes)

```bash
docker build -t ltapmongo:0.1.0 .          # multi-stage: sbt assembly -> JRE-only image
docker run -e PIPELINES_CONFIG=... -v $PWD/data:/app/data ltapmongo:0.1.0

kubectl create secret generic ltapmongo-secrets \
  --from-literal=mongo-uri='mongodb+srv://user:pass@cluster/...'
kubectl apply -f k8s/deployment.yaml
```

`k8s/deployment.yaml` carries the whole pipeline topology **in YAML** inside its ConfigMap —
edit it there, `kubectl apply`, and restart the pod. The Deployment pins `replicas: 1` with
`strategy: Recreate`: the embedded Chronicle queue is single-writer, so two pods must never share
the data volume. Kubernetes stops pods with SIGTERM, which triggers the graceful drain
(`terminationGracePeriodSeconds: 60` gives the final batch time to commit). Chronicle's JVM
`--add-opens` flags are baked into the fat-jar manifest, so the container runs a plain `java -jar`.

## Delivery guarantees

- **Source → queue: at-least-once.** The resume token is checkpointed *after* each publish.
- **Queue → Delta: exactly-once.** Each batch's max Chronicle index is both the Delta transaction
  id (`withTransactionId` — replays are rejected) and, after the commit, the persisted high-water
  mark the tailer resumes past on restart.
- Producer-level replays are de-dupable downstream via `_source_event_id`.

## Testing

```bash
sbt test
```

The suite covers config parsing (type-hint dispatch, schema order/validation, checkpoint-store
section), transforms, the typed and legacy Delta writers (including delete rows, idempotent
replays, and the existing-table schema guard), crash-resume, and graceful drain. The MongoDB
checkpoint backend needs a live Mongo: set `MONGO_URI`, switch the config to the `mongodb` source
and checkpoint store, insert/delete a document, and confirm the delete row lands with `_id`
populated and the resume token appears in `pipeline_checkpoints`.

## Known simplifications

- **Failed messages are logged and dropped**, not dead-lettered (`ProcessingPipeline.process`).
- **Append-only changelog** — compaction to a current-state mirror table is a downstream job.
- **Un-partitioned tables** — the Kernel write flow supports partitioning; not wired up yet.
