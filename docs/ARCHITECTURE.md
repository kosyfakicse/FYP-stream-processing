# Project Reference: Architecture and Outcomes

TIN temporal attribution for streaming dataflows -- what the system is, how it is put
together, what works today, and what is still to build. This is the whole-project
reference; the per-area documents are listed in [Document index](#14-document-index).

Two students built it: the Java backend and the provenance capture, and the Python
dashboard. The backend is where the system actually runs; the dashboard is a client of
its HTTP API and never opens the database file.

Status legend used throughout:

- **Working** -- code exists, is exercised by tests, and has been run.
- **Deferred** -- decided and documented, deliberately not built yet.
- **Planned** -- direction agreed, nothing started.

## 1. Research context

The project demonstrates **how-much provenance** for stream processing, based on

> Kosyfaki, C., Zhang, R., Mamoulis, N., & Zhou, X. (2026).
> Toward temporal attribution analytics in dataflows. PVLDB 19(10), 2831-2838.

The paper's target is **backward attribution** (Where-From queries) over a Temporal
Interaction Network (TIN): given a result, walk the network backwards and say which
inputs produced it, and how much of it each input accounts for. The question the demo
data poses is:

> "Which tweets/users caused this hashtag to trend?"

What the system answers today is the measurable half of that question: for every fired
window and hashtag, the count and the upstream vertices it came from (`{"M1": n}` from
one feed, `{"M1": a, "M2": b}` when both feeds fired -- since 2026-12-28 attribution names
source vertices, not contributors), recorded beside a network of the operators that
produced it. The graph can be read in full over HTTP; the backward traversal over its
edges is not implemented yet, and the five query views in the dashboard are computed
client-side from the window results.

Two vocabularies are worth fixing up front, because the whole capture depends on them:

| Term | Meaning here |
|------|--------------|
| **State** | What one operator's box holds at a moment (a cumulative count, or a window's result). |
| **Interaction** | What one edge carried during one interval (a delta between two boxes). |
| **Window output** | One fired (window, category) result: `output_count` plus the source-vertex attribution map (`{"M1": a, "M2": b}`). |
| **Vertex** | An operator instance minted per run: `K1`/`K2` feeds, `S1`/`S2` source operators, `M1`/`M2` maps, `W1` window, `Sink1` sink. |

## 2. System at a glance

```
 source csv(s)
 (kind 1: demo tweets + demo_post posts; kind 2: twitter_x)
        |
        v
 +--------------------------- Flink 2.2.1 job (in-process MiniCluster) ---------------------------+
 |                                                                                               |
 |   K1 feed --> S1 source --> M1 map ---+                                                       |
 |                                       +--> W1 tumbling window --> Sink1 DuckDB sink           |
 |   K2 feed --> S2 source --> M2 map ---+                     (kind 1 only)                     |
 |                                                                                               |
 |   observers: BoxRecorder per feed/source/map vertex (K1, S1, M1, K2, S2, M2),                 |
 |              InteractionRecorder on each map -> W1 stream, firing rows at window close        |
 |   all branches union(...)ed into one DuckDbSink -> one DuckDbSinkWriter                       |
 +-----------------------------------------------------------------------------------------------+
        |
        v
 DuckDB ../data/attribution.duckdb
   runs, datasets, window_outputs, tin_vertices, tin_edges, tin_states, tin_interactions
        |
        +--> Spring Boot HTTP API, 8 endpoints, port 8000
        |         |
        |         +--> Streamlit dashboard (4 pages, 5 query views)
        |
        +--> run.bat graph <runId> (GraphReport, read-only, no server needed)
```

There are two planes over the same run, and they answer different questions:

- **Results plane** -- `window_outputs` / `GET /runs/{runId}`: the attribution answer
  (hashtag, window, count, source-vertex split, e.g. `{"M1": 21, "M2": 18}`). The
  dashboard's five queries read this.
- **Machinery plane** -- `tin_*` / `GET /runs/{runId}/graph`: the operator network,
  what each vertex held (`tin_states`) and what each edge carried (`tin_interactions`).
  This is the TIN itself; it is returned as data, not yet traversed.

### Status of the major pieces

| Piece | Status | Note |
|-------|--------|------|
| Pipeline kind 1, `demo` | Working | tweets csv + posts csv (two feeds) -> one hashtag extractor per feed -> shared 60s count -> DuckDB |
| Pipeline kind 2, `twitter_x` | Working | X dump -> hashtags column -> wide count -> DuckDB |
| Per-dataset windows | Working | entry override, fallback, divisibility validation |
| TIN capture (4 tables) | Working | boxes, interactions, firings, topology |
| Invariant checks 1-4 | Working | asserted in tests against stored rows |
| Graph read (HTTP + CLI) | Working | `GET /runs/{runId}/graph`, `run.bat graph <id>` |
| HTTP API, 8 endpoints | Working | uploads, runs, results, graph |
| Streamlit dashboard | Working | 4 pages; queries computed client-side |
| Pipeline kind 3, `nyc_taxi` | Planned | target number; no enum value or class yet |
| Pipeline kind 4, `nexmark` (q1, q2, q5) | Planned | one chain per query; the enum still declares `NEXMARK(3)` |
| Provenance ON/OFF switch | Planned | `provenance_enabled` is recorded, always true |
| Backward graph traversal | Deferred | no code walks `tin_edges` in reverse |
| Kafka replay | Deferred | compose file exists; nothing reads Kafka |

## 3. Technology stack and version coupling

| Layer | Choice | Version | Why it matters |
|-------|--------|---------|----------------|
| Language | Java | 17 (`release 17`) | Flink 2.2.1 and Spring Boot 4.1.2 both run on it |
| Stream engine | Apache Flink | 2.2.1 | Sink V2, event-time windows, MiniCluster |
| HTTP | Spring Boot | 4.1.2 | newest non-RC; brings Tomcat 11, Spring MVC 7, Jackson 3 |
| Config/JSON | Jackson | 2.x (from the Boot BOM) | `config.yaml` and `attribution_json` only |
| Storage | DuckDB JDBC | 2.0.0.1 | four-part version; engine major.minor is 2.0 |
| Tests | JUnit | 6.0.3 (BOM-pinned) | the BOM manages jupiter artifacts; 6 is a fact, not a choice |
| Build | Maven wrapper | 3.9.9 | `run.bat` finds it under `%USERPROFILE%\.m2\wrapper\dists` |
| Dashboard | Streamlit + Plotly + pandas | see `requirements.txt` | talks to the API only |

Coupling rules that are easy to break:

- Flink 2.2.1 needs the `--add-opens java.base/java.util` and `java.lang` JVM flags;
  `run.bat` and the surefire config already pass them.
- The Boot BOM manages two Jackson lines at once: Jackson 2 for this project's own
  formats, Jackson 3 for HTTP bodies. `pom.xml` is the one place versions come from.
- Spring Boot's repackage produces `BOOT-INF/classes`, which `flink run` cannot submit.
  That is accepted: every run goes through the in-process MiniCluster, not a cluster.
- DuckDB allows one read-write process per file. The API server is that process during
  a run; the CLI graph reader refuses to start while `serve` holds the handle.

## 4. Configuration model

`backend/src/main/resources/config.yaml` has three blocks, one question each:

| Block | Question | What it holds |
|-------|----------|---------------|
| `datasets` | Which data exists and how wide its windows are | one entry per dataset: `file`, optional `window_size_seconds`, plus `target_dataset`; `demo_post` is kind 1's companion feed, never a target |
| `pipeline` | What a run does to it | `pipeline_config` (kind), parallelism, fallback window, two ticks, `batch_size`, `duckdb_file` |
| `application` | What the API process needs besides | `uploads_dir`, `upload_ttl_days` |

### Pipeline kinds

`PipelineKind` is a closed enum, and `PipelineDefinitions` switches over it
exhaustively. A digit or a name is accepted in config; a declared-but-unimplemented
kind is refused before a run row is written.

| Kind | Name | Shape | Status |
|------|------|-------|--------|
| 1 | `demo` | tweets csv (`K1` chain) and posts csv (`K2` chain) -> one hashtag extractor per feed -> shared tumbling count -> DuckDB | Working |
| 2 | `twitter_x` | X dump csv -> hashtags column -> tumbling count -> DuckDB | Working |
| 3 | `nyc_taxi` | parquet trips -> trip-to-event map -> tumbling count -> DuckDB | Planned |
| 4 | `nexmark` | queries q1, q2, q5; one vertex chain per query | Planned |

The key design point: **the kind decides the shape, not the file name**. Kind 1 builds
two feed chains (`K1 -> S1 -> M1` from `demo`, `K2 -> S2 -> M2` from its
`demo_post` companion) that converge on one window; kind 2 builds one. The kinds differ
at the front -- loader and extractor -- and share the window, the sink and the same
observer branches per chain.

Target numbering (decided 2026-12-05): kind 3 is `nyc_taxi`, kind 4 is `nexmark` with
queries q1, q2 and q5. The shipped code still declares `NEXMARK(3)` and has no
`NYC_TAXI`; applying the renumbering means changing `PipelineKind`, the
`PipelineDefinitions` switch, the `config.yaml` comments that name kind 3, and the test
that asserts kind 3 is refused. Kind 4 also needs a query selector, because the three
queries build different chains.

### Windows and ticks

Three interval knobs, all seconds:

| Key | Decides | Shipped value |
|-----|---------|---------------|
| `window_size_seconds` | how long one trend is | `demo` 60; `twitter_x` 604800; fallback 60 |
| `state_tick_seconds` | how often the feed/source/map boxes are written (`K1`/`S1`/`M1`, and `K2`/`S2`/`M2` in kind 1) | 60 |
| `interaction_tick_seconds` | how often `K1->S1`, `S1->M1` and `M1->W1` are written (and `K2->S2`, `S2->M2`, `M2->W1` in kind 1) | 60 |

A tick must divide every window a run could use, entry overrides included, because a
tick that straddles a window boundary cannot be summed into that window's number.
`PipelineConfig.validateTicks()` and `DatasetConfig.validateWindows()` enforce this when
the config is read, so a bad pair fails at startup with both values in the message.

`twitter_x` needs its own width because its posts sit days apart: at 60s almost every
post is a window of its own and nothing aggregates. The committed config sets 604800s
(one week). `demo_post` is a companion of kind 1, never a target: it sets no window of
its own and is read at `demo`'s width.

Both `run.bat` and `POST /runs` read the config through the same `ConfigLoader`, and
every run stores the config it used in `runs.config_json`.

## 5. Pipeline architecture

### One interface per kind

`IPipelineDefinition.build(env, config, run, datasetCsv)` returns a `BuiltPipeline`:

- `ProvenanceGraph graph` -- the vertices and edges the run minted;
- `RunVertices chain` -- the three ids the sink stamps on every row (run, window, sink);
  each feed chain's `K`/`S`/`M` ids are handed straight to the recorders the definition
  builds;
- `List<DataStream<ProvenanceRecord>> provenance` -- the observer branches to merge.

`AttributionService` owns everything that must happen identically for every kind: the
run row, the topology insert, the single sink, and `env.execute`. The definition owns
only which operators are instantiated and what descriptions their vertices carry.

### The five-vertex chain, one per feed

Every working chain follows the vision paper's reference schema:

```
K1 (feed) --> S1 (source operator) --> M1 (map) --> W1 (window) --> Sink1 (sink)
```

Kind 1 builds two of these side by side -- `K1 -> S1 -> M1` from the tweets csv and
`K2 -> S2 -> M2` from the posts csv -- converging on one `W1 -> Sink1`. Kind 2 builds one:

| Vertex | `demo` chain (kind 1) | `demo_post` chain (kind 1) | `twitter_x` chain (kind 2) |
|--------|-----------------------|----------------------------|----------------------------|
| `K` | `K1`: `CsvDatasetLoader` -> `env.fromData(tweets)` | `K2`: `CsvDatasetLoader` -> `env.fromData(posts)` | `K1`: `TwitterXDatasetLoader` -> `env.fromData(posts)` |
| `S` | `S1`: logical "ingest and unify" vertex on the same row stream | `S2`: same | `S1`: same |
| `M` | `M1`: `HashtagExtractor` scans the tweet body | `M2`: `HashtagExtractor` scans the post body | `M1`: `HashtagColumnExtractor` parses the `hashtags` JSON column |
| `W` | shared `W1`: event-time tumbling count keyed by category | (same `W1`) | `W1`: same, at the entry's window width |
| `Sink` | shared `Sink1`: `DuckDbSink` (one writer for all record kinds) | (same `Sink1`) | `Sink1`: same |

Details that matter:

- **Timestamps are assigned before the map.** `assignTimestampsAndWatermarks` sits on
  each feed stream (tweets, posts), so the extractor's output inherits the record
  timestamp and every downstream stage knows its interval. The demo sources use
  `forMonotonousTimestamps()`; both loaders deliver sorted input (the demo files are
  verified at upload; the X loader sorts by `date_posted` itself).
- **The data is bounded.** Each definition loads its file(s) into memory and replays
  them with `env.fromData`, so a run finishes. There is no rate control and no ingestion
  time; a benchmark source that needs either must be written (see section 12).
- **The event type is shared.** `UnifiedEvent(eventId, contributor, quantity,
  category, timestamp, originVertex)`. `quantity` is a `long`, so money-like measures
  must be in cents. The category is the hashtag, uppercased and without `#`.
  `contributor` is the user/account the row came from; it builds `eventId` and is not an
  attribution key. `originVertex` is the map that emitted the event (`M1` or `M2`), and
  the window's attribution is keyed by it: a hashtag fed by both chains reports
  `{"M1": a, "M2": b}`.
- **The graph is written by the builder, not by an operator.** Each dataset is read
  before the job starts, so `K1`'s and `K2`'s descriptions can include their row counts,
  and the vertex ids are fixed for all rows the run writes.
- **`S1` is a logical vertex.** The feed already delivers unified rows, so no Flink
  operator sits between `K1` and `M1`; `S1` exists as a vertex and a box (two
  `BoxRecorder` branches on the same row stream, `K1->S1` and `S1->M1`) because the
  reference schema separates the feed from the source operator that ingests and unifies.
  `S2` is the same for the second feed chain.

### Vertex minting: `K1` is the first feed, not a fixed name

`ProvenanceGraph.mint(OperatorKind, description)` counts per operator type, and the
prefix comes from the type: `FEED` mints `K`, `SOURCE` `S`, `MAP` `M`, `FILTER` `F`,
`WINDOW` `W`, `SINK` `Sink`. So the first vertex is `K1` only because a chain mints its
feed first; kind 1 mints a second feed and gets `K2`, then `S2` and `M2` from the same
counters. `K` is inherited from the reference schema and does not mean Kafka here --
today the feed is a csv loader, later it could be a generator. A chain with no window
has no `W1`, and a filter stage would be `F1`. `graph.connect(a, b)` writes an edge; the
ids are per run because `tin_vertices` is keyed by `(run_id, vertex_id)`.

What is fixed today is the capture model, not the names: `RunVertices` carries the run,
window and sink ids -- everything a record stamped on its way through the shared `W1`
and `Sink1` needs -- and each feed chain wires its own recorders for `K->S`, `S->M` and
`M->W1`. A shorter chain (kind 4 q1) or a filter stage (kind 4 q2) needs the record and
the recorder wiring extended before its graph can be captured.

### Planned chains for kinds 3 and 4

Target shapes, not built; the exact operators are settled when each kind is written.

| Kind | Query | Chain (target) | Note |
|------|-------|----------------|------|
| 3 | `nyc_taxi` | `K1` parquet feed -> `S1` source -> `M1` trip-to-event -> `W1` count -> `Sink1` | contributor `PULocationID`, category `payment_type`, quantity in cents |
| 4 | nexmark q1 | `K1` generator -> `S1` source -> `M1` currency conversion -> `Sink1` | stateless; no `W1`, so the five-vertex model needs a shorter chain |
| 4 | nexmark q2 | `K1` generator -> `S1` source -> `F1` filter -> `Sink1` | first use of the filter vertex; no `W1` |
| 4 | nexmark q5 | `K1` generator -> `S1` source -> `M1` bid map -> `W1` windowed count -> `Sink1` | full q5 adds a top-N stage after `W1`, outside the current chain |

## 6. Provenance capture (the TIN)

### Why one measurement point per observer branch

An earlier capture measured everything inside the window function, so all interaction
rows were projections of one observation: `K1->M1` (the edge the source operator now
splits into `K1->S1` and `S1->M1`) was inferred from the window's events, and a tweet
with no hashtag appeared nowhere. The shipped capture measures at the stream each
operator actually consumes, once per feed chain:

| Recorder | Sits on | Writes |
|----------|---------|--------|
| `BoxRecorder` (feed) | the tweets/posts stream into `K1` (kind 1 also `K2`) | `K1`/`K2` state rows, and the `K->S` interaction |
| `BoxRecorder` (source) | the same row stream, as `S1`'s box (kind 1 also `S2`) | `S1`/`S2` state rows, and the `S->M` interaction |
| `BoxRecorder` (map) | the event stream into `M1` (kind 1 also `M2`) | `M1`/`M2` state rows |
| `InteractionRecorder` | the keyed event stream into `W1` | `M1->W1` (and `M2->W1`) interaction rows, per category |
| the firing | the window result | `W1->Sink1` interaction rows, and the `window_outputs` row |

Consequence: the feed and source boxes count **rows**, hashtag-free included; the maps
and `W1` count **events**, one per tag. In the kind-1 fixture, four tweets and two posts
make eight events: `K1`/`S1` hold 4 and `K2`/`S2` hold 2, while `M1` emits 5 and `M2`
emits 3 -- the gap is the point, and it is the reason the two streams are counted
separately.

### States versus interactions

| Row kind | What it means | `attribution_json` keys |
|----------|---------------|--------------------------|
| `K1`, `K2` state | rows read so far (cumulative) | `{}` -- nothing feeds the feed |
| `S1`, `S2` state | the same rows, held by the source vertex (cumulative) | **upstream vertex** (`{"K1": 4}`) |
| `M1`, `M2` state | events emitted so far (cumulative) | **upstream vertex** (`{"S1": 5}`) |
| `W1` state | one fired (window, category) result | **upstream vertices** -- each map that fired (`{"M1": 3, "M2": 2}`) |
| interaction | what one edge carried in one interval | **the upstream vertex** (`{"K1": 4}`) |
| `window_outputs` | the reported answer | **upstream vertices** (`{"M1": 3, "M2": 2}`) |

Rows are written only where a box changed. Flink does not call a window function for
an empty interval, so a quiet stretch writes nothing; the absence of a row means
"unchanged", not "empty". `W1` still reports only at window close -- a window function
cannot see its own bucket mid-flight, so a finer `state_tick_seconds` does not produce
mid-window `W1` rows (deferred; needs a `KeyedProcessFunction` with timers).

### One sink, one observer branch set per chain

`DuckDbSinkWriter` is the only thing in the job allowed to open the database. The
observer branches (three `BoxRecorder`s and one `InteractionRecorder` per feed chain,
plus the firing rows) are `union(...)`ed into one `DuckDbSink`, because DuckDB accepts
one read-write process per file and the at-least-once guard is "one flush plus a natural
unique key". `ProvenanceRecord` is the one record type all the branches produce
(`state`, `interaction`, `firing`).

### Invariants the capture makes assertable

1. For a vertex and the edge that carries its unit, `state(t+1) - state(t)` equals the
   interactions over that edge (except where a box resets).
2. For each (window, category), the sum of `M1->W1` and `M2->W1` interactions over the
   window equals `window_outputs.output_count`, which equals the total in
   `attribution_json`.
3. For each firing, the `W1` state row and the `W1->Sink1` interaction carry the same
   quantity.
4. Summed over a run, each feed's final box (`K1`'s and `S1`'s from the tweets csv,
   `K2`'s and `S2`'s from the posts csv) equals that csv's row count.

`ProvenanceInvariantTest` runs 1-3 against a two-tick, two-feed fixture; invariant 4
lives in `AttributionPipelineEndToEndTest`, where each file's row count is known. Both
tables share one key domain (source vertices), so a `W1` state map equals the `M1->W1`
and `M2->W1` maps summed over its window, and each box's map names the vertex feeding it
with the box's own quantity (`S1`'s equals the `K1->S1` interactions; `M1`'s is events,
so it outruns the `S1->M1` interaction's records); runs stored before 2026-12-28 keep
their older user-keyed `W1` maps and empty box maps.

## 7. Storage schema

`backend/src/main/resources/schema.sql`, applied at startup with `CREATE TABLE IF NOT
EXISTS`. Seven tables plus three sequences:

| Table | Key | Purpose |
|-------|-----|---------|
| `runs` | `run_id` | one row per attempt: `started_at`, `finished_at`, `dataset`, `config_json`, `provenance_enabled` |
| `datasets` | `dataset_id` | upload metadata; the file itself lives under `application.uploads_dir` |
| `window_outputs` | surrogate id; `(run_id, ...)` in queries | one row per fired (window, category): count + source-vertex map |
| `tin_vertices` | `(run_id, vertex_id)` | the operators a run built |
| `tin_edges` | `(run_id, source_vertex, target_vertex)` | the flows between them |
| `tin_states` | surrogate id, natural unique key | what a vertex's box held over `[time_start, time_end)` |
| `tin_interactions` | surrogate id, natural unique key | what an edge carried; `timestamp` is the interval end |

Deliberate design points:

- Every surrogate id draws from a named sequence; DuckDB 2.0 fills neither `SERIAL`
  nor `GENERATED AS IDENTITY` here.
- `category` is **nullable** on `tin_states` and `tin_interactions`: `K1`, `S1`, `M1`
  (and `K2`, `S2`, `M2`) and the `K->S`/`S->M` interactions are about rows and events,
  not one tag. `window_outputs.category` stays `NOT NULL`.
- The natural unique keys are the at-least-once guard. DuckDB treats two NULL
  categories as distinct, and `duckdb_jdbc 2.0.0.1` rejects `UNIQUE NULLS NOT
  DISTINCT`, so the guard covers the category-bearing rows only -- a measured,
  accepted cost.
- `CREATE TABLE IF NOT EXISTS` means an existing file keeps its old columns. A file
  written before a schema edit must be reset (`run.bat reset`) rather than migrated.
- `provenance_enabled` is written as `true` on every run. It records that the capture
  ran; it does not gate anything. The real ON/OFF switch is planned (section 12).

## 8. HTTP API

`backend/src/main/java/com/fyp/api/`, base URL `http://localhost:8000`, port from
`application.properties`. Eight endpoints:

| Method | Path | Does |
|--------|------|------|
| `POST` | `/datasets` | validate and keep a csv upload |
| `GET` | `/datasets` | list uploads, newest first |
| `GET` | `/datasets/{datasetId}` | one upload's metadata |
| `DELETE` | `/datasets/{datasetId}` | forget one upload (row and file) |
| `POST` | `/runs` | run the pipeline over a stored upload; returns the run id |
| `GET` | `/runs` | list runs, newest first |
| `GET` | `/runs/{runId}` | one run plus every window output |
| `GET` | `/runs/{runId}/graph` | one run as `{vertices, edges, states, interactions}` |

Conventions worth knowing before writing a client:

- Response field names are camelCase; the snake_case inside `runs.config_json` is the
  config snapshot, not the API.
- Metadata timestamps are ISO-8601 UTC (`...Z`); window boundaries and graph times are
  epoch **milliseconds** as numbers.
- Collections are bare arrays; the graph endpoint is the one object-of-four-arrays,
  because its four tables have four row shapes.
- Errors are `{"error": "..."}` on this API's 4xx/5xx; Spring answers some refusals
  (wrong content type, unparseable JSON) in its own shape.
- There is no auth, no CORS configuration, and no idempotency: two `POST /runs` calls
  are two runs.

### Run lifecycle (`POST /runs`)

```
datasetId -> find file
  -> RunContext.start: generate run id, snapshot config
  -> PipelineDefinitions.of(kind)        (refuses an unimplemented kind first)
  -> ensureSchema()
  -> runs.recordStart (finished_at NULL)
  -> definition.build(...)               (source read, graph minted)
  -> insert tin_vertices + tin_edges
  -> union the observer branches (one set per feed chain) -> DuckDbSink
  -> env.execute (in-process MiniCluster, synchronous, bounded input)
  -> runs.recordFinish
```

A failed run leaves its `runs` row with `finished_at` NULL, so `GET /runs` is a list of
attempts. `GET /runs/{runId}` for a failed run is `200` with `"windows": []`; only an
unknown id is a 404. Reads block behind a running job because one service owns one
DuckDB connection.

### Upload constraint

`POST /datasets` runs `DatasetScan`, which accepts only the tweets csv shape:
`user_id,text,timestamp`, no commas in fields, epoch-millisecond timestamps, sorted.
So the HTTP path is **kind-1-shaped**: it cannot upload the `twitter_x` dump or a
parquet file. Kind 2 runs are started from the command line against a configured file
(`run.bat job twitter_x 2`). Broadening uploads is a real design item, not a bug.

## 9. Frontend

`frontend/`, Streamlit. It communicates with the backend only through the API; it never
opens DuckDB. Base URL comes from `BACKEND_API_URL` (`.env` or environment, default
`http://localhost:8000`).

| Page | File | What it does |
|------|------|--------------|
| Overview | `pages/1_Overview.py` | latest finished run: metrics, top hashtags, latest windows |
| Query & Lineage | `pages/2_Query.py` | five query tabs over one run's window outputs |
| TIN Network | `pages/3_TIN_Network.py` | **static mock** topology diagram; not wired to `/graph` |
| Insert Data | `pages/4_Insert_Data.py` | upload / generate / edit a tweets csv, then `POST /datasets` + `POST /runs` |

`components/query_engine.py` is where the five provenance queries are defined. All of
them are computed over the `windows` array of `GET /runs/{runId}` -- the results plane,
not the TIN:

| Query | Input | Returns |
|-------|-------|---------|
| Backward | one output (window, category) | contributor counts and weights (`count / output_count`) |
| Forward | one contributor | every (window, category) they fed, with quantity and weight |
| Temporal | one category | its ordered series of windows |
| Flow | a minimum quantity | contributor -> category pairs summed over windows |
| Versioning | two outputs | per-contributor weight/count diff and the count delta |

These query types were defined against a contributor-keyed `attribution` map; since
2026-12-28 the backend stores vertex keys there (`{"M1": n}`, or `{"M1": a, "M2": b}`
on a kind-1 run where both feeds fired), so the dashboard's Backward, Forward and Flow
views show map vertices (`M1`, `M2`) as contributors until the frontend is updated. The
chart code itself is unchanged and reads whatever keys the map holds.

This is how-much reporting over stored results. The operator-level flow
(`tin_interactions`, "what did `M1 -> W1` carry") is exposed by `/graph` and is not what
the dashboard's Flow tab computes.

## 10. Data assets

| Dataset | Role | Size | Window | Status |
|---------|------|------|--------|--------|
| `demo` | demo + correctness | 50 tweets, 3 users | 60s | Working (kind 1) |
| `demo_post` | kind 1's second feed (meta-mimic) | 40 posts, 3 users | inherits the run's | Working (kind 1) |
| `twitter_x` | realistic text | 1,000 posts, 848 users, 2019-2024 | 604800s | Working (kind 2) |
| `nyc_taxi` | real-world volume | 3,837,248 trips x 21 columns, June 2026 | undecided | Profiled; kind 3 planned |
| `nexmark` | performance benchmark | configurable generator | per query | Planned (kind 4) |

### demo and demo_post

`data/raw/demo.csv` and `data/raw/demo_post.csv` (both gitignored; generated by
`scripts/data/generate_tweet_data.py`, the second with `--style posts`). Same columns
`user_id,text,timestamp`. Kind 1 reads the pair as its two feeds -- tweets (`K1`) and
meta-mimic posts (`K2`) -- and reports per-origin attribution `{"M1": a, "M2": b}`. The
committed pair sits in one 60s window with counts AI 39 (`M1` 21, `M2` 18), DATA 48
(29, 19), UST 14 (7, 7). An upload replaces only the tweets feed; the companion posts
file still comes from config, so an API run reads both.

### twitter_x

`data/raw/twitter-posts.csv`, a 1,000-row luminati-io sample used for kind 2. Facts from
profiling: 848 distinct posters; 2019-06-07 to 2024-09-01; 233 posts carrying hashtags;
519 tag events; 420 distinct casefolded tags; 767 posts with the literal string `null`
in the hashtags column. The loader is an RFC 4180 parser that unquotes the dump's extra
quote layer, sorts by `date_posted`, and projects `user_posted`, `date_posted`,
`hashtags`; the extractor parses the JSON array, drops `null`, and uppercases with
`Locale.ROOT`.

### nyc_taxi

`data/raw/yellow_tripdata_2026-06.parquet`, profiled but not connected: the config
entry has `file: null` and there is no pipeline kind for it. Profile: 3,837,248 rows,
21 columns, June 2026 complete (30 days, median 127,145 rows/day) plus 17 stray rows, one
dated 2008-12-31. 258 pickup zones; `VendorID` has four observed values; `payment_type`
is dominated by 1 (2,432,871) and 0 (1,013,500, the null cluster of flex fares).

Recommended role mapping (a recommendation; the code enforces none of it yet):

| Event role | Column | Why |
|------------|--------|-----|
| contributor | `PULocationID` | 258 zones behave like contributors |
| category | `payment_type` | a small categorical key |
| timestamp | `tpep_pickup_datetime` | event time, month-scoped |
| quantity | `total_amount` in cents | `UnifiedEvent.quantity` is a long |

Wiring it needs a Parquet source (`flink-parquet` + `parquet-avro` are not on the
classpath) and a month filter for the stray rows. The target numbering gives it kind 3;
the enum does not have it yet.

`backend/docs/DATASETS.md` has the full column profile; `QUERIES.md` has worked
examples and projections.

## 11. Outcomes

What the project delivers today, with the evidence:

1. **A working Java/Flink pipeline**, replacing the Python prototype, with two runnable
   shapes selected by config (kinds 1 and 2) and room for more behind one factory.
2. **TIN provenance capture** at one measurement point per observer branch (feed, source
   and map boxes, map-to-window interactions, firings), across both feed chains in kind
   1, into four `tin_*` tables written beside `window_outputs` through one sink. The four
   invariants are asserted in tests against stored rows.
3. **Per-dataset windows** with startup validation: a tick that does not divide every
   configured window is refused before a job is built.
4. **A read surface for the network**: `GET /runs/{runId}/graph` returns the four tables
   as one body, and `run.bat graph <runId>` prints the same rows with no HTTP server.
5. **An eight-endpoint HTTP API** covering uploads, runs, results and the graph, with a
   Python smoke client (`frontend/test.py`) that walks the whole path.
6. **A Streamlit dashboard** with four pages and five query views over a stored run.
7. **Documentation set**: this file, `backend/docs/TIN.md` (capture semantics),
   `API.md` (contract), `DATASETS.md` (data profile), `QUERIES.md` (definitions and
   worked examples), plus the two READMEs.
8. **A test suite of 173 tests, 0 failures** (latest surefire run), covering loaders,
   extractors, window attribution, the sink, the repositories, the API and the
   invariants.
9. **Real runs recorded**: demo under kind 1, twitter_x under kind 2, both
   readable back through the API and the graph route.

What it does not deliver yet: a server-side Where-From traversal, a benchmark pipeline,
the provenance ON/OFF comparison, a real-world-volume dataset, or a dashboard view of
the TIN itself. Those are the next items.

## 12. Evaluation plan: Nexmark

Nexmark is a benchmark suite, not a dataset entry: a deterministic, query-blind
**generator** (Person, Auction, Bid with event time `dateTime`) plus a fixed library of
queries q0-q22. The generator's rate, volume, stream mix, skew and seed are knobs, so
the same event stream can drive any query. The config's `datasets.nexmark` placeholder
is a separate thing from the benchmark itself.

### Query choice

Kind 4 runs one of three queries: q1, q2 or q5.

| Query | Fit for TIN | Role |
|-------|-------------|------|
| q5 (hot items) | best fit: windowed bid count per auction, naturally keyed by `auctionId` with `bidder` as contributor | primary workload |
| q1 (currency conversion) | stateless map-like step | stateless control |
| q2 (selection) | stateless filter over bids | stateless control |

q5's top-N step does not fit the current five-vertex chain (`K1->S1->M1->W1->Sink1`
has no ranking operator); the windowed-count core does. The evaluation therefore measures the
attribution chain under a Nexmark-shaped load, not a full q5 implementation, unless a
ranking stage is added.

### What to measure

The claim under test is the cost of provenance, so every metric is collected twice --
capture ON and capture OFF:

- throughput (events/s) and end-to-end latency percentiles (p50, p99);
- CPU and memory of the job process, and disk growth of the DuckDB file;
- provenance overhead per event (rows written per event, bytes per event);
- with capture ON, the four invariants must still hold.

Protocol: warmup run discarded, at least 5 repetitions per configuration, medians
reported, interleaved ON/OFF runs, fixed Windows power plan. These are conventions
taken from the Nexmark methodology, not the v1 runner code (which targets old Flink and
is not run against 2.2).

### Build items

| Item | Status | Note |
|------|--------|------|
| Rate-controlled generator source | Planned | `env.fromData` offers no rate and no ingestion time; needs a throttled source |
| Real provenance ON/OFF switch | Planned | gate the observer branches on a flag; `provenance_enabled` is currently only recorded as true |
| Nexmark pipeline kind(s) | Planned | kind 4; one definition per query (q1, q2, q5) |
| Harness for repetitions and metrics | Planned | can be scripted around `run.bat` / the API |

### Environment

| | Reference (GUIDE_V1) | This machine |
|---|---|---|
| Workers | 3 | 1 |
| Per worker | 8 cores, 32 GB RAM, 800 GB SSD | 8 cores / 16 threads, 126 GB RAM (reported), ~1.5 TB free on E: |
| Role | published-comparable runs | functional checks and ON/OFF comparison |

One local worker exceeds one reference node but is not three. Relative results (ON vs
OFF on the same machine) are meaningful; absolute numbers are not directly comparable
to a three-node published result. The benchmark database can live on E: through
`pipeline.duckdb_file` (the URL builder accepts an absolute path).

## 13. Deferred and known gaps

### Correctness and modelling

| Gap | Status | Detail |
|-----|--------|--------|
| Backward traversal over `tin_edges` | Deferred | `/graph` returns the network; no code walks it. The dashboard's Backward tab reads window outputs, not the graph |
| `W1` snapshots between windows | Deferred | needs the window stage rebuilt with timers |
| `Sink1` state rows | Deferred | the sink's buffer has no recorder; fourth attribution domain undecided |
| Parallelism above 1 | Noted | boxes are per subtask; state keys need the subtask or the counts are a sum the graph cannot attribute |
| `Attribution.sourceQuantities` naming | Resolved 2026-12-28 | every attribution map names source vertices now; the name stays and has one sense |

### Platform and API

| Gap | Status | Detail |
|-----|--------|--------|
| Kafka replay | Deferred | `docker/` compose exists; no source reads it |
| Per-run window size | Deferred | a sweep means editing config and restarting; `runs.config_json` records what was used |
| Run lock inside `AttributionService` | Pending | today the HTTP layer serialises runs |
| Shared `ErrorResponse` | Pending | error shapes are per controller |
| Dataset endpoint test holes | Pending | upload edge cases under-tested |
| Dataset delete guard / retention schedule | Deferred | deleting an upload a run names leaves the run describing a gone file |
| `GET /runs?datasetId=` / `DELETE /runs/{runId}` | Not built | client-side filtering; runs are history |
| CORS / auth | Not configured | Python clients and curl are unaffected |

### Data and frontend

| Gap | Status | Detail |
|-----|--------|--------|
| `nyc_taxi` pipeline | Planned | parquet source + month filter; kind 3 decided, not in the enum yet |
| `nexmark` pipeline | Planned | kind 4, queries q1/q2/q5; section 12 |
| HTTP upload of non-tweet csv | Limitation | `DatasetScan` enforces the tweet header; kind 2 runs go through `run.bat` |
| TIN Network page | Limitation | static mock; not drawn from `/graph` |

## 14. Repository map and operations

```
FYP-stream-processing/
|-- README.md                     project overview and quick start
|-- docs/ARCHITECTURE.md          this document
|-- backend/
|   |-- pom.xml                   versions and the compile/test setup
|   |-- run.bat                   compile | serve | job [dataset] [kind] | graph ID | tins | test | clean | reset
|   |-- README.md                 reasoning, Flink 2.x pitfalls, package rules
|   |-- docs/                     TIN.md, API.md, DATASETS.md, QUERIES.md
|   |-- src/main/java/com/fyp/
|   |   |-- ApiApplication.java   Spring Boot entry point
|   |   |-- AttributionJob.java   CLI entry point
|   |   |-- GraphReport.java      read-only graph printer
|   |   |-- RunContext.java       run id and config snapshot
|   |   |-- api/                  RunController, DatasetController
|   |   |-- service/              AttributionService, DatasetService
|   |   |-- config/               AppConfig records, loader, kind enum, validation
|   |   |-- model/                events, outputs, TIN types, run graph
|   |   |-- pipeline/
|   |   |   |-- definition/       factory, interfaces, one class per kind
|   |   |   |-- flink/            extractors, timestamp assigners, recorders
|   |   |   |-- loader/           csv loaders and upload scan
|   |   |   |-- graph/            ProvenanceGraph (vertex minting)
|   |   |   +-- sink/             DuckDbSink, DuckDbSinkWriter
|   |   +-- storage/              schema, executor, repositories
|   +-- src/test/java/com/fyp/    173 tests
|-- frontend/                     Streamlit dashboard
|-- data/                         gitignored data, uploads, database
|-- docker/                       Kafka + UI (deferred)
|-- scripts/data/                 demo data generator
+-- related-work/                 reference papers
```

### Commands

| Task | Command (from the named directory) |
|------|-----------------------------------|
| Compile and test | `backend\run.bat test` |
| Start the API | `backend\run.bat serve` (port 8000) |
| Run kind 1 from config | `backend\run.bat job demo 1` |
| Run kind 2 | `backend\run.bat job twitter_x 2` |
| Print a stored run's graph | `backend\run.bat graph <runId>` (server must be stopped) |
| Reset development data | `backend\run.bat reset` (moves, not deletes; refuses while `serve` listens) |
| API smoke test | `python -m frontend.test` (needs a listening server) |
| Dashboard | `streamlit run app.py` from `frontend/` (default port 8501) |

## 15. Document index

| Document | Covers |
|----------|--------|
| `README.md` | project overview, setup, known-answer test |
| `backend/README.md` | backend reasoning, version coupling, package rules, API summary |
| `backend/docs/TIN.md` | states vs interactions, intervals, invariants, worked examples |
| `backend/docs/API.md` | the endpoint contract, field by field |
| `backend/docs/DATASETS.md` | dataset statistics and column roles |
| `backend/docs/QUERIES.md` | the five query types, with worked examples per dataset |
| `frontend/README.md` | dashboard pages and how to run them |
| `docs/ARCHITECTURE.md` | this whole-project reference |

## 16. References

- Kosyfaki, C., Zhang, R., Mamoulis, N., & Zhou, X. (2026). Toward temporal attribution
  analytics in dataflows. PVLDB 19(10), 2831-2838.
- Nexmark benchmark: generator and query library (q0-q22), Apache Flink benchmark
  methodology.
- Twitter/X sample: luminati-io dataset, 1,000 rows.
- NYC TLC yellow taxi trip data, June 2026 parquet.
