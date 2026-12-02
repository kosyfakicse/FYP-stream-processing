# Datasets

The project reads three datasets: the five-tweet fixture (`demo_tweet`), an X dump (`twitter_x`) and,
soon, a month of NYC taxi trips (`nyc_taxi`). This file is about the two real ones -- what is in each
file, what the pipeline does with it today, and which columns the five provenance queries would read.
`demo_tweet` itself is described in the READMEs; its four-operator shape is the template both sections
below compare against.

Both real files live under `data/raw/`, which is gitignored: the repository records how to read them,
not their bytes. Paths here are relative to `backend/`, the directory a job runs from, and every
per-dataset window (`datasets.<name>.window_size_seconds` in `config.yaml`) must be divided by both
tick intervals or the config is refused at load time (`DatasetConfig.validateWindows`).

| dataset | file | pipeline kind | window | status |
|---|---|---|---|---|
| `demo_tweet` | `../data/raw/demo_tweet.csv` | 1 | 60s | working |
| `twitter_x` | `../data/raw/twitter-posts.csv` | 2 | 86400s | working |
| `nyc_taxi` | `../data/raw/yellow_tripdata_2026-06.parquet` | none yet | not set | reserved entry, `file: null` |

Every pipeline event is one `UnifiedEvent(contributor, category, quantity, timestamp)`. The queries in
`frontend/pages/2_Query.py` read those four roles: **timestamp** places the event in a window,
**category** is the window key a trend is filed under, **contributor** is who the output's weights are
attributed to (Backward, Forward, Versioning), and **quantity** is what Flow Lineage sums. The two
sections below say which column of each file plays which role.

---

## twitter_x -- kind 2

### The file

A 1,000-post sample of X published by luminati-io. One csv, 25 columns, 1.1 MB. The pipeline projects
three of them:

| column | content |
|---|---|
| `user_posted` | the account name, e.g. `KhadimHaqq`. 848 distinct accounts in the file. |
| `date_posted` | an ISO-8601 instant, e.g. `2024-05-29T06:30:33.000Z`. |
| `hashtags` | a JSON array string such as `["COP28"]`, or the literal `null`. |

The remaining columns (`description`, `followers`, `likes`, `reposts`, ...) are parsed only so that
record boundaries are visible; nothing downstream reads them.

### Shape of the sample

| fact | value |
|---|---|
| posts | 1,000 |
| distinct accounts | 848 |
| span | 2019-06-07 to 2024-09-01 |
| posts per year | 2019: 1, 2020: 1, 2021: 1, 2022: 3, 2023: 255, 2024: 739 |
| distinct days carrying posts | 318 -- about three posts on an average active day |
| posts with at least one hashtag | 233 |
| hashtags emitted | 519 (mean 2.2 per tagged post, max 12) |
| distinct tags, upper-cased | 420 |
| posts whose `hashtags` is the literal `null` | 767 -- they emit no event |

Two quirks matter to anyone touching the loader:

- The file is real CSV, not comma-split material: every field is quoted, 386 fields carry embedded
  newlines, 439 descriptions carry commas, inner quotes are doubled -- and the exporter added one
  extra literal quote pair around `date_posted` on every row (and around 4 descriptions and 1
  biography). `CsvDatasetLoader` cannot read it; `TwitterXDatasetLoader` implements RFC 4180 itself
  and strips the second quote layer.
- The rows are not in time order (491 adjacent pairs out of order), so the loader sorts by
  `date_posted`. That sort is deliberate, and it also means the replay never exercises out-of-order
  handling: the pipeline assigns monotonous watermarks, which are only safe because reading sorted
  the input first.

### What kind 2 does with it

The same four operators as kind 1 -- `K1` csv source, `M1` hashtag extractor, `W1` tumbling count,
`S1` DuckDB sink -- with only the ends swapped:

- `TwitterXDatasetLoader` reads the csv and sorts by `date_posted`; `K1`'s box counts posts, so it
  sees all 1,000 rows including the 767 that name no hashtag.
- `HashtagColumnExtractor` emits one event per tag, trimmed and upper-cased (same category domain as
  kind 1). The `description` column is deliberately not consulted even though it also carries
  hashtags -- mixing two extraction sources would make a category's count depend on which one found
  it first.
- contributor = `user_posted`, category = the tag, timestamp = `date_posted`, quantity = 1.
- The window is 86400s, from the `twitter_x` entry's own `window_size_seconds`, because the posts sit
  hours apart: at the 60s fallback every window would hold a single post and nothing would aggregate.

A full run over the file (`run-20261129-0917-fa3b`) turned 1,000 posts into **519 events** and wrote
**506 `window_outputs` rows** -- every one of them an 86,400,000 ms day window. Only intervals that
saw data produce rows, so the hundreds of empty days in the span write nothing.

### How to run it

```
run.bat job twitter_x 2
```

from `backend/`. This is a CLI-only dataset today: `POST /runs` runs the *target* dataset
(`datasets.target_dataset`, `demo_tweet` today) under that entry's window, so X runs go through
`run.bat job`, not through an upload.

---

## nyc_taxi -- reserved entry, not wired

### The file

Yellow-taxi trip records for June 2026, as published by the NYC Taxi & Limousine Commission:
`../data/raw/yellow_tripdata_2026-06.parquet`, 65,465,637 bytes (~62 MB). Parquet is a typed,
columnar format -- each column is stored and read independently with its own compression -- so a
reader can project 4 columns out of 21 without paying for the other 17. It needs pyarrow; the
project's `.venv` already has it (Python 3.10.22, pyarrow 25.0.1, pandas 2.3.3).

| fact | value |
|---|---|
| rows | 3,837,248 |
| columns | 21 |
| span | 2026-06-01 to 2026-06-30, all 30 days covered, median 127,145 rows/day |
| rows outside June | 17, one of them dated 2008-12-31 -- a month filter at load time would make the data exactly 30 day windows |
| null cluster | 1,013,500 rows with `payment_type = 0` (flex fare) carry null `RatecodeID` and null `passenger_count` -- the same records in all three columns |

### The columns

| column | type | content | role for the queries |
|---|---|---|---|
| `tpep_pickup_datetime` | timestamp[us] | trip start | **timestamp** -- the event time |
| `tpep_dropoff_datetime` | timestamp[us] | trip end | duration is derivable; not used as event time |
| `PULocationID` | int32 | TLC pickup zone; 258 distinct in this file | **contributor** (recommended) |
| `payment_type` | int64 | 1 card, 0 flex, 2 cash, 3 no charge, 4 dispute, 5 unknown | **category** (recommended) |
| `VendorID` | int32 | livery vendor; codes 1 and 2 are the documented ones, 6 and 7 appear here in small numbers | coarse contributor -- see below |
| `DOLocationID` | int32 | TLC dropoff zone | optional second dimension |
| `passenger_count` | int64 | driver-entered count | measure; null on the flex records |
| `trip_distance` | double | miles | measure |
| `total_amount` | double | money total for the trip | **measure for Flow Lineage** -- stored as cents, see below |
| `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `congestion_surcharge`, `Airport_fee`, `cbd_congestion_fee` | double | money components that sum into `total_amount` | measures |
| `RatecodeID` | int64 | fare code | skip -- null exactly where `payment_type = 0` |
| `store_and_fwd_flag` | string | terminal-offline flag, noisy | skip |
| `request_source` | string | app/dispatch code; null on 2,824,068 rows | skip |

Categorical spread, from profiling the file:

- `VendorID` -- 4 values, heavily skewed: 2 has 3,165,903 rows (82.5%), 1 has 613,145, 7 has 49,524,
  6 has 8,676.
- `payment_type` -- 6 values: 1 has 2,432,871, 0 has 1,013,500, 2 has 357,804, 4 has 21,866,
  3 has 11,205, 5 has 2.
- `PULocationID` -- 258 zones; the busiest are 237 (177,610 rows), 161 (161,198) and 236 (157,113).
  Every row has one.

### Mapping onto the five query types

This is a recommendation, not something the code enforces -- the roles are a choice of the pipeline
definition written for this dataset. The five types are defined, with a worked example on every
dataset, in `QUERIES.md`.

| query type | role it reads | best column here | why |
|---|---|---|---|
| Backward (output to contributors) | contributor | `PULocationID` | 258 zones, never null -- a window's weight table has real spread. `VendorID` would be flat: 82.5% of rows are one vendor. |
| Forward (contributor to windows) | same contributor | `PULocationID` | Zone 237 alone has 177,610 trips across all 30 days -- plenty of windows to trace into. |
| Temporal (volume across windows) | timestamp + category | `tpep_pickup_datetime` + `payment_type` | 30 complete days; `payment_type` is filled on all 3.8M rows with 6 values -- the only clean categorical. |
| Flow (edge quantities) | measure | `total_amount` | Upgrades edge quantities from event counts to dollars. Caveat: `UnifiedEvent.quantity` is a `long`, so money must be carried as cents. |
| Versioning (two windows' weights) | contributor | `PULocationID` | Zone mix drifts day to day; `VendorID`'s split barely moves, so its deltas would be noise. |

The shape this preserves is the demo's: a many-valued contributor (users there, zones here) feeding a
clean, low-cardinality window key (hashtags there, payment types here). The Query pages label
category and contributor as "hashtag" and "user"; a taxi pipeline would need those labels
generalised, which is frontend copy, not schema.

`request_source` (74% null) and `store_and_fwd_flag` cannot serve any role above.

### Status and what wiring it needs

The `nyc_taxi` entry in `config.yaml` has `file: null`, so a run against it stops at "Dataset file
path not set" -- the entry exists to reserve the name. There is no `PipelineKind` for taxi yet; kinds
1-3 are taken (3 is nexmark's reserved number), so a taxi pipeline would be the next number unless
the decision goes the other way. Open items before it can run:

1. **A Parquet source.** Flink 2.2.1 reads Parquet through `flink-parquet` plus `parquet-avro`
   (`AvroParquetReaders` for a row stream, or the bulk `ParquetColumnarRowInputFormat`), neither of
   which is in the pom yet; the alternative is converting one month to csv first and reusing the
   existing loader style.
2. **A definition.** The five-role mapping above says what the map function should emit:
   `contributor = PULocationID`, `category = payment_type`, timestamp from `tpep_pickup_datetime`,
   and a day-sized window (86400s divides into the 60s ticks).
3. **A month filter** -- 17 stray rows would otherwise open six bogus windows outside June.
4. **The kind number** -- whether taxi becomes its own kind or replaces kind 2's input is undecided.

### How to inspect the file today

From the repository root, with the venv interpreter (the bare `python` on PATH has no pyarrow):

```python
import pyarrow.parquet as pq

path = r"C:\Users\chuic\vscode\project\FYP-stream-processing\data\raw\yellow_tripdata_2026-06.parquet"
trips = pq.read_table(path).to_pandas()
print(trips.head(10).to_string())
```

The raw string is required: `\U` in a normal string literal is a Unicode escape and fails before
pyarrow runs.
