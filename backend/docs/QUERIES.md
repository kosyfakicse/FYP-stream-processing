# Provenance queries

> **Since 2026-12-28 the stored `attribution` map is `{source vertex: quantity}` -- `{"M1": n}` on a
> `window_outputs` row, or `{"M1": a, "M2": b}` when both kind-1 feeds fired.** The queries below were
> written against the older contributor-keyed reading and are kept as definitions of the five query
> types; the worked examples beside each dataset were computed from the dataset files under that
> reading. `QueryEngine` is unchanged and reads whatever keys the map holds, so a current kind-1 run
> shows `M1` and `M2` as the only contributors a Backward or Forward query finds (kind 2 shows `M1`
> alone). See `TIN.md`, "What changed on 2026-12-28".

A provenance query answers a question about one finished run by reading the rows that run stored.
Almost everything below reads `window_outputs`: one row per fired (window, category), carrying
`output_count` and `attribution` -- under the original design a map from each contributor to the
number of events it put into that row, now the source-vertex map named above. The five query types
are the TIN reference's five; they are implemented in `QueryEngine`
(`frontend/components/query_engine.py`) and surfaced by the five tabs of the Query & Lineage page
(`frontend/pages/2_Query.py`).

Each query type reads one or more of the four event roles -- timestamp, category, contributor,
quantity -- that `DATASETS.md` maps onto columns per dataset. The dataset sections below give one
worked example of each query on each dataset; the numbers were computed directly from the files
using the rules the pipeline reads them with (for `nyc_taxi`, which has no pipeline yet, the
recommended roles from `DATASETS.md` are assumed).

---

## Backward

**Question.** For one output, which contributors produced it, and in what proportion?

**Input.** One window row, chosen by category and then by output id.

**Reads.** That row's `output_count` and `attribution`.

**Returns.** Every contributor of the row with its raw count and its weight, weight =
count / output_count. The weights of one row sum to 1, because every event that made the count is
attributed.

**Note.** This is the paper's Where-From direction: from a result back to the inputs that made it.

## Forward

**Question.** For one contributor, which outputs does it influence, and how much of each?

**Input.** One contributor id.

**Reads.** The `attribution` of every window row in the run.

**Returns.** One entry per affected (window, category): the contributor's raw quantity, its weight in
that row, and the attributed count. Entries are not ordered; the page shows them as a table.

**Note.** The exact inverse of Backward -- it walks the same map in the other direction, so a
backward answer is always a subset of what a forward query over its own contributors will find.

## Temporal

**Question.** For one category, how does its output volume move across windows?

**Input.** One category.

**Reads.** Every window row of that category, ordered by `window_start`.

**Returns.** The whole series -- window start/end, `output_count`, and the row's attribution -- which
is what the trend chart plots.

**Note.** The resolution is the window width, and `W1` writes one row per (window, category): a 60s
window gives no finer trend than 60s, and a day-sized window none finer than a day (why
`state_tick_seconds` cannot refine this is in `TIN.md`).

## Flow

**Question.** Which contributors feed which categories, and how much moves along each pair?

**Input.** The whole run; optionally a minimum-quantity filter.

**Reads.** Every row's `attribution`, flattened to (contributor -> category, count) pairs.

**Returns.** One edge per pair, summed across all windows, sorted by total quantity descending. The
page draws these as a bipartite network: contributors on one side, categories on the other.

**Note.** Two different flows exist in this system and the page shows the first: the contributor ->
category flow above (from `window_outputs`), and the operator-level flow kept in `tin_interactions`
and served by `GET /runs/{runId}/graph` (see `API.md`): kind 1 has two feed chains converging on one
window, `K1 -> S1 -> M1 -> W1` and `K2 -> S2 -> M2 -> W1`, then `W1 -> Sink1`.

## Versioning

**Question.** For one category in two windows, who gained or lost share between them?

**Input.** Two window rows, normally of the same category.

**Reads.** Both rows' `output_count` and `attribution`.

**Returns.** Per contributor: weight in window 1, weight in window 2, the difference, and both raw
counts; plus `delta_count` = count(window 2) - count(window 1).

**Note.** The query needs two windows of the category. A run whose category fired only once has
nothing to compare, and the page reports exactly that instead of drawing an empty chart.

---

## Worked examples

The three datasets differ in exactly the ways the queries care about: `demo` is one small
window, `twitter_x` is many sparse day windows, and `nyc_taxi` is a month of dense day windows.

### demo -- kind 1, one 60s window

The fixture is 50 tweets spanning 59 seconds: **57 events** (one per hashtag occurrence) in a single
window, `2026-11-05T02:00:00Z` to `02:01:00Z`, across three categories -- DATA 29, AI 21, UST 7.
The demo csv has no contributor column beyond `user_id`, which is the contributor role. Since the
second feed (2026-12-28) a kind-1 run also reads `demo_post.csv` into the same 60-second window -- 40
posts, 44 events (AI 18, DATA 19, UST 7) -- so a current run's window rows hold the combined counts:
AI 39 `{"M1": 21, "M2": 18}`, DATA 48 `{"M1": 29, "M2": 19}`, UST 14 `{"M1": 7, "M2": 7}`. The table
below was computed from the tweets file alone, under the contributor-keyed reading.

| query | answer from this file |
|---|---|
| Backward | Window row (2026-11-05 02:00, DATA): `output_count` 29, attribution {user_1: 20, user_2: 3, user_3: 6} -> weights 0.69 / 0.10 / 0.21. |
| Forward | user_1 -> all three category rows of that window; its largest share is DATA (20 of 29). |
| Temporal | Each category has exactly one point -- the trend chart draws a single marker. This is the dataset's intended limit, not a bug. |
| Flow | user_1 -> DATA 20, user_2 -> AI 8, user_3 -> AI 7 (summed over the two categories each appears in). |
| Versioning | Not answerable here: one window per category, so the page reports "Not enough windows to compare". |

### twitter_x -- kind 2, day-window worked example

These numbers were computed from the file on 86400s day windows; the shipped `twitter_x` entry now
sets 604800s (one week), so a current run merges consecutive active days into weekly rows and the
per-day figures below no longer match a new run's `window_outputs` directly.

1,000 posts make **519 events** over 318 active days; the busiest categories are GAZA (17 events),
FREEPALESTINE (15) and CEASEFIRENOW (12). Most days in the five-year span have no events and write no
row, so "the window" below means a day that actually fired.

| query | answer from this file |
|---|---|
| Backward | Window row (2023-12-26, GAZA): `output_count` 2, attribution {sjpchi: 1, stopthewall: 1} -> weights 0.5 / 0.5. The category's busiest window is 2023-10-10 with 3, all from `sahabatalaqsha`. |
| Forward | sjpchi appears in 14 windows; e.g. on 2023-12-26 it fed FREEPALESTINE, GAZA and PALESTINE, one event each. |
| Temporal | GAZA fires on 14 days: 2023-10-10 (3), then mostly single events, last on 2024-04-04 (1). |
| Flow | sahabatalaqsha -> GAZA 3 and sjpchi -> GAZA 2 are among the heaviest contributor->category pairs; the largest pair is also a single account feeding a single tag 3 times. |
| Versioning | GAZA 2023-10-10 (3) vs 2023-12-26 (2): delta -1; sahabatalaqsha drops from weight 1.0 to 0.0, stopthewall and sjpchi rise from 0.0 to 0.5 each. |

### nyc_taxi -- no pipeline yet; recommended roles assumed

Read with category = `payment_type` and contributor = `PULocationID` (see `DATASETS.md`), after the
June filter. Day 1 means the window starting `2026-06-01`.

| query | answer from this file |
|---|---|
| Backward | Window row (2026-06-01, category 1 = credit card): `output_count` 75,110, top attribution by pickup zone -- 237: 5,096, 236: 4,482, 161: 4,377 -> weights 0.068 / 0.060 / 0.058. |
| Forward | Zone 237 in category 1: appears in all 30 day windows with 141,315 events; its busiest day is 2026-06-11 (6,835). |
| Temporal | Category 1 over the month: 30 points, min 63,939, median 81,129, max 103,872 events/day. |
| Flow | Heaviest pairs: 237 -> category 1 (141,315), 161 -> 1 (123,672), 236 -> 1 (120,665). If quantity is upgraded from events to money, 2026-06-01's credit-card row alone carries $2,399,184.00 in `total_amount`. |
| Versioning | Category 1, 2026-06-01 (75,110) vs 2026-06-02 (87,073): delta +11,963; zone 237's weight moves 0.0678 -> 0.0713. |

The taxi examples are projections, not stored runs: they show what the five queries would return
once the file is wired, measured on the file itself rather than invented.
