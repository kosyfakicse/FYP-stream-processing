# TIN Capture: intervals, boxes and interactions

What a run writes into the `tin_*` tables, which interval each row covers, and what the
`attribution_json` column means in each of them. `API.md` stays the HTTP contract and
`backend/README.md` keeps the shorter version of the reasoning.

One word for one row: what an edge carried is an **interaction** -- in `tin_interactions`, in the
`Interaction` type, and in every sentence here. An earlier draft said *crossing* and named the operator
`CrossingRecorder`; both are gone, so a commit message or a progress report using that word means the
same rows this document calls interactions.

## The problem this fixed

Everything used to be measured in one place. `Interaction.ofFiring(chain, firing)` received only what
the window operator held when it closed, so all three interaction rows were projections of that one
observation:

| row written then | where its number really came from |
|---|---|
| `M1 -> W1` | the events the window received -- faithful, that edge's traffic *is* the window's element list |
| `W1 -> Sink1` | the same list again -- the graph has nothing between the window and the sink, so it cannot ever differ |
| `K1 -> M1` | distinct `eventId`s among those events -- inferred, and it means "tweets that mentioned this tag", not "tweets that reached the map" |

(A run before 2026-12-28 wrote those same rows under the ids `K1 -> M1`, `M1 -> W1` and `W1 -> S1`, and
its dataset vertex was `K1` with `vertexType` `source`; see "What changed on 2026-12-28".)

A tweet with no hashtag produced no event at all, so it appeared in no row: the network recorded one
measurement point wearing four vertex names.

There is now one measurement point per observer branch: `BoxRecorder` sits on the stream into each feed
(`K1`, and `K2` since the demo's second feed), each source operator (`S1`, `S2`) and each map (`M1`, `M2`),
counting what that box holds; `InteractionRecorder` sits on the keyed stream into `W1` from each map and
counts what actually reached `W1`; the firing still writes its own `W1 -> Sink1` row. `K1 -> S1`, `S1 -> M1`,
`K2 -> S2` and `S2 -> M2` now count rows, hashtag-free included, which is what makes invariant 4 below
assertable at all -- and it is asserted, in `AttributionPipelineEndToEndTest`, against a fixture whose
four tweets and two posts make eight events.

## Intervals

Three independent knobs, all in seconds, read from `config.yaml` -- the ticks from `pipeline`, the
window from the target dataset entry or its `pipeline` fallback:

| key | decides |
|---|---|
| `state_tick_seconds` | how often each vertex's state is written |
| `interaction_tick_seconds` | how often each edge writes its interaction row |
| `window_size_seconds` | how long one trend is -- `W1`'s reporting interval; set per dataset entry, with `pipeline.window_size_seconds` as the fallback |

**The divisibility rule.** A tick interval must divide the window size. Tumbling intervals are anchored
to the epoch, so `1` and `5` into `60` line up with the window boundary and `7` does not: a 7-second
tick straddles two windows, and the ticks can then no longer be summed into the window's own number.
The check belongs at startup, failing fast with the two values in the message, because a mismatch is
invisible in the data and only shows up as an invariant that will not close.

**They stay independent.** Nothing forces `state_tick_seconds` and `interaction_tick_seconds` to be
equal. Making them differ is how you record a lifecycle finely and a handoff coarsely, and the sweep
plan is exactly a sweep over these three.

**What a finer tick buys today, and what it does not.** `K1`'s, `S1`'s and `M1`'s boxes (and `K2`'s,
`S2`'s and `M2`'s on the demo's posts arm) and the `M1 -> W1` and `M2 -> W1` interactions are already
per-interval -- `BoxRecorderTest` runs two ticks and reads the
cumulative box against the per-tick delta. `W1` is not: a Flink window function only sees its bucket when
the bucket closes, so `state_tick_seconds` below `window_size_seconds` still yields one `W1` row per
(window, category). Per-tick `W1` snapshots need the window stage rebuilt as a `KeyedProcessFunction`
with its own timers, which is deferred; the shipped `config.yaml` gives twitter_x a week-sized 604800s
window (demo uses 60s) with 60s ticks, and `W1` still writes nothing finer than one row per fired
(window, category).

**Where the rule is enforced.** `PipelineConfig.validateTicks()` for the pipeline fallback and
`DatasetConfig.validateWindows()` for every entry override, both called by `ConfigLoader.load` -- the
one reader both `run.bat` and `POST /runs` go through -- so a straddling pair is refused before a job is
built, with both values in the message. An absent key binds to 0 and is reported as "must be positive"
rather than as a divisibility oddity.

## Two kinds of row

> A **state** is what is inside a box at a moment. An **interaction** is what moved between two boxes.

Each vertex's box is whatever that operator really holds, so the state is never a made-up number:

| vertex | its box, and so its state |
|---|---|
| `K1` | rows read from the tweets feed so far -- cumulative, written by `BoxRecorder` each state tick |
| `S1` | the same rows at the source operator, after ingest and unify -- cumulative, same recorder |
| `M1` | tweet events emitted so far -- cumulative, same recorder |
| `K2` | rows read from the second feed so far (kind 1 only) -- cumulative, same recorder |
| `S2` | the same rows at the second source operator -- cumulative, same recorder |
| `M2` | post events emitted so far -- cumulative, same recorder |
| `W1` | what the closed window reported, one row per (window, category) |
| `Sink1` | the sink's buffer, reset at every flush -- not written, see open decisions |

Interactions are the deltas between those boxes: one row per edge per interval, quantity = what the
edge carried.

**When a row exists: only where the box changed.** Decided 2026-11-22 as "snapshot when changed,
box-wise", which Flink gives for free -- it does not call a window function for an interval with no
elements -- so an idle minute writes nothing instead of a row per vertex per second. It costs one
reading rule in exchange: the absence of a row means "unchanged", not "empty", so a box's history is
its last row plus the gaps, not a dense series.

This split is what keeps the two tables from restating each other. If both held "what passed in this
second", `K1`'s state row would be the `K1 -> S1` interaction row under a different key, and the
unique keys would let it through without ever saying anything new.

## What `attribution_json` holds

**The rule: every attribution map is `{source vertex: quantity}`.** Since 2026-12-28 users are no
longer counted in attribution: a state's or a window result's map names the upstream operator that
supplied it, the same form an interaction row carries. The reference schema's `W1: 2000, attribution:
{M1: 450, M2: 775, M3: 775}` is built from the `(Mi, W1, qi)` interactions into the window, and deeper
traversal is a query over the edges. No table gets a key domain because it has a column that could hold
one.

| row | what its box really is | keys | example |
|---|---|---|---|
| state `K1` | a count of rows read from the tweets feed | none -- nothing feeds the feed | `{}` |
| state `S1` | a count of the same rows at the source operator | **upstream vertex** -- `K1` | `{"K1":3}` |
| state `M1` | tweet events emitted so far | **upstream vertex** -- `S1` | `{"S1":5}` |
| state `K2` | a count of post rows read (kind 1 only) | none -- nothing feeds the feed | `{}` |
| state `S2` | a count of the same rows at the second source operator | **upstream vertex** -- `K2` | `{"K2":2}` |
| state `M2` | post events emitted so far | **upstream vertex** -- `S2` | `{"S2":3}` |
| state `W1` | the closed window's events, attributed to each map that handed them over | **upstream vertices** -- each map that fired in that window | `{"M1":3,"M2":2}` |
| state `Sink1` | buffered window results, keyed by (window, category) | deferred | -- |
| interaction | what an edge carried, and from which vertex | **vertex** | `{"K1":2}` |
| `window_outputs` | the reported answer | **upstream vertices**, as on the `W1` state | `{"M1":3,"M2":2}` |

The feed boxes (`K1`, `K2`) are the only state rows with an empty map: a feed is the first vertex, so no
source vertex supplied it, and `quantity` carries the row count alone. `S1`'s box names `K1`
(`{"K1": 3}`), `M1`'s names `S1` (`{"S1": 5}`), and `S2`'s and `M2`'s name `K2` and `S2` the same way.
`W1`'s map names each map that fired in that window: `M1` alone when only the tweets feed mentioned the
tag (`{"M1": 1}` for `STREAMING` in the fixture below), and one key per contributing map when several did
(`{"M1": 3, "M2": 2}`) -- the same sum the `M1 -> W1` and `M2 -> W1` interaction rows over that window
carry key for key. The map's value is always the box's own quantity: `S1`'s equals the `K1 -> S1`
interactions summed, while `M1`'s is events where the `S1 -> M1` interaction beside it counts records --
one row becomes 0..N events at the extractor.

The user id still exists on the event (`UnifiedEvent.contributor`, used in `eventId`), but it is no
longer an attribution key. Before 2026-12-28 `W1` and `window_outputs` were keyed by users; old run rows
are never rewritten and still read back user-keyed (see "What changed on 2026-12-28").

### The word "source" means more than one thing in this schema

| place | means |
|---|---|
| vertex `S1`, `vertexType` `source` | the **source operator** -- the paper's `S`, ingest and unify |
| vertex `K1`, `vertexType` `feed` | the **feed** -- the paper's `K`, here the csv dataset |
| `Attribution.sourceQuantities` on a `window_outputs`, `W1` state or `tin_interactions` row | an **operator** -- the upstream vertex the map names |
| `tin_interactions.source_vertex` | an **operator** -- a feed (`K1`, `K2`), source (`S1`, `S2`), map (`M1`, `M2`) or window (`W1`) |

Two collisions sat in that table. The newer one: before 2026-12-28 the dataset vertex was `K1` with
`vertexType` `source`, so "the source" meant the input; now `K1` is the feed and `S1` is the source
operator, so a sentence about "the source" has to say which one it means. The older one: `source_vertex`
and `sourceQuantities` spell the upstream *operator* the same way as the *user* a result used to
attribute to. That one is closed: since 2026-12-28 every attribution map names a source vertex, so
`Attribution.sourceQuantities` has one sense everywhere (`{"M1": 3}` or `{"M1": 3, "M2": 2}` on a `W1`
state or a window result, `{"K1": 2}` on an interaction). `UnifiedEvent.contributor` is the only place a
user id stays, and it feeds `eventId` only.

### Vertex keys did not make `category` unnecessary

The map answers *who fed this box*; the column answers *which hashtag this row is about*. Different
questions, both needed. `W1`'s box is per hashtag because the job is `keyBy(category)` ahead of the
window, so Flink holds one accumulator per key -- and the same is true of the two edges that carry those
keyed events.

| row | about one hashtag? |
|---|---|
| state `K1`, state `S1`, state `M1`, state `K2`, state `S2`, state `M2` | no -- a tweet or post is not a tag |
| interaction `K1 -> S1`, `S1 -> M1`, `K2 -> S2`, `S2 -> M2` | no |
| interaction `M1 -> W1`, `M2 -> W1`, `W1 -> Sink1` | yes |
| state `W1` | yes |

Dropping the column would merge two live boxes into one row at the same tick, because
`UNIQUE (run_id, vertex_id, category, time_start, time_end)` then has nothing to separate them: `PYTHON`
qty 3 `{"M1":3}` and `JAVA` qty 1 `{"M1":1}` become a single qty 4 box that matches no
`window_outputs` row and breaks invariant 3. So every category-bearing row kind requires it, and the
ten tag-blind ones -- the `K1`, `S1`, `M1`, `K2`, `S2` and `M2` boxes and the `K1 -> S1`, `S1 -> M1`,
`K2 -> S2` and `S2 -> M2` interactions -- are what the nullable column exists for.

## Worked example: the fixture `AttributionPipelineEndToEndTest` runs

The demo's two feeds, both inside one 1-second window: tweets -- `user_1` `#python`, `user_2` `#python`,
`user_3` `#java`, `user_4` `#python and #streaming` (four rows, five events) -- and posts --
`meta_user_1` `#python`, `meta_user_2` `#java and #python` (two rows, three events). Six rows read across
the two feeds, eight events emitted, three categories fired. This is the shipped shape, where every tick
equals the window; the numbers below are the ones that test asserts.

```
tin_states
  (K1, null,      1000,2000) qty 4 {}                                      tweet rows read, nothing upstream
  (K2, null,      1000,2000) qty 2 {}                                      post rows read, nothing upstream
  (M1, null,      1000,2000) qty 5 {"S1":5}                                tweet events emitted
  (M2, null,      1000,2000) qty 3 {"S2":3}                                post events emitted
  (S1, null,      1000,2000) qty 4 {"K1":4}                                the rows at the source operator
  (S2, null,      1000,2000) qty 2 {"K2":2}                                the same on the posts arm
  (W1, JAVA,      1000,2000) qty 2 {"M1":1,"M2":1}
  (W1, PYTHON,    1000,2000) qty 5 {"M1":3,"M2":2}
  (W1, STREAMING, 1000,2000) qty 1 {"M1":1}

tin_interactions                                        timestamp is the interval's end
  (K1->S1, null,      2000) qty 4 {"K1":4}                                  tweets, the 4th naming two tags
  (S1->M1, null,      2000) qty 4 {"S1":4}                                  the same rows into the tweet map
  (M1->W1, JAVA,      2000) qty 1 {"M1":1}
  (M1->W1, PYTHON,    2000) qty 3 {"M1":3}
  (M1->W1, STREAMING, 2000) qty 1 {"M1":1}
  (K2->S2, null,      2000) qty 2 {"K2":2}                                  posts, the 2nd naming two tags
  (S2->M2, null,      2000) qty 2 {"S2":2}                                  the same rows into the post map
  (M2->W1, JAVA,      2000) qty 1 {"M2":1}
  (M2->W1, PYTHON,    2000) qty 2 {"M2":2}
  (W1->Sink1, JAVA,      2000) qty 2 {"W1":2}
  (W1->Sink1, PYTHON,    2000) qty 5 {"W1":5}
  (W1->Sink1, STREAMING, 2000) qty 1 {"W1":1}
```

The 4-against-5 gap is the whole point of measuring at both ends: `user_4` went through `K1` and `S1` once
and `M1` twice, and the only way to see that is to count the two streams separately; the posts arm shows
the same 2-against-3 gap. `null` is the category of a row whose operator was never keyed by hashtag --
the column is nullable for exactly these ten rows (six boxes and the two row edges of each chain), and
`window_outputs` keeps its `NOT NULL`. `PYTHON` is the category both feeds named, so its attribution
holds two keys -- `{"M1": 3, "M2": 2}` -- while `STREAMING`, named on the tweets feed only, holds
`{"M1": 1}` alone.

Two more things to notice. `W1`'s quantity counts *events*, so a tweet that names the same tag twice
contributes two to it and one to `K1` and `S1` -- `AttributionWindowJobTest` pins that case. And the firing
no longer carries a tweet count of its own: it used to arrive at the sink inside a `FiredWindow` wrapper
that held both the result and a second, users-only tally, which was a worse reading of the same number now
that `K1` counts tweets where the tweets actually are. The wrapper is deleted and the window emits a plain
`WindowOutput`.

## Worked example: the two-tick fixture `ProvenanceInvariantTest` runs

Five tweets and two posts over a 4-second window whose two ticks are 1 second each, so three tweets and
one post fall in `[1000, 2000)` and two tweets and one post in `[2000, 3000)`; `user_4` and `meta_user_2`
each name two tags. Everything below is the same kind of row as above, only repeated -- which is the
first time the tables say anything a single interval cannot.

```
tin_states                                                  boxes are cumulative, windows are not
  (K1, null, 1000,2000) qty 3 {}        (K1, null, 2000,3000) qty 5 {}
  (S1, null, 1000,2000) qty 3 {"K1":3}  (S1, null, 2000,3000) qty 5 {"K1":5}
  (M1, null, 1000,2000) qty 3 {"S1":3}  (M1, null, 2000,3000) qty 6 {"S1":6}
  (K2, null, 1000,2000) qty 1 {}        (K2, null, 2000,3000) qty 2 {}
  (S2, null, 1000,2000) qty 1 {"K2":1}  (S2, null, 2000,3000) qty 2 {"K2":2}
  (M2, null, 1000,2000) qty 1 {"S2":1}  (M2, null, 2000,3000) qty 3 {"S2":3}
  (W1, JAVA,      0,4000) qty 3 {"M1":2,"M2":1}
  (W1, PYTHON,    0,4000) qty 5 {"M1":3,"M2":2}
  (W1, STREAMING, 0,4000) qty 1 {"M1":1}

tin_interactions
  (K1->S1, null,      2000) qty 3 {"K1":3}     (K1->S1, null,      3000) qty 2 {"K1":2}
  (S1->M1, null,      2000) qty 3 {"S1":3}     (S1->M1, null,      3000) qty 2 {"S1":2}
  (M1->W1, JAVA,      2000) qty 1 {"M1":1}     (M1->W1, JAVA,      3000) qty 1 {"M1":1}
  (M1->W1, PYTHON,    2000) qty 2 {"M1":2}     (M1->W1, PYTHON,    3000) qty 1 {"M1":1}
  (M1->W1, STREAMING, 3000) qty 1 {"M1":1}
  (K2->S2, null,      2000) qty 1 {"K2":1}     (K2->S2, null,      3000) qty 1 {"K2":1}
  (S2->M2, null,      2000) qty 1 {"S2":1}     (S2->M2, null,      3000) qty 1 {"S2":1}
  (M2->W1, PYTHON,    2000) qty 1 {"M2":1}     (M2->W1, JAVA,      3000) qty 1 {"M2":1}
  (M2->W1, PYTHON,    3000) qty 1 {"M2":1}
  (W1->Sink1, JAVA,      4000) qty 3 {"W1":3}     (W1->Sink1, PYTHON,    4000) qty 5 {"W1":5}
  (W1->Sink1, STREAMING, 4000) qty 1 {"W1":1}
```

The three checks this makes possible: `K1`'s and `S1`'s boxes both grow 3 then 2, which is exactly the
two edge rows out of each, and `K2`'s and `S2`'s grow 1 then 1 the same way; `M1`'s grows 3 then 3, which
is *not* its incoming edge (2 tweets in the second interval) and is exactly the sum of its three outgoing
rows, and `M2`'s grows 1 then 2 against the 1 post that entered it in the second interval; and `PYTHON`'s
count of 5 is 3 tweet events plus 2 post events across the two ticks (2+1 and 1+1), so the edge totals
can no longer equal the window total by construction.

## Invariants to assert

These are the reason to write both tables at all -- they make the graph checkable instead of merely
detailed.

1. For each vertex and edge of the same interval: `state(t+1) - state(t) = the interactions over that edge`,
   except where the box resets. This now has both halves to subtract: `BoxRecorder` writes the box and
   the interaction out of it from one count of one stream, which is what makes them agree. **The edge has
   to be the one carrying the box's unit**, so `K1` is checked against `K1 -> S1` and `S1` against
   `S1 -> M1`, where both count tweets, `K2` against `K2 -> S2` and `S2` against `S2 -> M2`, and `M1`
   and `M2` against `M1 -> W1` and `M2 -> W1`, where both sides count events. Checking `M1`'s growth
   against the edge *entering* it compares 2 tweets with the 3 events its box gained and fails on a run
   that is working -- the extractor is where the two units part.
2. For each category and window: the sum of the interactions into `W1` over the window -- `M1 -> W1`
   and, in kind 1, `M2 -> W1` -- equals that window's `window_outputs.output_count`, and their
   attribution maps summed key for key equal `window_outputs.attribution_json` itself
   (`{"M1": 2, "M2": 1}` in the fixture below, `{"M1": 1}` for `STREAMING`, which only one map fed).
   The interactions are measured on the edge now rather than copied from the window, so the sum can
   disagree -- which is the point. At the shipped tick it is one row per (map, window, category); a
   finer `interaction_tick_seconds` makes it a real sum.
3. For each firing: one `W1` state row and one `W1 -> Sink1` interaction row carry the same quantity --
   they should, since both come from the same firing, and if they ever diverge the sink dropped something.
4. Summed over a whole run, `K1`'s final state equals the csv row count and `S1`'s matches it (and `K2`'s
   and `S2`'s match the `demo_post` row count). This used
   to be unprovable because the row did not exist; `AttributionPipelineEndToEndTest` now reads `K1`'s box
   as 4 over a 4-row file, and 4 is the number the old capture could not produce for a file with 5 events
   in it.

`ProvenanceInvariantTest` runs 1 to 3 against the rows a finished job stored, read back through the same
`AttributionService.findGraph` call the API route uses. It carries its own fixture for one reason: the
shipped one has a single interval, where invariant 1 has nothing to subtract and invariant 2 has one term
to add, so both would pass on a measurement that never varied. Its window is 4s with both ticks at 1s, and
five tweets and two posts spread across two of those ticks. Invariant 4 stays in
`AttributionPipelineEndToEndTest`, where the csv row count is already known.

Because both tables now use the same key domain, an interaction map and a state map compare directly:
the `M1 -> W1` and `M2 -> W1` maps summed over a window equal the `W1` state's `{"M1": a, "M2": b}` (or
`{"M1": a}` alone when one map fired). Before 2026-12-28 the two sides disagreed in keys (a state named
users), so only quantities could be compared.

`legacy` and `model/TINs.java` already carry the same style of check in `checkInvariants`.

## What changed on 2026-11-22

| piece | before | now |
|---|---|---|
| where counts are taken | inside `CategoryAttributionFunction` | per operator: `BoxRecorder` at `K1` and at `M1`, `InteractionRecorder` on `M1 -> W1`, the firing for `W1 -> S1` |
| `K1 -> M1` meaning | tweets that mentioned the tag | tweets that arrived, hashtag-free included |
| interaction attribution | users | the contributing vertex |
| states | `W1` only, one per (window, category) | `K1`'s and `M1`'s boxes too, sparse -- no map at either, users at `W1` (vertices and box maps since 2026-12-28) |
| sink input | `Sink<FiredWindow>` | `Sink<ProvenanceRecord>`, one merged record type, still a single writer |

The sink row was the real cost, and it is paid: `DuckDbSinkWriter` is `SinkWriter<ProvenanceRecord>` and
still the only thing in the job that opens the database -- DuckDB allows one read-write process per file,
the API server is that process during `POST /runs`, and the retry protection is "one flush plus a natural
unique key". Four recorders writing four connections would break both, so the pipeline builds
five branches over the same two streams and `union(...)`s them into that one sink: `K1`'s box, `S1`'s
box, `M1`'s box, the per-category `M1 -> W1` interactions and the firings (2026-12-28 added the `S1`
branch and moved the union into the pipeline definitions, and the demo's second feed added the same four
branches again -- see "What changed on 2026-12-28"). All three record kinds have a producer now.

The capture has a reader: `AttributionService.findGraph` selects the four tables into a `RunGraph` and
`GET /runs/{runId}/graph` serialises it as `{vertices, edges, states, interactions}`. That shape did not
change, only what the arrays hold -- and the client-visible changes are written up in `docs/API.md`:
`category` is `null` on the rows that were never keyed by hashtag, and every `attribution` map names
source vertices, never users. A dashboard that shows contributors from `attribution` now shows `M1` as
its only key -- and on a kind-1 run since the second feed, `M1` and `M2`.

There is a second reader with no HTTP in it: `run.bat graph <runId>` runs `com.fyp.GraphReport` over the
same `findGraph` and prints the four tables as columns. Neither reader starts a job or writes a row, so a
stored run reads back exactly as the code of its own day wrote it -- which is the point of printing the
counts on the first line. Because DuckDB allows one process per file, the route refuses to start while
`run.bat serve` holds the handle; with a server up, read the rows over HTTP instead.

Two prerequisites, both settled first:

- ~~`assignTimestampsAndWatermarks` moves before `flatMap`~~ -- **done 2026-11-22.** It is on the source
  stream in `AttributionService.run`, over `Tweet`, and the extractor's output inherits the record
  timestamp, so every stage downstream of `K1` now knows which interval its elements belong to. The
  assigner is `TweetTimestampAssigner`; the event-level one it replaces is no longer referenced.
- **Only non-empty intervals are written** -- and that is the rule the capture ships with. A tick row per
  idle second per vertex would make the row count a function of the dataset's time span instead of its
  size: 4 vertices over one day is roughly 345,000 rows for a 50-tweet run. Flink does not call a window
  function for an interval with no elements, so the rule costs no code.

## What changed on 2026-11-23

The three small things the vocabulary work left behind, done as a set.

- **`EventTimestampAssigner` is deleted** -- the class that was left unreferenced when timestamp assignment
  moved onto the source stream.
- **The firing is a `WindowOutput` again.** `FiredWindow` existed to carry a second, users-only tally beside
  the result. `K1` counts tweets on the stream that still holds whole tweets, so that tally was a duplicate
  reading of a number the graph measures better; `CategoryAttributionFunction`, `ProvenanceRecord`,
  `Interaction.ofFiring` and `DuckDbSinkWriter` now pass the plain result and the type is gone. What the
  wrapper could say -- that two tweets produced three events -- `AttributionWindowJobTest` says about the
  window and `ProvenanceInvariantTest` says about the stored rows.
- **`UnifiedEvent.source` is `contributor`.** It holds a user id, and spelling it `source` is what let two
  readings of `attribution_json` both look correct. Nothing stored or sent changed name: the JSON key is
  `attribution`, and `source_vertex` / `target_vertex` mean operators, which is the sense they keep.

## What changed on 2026-12-28

The topology moved onto the vision paper's reference schema. Before this date a run wrote a four-vertex
chain whose dataset vertex was `K1` (`source`), then `M1`, `W1`, and a sink `S1`; now it writes the
paper's five:

| vertex | vertexType | what it is |
|---|---|---|
| `K1` | `feed` | the csv dataset, read in order and timestamped |
| `S1` | `source` | the source operator: ingest and unify, one record per row |
| `M1` | `map` | the hashtag extractor, one event per hashtag |
| `W1` | `window` | the tumbling count, keyed by category |
| `Sink1` | `sink` | the DuckDB sink |

- **Five operators, four edges** `K1 -> S1 -> M1 -> W1 -> Sink1`, each minted by its own letter: `K`
  feeds, `S` source operators, `M` maps, `F` filters, `W` windows, and the sink spelled `Sink1` so its id
  cannot be read as a source operator (`OperatorKind` in `ProvenanceGraph`).
- **`S1` is a logical vertex.** No new Flink operator was added: `BoxRecorder` sits twice on the same
  tweet stream, once for `K1` and once for `S1`, which is why both boxes hold the same cumulative row
  count and both edges carry it.
- **Every box row and edge row the old chain had is kept**, plus one of each for `S1`: the `S1` box row at
  `state_tick_seconds` (tag-blind, `category` null, attribution `{"K1": n}`) and the `S1 -> M1` interaction
  row per state tick. `W1`'s outgoing interaction now targets `Sink1`.
- **`RunVertices` has six fields**: `runId`, `feedVertex`, `sourceVertex`, `mapVertex`, `windowVertex`,
  `sinkVertex`. `Interaction.ofFiring`, `DuckDbSinkWriter` and `WindowOutputRepository` only read
  `runId`, `windowVertex` and `sinkVertex`, so they were not touched. (The second feed below shrank the
  record to exactly those three fields.)
- **What a run stored before this date reads back unchanged.** Rows are never rewritten: an old run still
  shows `K1` as `source`, the sink as `S1`, the edges `K1 -> M1`, `M1 -> W1`, `W1 -> S1`, and no `S1`
  box row, because that is what the code of its own day wrote (`run.bat graph <oldRunId>` prints it as
  stored). To compare an old run with a new one: old `K1` box = new `K1` box = new `S1` box, old
  `K1 -> M1` = new `K1 -> S1` or `S1 -> M1`, old `W1 -> S1` = new `W1 -> Sink1`, old `S1` (sink) = new
  `Sink1`.
- The counts in the shipped kind-1 fixture move from 5 states / 7 interactions to 6 / 8, and the API
  fixture from 4 / 5 to 5 / 6: the same rows plus one `S1` state and one `S1 -> M1` interaction per tick.
- **Attribution maps are vertex-keyed everywhere.** `window_outputs.attribution_json` and the `W1` state
  row are `{"M1": n}` now, not per-user counts: `CategoryAttributionFunction` takes the upstream map
  vertex id from the pipeline definition and emits `{originVertex: quantity}`, the same map the
  `M1 -> W1` interactions carry. `UnifiedEvent.contributor` is unchanged (it builds `eventId`); the
  `TINs` prototype and the frontend query engine were left as they are. Rows a run stored before this
  date keep their user-keyed maps.
- **Box rows name the vertex feeding them.** `BoxRecorder` takes the upstream vertex id as well and
  writes `{upstream: soFar}` on the state row, so `S1`'s box holds `{"K1": n}` and `M1`'s holds
  `{"S1": n}`; only `K1`'s stays `{}`. The value is the box's own cumulative quantity -- `M1`'s is
  events, not the `S1 -> M1` interaction's records -- and `S1`'s map equals the `K1 -> S1` interactions
  summed. Before this, a box row carried no map at all.

## What changed on 2026-12-28 (second feed: the demo reads tweets and posts)

Kind 1 now models two feeds converging on one window: `K1 -> S1 -> M1` is the twitter-mimic tweets feed
and `K2 -> S2 -> M2` the meta-mimic posts feed, both unioned ahead of the same `W1 -> Sink1`. Eight
vertices and seven edges; `K2`, `S2` and `M2` are minted by the same per-kind counters that named `K1`,
`S1` and `M1`.

- **`UnifiedEvent` carries `originVertex`**, the map that emitted it, and it is part of the `eventId`
  (`M1@user_1@1000#PYTHON`), so two events from different maps can never collide in the union.
- **`W1`'s attribution is per origin.** `CategoryAttributionFunction` groups quantities by
  `originVertex`, so a window row's map has one key per map that fired in that window -- `{"M1": a}`,
  `{"M2": b}` or `{"M1": a, "M2": b}` -- and `output_count` is still the number of events. Kind 2 is
  one arm of the same shape and still names `M1` alone.
- **`config.yaml` gained `datasets.demo_post`** -- a companion entry kind 1 reads beside its target,
  never a target itself: `run.bat job demo_post` still fails with "Dataset config not found". An upload
  runs kind 1, so `POST /runs` reads the configured `demo_post` too.
- **`scripts/data/generate_tweet_data.py --style posts`** generates the demo posts (40 rows, 44 events,
  inside the same 60-second window as `demo.csv`), stored in `data/raw/demo_post.csv` beside the
  tweets file.
- **`RunVertices` is three fields**: `runId`, `windowVertex`, `sinkVertex` -- the only ids
  `Interaction.ofFiring` and `DuckDbSinkWriter` read. Feed, source and map ids stay local to the
  pipeline definition that mints them, because kind 1 has two sets.
- The fixtures move accordingly: `AttributionPipelineEndToEndTest` writes 8 vertices, 7 edges, 9 states
  and 12 interactions over its 4 tweets and 2 posts, `ProvenanceInvariantTest` checks its invariants on
  both arms, and `ApiRoundTripTest` reads 8 vertices, 7 edges, 8 states and 9 interactions from its
  smaller 3-tweet, 1-post fixture. A run stored before this date keeps its five-vertex graph.

## Open decisions

1. **~~What the two tag-blind row kinds put in `category`.~~ DECIDED 2026-11-22: nullable, and the cost is
   known rather than discovered later.** They said "no need to care about development. it is not deploy we
   still can edit the ddl", so `tin_states.category` and `tin_interactions.category` became nullable and
   `window_outputs.category` stayed `NOT NULL` because every row there is one hashtag's result.
   **Measured, in `ProvenanceRepositoryTest`:** DuckDB treats two null categories as distinct, so a
   repeated tag-blind row is accepted instead of colliding -- the at-least-once guard now covers the
   category-bearing rows only. The fix would be `UNIQUE NULLS NOT DISTINCT`, and `duckdb_jdbc 2.0.0.1`
   rejects that at parse time (`Parser Error: syntax error at or near "NULLS"`), so there was nothing to
   negotiate. A sentinel `"*"` would have kept the guard and was the alternative; the null is the honest
   column and the guard is the thing paid for it.
   Reset consequence, stated once: `CREATE TABLE IF NOT EXISTS` means a file keeps the columns it was
   created with, so a `../data/attribution.duckdb` made before the `category` column landed fails on its
   first tick row with a binder error naming that column. Nothing wrote those tables before this capture,
   so no run that used to work is broken; the file is simply from an older shape, and `run.bat reset` is
   what clears it -- needs the server stopped, and stopping it is their action, not something to do on
   their behalf. **Checked 2026-11-22, so this is not a warning about this checkout:** the live dev file already has `category` on both tick tables,
   nullable, with `UNIQUE (run_id, vertex_id, category, time_start, time_end)` and
   `UNIQUE (run_id, source_vertex, target_vertex, category, timestamp)` and
   `PRIMARY KEY (run_id, vertex_id)` on `tin_vertices` -- read with a read-only JDBC open, no server
   running. No reset is needed before the first run. The rows already in it are the pre-tick shape (6
   states, 18 interactions) and stay that way; `GET /runs/{runId}/graph` for one of those older run ids
   therefore shows three interactions per window and no box rows, which is what was true when it ran. Tests
   are unaffected either way; each opens a temp file.
2. **`Sink1` state rows**, deferred above: the sink's buffer resets at every flush and what it held per
   interval is still not written. (When this item was written the sink was called `S1`; since 2026-12-28
   that vertex is `Sink1`, and `S1` is the source operator, whose box *is* written -- tag-blind,
   attributed to `K1`.)
3. **Parallelism.** Config says 1, and the box idea is per-operator-instance: at parallelism 2 each
   subtask holds its own box, so state rows need the subtask in the key or the counts are a sum the
   graph cannot attribute. `BoxRecorder`'s branches (three per feed chain in kind 1) already make this
   concrete -- each keys its whole stream to one sentinel so a box is one accumulator, and a second
   subtask would silently halve it. Noted, not built.
4. **~~Whether `UnifiedEvent.source` becomes `contributor`.~~ DECIDED 2026-11-23: it is `contributor`.**
   They asked for the three small items as a set, so the rename was approved rather than slipped in. It is a
   user id, and the word was the reason two readings of `attribution_json` both looked correct. It reached
   `event.contributor()` in the window function, the `eventId` construction and the tests, and no column or
   response key changed name.
5. **~~Whether `Attribution.sourceQuantities` follows.~~ RESOLVED 2026-12-28: the name stays.** The
   ambiguity it named is gone -- every attribution map now names source vertices (users left
   `attribution_json` on this date), so the field has one sense everywhere: the upstream vertex that
   contributed the quantity. Renaming to `perOrigin` is no longer needed; `RunController` still serves it
   as `attribution`.

## Deferred: the size sweep

The sweep is over the three intervals, and the shipped fixture cannot support it:
`data/raw/demo.csv` is 50 rows spanning **59 seconds** with 3 users, measured as

| window | (category, window) results fired | events each | mean users per result |
|---|---|---|---|
| 1s | 46 | 1..2 | 1.07 |
| 5s | 24 | 1..5 | 1.50 |
| 7s | 23 | 1..5 | 1.48 |
| 60s | 3 | 7..24 | 2.67 |
| 300s | 3 | 7..24 | 2.67 |

60s and 300s are identical because the whole dataset fits inside one window, so anything at or above the
span is a no-op and the file has to be regenerated over a longer `--start`/`--end` before a sweep means
anything. These numbers are `demo.csv` alone; since the second feed a kind-1 run also reads
`data/raw/demo_post.csv` (40 rows, 44 events inside the same 60 seconds), so a current 60s run's window
counts are the sum of both files: AI 39, DATA 48, UST 14. The 1s row is the interesting result rather than the 60s one: at one second the mean is 1.07
users per window, so "which users caused this hashtag to trend" collapses to "this user posted it".
Finding where that collapse happens is the experiment.
