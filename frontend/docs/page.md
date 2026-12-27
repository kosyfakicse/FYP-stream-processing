Status checked against the Streamlit pages on 5 Dec 2026.

There is no SQL box. Query does not submit a statement to a query engine. Each page calls the HTTP API, then filters that JSON in the browser. Design is a later pass: the pages that exist are dropdowns, tables, and charts. Charts do not respond to clicks. The home page only points at Overview.

1. Overview (Done)

This page answers “what did this run produce?” It always loads the latest finished run from GET /runs and GET /runs/{runId}.

On the page:

- Three numbers: how many window rows, the hashtag with the highest count, how many different hashtags.
- A bar chart of the top 5 hashtags by total count.
- A table of the latest 5 windows.

2. Query (Done)

`pages/2_Query.py` is the controls-and-table page. It does not draw a pie, a line, a Sankey, or bars. It follows Kosyfaki et al., Figure 1 and Section 5.1. A TIN node is an operator. An interaction is how much moved from one operator to the next in one time step. The five questions stay. The answer is one sentence and one table. Nothing on this page sends SQL.

The target chain is K1 → S1 → M1 → W1 → Sink. K1 reads the file. S1 is the source operator: for one time step it holds the rows K1 handed it, the count of those rows, attribution `{K1: that count}`, and the hop `(S1, M1, quantity)`. M1 reads fields on the row. W1 is the window. Sink writes the result. Sink is not called S1.

Today `DemoTweetPipeline` mints K1, M1, W1, and a sink already named S1. There is no operator between K1 and M1. Until a run is minted with the target chain, the Vertex list is whatever `GET /runs/{runId}/graph` returns. A later Java pass mints S1 as the source operator and names the last box Sink. This page does not change Java.

Start place and end place are values, not boxes. Tweets set contributor = `user_id` and category = hashtag. Taxi sets contributor = start place (`PULocationID`) and category = end place (`DOLocationID`). W1 groups by category. The window row for one end place holds how many trips ended there, and its attribution map holds how many came from each start place. Uber is K1 only when Uber is its own file or topic. A second app is K2 with source operator S2. One uploaded file is one K1. `payment_type` is unused in this mapping. Taxi is not wired in the backend yet.

The page loads `GET /runs/{runId}/graph` for the operator table. It loads `GET /runs/{runId}` only for the contributor table. The default run is the id saved by Insert Data or by “Use this run”.

Layout

```
Query
The path is the picture. The table is the number.

Run [ select ]          Question [ Where from | Where to | Across time | Through a node | What changed ]
Vertex      [ K1 | S1 | M1 | W1 | Sink ]     Category [ All | AI | China ]
Window      [ time pills or slider ]
Via         [ operator ]
Compare     [ second window ]

Path
[ K1 ] [ S1 ] [ M1 ] [ W1 ] [ Sink ]
each box: role, quantity, on the path or off the path

Answer
one sentence
source | time | quantity

Contributor, this dataset only
tweets: user_id | count | share
taxi: start_place | count | share
for the category selected above
```

Via appears only for Through a node. Compare appears only for What changed. Where from starts at W1 or Sink and walks back. Where to starts at K1 or S1 and walks forward. No pie, line, Sankey, or bar chart on this page.

What each control changes

- Run reloads the graph and the windows.
- Question picks which of the five answers `scene()` builds. Labels stay: Where from, Where to, Across time, Through a node, What changed.
- Vertex is the operator the question is about. Where from and Where to fix the start vertex. The other three questions use the vertex the user picks.
- Window picks the time. Eight or fewer windows use pills. More than eight use a slider. Across time and Through a node use the range from the first window through the selected one. What changed uses this window and Compare.
- Category filters the hops that have one (M1 to W1, and W1 to Sink). On tweets the values are hashtags. On taxi the values are end places. K1 to S1 and S1 to M1 stay unkeyed. All means every category.
- Via is the intermediary in Through a node. The quantity is how much of the source reached the sink through that vertex.
- Compare is the second time for What changed. The table shows quantity at the first time, quantity at the second time, and the difference, per upstream operator.
- The contributor table sits under the operator table. One row is how much of the selected category came from that contributor. It does not change the operator quantities.

The five answers

- Where from. At one vertex and one time, the rows are source, time, quantity. The walk goes back through M, then S, then K.
- Where to. At one source and one time, which downstream vertices were affected, and by how much. The path is K1, S1, M1, W1, Sink.
- Across time. For one vertex and a time range, which sources contributed during that range.
- Through a node. Source, sink, and one vertex in between, over a time range. One quantity.
- What changed. One vertex, two times. The attribution map is operator to quantity, and the delta between the two times.

Steps

1. In `pages/2_Query.py`, keep run, category, question, and window. Add Vertex. Add Via only for Through a node. Load the graph with `get_run_graph`. Load windows with `get_run` only to fill the contributor table.
2. Stop calling `create_share_pie`, `create_query_timeline`, `create_flow_sankey`, and `create_version_bars`. Leave those helpers in `components/charts.py`.
3. The answer is path text plus the table. No second chart.
4. Put the answer in a bordered container: sentence, path line, then `st.dataframe`.

Functions

Keep `QueryEngine` and `scene()`. They already compute the path and the sentence. Keep `list_categories`, `list_times`, and `quantity_at`.

- `answer_rows(view) -> list[dict]` in `components/query_view.py`. One row per hop the question lights up. Keys are `source`, `time`, `quantity`. `source` is the upstream operator (K1, S1, M1, W1), not a user id. For What changed, add `before` and `after` from the edge’s `compare` field.
- `user_shares(windows, category, time_ms) -> list[dict]` with keys `user_id`, `count`, `share`. Read `attribution` on the matching window row. Share is that count divided by `outputCount`. Empty when the row has no contributor map. On taxi the same keys hold start place in `user_id` until the column is renamed in the UI.
- `render_answer(sentence, path, answer_rows, user_rows)` in the page. Markdown for the sentence and path. One dataframe for source, time, quantity. A second dataframe for contributors only when `user_rows` is not empty.

3. TIN Network (Done)

This page answers “how did that number move through the pipeline?” The user picks a finished run. The graph comes from GET /runs/{runId}/graph: vertices, edges, states, interactions. The usual path is source K1 → map M1 → window W1 → sink S1.

Two ways to look at it:

- Replay. Turn it on, pick a hashtag and a window, then Previous / Next along the path. The caption shows the step, the node, and the quantity. The tables below follow that step.
- Select nodes. Turn replay off and pick nodes. The chart keeps those nodes and their neighbours.

4. Insert Data (Done)

`pages/4_Insert_Data.py` keeps the three prepare tabs and the preview. The run button is “Send and run”. S1 is inside the pipeline. The page does not pick a column and call that column S1.

Layout

```
Insert Data
Put rows in, then run. S1 is inside the pipeline, not a control on this page.

1. Rows
   [ Upload file | Generate | Edit table ]
   Header stays user_id, text, timestamp.
   This file is what K1 reads.

2. Preview
   Total records | Unique users | Time span
   the table that will be uploaded

3. Run
   [ Send and run ]
   Chain under the button: K1 → S1 → M1 → W1 → Sink
   K1 reads the file. S1 ingests that stream and passes it to M1.
   On success: run id, and a button to open Query
```

Steps

1. Keep the three prepare tabs in `pages/4_Insert_Data.py`: upload, generate, edit.
2. Do not add a control that picks a column and labels it S1. A column is not a source operator.
3. Validate with `validate_schema` in `components/data_utils.py`. The header stays `user_id, text, timestamp`.
4. Upload with POST /datasets and start with POST /runs. Store `latest_run_id` so Query opens on that run.
5. Draw `K1 → S1 → M1 → W1 → Sink` under the button, with one line: K1 is the file, S1 is the source operator, Sink writes the result. The stored graph includes a real S1 vertex only after the pipeline mints that chain.

Functions

- `upload_and_run(df, filename) -> run_id`. Move the existing POST /datasets then POST /runs block into one function in the page or in `components/api_client.py`. `start_run` already exists. Add an upload helper beside it so the page does not call `requests` directly.

5. Runs & Datasets (Doing — delete does not fire)

`pages/5_Runs_Datasets.py`. Lists what is stored. It does not draw the Overview charts.

Runs, from GET /runs, newest first. Columns: Run ID, Dataset, Started, Duration, Status (Finished if finishedAt is set, otherwise Failed or unfinished), Windows (one GET /runs/{runId} per finished row).

A row click does not select a run. A dropdown plus “Use this run” writes `latest_run_id`. Query uses that as its default.

Datasets, from GET /datasets. Columns: Dataset ID, File name, Uploaded, Size, Rows.

Done on this page:

- Run again calls POST /runs with that datasetId and stores the new run id.
- Download reads `data/uploads/{datasetId}.csv` from disk when the file is still there.

Not done: Delete only stores `confirm_delete_id`. It never calls `delete_dataset`, and there is no confirm step. `DELETE /datasets/{datasetId}` exists on the API and in `api_client.py`. Deleting a file must not delete window results already stored.

6. Provenance Comparison (Not started)

No page file. Planned behaviour:

The user picks one dataset: Demo tweets, twitter_x, or NYC taxi.

The page shows that same dataset under three provenance methods.
- Fine-grained: one record per contributing event.
- Coarse-grained: totals only, no user. Derived from the temporal run by dropping attribution.
- Temporal: the real run from GET /runs/{runId}. One row per hashtag per window, plus each user’s count.

The user can see the different of three provenance and its overhead.

7. Evaluation (Not started)

No page file. Nexmark is not wired through the API. Planned behaviour:

This page shows two Nexmark results.

- Q0, pass through. The user sees the output table, the same events that went in, plus Q0 time and Q0 space. No windows and no attribution.
- Q5, hot items. The user sees auction, window, total count, and bidders, plus Q5 time and Q5 space. Hashtag means the auction and User means the bidder.

Under the two results, one line gives the overhead on the same input: Q5 time minus Q0 time, and Q5 space minus Q0 space.
