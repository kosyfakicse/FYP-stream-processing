1. Overview (Done)

This page answers “what did this run produce?” It always loads the latest finished run from GET /runs and GET /runs/{runId}.

On the page:

- Three numbers: how many window rows, the hashtag with the highest count, how many different hashtags.
- A bar chart of the top 5 hashtags by total count.
- A table of the latest 5 windows.

2. Query (Done)

This page answers “who contributed, and how did it change?” The user picks a Run ID. The default is the id saved when Insert Data finishes. The windows come from GET /runs/{runId}. All five tabs are computed in the browser from that window list.

- Backward. Pick a hashtag, then one window. Shows the total count, window start, each user’s share as a bar and a donut, and a table of user, weight, and attributed count.
- Forward. Pick a user. Shows every window that user appears in, how many windows, and the total attributed volume, as a table.
- Temporal. Pick a hashtag. Shows its count across windows as a line chart, plus a table of window, count, and attribution.
- Flow. A user-to-hashtag graph. A slider hides small flows. The table is source, target, and quantity.
- Versioning. Pick one hashtag and two windows. Shows both counts, the difference, a grouped bar chart, and a difference table.

3. TIN Network (Done)

This page answers “how did that number move through the pipeline?” The user picks a finished run. The graph comes from GET /runs/{runId}/graph: vertices, edges, states, interactions. The usual path is source K1 → map M1 → window W1 → sink S1.

Two ways to look at it:

- Replay. Turn it on, pick a hashtag and a window, then Previous / Next along the path. The caption shows the step, the node, and the quantity. The tables below follow that step.
- Select nodes. Turn replay off and pick nodes. The chart keeps those nodes and their neighbours.

4. Insert Data (Done)

This page prepares a CSV and starts a run.

Three tabs prepare the file:

- Upload File. Upload a CSV, or download a 3-row sample.
- System Generate. Set row count, user count, hashtags, and the gap between tweets, then generate.
- Full Custom Editor. Edit the table, then apply it.

5. Runs & Datasets (Doing)

This page lists what is already stored. It does not draw the Overview charts.

Runs, from GET /runs, newest first:

- Run ID
- Dataset ID
- Started (clock time)
- Duration (finishedAt minus startedAt)
- Status: Finished if finishedAt is set; Failed or unfinished if it is null
- Windows: optional, from one GET /runs/{runId} per row

Clicking a row saves that Run ID. Query uses it as the default run.

Datasets, from GET /datasets:

- Dataset ID
- File name (originalName)
- Uploaded
- Size (sizeBytes)
- Rows (rowCount)

Run again calls POST /runs with that datasetId. Delete calls DELETE /datasets/{datasetId}. Deleting the file does not delete window results already stored.

6. Provenance Comparison (Next week)

The user picks one dataset: Demo tweets, twitter_x, or NYC taxi.

The page shows that same dataset under three provenance methods.
- Fine-grained: one record per contributing event.
- Coarse-grained: totals only, no user. Derived from the temporal run by dropping attribution.
- Temporal: the real run from GET /runs/{runId}. One row per hashtag per window, plus each user’s count.

The user can see the different of three provenance and its overhead.

7. Evaluation (Not done)

This page shows two Nexmark results.

- Q0, pass through. The user sees the output table, the same events that went in, plus Q0 time and Q0 space. No windows and no attribution.
- Q5, hot items. The user sees auction, window, total count, and bidders, plus Q5 time and Q5 space. Hashtag means the auction and User means the bidder.

Under the two results, one line gives the overhead on the same input: Q5 time minus Q0 time, and Q5 space minus Q0 space.
