from datetime import datetime, timezone

import altair as alt
import pandas as pd
import streamlit as st

from components.api_client import get_run, get_run_graph, get_runs, windows_to_df
from components.page_setup import init_page

init_page("Overview")

st.title("Overview")
st.markdown("Track how tweet events are linked and attributed over time.")


def clock(ms, with_date=False):
    if ms is None or (isinstance(ms, float) and pd.isna(ms)):
        return ""
    moment = datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc)
    if with_date:
        return moment.strftime("%m-%d %H:%M")
    return moment.strftime("%H:%M")


def when(value):
    if not value:
        return ""
    text = str(value).replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text).strftime("%b %d, %Y, %H:%M")
    except ValueError:
        return str(value)


def open_query(run_id, category=None):
    st.session_state.latest_run_id = run_id
    st.session_state.q_run = run_id
    st.session_state.q_category = category
    st.session_state.q_time = None
    st.session_state.query_handoff = True
    st.switch_page("pages/2_Query.py")


@st.cache_data(ttl=30, max_entries=32)
def load_run(run_id):
    return get_run(run_id)


@st.cache_data(ttl=30, max_entries=32)
def load_graph(run_id):
    return get_run_graph(run_id)


@st.cache_data(ttl=30, max_entries=32)
def run_events(run_id):
    frame = windows_to_df(load_run(run_id))
    if frame.empty or "output_count" not in frame.columns:
        return 0
    return int(frame["output_count"].sum())


try:
    runs = get_runs()
except Exception as exc:
    st.error(
        f"Could not reach the API. Is the backend running?\n\n{exc}",
        title="API unavailable",
    )
    st.stop()

if not runs:
    st.info("No runs yet. Upload a dataset in Insert data.", title="No runs")
    st.page_link("pages/4_Insert_Data.py", label="Open insert data", width="stretch")
    st.stop()

finished = [run for run in runs if run.get("finishedAt")]
choices = finished or runs
run_ids = [run["runId"] for run in choices]
by_id = {run["runId"]: run for run in choices}
saved = st.session_state.get("latest_run_id")
default_id = saved if saved in by_id else run_ids[0]

with st.container(border=True):
    summary_col, run_col, action_col = st.columns([1.6, 1.5, 0.9], vertical_alignment="bottom")
    with run_col:
        selected_run_id = st.selectbox(
            "Pipeline run",
            options=run_ids,
            index=run_ids.index(default_id),
        )
    selected = by_id[selected_run_id]
    started = when(selected.get("startedAt") or selected.get("finishedAt"))
    status = "Completed" if selected.get("finishedAt") else "Unfinished"
    with summary_col:
        st.subheader("Run summary")
        st.badge(status, color="green" if status == "Completed" else "orange")
        st.caption(f"Started {started} UTC" if started else "Start time unavailable")
    with action_col:
        if st.button("Explore in Query", type="primary", width="stretch", key="overview_explore"):
            open_query(selected_run_id)

st.session_state.latest_run_id = selected_run_id

try:
    run_data = load_run(selected_run_id)
except Exception as exc:
    st.error(f"Failed to load the run.\n\n{exc}", title="Run failed to load")
    st.stop()

df = windows_to_df(run_data)
if df.empty:
    st.info("This run has no window outputs yet.", title="No windows")
    st.stop()

times = []
if "window_start" in df.columns:
    times = sorted(int(value) for value in df["window_start"].dropna().unique())

vertex_count = None
try:
    graph = load_graph(selected_run_id)
    vertex_count = len(graph.get("vertices") or [])
except Exception:
    vertex_count = None

total_events = int(df["output_count"].sum())
unique_tags = int(df["category"].nunique())
span_days = {
    datetime.fromtimestamp(value / 1000, tz=timezone.utc).date()
    for value in times
}
with_date = len(span_days) > 1
window_span = ""
if times:
    window_span = (
        clock(times[0], with_date)
        if len(times) == 1
        else f"{clock(times[0], with_date)} to {clock(times[-1], with_date)}"
    )

metric_cols = st.columns(4)
with metric_cols[0]:
    with st.container(border=True):
        st.metric("Attributed events", f"{total_events:,}")
        st.caption("Across all windows")
with metric_cols[1]:
    with st.container(border=True):
        st.metric("Time windows", f"{len(times):,}")
        st.caption(window_span or "No window times")
with metric_cols[2]:
    with st.container(border=True):
        st.metric("Vertices", "—" if vertex_count is None else f"{vertex_count:,}")
        st.caption("Distinct graph nodes")
with metric_cols[3]:
    with st.container(border=True):
        st.metric("Categories", f"{unique_tags:,}")
        st.caption("Tweet topic groups")

chart_col, breakdown_col = st.columns([1.35, 1], vertical_alignment="top")
with chart_col:
    with st.container(border=True, height="stretch"):
        st.subheader("Events by window")
        st.caption("Each bar is the total for every category in that window.")
        by_window = (
            df.groupby("window_start", as_index=False)["output_count"]
            .sum()
            .sort_values("window_start")
        )
        by_window["window"] = by_window["window_start"].map(
            lambda value: clock(value, with_date)
        )
        window_order = by_window["window"].tolist()
        chart = (
            alt.Chart(by_window)
            .mark_bar()
            .encode(
                x=alt.X(
                    "window:N",
                    title="Window",
                    sort=window_order,
                    axis=alt.Axis(labelAngle=0 if len(window_order) <= 8 else -40),
                ),
                y=alt.Y("output_count:Q", title="Events"),
                tooltip=[
                    alt.Tooltip("window:N", title="Window"),
                    alt.Tooltip("output_count:Q", title="Events"),
                ],
            )
            .properties(height=260)
        )
        st.altair_chart(chart, alt="Attributed events in each time window")

        aggregations = {
            "events": ("output_count", "sum"),
            "categories": ("category", "nunique"),
        }
        if "window_end" in df.columns:
            aggregations["window_end"] = ("window_end", "max")
        window_totals = (
            df.groupby("window_start", as_index=False)
            .agg(**aggregations)
            .sort_values("window_start")
        )
        leaders = (
            df.sort_values(["window_start", "output_count"], ascending=[True, False])
            .groupby("window_start", as_index=False)
            .first()[["window_start", "category"]]
            .rename(columns={"category": "top_category"})
        )
        window_totals = window_totals.merge(leaders, on="window_start", how="left")
        window_totals["share"] = (
            100 * window_totals["events"] / total_events if total_events else 0
        )
        window_table = pd.DataFrame(
            {
                "Window": [
                    (
                        f"{clock(row.window_start, with_date)} to {clock(row.window_end, with_date)}"
                        if "window_end" in df.columns
                        else clock(row.window_start, with_date)
                    )
                    for row in window_totals.itertuples(index=False)
                ],
                "Events": window_totals["events"].astype(int),
                "Categories": window_totals["categories"].astype(int),
                "Top category": window_totals["top_category"].astype(str),
                "Share": window_totals["share"],
            }
        )
        st.caption("Window totals")
        st.dataframe(
            window_table,
            hide_index=True,
            alt="Event totals for each time window",
            column_config={
                "Events": st.column_config.NumberColumn(format="%d"),
                "Categories": st.column_config.NumberColumn(format="%d"),
                "Share": st.column_config.ProgressColumn(
                    "Share",
                    min_value=0,
                    max_value=100,
                    format="%.0f%%",
                ),
            },
        )

        category_windows = df.sort_values(
            ["window_start", "output_count"],
            ascending=[True, False],
        )
        category_table = pd.DataFrame(
            {
                "Window": category_windows["window_start"].map(
                    lambda value: clock(value, with_date)
                ),
                "Category": category_windows["category"].astype(str),
                "Events": category_windows["output_count"].astype(int),
            }
        )
        st.caption("Categories in each window")
        st.dataframe(
            category_table,
            hide_index=True,
            height="stretch",
            alt="Category event counts in each time window",
            column_config={
                "Events": st.column_config.NumberColumn(format="%d"),
            },
        )

totals = (
    df.groupby("category")["output_count"]
    .sum()
    .reset_index()
    .rename(columns={"output_count": "total"})
    .sort_values("total", ascending=False)
    .reset_index(drop=True)
)
with breakdown_col:
    with st.container(border=True, height="stretch"):
        st.subheader("Category breakdown")
        st.caption("Select a category to open its queries.")
        shown = totals.head(8)
        for row in shown.itertuples(index=False):
            name = str(row.category)
            count = int(row.total)
            share = (count / total_events) if total_events else 0
            name_col, value_col = st.columns([1.4, 1], vertical_alignment="center")
            if name_col.button(
                name,
                key=f"overview_cat_{selected_run_id}_{name}",
                type="tertiary",
                width="stretch",
            ):
                open_query(selected_run_id, name)
            value_col.markdown(f"{count:,} · {round(100 * share)}%")
            st.progress(share)
        extra = len(totals) - len(shown)
        if extra > 0:
            st.caption(f"{extra} more categories are on the Query page.")

with st.container(border=True):
    st.subheader("Recent runs")
    st.caption("Compare the size of recent runs or open their query results.")
    recent = choices[:8]
    header = st.columns([2.2, 1.4, 0.8, 0.7], vertical_alignment="center")
    header[0].caption("Run ID")
    header[1].caption("Started (UTC)")
    header[2].caption("Events")
    header[3].caption("Action")
    for run in recent:
        run_id = run["runId"]
        row = st.columns([2.2, 1.4, 0.8, 0.7], vertical_alignment="center")
        row[0].markdown(run_id)
        row[1].markdown(when(run.get("startedAt") or run.get("finishedAt")) or "—")
        try:
            events = run_events(run_id)
            row[2].markdown(f"{events:,}")
        except Exception:
            row[2].markdown("—")
        if row[3].button("Query", key=f"overview_run_{run_id}", type="tertiary", width="stretch"):
            open_query(run_id)
