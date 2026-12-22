from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from components.api_client import get_run, get_runs, windows_to_df
from components.page_setup import init_page

init_page("Overview")

st.title("Overview")
st.markdown("What one finished run produced.")


def clock(ms):
    if ms is None or (isinstance(ms, float) and pd.isna(ms)):
        return ""
    moment = datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc)
    return moment.strftime("%m-%d %H:%M")


def when(value):
    if not value:
        return ""
    text = str(value).replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text).strftime("%Y-%m-%d %H:%M")
    except ValueError:
        return str(value)


def people(value):
    if not isinstance(value, dict) or not value:
        return ""
    ranked = sorted(value.items(), key=lambda item: -int(item[1]))
    shown = ", ".join(f"{name} {int(count)}" for name, count in ranked[:4])
    extra = len(ranked) - 4
    if extra > 0:
        return f"{shown}, +{extra}"
    return shown


def latest_windows(df):
    ordered = df
    if "window_end" in df.columns:
        ordered = df.sort_values("window_end", ascending=False)
    rows = ordered.head(8).copy()
    if "window_start" in rows.columns:
        rows["window"] = rows["window_start"].map(clock)
    if "window_end" in rows.columns:
        rows["ended"] = rows["window_end"].map(clock)
    if "attribution_json" in rows.columns:
        rows["contributors"] = rows["attribution_json"].map(people)
    keep = [
        column
        for column in ("window", "category", "output_count", "contributors")
        if column in rows.columns
    ]
    return rows[keep]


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

run_col, window_col = st.columns(2, vertical_alignment="bottom")
with run_col:
    selected_run_id = st.selectbox(
        "Run",
        options=run_ids,
        index=run_ids.index(default_id),
        format_func=lambda run_id: (
            f"{when(by_id[run_id].get('finishedAt') or by_id[run_id].get('startedAt'))}  {run_id}"
        ),
    )
st.session_state.latest_run_id = selected_run_id

try:
    run_data = get_run(selected_run_id)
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

window_choice = "All"
if times:
    with window_col:
        window_choice = st.selectbox(
            "Window",
            options=["All"] + times,
            format_func=lambda item: "All windows" if item == "All" else clock(item),
            key=f"overview_window_{selected_run_id}",
        )
    if window_choice != "All":
        df = df[df["window_start"] == window_choice]
        if df.empty:
            st.info("This window has no rows.", title="No windows")
            st.stop()

totals = (
    df.groupby("category")["output_count"]
    .sum()
    .reset_index()
    .rename(columns={"output_count": "total"})
    .sort_values("total", ascending=False)
    .reset_index(drop=True)
)
top_name = str(totals.iloc[0]["category"])
top_total = int(totals.iloc[0]["total"])
total_events = int(df["output_count"].sum())
unique_tags = int(df["category"].nunique())

st.header(f"{top_name} led with {top_total:,} events")
st.markdown(
    f"{total_events:,} events in {len(df):,} window rows, across {unique_tags:,} hashtags."
)

with st.container(border=True):
    st.subheader("Top hashtags")
    top = totals.head(5)
    st.bar_chart(
        top,
        x="category",
        y="total",
        x_label="Hashtag",
        y_label="Total events",
        color="primary",
        horizontal=True,
        sort="-total",
        height=280,
        alt=f"Top hashtags by event count, highest for {top_name}",
    )

with st.container(border=True):
    st.subheader("Windows" if times and window_choice != "All" else "Latest windows")
    st.dataframe(
        latest_windows(df),
        hide_index=True,
        alt="The most recent windows, with category, count, and contributors",
        column_config={
            "window": "Window",
            "category": "Hashtag",
            "output_count": st.column_config.NumberColumn("Events", format="localized"),
            "contributors": "Contributors",
        },
    )

with st.container(horizontal=True):
    st.page_link("pages/2_Query.py", label="Open query", width="content")
    st.page_link("pages/3_TIN_Network.py", label="Open TIN network", width="content")
