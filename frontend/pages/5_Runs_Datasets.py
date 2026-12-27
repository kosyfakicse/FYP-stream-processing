from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
import streamlit as st

from components.api_client import (
    get_datasets,
    get_run,
    get_runs,
    start_run,
)
from components.page_setup import init_page

init_page("Runs and datasets")

st.title("Runs and datasets")
st.markdown("Stored pipeline runs and uploaded datasets.")


def clock(value):
    if not value:
        return ""
    text = str(value).replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text).strftime("%m-%d %H:%M")
    except ValueError:
        return str(value)


def size_text(num_bytes):
    size = int(num_bytes or 0)
    if size < 1024:
        return f"{size} B"
    if size < 1024 * 1024:
        return f"{size / 1024:.1f} KB"
    return f"{size / 1024 / 1024:.1f} MB"


def dataset_file(dataset_id):
    return Path(__file__).resolve().parents[2] / "data" / "uploads" / f"{dataset_id}.csv"


def error_text(exc):
    response = getattr(exc, "response", None)
    if response is not None:
        try:
            body = response.json()
            if isinstance(body, dict) and body.get("error"):
                return f"{response.status_code}: {body['error']}"
        except Exception:
            if response.text:
                return f"{response.status_code}: {response.text}"
    return str(exc)


def window_count(run):
    if not run.get("finishedAt"):
        return ""
    try:
        data = get_run(run["runId"])
    except requests.RequestException:
        return ""
    return len(data.get("windows") or [])


def open_query(run_id):
    st.session_state.latest_run_id = run_id
    st.session_state.q_run = run_id
    st.session_state.query_handoff = True
    st.switch_page("pages/2_Query.py")


try:
    runs = get_runs()
except requests.RequestException as exc:
    st.error(
        f"Could not reach the API. Is the backend running?\n\n{error_text(exc)}",
        title="API unavailable",
    )
    st.stop()

try:
    datasets = get_datasets()
except requests.RequestException as exc:
    st.error(f"Could not load datasets.\n\n{error_text(exc)}", title="Datasets failed to load")
    st.stop()

finished_runs = [run for run in runs if run.get("finishedAt")]
unfinished_runs = len(runs) - len(finished_runs)

metric_cols = st.columns(4)
with metric_cols[0]:
    with st.container(border=True):
        st.metric("Stored runs", f"{len(runs):,}")
        st.caption("Pipeline runs on disk")
with metric_cols[1]:
    with st.container(border=True):
        st.metric("Finished runs", f"{len(finished_runs):,}")
        st.caption("Runs with a finish time")
with metric_cols[2]:
    with st.container(border=True):
        st.metric("Unfinished", f"{unfinished_runs:,}")
        st.caption("Failed or still running")
with metric_cols[3]:
    with st.container(border=True):
        st.metric("Datasets", f"{len(datasets):,}")
        st.caption("Uploaded CSV files")

with st.container(border=True):
    st.subheader("Runs")
    st.caption("Pick a stored run, then use it as the default for Query.")
    if not runs:
        st.info("No runs yet. Go to Insert data to upload a dataset and start one.")
        st.page_link("pages/4_Insert_Data.py", label="Open insert data", width="stretch")
    else:
        run_rows = []
        for run in runs:
            finished = run.get("finishedAt")
            run_rows.append({
                "Run ID": run.get("runId"),
                "Started": clock(run.get("startedAt")),
                "Status": "Finished" if finished else "Unfinished",
                "Windows": window_count(run),
            })
        st.dataframe(
            pd.DataFrame(run_rows),
            hide_index=True,
            alt="Stored pipeline runs",
        )

        run_ids = [run["runId"] for run in runs]
        current = st.session_state.get("latest_run_id")
        pick_col, use_col, query_col = st.columns([1.5, 0.8, 0.8], vertical_alignment="bottom")
        with pick_col:
            chosen_run = st.selectbox(
                "Run for query",
                options=run_ids,
                index=run_ids.index(current) if current in run_ids else 0,
                key="runs_run_select",
            )
        with use_col:
            if st.button("Use this run", width="stretch", key="runs_use"):
                st.session_state.latest_run_id = chosen_run
        with query_col:
            if st.button("Open query", type="primary", width="stretch", key="runs_explore"):
                open_query(chosen_run)
        if st.session_state.get("latest_run_id"):
            st.caption(
                f"Selected run: {st.session_state.latest_run_id}. "
                "Query uses this as its default run."
            )

with st.container(border=True):
    st.subheader("Datasets")
    st.caption(
        "Deleting a dataset removes the file only. "
        "Runs that already finished keep their window results, but Run again for that id will fail."
    )

    if not datasets:
        st.info("No datasets yet. Go to Insert data to upload one.")
        st.page_link("pages/4_Insert_Data.py", label="Open insert data", width="stretch")
        st.stop()

    dataset_rows = []
    for dataset in datasets:
        dataset_rows.append({
            "File name": dataset.get("originalName"),
            "Uploaded": clock(dataset.get("uploadedAt")),
            "Size": size_text(dataset.get("sizeBytes")),
            "Rows": dataset.get("rowCount"),
        })
    st.dataframe(
        pd.DataFrame(dataset_rows),
        hide_index=True,
        alt="Uploaded datasets",
        column_config={
            "Rows": st.column_config.NumberColumn(format="%d"),
        },
    )

    dataset_ids = [dataset["datasetId"] for dataset in datasets]
    names = {
        dataset["datasetId"]: dataset.get("originalName") or dataset["datasetId"]
        for dataset in datasets
    }
    picked = st.selectbox(
        "Dataset",
        options=dataset_ids,
        format_func=lambda dataset_id: f"{names[dataset_id]} ({dataset_id})",
        key="runs_dataset_select",
    )

    run_col, download_col, delete_col = st.columns(3)
    with run_col:
        if st.button("Run again", type="primary", width="stretch", key="runs_again"):
            try:
                with st.spinner("Running the pipeline..."):
                    new_run_id = start_run(picked)
                st.session_state.latest_run_id = new_run_id
                st.session_state.confirm_delete_id = None
                st.success(f"Pipeline finished. Run ID: {new_run_id}")
                st.rerun()
            except requests.RequestException as exc:
                st.error(error_text(exc))

    with download_col:
        csv_path = dataset_file(picked)
        if csv_path.is_file():
            download_name = names[picked]
            if not str(download_name).lower().endswith(".csv"):
                download_name = f"{download_name}.csv"
            st.download_button(
                "Download dataset",
                data=csv_path.read_bytes(),
                file_name=download_name,
                mime="text/csv",
                width="stretch",
                key="runs_download",
            )
        else:
            st.markdown("This file is no longer on disk.")

    with delete_col:
        if st.button("Delete dataset", width="stretch", key="runs_delete"):
            st.session_state.confirm_delete_id = picked
