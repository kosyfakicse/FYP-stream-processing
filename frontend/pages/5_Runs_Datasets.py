from datetime import datetime
from pathlib import Path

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


def clock(value):
    if not value:
        return ""
    text = str(value).replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text).strftime("%b %d, %Y, %H:%M")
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


title_col, link_col = st.columns([3.2, 1], vertical_alignment="bottom")
with title_col:
    st.title("Runs and datasets")
    st.markdown("Review stored runs and manage the CSV inputs used by the pipeline.")
with link_col:
    st.page_link("pages/4_Insert_Data.py", label="Insert data", width="stretch")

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
default_run = st.session_state.get("latest_run_id")

metric_cols = st.columns(4)
with metric_cols[0]:
    with st.container(border=True):
        st.metric("Runs", f"{len(runs):,}")
        st.caption("Stored pipeline runs")
with metric_cols[1]:
    with st.container(border=True):
        st.metric("Finished", f"{len(finished_runs):,}")
        st.caption("Results available")
with metric_cols[2]:
    with st.container(border=True):
        st.metric("Unfinished", f"{unfinished_runs:,}")
        st.caption("No finish time yet")
with metric_cols[3]:
    with st.container(border=True):
        st.metric("Datasets", f"{len(datasets):,}")
        st.caption("CSV inputs available")

with st.container(border=True):
    st.subheader("Runs")
    st.caption("Open any run or set it as the default for Query.")
    if not runs:
        st.info("No runs yet. Go to Insert data to upload a dataset and start one.")
        st.page_link("pages/4_Insert_Data.py", label="Open insert data", width="stretch")
    else:
        header = st.columns([2.4, 1.5, 1, 0.7], vertical_alignment="center")
        header[0].caption("Run ID")
        header[1].caption("Started (UTC)")
        header[2].caption("Status")
        header[3].caption("Windows")
        for run in runs:
            run_id = run["runId"]
            finished = run.get("finishedAt")
            row = st.columns([2.4, 1.5, 1, 0.7], vertical_alignment="center")
            label = run_id
            if default_run == run_id:
                label = f"{run_id} · Default"
            row[0].markdown(label)
            row[1].markdown(clock(run.get("startedAt")) or "—")
            if finished:
                row[2].badge("Finished", color="green")
            else:
                row[2].badge("Unfinished", color="orange")
            windows = window_count(run)
            row[3].markdown("—" if windows == "" else str(windows))

        run_ids = [run["runId"] for run in runs]
        current = default_run if default_run in run_ids else run_ids[0]
        pick_col, default_col, query_col = st.columns([1.8, 0.9, 0.8], vertical_alignment="bottom")
        with pick_col:
            chosen_run = st.selectbox(
                "Selected run",
                options=run_ids,
                index=run_ids.index(current),
                key="runs_run_select",
            )
        with default_col:
            if st.button("Set as default", width="stretch", key="runs_use"):
                st.session_state.latest_run_id = chosen_run
                st.rerun()
        with query_col:
            if st.button("Open query", type="primary", width="stretch", key="runs_explore"):
                open_query(chosen_run)
        if st.session_state.get("latest_run_id"):
            st.caption(f"Default for Query: {st.session_state.latest_run_id}")

with st.container(border=True):
    st.subheader("Datasets")
    st.caption("Re-run or download a CSV. Deleting a file keeps its existing run results.")

    if not datasets:
        st.info("No datasets yet. Go to Insert data to upload one.")
        st.page_link("pages/4_Insert_Data.py", label="Open insert data", width="stretch")
        st.stop()

    header = st.columns([2.2, 1.6, 0.8, 0.6], vertical_alignment="center")
    header[0].caption("File name")
    header[1].caption("Added (UTC)")
    header[2].caption("Size")
    header[3].caption("Rows")
    for dataset in datasets:
        row = st.columns([2.2, 1.6, 0.8, 0.6], vertical_alignment="center")
        row[0].markdown(dataset.get("originalName") or dataset.get("datasetId"))
        row[1].markdown(clock(dataset.get("uploadedAt")) or "—")
        row[2].markdown(size_text(dataset.get("sizeBytes")))
        row[3].markdown(str(dataset.get("rowCount") or 0))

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
        label_visibility="collapsed",
    )
    st.caption(f"Selected dataset: {names[picked]}")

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
                "Download CSV",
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
