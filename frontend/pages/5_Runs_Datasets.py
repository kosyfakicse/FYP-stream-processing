from datetime import datetime

import pandas as pd
import requests
import streamlit as st

from pathlib import Path
from components.api_client import (
    delete_dataset,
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
        return datetime.fromisoformat(text).strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        return str(value)


def duration_text(started, finished):
    if not started or not finished:
        return ""
    try:
        start = datetime.fromisoformat(str(started).replace("Z", "+00:00"))
        end = datetime.fromisoformat(str(finished).replace("Z", "+00:00"))
    except ValueError:
        return ""
    return f"{(end - start).total_seconds():.1f} s"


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


try:
    runs = get_runs()
except requests.RequestException as exc:
    st.error(
        f"Could not reach the API. Is the backend running?\n\n{error_text(exc)}",
        title="API unavailable",
    )
    st.stop()

with st.container(border=True):
    st.subheader("Runs")
    if not runs:
        st.info("No runs yet. Go to Insert data to upload a dataset and start one.")
    else:
        run_rows = []
        for run in runs:
            finished = run.get("finishedAt")
            run_rows.append({
                "Run ID": run.get("runId"),
                "Dataset": run.get("dataset"),
                "Started": clock(run.get("startedAt")),
                "Duration": duration_text(run.get("startedAt"), finished),
                "Status": "Finished" if finished else "Failed or unfinished",
                "Windows": window_count(run),
            })
        st.dataframe(
            pd.DataFrame(run_rows),
            hide_index=True,
            alt="Stored pipeline runs",
        )

        run_ids = [run["runId"] for run in runs]
        current = st.session_state.get("latest_run_id")
        chosen_run = st.selectbox(
            "Run for query",
            options=run_ids,
            index=run_ids.index(current) if current in run_ids else 0,
        )
        if st.button("Use this run"):
            st.session_state.latest_run_id = chosen_run
        if st.session_state.get("latest_run_id"):
            st.markdown(
                f"Selected run: {st.session_state.latest_run_id}. "
                "Query uses this as its default run."
            )

try:
    datasets = get_datasets()
except requests.RequestException as exc:
    st.error(f"Could not load datasets.\n\n{error_text(exc)}", title="Datasets failed to load")
    st.stop()

with st.container(border=True):
    st.subheader("Datasets")
    st.markdown(
        "Deleting a dataset removes the file only. "
        "Runs that already finished keep their window results, but Run again for that id will fail."
    )

    if not datasets:
        st.info("No datasets yet. Go to Insert data to upload one.")
        st.stop()

    dataset_rows = []
    for dataset in datasets:
        dataset_rows.append({
            "Dataset ID": dataset.get("datasetId"),
            "File name": dataset.get("originalName"),
            "Uploaded": clock(dataset.get("uploadedAt")),
            "Size": size_text(dataset.get("sizeBytes")),
            "Rows": dataset.get("rowCount"),
        })
    st.dataframe(
        pd.DataFrame(dataset_rows),
        hide_index=True,
        alt="Uploaded datasets",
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
    )

    run_col, download_col, delete_col = st.columns(3)
    with run_col:
        if st.button("Run again", type="primary", width="stretch"):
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
            )
        else:
            st.markdown("This file is no longer on disk.")

    with delete_col:
        if st.button("Delete dataset", width="stretch"):
            st.session_state.confirm_delete_id = picked
