import re
import time

import pandas as pd
import requests
import streamlit as st

from components.api_client import upload_and_run
from components.data_utils import generate_mock_tweets, validate_schema
from components.page_setup import init_page

init_page("Insert data")


def sanitize_csv_filename(raw_name: str) -> str:
    """Ensure every upload has a clean, backend-safe .csv filename."""
    if not raw_name or not raw_name.strip():
        return "streamlit_upload.csv"

    base = raw_name.strip().split("/")[-1].split("\\")[-1]
    base = re.sub(r"\.csv$", "", base, flags=re.IGNORECASE)
    clean_base = re.sub(r"[^a-zA-Z0-9_-]", "_", base).strip("_")
    if not clean_base:
        clean_base = "streamlit_upload"

    return f"{clean_base}.csv"


if "prepared_df" not in st.session_state:
    base_ts = int(time.time() * 1000)
    st.session_state.prepared_df = pd.DataFrame({
        "user_id": ["user_1", "user_3", "user_2"],
        "text": ["#UST #DATA", "#AI #DATA", "Who else uses #AI?"],
        "timestamp": [base_ts, base_ts + 1200, base_ts + 2400],
    })

if "dataset_filename" not in st.session_state:
    st.session_state.dataset_filename = "streamlit_upload.csv"

if "latest_run_id" not in st.session_state:
    st.session_state.latest_run_id = None

st.session_state.setdefault("insert_method", "Upload file")

st.title("Insert data")
st.markdown("Put rows in, then run the pipeline. The file is what K1 reads.")

with st.container(border=True):
    st.subheader("Rows")
    st.caption("Upload a CSV, generate sample rows, or edit the table.")
    method = st.segmented_control(
        "Prepare rows",
        ["Upload file", "Generate", "Edit table"],
        key="insert_method",
        required=True,
        label_visibility="collapsed",
    )

    if method == "Upload file":
        upload_col, sample_col = st.columns([3.2, 1], vertical_alignment="center")
        with upload_col:
            uploaded_file = st.file_uploader(
                "CSV file. Required columns: user_id, text, timestamp",
                type=["csv"],
            )
        with sample_col:
            sample_csv = (
                "user_id,text,timestamp\n"
                "user_1,#UST #DATA,1793844000000\n"
                "user_3,#AI #DATA,1793844001200\n"
                "user_2,Who else uses #AI?,1793844002400\n"
            )
            st.download_button(
                label="Sample CSV",
                data=sample_csv,
                file_name="tweet_hashtag_sample.csv",
                mime="text/csv",
                width="stretch",
            )

        if uploaded_file is not None:
            if not uploaded_file.name.lower().endswith(".csv"):
                st.error("Only .csv files are allowed.")
                if "prepared_df" in st.session_state:
                    del st.session_state.prepared_df
                st.stop()
            try:
                df_uploaded = pd.read_csv(uploaded_file)
                is_valid, msg = validate_schema(df_uploaded)

                if is_valid:
                    clean_name = sanitize_csv_filename(uploaded_file.name)
                    st.session_state.prepared_df = df_uploaded
                    st.session_state.dataset_filename = clean_name
                    st.session_state.is_file_valid = True
                    st.success(f"{msg} Dataset name: {clean_name}.")
                else:
                    st.error(msg)
                    if "prepared_df" in st.session_state:
                        del st.session_state.prepared_df
                    st.stop()
            except Exception as e:
                st.error(f"Failed to read CSV file: {e}")
                if "prepared_df" in st.session_state:
                    del st.session_state.prepared_df
                st.stop()

    elif method == "Generate":
        c1, c2, c3, c4 = st.columns([1, 1, 1.6, 1.1])
        with c1:
            num_rows = st.number_input(
                "Rows", min_value=5, max_value=10000, value=50, step=10
            )
        with c2:
            num_users = st.number_input(
                "Users", min_value=1, max_value=500, value=3, step=1
            )
        with c3:
            raw_tags = st.text_input(
                "Hashtags", value="#UST, #AI, #DATA"
            )
        with c4:
            interval_ms = st.number_input(
                "Interval (ms)", min_value=100, max_value=60000, value=1200, step=100
            )

        if st.button("Generate dataset", key="insert_generate"):
            tag_list = [t.strip() for t in raw_tags.split(",") if t.strip()]
            if not tag_list:
                st.warning("Enter at least one hashtag.")
            else:
                st.session_state.prepared_df = generate_mock_tweets(
                    num_rows, num_users, tag_list, interval_ms
                )
                st.session_state.dataset_filename = sanitize_csv_filename(
                    f"generated_{num_rows}_rows.csv"
                )
                st.success(f"Generated {num_rows} rows.")

    else:
        st.caption("Edit a cell, add a row at the bottom, or select rows to delete.")
        edited_df = st.data_editor(
            st.session_state.prepared_df,
            num_rows="dynamic",
            key="custom_data_editor",
            alt="Rows to upload",
        )
        if st.button("Apply changes", key="insert_apply"):
            is_valid, msg = validate_schema(edited_df)
            if is_valid:
                st.session_state.prepared_df = edited_df
                st.session_state.dataset_filename = sanitize_csv_filename(
                    st.session_state.dataset_filename
                )
                st.success("Dataset updated.")
            else:
                st.error(msg)

df_current = st.session_state.prepared_df
total_records = len(df_current)
unique_users = df_current["user_id"].nunique() if total_records > 0 else 0

if total_records > 1:
    span_ms = int(df_current["timestamp"].max() - df_current["timestamp"].min())
    time_span_str = f"{span_ms / 1000:.1f} s"
else:
    time_span_str = "0.0 s"

safe_filename = sanitize_csv_filename(st.session_state.dataset_filename)

metric_cols = st.columns(3)
with metric_cols[0]:
    with st.container(border=True):
        st.metric("Records", f"{total_records:,}")
        st.caption("Rows ready to upload")
with metric_cols[1]:
    with st.container(border=True):
        st.metric("Users", f"{unique_users:,}")
        st.caption("Distinct users")
with metric_cols[2]:
    with st.container(border=True):
        st.metric("Time span", time_span_str)
        st.caption("First timestamp to last")

with st.container(border=True):
    st.subheader("Preview")
    st.caption("These rows will be sent to the pipeline.")
    st.dataframe(df_current, height=250, hide_index=True, alt="Dataset preview")

with st.container(border=True):
    run_col, action_col = st.columns([1.8, 0.9], vertical_alignment="bottom")
    with run_col:
        st.subheader("Run")
        st.caption(f"Upload name: {safe_filename}")
        st.caption("K1 reads the file. After the run finishes, Query and TIN network show the stored chain.")
        st.markdown("Target chain: K1 → S1 → M1 → W1 → Sink")
    with action_col:
        send = st.button("Send and run", type="primary", width="stretch", key="insert_send")

    if send:
        is_valid, msg = validate_schema(df_current)
        if not is_valid:
            st.error(f"Validation failed: {msg}")
        else:
            try:
                with st.spinner(f"Sending {safe_filename} to the backend..."):
                    run_id = upload_and_run(df_current, safe_filename)
                    st.session_state.latest_run_id = run_id
                    st.success(f"Pipeline finished. Run ID: {run_id}")
            except requests.exceptions.HTTPError as e:
                detail = e.response.text if e.response is not None else str(e)
                status = e.response.status_code if e.response is not None else "?"
                st.error(f"Backend API error ({status}): {detail}")
            except Exception as e:
                st.error(f"Backend API error: {e}")

    if st.session_state.get("latest_run_id"):
        st.caption(f"Latest run: {st.session_state.latest_run_id}")
        if st.button("Open query", key="insert_open_query"):
            st.session_state.q_run = st.session_state.latest_run_id
            st.session_state.query_handoff = True
            st.switch_page("pages/2_Query.py")
