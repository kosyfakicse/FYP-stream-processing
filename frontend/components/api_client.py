import requests
import pandas as pd
from components.page_setup import BACKEND_API_URL

BASE = BACKEND_API_URL.rstrip("/")

def get_runs():
    resp = requests.get(f"{BASE}/runs", timeout=10)
    resp.raise_for_status()
    return resp.json()

def get_run(run_id: str):
    resp = requests.get(f"{BASE}/runs/{run_id}", timeout=10)
    resp.raise_for_status()
    return resp.json()

def get_run_graph(run_id: str):
    """Fetch the TIN graph for a run (vertices, edges, states, interactions)."""
    resp = requests.get(f"{BASE}/runs/{run_id}/graph", timeout=10)
    resp.raise_for_status()
    return resp.json()

def windows_to_df(run_data: dict) -> pd.DataFrame:
    """Turn the windows list from GET /runs/{id} into a DataFrame."""
    windows = run_data.get("windows", [])
    if not windows:
        return pd.DataFrame()
    df = pd.DataFrame(windows)
    # rename to match what the charts/pages expect
    df = df.rename(columns={
        "windowStart": "window_start",
        "windowEnd": "window_end",
        "outputCount": "output_count",
        "attribution": "attribution_json",
    })
    return df

def get_datasets():
    resp = requests.get(f"{BASE}/datasets", timeout=10)
    resp.raise_for_status()
    return resp.json()


def delete_dataset(dataset_id: str) -> int:
    """DELETE returns 204 and an empty body. Return the status code, not JSON."""
    resp = requests.delete(f"{BASE}/datasets/{dataset_id}", timeout=10)
    resp.raise_for_status()
    return resp.status_code


def start_run(dataset_id: str) -> str:
    """Start a run and wait for it. Returns the new runId."""
    resp = requests.post(
        f"{BASE}/runs",
        json={"datasetId": dataset_id},
        timeout=120,
    )
    resp.raise_for_status()
    return resp.json()["runId"]


def upload_dataset(csv_bytes: bytes, filename: str) -> str:
    """POST /datasets with raw CSV bytes. Returns the new datasetId."""
    resp = requests.post(
        f"{BASE}/datasets",
        params={"name": filename},
        data=csv_bytes,
        headers={"Content-Type": "text/csv"},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()["datasetId"]


def upload_and_run(df: pd.DataFrame, filename: str) -> str:
    """Upload a frame as CSV, start a run, and return the new runId."""
    csv_bytes = df.to_csv(index=False).encode("utf-8")
    return start_run(upload_dataset(csv_bytes, filename))