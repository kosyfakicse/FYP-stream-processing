import streamlit as st
import os
import requests
from dotenv import load_dotenv

load_dotenv()
BACKEND_API_URL = os.getenv("BACKEND_API_URL", "http://localhost:8000")


def check_api_connection() -> bool:
    try:
        resp = requests.get(f"{BACKEND_API_URL}/runs", timeout=3)
        return resp.status_code == 200
    except Exception:
        return False


def render_sidebar():
    with st.sidebar:
        st.markdown("**TIN provenance**")

        st.markdown("**Results**")
        st.page_link(
            "app.py",
            label="Overview",
            help="Latest run totals, top hashtags, and recent windows.",
            width="stretch",
        )
        st.page_link(
            "pages/2_Query.py",
            label="Query",
            help="Ask where events came from, where they went, and what changed.",
            width="stretch",
        )
        st.page_link(
            "pages/3_TIN_Network.py",
            label="TIN network",
            help="Vertices, edges, states, and interactions for one run.",
            width="stretch",
        )

        st.markdown("**Data**")
        st.page_link(
            "pages/4_Insert_Data.py",
            label="Insert data",
            help="Upload or generate a CSV and start a pipeline run.",
            width="stretch",
        )
        st.page_link(
            "pages/5_Runs_Datasets.py",
            label="Runs and datasets",
            help="List stored runs and datasets, then pick a run for Query.",
            width="stretch",
        )

        st.space("small")
        if check_api_connection():
            st.badge("API online", color="green")
        else:
            st.badge("API offline", color="red")

        st.markdown("Leo and Vincent")
