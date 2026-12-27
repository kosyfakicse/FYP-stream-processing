import streamlit as st
import os
import requests
from dotenv import load_dotenv

load_dotenv()
BACKEND_API_URL = os.getenv("BACKEND_API_URL", "http://localhost:8000")

NAV_SECTIONS = (
    (
        "Results",
        (
            ("Overview", "app.py", "nav_overview"),
            ("Query", "pages/2_Query.py", "nav_query"),
            ("TIN network", "pages/3_TIN_Network.py", "nav_tin"),
        ),
    ),
    (
        "Data",
        (
            ("Insert data", "pages/4_Insert_Data.py", "nav_insert"),
            ("Runs and datasets", "pages/5_Runs_Datasets.py", "nav_runs"),
        ),
    ),
)


def check_api_connection() -> bool:
    try:
        resp = requests.get(f"{BACKEND_API_URL}/runs", timeout=3)
        return resp.status_code == 200
    except Exception:
        return False


def render_sidebar():
    with st.sidebar:
        st.html(
            """
            <style>
            .st-key-nav_overview p,
            .st-key-nav_query p,
            .st-key-nav_tin p,
            .st-key-nav_insert p,
            .st-key-nav_runs p {
                font-size: 18px;
                font-weight: 500;
            }
            </style>
            """
        )
        st.markdown("## TIN provenance")
        for section, items in NAV_SECTIONS:
            st.markdown(f"### {section}")
            for label, path, key in items:
                with st.container(key=key):
                    st.page_link(path, label=label, width="stretch")

        st.space("small")
        if check_api_connection():
            st.badge("API online", color="green")
        else:
            st.badge("API offline", color="red")
        st.caption("Leo and Vincent")
