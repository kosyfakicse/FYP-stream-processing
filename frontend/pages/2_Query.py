from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from components.api_client import get_run_graph, get_runs
from components.charts import query_bar_spec, query_line_spec, query_sankey_spec
from components.page_setup import init_page
from components.query_engine import QueryEngine
from components.query_view import MODE_LABEL, MODES, dashboard

init_page("Query")

st.title("Query")
st.markdown("Trace where events came from, where they went, and what changed.")
st.caption("The chain is whatever this run stored in GET /runs/{runId}/graph.")


def format_ms(ms, peers=None):
    moment = datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc)
    if peers:
        days = {
            datetime.fromtimestamp(int(item) / 1000, tz=timezone.utc).date()
            for item in peers
        }
        if len(days) == 1:
            return moment.strftime("%H:%M")
    return moment.strftime("%m-%d %H:%M")


def default_vertex(engine, mode):
    if mode == "forward":
        return engine.order[0]
    return engine._window_vertex() or engine.order[0]


def _focused_links(links, highlight):
    if not highlight:
        return links
    if "→" in highlight:
        names = {part.strip() for part in highlight.split("→") if part.strip()}
        return [link for link in links if link["from"] in names and link["to"] in names]
    return [link for link in links if highlight in (link["from"], link["to"])]


def render_chart(view, highlight):
    kind = view.get("chart")
    if kind == "sankey":
        links = [link for link in (view.get("links") or []) if int(link.get("quantity") or 0) > 0]
        links = _focused_links(links, highlight)
        if not links:
            st.caption("No flow to draw for this selection.")
            return
        if highlight:
            st.caption(f"Showing flow for {highlight}.")
        st.echarts_chart(
            query_sankey_spec(links),
            height=320,
            alt=view.get("caption") or "Event flow between operators",
        )
        return
    series = view.get("series") or []
    if not series:
        st.caption("No values to draw for this selection.")
        return
    spec = query_line_spec(series, highlight) if kind == "line" else query_bar_spec(series, highlight)
    if highlight:
        st.caption(f"Showing {highlight} on the chart.")
    st.echarts_chart(
        spec,
        height=320,
        alt=view.get("caption") or "Query chart",
    )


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
    st.stop()

run_ids = [run["runId"] for run in runs]
saved = st.session_state.get("latest_run_id")
handoff = bool(st.session_state.pop("query_handoff", False))
if handoff and saved in run_ids:
    st.session_state.q_run_select = saved

mode = st.segmented_control(
    "Question",
    MODES,
    default="backward",
    format_func=lambda item: MODE_LABEL[item],
    key="q_mode",
    required=True,
    width="stretch",
)

try:
    preview_run = saved if saved in run_ids else run_ids[0]
    graph = get_run_graph(preview_run)
except Exception as exc:
    st.error(f"Failed to load the run.\n\n{exc}", title="Run failed to load")
    st.stop()

with st.container(border=True):
    run_col, vertex_col, category_col, window_col = st.columns(
        [1.6, 0.8, 1.2, 1.1],
        vertical_alignment="bottom",
    )
    with run_col:
        if "q_run_select" not in st.session_state:
            st.session_state.q_run_select = saved if saved in run_ids else run_ids[0]
        elif st.session_state.q_run_select not in run_ids:
            st.session_state.q_run_select = saved if saved in run_ids else run_ids[0]
        selected_run_id = st.selectbox(
            "Run",
            options=run_ids,
            key="q_run_select",
        )
    if selected_run_id != preview_run:
        try:
            graph = get_run_graph(selected_run_id)
        except Exception as exc:
            st.error(f"Failed to load the run.\n\n{exc}", title="Run failed to load")
            st.stop()

    engine = QueryEngine(graph)
    operators = engine.list_operators()
    if not operators:
        st.info("This run has no operator graph.", title="No operators")
        st.stop()
    st.markdown("Chain: " + " → ".join(engine.list_operators()))

    if st.session_state.get("q_run") != selected_run_id:
        st.session_state.q_run = selected_run_id
        if not handoff:
            st.session_state.q_category = engine.default_category()
        st.session_state.q_time = None
        st.session_state.q_vertex = default_vertex(engine, mode)
        st.session_state.q_highlight = None

    categories = engine.list_categories()
    tag_options = ["All"] + categories
    current_tag = st.session_state.get("q_category")
    tag_label = "All" if not current_tag else current_tag
    if tag_label not in tag_options:
        tag_label = tag_options[0]

    current_vertex = st.session_state.get("q_vertex")
    if current_vertex not in operators:
        current_vertex = default_vertex(engine, mode)

    with vertex_col:
        vertex = st.selectbox(
            "Vertex",
            operators,
            index=operators.index(current_vertex),
        )
        st.session_state.q_vertex = vertex

    with category_col:
        if handoff or st.session_state.get("q_category_select") not in tag_options:
            st.session_state.q_category_select = tag_label
        chosen_tag = st.selectbox(
            "Category",
            tag_options,
            key="q_category_select",
        )
    category = None if chosen_tag == "All" else chosen_tag
    st.session_state.q_category = category

    times = engine.list_times(category)
    if not times:
        st.info("No windows for this category.", title="No windows")
        st.stop()

    if st.session_state.get("q_time") not in times:
        st.session_state.q_time = times[-1]

    with window_col:
        chosen_time = st.selectbox(
            "Window",
            times,
            index=times.index(st.session_state.q_time),
            format_func=lambda item: format_ms(item, times),
            key=f"q_time_{selected_run_id}_{chosen_tag}",
        )
    st.session_state.q_time = chosen_time

    filter_key = (mode, selected_run_id, vertex, category, chosen_time)
    if st.session_state.get("q_filter_key") != filter_key:
        st.session_state.q_filter_key = filter_key
        st.session_state.q_highlight = None

view = dashboard(
    engine,
    mode,
    vertex,
    category,
    chosen_time,
    times,
    lambda item: format_ms(item, times),
)
table = pd.DataFrame(view.get("table") or [])
context = " · ".join(
    part for part in (vertex, chosen_tag, format_ms(chosen_time, times)) if part
)

head_col, view_col, csv_col = st.columns([3, 1.4, 0.8], vertical_alignment="bottom")
with head_col:
    st.subheader("Query results")
    st.caption(context)
with view_col:
    result_view = st.segmented_control(
        "Results view",
        ("Visual", "Table"),
        default="Visual",
        key="q_result_view",
        required=True,
        label_visibility="collapsed",
        width="stretch",
    )
with csv_col:
    st.download_button(
        "CSV",
        data=table.to_csv(index=False).encode("utf-8") if not table.empty else b"",
        file_name="query-results.csv",
        mime="text/csv",
        icon=":material/download:",
        disabled=table.empty,
        width="stretch",
    )

with st.container(border=True):
    insight_col, metric_cols = st.columns([2.2, 3], vertical_alignment="center")
    with insight_col:
        st.markdown(f"**{view['headline']}**")
        st.caption(view["detail"])
    with metric_cols:
        metrics = view.get("metrics") or []
        cols = st.columns(len(metrics) or 1)
        for col, (label, value) in zip(cols, metrics):
            col.metric(label, value, border=True)

if result_view == "Table":
    with st.container(border=True):
        st.caption(view.get("caption") or "")
        if table.empty:
            st.caption("No rows for this selection.")
        else:
            st.dataframe(table, hide_index=True, alt=view.get("caption") or "Query results")
else:
    chart_col, break_col = st.columns([1.7, 1], vertical_alignment="top")
    with break_col:
        with st.container(border=True):
            st.markdown(f"**{view['breakdown_title']}**")
            st.caption(view.get("breakdown_note") or "")
            rows = view.get("rows") or []
            if not rows:
                st.caption("No rows for this selection.")
            else:
                for row in rows:
                    value = int(row.get(view.get("value_key") or "quantity") or 0)
                    share = row.get("share")
                    label = f"{row['name']}    {value:+,}" if view.get("value_key") == "change" else f"{row['name']}    {value:,}"
                    if share is not None and view.get("value_key") != "change":
                        label = f"{label}    {round(100 * share)}%"
                    selected = st.session_state.get("q_highlight") == row["name"]
                    if st.button(
                        label,
                        key=f"q_break_{mode}_{row['name']}",
                        width="stretch",
                        type="primary" if selected else "secondary",
                    ):
                        st.session_state.q_highlight = None if selected else row["name"]
                        st.rerun()
    with chart_col:
        with st.container(border=True):
            title_col, note_col = st.columns([2, 1], vertical_alignment="center")
            title_col.markdown(f"**{view['chart_title']}**")
            note_col.caption(view.get("chart_note") or "")
            render_chart(view, st.session_state.get("q_highlight"))
            st.caption(view.get("caption") or "")
