from datetime import datetime, timezone

import pandas as pd
import streamlit as st
from components.api_client import get_run, get_run_graph, get_runs
from components.page_setup import init_page
from components.query_engine import QueryEngine
from components.query_view import MODE_LABEL, MODES, answer_rows, scene, user_shares

init_page("Query")

st.title("Query")
st.markdown("Ask where events on one run came from, where they went, and what changed.")

PATH_LIMIT = 8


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


def start_vertex(engine, mode, picked):
    if mode == "backward":
        window = engine._window_vertex()
        return window or engine._sink_vertex()
    if mode == "forward":
        return engine.order[0]
    return picked


def path_stops(operators, focus, expanded):
    names = list(operators)
    if expanded or len(names) <= PATH_LIMIT:
        return names
    if focus not in names:
        focus = names[0]
    index = names.index(focus)
    keep = {0, len(names) - 1, index}
    if index > 0:
        keep.add(index - 1)
    if index < len(names) - 1:
        keep.add(index + 1)
    stops = []
    gap = False
    for i, name in enumerate(names):
        if i in keep:
            stops.append(name)
            gap = False
        elif not gap:
            stops.append(None)
            gap = True
    return stops


def render_path(engine, operators, view, focus):
    lit = view.get("lit_nodes") or set()
    quantities = view.get("quantities") or {}
    st.subheader("Path")
    expanded = bool(st.session_state.get("q_path_open"))
    stops = path_stops(operators, focus, expanded)
    with st.container(horizontal=True, wrap=False, vertical_alignment="center", gap="xsmall"):
        for i, stop in enumerate(stops):
            if i:
                st.markdown("→")
            if stop is None:
                if st.button("More", key=f"q_path_more_{i}"):
                    st.session_state.q_path_open = True
                    st.rerun()
            else:
                on_path = stop in lit
                quantity = int(quantities.get(stop) or 0)
                label = f"{stop} {quantity:,}" if on_path else stop
                st.badge(label, color="green" if on_path else "gray")
    if expanded and len(operators) > PATH_LIMIT:
        if st.button("Show less", key="q_path_less"):
            st.session_state.q_path_open = False
            st.rerun()
    if focus in operators:
        with st.container(border=True):
            st.metric(focus, f"{int(quantities.get(focus) or 0):,}")
            st.markdown(engine.role(focus))
            st.markdown("On the path" if focus in lit else "Off the path")


def render_answer(sentence, path, hops, contributors, note):
    st.subheader("Answer")
    st.markdown(sentence)
    if note:
        st.markdown(note)
    if path:
        st.markdown(path)
    st.dataframe(
        pd.DataFrame(hops),
        hide_index=True,
        alt="Operator quantities for the selected question",
    )
    if contributors:
        st.markdown("Contributors for this category and window")
        st.dataframe(
            pd.DataFrame(contributors),
            hide_index=True,
            alt="Contributor counts for the selected category",
            column_config={
                "share": st.column_config.NumberColumn("share", format="percent"),
            },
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

with st.container(border=True):
    st.markdown("**Filters**")
    run_col, question_col = st.columns([1, 2], vertical_alignment="bottom")
    with run_col:
        selected_run_id = st.selectbox(
            "Run",
            options=run_ids,
            index=run_ids.index(saved) if saved in run_ids else 0,
        )
    with question_col:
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
    graph = get_run_graph(selected_run_id)
    run_detail = get_run(selected_run_id)
except Exception as exc:
    st.error(f"Failed to load the run.\n\n{exc}", title="Run failed to load")
    st.stop()

engine = QueryEngine(graph)
operators = engine.list_operators()
if not operators:
    st.info("This run has no operator graph.", title="No operators")
    st.stop()

if st.session_state.get("q_run") != selected_run_id:
    st.session_state.q_run = selected_run_id
    st.session_state.q_category = engine.default_category()
    st.session_state.q_time = None
    st.session_state.q_compare = None
    st.session_state.q_vertex = engine._window_vertex()
    st.session_state.q_path_open = False

categories = engine.list_categories()
tag_options = ["All"] + categories
current_tag = st.session_state.get("q_category")
tag_label = "All" if not current_tag else current_tag
if tag_label not in tag_options:
    tag_label = tag_options[0]

with st.container(border=True):
    via = None
    if mode == "flow":
        category_col, through_col = st.columns(2, vertical_alignment="bottom")
        current_vertex = st.session_state.get("q_vertex")
        if current_vertex not in operators:
            current_vertex = engine._window_vertex() or operators[0]
        with category_col:
            chosen_tag = st.selectbox(
                "Category",
                tag_options,
                index=tag_options.index(tag_label),
            )
        with through_col:
            via = st.selectbox(
                "Through",
                operators,
                index=operators.index(current_vertex),
                key="q_through",
            )
        vertex = via
        st.session_state.q_vertex = via
    else:
        vertex_col, category_col = st.columns(2, vertical_alignment="bottom")
        picks_vertex = mode not in ("backward", "forward")
        with vertex_col:
            if picks_vertex:
                current_vertex = st.session_state.get("q_vertex")
                if current_vertex not in operators:
                    current_vertex = engine._window_vertex() or operators[0]
                vertex = st.selectbox(
                    "Vertex",
                    operators,
                    index=operators.index(current_vertex),
                )
                st.session_state.q_vertex = vertex
            else:
                vertex = start_vertex(engine, mode, None)
                st.text_input("Vertex", value=vertex, disabled=True)
        with category_col:
            chosen_tag = st.selectbox(
                "Category",
                tag_options,
                index=tag_options.index(tag_label),
            )
    category = None if chosen_tag == "All" else chosen_tag
    st.session_state.q_category = category

    times = engine.list_times(category)
    if not times:
        st.info("No windows for this category.", title="No windows")
        st.stop()

    if st.session_state.get("q_time") not in times:
        st.session_state.q_time = times[-1]
    if st.session_state.get("q_compare") not in times:
        current_index = times.index(st.session_state.q_time)
        st.session_state.q_compare = times[max(0, current_index - 1)]

    if len(times) <= 8:
        chosen_time = st.pills(
            "Window",
            times,
            default=st.session_state.q_time,
            format_func=lambda item: format_ms(item, times),
            key=f"q_time_{selected_run_id}_{chosen_tag}",
            required=True,
        )
    else:
        chosen_time = st.select_slider(
            "Window",
            options=times,
            value=st.session_state.q_time,
            format_func=lambda item: format_ms(item, times),
            key=f"q_time_slider_{selected_run_id}_{chosen_tag}",
        )
    st.session_state.q_time = chosen_time

    compare_ms = None
    if mode == "version" and len(times) > 1:
        compare_ms = st.pills(
            "Compare",
            times,
            default=st.session_state.q_compare,
            format_func=lambda item: format_ms(item, times),
            key=f"q_compare_{selected_run_id}_{chosen_tag}",
            required=True,
        )
        st.session_state.q_compare = compare_ms

time_from = times[0] if mode in ("temporal", "flow") else None
node = start_vertex(engine, mode, vertex)
view = scene(
    engine,
    mode,
    node,
    category,
    chosen_time,
    compare_ms,
    lambda item: format_ms(item, times),
    time_from=time_from,
)
hops = answer_rows(view, format_ms(chosen_time, times))
contributors = user_shares(run_detail.get("windows") or [], category, chosen_time)

render_path(engine, operators, view, node)
with st.container(border=True):
    render_answer(
        view["sentence"],
        view["path"],
        hops,
        contributors,
        view.get("note") or "",
    )
