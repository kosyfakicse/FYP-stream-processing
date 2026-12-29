from datetime import datetime, timezone

import streamlit as st

from components.api_client import get_run_graph, get_runs
from components.charts import tin_network_links, tin_network_node_ids, tin_network_spec
from components.page_setup import init_page
from components.query_engine import QueryEngine


init_page("TIN network")

st.title("TIN network")
st.markdown("Inspect the directed network and replay how tweet events move through it.")


def clock(ms, peers=None):
    moment = datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc)
    if peers:
        days = {
            datetime.fromtimestamp(int(item) / 1000, tz=timezone.utc).date()
            for item in peers
        }
        if len(days) == 1:
            return moment.strftime("%H:%M")
    return moment.strftime("%m-%d %H:%M")


def categories_in(rows):
    found = []
    seen = set()
    for row in rows:
        cat = row.get("category")
        if cat and cat not in seen:
            seen.add(cat)
            found.append(cat)
    return sorted(found)


def window_marks(interactions, states):
    marks = set()
    for row in interactions:
        if row.get("timestamp") is not None:
            marks.add(int(row["timestamp"]))
    for row in states:
        if row.get("timeEnd") is not None:
            marks.add(int(row["timeEnd"]))
    return sorted(marks)


def in_window(value, window_ms):
    if window_ms is None:
        return True
    return value is not None and int(value) == window_ms


def edge_quantity(interactions, src, tgt, category, window_ms):
    total = 0
    for row in interactions:
        if row.get("sourceVertex") != src or row.get("targetVertex") != tgt:
            continue
        if not in_window(row.get("timestamp"), window_ms):
            continue
        cat = row.get("category")
        if category and cat not in (category, None):
            continue
        total += int(row.get("quantity") or 0)
    return total


def node_quantity(states, vertex_id, category, window_ms):
    matched = []
    plain = []
    for row in states:
        if row.get("vertexId") != vertex_id:
            continue
        if not in_window(row.get("timeEnd"), window_ms):
            continue
        cat = row.get("category")
        if category and cat == category:
            matched.append(row)
        elif not cat:
            plain.append(row)
        elif not category:
            matched.append(row)
    rows = matched or plain
    if not rows:
        return 0
    if window_ms is None and not matched:
        latest = max(rows, key=lambda row: int(row.get("timeEnd") or 0))
        return int(latest.get("quantity") or 0)
    return sum(int(row.get("quantity") or 0) for row in rows)


def degree(edges, vertex_id):
    incoming = sum(1 for edge in edges if edge.get("targetVertex") == vertex_id)
    outgoing = sum(1 for edge in edges if edge.get("sourceVertex") == vertex_id)
    return incoming, outgoing


def edge_label(src, tgt):
    return f"{src} → {tgt}"


def parse_chart_pick(event, node_ids, chart_edges):
    """Map a chart click back to the node or edge drawn at that index.

    The graph is drawn in chain order, which can differ from the API vertex list.
    """
    groups = []
    selection = getattr(event, "selection", None)
    if selection is None and isinstance(event, dict):
        selection = event.get("selection")
    if selection is None:
        return None
    selected = selection.get("selected") if isinstance(selection, dict) else getattr(selection, "selected", None)
    if not selected:
        return None
    for group in selected:
        data_type = group.get("data_type") or group.get("dataType")
        indices = group.get("data_indices") or group.get("dataIndex") or []
        if isinstance(indices, int):
            indices = [indices]
        groups.append((data_type, indices, group))
    for data_type, indices, group in groups:
        name = group.get("name") or group.get("data_name")
        if data_type in (None, "node") and name in node_ids:
            return ("node", name)
        if not indices:
            continue
        index = indices[0]
        if data_type == "edge" and 0 <= index < len(chart_edges):
            edge = chart_edges[index]
            return ("edge", edge.get("sourceVertex"), edge.get("targetVertex"))
        if data_type in (None, "node") and 0 <= index < len(node_ids):
            return ("node", node_ids[index])
    return None


@st.cache_data(ttl=30, max_entries=32)
def load_graph(run_id):
    return get_run_graph(run_id)


try:
    runs = get_runs()
except Exception as exc:
    st.error(
        f"Could not reach the API. Is the backend running?\n\n{exc}",
        title="API unavailable",
    )
    st.stop()

finished_runs = [run for run in runs if run.get("finishedAt")]
available_runs = [run["runId"] for run in finished_runs]
if not available_runs:
    st.info("No finished runs yet. Run a dataset from Insert data first.", title="No finished runs")
    st.stop()

saved = st.session_state.get("latest_run_id")
if "tin_run_select" not in st.session_state:
    st.session_state.tin_run_select = saved if saved in available_runs else available_runs[0]
elif st.session_state.tin_run_select not in available_runs:
    st.session_state.tin_run_select = available_runs[0]

try:
    graph = load_graph(st.session_state.tin_run_select)
except Exception as exc:
    st.error("Failed to load the graph for this run.", title="Graph failed to load")
    detail = ""
    if hasattr(exc, "response") and exc.response is not None:
        try:
            detail = exc.response.json().get("error", exc.response.text)
        except Exception:
            detail = getattr(exc.response, "text", str(exc))
    else:
        detail = str(exc)
    st.code(detail, language="text")
    st.markdown("Older runs may not have a full graph. Run a new dataset from Insert data.")
    st.stop()

vertices = graph.get("vertices") or []
edges = graph.get("edges") or []
states = graph.get("states") or []
interactions = graph.get("interactions") or []

if not vertices:
    st.warning("This run has no graph data.", title="No graph")
    st.stop()

engine = QueryEngine(graph)
ordered_ids = engine.list_operators()

categories = categories_in(interactions + states)
windows = window_marks(interactions, states)
category_options = ["All categories"] + categories
window_labels = ["All windows"] + [clock(ms, windows) for ms in windows]
if st.session_state.get("tin_category_select") not in category_options:
    st.session_state.tin_category_select = "All categories"
if st.session_state.get("tin_window_select") not in window_labels:
    st.session_state.tin_window_select = "All windows"

with st.container(border=True):
    run_col, category_col, window_col = st.columns([1.5, 1.1, 1.1], vertical_alignment="bottom")
    with run_col:
        selected_run_id = st.selectbox("Pipeline run", options=available_runs, key="tin_run_select")
    with category_col:
        category_label = st.selectbox("Category", options=category_options, key="tin_category_select")
    with window_col:
        window_label = st.selectbox("Window", options=window_labels, key="tin_window_select")

st.caption(
    "Each letter sits in its own column. Arrows follow the stored edges."
)

selected_category = None if category_label == "All categories" else category_label
window_ms = None if window_label == "All windows" else windows[window_labels.index(window_label) - 1]

filter_key = (selected_run_id, selected_category, window_ms)
if st.session_state.get("tin_filter_key") != filter_key:
    st.session_state.tin_filter_key = filter_key
    st.session_state.tin_pick = None
    st.session_state.tin_chart_pick = None
    st.session_state.tin_replay_step = 0
    st.session_state.tin_playing = False

edge_rows = []
for edge in edges:
    src = edge.get("sourceVertex")
    tgt = edge.get("targetVertex")
    if not src or not tgt:
        continue
    edge_rows.append({
        "source": src,
        "target": tgt,
        "quantity": edge_quantity(interactions, src, tgt, selected_category, window_ms),
    })

replay_hops = [row for row in edge_rows if row["quantity"] > 0]
if not replay_hops:
    replay_hops = list(edge_rows)
path_label = " → ".join(ordered_ids) if ordered_ids else "Stored chain"
path_options = ["All paths", path_label]

st.session_state.setdefault("tin_mode", "Inspect")
st.session_state.setdefault("tin_index_view", "Nodes")
st.session_state.setdefault("tin_replay_step", 0)
st.session_state.setdefault("tin_playing", False)
st.session_state.setdefault("tin_pick", None)


@st.fragment(run_every=1.2 if st.session_state.get("tin_playing") else None)
def network_panel():
    hops = replay_hops
    step_count = len(hops)
    if st.session_state.get("tin_playing") and step_count:
        now = datetime.now(timezone.utc).timestamp()
        last = float(st.session_state.get("tin_play_tick") or 0)
        current = int(st.session_state.get("tin_replay_step") or 0)
        if now - last >= 1.1:
            if current >= step_count:
                st.session_state.tin_playing = False
            else:
                st.session_state.tin_replay_step = current + 1
                st.session_state.tin_play_tick = now
                if st.session_state.tin_replay_step >= step_count:
                    st.session_state.tin_playing = False

    mode = st.session_state.get("tin_mode") or "Inspect"
    replay_on = mode == "Replay"
    step = int(st.session_state.get("tin_replay_step") or 0)
    step = max(0, min(step, step_count))
    st.session_state.tin_replay_step = step

    highlighted = set()
    highlighted_edges = set()
    active_hop = None
    if replay_on and step > 0 and hops:
        active_hop = hops[step - 1]
        highlighted = {active_hop["source"], active_hop["target"]}
        highlighted_edges = {(active_hop["source"], active_hop["target"])}
    elif st.session_state.get("tin_pick"):
        pick = st.session_state.tin_pick
        if pick[0] == "node":
            highlighted = {pick[1]}
            highlighted_edges = {
                (edge.get("sourceVertex"), edge.get("targetVertex"))
                for edge in edges
                if pick[1] in (edge.get("sourceVertex"), edge.get("targetVertex"))
            }
        elif pick[0] == "edge":
            highlighted = {pick[1], pick[2]}
            highlighted_edges = {(pick[1], pick[2])}

    graph_col, index_col = st.columns([1.7, 1], gap="medium")

    with graph_col:
        with st.container(border=True, height="stretch"):
            head_left, head_right = st.columns([1.4, 1], vertical_alignment="center")
            with head_left:
                st.subheader("Network graph")
                st.caption(f"{len(vertices)} nodes · {len(edges)} directed edges")
            with head_right:
                mode = st.segmented_control(
                    "Network mode",
                    ["Inspect", "Replay"],
                    key="tin_mode",
                    required=True,
                    label_visibility="collapsed",
                    width="stretch",
                )

            event = st.echarts_chart(
                tin_network_spec(
                    vertices,
                    edges,
                    ordered_ids,
                    highlighted=highlighted,
                    highlighted_edges=highlighted_edges,
                ),
                height=320,
                key="tin_graph",
                on_select="rerun",
                alt="Directed operator graph for the selected run",
            )
            chart_pick = parse_chart_pick(
                event,
                tin_network_node_ids(vertices, ordered_ids),
                tin_network_links(vertices, edges),
            )
            if chart_pick and chart_pick != st.session_state.get("tin_chart_pick"):
                st.session_state.tin_chart_pick = chart_pick
                st.session_state.tin_pick = chart_pick
                st.rerun(scope="fragment")

            if mode == "Replay":
                path = st.selectbox("Replay path", options=path_options, key="tin_replay_path")
                play_col, step_col, reset_col = st.columns(3)
                with play_col:
                    play_label = "Pause" if st.session_state.get("tin_playing") else "Play"
                    if st.button(play_label, width="stretch", disabled=step_count == 0):
                        st.session_state.tin_playing = not st.session_state.get("tin_playing")
                        if st.session_state.tin_playing and step >= step_count:
                            st.session_state.tin_replay_step = 0
                        st.session_state.tin_play_tick = datetime.now(timezone.utc).timestamp()
                        st.rerun()
                with step_col:
                    if st.button("Step", width="stretch", disabled=step >= step_count):
                        st.session_state.tin_playing = False
                        st.session_state.tin_replay_step = step + 1
                        st.rerun(scope="fragment")
                with reset_col:
                    if st.button("Reset", width="stretch", disabled=step == 0 and not st.session_state.get("tin_playing")):
                        st.session_state.tin_playing = False
                        st.session_state.tin_replay_step = 0
                        st.rerun()
                if step_count:
                    chosen = st.slider(
                        "Replay progress",
                        min_value=0,
                        max_value=step_count,
                        value=step,
                    )
                    if chosen != step:
                        st.session_state.tin_playing = False
                        st.session_state.tin_replay_step = chosen
                        st.rerun(scope="fragment")
                    st.caption(f"Step {step} of {step_count}")
                    if active_hop:
                        where = window_label if window_ms is not None else "all windows"
                        st.markdown(
                            f"{path} · Hop {step} of {step_count}: "
                            f"{active_hop['quantity']} {'event' if active_hop['quantity'] == 1 else 'events'} from {active_hop['source']} to {active_hop['target']} in {where}."
                        )
                    else:
                        st.caption("Play or step through event batches. Each step highlights one hop on the stored path.")
                else:
                    st.info("This run has no hops to replay.")
            else:
                st.caption("Arrows show direction. Select a node or an edge to inspect its connections or event count.")

    with index_col:
        with st.container(border=True, height="stretch"):
            st.subheader("Network index")
            scope = window_label if window_ms is not None else "this run"
            st.caption(f"Browse all nodes and edges in {scope}.")
            view = st.segmented_control(
                "Index view",
                ["Nodes", "Edges"],
                format_func=lambda item: f"{item} {len(vertices) if item == 'Nodes' else len(edges)}",
                key="tin_index_view",
                required=True,
                label_visibility="collapsed",
                width="stretch",
            )
            show_edges = view == "Edges"

            with st.container(height=280):
                if show_edges:
                    for row in edge_rows:
                        noun = "event" if row["quantity"] == 1 else "events"
                        label = f"{edge_label(row['source'], row['target'])}    {row['quantity']} {noun}"
                        picked = st.session_state.get("tin_pick") == ("edge", row["source"], row["target"])
                        if st.button(
                            label,
                            key=f"tin_edge_{row['source']}_{row['target']}",
                            width="stretch",
                            type="primary" if picked else "secondary",
                        ):
                            st.session_state.tin_pick = ("edge", row["source"], row["target"])
                            st.rerun(scope="fragment")
                else:
                    for vid in ordered_ids:
                        incoming, outgoing = degree(edges, vid)
                        total = incoming + outgoing
                        noun = "edge" if total == 1 else "edges"
                        picked = st.session_state.get("tin_pick") == ("node", vid)
                        if st.button(
                            f"{vid}    {total} {noun}",
                            key=f"tin_node_{vid}",
                            width="stretch",
                            type="primary" if picked else "secondary",
                        ):
                            st.session_state.tin_pick = ("node", vid)
                            st.rerun(scope="fragment")

            st.markdown("**Selection details**")
            pick = st.session_state.get("tin_pick")
            if not pick:
                st.caption("Choose a node or edge to see its details.")
            elif pick[0] == "node":
                vid = pick[1]
                vertex = next((item for item in vertices if item.get("vertexId") == vid), {})
                incoming, outgoing = degree(edges, vid)
                quantity = node_quantity(states, vid, selected_category, window_ms)
                in_noun = "edge" if incoming == 1 else "edges"
                out_noun = "edge" if outgoing == 1 else "edges"
                st.markdown(f"**{vid}**")
                st.caption(
                    f"{(vertex.get('vertexType') or 'operator').capitalize()}. "
                    f"{incoming} incoming {in_noun} and {outgoing} outgoing {out_noun}. "
                    f"Quantity {quantity}."
                )
                if vertex.get("description"):
                    st.caption(vertex["description"])
            else:
                src, tgt = pick[1], pick[2]
                quantity = edge_quantity(interactions, src, tgt, selected_category, window_ms)
                where = window_label if window_ms is not None else "all windows"
                st.markdown(f"**{edge_label(src, tgt)}**")
                noun = "event" if quantity == 1 else "events"
                st.caption(f"{quantity} {noun} crossed this edge in {where}.")


network_panel()
