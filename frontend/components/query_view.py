"""Sentences and highlight sets for the five temporal-attribution questions.

The page draws one pipeline. This module decides the sentence, which edges
light up, and the quantity printed on each node. Numbers come from QueryEngine.
The Query page also builds the Figma-style dashboard from `dashboard()`.
"""

from typing import Optional


MODES = ("backward", "forward", "temporal", "flow", "version")

MODE_LABEL = {
    "backward": "Where from",
    "forward": "Where to",
    "temporal": "Across time",
    "flow": "Through a node",
    "version": "What changed",
}

PAPER_NAME = {
    "backward": "Backward",
    "forward": "Forward",
    "temporal": "Temporal",
    "flow": "Flow",
    "version": "Versioning",
}


def tag_phrase(category: Optional[str]) -> str:
    if not category:
        return "all hashtags"
    if str(category).startswith("#"):
        return str(category)
    return f"#{category}"


def scene(engine, mode: str, node: Optional[str], category: Optional[str], time_ms, compare_ms, label, time_from=None) -> dict:
    """One answer for the current question, node, and window."""
    operators = engine.list_operators()
    if node not in operators:
        node = None
    compare = mode == "version" and compare_ms is not None
    edges = engine.chain_edges(
        category, time_ms, compare_ms if compare else None, time_from=time_from
    )
    quantities = {name: engine.quantity_at(name, category, time_ms) for name in operators}
    roles = {name: engine.role(name) for name in operators}
    if node is None:
        lit_nodes, lit_edges = set(), set()
        sentence = "Click a node. Click it again to clear the selection."
    else:
        lit_nodes, lit_edges = _lights(engine, mode, node, category, time_ms, edges)
        sentence = _sentence(engine, mode, node, category, time_ms, compare_ms, label, quantities, roles)
    return {
        "node": node,
        "sentence": sentence,
        "path": _path_text(
            edges,
            lit_edges,
            compare,
            0 if time_from is not None else _sink_result(roles, quantities),
        ),
        "note": _unit_note(edges, category),
        "quantities": quantities,
        "roles": roles,
        "edges": edges,
        "lit_nodes": lit_nodes,
        "lit_edges": lit_edges,
        "compare": compare,
    }


def _lights(engine, mode, node, category, time_ms, edges):
    if mode == "flow":
        return set(engine.list_operators()), {(edge["from"], edge["to"]) for edge in edges}
    if mode == "backward":
        steps = engine._walk_backward(node, category, time_ms)
    elif mode == "forward":
        steps = engine._walk_forward(node, category, time_ms)
    else:
        steps = [
            {"from_operator": edge["from"], "to_operator": edge["to"]}
            for edge in edges
            if edge["from"] == node or edge["to"] == node
        ]
    lit_edges = {(step["from_operator"], step["to_operator"]) for step in steps}
    lit_nodes = {node}
    for src, dst in lit_edges:
        lit_nodes.add(src)
        lit_nodes.add(dst)
    return lit_nodes, lit_edges


def _sentence(engine, mode, node, category, time_ms, compare_ms, label, quantities, roles):
    tag = tag_phrase(category)
    when = label(time_ms)
    here = quantities[node]
    if mode == "backward":
        steps = engine._walk_backward(node, category, time_ms)
        if not steps:
            return f"{node} is the source. Nothing is upstream of it at {when}."
        verb = "holds" if roles[node] in ("Window", "Sink") else "passed"
        hops = ". ".join(
            f"{step['from_operator']} sent {step['quantity']:,} "
            f"{engine.unit_between(step['from_operator'], step['to_operator'])} "
            f"to {step['to_operator']}"
            for step in steps
        )
        unit = "tweets" if roles[node] == "Source" else "events"
        return f"At {when}, {node} {verb} {here:,} {unit} for {tag}. {hops}."
    if mode == "forward":
        steps = engine._walk_forward(node, category, time_ms)
        if not steps:
            return f"{node} is the sink. Nothing is downstream of it at {when}."
        sink = steps[-1]["to_operator"]
        arrived = engine.quantity_at(sink, category, time_ms)
        unit = "tweets" if roles[node] == "Source" else "events"
        return (
            f"At {when}, {node} passed on {here:,} {unit}. "
            f"{arrived:,} events reached {sink}."
        )
    if mode == "temporal":
        times = engine.list_times(category)
        series = [(label(item), engine.quantity_at(node, category, item)) for item in times]
        if len(series) > 6:
            values = [qty for _, qty in series]
            return (
                f"{node} for {tag} ranges from {min(values):,} to {max(values):,} "
                f"across {len(series)} windows. At {when}, it is {here:,}."
            )
        body = ", then ".join(f"{name} is {qty:,}" for name, qty in series)
        return f"{node} for {tag}: {body}."
    if mode == "flow":
        operators = engine.list_operators()
        return (
            f"From {operators[0]} to {operators[-1]}, {here:,} passed {node} "
            f"at {when} for {tag}."
        )
    if compare_ms is None or int(compare_ms) == int(time_ms):
        if compare_ms is None:
            return f"This run has one window for {tag}, so there is nothing to compare."
        return f"Choose a second window. Both pins are on {when}."
    other = engine.quantity_at(node, category, compare_ms)
    delta = other - here
    if delta < 0:
        change = f"{abs(delta):,} fewer"
    elif delta > 0:
        change = f"{delta:,} more"
    else:
        change = "no change"
    return (
        f"{node} moved from {here:,} at {when} to {other:,} at {label(compare_ms)}. "
        f"That is {change}."
    )


def _sink_result(roles, quantities) -> int:
    for name, role in roles.items():
        if role == "Sink":
            return int(quantities.get(name) or 0)
    return 0


def _path_text(edges, lit_edges, compare: bool, result: int = 0) -> str:
    shown = [edge for edge in edges if (edge["from"], edge["to"]) in lit_edges]
    if not shown:
        return ""
    parts = []
    for edge in shown:
        unit = edge.get("unit") or ""
        share = ""
        if unit == "events" and result:
            share = f" · {round(100 * edge['quantity'] / result)}%"
        if compare and "compare" in edge:
            parts.append(
                f"{edge['from']} → {edge['to']}  {edge['quantity']:,} → {edge['compare']:,} {unit}{share}".rstrip()
            )
        else:
            parts.append(f"{edge['from']} → {edge['to']}  {edge['quantity']:,} {unit}{share}".rstrip())
    return "   ·   ".join(parts)


def answer_rows(view: dict, time_label: str) -> list[dict]:
    """One row per lit hop. source is the upstream operator, not a user id."""
    lit = view.get("lit_edges") or set()
    rows = []
    for edge in view.get("edges") or []:
        if (edge["from"], edge["to"]) not in lit:
            continue
        row = {
            "source": edge["from"],
            "time": time_label,
            "quantity": int(edge["quantity"]),
        }
        if "compare" in edge:
            row["before"] = int(edge["quantity"])
            row["after"] = int(edge["compare"])
        rows.append(row)
    return rows


def user_shares(windows, category: Optional[str], time_ms) -> list[dict]:
    """Contributor counts for one window. Empty when that window has no map."""
    totals: dict[str, int] = {}
    output = 0
    for row in windows or []:
        end = row.get("windowEnd")
        if end is None or int(end) != int(time_ms):
            continue
        if category and row.get("category") != category:
            continue
        output += int(row.get("outputCount") or 0)
        for user, count in (row.get("attribution") or {}).items():
            totals[str(user)] = totals.get(str(user), 0) + int(count)
    if not totals:
        return []
    return [
        {
            "user_id": user,
            "count": count,
            "share": round(count / output, 4) if output else 0.0,
        }
        for user, count in sorted(totals.items())
    ]


def _share(part: int, total: int) -> float:
    return (part / total) if total else 0.0


def _pct(part: int, total: int) -> str:
    return f"{round(100 * _share(part, total))}%"


def _ranked(rows: list[dict], key: str = "quantity") -> list[dict]:
    return sorted(rows, key=lambda row: (-abs(int(row.get(key) or 0)), str(row.get("name") or "")))


def previous_time(times: list[int], time_ms) -> Optional[int]:
    ordered = [int(item) for item in times]
    if int(time_ms) not in ordered:
        return ordered[-2] if len(ordered) > 1 else None
    index = ordered.index(int(time_ms))
    if index > 0:
        return ordered[index - 1]
    if len(ordered) > 1:
        return ordered[1]
    return None


def dashboard(engine, mode: str, vertex: str, category: Optional[str], time_ms, times, label) -> dict:
    """Headline, metrics, chart data, and table rows for one Figma-style query view."""
    when = label(time_ms)
    tag = category or "all categories"
    if mode == "forward":
        return _forward_dashboard(engine, vertex, category, time_ms, when, tag)
    if mode == "temporal":
        return _temporal_dashboard(engine, vertex, category, time_ms, times, label, when, tag)
    if mode == "flow":
        return _flow_dashboard(engine, vertex, category, time_ms, when, tag)
    if mode == "version":
        return _version_dashboard(engine, vertex, category, time_ms, times, label, when, tag)
    return _backward_dashboard(engine, vertex, category, time_ms, when, tag)


def _backward_dashboard(engine, vertex, category, time_ms, when, tag) -> dict:
    incoming = engine._incoming(vertex, category, time_ms)
    total = sum(qty for _, qty in incoming)
    rows = _ranked([
        {"name": src, "quantity": int(qty), "share": _share(int(qty), total)}
        for src, qty in incoming
    ])
    top = rows[0] if rows else None
    if top:
        headline = f"{top['name']} is the largest source"
        detail = f"{top['quantity']:,} of {total:,} incoming events at {vertex} came from {top['name']}."
    else:
        headline = f"No incoming events at {vertex}"
        detail = f"Nothing arrived at {vertex} during {when} for {tag}."
    return {
        "headline": headline,
        "detail": detail,
        "metrics": [
            ("Incoming events", f"{total:,}"),
            ("Source vertices", f"{len(rows):,}"),
            ("Top source share", _pct(top["quantity"], total) if top else "0%"),
        ],
        "chart": "sankey",
        "chart_title": "Incoming flow",
        "chart_note": "Line width shows event count",
        "caption": f"Events that arrived at {vertex} during {when}, grouped by upstream vertex.",
        "left_label": "Upstream",
        "right_label": "Selected vertex",
        "links": [{"from": row["name"], "to": vertex, "quantity": row["quantity"]} for row in rows],
        "breakdown_title": "Vertex breakdown",
        "breakdown_note": "Click a row to focus the chart on it. Click again to clear.",
        "rows": rows,
        "table": [
            {"Vertex": row["name"], "Events": row["quantity"], "Share": _pct(row["quantity"], total)}
            for row in rows
        ],
        "value_key": "quantity",
    }


def _forward_dashboard(engine, vertex, category, time_ms, when, tag) -> dict:
    outgoing = engine._outgoing(vertex, category, time_ms)
    total = sum(qty for _, qty in outgoing)
    rows = _ranked([
        {"name": dst, "quantity": int(qty), "share": _share(int(qty), total)}
        for dst, qty in outgoing
    ])
    top = rows[0] if rows else None
    if top:
        headline = f"{top['name']} is the top destination"
        detail = f"{top['quantity']:,} of {total:,} outgoing events from {vertex} went to {top['name']}."
    else:
        headline = f"No outgoing events from {vertex}"
        detail = f"Nothing left {vertex} during {when} for {tag}."
    return {
        "headline": headline,
        "detail": detail,
        "metrics": [
            ("Outgoing events", f"{total:,}"),
            ("Destinations", f"{len(rows):,}"),
            ("Top destination share", _pct(top["quantity"], total) if top else "0%"),
        ],
        "chart": "sankey",
        "chart_title": "Outgoing flow",
        "chart_note": "Line width shows event count",
        "caption": f"Events that left {vertex} during {when}, grouped by downstream vertex.",
        "left_label": "Selected vertex",
        "right_label": "Downstream",
        "links": [{"from": vertex, "to": row["name"], "quantity": row["quantity"]} for row in rows],
        "breakdown_title": "Vertex breakdown",
        "breakdown_note": "Click a row to focus the chart on it. Click again to clear.",
        "rows": rows,
        "table": [
            {"Vertex": row["name"], "Events": row["quantity"], "Share": _pct(row["quantity"], total)}
            for row in rows
        ],
        "value_key": "quantity",
    }


def _temporal_dashboard(engine, vertex, category, time_ms, times, label, when, tag) -> dict:
    series = []
    for item in times:
        if int(item) > int(time_ms):
            continue
        series.append({
            "name": label(item),
            "time": int(item),
            "quantity": int(engine.quantity_at(vertex, category, item) or 0),
        })
    total = sum(row["quantity"] for row in series)
    peak = max(series, key=lambda row: row["quantity"]) if series else None
    here = next((row["quantity"] for row in series if row["time"] == int(time_ms)), 0)
    previous = series[-2]["quantity"] if len(series) > 1 else None
    if previous is None:
        detail = f"{here:,} events reached {vertex} in {when} for {tag}."
    else:
        delta = here - previous
        detail = (
            f"Event count for {vertex} changed by {delta:+,} compared with {series[-2]['name']}."
        )
    return {
        "headline": f"{here:,} events in {when}",
        "detail": detail,
        "metrics": [
            ("Events in view", f"{total:,}"),
            ("Windows in view", f"{len(series):,}"),
            ("Peak window count", f"{peak['quantity']:,}" if peak else "0"),
        ],
        "chart": "line",
        "chart_title": "Event timeline",
        "chart_note": "Events",
        "caption": f"Events involving {vertex} in each window through {when}.",
        "series": series,
        "breakdown_title": "Window breakdown",
        "breakdown_note": "Click a window to mark it on the timeline. Click again to clear.",
        "rows": [{"name": row["name"], "quantity": row["quantity"], "share": _share(row["quantity"], total)} for row in series],
        "table": [{"Window": row["name"], "Events": row["quantity"]} for row in series],
        "value_key": "quantity",
        "links": [],
    }


def _flow_dashboard(engine, vertex, category, time_ms, when, tag) -> dict:
    operators = engine.list_operators()
    source = operators[0] if operators else vertex
    sink = operators[-1] if operators else vertex
    route = engine._route(source, sink)
    if vertex not in route:
        route = operators
    links = []
    hop_qty = []
    for left, right in zip(route, route[1:]):
        quantity = int(engine._edge_total(left, right, category, time_ms, time_ms) or 0)
        links.append({"from": left, "to": right, "quantity": quantity})
        hop_qty.append(quantity)
    through = min(hop_qty) if hop_qty else int(engine.quantity_at(vertex, category, time_ms) or 0)
    path_name = " → ".join(route) if route else vertex
    rows = [{"name": path_name, "quantity": through, "share": 1.0 if through else 0.0}]
    return {
        "headline": f"{through:,} events passed through {vertex}",
        "detail": f"The path was {path_name}, with {through:,} events.",
        "metrics": [
            ("Through vertex", f"{through:,}"),
            ("Distinct paths", "1" if route else "0"),
            ("Top path share", "100%" if through else "0%"),
        ],
        "chart": "sankey",
        "chart_title": "Path through vertex",
        "chart_note": f"{through:,} events",
        "caption": f"Paths with {vertex} as an intermediate vertex during {when}.",
        "left_label": "Upstream",
        "right_label": "Downstream",
        "links": links,
        "breakdown_title": "Path breakdown",
        "breakdown_note": "Click a row to focus the chart on it. Click again to clear.",
        "rows": rows,
        "table": [{"Path": path_name, "Events": through, "Share": "100%" if through else "0%"}],
        "value_key": "quantity",
        "focus": vertex,
    }


def _version_dashboard(engine, vertex, category, time_ms, times, label, when, tag) -> dict:
    compare_ms = previous_time(times, time_ms)
    if compare_ms is None:
        return {
            "headline": "Nothing to compare",
            "detail": f"This run has one window for {tag}, so there is nothing to compare.",
            "metrics": [("Net change", "0"), ("Vertices up", "0"), ("Vertices down", "0")],
            "chart": "bar",
            "chart_title": "Change by vertex",
            "chart_note": "Event count change",
            "caption": "Change needs two windows.",
            "rows": [],
            "table": [],
            "series": [],
            "links": [],
            "value_key": "change",
            "breakdown_title": "Vertex breakdown",
            "breakdown_note": "Click a vertex to highlight its bar. Click again to clear.",
        }
    before = label(compare_ms)
    neighbors = {}
    for src, qty in engine._incoming(vertex, category, time_ms):
        neighbors.setdefault(src, {"after": 0, "before": 0})
        neighbors[src]["after"] += int(qty)
    for src, qty in engine._incoming(vertex, category, compare_ms):
        neighbors.setdefault(src, {"after": 0, "before": 0})
        neighbors[src]["before"] += int(qty)
    for dst, qty in engine._outgoing(vertex, category, time_ms):
        neighbors.setdefault(dst, {"after": 0, "before": 0})
        neighbors[dst]["after"] += int(qty)
    for dst, qty in engine._outgoing(vertex, category, compare_ms):
        neighbors.setdefault(dst, {"after": 0, "before": 0})
        neighbors[dst]["before"] += int(qty)
    rows = _ranked([
        {
            "name": name,
            "change": values["after"] - values["before"],
            "quantity": values["after"] - values["before"],
            "before": values["before"],
            "after": values["after"],
        }
        for name, values in neighbors.items()
    ], key="change")
    net = sum(row["change"] for row in rows)
    up = sum(1 for row in rows if row["change"] > 0)
    down = sum(1 for row in rows if row["change"] < 0)
    top = rows[0] if rows else None
    if top:
        headline = f"{top['name']} had the largest change"
        detail = (
            f"Comparing {when} with {before} for vertices connected to {vertex}. "
            f"{top['name']} changed by {top['change']:+,} events."
        )
    else:
        headline = f"No neighbor change at {vertex}"
        detail = f"No linked vertices changed between {before} and {when}."
    return {
        "headline": headline,
        "detail": detail,
        "metrics": [
            ("Net change", f"{net:+,}"),
            ("Vertices up", f"{up:,}"),
            ("Vertices down", f"{down:,}"),
        ],
        "chart": "bar",
        "chart_title": "Change by vertex",
        "chart_note": "Event count change",
        "caption": f"Change in events between {vertex} and its neighbors: {when} minus {before}.",
        "series": [{"name": row["name"], "quantity": row["change"]} for row in rows],
        "breakdown_title": "Vertex breakdown",
        "breakdown_note": "Click a vertex to highlight its bar. Click again to clear.",
        "rows": rows,
        "table": [
            {"Vertex": row["name"], "Event count change": f"{row['change']:+,}"}
            for row in rows
        ],
        "value_key": "change",
        "links": [],
        "compare_ms": compare_ms,
    }


def _unit_note(edges, category: Optional[str]) -> str:
    tweets = sum(edge["quantity"] for edge in edges if edge.get("unit") == "tweets")
    first_events = next((edge for edge in edges if edge.get("unit") == "events"), None)
    event_count = first_events["quantity"] if first_events else 0
    if not tweets or not event_count or tweets == event_count:
        return ""
    if event_count > tweets:
        return (
            f"{tweets:,} tweets entered the map and became {event_count:,} hashtag events. "
            "One tweet can name more than one hashtag, so the event count can be higher."
        )
    tag = tag_phrase(category)
    return (
        f"The hops into the map count every tweet ({tweets:,}). "
        f"{tag} is {event_count:,} events on the later edges."
    )
