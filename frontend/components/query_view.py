"""Sentences and highlight sets for the five temporal-attribution questions.

The page draws one pipeline. This module decides the sentence, which edges
light up, and the quantity printed on each node. Numbers come from QueryEngine.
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
        f"K1 → M1 counts every tweet ({tweets:,}). "
        f"{tag} is {event_count:,} events on the later edges."
    )
