"""VLDB temporal-attribution queries over a stored TIN graph.

The five questions start from an operator and a window, then follow the edges.
They read ``GET /runs/{runId}/graph`` (vertices, edges, states, interactions).
"""

from typing import Optional

import pandas as pd


_TYPE_ORDER = {"source": 0, "map": 1, "filter": 2, "window": 3, "sink": 4}


class QueryEngine:
    def __init__(self, graph: Optional[dict] = None):
        graph = graph or {}
        self.vertices = list(graph.get("vertices") or [])
        self.edges = list(graph.get("edges") or [])
        self.states = list(graph.get("states") or [])
        self.interactions = list(graph.get("interactions") or [])
        self.order = self._chain_order()

    def list_operators(self) -> list[str]:
        return list(self.order)

    def chain_label(self) -> str:
        return " → ".join(self.order)

    def _chain_order(self) -> list[str]:
        """Walk the stored edges from the first operator to the last.

        Type order alone would put two sources together, which is wrong once S1 sits
        between K1 and M1. The graph from GET /runs/{runId}/graph is the source of truth.
        """
        ids = [v.get("vertexId") for v in self.vertices if v.get("vertexId")]
        incoming = {vid: 0 for vid in ids}
        outgoing = {vid: [] for vid in ids}
        for edge in self.edges:
            src = edge.get("sourceVertex")
            tgt = edge.get("targetVertex")
            if src in outgoing and tgt in incoming and tgt not in outgoing[src]:
                outgoing[src].append(tgt)
                incoming[tgt] += 1

        def sort_key(vid: str):
            vertex = next((item for item in self.vertices if item.get("vertexId") == vid), {})
            return (_TYPE_ORDER.get(vertex.get("vertexType") or "", 99), vid)

        starts = sorted((vid for vid in ids if incoming[vid] == 0), key=sort_key)
        ordered = []
        seen = set()

        def walk(vid: str) -> None:
            if vid in seen:
                return
            seen.add(vid)
            ordered.append(vid)
            for nxt in sorted(outgoing.get(vid) or [], key=sort_key):
                walk(nxt)

        for start in starts:
            walk(start)
        for vid in sorted(ids, key=sort_key):
            walk(vid)
        return ordered

    def role(self, vertex: str) -> str:
        names = {
            "source": "Source",
            "map": "Map",
            "filter": "Filter",
            "window": "Window",
            "sink": "Sink",
        }
        for item in self.vertices:
            if item.get("vertexId") == vertex:
                return names.get(item.get("vertexType") or "", "Operator")
        return "Operator"

    def quantity_at(self, vertex: str, category: Optional[str], time_ms) -> int:
        """Quantity on a node at one window.

        A source, map, or window shows what it passed downstream.
        The sink shows what arrived.
        """
        outgoing = self._outgoing(vertex, category, time_ms)
        incoming = self._incoming(vertex, category, time_ms)
        if outgoing and vertex != self._sink_vertex():
            return int(sum(qty for _, qty in outgoing))
        if incoming:
            return int(sum(qty for _, qty in incoming))
        state = self._state_quantity(vertex, category, time_ms)
        return int(state or 0)

    def unit_between(self, source: str, target: str) -> str:
        """Tweets until the hashtag extractor. Events from the map onward."""
        if self.role(target) == "Map" or (
            self.role(source) == "Source" and self.role(target) == "Source"
        ):
            return "tweets"
        return "events"

    def chain_edges(self, category: Optional[str], time_ms, compare_ms=None, time_from=None) -> list[dict]:
        start = time_ms if time_from is None else time_from
        rows = []
        for left, right in zip(self.order, self.order[1:]):
            row = {
                "from": left,
                "to": right,
                "quantity": self._edge_total(left, right, category, start, time_ms),
                "unit": self.unit_between(left, right),
            }
            if compare_ms is not None:
                row["compare"] = self._edge_total(left, right, category, compare_ms, compare_ms)
            rows.append(row)
        return rows

    def default_category(self) -> Optional[str]:
        """Hashtag with the largest window quantity at its latest time."""
        window = self._window_vertex()
        best = None
        best_qty = -1
        for category in self.list_categories():
            times = self.list_times(category)
            if not times:
                continue
            quantity = self.quantity_at(window, category, times[-1])
            if quantity > best_qty:
                best = category
                best_qty = quantity
        return best

    def list_categories(self, run_id=None) -> list[str]:
        found = set()
        for row in self.states + self.interactions:
            category = row.get("category")
            if category:
                found.add(category)
        return sorted(found)

    def list_times(self, category: Optional[str] = None) -> list[int]:
        marks = set()
        for row in self.states:
            if category and row.get("category") not in (None, category):
                continue
            if row.get("timeEnd") is not None:
                marks.add(int(row["timeEnd"]))
        for row in self.interactions:
            if category and row.get("category") not in (None, category):
                continue
            if row.get("timestamp") is not None:
                marks.add(int(row["timestamp"]))
        return sorted(marks)

    def get_backward_query(self, category: str, time_ms, run_id=None):
        """Q1. At one window, which upstream operators fed the window operator."""
        if not self.order:
            return "No operator graph for this run."
        start = self._window_vertex()
        state_qty = self._state_quantity(start, category, time_ms)
        path = self._walk_backward(start, category, time_ms)
        if state_qty is None and not path:
            return f"No TIN rows for {category} at {time_ms}."
        incoming = [step for step in path if step["to_operator"] == start]
        total = state_qty if state_qty is not None else sum(step["quantity"] for step in incoming)
        weights = {
            step["from_operator"]: (step["quantity"] / total) if total else 0.0
            for step in incoming
        }
        return {
            "category": category,
            "time": int(time_ms),
            "start_vertex": start,
            "output_count": int(total or 0),
            "weights": weights,
            "path": path,
            "run_id": run_id,
        }

    def get_forward_query(self, source_id: str, category: Optional[str], time_ms, run_id=None):
        """Q2. Where did this operator's quantity go at one window, or across all windows."""
        if source_id not in self.order:
            return f"No operator '{source_id}'."
        path = self._walk_forward(source_id, category, time_ms)
        if not path:
            return f"No downstream quantity from {source_id}."
        return path

    def get_temporal_lineage(self, vertex: str, category: str, time_from=None, time_to=None, run_id=None):
        """Q3. Which upstream operators reached this vertex across a stretch of windows."""
        rows = []
        for time_ms in self.list_times(category):
            if time_from is not None and int(time_ms) < int(time_from):
                continue
            if time_to is not None and int(time_ms) > int(time_to):
                continue
            quantity = self._state_quantity(vertex, category, time_ms)
            incoming = self._incoming(vertex, category, time_ms)
            if quantity is None and not incoming:
                continue
            if quantity is None:
                quantity = sum(qty for _, qty in incoming)
            rows.append({
                "window_start": time_ms,
                "output_count": int(quantity),
                "upstream": ", ".join(f"{src}: {qty}" for src, qty in incoming) or "—",
            })
        if not rows:
            return f"No TIN rows for {vertex} / {category}."
        return pd.DataFrame(rows)

    def get_flow_lineage(
        self,
        source: str,
        via: str,
        sink: str,
        category: Optional[str] = None,
        time_from=None,
        time_to=None,
    ):
        """Q4. How much from source reached sink through via during the chosen windows."""
        route = self._route(source, sink)
        if via not in route:
            return f"{via} is not on the path from {source} to {sink}."
        rows = []
        for left, right in zip(route, route[1:]):
            quantity = self._edge_total(left, right, category, time_from, time_to)
            rows.append({
                "source_vertex": left,
                "target_vertex": right,
                "total_quantity": quantity,
            })
        if not rows:
            return "No edges on this path."
        frame = pd.DataFrame(rows)
        via_index = route.index(via)
        edge_index = via_index if via_index < len(frame) else len(frame) - 1
        return {"through": int(frame.iloc[edge_index]["total_quantity"]), "edges": frame}

    def get_versioning_query(self, vertex: str, category: str, time_1, time_2, run_id=None):
        """Q5. How the quantities arriving at one operator changed between two windows."""
        left = self._snapshot(vertex, category, time_1)
        right = self._snapshot(vertex, category, time_2)
        if left["quantity"] is None and right["quantity"] is None:
            return f"No TIN rows for {vertex} / {category} at the chosen windows."
        names = sorted(set(left["incoming"]) | set(right["incoming"]))
        q1 = left["quantity"] or 0
        q2 = right["quantity"] or 0
        rows = []
        for name in names:
            c1 = left["incoming"].get(name, 0)
            c2 = right["incoming"].get(name, 0)
            w1 = c1 / q1 if q1 else 0.0
            w2 = c2 / q2 if q2 else 0.0
            rows.append({
                "contributor": name,
                "Window 1 Weight": round(w1, 4),
                "Window 2 Weight": round(w2, 4),
                "Weight Diff": round(w2 - w1, 4),
                "Window 1 Count": c1,
                "Window 2 Count": c2,
            })
        return {
            "window_1": {"vertex": vertex, "time": int(time_1), "output_count": int(q1)},
            "window_2": {"vertex": vertex, "time": int(time_2), "output_count": int(q2)},
            "delta_count": int(q2) - int(q1),
            "comparison": pd.DataFrame(rows),
        }

    def _sink_vertex(self) -> str:
        for vertex in self.vertices:
            if vertex.get("vertexType") == "sink" and vertex.get("vertexId"):
                return vertex["vertexId"]
        return self.order[-1] if self.order else ""

    def _window_vertex(self) -> str:
        for vertex in self.vertices:
            if vertex.get("vertexType") == "window" and vertex.get("vertexId"):
                return vertex["vertexId"]
        return self.order[-1]

    def _walk_backward(self, start: str, category: str, time_ms) -> list[dict]:
        path = []
        seen = set()
        stack = [start]
        while stack:
            current = stack.pop(0)
            if current in seen:
                continue
            seen.add(current)
            for src, qty in self._incoming(current, category, time_ms):
                path.append({"to_operator": current, "from_operator": src, "quantity": int(qty)})
                stack.append(src)
        return path

    def _walk_forward(self, start: str, category: Optional[str], time_ms) -> list[dict]:
        path = []
        seen = set()
        stack = [start]
        while stack:
            current = stack.pop(0)
            if current in seen:
                continue
            seen.add(current)
            for dst, qty in self._outgoing(current, category, time_ms):
                path.append({"from_operator": current, "to_operator": dst, "quantity": int(qty)})
                stack.append(dst)
        return path

    def category_breakdown(self, vertex: str, time_ms, incoming: bool = True) -> list[tuple[str, int]]:
        """Hashtag totals on one operator at one window. Rows without a hashtag are left out."""
        grouped: dict[str, int] = {}
        for row in self.interactions:
            if incoming and row.get("targetVertex") != vertex:
                continue
            if not incoming and row.get("sourceVertex") != vertex:
                continue
            if not self._time_ok(row.get("timestamp"), time_ms, time_ms):
                continue
            category = row.get("category")
            if not category:
                continue
            grouped[category] = grouped.get(category, 0) + int(row.get("quantity") or 0)
        return sorted(grouped.items(), key=lambda item: (-item[1], item[0]))

    def _incoming(self, vertex: str, category: Optional[str], time_ms) -> list[tuple[str, int]]:
        grouped: dict[str, int] = {}
        for row in self.interactions:
            if row.get("targetVertex") != vertex:
                continue
            if not self._category_ok(row.get("category"), category):
                continue
            if not self._time_ok(row.get("timestamp"), time_ms, time_ms):
                continue
            src = row.get("sourceVertex")
            grouped[src] = grouped.get(src, 0) + int(row.get("quantity") or 0)
        return sorted(grouped.items())

    def _outgoing(self, vertex: str, category: Optional[str], time_ms) -> list[tuple[str, int]]:
        grouped: dict[str, int] = {}
        for row in self.interactions:
            if row.get("sourceVertex") != vertex:
                continue
            if not self._category_ok(row.get("category"), category):
                continue
            if not self._time_ok(row.get("timestamp"), time_ms, time_ms):
                continue
            dst = row.get("targetVertex")
            grouped[dst] = grouped.get(dst, 0) + int(row.get("quantity") or 0)
        return sorted(grouped.items())

    def _edge_total(self, source, target, category, time_from, time_to) -> int:
        total = 0
        for row in self.interactions:
            if row.get("sourceVertex") != source or row.get("targetVertex") != target:
                continue
            if not self._category_ok(row.get("category"), category):
                continue
            if not self._time_ok(row.get("timestamp"), time_from, time_to):
                continue
            total += int(row.get("quantity") or 0)
        return total

    def _state_quantity(self, vertex: str, category: Optional[str], time_ms) -> Optional[int]:
        matched = None
        for row in self.states:
            if row.get("vertexId") != vertex:
                continue
            if not self._category_ok(row.get("category"), category):
                continue
            if not self._time_ok(row.get("timeEnd"), time_ms, time_ms):
                continue
            matched = (matched or 0) + int(row.get("quantity") or 0)
        return matched

    def _snapshot(self, vertex: str, category: str, time_ms) -> dict:
        incoming = dict(self._incoming(vertex, category, time_ms))
        quantity = self._state_quantity(vertex, category, time_ms)
        if quantity is None:
            quantity = sum(incoming.values()) if incoming else None
        return {"quantity": quantity, "incoming": incoming}

    def _route(self, source: str, sink: str) -> list[str]:
        if source not in self.order or sink not in self.order:
            return []
        start = self.order.index(source)
        end = self.order.index(sink)
        if end < start:
            return []
        return self.order[start:end + 1]

    @staticmethod
    def _category_ok(row_category, wanted: Optional[str]) -> bool:
        if not wanted or not row_category:
            return True
        return row_category == wanted

    @staticmethod
    def _time_ok(value, time_from, time_to) -> bool:
        if time_from is None and time_to is None:
            return True
        if value is None:
            return False
        stamp = int(value)
        if time_from is not None and stamp < int(time_from):
            return False
        if time_to is not None and stamp > int(time_to):
            return False
        return True
