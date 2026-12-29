import pandas as pd
import plotly.express as px
import plotly.graph_objects as go


# ------------------------------------------------------------------
# Overview
# ------------------------------------------------------------------
def create_trending_hashtags_chart(top_df: pd.DataFrame) -> go.Figure:
    """
    Horizontal bar chart of top hashtags.
    Expects columns: category (or hashtag) and total_heat (or count).
    """
    df = top_df.copy()

    # Normalise column names
    if "hashtag" in df.columns and "category" not in df.columns:
        df = df.rename(columns={"hashtag": "category"})
    if "count" in df.columns and "total_heat" not in df.columns:
        df = df.rename(columns={"count": "total_heat"})

    fig = px.bar(
        df,
        x="total_heat",
        y="category",
        orientation="h",
        title="Most Discussed Hashtags (Across all windows)",
        color="total_heat",
        color_continuous_scale="Blues",
        text="total_heat",
        labels={"total_heat": "Total Count", "category": "Hashtag"},
    )
    fig.update_layout(
        yaxis={"categoryorder": "total ascending"},
        coloraxis_showscale=False,
        margin=dict(l=20, r=20, t=50, b=20),
        height=350,
    )
    fig.update_traces(textposition="outside")
    return fig


# ------------------------------------------------------------------
# Backward Query
# ------------------------------------------------------------------
def create_backward_bar_chart(
    attr_df: pd.DataFrame,
    output_id: str,
    x_title: str = "User",
    y_title: str = "Attribution Weight",
) -> go.Figure:
    """
    Vertical bar chart of contributor attribution weights for one output window.
    Expects columns: contributor, weight
    """
    df = attr_df.copy()
    fig = px.bar(
        df,
        x="contributor",
        y="weight",
        title=f"Contributor Weights · {output_id}",
        labels={"contributor": x_title, "weight": y_title},
        color="weight",
        color_continuous_scale="Teal",
        text=df["weight"].map(lambda x: f"{x:.1%}"),
    )
    fig.update_layout(
        coloraxis_showscale=False,
        margin=dict(l=20, r=20, t=50, b=20),
        height=320,
        xaxis_tickangle=-30,
    )
    fig.update_traces(textposition="outside")
    return fig


def create_attribution_donut_chart(
    attr_df: pd.DataFrame, title: str = "Attribution Weight Share"
) -> go.Figure:
    """
    Donut chart of contributor weight share.
    Expects columns: contributor, weight
    """
    df = attr_df.copy()
    fig = go.Figure(
        data=[
            go.Pie(
                labels=df["contributor"],
                values=df["weight"],
                hole=0.45,
                textinfo="label+percent",
                hovertemplate="%{label}<br>Weight: %{value:.1%}<extra></extra>",
            )
        ]
    )
    fig.update_layout(
        title=title,
        margin=dict(l=20, r=20, t=50, b=20),
        height=320,
        showlegend=True,
        legend=dict(orientation="h", yanchor="bottom", y=-0.15),
    )
    return fig


# ------------------------------------------------------------------
# Temporal Lineage
# ------------------------------------------------------------------
def create_temporal_trend_chart(
    tag_df: pd.DataFrame, selected_tag: str
) -> go.Figure:
    """
    Line chart of output_count over successive windows for one hashtag.
    Expects columns: window_start (or window_label), output_count
    """
    df = tag_df.copy()

    # Prefer human-readable label if present
    x_col = "window_label" if "window_label" in df.columns else "window_start"

    fig = px.line(
        df,
        x=x_col,
        y="output_count",
        markers=True,
        title=f"Temporal Trend · {selected_tag}",
        labels={x_col: "Time Window", "output_count": "Total Count"},
    )
    fig.update_traces(line=dict(width=3), marker=dict(size=9))
    fig.update_layout(
        margin=dict(l=20, r=20, t=50, b=20),
        height=360,
        xaxis_title="Time Window",
        yaxis_title="Output Count",
    )
    return fig


# ------------------------------------------------------------------
# Flow Lineage
# ------------------------------------------------------------------
def create_flow_network_chart(
    flow_df: pd.DataFrame, run_id: str = ""
) -> go.Figure:
    """
    Dot-to-dot (node-link) chart for flow lineage.
    Hover on a node shows summary data.
    """
    df = flow_df.copy()

    # Aggregate duplicates
    df = (
        df.groupby(["source_vertex", "target_vertex"], as_index=False)["total_quantity"]
        .sum()
    )

    if df.empty:
        fig = go.Figure()
        fig.update_layout(title="No flow data", height=300)
        return fig

    sources = df["source_vertex"].unique().tolist()
    targets = df["target_vertex"].unique().tolist()

    # Pre-calculate totals for hover
    source_totals = df.groupby("source_vertex")["total_quantity"].sum().to_dict()
    target_totals = df.groupby("target_vertex")["total_quantity"].sum().to_dict()

    # Position nodes
    node_x, node_y, node_text, node_color, node_hover = [], [], [], [], []

    # Users on the left
    for i, user in enumerate(sources):
        total = source_totals.get(user, 0)
        node_x.append(0)
        node_y.append(i)
        node_text.append(user)
        node_color.append("#8b5cf6")
        node_hover.append(
            f"<b>{user}</b><br>"
            f"Total contribution: {total:.0f}<br>"
            f"Type: Source User"
        )

    # Hashtags on the right
    y_scale = len(sources) / max(len(targets), 1)
    for i, tag in enumerate(targets):
        total = target_totals.get(tag, 0)
        node_x.append(1)
        node_y.append(i * y_scale)
        node_text.append(tag)
        node_color.append("#3b82f6")
        node_hover.append(
            f"<b>{tag}</b><br>"
            f"Total received: {total:.0f}<br>"
            f"Type: Hashtag"
        )

    # Edges
    edge_x, edge_y = [], []
    for _, row in df.iterrows():
        src = row["source_vertex"]
        tgt = row["target_vertex"]
        x0, y0 = 0, sources.index(src)
        x1 = 1
        y1 = targets.index(tgt) * y_scale
        edge_x.extend([x0, x1, None])
        edge_y.extend([y0, y1, None])

    fig = go.Figure()

    # Lines
    fig.add_trace(
        go.Scatter(
            x=edge_x,
            y=edge_y,
            mode="lines",
            line=dict(width=1.8, color="rgba(148, 163, 184, 0.55)"),
            hoverinfo="none",
            showlegend=False,
        )
    )

    # Nodes (with hover)
    fig.add_trace(
        go.Scatter(
            x=node_x,
            y=node_y,
            mode="markers+text",
            text=node_text,
            textposition=["middle right"] * len(sources) + ["middle left"] * len(targets),
            textfont=dict(size=12, color="#e2e8f0"),
            marker=dict(
                size=20,
                color=node_color,
                line=dict(width=2, color="white"),
            ),
            hovertext=node_hover,
            hoverinfo="text",
            showlegend=False,
        )
    )

    title = "Flow Lineage"
    if run_id:
        title = f"Flow Lineage · {run_id}"

    fig.update_layout(
        title=title,
        showlegend=False,
        hovermode="closest",
        xaxis=dict(showgrid=False, zeroline=False, showticklabels=False, range=[-0.2, 1.3]),
        yaxis=dict(showgrid=False, zeroline=False, showticklabels=False),
        margin=dict(l=10, r=10, t=50, b=10),
        height=420,
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    return fig


def _result_share(quantity: int, result: int, unit: str) -> str:
    """Share of the sink result. Only event edges use the same unit as the sink."""
    if unit != "events" or not result:
        return ""
    return f" · {round(100 * quantity / result)}%"


def create_query_pipeline(
    nodes: list[str],
    roles: dict,
    quantities: dict,
    edges: list[dict],
    selected: str,
    lit_nodes: set,
    lit_edges: set,
    compare: bool = False,
    result: int = 0,
    flow_to: str = "",
) -> go.Figure:
    """One horizontal operator chain. Pipes are the flow. Event pipes show their share of the sink."""
    fig = go.Figure()
    if not nodes:
        fig.update_layout(height=220)
        return fig

    pos = {name: index for index, name in enumerate(nodes)}
    max_qty = max([edge["quantity"] for edge in edges] or [1]) or 1
    for edge in edges:
        gap = 0.16
        x0 = pos[edge["from"]] + gap
        x1 = pos[edge["to"]] - gap
        pair = (edge["from"], edge["to"])
        lit = pair in lit_edges
        width = 18 if lit else 10
        color = "#7fd4cf" if lit else "#6b645c"
        if x1 > x0:
            fig.add_shape(
                type="line",
                x0=x0, x1=x1, y0=0, y1=0,
                layer="below",
                line=dict(color=color, width=width),
            )
            if flow_to == "source":
                tip, tail = x0, min(x0 + 0.14, x1)
            elif flow_to == "sink":
                tip, tail = x1, max(x1 - 0.14, x0)
            else:
                tip = tail = None
            if tip is not None:
                fig.add_annotation(
                    x=tip, y=0, ax=tail, ay=0,
                    xref="x", yref="y", axref="x", ayref="y",
                    showarrow=True,
                    arrowhead=3,
                    arrowsize=0.9,
                    arrowwidth=width,
                    arrowcolor=color,
                )
        unit = edge.get("unit") or ""
        share = _result_share(int(edge["quantity"]), result, unit)
        if compare and "compare" in edge:
            label = f"{edge['quantity']:,} → {edge['compare']:,} {unit}{share}".rstrip()
        else:
            label = f"{edge['quantity']:,} {unit}{share}".rstrip()
        fig.add_annotation(
            x=(x0 + x1) / 2,
            y=0.42,
            text=label,
            showarrow=False,
            font=dict(size=15, color="#f6f1ea"),
        )

    colors, lines, text_colors = [], [], []
    for name in nodes:
        if name == selected:
            colors.append("#0f6e6b")
            lines.append("#0f6e6b")
            text_colors.append("#ffffff")
        elif name in lit_nodes:
            colors.append("#e7f3f2")
            lines.append("#7fd4cf")
            text_colors.append("#1c1917")
        else:
            colors.append("#4a433c")
            lines.append("#d9d0c6")
            text_colors.append("#ffffff")

    fig.add_trace(go.Scatter(
        x=list(pos.values()),
        y=[0] * len(nodes),
        mode="markers+text",
        text=[f"{quantities.get(name, 0):,}" for name in nodes],
        textfont=dict(size=14, color=text_colors),
        textposition="middle center",
        marker=dict(size=62, color=colors, line=dict(width=2, color=lines)),
        customdata=nodes,
        hovertext=[f"{name} · {roles.get(name, '')} · {quantities.get(name, 0):,}" for name in nodes],
        hoverinfo="text",
        showlegend=False,
    ))
    fig.add_trace(go.Scatter(
        x=list(pos.values()),
        y=[-0.48] * len(nodes),
        mode="text",
        text=[f"<b>{name}</b><br><span style='color:#e7e2da'>{roles.get(name, '')}</span>" for name in nodes],
        textposition="middle center",
        hoverinfo="skip",
        showlegend=False,
    ))
    fig.update_layout(
        title=dict(text="Pipeline", font=dict(size=18, color="#f6f1ea"), x=0, xanchor="left"),
        height=340,
        showlegend=False,
        margin=dict(l=24, r=24, t=56, b=24),
        xaxis=dict(showgrid=False, zeroline=False, showticklabels=False, range=[-0.55, max(len(nodes) - 1, 1) + 0.55]),
        yaxis=dict(showgrid=False, zeroline=False, showticklabels=False, range=[-0.95, 0.85]),
        plot_bgcolor="#1c1917",
        paper_bgcolor="#1c1917",
        hovermode="closest",
    )
    return fig


def create_query_timeline(labels: list[str], values: list[int], selected_index: int) -> go.Figure:
    """Quantity of one node across windows. The selected window is the larger point."""
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=labels,
        y=values,
        mode="lines+markers+text",
        text=[f"{value:,}" for value in values],
        textposition="top center",
        textfont=dict(size=14, color="#f6f1ea"),
        line=dict(color="#7fd4cf", width=2.5),
        marker=dict(
            size=[12 if index == selected_index else 8 for index in range(len(values))],
            color="#7fd4cf",
            line=dict(width=0),
        ),
        hovertemplate="%{x}<br>%{y:,}<extra></extra>",
        cliponaxis=False,
        showlegend=False,
    ))
    low = min(values) if values else 0
    high = max(values) if values else 1
    span = max(high - low, 1)
    fig.update_layout(
        height=240,
        margin=dict(l=8, r=8, t=36, b=40),
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        xaxis=dict(
            title=None,
            type="category",
            tickmode="array",
            tickvals=labels,
            ticktext=labels,
            showgrid=False,
            tickfont=dict(color="#f6f1ea", size=14),
        ),
        yaxis=dict(
            title=None,
            range=[low - span * 0.35, high + span * 0.55],
            gridcolor="#4a433c",
            tickfont=dict(color="#f6f1ea", size=13),
        ),
    )
    return fig


def _dark_axes(fig: go.Figure, height: int = 280) -> go.Figure:
    fig.update_layout(
        height=height,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#f6f1ea", size=13),
        margin=dict(l=8, r=8, t=8, b=8),
        showlegend=True,
        legend=dict(orientation="h", y=1.12, font=dict(color="#f6f1ea")),
    )
    fig.update_xaxes(showgrid=False, automargin=True, tickfont=dict(color="#f6f1ea", size=14), title=None)
    fig.update_yaxes(gridcolor="#4a433c", automargin=True, tickfont=dict(color="#f6f1ea", size=14), title=None)
    return fig


def create_hop_bars(steps: list[dict], empty: str) -> go.Figure:
    """One bar per hop. Used for backward and forward, which walk opposite directions."""
    fig = go.Figure()
    if not steps:
        fig.update_layout(height=80, paper_bgcolor="rgba(0,0,0,0)", annotations=[
            dict(text=empty, showarrow=False, font=dict(color="#f6f1ea", size=14), xref="paper", yref="paper", x=0.5, y=0.5)
        ])
        return fig
    labels = [
        f"{step['from_operator']} → {step['to_operator']}"
        + (f"  {step['unit']}" if step.get("unit") else "")
        for step in steps
    ]
    values = [int(step["quantity"]) for step in steps]
    fig.add_trace(go.Bar(
        y=labels,
        x=values,
        orientation="h",
        marker_color="#7fd4cf",
        text=[f"{value:,}" for value in values],
        textposition="outside",
        textfont=dict(color="#f6f1ea", size=13),
        hovertemplate="%{y}<br>%{x:,}<extra></extra>",
        showlegend=False,
    ))
    fig = _dark_axes(fig, height=max(180, 64 * len(steps)))
    fig.update_layout(showlegend=False, margin=dict(l=8, r=48, t=12, b=12))
    fig.update_xaxes(range=[0, max(values) * 1.35])
    return fig


def create_share_pie(pairs: list[tuple], title: str, selected: str = "") -> go.Figure:
    """One pie. Each slice is a hashtag's share of the result."""
    palette = [
        "#0f766e", "#b45309", "#0369a1", "#7c3aed", "#be123c",
        "#15803d", "#a16207", "#4338ca", "#0e7490", "#c2410c",
        "#4d7c0f", "#9f1239", "#1d4ed8", "#6d28d9", "#047857",
        "#92400e", "#075985", "#5b21b6", "#9a3412", "#3f6212",
    ]
    fig = go.Figure()
    labels = [f"#{name}" for name, _qty in pairs]
    values = [int(qty) for _name, qty in pairs]
    pull = [0.08 if selected and name == selected else 0 for name, _qty in pairs]
    colors = [palette[index % len(palette)] for index in range(len(pairs))]
    if pairs:
        fig.add_trace(go.Pie(
            labels=labels,
            values=values,
            sort=False,
            direction="clockwise",
            pull=pull,
            marker=dict(colors=colors, line=dict(color="#1c1917", width=2)),
            textinfo="percent",
            textfont=dict(color="#f6f1ea", size=13),
            hovertemplate="%{label}<br>%{value:,} events<br>%{percent}<extra></extra>",
        ))
    fig.update_layout(
        title=dict(text=title, font=dict(size=18, color="#f6f1ea"), x=0, xanchor="left"),
        height=420,
        paper_bgcolor="#1c1917",
        plot_bgcolor="#1c1917",
        font=dict(color="#f6f1ea", size=13),
        margin=dict(l=16, r=16, t=52, b=16),
        legend=dict(font=dict(color="#f6f1ea", size=12)),
        showlegend=True,
    )
    return fig


def create_flow_sankey(edges: list[dict]) -> go.Figure:
    """Quantity moving along the whole chain."""
    nodes = []
    for edge in edges:
        for name in (edge["from"], edge["to"]):
            if name not in nodes:
                nodes.append(name)
    index = {name: pos for pos, name in enumerate(nodes)}
    fig = go.Figure(go.Sankey(
        arrangement="snap",
        node=dict(
            label=nodes,
            color=["#134e4a"] * len(nodes),
            line=dict(color="#f6f1ea", width=1),
            pad=28,
            thickness=16,
        ),
        link=dict(
            source=[index[edge["from"]] for edge in edges],
            target=[index[edge["to"]] for edge in edges],
            value=[max(int(edge["quantity"]), 0) for edge in edges],
            color="rgba(232, 196, 122, 0.85)",
        ),
    ))
    fig.update_layout(
        height=260,
        font=dict(color="#f6f1ea", size=14),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=8, r=8, t=8, b=8),
    )
    return fig


def create_version_bars(edges: list[dict], first: str, second: str) -> go.Figure:
    """Two bars per hop: the first window and the window it is compared with."""
    labels = [f"{edge['from']} → {edge['to']}" for edge in edges]
    before = [int(edge["quantity"]) for edge in edges]
    after = [int(edge.get("compare") or 0) for edge in edges]
    fig = go.Figure()
    fig.add_trace(go.Bar(
        name=first, x=labels, y=before, marker_color="#7fd4cf",
        text=[f"{value:,}" for value in before], textposition="outside",
        textfont=dict(color="#f6f1ea"),
    ))
    fig.add_trace(go.Bar(
        name=second, x=labels, y=after, marker_color="#e7c07b",
        text=[f"{value:,}" for value in after], textposition="outside",
        textfont=dict(color="#f6f1ea"),
    ))
    top = max(before + after + [1])
    fig = _dark_axes(fig, height=320)
    fig.update_layout(barmode="group", margin=dict(l=12, r=16, t=40, b=72))
    fig.update_xaxes(tickangle=-25)
    fig.update_yaxes(range=[0, top * 1.35])
    return fig


def create_operator_path_chart(edges_df: pd.DataFrame, via: str = "") -> go.Figure:
    """Horizontal operator path. Edge labels are the quantities carried."""
    nodes = []
    for _, row in edges_df.iterrows():
        for name in (row["source_vertex"], row["target_vertex"]):
            if name not in nodes:
                nodes.append(name)
    if not nodes:
        fig = go.Figure()
        fig.update_layout(title="No path", height=280)
        return fig

    pos = {name: index for index, name in enumerate(nodes)}
    fig = go.Figure()
    for _, row in edges_df.iterrows():
        x0 = pos[row["source_vertex"]]
        x1 = pos[row["target_vertex"]]
        quantity = int(row["total_quantity"])
        fig.add_trace(
            go.Scatter(
                x=[x0, x1],
                y=[0, 0],
                mode="lines",
                line=dict(width=3, color="#94a3b8"),
                hoverinfo="text",
                hovertext=f"{row['source_vertex']} → {row['target_vertex']}: {quantity}",
                showlegend=False,
            )
        )
        fig.add_annotation(
            x=(x0 + x1) / 2,
            y=0.22,
            text=str(quantity),
            showarrow=False,
            font=dict(color="#e2e8f0", size=13),
        )
    fig.add_trace(
        go.Scatter(
            x=list(pos.values()),
            y=[0] * len(nodes),
            mode="markers+text",
            text=nodes,
            textposition="bottom center",
            textfont=dict(size=13, color="#e2e8f0"),
            marker=dict(
                size=32,
                color=["#ffe566" if name == via else "#3b82f6" for name in nodes],
                line=dict(width=2, color="white"),
            ),
            hoverinfo="skip",
            showlegend=False,
        )
    )
    fig.update_layout(
        title="Operator path",
        height=280,
        showlegend=False,
        margin=dict(l=20, r=20, t=50, b=40),
        xaxis=dict(
            showgrid=False,
            zeroline=False,
            showticklabels=False,
            range=[-0.45, max(len(nodes) - 1, 1) + 0.45],
        ),
        yaxis=dict(showgrid=False, zeroline=False, showticklabels=False, range=[-0.7, 0.7]),
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    return fig


def create_tin_network_chart(
    vertices: list,
    edges: list,
    run_id: str = "",
    highlighted: set | None = None,
    highlighted_edges: set | None = None,
) -> go.Figure:
    """
    Draw the TIN operator graph (vertices + edges).

    vertices: list of dicts with vertexId, vertexType, description
    edges: list of dicts with sourceVertex, targetVertex
    highlighted: optional set of vertexIds to emphasize
    """
    if not vertices:
        fig = go.Figure()
        fig.update_layout(title="No vertices", height=300)
        return fig

    highlighted = highlighted or set()
    highlighted_edges = highlighted_edges or set()

    type_order = {"source": 0, "map": 1, "filter": 2, "window": 3, "sink": 4}
    type_colors = {
        "source": "#ff7f0e",
        "map": "#1f77b4",
        "filter": "#2ca02c",
        "window": "#d62728",
        "sink": "#9467bd",
    }

    # Sort vertices by pipeline order, then by id
    vertices_sorted = sorted(
        vertices,
        key=lambda v: (
            type_order.get(v.get("vertexType", ""), 99),
            v.get("vertexId", ""),
        ),
    )

    # Horizontal layout by type order
    x_spacing = 1.0
    positions = {}
    type_y_idx = {t: 0 for t in type_order}
    for v in vertices_sorted:
        vid = v.get("vertexId")
        vtype = v.get("vertexType", "unknown")
        x = type_order.get(vtype, 5) * x_spacing
        y = type_y_idx.get(vtype, 0)
        positions[vid] = (x, y)
        type_y_idx[vtype] = type_y_idx.get(vtype, 0) + 1

    # Build edges
    edge_x, edge_y = [], []
    lit_edge_x, lit_edge_y = [], []

    for edge in edges:
        src = edge.get("sourceVertex")
        tgt = edge.get("targetVertex")
        if src not in positions or tgt not in positions:
            continue
        x0, y0 = positions[src]
        x1, y1 = positions[tgt]
        edge_key = (src, tgt)
        if edge_key in highlighted_edges or (highlighted and (src in highlighted or tgt in highlighted)):
            lit_edge_x.extend([x0, x1, None])
            lit_edge_y.extend([y0, y1, None])
        else:
            edge_x.extend([x0, x1, None])
            edge_y.extend([y0, y1, None])

    fig = go.Figure()

    # Dim edges
    if edge_x:
        fig.add_trace(
            go.Scatter(
                x=edge_x,
                y=edge_y,
                mode="lines",
                line=dict(width=1.5, color="rgba(100,116,139,0.28)"),
                hoverinfo="none",
                showlegend=False,
            )
        )

    # Highlighted edges
    if lit_edge_x:
        fig.add_trace(
            go.Scatter(
                x=lit_edge_x,
                y=lit_edge_y,
                mode="lines",
                line=dict(width=2.5, color="#ffe566"),
                hoverinfo="none",
                showlegend=False,
            )
        )

    # Nodes
    node_x, node_y, node_text, node_color, node_hover = [], [], [], [], []
    node_size, node_line_color, node_line_width = [], [], []

    for v in vertices_sorted:
        vid = v.get("vertexId", "")
        vtype = v.get("vertexType", "unknown")
        desc = v.get("description", "")
        x, y = positions.get(vid, (0, 0))

        is_lit = vid in highlighted
        base_color = type_colors.get(vtype, "#64748b")

        node_x.append(x)
        node_y.append(y)
        node_text.append(vid)
        node_color.append(base_color)
        node_size.append(28 if is_lit else 22)
        node_line_color.append("#ffe566" if is_lit else "white")
        node_line_width.append(3 if is_lit else 1.5)

        hover = f"<b>{vid}</b><br>Type: {vtype}"
        if desc:
            hover += f"<br>{desc}"
        node_hover.append(hover)

    fig.add_trace(
        go.Scatter(
            x=node_x,
            y=node_y,
            mode="markers+text",
            text=node_text,
            textposition="bottom center",
            textfont=dict(size=11, color="#e2e8f0"),
            marker=dict(
                size=node_size,
                color=node_color,
                line=dict(width=node_line_width, color=node_line_color),
                opacity=1.0,
            ),
            hovertext=node_hover,
            hoverinfo="text",
            showlegend=False,
        )
    )

    title = "TIN Graph"
    if run_id:
        title = f"TIN Graph · {run_id}"

    fig.update_layout(
        title=title,
        showlegend=False,
        hovermode="closest",
        xaxis=dict(showgrid=False, zeroline=False, showticklabels=False),
        yaxis=dict(showgrid=False, zeroline=False, showticklabels=False),
        margin=dict(l=40, r=40, t=50, b=40),
        height=420,
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    return fig


# ------------------------------------------------------------------
# Versioning / Window Comparison
# ------------------------------------------------------------------
def create_version_comparison_chart(
    comp_df: pd.DataFrame, win1_id: str, win2_id: str
) -> go.Figure:
    """
    Grouped bar chart comparing contributor weights between two windows.
    Expects columns: contributor, Window 1 Weight, Window 2 Weight
    """
    df = comp_df.copy()

    # Melt to long form for grouped bars
    melted = df.melt(
        id_vars="contributor",
        value_vars=["Window 1 Weight", "Window 2 Weight"],
        var_name="Window",
        value_name="Weight",
    )

    # Friendlier legend labels
    melted["Window"] = melted["Window"].replace({
        "Window 1 Weight": f"Window 1 ({win1_id})",
        "Window 2 Weight": f"Window 2 ({win2_id})",
    })

    fig = px.bar(
        melted,
        x="contributor",
        y="Weight",
        color="Window",
        barmode="group",
        title="Contributor Weight Comparison",
        labels={"contributor": "User", "Weight": "Attribution Weight"},
        color_discrete_sequence=["#636EFA", "#EF553B"],
    )
    fig.update_layout(
        margin=dict(l=20, r=20, t=50, b=20),
        height=360,
        xaxis_tickangle=-30,
        legend=dict(orientation="h", yanchor="bottom", y=-0.25),
    )
    return fig


def query_sankey_spec(links: list[dict], highlight: str | None = None) -> dict:
    """Sankey of operator hops. Uses the app theme; no custom palette."""
    nodes = []
    for link in links:
        for name in (link["from"], link["to"]):
            if name not in nodes:
                nodes.append(name)
    series_links = []
    for link in links:
        quantity = max(int(link.get("quantity") or 0), 0)
        series_links.append(
            {"source": link["from"], "target": link["to"], "value": quantity or 1}
        )
    return {
        "tooltip": {"trigger": "item"},
        "series": [{
            "type": "sankey",
            "emphasis": {"focus": "adjacency"},
            "nodeAlign": "justify",
            "data": [{"name": name} for name in nodes],
            "links": series_links,
            "lineStyle": {"curveness": 0.5},
            "label": {"fontSize": 13},
        }],
    }


def query_line_spec(series: list[dict], highlight: str | None = None) -> dict:
    frame = pd.DataFrame({
        "Window": [row["name"] for row in series],
        "Events": [int(row["quantity"]) for row in series],
    })
    line = {"type": "line", "encode": {"x": "Window", "y": "Events"}, "smooth": False}
    if highlight:
        match = next((row for row in series if row["name"] == highlight), None)
        if match:
            line["markPoint"] = {
                "data": [{
                    "name": highlight,
                    "coord": [highlight, int(match["quantity"])],
                    "value": int(match["quantity"]),
                }],
            }
            line["markLine"] = {
                "symbol": "none",
                "data": [{"xAxis": highlight}],
                "label": {"formatter": highlight},
            }
    return {
        "tooltip": {"trigger": "axis"},
        "dataset": {"source": frame},
        "xAxis": {"type": "category"},
        "yAxis": {"type": "value", "minInterval": 1},
        "series": [line],
    }


def tin_network_node_ids(vertices: list, ordered_ids: list[str]) -> list[str]:
    """Node order drawn on the graph: stored chain first, then any leftover ids."""
    by_id = {vertex.get("vertexId"): vertex for vertex in vertices if vertex.get("vertexId")}
    ids = [vid for vid in ordered_ids if vid in by_id]
    for vid in by_id:
        if vid not in ids:
            ids.append(vid)
    return ids


def tin_network_links(vertices: list, edges: list) -> list:
    """Edges whose both ends are present on the graph."""
    by_id = {vertex.get("vertexId") for vertex in vertices if vertex.get("vertexId")}
    return [
        edge
        for edge in edges
        if edge.get("sourceVertex") in by_id and edge.get("targetVertex") in by_id
    ]


_COLUMN_ORDER = ("feed", "source", "map", "filter", "window", "sink")
_PREFIX_COLUMN = {"K": "feed", "S": "source", "M": "map", "F": "filter", "W": "window"}


def _vertex_column(vertex: dict) -> str:
    """Column for one stored vertex: K, S, M, W, or Sink."""
    kind = vertex.get("vertexType") or ""
    if kind in _COLUMN_ORDER:
        return kind
    vid = str(vertex.get("vertexId") or "")
    if vid.startswith("Sink"):
        return "sink"
    return _PREFIX_COLUMN.get(vid[:1], "source")


def _column_positions(vertices: list, ids: list[str]) -> dict[str, tuple[float, float]]:
    """Place each operator letter in its own column, stacked when a letter has two feeds."""
    by_id = {vertex.get("vertexId"): vertex for vertex in vertices if vertex.get("vertexId")}
    columns: list[list[str]] = []
    placed = set()
    for column in _COLUMN_ORDER:
        members = sorted(
            (vid for vid in ids if vid in by_id and _vertex_column(by_id[vid]) == column),
        )
        if members:
            columns.append(members)
            placed.update(members)
    leftover = [vid for vid in ids if vid not in placed]
    if leftover:
        columns.append(leftover)

    x_left, x_right = 70.0, 590.0
    y_mid, y_gap = 140.0, 100.0
    col_count = max(len(columns), 1)
    positions: dict[str, tuple[float, float]] = {}
    for col_index, members in enumerate(columns):
        x = x_left if col_count == 1 else x_left + col_index * ((x_right - x_left) / (col_count - 1))
        row_count = len(members)
        for row, vid in enumerate(members):
            y = y_mid if row_count == 1 else y_mid + (row - (row_count - 1) / 2) * y_gap
            positions[vid] = (x, y)
    return positions


def tin_network_spec(
    vertices: list,
    edges: list,
    ordered_ids: list[str],
    highlighted: set | None = None,
    highlighted_edges: set | None = None,
) -> dict:
    """Directed operator graph. Each letter sits in its own column."""
    highlighted = highlighted or set()
    highlighted_edges = highlighted_edges or set()
    by_id = {vertex.get("vertexId"): vertex for vertex in vertices if vertex.get("vertexId")}
    ids = tin_network_node_ids(vertices, ordered_ids)
    positions = _column_positions(vertices, ids)

    nodes = []
    for vid in ids:
        vertex = by_id[vid]
        lit = vid in highlighted
        x, y = positions.get(vid, (70.0, 140.0))
        nodes.append({
            "name": vid,
            "x": x,
            "y": y,
            "fixed": True,
            "symbolSize": 62 if lit else 54,
            "value": vertex.get("vertexType") or "",
            "itemStyle": {
                "color": "#0f6e6b" if lit else "#1a1f27",
                "borderColor": "#3d9b97" if lit else "#9aa3ad",
                "borderWidth": 3 if lit else 1.5,
            },
            "label": {"color": "#f6f1ea", "fontSize": 14, "fontWeight": 600},
        })

    links = []
    for edge in tin_network_links(vertices, edges):
        src = edge.get("sourceVertex")
        tgt = edge.get("targetVertex")
        lit = (src, tgt) in highlighted_edges
        links.append({
            "source": src,
            "target": tgt,
            "lineStyle": {
                "color": "#3d9b97" if lit else "#64748b",
                "width": 3 if lit else 1.6,
                "curveness": 0,
            },
        })

    return {
        "tooltip": {"trigger": "item"},
        "series": [{
            "type": "graph",
            "layout": "none",
            "roam": False,
            "selectedMode": "single",
            "symbol": "circle",
            "edgeSymbol": ["none", "arrow"],
            "edgeSymbolSize": 12,
            "label": {"show": True, "position": "inside"},
            "emphasis": {"focus": "adjacency"},
            "data": nodes,
            "links": links,
            "lineStyle": {"color": "#64748b", "width": 1.6},
        }],
    }


def query_bar_spec(series: list[dict], highlight: str | None = None) -> dict:
    frame = pd.DataFrame({
        "Vertex": [row["name"] for row in series],
        "Change": [int(row["quantity"]) for row in series],
    })
    bar = {"type": "bar", "encode": {"x": "Vertex", "y": "Change"}}
    spec = {
        "tooltip": {"trigger": "axis"},
        "dataset": {"source": frame},
        "xAxis": {"type": "category"},
        "yAxis": {"type": "value"},
        "series": [bar],
    }
    if highlight:
        spec["series"] = [{
            "type": "bar",
            "data": [
                {
                    "value": int(row["quantity"]),
                    "itemStyle": {"opacity": 1 if row["name"] == highlight else 0.22},
                }
                for row in series
            ],
        }]
        spec["xAxis"] = {"type": "category", "data": [row["name"] for row in series]}
        spec.pop("dataset", None)
    return spec