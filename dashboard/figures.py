"""Figure builders for the dashboard views: pure plotly construction.

Extracted from render cells (PR #20 review: logic out of views, tested here).
plotly ships no py.typed, so this module runs under reduced pyright rules —
inputs and outputs stay annotated, and every builder has a pytest counterpart.
"""

# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownParameterType=false
# pyright: reportUnknownArgumentType=false, reportMissingTypeStubs=false

from datetime import date, timedelta
from typing import Any

import plotly.graph_objects as go

from dashboard.data import ForwardRow, LeadCurveRow, SpikeRow

_INDIGO = "#6366fa"
_TEAL = "#2a9d8f"
_ORANGE = "#ff7f0e"


def lead_curve_figure(curve: list[LeadCurveRow]) -> go.Figure:
    """When-to-book U-curve: median fare by lead bucket (bucket = 7-day band)."""
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=[r[0] * 7 for r in curve],
            y=[float(r[3]) for r in curve],
            mode="lines+markers",
            name="median fare",
            line={"color": _INDIGO},
            marker={"color": _INDIGO},
            customdata=[(r[1], r[2]) for r in curve],
            hovertemplate=(
                "Lead %{x}d — S$%{y:.0f}"
                "<br>(%{customdata[0]} fares, %{customdata[1]} runs)"
                "<extra>median</extra>"
            ),
        )
    )
    fig.update_layout(
        xaxis_title="Days before departure (bucket start)",
        yaxis_title="Median fare (SGD)",
        showlegend=False,
        height=420,
    )
    return fig


def forward_curve_figure(
    path: list[ForwardRow],
    forecast_rows: list[dict[str, Any]],
) -> go.Figure:
    """Fare path for one departure date: day min, running floor, forecast."""
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=[r[0] for r in path],
            y=[float(r[1]) for r in path],
            mode="lines+markers",
            name="day min fare",
            line={"color": _INDIGO},
            marker={"color": _INDIGO},
            hovertemplate="%{x} · S$%{y:.0f}<extra>day min</extra>",
        )
    )
    fig.add_trace(
        go.Scatter(
            x=[r[0] for r in path],
            y=[float(r[2]) for r in path],
            mode="lines",
            name="cheapest so far (floor)",
            line={"dash": "dot", "color": _TEAL},
            hovertemplate="%{x} · S$%{y:.0f}<extra>floor</extra>",
        )
    )
    if forecast_rows:
        fig.add_trace(
            go.Scatter(
                x=[
                    date.fromisoformat(r["search_date"]) + timedelta(days=r["horizon"])
                    for r in forecast_rows
                ],
                y=[r["predicted_min_fare"] for r in forecast_rows],
                mode="markers+lines",
                name="forecast (h=7/14/30)",
                line={"dash": "dash", "color": _ORANGE},
                marker={"color": _ORANGE},
                hovertemplate=" +%{customdata}d · S$%{y:.0f}<extra>forecast</extra>",
                customdata=[r["horizon"] for r in forecast_rows],
            )
        )
    fig.update_layout(
        xaxis_title="Search date",
        yaxis_title="Fare (SGD)",
        showlegend=False,
        height=420,
    )
    for y_val, label, color in (
        (float(path[-1][1]), "day min", _INDIGO),
        (float(path[-1][2]), "floor", _TEAL),
    ):
        fig.add_annotation(
            x=path[-1][0],
            y=y_val,
            text=label,
            font={"color": color, "size": 11},
            showarrow=False,
            xanchor="left",
            xshift=4,
        )
    if forecast_rows:
        fig.add_annotation(
            x=date.fromisoformat(forecast_rows[-1]["search_date"])
            + timedelta(days=forecast_rows[-1]["horizon"]),
            y=forecast_rows[-1]["predicted_min_fare"],
            text="forecast",
            font={"color": _ORANGE, "size": 11},
            showarrow=False,
            xanchor="left",
            xshift=4,
        )
    return fig


def spike_bar_figure(alerts: list[SpikeRow]) -> go.Figure:
    """Top spike rows by % above baseline; crimson flagged, gray stable."""
    top = [r for r in alerts if r.pct_vs_baseline is not None][:10]
    fig = go.Figure(
        go.Bar(
            x=[f"SIN→{r.destination} · {r.dep_date}" for r in top],
            y=[float(r.pct_vs_baseline or 0.0) for r in top],
            marker_color=["crimson" if r.flagged else "gray" for r in top],
            hovertemplate=(
                "%{x}<br>current S$%{customdata[0]:.0f} vs baseline "
                "S$%{customdata[1]:.0f}<extra></extra>"
            ),
            customdata=[
                (float(r.current_median), float(r.baseline_median or 0.0)) for r in top
            ],
        )
    )
    fig.update_layout(
        xaxis_title="Trip",
        yaxis_title="% above baseline",
        height=420,
    )
    return fig
