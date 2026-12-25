"""Pure display logic + figure builders extracted from the views (PR #20 review)."""

from datetime import date, timedelta
from decimal import Decimal

import pytest

from dashboard.data import (
    EXPERIMENTAL_CAVEAT,
    FAMILY_LABELS,
    FARE_TYPE_LABELS,
    MODELS_DIR,
    SpikeRow,
    drop_badge,
    kpi_strip_html,
    median_delta_line,
    pick_dep_default,
    pick_option_value,
    route_choice,
)
from dashboard.figures import forward_curve_figure, lead_curve_figure, spike_bar_figure

# --- constants (single source for view labels) ---


def test_label_maps() -> None:
    """Fare and coverage labels live in one place."""
    assert FARE_TYPE_LABELS["one_way"] == "One-way"
    assert FARE_TYPE_LABELS["round_trip"] == "Return trip"
    assert FAMILY_LABELS["full"] == "Full window (270d)"
    assert FAMILY_LABELS["w90"] == "~90 days"
    assert EXPERIMENTAL_CAVEAT.startswith("experimental estimate")
    assert MODELS_DIR == "storage/models"


# --- dropdown option building ---


def test_route_choice_groups_and_sorts() -> None:
    """Origins sorted by code, destinations by display name."""
    names = {
        "KUL": "Kuala Lumpur International Airport - KUL",
        "PEK": "Beijing Capital International Airport - PEK",
        "SIN": "Singapore Changi Airport - SIN",
    }
    pairs = [("SIN", "KUL"), ("SIN", "PEK")]
    choice = route_choice(pairs, names)
    assert choice["origin_options"] == {names["SIN"]: "SIN"}
    assert list(choice["destination_options"].values()) == ["PEK", "KUL"]  # by name


def test_pick_option_value() -> None:
    """Wanted internal value -> its option NAME; miss -> first; empty -> None."""
    options = {"One-way": "one_way", "Return trip": "round_trip"}
    assert pick_option_value(options, "round_trip") == "Return trip"
    assert pick_option_value(options, "missing") == "One-way"
    assert pick_option_value({}, None) is None


# --- deep-link date validation (memory #28: mo.ui.date bounds) ---


def test_pick_dep_default() -> None:
    """Deep link honored only inside route bounds; otherwise newest date."""
    lo, hi = date(2026, 12, 1), date(2026, 12, 31)
    assert pick_dep_default(lo, hi, date(2026, 12, 15)) == date(2026, 12, 15)
    assert pick_dep_default(lo, hi, date(2027, 6, 1)) == hi  # out of bounds
    assert pick_dep_default(lo, hi, None) == hi  # no deep link
    assert pick_dep_default(None, None, date(2026, 12, 15)) is None  # no data


# --- KPI badge / delta / stat strip ---


def test_drop_badge_branches() -> None:
    """None -> no badge; >=1% reads as percent; <1% reads as <1%."""
    assert drop_badge(None) is None
    label, kind = drop_badge(0.53)
    assert label == "🌧️ 53% chance a cheaper fare appears"
    assert kind == "warn"
    label, kind = drop_badge(0.005)
    assert label == "✅ <1% chance a cheaper fare appears"
    assert kind == "info"


def test_median_delta_line() -> None:
    """▲ higher / ▼ lower / flat, whole dollars."""
    assert "▲" in median_delta_line(Decimal("510.00"), Decimal("500.00"))
    assert "S$10 higher" in median_delta_line(Decimal("510.00"), Decimal("500.00"))
    assert "▼" in median_delta_line(Decimal("489.00"), Decimal("500.00"))
    assert "flat" in median_delta_line(Decimal("500.20"), Decimal("500.00"))


def test_kpi_strip_html() -> None:
    """The owned stat strip renders all four cells with display formatting."""
    html = kpi_strip_html(
        {
            "n_fares": 1234,
            "price_min": Decimal("110.00"),
            "price_median": Decimal("502.75"),
            "price_p75": Decimal("2217.00"),
        }
    )
    assert "1,234" in html
    assert "S$110" in html
    assert "S$503" in html  # median rounds
    assert "S$2217" in html  # prices keep the view's no-separator format


# --- figures (plotly is untyped — logic still tested here) ---

_CURVE = [
    (0, 100, 3, Decimal("394.00")),
    (1, 90, 3, Decimal("373.00")),
]

_PATH = [
    (date(2026, 12, 1), Decimal("110.00"), Decimal("110.00"), 72),
    (date(2026, 12, 4), Decimal("114.00"), Decimal("110.00"), 65),
]

_FC = [
    {"search_date": "2026-12-04", "horizon": 7, "predicted_min_fare": 87.18},
]


def test_lead_curve_figure() -> None:
    """X = bucket start days, y = median; indigo lines+markers."""
    fig = lead_curve_figure(_CURVE)
    trace = fig.data[0]
    assert list(trace.x) == [0, 7]
    assert list(trace.y) == [394.0, 373.0]
    assert trace.mode == "lines+markers"
    assert trace.line["color"] == "#6366fa"


def test_forward_curve_figure_with_forecast() -> None:
    """Day min + dot floor + dashed orange forecast + end annotations."""
    fig = forward_curve_figure(_PATH, _FC)
    assert len(fig.data) == 3
    assert fig.data[1].line["dash"] == "dot"
    assert fig.data[2].line["dash"] == "dash"
    assert list(fig.data[2].x) == [date(2026, 12, 4) + timedelta(days=7)]
    texts = [a.text for a in fig.layout.annotations]
    assert "day min" in texts and "floor" in texts and "forecast" in texts


def test_forward_curve_figure_without_forecast() -> None:
    """No models -> two traces, no forecast annotation."""
    fig = forward_curve_figure(_PATH, [])
    assert len(fig.data) == 2
    texts = [a.text for a in fig.layout.annotations]
    assert "forecast" not in texts


def test_spike_bar_figure() -> None:
    """Top rows by pct; crimson for flagged, gray for stable; NULL pct skipped."""

    def row(dest: str, pct: float | None, flagged: bool | None) -> SpikeRow:
        return SpikeRow(
            origin="SIN",
            destination=dest,
            dep_date=date(2026, 12, 8),
            current_median=Decimal("1424.00"),
            current_n_fares=30,
            baseline_median=Decimal("582.50"),
            baseline_n_fares=32508,
            pct_vs_baseline=pct,
            flagged=flagged,
        )

    alerts = [
        row("PEK", 183.0, True),
        row("KUL", 162.0, True),
        row("BKK", None, None),  # no baseline -> not chartable
        row("DPS", 10.0, False),
    ]
    fig = spike_bar_figure(alerts)
    ys = list(fig.data[0].y)
    assert ys == [183.0, 162.0, 10.0]
    assert list(fig.data[0].marker.color) == ["crimson", "crimson", "gray"]


def test_spike_bar_figure_empty() -> None:
    """No chartable rows -> empty figure, no crash."""
    fig = spike_bar_figure([])
    assert len(fig.data) == 1  # empty bar trace
    assert list(fig.data[0].x) == []


@pytest.mark.parametrize("builder", [lead_curve_figure, spike_bar_figure])
def test_figures_tolerate_empty(builder) -> None:
    builder([])  # must not raise
