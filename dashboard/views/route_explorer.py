"""Route explorer: U-curve + forward curve for one route (gold-fed)."""

import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium", html_head_file="../assets/head.html")


@app.cell
def _():
    import sys
    from datetime import date
    from pathlib import Path

    import marimo as mo

    from dashboard import figures
    from forecasting.predict import forecast_for_date

    try:
        import dashboard.data as data
    except ImportError:  # marimo kernel: ensure repo root is importable
        sys.path.insert(0, str(Path.cwd()))
        import dashboard.data as data

    def as_date(v):
        """Normalize mo.ui.date values (str ISO or date) to datetime.date."""
        return v if isinstance(v, date) else date.fromisoformat(str(v))

    return Path, as_date, data, date, figures, forecast_for_date, mo, sys


@app.cell
def _(mo):
    mo.Html(
        '<p style="font-size:14px;margin:0 0 -8px;">'
        '<a href="/?file=home.py" style="color:#6366fa;display:inline-block;padding:12px 4px;line-height:20px;">❮ Home</a>'
        " &nbsp;·&nbsp; <strong>Route explorer</strong>"
        ' &nbsp;·&nbsp; <a href="/?file=spike_board.py" style="color:#6366fa;display:inline-block;padding:12px 4px;line-height:20px;">Spike board</a></p>'
    )
    return ()


@app.cell
def _(data):
    con = data.make_connection()
    url = data.gold_url()
    return con, url


@app.cell
def _(mo):
    qp = mo.query_params()
    return (qp,)


@app.cell
def _(con, data, mo, qp, url):
    try:
        _pairs = data.list_routes(con, url)
    except Exception:  # R2 unreachable — keep the frame; the callout below explains
        _pairs = []
    _choice = data.route_choice(_pairs, data.airport_names())
    origin = mo.ui.dropdown(
        options=_choice["origin_options"],
        label="Departure",
        value=data.pick_option_value(
            _choice["origin_options"],
            qp.get("from") or data.DEFAULT_ORIGIN,
        ),
        on_change=lambda v: qp.set("from", v),
    )
    destination = mo.ui.dropdown(
        options=_choice["destination_options"],
        label="Destination",
        value=data.pick_option_value(
            _choice["destination_options"],
            qp.get("to") or data.DEFAULT_DESTINATION,
        ),
        searchable=True,
        on_change=lambda v: qp.set("to", v),
    )
    return destination, origin


@app.cell
def _(destination, origin):
    route = (origin.value, destination.value)
    return (route,)


@app.cell
def _(con, data, url):
    try:
        fresh = data.data_freshness(con, url)
    except Exception:  # header degrades; the failure callout below explains
        fresh = None
    return (fresh,)


@app.cell
def _(con, data, route, url):
    import contextlib

    opts = {"fare_types": [], "families": [], "dep_min": None, "dep_max": None}
    if all(route):
        # keep the controls alive when the archive is unreachable; callout below explains
        with contextlib.suppress(Exception):
            opts = data.route_options(con, url, *route)
    return (opts,)


@app.cell
def _(data, mo, opts, qp):
    _fare_opts = {data.FARE_TYPE_LABELS[f]: f for f in opts["fare_types"]}
    _fam_opts = {data.FAMILY_LABELS[f]: f for f in opts["families"]}
    fare_type = mo.ui.dropdown(
        options=_fare_opts,
        label="Fare type",
        value=data.pick_option_value(_fare_opts, qp.get("fare")),
        on_change=lambda v: qp.set("fare", v),
    )
    family = mo.ui.dropdown(
        options=_fam_opts,
        label="Data coverage",
        value=data.pick_option_value(_fam_opts, qp.get("family")),
        on_change=lambda v: qp.set("family", v),
    )
    return family, fare_type


@app.cell
def _(as_date, data, mo, opts, qp):
    try:
        _qp_dep = as_date(qp.get("dep"))
    except ValueError:
        _qp_dep = None  # garbage deep link -> newest date
    dep_date = mo.ui.date(
        label="Departure date",
        start=opts["dep_min"],
        stop=opts["dep_max"],
        value=data.pick_dep_default(opts["dep_min"], opts["dep_max"], _qp_dep),
        on_change=lambda v: qp.set("dep", str(v)),
    )
    return (dep_date,)


@app.cell
def _(fresh, mo, route):
    hdr_o, hdr_d = route
    _prov = (
        f"*data as of {fresh['latest']} · {fresh['n_cells']:,} prices collected*"
        if fresh
        else ""
    )
    _title = (
        f"✈️ Route explorer — {hdr_o} → {hdr_d}" if all(route) else "✈️ Route explorer"
    )
    explainer = mo.accordion(
        {
            "❓ New here? Click to see how to use this page": mo.md(
                """
1. **Pick where you're going** — choose your departure and destination airports.
2. **Pick your travel date** — use the calendar under the selectors.
3. **Look at the price cards** — they show what tickets cost today for that trip.
4. **The yellow/orange box tells you what to do** —
   ✅ means today's price is probably as good as it gets, so book it.
   🌧️ means cheaper tickets might still show up, so it *may* be worth waiting a few days.
5. **The two charts below** show the full story: the first one tells you *how many days
   before the trip* tickets are usually cheapest, and the second one shows whether
   the price for *your* date has been going up or down since we started watching it.
            """
            ),
        }
    )
    _head = f"# {_title}\n\n" + (f"{_prov}\n\n" if _prov else "")
    mo.md(f"{_head}{explainer}")
    return ()


@app.cell
def _(dep_date, destination, family, fare_type, mo, origin):
    mo.vstack([origin, destination, fare_type, family, dep_date])
    return ()


@app.cell
def _(mo):
    mo.md(
        "*Numbers are fetched fresh from the archive on every visit — the first load takes about 20 seconds.*"
    )
    return ()


@app.cell
def _(fresh, mo):
    _fail = (
        mo.Html(
            '<div role="alert" style="border-left:3px solid #dc143c;background:#fef2f2;'
            'padding:10px 14px;border-radius:0 8px 8px 0;font-size:14px;color:#0f172a;">'
            "⚠️ Couldn't reach the archive — the numbers on this page couldn't load. "
            "Check your connection and refresh the page.</div>"
        )
        if fresh is None
        else None
    )
    _fail
    return ()


@app.cell
def _(as_date, con, data, dep_date, forecast_for_date, mo, route, url):
    kpis = mo.md("*KPIs appear once a route and date are selected.*")
    if all(route) and dep_date.value:
        kpi_o, kpi_d = route
        _dep = as_date(dep_date.value)
        _s = data.profile_summary(con, url, kpi_o, kpi_d, _dep)
        if _s:
            badge = ""
            try:
                f_rows = forecast_for_date(
                    con,
                    url,
                    data.MODELS_DIR,
                    kpi_o,
                    kpi_d,
                    _dep,
                )
                _badge = data.drop_badge(
                    f_rows[0]["drop_probability"] if f_rows else None,
                )
                badge = (
                    mo.callout(
                        mo.vstack(
                            [
                                mo.md(_badge[0]),
                                mo.md(data.EXPERIMENTAL_CAVEAT),
                            ]
                        ),
                        kind=_badge[1],
                    )
                    if _badge
                    else ""
                )
            except FileNotFoundError:
                pass
            _delta = ""
            _prev = data.profile_history(con, url, kpi_o, kpi_d, _dep, days=7)
            if _prev:
                _delta = mo.md(
                    data.median_delta_line(
                        _s["price_median"],
                        _prev["price_median"],
                    )
                )
            kpis = mo.vstack(
                [mo.hstack([b], justify="start") for b in (badge,) if b]
                + [mo.Html(data.kpi_strip_html(_s))]
                + [mo.hstack([b], justify="start") for b in (_delta,) if b],
                gap=0.15,
            )
        else:
            kpis = mo.md("*No fare data for this date — try another.*")
    kpis
    return (kpis,)


@app.cell
def _(con, data, dep_date, family, fare_type, figures, mo, route, url):
    curve_out = mo.md("*Select a route to see the when-to-book curve.*")
    if all(route) and family.value and fare_type.value and dep_date.value:
        uc_o, uc_d = route
        curve = data.lead_curve(con, url, uc_o, uc_d, family.value, fare_type.value)
        fig = figures.lead_curve_figure(curve)
        curve_out = mo.vstack(
            [
                mo.md(
                    "**When to book** — median fare by lead-time bucket (7-day bands)"
                ),
                fig,
            ]
        )
    curve_out
    return (curve_out,)


@app.cell
def _(as_date, con, data, dep_date, figures, forecast_for_date, mo, route, url):
    forward_out = mo.md("*Select a route to see the fare path.*")
    if all(route) and dep_date.value:
        fc_o, fc_d = route
        _dep = as_date(dep_date.value)
        path = data.forward_curve(con, url, fc_o, fc_d, _dep)
        if not path:
            forward_out = mo.md(
                f"*No fare data for {fc_o}→{fc_d} departing {_dep} — try another date.*"
            )
        else:
            try:
                fc_rows = forecast_for_date(
                    con,
                    url,
                    data.MODELS_DIR,
                    fc_o,
                    fc_d,
                    _dep,
                )
            except FileNotFoundError:
                fc_rows = []  # models not trained yet — overlay omitted
            fig2 = figures.forward_curve_figure(path, fc_rows)
            forward_out = mo.vstack(
                [
                    mo.md(f"**Forward curve** — {fc_o}→{fc_d} departing {_dep}"),
                    fig2,
                ]
            )
    forward_out
    return (forward_out,)


if __name__ == "__main__":
    app.run()
