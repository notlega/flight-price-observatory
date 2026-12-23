"""Route explorer: U-curve + forward curve for one route (gold-fed)."""

import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium", html_head_file="../assets/head.html")


@app.cell
def _():
    import sys
    from datetime import date, timedelta
    from pathlib import Path

    import marimo as mo
    import plotly.graph_objects as go

    from forecasting.predict import forecast_for_date

    try:
        import dashboard.data as data
    except ImportError:  # marimo kernel: ensure repo root is importable
        sys.path.insert(0, str(Path.cwd()))
        import dashboard.data as data

    def as_date(v):
        """Normalize mo.ui.date values (str ISO or date) to datetime.date."""
        return v if isinstance(v, date) else date.fromisoformat(str(v))

    return Path, as_date, data, date, forecast_for_date, go, mo, sys, timedelta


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
def _():
    qp = mo.query_params()
    return (qp,)


@app.cell
def _(con, data, mo, qp, url):
    try:
        _pairs = data.list_routes(con, url)
    except Exception:  # R2 unreachable — keep the frame; the callout below explains
        _pairs = []
    _names = data.airport_names()
    _origins = sorted({o for o, _d in _pairs})
    _dests = sorted({d for _o, d in _pairs}, key=lambda c: _names.get(c, c))
    _origin_opts = {_names.get(o, o): o for o in _origins}
    _qp_from = qp.get("from") or "SIN"
    _qp_to = qp.get("to") or "KUL"
    origin = mo.ui.dropdown(
        options=_origin_opts, label="Departure",
        value=next(
            (n for n, v in _origin_opts.items() if v == _qp_from),
            next(iter(_origin_opts)) if _origin_opts else None,
        ),
        on_change=lambda v: qp.set("from", v),
    )
    _dest_opts = {_names.get(d, d): d for d in _dests}
    destination = mo.ui.dropdown(
        options=_dest_opts, label="Destination",
        value=next(
            (n for n, v in _dest_opts.items() if v == _qp_to),
            next(iter(_dest_opts)) if _dest_opts else None,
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
def _(mo, opts, qp):
    _cover = {"full": "Full window (270d)", "w90": "~90 days",
              "w60": "~60 days", "w30": "~30 days"}
    _fare = {"one_way": "One-way", "round_trip": "Return trip"}
    _qp_fare = qp.get("fare")
    _qp_fam = qp.get("family")
    fare_type = mo.ui.dropdown(
        options={_fare[f]: f for f in opts["fare_types"]}, label="Fare type",
        value=next(
            (_fare[f] for f in opts["fare_types"] if f == _qp_fare),
            next(iter(_fare[f] for f in opts["fare_types"]), None),
        ),
        on_change=lambda v: qp.set("fare", v),
    )
    family = mo.ui.dropdown(
        options={_cover[f]: f for f in opts["families"]}, label="Data coverage",
        value=next(
            (_cover[f] for f in opts["families"] if f == _qp_fam),
            next(iter(_cover[f] for f in opts["families"]), None),
        ),
        on_change=lambda v: qp.set("family", v),
    )
    return family, fare_type


@app.cell
def _(as_date, mo, opts, qp):
    _bounds = (opts["dep_min"], opts["dep_max"])
    _qp_dep = qp.get("dep")
    _dep_default = _bounds[1]
    if _qp_dep and _bounds[0] and _bounds[1]:
        try:
            _cand = as_date(_qp_dep)
            if _bounds[0] <= _cand <= _bounds[1]:
                _dep_default = _cand  # deep link only when inside route bounds
        except ValueError:
            pass
    dep_date = mo.ui.date(
        label="Departure date",
        start=_bounds[0],
        stop=_bounds[1],
        value=_dep_default,
        on_change=lambda v: qp.set("dep", str(v)),
    )
    return (dep_date,)


@app.cell
def _(fresh, mo, route):
    hdr_o, hdr_d = route
    _prov = (
        f"*data as of {fresh['latest']} · {fresh['n_cells']:,} prices collected*"
        if fresh else ""
    )
    _title = (
        f"✈️ Route explorer — {hdr_o} → {hdr_d}"
        if all(route) else "✈️ Route explorer"
    )
    explainer = mo.accordion({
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
    })
    _head = f"# {_title}\n\n" + (f"{_prov}\n\n" if _prov else "")
    mo.md(
        f"{_head}"
        f"{explainer}"
    )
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
        if fresh is None else None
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
                    con, url, "storage/models", kpi_o, kpi_d, _dep,
                )
                _p = f_rows[0]["drop_probability"] if f_rows else None
                if _p is not None:
                    _pct = f"{_p:.0%}" if _p >= 0.01 else "<1%"
                    _caveat = mo.md(
                        "*experimental estimate — learned from 5 months of history*"
                    )
                    badge = (
                        mo.callout(
                            mo.vstack([
                                mo.md(f"🌧️ {_pct} chance a cheaper fare appears"),
                                _caveat,
                            ]),
                            kind="warn",
                        )
                        if _p >= 0.5
                        else mo.callout(
                            mo.vstack([
                                mo.md(f"✅ {_pct} chance a cheaper fare appears"),
                                _caveat,
                            ]),
                            kind="info",
                        )
                    )
            except FileNotFoundError:
                pass
            _delta = ""
            _prev = data.profile_history(con, url, kpi_o, kpi_d, _dep, days=7)
            if _prev:
                _d = float(_s["price_median"]) - float(_prev["price_median"])
                if _d > 0.5:
                    _delta = mo.md(f"▲ median S${_d:.0f} higher than 7 days ago")
                elif _d < -0.5:
                    _delta = mo.md(f"▼ median S${-_d:.0f} lower than 7 days ago")
                else:
                    _delta = mo.md("median flat vs 7 days ago")
            def _stat(label, value):
                return (
                    '<div style="min-width:120px;">'
                    f'<div style="font-size:12px;color:#64748b;margin-bottom:2px;">{label}</div>'
                    f'<div style="font-size:24px;font-weight:600;color:#0f172a;'
                    f'font-variant-numeric:tabular-nums;">{value}</div></div>'
                )

            _strip = mo.Html(
                '<div style="display:grid;grid-template-columns:auto auto;'
                'gap:14px 44px;justify-content:start;">'
                + _stat("fares (latest day)", f"{_s['n_fares']:,}")
                + _stat("min fare", f"S${float(_s['price_min']):.0f}")
                + _stat("median fare", f"S${float(_s['price_median']):.0f}")
                + _stat("p75 fare", f"S${float(_s['price_p75']):.0f}")
                + "</div>"
            )
            kpis = mo.vstack(
                [mo.hstack([b], justify="start") for b in (badge,) if b]
                + [_strip]
                + [mo.hstack([b], justify="start") for b in (_delta,) if b],
                gap=0.15,
            )
        else:
            kpis = mo.md("*No fare data for this date — try another.*")
    kpis
    return (kpis,)


@app.cell
def _(con, data, dep_date, family, fare_type, go, mo, route, url):
    curve_out = mo.md("*Select a route to see the when-to-book curve.*")
    if all(route) and family.value and fare_type.value and dep_date.value:
        uc_o, uc_d = route
        curve = data.lead_curve(con, url, uc_o, uc_d, family.value, fare_type.value)
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=[r[0] * 7 for r in curve],
            y=[float(r[3]) for r in curve],
            mode="lines+markers",
            name="median fare",
            line={"color": "#6366fa"},
            marker={"color": "#6366fa"},
            customdata=[(r[1], r[2]) for r in curve],
            hovertemplate=(
                "Lead %{x}d — S$%{y:.0f}"
                "<br>(%{customdata[0]} fares, %{customdata[1]} runs)<extra>median</extra>"
            ),
        ))
        fig.update_layout(
            xaxis_title="Days before departure (bucket start)",
            yaxis_title="Median fare (SGD)",
            showlegend=False,
            height=420,
        )
        curve_out = mo.vstack([
            mo.md("**When to book** — median fare by lead-time bucket (7-day bands)"),
            fig,
        ])
    curve_out
    return (curve_out,)


@app.cell
def _(as_date, con, data, date, dep_date, forecast_for_date, go, mo, route, url):
    forward_out = mo.md("*Select a route to see the fare path.*")
    if all(route) and dep_date.value:
        fc_o, fc_d = route
        _dep = as_date(dep_date.value)
        path = data.forward_curve(con, url, fc_o, fc_d, _dep)
        if not path:
            forward_out = mo.md(
                f"*No fare data for {fc_o}→{fc_d} departing {_dep} — "
                "try another date.*"
            )
        else:
            fig2 = go.Figure()
            fig2.add_trace(go.Scatter(
                x=[r[0] for r in path],
                y=[float(r[1]) for r in path],
                mode="lines+markers", name="day min fare",
                line={"color": "#6366fa"},
                marker={"color": "#6366fa"},
                hovertemplate="%{x} · S$%{y:.0f}<extra>day min</extra>",
            ))
            fig2.add_trace(go.Scatter(
                x=[r[0] for r in path],
                y=[float(r[2]) for r in path],
                mode="lines", name="cheapest so far (floor)",
                line={"dash": "dot", "color": "#2a9d8f"},
                hovertemplate="%{x} · S$%{y:.0f}<extra>floor</extra>",
            ))
            try:
                fc_rows = forecast_for_date(
                    con, url, "storage/models", fc_o, fc_d, _dep,
                )
            except FileNotFoundError:
                fc_rows = []  # models not trained yet — overlay omitted
            if fc_rows:
                fig2.add_trace(go.Scatter(
                    x=[
                        date.fromisoformat(r["search_date"])
                        + timedelta(days=r["horizon"])
                        for r in fc_rows
                    ],
                    y=[r["predicted_min_fare"] for r in fc_rows],
                    mode="markers+lines", name="forecast (h=7/14/30)",
                    line={"dash": "dash", "color": "#ff7f0e"},
                    marker={"color": "#ff7f0e"},
                    hovertemplate=(
                        "+%{customdata}d · S$%{y:.0f}<extra>forecast</extra>"
                    ),
                    customdata=[r["horizon"] for r in fc_rows],
                ))
            fig2.update_layout(
                xaxis_title="Search date",
                yaxis_title="Fare (SGD)",
                showlegend=False,
                height=420,
            )
            for y_val, label, color in (
                (float(path[-1][1]), "day min", "#6366fa"),
                (float(path[-1][2]), "floor", "#2a9d8f"),
            ):
                fig2.add_annotation(
                    x=path[-1][0], y=y_val, text=label,
                    font={"color": color, "size": 11}, showarrow=False,
                    xanchor="left", xshift=4,
                )
            if fc_rows:
                fig2.add_annotation(
                    x=date.fromisoformat(fc_rows[-1]["search_date"])
                    + timedelta(days=fc_rows[-1]["horizon"]),
                    y=fc_rows[-1]["predicted_min_fare"], text="forecast",
                    font={"color": "#ff7f0e", "size": 11}, showarrow=False,
                    xanchor="left", xshift=4,
                )
            forward_out = mo.vstack([
                mo.md(f"**Forward curve** — {fc_o}→{fc_d} departing {_dep}"),
                fig2,
            ])
    forward_out
    return (forward_out,)


if __name__ == "__main__":
    app.run()
