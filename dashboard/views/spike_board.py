"""Spike board: price alerts vs trailing 90-day baseline (gold-fed)."""

import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium", html_head_file="../assets/head.html")


@app.cell
def _():
    import sys
    from pathlib import Path

    import marimo as mo
    import plotly.graph_objects as go

    try:
        import dashboard.data as data
    except ImportError:  # marimo kernel: ensure repo root is importable
        sys.path.insert(0, str(Path.cwd()))
        import dashboard.data as data

    return Path, data, go, mo, sys


@app.cell
def _(mo):
    mo.Html(
        '<p style="font-size:14px;margin:0 0 -8px;">'
        '<a href="/?file=home.py" style="color:#6366fa;display:inline-block;padding:12px 4px;line-height:20px;">❮ Home</a>'
        ' &nbsp;·&nbsp; <a href="/?file=route_explorer.py" style="color:#6366fa;display:inline-block;padding:12px 4px;line-height:20px;">Route explorer</a>'
        " &nbsp;·&nbsp; <strong>Spike board</strong></p>"
    )
    return ()


@app.cell
def _(data):
    con = data.make_connection()
    url = data.gold_url()
    return con, url


@app.cell
def _(mo):
    mo.md(
        "# 🚨 Spike board\n\n"
        "*This page shows routes that suddenly got much more expensive than usual.*\n\n"
        f"{mo.accordion({
            '❓ New here? Click to see how to use this page': mo.md(
                """
1. **Read the box at the top** — it tells you how many trips got expensive
   and which one is the worst right now.
2. **The table lists each trip** — the higher the %, the more the price jumped
   compared to what it used to be. 🔴 means the jump is extreme.
3. **Use the slider** to decide how big a price jump you care about —
   for example, slide it to 100 to only see prices that doubled.
4. **See something you need?** If a trip you were planning shows up here,
   it is probably better to book soon rather than wait.
                """
            ),
        })}"
    )
    return ()


@app.cell
def _(mo):
    flagged_only = mo.ui.switch(label="Flagged only", value=True)
    min_pct = mo.ui.slider(
        start=0, stop=200, step=5, value=25, label="Alert threshold (%)",
    )
    return flagged_only, min_pct


@app.cell
def _(flagged_only, min_pct, mo):
    mo.hstack([flagged_only, min_pct], justify="start")
    return ()


@app.cell
def _(mo):
    mo.md(
        "*Numbers are fetched fresh from the archive on every visit — the first load takes about 20 seconds.*"
    )
    return ()


@app.cell
def _(con, data, flagged_only, min_pct, url):
    data_ok = True
    try:
        alerts = data.spike_alerts(
            con, url,
            flagged_only=bool(flagged_only.value),
            min_pct=min_pct.value,
        )
    except Exception:  # honest failure output below — run mode hides cell errors
        data_ok = False
        alerts = []
    return alerts, data_ok


@app.cell
def _(alerts, data, data_ok, mo):
    verdict = data.spike_verdict(alerts, data_ok)
    if verdict == "unreachable":
        _summary = mo.hstack([
            mo.Html(
                '<div role="alert" style="border-left:3px solid #dc143c;background:#fef2f2;'
                'padding:10px 14px;border-radius:0 8px 8px 0;font-size:14px;color:#0f172a;">'
                "⚠️ Couldn't reach the archive — the numbers on this page couldn't load. "
                "Check your connection and refresh the page.</div>"
            )
        ], justify="start")
    else:
        _clean = "✅ Nothing flagged at this threshold."
        _summary = mo.hstack([
            mo.callout(
                _clean if verdict == "clean" else verdict,
                kind="success" if verdict == "clean" else "warn",
            )
        ], justify="start")
    _summary
    return ()


@app.cell
def _(alerts, data, mo):
    _rows = [
        {
            "Route": f"{r.origin} → {r.destination}",
            "Departure": str(r.dep_date),
            "Severity": data.spike_severity(r.pct_vs_baseline, r.flagged),
            "Current median": float(r.current_median),
            "Baseline median": (
                float(r.baseline_median) if r.baseline_median is not None else None
            ),
            "+% vs baseline": (
                f"+{r.pct_vs_baseline:.0f}%" if r.pct_vs_baseline is not None else None
            ),
            "Fares": r.current_n_fares,
        }
        for r in alerts
    ]
    mo.ui.table(_rows, selection=None)
    return ()


@app.cell
def _(alerts, go, mo):
    bar_out = mo.md("*No alerts to chart.*")
    _top = [r for r in alerts if r.pct_vs_baseline is not None][:10]
    if _top:
        fig = go.Figure(go.Bar(
            x=[f"SIN→{r.destination} · {r.dep_date}" for r in _top],
            y=[float(r.pct_vs_baseline) for r in _top],
            marker_color=["crimson" if r.flagged else "gray" for r in _top],
            hovertemplate=(
                "%{x}<br>current S$%{customdata[0]:.0f} vs baseline "
                "S$%{customdata[1]:.0f}<extra></extra>"
            ),
            customdata=[
                (float(r.current_median), float(r.baseline_median)) for r in _top
            ],
        ))
        fig.update_layout(
            xaxis_title="Trip",
            yaxis_title="% above baseline",
            height=420,
        )
        bar_out = mo.vstack([
            mo.md("**Top 10 trips** by % above baseline"),
            fig,
        ])
    bar_out
    return (bar_out,)


if __name__ == "__main__":
    app.run()
