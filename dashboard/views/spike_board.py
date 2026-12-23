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
def _(alerts, data_ok, mo):
    if not data_ok:
        _summary = mo.hstack([
            mo.Html(
                '<div role="alert" style="border-left:3px solid #dc143c;background:#fef2f2;'
                'padding:10px 14px;border-radius:0 8px 8px 0;font-size:14px;color:#0f172a;">'
                "⚠️ Couldn't reach the archive — the numbers on this page couldn't load. "
                "Check your connection and refresh the page.</div>"
            )
        ], justify="start")
    else:
        _flagged = [r for r in alerts if r[8] is True]
        if _flagged:
            _worst = max(_flagged, key=lambda r: r[7] or 0)
            _summary = mo.hstack([
                mo.callout(
                    f"⚠️ {len(_flagged)} trips flagged; worst: "
                    f"{_worst[0]} → {_worst[1]} departing {_worst[2]} "
                    f"at +{_worst[7]:.0f}% vs baseline",
                    kind="warn",
                )
            ], justify="start")
        else:
            _summary = mo.hstack([
                mo.callout("✅ Nothing flagged at this threshold.", kind="success")
            ], justify="start")
    _summary
    return ()


@app.cell
def _(alerts, mo):
    def _sev(pct, flagged):
        if pct is None:
            return "⚪ no baseline"
        if not flagged:
            return "⚪ stable"
        if pct >= 100:
            return "🔴 extreme"
        if pct >= 50:
            return "🟠 high"
        return "🟡 elevated"

    _rows = [
        {
            "Route": f"{r[0]} → {r[1]}",
            "Departure": str(r[2]),
            "Severity": _sev(r[7], r[8]),
            "Current median": float(r[3]),
            "Baseline median": float(r[5]) if r[5] is not None else None,
            "+% vs baseline": f"+{r[7]:.0f}%" if r[7] is not None else None,
            "Fares": r[4],
        }
        for r in alerts
    ]
    mo.ui.table(_rows, selection=None)
    return ()


@app.cell
def _(alerts, go, mo):
    bar_out = mo.md("*No alerts to chart.*")
    _top = [r for r in alerts if r[7] is not None][:10]
    if _top:
        fig = go.Figure(go.Bar(
            x=[f"SIN→{r[1]} · {r[2]}" for r in _top],
            y=[float(r[7]) for r in _top],
            marker_color=["crimson" if r[8] else "gray" for r in _top],
            hovertemplate=(
                "%{x}<br>current S$%{customdata[0]:.0f} vs baseline "
                "S$%{customdata[1]:.0f}<extra></extra>"
            ),
            customdata=[(float(r[3]), float(r[5])) for r in _top],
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
