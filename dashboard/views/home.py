"""Flight Price Observatory — front door: what this is, which view answers your question."""

import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium", html_head_file="../assets/head.html")


@app.cell
def _():
    import sys
    from pathlib import Path

    import marimo as mo

    try:
        import dashboard.data as data
    except ImportError:  # marimo kernel: ensure repo root is importable
        sys.path.insert(0, str(Path.cwd()))
        import dashboard.data as data

    return Path, data, mo, sys


@app.cell
def _(data):
    con = data.make_connection()
    url = data.gold_url()
    return con, url


@app.cell
def _(con, data, url):
    def _load_proof():
        """Live proof numbers — or an honest failure flag, never a fake claim."""
        try:
            fresh = data.data_freshness(con, url)
            routes = data.list_routes(con, url)
            # merge the leaked raw TPE name into its IATA code (silver-side quirk)
            n_dest = len({
                d if len(d) == 3 else data._EXTRA_NAME_TO_IATA.get(d, d)
                for _o, d in routes
            })
            worst = None
            alerts = data.spike_alerts(con, url, flagged_only=True)
            if alerts:
                top = alerts[0]
                dest = top[1]
                # raw airport names leak from silver (TPE quirk); compact code for the strip
                dest = dest if len(dest) == 3 else data._EXTRA_NAME_TO_IATA.get(dest, dest)
                worst = (top[0], dest, top[2], top[7])
            return {
                "ok": True,
                "latest": fresh["latest"],
                "n_cells": fresh["n_cells"],
                "n_dest": n_dest,
                "worst": worst,
            }
        except Exception as exc:  # R2 unreachable / schema change — say so, show no numbers
            return {"ok": False, "error": str(exc)}

    proof = _load_proof()
    return (proof,)


@app.cell
def _(mo):
    _mark = (
        "data:image/svg+xml,%3Csvg viewBox='0 0 24 24' fill='none' "
        "xmlns='http://www.w3.org/2000/svg'%3E"
        "%3Ccircle cx='12' cy='12' r='9' stroke='%236366fa' stroke-width='2'/%3E"
        "%3Cpath d='M12 12 L18.95 9.47 A7.4 7.4 0 0 0 13.28 4.71 Z' fill='%236366fa' opacity='0.85'/%3E"
        "%3C/svg%3E"
    )
    mo.Html(
        '<div style="margin:64px 0 0;">'
        '<div style="display:flex;align-items:center;gap:14px;">'
        f'<img src="{_mark}" alt="" style="width:44px;height:44px;">'
        '<h1 style="font-family:Georgia,serif;font-weight:normal;font-size:34px;'
        'color:#0f172a;margin:0;">Flight Price Observatory</h1>'
        "</div>"
        '<p style="font-family:Georgia,serif;font-style:italic;color:#64748b;'
        'font-size:17px;margin:14px 0 0;max-width:52ch;">'
        "Every fare here was collected by us, and every prediction carries its track record.</p>"
        "</div>"
    )
    return ()


@app.cell
def _(mo, proof):
    if proof["ok"]:
        _line = (
            f"data as of {proof['latest']} · {proof['n_cells']:,} prices collected · "
            f"{proof['n_dest']} destinations"
        )
        if proof["worst"]:
            _o, _d, _dep, _pct = proof["worst"]
            _line += f" · worst spike now: {_o} → {_d} +{_pct:.0f}% departing {_dep}"
        _strip = mo.Html(
            '<p aria-live="polite" style="font-size:14px;color:#0f172a;background:#f1f5f9;'
            'border-left:3px solid #6366fa;padding:10px 14px;border-radius:0 8px 8px 0;'
            'margin:22px 0 0;">'
            f"{_line}</p>"
        )
    else:
        _strip = mo.Html(
            '<p aria-live="polite" style="font-size:14px;color:#0f172a;background:#f1f5f9;'
            'border-left:3px solid #dc143c;padding:10px 14px;border-radius:0 8px 8px 0;'
            'margin:22px 0 0;">'
            "⚠️ Couldn't reach the archive just now — live numbers are unavailable. "
            "Please try again shortly.</p>"
        )
    _strip
    return ()


@app.cell
def _(mo):
    _line_svg = (
        "<svg width='72' height='40' viewBox='0 0 72 40' fill='none' "
        "xmlns='http://www.w3.org/2000/svg'>"
        "<polyline points='4,32 18,28 32,30 46,20 60,10 68,8' stroke='#6366fa' "
        "stroke-width='2.5' fill='none' stroke-linecap='round' stroke-linejoin='round'/>"
        "</svg>"
    )
    _bars_svg = (
        "<svg width='72' height='40' viewBox='0 0 72 40' fill='none' "
        "xmlns='http://www.w3.org/2000/svg'>"
        "<rect x='8' y='18' width='9' height='18' rx='1.5' fill='#dc143c'/>"
        "<rect x='25' y='10' width='9' height='26' rx='1.5' fill='#dc143c' opacity='0.85'/>"
        "<rect x='42' y='24' width='9' height='12' rx='1.5' fill='#dc143c' opacity='0.7'/>"
        "<rect x='59' y='14' width='9' height='22' rx='1.5' fill='#dc143c' opacity='0.85'/>"
        "</svg>"
    )
    _card = (
        "flex:1 1 280px;min-width:260px;border:1px solid #e2e8f0;border-radius:8px;"
        "padding:18px 20px;text-decoration:none;display:block;background:#ffffff;"
    )
    _purpose = "font-size:14px;color:#64748b;margin-top:4px;line-height:1.45;"
    _title = "font-family:Georgia,serif;font-size:19px;color:#0f172a;margin-top:10px;"
    mo.Html(
        '<div style="display:flex;flex-wrap:wrap;gap:16px;margin-top:28px;">'
        f'<a href="/?file=route_explorer.py" style="{_card}">'
        f"{_line_svg}"
        f'<div style="{_title}">Route explorer</div>'
        f'<div style="{_purpose}">See when to book a specific route — the price curve, '
        "the floor so far, and today's verdict.</div></a>"
        f'<a href="/?file=spike_board.py" style="{_card}">'
        f"{_bars_svg}"
        f'<div style="{_title}">Spike board</div>'
        f'<div style="{_purpose}">See which trips suddenly got more expensive than usual — '
        "ranked, with the baseline shown.</div></a>"
        "</div>"
    )
    return ()


@app.cell
def _(mo):
    mo.md(
        "*Fares are collected every few days and published as they land · predictions must "
        "beat a do-nothing baseline or they are not shown · live numbers load fresh from the "
        "archive on every visit.*"
    )
    return ()


if __name__ == "__main__":
    app.run()
