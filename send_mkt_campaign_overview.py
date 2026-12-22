#!/usr/bin/env python3
"""MKT Campaign Follow-Up Overview — management summary report."""

import argparse
import os
import sys
from collections import defaultdict
from datetime import date, datetime, timezone, timedelta

from dotenv import load_dotenv

load_dotenv()

from src import sf_client, email_sender
from src import email_theme as theme
from src.mkt_campaign import fetch_mkt_campaign_data

STALE_DAYS = 15
MAX_TOUCHES = 3

PIVOT_COLUMNS = [
    {"label": "Opp Owner"},
    {"label": "Stage"},
    {"label": "Total Opps", "align": "center"},
    {"label": "Needs Attention", "align": "center"},
    {"label": "Total Touches", "align": "center"},
]

DETAIL_COLUMNS = [
    {"label": "Opportunity"},
    {"label": "Owner"},
    {"label": "Account"},
    {"label": "Stage"},
    {"label": "Amount", "align": "right"},
    {"label": "Created"},
    {"label": "Last activity"},
    {"label": "Last rep touch"},
    {"label": "Touches", "align": "center"},
]


def _is_stale(opp: dict, days: int = STALE_DAYS) -> bool:
    last_activity = opp.get("LastActivityDate")
    if not last_activity:
        return True
    try:
        last_dt = datetime.strptime(last_activity[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
        return last_dt < datetime.now(timezone.utc) - timedelta(days=days)
    except (ValueError, TypeError):
        return True


def _is_touch_stale(opp: dict, days: int = STALE_DAYS) -> bool:
    """True if no human touch in the last `days` (or never touched)."""
    last_touch = opp.get("_last_touch_date")
    if not last_touch:
        return True
    try:
        last_dt = datetime.strptime(last_touch[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
        return last_dt < datetime.now(timezone.utc) - timedelta(days=days)
    except (ValueError, TypeError):
        return True


def _needs_attention(opp: dict) -> bool:
    return _is_stale(opp) and opp.get("_touch_count", 0) <= MAX_TOUCHES


def _white(text) -> str:
    return f'<span style="color:#ffffff;font-weight:700;">{text}</span>'


def _render_pivot(opps: list[dict]) -> str:
    """Owner x Stage pivot with per-owner subtotals and a grand total."""
    pivot = defaultdict(lambda: {"opps": 0, "touches": 0, "stale": 0})
    owner_totals = defaultdict(lambda: {"opps": 0, "touches": 0, "stale": 0})

    for opp in opps:
        owner = theme.get_nested(opp, "Owner", "Name") or "Unknown"
        stage = opp.get("StageName", "Unknown")
        touches = opp.get("_touch_count", 0)
        stale = 1 if _needs_attention(opp) else 0

        pivot[(owner, stage)]["opps"] += 1
        pivot[(owner, stage)]["touches"] += touches
        pivot[(owner, stage)]["stale"] += stale
        owner_totals[owner]["opps"] += 1
        owner_totals[owner]["touches"] += touches
        owner_totals[owner]["stale"] += stale

    def _stale_cell(n: int) -> str:
        if n > 0:
            return f'<span style="color:{theme.SERIOUS};font-weight:600;">{n}</span>'
        return str(n)

    def _subtotal_row(owner: str) -> dict:
        t = owner_totals[owner]
        return {
            "cells": [
                f"<strong>{owner} — Subtotal</strong>", "",
                f"<strong>{t['opps']}</strong>",
                _stale_cell(t["stale"]),
                f"<strong>{t['touches']}</strong>",
            ],
            "bg": theme.CREAM,
        }

    rows = []
    current_owner = None
    for owner, stage in sorted(pivot.keys(), key=lambda k: (k[0].lower(), k[1].lower())):
        if owner != current_owner:
            if current_owner is not None:
                rows.append(_subtotal_row(current_owner))
            current_owner = owner
        d = pivot[(owner, stage)]
        rows.append({"cells": [
            owner, stage, str(d["opps"]), _stale_cell(d["stale"]), str(d["touches"]),
        ]})
    if current_owner is not None:
        rows.append(_subtotal_row(current_owner))

    rows.append({
        "cells": [
            _white("Grand Total"), "",
            _white(len(opps)),
            _white(sum(1 for o in opps if _needs_attention(o))),
            _white(sum(o.get("_touch_count", 0) for o in opps)),
        ],
        "bg": theme.BURGUNDY_DARK,
    })

    return theme.render_table(PIVOT_COLUMNS, rows)


def _render_stale_detail(opps: list[dict], instance_url: str) -> str:
    """Detail table of all opportunities needing attention."""
    stale_opps = [o for o in opps if _needs_attention(o)]
    if not stale_opps:
        return ""

    # Sort by owner name, then last activity (worst first)
    stale_opps.sort(key=lambda o: (
        (theme.get_nested(o, "Owner", "Name") or "ZZZ").lower(),
        o.get("LastActivityDate") or "0000-00-00",
    ))

    rows = []
    red_count = 0
    for opp in stale_opps:
        untouched = _is_touch_stale(opp)
        if untouched:
            red_count += 1
        rows.append({
            "cells": [
                theme.opp_link(instance_url, opp.get("Id", ""), opp.get("Name", "—")),
                theme.get_nested(opp, "Owner", "Name") or "—",
                theme.get_nested(opp, "Account", "Name") or "—",
                opp.get("StageName", "—"),
                theme.format_amount(opp.get("Amount")),
                theme.format_date(opp.get("CreatedDate")),
                theme.recency_cell(opp.get("LastActivityDate"), serious_after=STALE_DAYS),
                theme.recency_cell(opp.get("_last_touch_date"), serious_after=STALE_DAYS),
                str(opp.get("_touch_count", 0)),
            ],
            "bg": theme.SERIOUS_TINT if untouched else theme.WARNING_TINT,
        })

    legend = (
        f"These opportunities have had no activity in the last {STALE_DAYS} days and "
        f"fewer than {MAX_TOUCHES + 1} touches."
    )
    if red_count:
        legend += (
            f' Rows shaded red ({red_count}) have not been touched by a rep in over '
            f"{STALE_DAYS} days; amber rows have a more recent rep touch."
        )

    return (
        theme.section_heading("Opportunities needing attention", len(stale_opps), tone="warning")
        + theme.scope_note(legend)
        + theme.render_table(DETAIL_COLUMNS, rows, header_bg=theme.WARNING)
    )


def render_overview_report(opps: list[dict], instance_url: str = "") -> tuple[str, str]:
    """Render management overview HTML email. Returns (subject, html)."""
    opps = theme.escape_values(opps)
    today = date.today().strftime("%B %d, %Y")

    total_opps = len(opps)
    total_reps = len({theme.get_nested(o, "Owner", "Name") for o in opps} - {""})
    needs_attention = sum(1 for o in opps if _needs_attention(o))
    pipeline = sum(o.get("Amount") or 0 for o in opps)

    subject = f"MKT Campaign Overview — {today} ({total_opps} opportunities)"
    if needs_attention:
        subject += f" — {needs_attention} need attention"

    kpis = theme.kpi_row([
        {"label": "Active opportunities", "value": total_opps},
        {"label": "Sales reps", "value": total_reps},
        {"label": "Needs attention", "value": needs_attention,
         "tone": "serious" if needs_attention else "good"},
        {"label": "Pipeline value", "value": theme.format_amount_compact(pipeline)},
    ])

    scope = theme.scope_note(
        f'"Needs attention" flags opportunities with no activity in the last {STALE_DAYS} days '
        f"and fewer than {MAX_TOUCHES + 1} touches. Touch counts reflect human interactions "
        "(tasks) only — automated system activity is excluded."
    )

    body = (
        kpis
        + scope
        + theme.section_heading("Opportunities by owner & stage")
        + _render_pivot(opps)
        + _render_stale_detail(opps, instance_url)
    )

    html = theme.render_shell(
        title="MKT Campaign Follow-Up Overview",
        subtitle=f"Generated {today}",
        body_html=body,
    )
    return subject, html


def main():
    parser = argparse.ArgumentParser(description="MKT Campaign management overview report")
    parser.add_argument("--email", help="Override all recipients (for testing)")
    args = parser.parse_args()

    # Load config
    managers_raw = os.environ.get("MKT_CAMPAIGN_MANAGERS", "")
    managers = [e.strip() for e in managers_raw.split(",") if e.strip()]

    if not args.email and not managers:
        print("No managers configured (set MKT_CAMPAIGN_MANAGERS). Skipping.")
        sys.exit(0)

    # Connect to Salesforce
    print("Connecting to Salesforce...")
    sf = sf_client.connect()
    sf_holder = [sf]
    print(f"Connected to {sf.sf_instance}")

    # Fetch data
    print("Querying MKT Campaign opportunities...")
    opps, touch_counts = fetch_mkt_campaign_data(sf_holder)
    print(f"Found {len(opps)} active MKT Campaign opportunities")

    if not opps:
        print("No opportunities found. Nothing to send.")
        return

    # Render overview
    instance_url = f"https://{sf.sf_instance}"
    subject, html = render_overview_report(opps, instance_url)

    if args.email:
        recipients = [args.email]
        subject = f"[TEST] {subject}"
    else:
        recipients = managers

    print(f"Sending overview to {len(recipients)} recipient(s)...")
    email_sender.send_report(subject, html, recipients)
    print("Done. Overview report sent.")


if __name__ == "__main__":
    main()
