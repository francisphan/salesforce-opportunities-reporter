#!/usr/bin/env python3
"""MKT Campaign Follow-Up Report — per-Sales-Rep individual report."""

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

STALE_DAYS = 7

COLUMNS = [
    {"label": "Opportunity"},
    {"label": "Account"},
    {"label": "Stage"},
    {"label": "Amount", "align": "right"},
    {"label": "Created"},
    {"label": "Last activity"},
    {"label": "Touches", "align": "center"},
]


def _is_stale(opp: dict, days: int = STALE_DAYS) -> bool:
    """True if last activity is > days ago or has no activity."""
    last_activity = opp.get("LastActivityDate")
    if not last_activity:
        return True
    try:
        last_dt = datetime.strptime(last_activity[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
        return last_dt < datetime.now(timezone.utc) - timedelta(days=days)
    except (ValueError, TypeError):
        return True


def _row(opp: dict, instance_url: str, tint: bool = False) -> dict:
    return {
        "cells": [
            theme.opp_link(instance_url, opp.get("Id", ""), opp.get("Name", "—")),
            theme.get_nested(opp, "Account", "Name") or "—",
            opp.get("StageName", "—"),
            theme.format_amount(opp.get("Amount")),
            theme.format_date(opp.get("CreatedDate")),
            theme.recency_cell(
                opp.get("LastActivityDate"),
                serious_after=STALE_DAYS,
                warning_after=5,
            ),
            str(opp.get("_touch_count", 0)),
        ],
        "bg": theme.SERIOUS_TINT if tint else None,
    }


def render_individual_report(opps: list[dict], instance_url: str, owner_name: str) -> tuple[str, str]:
    """Render HTML email for one sales rep. Returns (subject, html)."""
    opps = theme.escape_values(opps)
    owner_name = theme.escape_values(owner_name)
    today = date.today().strftime("%B %d, %Y")
    stale = [o for o in opps if _is_stale(o)]
    subject = f"MKT Campaign Follow-Up — {today} ({len(opps)} opportunities)"
    if stale:
        subject += f" — {len(stale)} need follow-up"

    pipeline = sum(o.get("Amount") or 0 for o in opps)

    greeting = (
        f'<p style="font-family:{theme.FONT};color:{theme.INK_SECONDARY};'
        f'font-size:14px;margin:0 0 14px;">Hi {owner_name},</p>'
    )
    scope = theme.scope_note(
        "Your active opportunities from the marketing campaign. Touch counts "
        "reflect human interactions (tasks) only."
    )

    kpis = theme.kpi_row([
        {"label": "Active opportunities", "value": len(opps)},
        {"label": "Needs follow-up", "value": len(stale), "tone": "serious" if stale else "good"},
        {"label": "Pipeline value", "value": theme.format_amount_compact(pipeline)},
        {"label": "Human touches", "value": sum(o.get("_touch_count", 0) for o in opps)},
    ])

    sections = []
    if stale:
        sections.append(theme.section_heading("Needs follow-up", len(stale), tone="serious"))
        sections.append(theme.scope_note(
            f"No activity in the last {STALE_DAYS} days — reach out to these first."
        ))
        sections.append(theme.render_table(
            COLUMNS, [_row(o, instance_url, tint=True) for o in stale],
            header_bg=theme.SERIOUS,
        ))

    sections.append(theme.section_heading("All active opportunities", len(opps)))
    sections.append(theme.render_table(COLUMNS, [_row(o, instance_url) for o in opps]))

    html = theme.render_shell(
        title="MKT Campaign Follow-Up",
        subtitle=f"Generated {today}",
        body_html=greeting + scope + kpis + "\n".join(sections),
    )
    return subject, html


def main():
    parser = argparse.ArgumentParser(description="MKT Campaign individual follow-up report")
    parser.add_argument("--email", help="Override all recipients (for testing)")
    args = parser.parse_args()

    # Load config
    subscribers_raw = os.environ.get("MKT_CAMPAIGN_SUBSCRIBERS", "")
    subscribers = {e.strip().lower() for e in subscribers_raw.split(",") if e.strip()}
    cc_raw = os.environ.get("MKT_CAMPAIGN_CC", "")
    cc = [e.strip() for e in cc_raw.split(",") if e.strip()]

    if not args.email and not subscribers:
        print("No subscribers configured (set MKT_CAMPAIGN_SUBSCRIBERS). Skipping.")
        sys.exit(0)

    # Connect to Salesforce
    print("Connecting to Salesforce...")
    sf = sf_client.connect()
    sf_holder = [sf]
    instance_url = f"https://{sf.sf_instance}"
    print(f"Connected to {sf.sf_instance}")

    # Fetch data
    print("Querying MKT Campaign opportunities...")
    opps, touch_counts = fetch_mkt_campaign_data(sf_holder)
    print(f"Found {len(opps)} active MKT Campaign opportunities")

    if not opps:
        print("No opportunities found. Nothing to send.")
        return

    # Group by owner email
    opps_by_owner = defaultdict(list)
    for opp in opps:
        owner_email = theme.get_nested(opp, "Owner", "Email")
        if owner_email:
            opps_by_owner[owner_email.lower()].append(opp)

    # Determine which owners to send to
    if args.email:
        # Testing mode: send all reports to the override email
        target_owners = set(opps_by_owner.keys())
    else:
        # Production: only send to subscribed reps who have opps
        target_owners = subscribers & set(opps_by_owner.keys())

    sent = 0
    failed = 0
    for n, owner_email in enumerate(sorted(target_owners), 1):
        owner_opps = opps_by_owner[owner_email]
        owner_name = theme.get_nested(owner_opps[0], "Owner", "Name") or "there"

        subject, html = render_individual_report(owner_opps, instance_url, owner_name)

        if args.email:
            recipients = [args.email]
            send_cc = []
            subject = f"[TEST for {owner_name}] {subject}"
        else:
            recipients = [owner_email]
            send_cc = cc

        print(f"Sending {len(owner_opps)} opps report {n} of {len(target_owners)}...")
        try:
            email_sender.send_report(subject, html, recipients, cc=send_cc if send_cc else None)
        except Exception as e:
            # Run output is not private: leave out addresses and the error text, which can hold them
            print(f"Failed to send report {n} of {len(target_owners)}: {type(e).__name__} {getattr(e, 'status_code', '')}")
            failed += 1
            continue
        sent += 1

    print(f"Done. Sent {sent} individual report(s).")
    if failed:
        print(f"{failed} report(s) could not be sent.")
        sys.exit(1)


if __name__ == "__main__":
    main()
