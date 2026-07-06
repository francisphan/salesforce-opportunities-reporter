#!/usr/bin/env python3
"""Preview or test-send the report emails with dummy data — no Salesforce needed.

Usage:
    python test_mkt_campaign_reports.py --email you@example.com          # send all
    python test_mkt_campaign_reports.py --email you@example.com --report individual
    python test_mkt_campaign_reports.py --html-out /tmp/previews         # render to files
"""

import argparse
import os
from datetime import date, timedelta

from dotenv import load_dotenv

load_dotenv()

from src import email_sender
from send_mkt_campaign_report import render_individual_report
from send_mkt_campaign_overview import render_overview_report
from src.report_template import render_report as render_weekly_report

INSTANCE_URL = "https://thevinesofmendoza2.lightning.force.com"

# Sales reps for dummy data
REPS = [
    {"name": "Brenda Garcia", "email": "brenda@example.com"},
    {"name": "Pablo Martinez", "email": "pablo@example.com"},
    {"name": "Bryan Gilligan", "email": "bryan@example.com"},
]

STAGES = ["Deep Discovery", "Awaiting Demo", "Formal Proposal", "Negotiation"]

ACCOUNTS = [
    "Acme Wine Estates", "Napa Valley Holdings", "Bordeaux Partners",
    "Tuscany Ventures", "Sonoma Capital", "Patagonia Group",
    "Rioja International", "Barossa Investments", "Douro Heritage",
    "Stellenbosch Trust", "Willamette Corp", "Champagne Collective",
]

LANGUAGES = ["English", "Spanish", "Portuguese"]


def _fake_date(days_ago: int) -> str:
    return (date.today() - timedelta(days=days_ago)).isoformat()


def generate_dummy_opps() -> list[dict]:
    """Generate realistic dummy opportunities across multiple reps and stages."""
    opps = []
    opp_num = 0

    scenarios = [
        # (rep_index, stage, amount, created_days_ago, last_activity_days_ago, touches, last_touch_days_ago)
        # Brenda — active and stale mix
        (0, "Deep Discovery", 75000, 20, 2, 5, 2),
        (0, "Deep Discovery", 60000, 18, 3, 4, 3),
        (0, "Deep Discovery", 55000, 25, 16, 2, 16),  # stale, red (no touch in >15d)
        (0, "Deep Discovery", 75000, 30, None, 0, None),  # stale, red (never touched)
        (0, "Awaiting Demo", 60000, 15, 1, 8, 1),
        (0, "Awaiting Demo", 55000, 12, 5, 6, 5),
        # Pablo — mostly active
        (1, "Deep Discovery", 60000, 22, 4, 3, 4),
        (1, "Awaiting Demo", 75000, 10, 1, 10, 1),
        (1, "Awaiting Demo", 55000, 14, 2, 7, 2),
        (1, "Awaiting Demo", 60000, 8, 0, 12, 0),
        (1, "Awaiting Demo", 75000, 18, 18, 3, 8),   # stale activity, yellow (touched 8d ago)
        (1, "Formal Proposal", 75000, 5, 1, 15, 1),
        # Bryan — the rep whose individual report we'll send
        (2, "Deep Discovery", 60000, 28, 22, 1, 22),  # stale, red (no touch in >15d)
        (2, "Deep Discovery", 75000, 21, 3, 6, 3),
        (2, "Awaiting Demo", 55000, 16, 16, 2, 10),   # stale activity, yellow (touched 10d ago)
        (2, "Formal Proposal", 60000, 7, 0, 9, 0),
        (2, "Negotiation", 75000, 3, 0, 11, 0),
    ]

    for rep_idx, stage, amount, created_ago, activity_ago, touches, last_touch_ago in scenarios:
        rep = REPS[rep_idx]
        account = ACCOUNTS[opp_num % len(ACCOUNTS)]
        opp_num += 1

        opps.append({
            "Id": f"006FAKE{opp_num:04d}000TEST",
            "Name": f"PV 2026 — {account}",
            "StageName": stage,
            "Amount": amount,
            "OwnerId": f"005FAKE{rep_idx:04d}",
            "Owner": {"Name": rep["name"], "Email": rep["email"]},
            "AccountId": f"001FAKE{opp_num:04d}",
            "Account": {"Name": account},
            "LeadSource": "Internal MKT Campaign",
            "CreatedDate": _fake_date(created_ago),
            "LastActivityDate": _fake_date(activity_ago) if activity_ago is not None else None,
            "_touch_count": touches,
            "_last_touch_date": _fake_date(last_touch_ago) if last_touch_ago is not None else None,
        })

    return opps


def generate_dummy_weekly_opps() -> list[dict]:
    """Dummy data shaped like src.opportunities output (weekly report)."""
    scenarios = [
        # (stage, amount, touches, last_touched_days_ago)  — None = never touched
        ("Deep Discovery", 85000, 6, 3),
        ("Awaiting Demo", 60000, 4, 10),
        ("Formal Proposal", 120000, 9, 1),
        ("Deep Discovery", 55000, 2, 35),
        ("Negotiation", 95000, 12, 5),
        ("Deep Discovery", 60000, 1, 70),   # stale
        ("Awaiting Demo", 75000, 0, None),  # never touched
    ]
    opps = []
    for i, (stage, amount, touches, touched_ago) in enumerate(scenarios, 1):
        account = ACCOUNTS[i % len(ACCOUNTS)]
        opps.append({
            "Id": f"006FAKEW{i:03d}000TEST",
            "Name": f"{account} — Residence",
            "StageName": stage,
            "Amount": amount,
            "Owner": {"Name": "Bryan Gilligan", "Email": "bryan@example.com"},
            "Account": {
                "Name": account,
                "PersonEmail": f"contact{i}@example.com",
                "Primary_Language__pc": LANGUAGES[i % len(LANGUAGES)],
            },
            "_touch_count": touches,
            "_last_touched": _fake_date(touched_ago) if touched_ago is not None else "Never",
            "_is_stale": touched_ago is None or touched_ago > 60,
        })
    opps.sort(key=lambda o: (not o["_is_stale"], -o["_touch_count"]))
    return opps


def _render_all() -> dict[str, tuple[str, str]]:
    """Render every report with dummy data. Returns {key: (subject, html)}."""
    opps = generate_dummy_opps()
    bryan_opps = [o for o in opps if o["Owner"]["Name"] == "Bryan Gilligan"]
    weekly_opps = generate_dummy_weekly_opps()
    today = date.today().strftime("%B %d, %Y")

    return {
        "individual": render_individual_report(bryan_opps, INSTANCE_URL, "Bryan"),
        "overview": render_overview_report(opps, INSTANCE_URL),
        "weekly": render_weekly_report(weekly_opps, today, INSTANCE_URL, "Bryan"),
    }


def main():
    parser = argparse.ArgumentParser(
        description="Preview or test-send report emails with dummy data (no SF needed)"
    )
    parser.add_argument("--email", help="Recipient email address (test send)")
    parser.add_argument("--cc", nargs="+", help="CC email address(es)")
    parser.add_argument("--html-out", help="Write rendered HTML to this directory instead of sending")
    parser.add_argument(
        "--report",
        choices=["individual", "overview", "weekly", "all"],
        default="all",
        help="Which report to render (default: all)",
    )
    args = parser.parse_args()

    if not args.email and not args.html_out:
        parser.error("provide --email (to send) and/or --html-out (to write files)")

    rendered = _render_all()
    if args.report != "all":
        rendered = {args.report: rendered[args.report]}

    for key, (subject, html) in rendered.items():
        if args.html_out:
            os.makedirs(args.html_out, exist_ok=True)
            path = os.path.join(args.html_out, f"{key}.html")
            with open(path, "w") as f:
                f.write(html)
            print(f"Wrote {key} report to {path}")
        if args.email:
            print(f"Sending {key} report to {args.email}...")
            email_sender.send_report(f"[TEST] {subject}", html, [args.email], cc=args.cc or None)

    print("Done!")


if __name__ == "__main__":
    main()
