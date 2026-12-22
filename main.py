#!/usr/bin/env python3
"""Weekly Salesforce Opportunity report — entry point."""

import argparse
import os
import sys
from collections import defaultdict
from datetime import date

from dotenv import load_dotenv

load_dotenv()

from src import sf_client, opportunities, email_sender, report_template


def load_subscribers() -> set[str]:
    """Load subscriber emails from SUBSCRIBERS env var (comma-separated)."""
    raw = os.environ.get("SUBSCRIBERS", "")
    return {e.strip().lower() for e in raw.split(",") if e.strip()}


def load_cc() -> list[str]:
    """Load CC emails from REPORT_CC env var (comma-separated, optional)."""
    raw = os.environ.get("REPORT_CC", "")
    return [e.strip() for e in raw.split(",") if e.strip()]


def main():
    parser = argparse.ArgumentParser(description="Weekly opportunity report")
    parser.add_argument("--email", help="Override all recipients (for testing)")
    parser.add_argument("--html-out", help="Write rendered HTML files to this directory instead of sending")
    args = parser.parse_args()

    # Load subscribers
    subscribers = load_subscribers()
    if not subscribers and not args.email and not args.html_out:
        print("No subscribers configured (set SUBSCRIBERS env var). Skipping.")
        sys.exit(0)
    print(f"Loaded {len(subscribers)} subscriber(s)")

    # Connect to Salesforce
    print("Connecting to Salesforce...")
    sf = sf_client.connect()
    sf_holder = [sf]
    instance_url = f"https://{sf.sf_instance}"
    print(f"Connected to {sf.sf_instance}")

    # Fetch qualifying opportunities
    print("Querying opportunities...")
    opps = opportunities.get_human_touched_opportunities(sf_holder)
    print(f"Found {len(opps)} open opportunities (created in the last 6 months)")

    # Group opportunities by owner email
    opps_by_owner = defaultdict(list)
    for opp in opps:
        owner_email = (opp.get("Owner", {}) or {}).get("Email", "")
        if owner_email:
            opps_by_owner[owner_email.lower()].append(opp)

    # Send personalized emails to all subscribers (even if they have 0 opps)
    today = date.today().strftime("%B %d, %Y")
    cc = load_cc()
    sent = 0
    failed = 0

    targets = subscribers or set(opps_by_owner.keys())
    for n, subscriber in enumerate(sorted(targets), 1):
        owner_opps = opps_by_owner.get(subscriber, [])
        owner_name = "there"
        if owner_opps:
            owner_name = (owner_opps[0].get("Owner", {}) or {}).get("Name", "there")

        subject, html = report_template.render_report(
            owner_opps, today, instance_url, owner_name,
        )

        if args.html_out:
            os.makedirs(args.html_out, exist_ok=True)
            path = os.path.join(args.html_out, f"weekly_{subscriber.replace('@', '_at_')}.html")
            with open(path, "w") as f:
                f.write(html)
            print(f"Wrote {len(owner_opps)} opportunities to {args.html_out}")
            continue

        if args.email:
            recipients = [args.email]
            subject = f"[TEST for {subscriber}] {subject}"
            send_cc = []
        else:
            recipients = [subscriber]
            send_cc = cc

        print(f"Sending {len(owner_opps)} opportunities, report {n} of {len(targets)}...")
        try:
            email_sender.send_report(subject, html, recipients, cc=send_cc if send_cc else None)
        except Exception as e:
            # Run output is not private: leave out addresses and the error text, which can hold them
            print(f"Failed to send report {n} of {len(targets)}: {type(e).__name__} {getattr(e, 'status_code', '')}")
            failed += 1
            continue
        sent += 1

    if not args.html_out:
        print(f"Done. Sent reports to {sent} owner(s).")
    if failed:
        print(f"{failed} report(s) could not be sent.")
        sys.exit(1)


if __name__ == "__main__":
    main()
