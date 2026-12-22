"""Unit tests for the report scripts, with Salesforce and Gmail stubbed out.

Usage:
    python -m unittest test_reports
"""

import os
import re
import unittest
from types import SimpleNamespace
from unittest import mock

import main as weekly
import send_duplicates_report
import send_lead_cleanup_report
import send_mkt_campaign_report
from src import opportunities

REPS = ["ana@example.com", "ben@example.com", "cleo@example.com"]


def _opp(owner_email: str) -> dict:
    return {"Id": f"006{owner_email}", "Name": "Test opp", "Owner": {"Name": "Test Rep", "Email": owner_email}}


class RunReport(unittest.TestCase):
    def run_main(self, module, env=None, query=None, failing=()):
        """Run module.main() and return (emails delivered as (to, html), exit code)."""
        delivered = []

        def send_report(subject, html, recipients, cc=None):
            if recipients[0] in failing:
                raise RuntimeError("gmail 500")
            delivered.append((recipients[0], html))

        code = 0
        with mock.patch.dict(os.environ, env or {}), \
                mock.patch("sys.argv", ["report"]), \
                mock.patch("builtins.print"), \
                mock.patch("src.sf_client.connect", return_value=SimpleNamespace(sf_instance="sf.example.com")), \
                mock.patch("src.sf_client.query", side_effect=query), \
                mock.patch("src.email_sender.send_report", side_effect=send_report):
            try:
                module.main()
            except SystemExit as e:
                code = e.code
        return delivered, code


class SendFailures(RunReport):
    """One failed send must not cost the other reps their report."""

    def run_weekly(self, failing=()):
        with mock.patch("src.opportunities.get_human_touched_opportunities", return_value=[]):
            return self.run_main(
                weekly, {"SUBSCRIBERS": ",".join(REPS), "REPORT_CC": ""}, failing=failing,
            )

    def run_campaign(self, failing=()):
        data = ([_opp(rep) for rep in REPS], {})
        with mock.patch("send_mkt_campaign_report.fetch_mkt_campaign_data", return_value=data):
            return self.run_main(
                send_mkt_campaign_report,
                {"MKT_CAMPAIGN_SUBSCRIBERS": ",".join(REPS), "MKT_CAMPAIGN_CC": ""},
                failing=failing,
            )

    def test_other_reps_still_served_and_run_fails(self):
        for run in (self.run_weekly, self.run_campaign):
            with self.subTest(run.__name__):
                delivered, code = run(failing={REPS[0]})
                self.assertEqual([to for to, _ in delivered], REPS[1:])
                self.assertEqual(code, 1)

    def test_run_succeeds_when_every_send_does(self):
        for run in (self.run_weekly, self.run_campaign):
            with self.subTest(run.__name__):
                delivered, code = run()
                self.assertEqual([to for to, _ in delivered], REPS)
                self.assertEqual(code, 0)


class PersonAccounts(RunReport):
    """Salesforce mirrors each Person Account as a Contact with the same email."""

    ACCOUNTS = [
        {"Id": "001A", "Name": "Dana One", "PersonEmail": "dana@example.com"},
        {"Id": "001B", "Name": "Dana Two", "PersonEmail": "dana@example.com"},
        {"Id": "001C", "Name": "Eli", "PersonEmail": "eli@example.com"},
    ]
    CONTACTS = [
        {"Id": "003" + a["Id"][3:], "Name": a["Name"], "Email": a["PersonEmail"], "IsPersonAccount": True}
        for a in ACCOUNTS
    ] + [{"Id": "003D", "Name": "Eli at work", "Email": "eli@example.com", "IsPersonAccount": False}]
    LEADS = [{"Id": "00QA", "Name": "Dana", "Email": "dana@example.com", "Status": "Open"}]

    def query(self, sf_holder, soql):
        if "FROM Account" in soql:
            return self.ACCOUNTS
        if "FROM Contact" in soql:
            business_only = "IsPersonAccount = false" in soql
            return [c for c in self.CONTACTS if not (business_only and c["IsPersonAccount"])]
        if "FROM Lead" in soql:
            return self.LEADS
        return []

    def card(self, html, label):
        return re.search(rf'<div class="number">([\d,]+)</div>\s*<div class="label">{re.escape(label)}</div>', html)[1]

    def test_duplicates_report_counts_each_person_once(self):
        [(_, html)], _ = self.run_main(send_duplicates_report, query=self.query)
        self.assertEqual(self.card(html, "Duplicate Groups"), "1")
        self.assertEqual(self.card(html, "Excess Records"), "1")

    def test_lead_matching_only_a_person_account_is_not_both(self):
        [(_, html)], _ = self.run_main(send_lead_cleanup_report, query=self.query)
        self.assertEqual(self.card(html, "Match Both Acct+Contact"), "0")


class WeeklyQuery(unittest.TestCase):
    def test_includes_the_current_month(self):
        # "= LAST_N_MONTHS:n" ends on the last day of the previous month.
        self.assertIn("CreatedDate >= LAST_N_MONTHS:6", opportunities.OPEN_OPPS_SOQL)


if __name__ == "__main__":
    unittest.main()
