"""Unit tests for the report scripts, with Salesforce and Gmail stubbed out.

Usage:
    python -m unittest test_reports
"""

import contextlib
import io
import os
import re
import unittest
from types import SimpleNamespace
from unittest import mock

import main as weekly
import send_contact_cleanup_report
import send_duplicates_report
import send_lead_cleanup_report
import send_mkt_campaign_overview
import send_mkt_campaign_report
import send_repeat_guests_report
import tag_pv_campaign_opps
from src import opportunities, report_template

REPS = ["ana@example.com", "ben@example.com", "cleo@example.com"]


def _opp(owner_email: str) -> dict:
    return {"Id": f"006{owner_email}", "Name": "Test opp", "Owner": {"Name": "Test Rep", "Email": owner_email}}


class RunReport(unittest.TestCase):
    def run_main(self, module, env=None, query=None, failing=()):
        """Run module.main() and return (emails delivered as (to, html), exit code).

        What it printed is left in self.output.
        """
        delivered = []

        def send_report(subject, html, recipients, cc=None):
            if recipients[0] in failing:
                raise RuntimeError(f"gmail 500 for {recipients[0]}")
            delivered.append((recipients[0], html))

        code = 0
        with mock.patch.dict(os.environ, env or {}), \
                mock.patch("sys.argv", ["report"]), \
                contextlib.redirect_stdout(io.StringIO()) as output, \
                mock.patch("src.sf_client.connect", return_value=SimpleNamespace(sf_instance="sf.example.com")), \
                mock.patch("src.sf_client.query", side_effect=query), \
                mock.patch("src.email_sender.send_report", side_effect=send_report):
            try:
                module.main()
            except SystemExit as e:
                code = e.code
        self.output = output.getvalue()
        return delivered, code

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


class SendFailures(RunReport):
    """One failed send must not cost the other reps their report."""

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


class Escaping(RunReport):
    """Salesforce text is data: it must show up as typed, never as markup."""

    RAW = '<a href="https://evil.example.com">R&D</a>'
    SHOWN = "&lt;a href=&quot;https://evil.example.com&quot;&gt;R&amp;D&lt;/a&gt;"

    def assert_escaped(self, html):
        self.assertNotIn(self.RAW, html)
        self.assertNotIn("<a href=\"https://evil", html)
        self.assertIn(self.SHOWN, html)
        self.assertNotIn("&amp;lt;", html)  # escaped once, not twice
        self.assertIn('<a href="https://sf.example.com/lightning/r/', html)

    def test_opportunity_reports(self):
        raw = self.RAW
        opps = [{
            "Id": "006A", "Name": raw, "StageName": raw, "Amount": 1000,
            "Owner": {"Name": raw, "Email": "ana@example.com"},
            "Account": {"Name": raw, "PersonEmail": raw, "Primary_Language__pc": raw},
        }]
        url = "https://sf.example.com"
        for name, (_, html) in {
            "weekly": report_template.render_report(opps, "today", url, raw),
            "campaign": send_mkt_campaign_report.render_individual_report(opps, url, raw),
            "overview": send_mkt_campaign_overview.render_overview_report(opps, url),
        }.items():
            with self.subTest(name):
                self.assert_escaped(html)

    def query(self, sf_holder, soql):
        """Two records of everything, sharing an email, with markup in every text field."""
        raw = self.RAW
        if "COUNT(Id)" in soql or "AccountContactRelation" in soql:
            return []
        shared = {
            "Name": raw, "Email": raw, "PersonEmail": raw, "Email__c": raw,
            "Status": raw, "StageName": raw, "Owner": {"Name": raw},
            "Account": {"Name": raw}, "Account__r": {"Name": raw},
            "Guest_First_Name__c": raw, "Language__c": raw, "Assigned_Sales_Rep__c": raw,
        }
        return [{"Id": f"00{i}", "AccountId": "001A", "Account__c": "001A", **shared} for i in (1, 2)]

    def test_standalone_reports(self):
        for module in (
            send_contact_cleanup_report, send_duplicates_report,
            send_lead_cleanup_report, send_repeat_guests_report,
        ):
            with self.subTest(module.__name__):
                [(_, html)], _ = self.run_main(module, query=self.query)
                self.assert_escaped(html)


class Output(RunReport):
    """Run output says how many and which position, not who."""

    def assert_nobody_named(self):
        self.assertNotRegex(self.output, r"@|Test Rep|Test opp")

    def test_send_loops(self):
        for run in (self.run_weekly, self.run_campaign):
            with self.subTest(run.__name__):
                run(failing={REPS[1]})
                self.assert_nobody_named()
                self.assertIn("Failed to send report 2 of 3: RuntimeError", self.output)

    def test_single_reports(self):
        data = ([_opp(REPS[0])], {})
        with mock.patch("send_mkt_campaign_overview.fetch_mkt_campaign_data", return_value=data):
            self.run_main(send_mkt_campaign_overview, {"MKT_CAMPAIGN_MANAGERS": ",".join(REPS)})
        self.assert_nobody_named()
        for module in (
            send_contact_cleanup_report, send_duplicates_report,
            send_lead_cleanup_report, send_repeat_guests_report,
        ):
            with self.subTest(module.__name__):
                self.run_main(module, query=lambda *_: [])
                self.assert_nobody_named()

    def test_tagger(self):
        opp = {**_opp(REPS[0]), "Id": "006A", "StageName": "Open"}
        update = mock.Mock(side_effect=RuntimeError("Test opp is locked"))
        sf = SimpleNamespace(sf_instance="sf.example.com", Opportunity=SimpleNamespace(update=update))
        with mock.patch("src.sf_client.connect", return_value=sf), \
                mock.patch("src.sf_client.query", return_value=[opp]), \
                mock.patch("sys.argv", ["tag"]), \
                contextlib.redirect_stdout(io.StringIO()) as output:
            tag_pv_campaign_opps.main()
        self.output = output.getvalue()
        self.assert_nobody_named()
        self.assertIn("ERROR tagging 006A: RuntimeError", self.output)


class WeeklyQuery(unittest.TestCase):
    def test_includes_the_current_month(self):
        # "= LAST_N_MONTHS:n" ends on the last day of the previous month.
        self.assertIn("CreatedDate >= LAST_N_MONTHS:6", opportunities.OPEN_OPPS_SOQL)


if __name__ == "__main__":
    unittest.main()
