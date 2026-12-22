"""Render the weekly opportunity report as an HTML email."""

from src import email_theme as theme
from src.opportunities import STALE_THRESHOLD_DAYS

COLUMNS = [
    {"label": "Opportunity"},
    {"label": "Account"},
    {"label": "Email"},
    {"label": "Language"},
    {"label": "Stage"},
    {"label": "Amount", "align": "right"},
    {"label": "Last touch"},
    {"label": "Touches", "align": "center"},
]


def render_report(
    opportunities: list[dict],
    report_date: str,
    instance_url: str,
    owner_name: str,
) -> tuple[str, str]:
    """Return (subject, html_body) for a personalized report email."""
    opportunities = theme.escape_values(opportunities)
    owner_name = theme.escape_values(owner_name)
    stale = [o for o in opportunities if o.get("_is_stale")]
    count = len(opportunities)
    subject = f"Weekly Opportunity Report - {report_date} ({count} opportunities)"

    if stale:
        subject += f" — {len(stale)} need attention"

    html = theme.render_shell(
        title="Weekly Opportunity Report",
        subtitle=f"Your open opportunities · {report_date}",
        body_html=_render_body(opportunities, stale, instance_url, owner_name),
        footer_note=(
            "You received this automated weekly report because you are the owner "
            "of the listed opportunities. Contact your administrator if you wish "
            "to unsubscribe."
        ),
    )
    return subject, html


def _render_body(
    opportunities: list[dict],
    stale: list[dict],
    instance_url: str,
    owner_name: str,
) -> str:
    greeting = (
        f'<p style="font-family:{theme.FONT};color:{theme.INK_SECONDARY};'
        f'font-size:14px;margin:0 0 14px;">Hi {owner_name},</p>'
    )
    scope = theme.scope_note(
        "Covers all of your open opportunities created in the past 6 months "
        "(TVG opportunities excluded). Touch counts reflect human interactions "
        "(tasks) only — automated system activity is excluded."
    )

    if not opportunities:
        return greeting + scope + theme.empty_state(
            "You have no open opportunities from the past 6 months. Nothing to follow up this week."
        )

    active = [o for o in opportunities if not o.get("_is_stale")]
    pipeline = sum(o.get("Amount") or 0 for o in opportunities)

    kpis = theme.kpi_row([
        {"label": "Open opportunities", "value": len(opportunities)},
        {"label": "Needs attention", "value": len(stale), "tone": "serious" if stale else "good"},
        {"label": "Pipeline value", "value": theme.format_amount_compact(pipeline)},
        {"label": "Human touches", "value": sum(o.get("_touch_count", 0) for o in opportunities)},
    ])

    sections = []
    if stale:
        sections.append(theme.section_heading(
            "Needs attention", len(stale), tone="serious",
        ))
        sections.append(theme.scope_note(
            f"No human touch in the last {STALE_THRESHOLD_DAYS} days — or never touched."
        ))
        sections.append(theme.render_table(COLUMNS, [
            _row(o, instance_url, tint=True) for o in stale
        ], header_bg=theme.SERIOUS))

    if active:
        sections.append(theme.section_heading("Active opportunities", len(active)))
        sections.append(theme.render_table(COLUMNS, [
            _row(o, instance_url) for o in active
        ]))

    return greeting + scope + kpis + "\n".join(sections)


def _row(opp: dict, instance_url: str, tint: bool = False) -> dict:
    touches = opp.get("_touch_count", 0)
    last_touched = opp.get("_last_touched")
    if last_touched == "Never":
        last_touched = None
    return {
        "cells": [
            theme.opp_link(instance_url, opp.get("Id", ""), opp.get("Name", "—")),
            theme.get_nested(opp, "Account", "Name") or "—",
            theme.get_nested(opp, "Account", "PersonEmail") or "—",
            theme.get_nested(opp, "Account", "Primary_Language__pc") or "—",
            opp.get("StageName", "—"),
            theme.format_amount(opp.get("Amount")),
            theme.recency_cell(
                last_touched,
                serious_after=STALE_THRESHOLD_DAYS,
                warning_after=STALE_THRESHOLD_DAYS // 2,
            ),
            f"<strong>{touches}</strong>" if touches >= 5 else str(touches),
        ],
        "bg": theme.SERIOUS_TINT if tint else None,
    }
