"""Shared Vines-branded building blocks for HTML report emails.

Everything is table-based with inline styles so it renders correctly in
Gmail and Outlook (no flexbox, no external CSS).
"""

from datetime import datetime, timezone
from html import escape

# ── Brand tokens ─────────────────────────────────────────────────────────────
BURGUNDY_DARK = "#4A0E0E"
BURGUNDY = "#722F37"
CREAM = "#f0ece4"
CREAM_BORDER = "#d4c5a9"

INK = "#2c3034"          # primary text
INK_SECONDARY = "#555555"
INK_MUTED = "#6b7075"    # dark enough for 11px labels on white
BORDER = "#e8e8e8"
ZEBRA = "#fafafa"
PAGE_BG = "#f2f0ec"

# Status (always paired with a label, never color alone)
SERIOUS = "#c0392b"       # overdue / never touched
SERIOUS_TINT = "#fdedec"
WARNING = "#8a6d08"       # aging (text-safe dark amber)
WARNING_FILL = "#b7950b"  # amber for fills/headers
WARNING_TINT = "#fdf6e3"
GOOD = "#1e8449"
GOOD_TINT = "#eafaf1"

STATUS = {
    "serious": {"text": SERIOUS, "tint": SERIOUS_TINT},
    "warning": {"text": WARNING, "tint": WARNING_TINT},
    "good": {"text": GOOD, "tint": GOOD_TINT},
    None: {"text": INK, "tint": "#f7f7f5"},
}

FONT = "'Segoe UI',Arial,Helvetica,sans-serif"


# ── Formatting helpers ───────────────────────────────────────────────────────
def format_amount(amount) -> str:
    """Full dollar amount for table cells: $12,345."""
    if amount is None:
        return "—"
    return f"${amount:,.0f}"


def format_amount_compact(amount) -> str:
    """Compact dollar amount for stat tiles: $1.2M / $340K / $950."""
    if amount is None:
        return "—"
    if amount >= 1_000_000:
        return f"${amount / 1_000_000:.1f}M"
    if amount >= 10_000:
        return f"${amount / 1_000:.0f}K"
    if amount >= 1_000:
        return f"${amount / 1_000:.1f}K"
    return f"${amount:,.0f}"


def format_date(dt_str) -> str:
    if not dt_str:
        return "—"
    return f'<span style="white-space:nowrap;">{str(dt_str)[:10]}</span>'


def days_since(dt_str) -> int | None:
    """Whole days since a YYYY-MM-DD(-ish) date string, or None."""
    if not dt_str:
        return None
    try:
        then = datetime.strptime(str(dt_str)[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - then).days
    except (ValueError, TypeError):
        return None


def get_nested(record: dict, *keys, default=""):
    """Safely traverse nested dicts (e.g. Owner.Name from SOQL relationship queries)."""
    val = record
    for key in keys:
        if not isinstance(val, dict):
            return default
        val = val.get(key)
        if val is None:
            return default
    return val


def escape_values(data):
    """Copy of Salesforce data (records, lists, dicts keyed by email) with all text HTML-escaped.

    Renderers call this once on what they are given, so cells can be built as plain f-strings.
    """
    if isinstance(data, str):
        return escape(data)
    if isinstance(data, dict):
        return {escape_values(k): escape_values(v) for k, v in data.items()}
    if isinstance(data, (list, tuple)):
        return [escape_values(v) for v in data]
    return data


def opp_link(instance_url: str, opp_id: str, name: str) -> str:
    if not (instance_url and opp_id):
        return name
    return (
        f'<a href="{instance_url}/lightning/r/Opportunity/{opp_id}/view" '
        f'style="color:{BURGUNDY};text-decoration:none;font-weight:600;">{name}</a>'
    )


# ── Components ───────────────────────────────────────────────────────────────
def render_shell(title: str, subtitle: str, body_html: str, footer_note: str = "") -> str:
    """Branded outer frame: header band, white card, footer."""
    footer = footer_note or (
        "This is an automated report from The Vines of Mendoza. "
        "Contact your administrator if you wish to unsubscribe."
    )
    return f"""\
<!DOCTYPE html>
<html>
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"></head>
<body style="margin:0;padding:0;background:{PAGE_BG};">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:{PAGE_BG};">
  <tr><td align="center" style="padding:24px 12px;">
    <table role="presentation" width="860" cellpadding="0" cellspacing="0"
           style="width:860px;max-width:100%;background:#ffffff;border-radius:8px;overflow:hidden;">
      <tr>
        <td bgcolor="{BURGUNDY_DARK}"
            style="background:{BURGUNDY_DARK};background:linear-gradient(135deg,{BURGUNDY_DARK},{BURGUNDY});padding:28px 36px;">
          <div style="font-family:{FONT};font-size:21px;font-weight:600;color:#ffffff;">{title}</div>
          <div style="font-family:{FONT};font-size:13px;color:#e6d9d5;margin-top:4px;">{subtitle}</div>
        </td>
      </tr>
      <tr>
        <td style="padding:26px 36px 34px;font-family:{FONT};color:{INK};">
{body_html}
        </td>
      </tr>
      <tr>
        <td style="padding:18px 36px;background:#f8f8f6;border-top:1px solid {BORDER};
                   font-family:{FONT};font-size:11px;color:{INK_MUTED};">
          {footer}
        </td>
      </tr>
    </table>
  </td></tr>
</table>
</body>
</html>"""


def kpi_row(tiles: list[dict]) -> str:
    """Email-safe KPI row. Each tile: {label, value, tone: None|'serious'|'warning'|'good'}.

    Values stay in ink unless the tile carries a status tone, in which case the
    tinted card + colored value + label all reinforce the same state.
    """
    cells = []
    width = round(100 / len(tiles))
    for tile in tiles:
        tone = STATUS[tile.get("tone")]
        value_color = tone["text"] if tile.get("tone") else INK
        cells.append(f"""\
        <td width="{width}%" style="padding:0 6px;">
          <table role="presentation" width="100%" cellpadding="0" cellspacing="0">
            <tr><td style="background:{tone['tint']};border-radius:8px;padding:16px 12px;text-align:center;">
              <div style="font-family:{FONT};font-size:26px;font-weight:700;color:{value_color};">{tile['value']}</div>
              <div style="font-family:{FONT};font-size:11px;color:{INK_MUTED};text-transform:uppercase;
                          letter-spacing:0.5px;margin-top:4px;">{tile['label']}</div>
            </td></tr>
          </table>
        </td>""")
    cells_html = "\n".join(cells)
    return f"""\
    <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="margin:0 -6px 22px;">
      <tr>
{cells_html}
      </tr>
    </table>"""


def section_heading(text: str, count: int | None = None, tone: str | None = None) -> str:
    color = STATUS[tone]["text"] if tone else INK
    suffix = f' <span style="color:{INK_MUTED};font-weight:500;">({count})</span>' if count is not None else ""
    return (
        f'<h3 style="font-family:{FONT};color:{color};font-size:15px;margin:26px 0 4px;">'
        f"{text}{suffix}</h3>"
    )


def scope_note(text: str) -> str:
    return (
        f'<p style="font-family:{FONT};color:{INK_MUTED};font-size:12px;'
        f'font-style:italic;margin:0 0 14px;">{text}</p>'
    )


def recency_cell(dt_str, *, serious_after: int, warning_after: int = 0) -> str:
    """Render a 'last touched/activity' cell as date + colored age, worded not color-alone."""
    days = days_since(dt_str)
    if days is None:
        return f'<span style="color:{SERIOUS};font-weight:600;">Never</span>'
    if days >= serious_after:
        color, weight = SERIOUS, 600
    elif warning_after and days >= warning_after:
        color, weight = WARNING, 600
    else:
        color, weight = INK_MUTED, 400
    return (
        f"{format_date(dt_str)} "
        f'<span style="color:{color};font-weight:{weight};white-space:nowrap;">({days}d ago)</span>'
    )


def render_table(columns: list[dict], rows: list[dict], header_bg: str = BURGUNDY) -> str:
    """Data table. columns: [{label, align?}] · rows: [{cells: [html,…], bg?}]."""
    ths = []
    aligns = []
    for col in columns:
        align = col.get("align", "left")
        aligns.append(align)
        ths.append(
            f'<th style="font-family:{FONT};padding:9px 12px;text-align:{align};'
            f'font-size:12px;font-weight:600;white-space:nowrap;">{col["label"]}</th>'
        )
    trs = []
    for i, row in enumerate(rows):
        bg = row.get("bg") or (ZEBRA if i % 2 == 0 else "#ffffff")
        tds = []
        for cell, align in zip(row["cells"], aligns):
            tds.append(
                f'<td style="font-family:{FONT};padding:8px 12px;border-bottom:1px solid {BORDER};'
                f'text-align:{align};font-size:13px;color:{INK_SECONDARY};">{cell}</td>'
            )
        trs.append(f'      <tr style="background:{bg};">{"".join(tds)}</tr>')
    rows_html = "\n".join(trs)
    return f"""\
    <table role="presentation" width="100%" cellpadding="0" cellspacing="0"
           style="border-collapse:collapse;margin:10px 0 6px;">
      <thead><tr style="background:{header_bg};color:#ffffff;">{"".join(ths)}</tr></thead>
      <tbody>
{rows_html}
      </tbody>
    </table>"""


def empty_state(message: str) -> str:
    return f"""\
    <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="margin:18px 0;">
      <tr><td style="background:{GOOD_TINT};border:1px solid #bfe8d2;border-radius:8px;
                     padding:22px;text-align:center;font-family:{FONT};
                     font-size:14px;color:{INK_SECONDARY};">{message}</td></tr>
    </table>"""
