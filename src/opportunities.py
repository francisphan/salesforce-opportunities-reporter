"""Query open Salesforce Opportunities and count human touches (Tasks only)."""

from datetime import datetime, timezone, timedelta

from src import sf_client, touches

STALE_THRESHOLD_DAYS = 60  # 2 months

OPEN_OPPS_SOQL = """
    SELECT Id, Name, StageName, Amount,
           OwnerId, Owner.Name, Owner.Email,
           AccountId, Account.Name, Account.PersonEmail,
           Account.Primary_Language__pc, LastModifiedDate
    FROM Opportunity
    WHERE IsClosed = false
      AND CreatedDate >= LAST_N_MONTHS:6
      AND (NOT Name LIKE '%TVG%')
    ORDER BY LastModifiedDate DESC
"""


def _parse_sf_datetime(dt_str: str) -> datetime:
    """Parse a Salesforce datetime string to a timezone-aware datetime."""
    # Salesforce formats: 2025-12-01T11:54:37.000+0000 or ...Z
    if dt_str.endswith("Z"):
        dt_str = dt_str[:-1] + "+00:00"
    elif dt_str.endswith("+0000"):
        dt_str = dt_str[:-5] + "+00:00"
    return datetime.fromisoformat(dt_str)


def get_human_touched_opportunities(sf_holder: list) -> list[dict]:
    """Return all open opportunities (last 6 months, excluding TVG), enriched with touch data.

    Each opportunity is enriched with:
      _touch_count: int — number of human Tasks (0 if none)
      _last_touched: str — ISO date of most recent human Task, or "Never"
      _is_stale: bool — True if last touch was > 2 months ago or never touched
      Owner.Email: str — owner's email for per-person routing
    """
    opps = sf_client.query(sf_holder, OPEN_OPPS_SOQL)
    if not opps:
        return []

    touch_counts, last_touch = touches.count_human_touches(
        sf_holder, [o["Id"] for o in opps]
    )

    now = datetime.now(timezone.utc)
    stale_cutoff = now - timedelta(days=STALE_THRESHOLD_DAYS)

    for opp in opps:
        opp_id = opp["Id"]
        opp["_touch_count"] = touch_counts.get(opp_id, 0)
        if opp_id in last_touch:
            opp["_last_touched"] = last_touch[opp_id][:10]  # YYYY-MM-DD
            last_dt = _parse_sf_datetime(last_touch[opp_id])
            opp["_is_stale"] = last_dt < stale_cutoff
        else:
            opp["_last_touched"] = "Never"
            opp["_is_stale"] = True  # no touches at all = needs attention

    # Sort: stale first (high priority), then by touch count descending
    opps.sort(key=lambda o: (not o["_is_stale"], -o["_touch_count"]))
    return opps
