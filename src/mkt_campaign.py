"""Shared data layer for the MKT Campaign follow-up reports (PV campaign vineyard opps)."""

from src import sf_client, touches

SERVICE_TYPE = "TVOM Vineyards"
LEAD_SOURCE = "Internal - MKT Campaign"
CAMPAIGN_START = "2026-03-31T00:00:00Z"

OPPS_SOQL = f"""
    SELECT Id, Name, StageName, Amount, OwnerId, Owner.Name, Owner.Email,
           AccountId, Account.Name, LeadSource, LastActivityDate, CreatedDate
    FROM Opportunity
    WHERE IsClosed = false AND Service__c = '{SERVICE_TYPE}'
      AND LeadSource = '{LEAD_SOURCE}'
      AND CreatedDate >= {CAMPAIGN_START}
      AND (NOT Name LIKE '%Test%')
    ORDER BY Owner.Name, StageName
"""


def fetch_mkt_campaign_data(sf_holder: list) -> tuple[list[dict], dict[str, int]]:
    """Fetch MKT Campaign opps enriched with human-touch data.

    Each opp gains:
      _touch_count: number of human-created Tasks
      _last_touch_date: CreatedDate of the most recent human Task (or None)
    """
    opps = sf_client.query(sf_holder, OPPS_SOQL)
    if not opps:
        return [], {}

    touch_counts, last_touch_dates = touches.count_human_touches(
        sf_holder, [o["Id"] for o in opps]
    )

    for opp in opps:
        opp["_touch_count"] = touch_counts.get(opp["Id"], 0)
        opp["_last_touch_date"] = last_touch_dates.get(opp["Id"])

    return opps, touch_counts
