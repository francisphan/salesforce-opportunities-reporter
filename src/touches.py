"""Count human touches (Tasks created by human users) on Salesforce records."""

from collections import defaultdict

from src import sf_client

# License types that indicate automated/non-human users
NON_HUMAN_LICENSES = {
    "Salesforce Integration",
    "Salesforce API Only System Integrations",
    "Identity",
    "Automated Process",
}

NON_HUMAN_USERNAMES = {
    "Automated Process",
}

BATCH_SIZE = 200

TASKS_SOQL_TEMPLATE = """
    SELECT Id, WhatId, CreatedById, CreatedDate
    FROM Task
    WHERE WhatId IN ({ids})
"""

USERS_SOQL_TEMPLATE = """
    SELECT Id, Name, Profile.UserLicense.Name
    FROM User
    WHERE Id IN ({ids})
"""


def _ids_csv(ids: list[str]) -> str:
    """Format IDs for SOQL IN clause: 'id1','id2','id3'."""
    return ",".join(f"'{id_}'" for id_ in ids)


def query_batched(sf_holder: list, template: str, ids: list[str]) -> list[dict]:
    """Run a SOQL query template in batches over a list of IDs."""
    results = []
    for i in range(0, len(ids), BATCH_SIZE):
        soql = template.format(ids=_ids_csv(ids[i:i + BATCH_SIZE]))
        results.extend(sf_client.query(sf_holder, soql))
    return results


def get_human_user_ids(sf_holder: list, user_ids: list[str]) -> set[str]:
    """Query users and return the set of IDs that are human (not automated)."""
    users = query_batched(sf_holder, USERS_SOQL_TEMPLATE, user_ids)
    human_ids = set()
    for user in users:
        if user.get("Name", "") in NON_HUMAN_USERNAMES:
            continue
        license_name = (
            ((user.get("Profile") or {}).get("UserLicense") or {}).get("Name", "")
        )
        if license_name in NON_HUMAN_LICENSES:
            continue
        human_ids.add(user["Id"])
    return human_ids


def count_human_touches(
    sf_holder: list, record_ids: list[str]
) -> tuple[dict[str, int], dict[str, str]]:
    """Return (touch_counts, last_touch_dates) for human Tasks on the given records.

    touch_counts: record ID -> number of human-created Tasks
    last_touch_dates: record ID -> CreatedDate string of the most recent human Task
    """
    tasks = query_batched(sf_holder, TASKS_SOQL_TEMPLATE, record_ids)

    all_user_ids = {t["CreatedById"] for t in tasks}
    human_ids = get_human_user_ids(sf_holder, list(all_user_ids)) if all_user_ids else set()

    touch_counts: dict[str, int] = defaultdict(int)
    last_touch_dates: dict[str, str] = {}
    for t in tasks:
        if t["CreatedById"] not in human_ids:
            continue
        record_id = t["WhatId"]
        touch_counts[record_id] += 1
        created = t.get("CreatedDate")
        if created and created > last_touch_dates.get(record_id, ""):
            last_touch_dates[record_id] = created

    return dict(touch_counts), last_touch_dates
