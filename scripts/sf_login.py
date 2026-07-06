#!/usr/bin/env python3
"""One-time interactive Salesforce OAuth login.

Opens a browser login (prints the URL), captures the callback on
localhost:8400, and saves the new access + refresh token to .token_cache.json.

After logging in, update the GitHub Actions secrets so CI can authenticate:

    gh secret set SF_REFRESH_TOKEN --body "<refresh_token from .token_cache.json>"
    gh secret set SF_INSTANCE_URL --body "<instance_url from .token_cache.json>"
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from dotenv import load_dotenv

load_dotenv(Path(__file__).parent.parent / ".env")

from src import sf_client


def main():
    sf = sf_client._auth_oauth()
    print(f"\nLogged in to {sf.sf_instance}")

    cache = json.loads(sf_client.TOKEN_CACHE.read_text())
    if cache.get("refresh_token"):
        print(f"Refresh token saved to {sf_client.TOKEN_CACHE}")
        print("\nNow update the GitHub secrets:")
        print('  gh secret set SF_REFRESH_TOKEN --body "<refresh_token>"')
        print('  gh secret set SF_INSTANCE_URL --body "<instance_url>"')
    else:
        print("WARNING: no refresh token returned — check the Connected App's "
              "OAuth scopes include refresh_token/offline_access.")


if __name__ == "__main__":
    main()
