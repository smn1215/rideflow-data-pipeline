"""
RideFlow Capstone — Pricing API extractor.

Calls the paginated /v1/pricing-rules endpoint and loops over pages via
next_page until it is null, returning every pricing row. Designed to run
against mock_pricing_api.py locally (swap API_URL for the real endpoint
in production).

Run standalone:
    python extract_pricing.py

Or import extract_all_pricing_rules() from an Airflow task.
"""
import os

import requests

# Override with PRICING_API_URL (the Airflow containers point at the mock-api service).
API_URL = os.environ.get("PRICING_API_URL", "http://127.0.0.1:5000/v1/pricing-rules")


def extract_all_pricing_rules(api_url: str = API_URL) -> list[dict]:
    """Loop over every page of the pricing API until next_page is null.

    Returns a flat list of pricing rule dicts, e.g.:
        {"city_code": "NYC", "vehicle_type": "scooter", "base_fare_usd": 1.0, ...}
    """
    rows: list[dict] = []
    page = 1

    while page is not None:
        resp = requests.get(api_url, params={"page": page}, timeout=10)
        resp.raise_for_status()
        payload = resp.json()

        page_rows = payload.get("results", [])
        rows.extend(page_rows)

        print(f"  page {payload['page']}/{payload['total_pages']}: "
              f"+{len(page_rows)} rows (running total: {len(rows)})")

        page = payload.get("next_page")  # None/null -> loop ends

    return rows


if __name__ == "__main__":
    print("Extracting pricing rules...")
    all_rows = extract_all_pricing_rules()
    print(f"\nDone. Extracted {len(all_rows)} total pricing rules.")
    print("Sample row:", all_rows[0] if all_rows else "none")