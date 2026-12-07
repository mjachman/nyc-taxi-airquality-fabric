import argparse
import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import requests
from dotenv import load_dotenv

INTEGRATIONS_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(INTEGRATIONS_DIR))

from fabric_client import TAXI_COLUMNS, fetch_daily_taxi_rows

DEFAULT_START = "2025-01-01"
DEFAULT_END = "2025-01-07"
DROPBOX_UPLOAD_URL = "https://content.dropboxapi.com/2/files/upload"


def rows_to_dicts(rows: list[tuple]) -> list[dict]:
    result = []
    for row in rows:
        item = {}
        for col, val in zip(TAXI_COLUMNS, row):
            item[col] = int(val) if col == "total_trips" else str(val)
        result.append(item)
    return result


def build_payload(rows: list[dict], start: str, end: str) -> dict:
    return {
        "report_date": datetime.now(UTC).date().isoformat(),
        "period": f"{start} to {end}",
        "source": "warehouse_gold.dbo.FactTaxiDaily",
        "row_count": len(rows),
        "rows": rows,
    }


def upload_json(token: str, dropbox_path: str, payload: dict) -> dict:
    headers = {
        "Authorization": f"Bearer {token}",
        "Dropbox-API-Arg": json.dumps({"path": dropbox_path, "mode": "overwrite"}),
        "Content-Type": "application/octet-stream",
    }
    body = json.dumps(payload, indent=2)
    resp = requests.post(DROPBOX_UPLOAD_URL, headers=headers, data=body, timeout=15)
    if resp.status_code == 401:
        raise SystemExit("Dropbox token expired - generate a new token in App Console and update .env.")
    resp.raise_for_status()
    return resp.json()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", default=DEFAULT_START)
    parser.add_argument("--end", default=DEFAULT_END)
    return parser.parse_args()


def main():
    args = parse_args()
    load_dotenv(INTEGRATIONS_DIR / ".env")
    token = os.environ.get("DROPBOX_ACCESS_TOKEN", "").strip()
    if not token:
        raise SystemExit("Missing DROPBOX_ACCESS_TOKEN in integrations/.env")
    rows = rows_to_dicts(fetch_daily_taxi_rows(args.start, args.end))
    if not rows:
        raise SystemExit(f"No FactTaxiDaily rows found for {args.start} to {args.end}.")
    payload = build_payload(rows, args.start, args.end)
    remote = f"/taxi_gold_{args.start}_to_{args.end}.json"
    result = upload_json(token, remote, payload)
    print(f"Uploaded: {result['path_display']} ({payload['row_count']} rows)")


if __name__ == "__main__":
    main()
