import os
import struct
from pathlib import Path

import pyodbc
from azure.identity import (
    AuthenticationRecord,
    InteractiveBrowserCredential,
    TokenCachePersistenceOptions,
)
from dotenv import load_dotenv

SQL_SCOPE = "https://database.windows.net/.default"
SQL_COPT_SS_ACCESS_TOKEN = 1256
ENV_PATH = Path(__file__).resolve().parent / ".env"
AUTH_RECORD_PATH = Path(__file__).resolve().parent / ".auth_record.json"

DAILY_TAXI_SQL = """
SELECT
    CAST(date_key AS VARCHAR(10)) AS trip_date,
    SUM(trip_count) AS total_trips,
    CAST(SUM(total_distance) AS DECIMAL(18, 2)) AS total_distance_mi,
    CAST(SUM(total_amount_usd) AS DECIMAL(18, 2)) AS total_revenue_usd,
    CAST(SUM(total_amount_eur) AS DECIMAL(18, 2)) AS total_revenue_eur
FROM dbo.FactTaxiDaily
WHERE date_key BETWEEN ? AND ?
GROUP BY date_key
ORDER BY date_key
"""

TAXI_COLUMNS = [
    "trip_date",
    "total_trips",
    "total_distance_mi",
    "total_revenue_usd",
    "total_revenue_eur",
]

HOURLY_TAXI_SQL = """
SELECT
    CAST(date_key AS VARCHAR(10)) AS date_key,
    hour_key,
    location_id,
    trip_count,
    CAST(total_duration_min AS DECIMAL(14, 2)) AS total_duration_min,
    CAST(total_amount_usd AS DECIMAL(14, 2)) AS total_amount_usd
FROM dbo.FactTaxiHourly
WHERE date_key BETWEEN ? AND ?
"""

HOURLY_TAXI_COLUMNS = [
    "date_key",
    "hour_key",
    "location_id",
    "trip_count",
    "total_duration_min",
    "total_amount_usd",
]

AIR_QUALITY_SQL = """
SELECT
    CAST([date] AS VARCHAR(10)) AS aq_date,
    sensor_id,
    CAST(avg_value AS DECIMAL(12, 4)) AS avg_value,
    observed_count,
    CAST(percent_coverage AS DECIMAL(5, 2)) AS percent_coverage
FROM dbo.FactAirQualityDaily
WHERE [date] BETWEEN ? AND ?
"""

AIR_QUALITY_COLUMNS = [
    "aq_date",
    "sensor_id",
    "avg_value",
    "observed_count",
    "percent_coverage",
]

_CACHE = TokenCachePersistenceOptions(
    name="fabric_integration_cache",
    allow_unencrypted_storage=True,
)
_RECORD = (
    AuthenticationRecord.deserialize(AUTH_RECORD_PATH.read_text(encoding="utf-8"))
    if AUTH_RECORD_PATH.exists()
    else None
)
_CRED = InteractiveBrowserCredential(
    cache_persistence_options=_CACHE,
    authentication_record=_RECORD,
)


def get_token_struct() -> bytes:
    """Acquire cached Entra ID token formatted for ODBC Driver 18."""
    if not AUTH_RECORD_PATH.exists():
        record = _CRED.authenticate(scopes=[SQL_SCOPE])
        AUTH_RECORD_PATH.write_text(record.serialize(), encoding="utf-8")
    raw = _CRED.get_token(SQL_SCOPE).token.encode("UTF-16-LE")
    return struct.pack(f"<I{len(raw)}s", len(raw), raw)


def build_conn_str() -> str:
    """Build ODBC Driver 18 connection string from .env settings."""
    load_dotenv(ENV_PATH)
    server = os.environ["FABRIC_SQL_SERVER"]
    database = os.environ["FABRIC_DATABASE"]
    return (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server={server},1433;Database={database};"
        "Encrypt=yes;TrustServerCertificate=no;"
    )


def fetch_daily_taxi_rows(start: str, end: str) -> list[tuple]:
    """Query daily taxi metrics from Fabric warehouse_gold."""
    attrs = {SQL_COPT_SS_ACCESS_TOKEN: get_token_struct()}
    with pyodbc.connect(build_conn_str(), attrs_before=attrs, timeout=30) as conn:
        return conn.cursor().execute(DAILY_TAXI_SQL, start, end).fetchall()


def fetch_all_gold_facts(start: str, end: str) -> dict[str, list[tuple]]:
    """Query all three Gold Fact tables in a single Fabric ODBC session."""
    attrs = {SQL_COPT_SS_ACCESS_TOKEN: get_token_struct()}
    with pyodbc.connect(build_conn_str(), attrs_before=attrs, timeout=30) as conn:
        cur = conn.cursor()
        return {
            "FactTaxiDaily": cur.execute(DAILY_TAXI_SQL, start, end).fetchall(),
            "FactTaxiHourly": cur.execute(HOURLY_TAXI_SQL, start, end).fetchall(),
            "FactAirQualityDaily": cur.execute(AIR_QUALITY_SQL, start, end).fetchall(),
        }


def fetch_hourly_trip_counts() -> dict[str, int]:
    """Query hourly NYC taxi trip counts from Fabric warehouse_gold."""
    sql = """
    SELECT CAST(date_key AS VARCHAR(10)) AS trip_date, hour_key, SUM(trip_count) AS trips
    FROM dbo.FactTaxiHourly
    GROUP BY date_key, hour_key
    """
    attrs = {SQL_COPT_SS_ACCESS_TOKEN: get_token_struct()}
    with pyodbc.connect(build_conn_str(), attrs_before=attrs, timeout=30) as conn:
        rows = conn.cursor().execute(sql).fetchall()
        return {f"{r[0]}T{int(r[1]):02d}:00": int(r[2]) for r in rows if r[2] is not None}
