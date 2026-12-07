import argparse
import os
import sys
import time
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

import pyodbc
import requests
from dotenv import load_dotenv
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
from influxdb_client.rest import ApiException

INTEGRATIONS_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(INTEGRATIONS_DIR))

from fabric_client import fetch_hourly_trip_counts

ENV_PATH = INTEGRATIONS_DIR / ".env"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
WEATHER_METRICS = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"
ARCHIVE_METRICS = "temperature_2m,precipitation,wind_speed_10m"
NYC_LAT = 40.7128
NYC_LON = -74.0060


def classify_driving(temp_c: float, precip_mm: float, wind_kmh: float) -> str:
    if precip_mm > 0.0:
        return "Rainy"
    if temp_c <= 0.0:
        return "Freezing"
    if wind_kmh >= 30.0:
        return "Windy"
    return "Good"


def compute_impact_from_history(
    taxi_by_hour: dict[str, int], hourly_weather: dict
) -> tuple[int, dict[str, float]]:
    """Compute empirical avg hourly trips and % delta vs Good weather hours."""
    buckets: dict[str, list[int]] = defaultdict(list)
    cols = zip(
        hourly_weather["time"],
        hourly_weather["temperature_2m"],
        hourly_weather["precipitation"],
        hourly_weather["wind_speed_10m"],
    )
    for hour_ts, tc, pr, ws in cols:
        if hour_ts in taxi_by_hour and None not in (tc, pr, ws):
            buckets[classify_driving(tc, pr, ws)].append(taxi_by_hour[hour_ts])
    all_vals = []
    for vals in buckets.values():
        all_vals.extend(vals)
    if not all_vals:
        return 0, {}
    overall_avg = round(sum(all_vals) / len(all_vals))
    good_vals = buckets.get("Good", [])
    if not good_vals:
        return overall_avg, {}
    good_avg = sum(good_vals) / len(good_vals)
    impact = {}
    for cond, vals in buckets.items():
        if vals:
            cond_avg = sum(vals) / len(vals)
            impact[cond] = round((cond_avg - good_avg) / good_avg * 100.0, 1)
    return overall_avg, impact


def load_empirical_baselines() -> tuple[int, dict[str, float]]:
    taxi_by_hour = fetch_hourly_trip_counts()
    if not taxi_by_hour:
        return 0, {}
    days = [ts[:10] for ts in taxi_by_hour]
    resp = requests.get(
        OPEN_METEO_ARCHIVE_URL,
        params={
            "latitude": NYC_LAT,
            "longitude": NYC_LON,
            "start_date": min(days),
            "end_date": max(days),
            "hourly": ARCHIVE_METRICS,
            "timezone": "America/New_York",
        },
        timeout=30,
    )
    resp.raise_for_status()
    return compute_impact_from_history(taxi_by_hour, resp.json()["hourly"])


def build_point(
    ts: datetime,
    temp_c: float,
    humidity: float,
    precip_mm: float,
    wind_kmh: float,
    baseline_trips: int | None = None,
    impact_by_cond: dict[str, float] | None = None,
) -> Point:
    is_rainy = 1 if precip_mm > 0.0 else 0
    condition = classify_driving(temp_c, precip_mm, wind_kmh)
    point = (
        Point("nyc_weather")
        .tag("city", "New York")
        .tag("driving_condition", condition)
        .field("temp_c", float(temp_c))
        .field("humidity_pct", float(humidity))
        .field("precipitation_mm", float(precip_mm))
        .field("wind_kmh", float(wind_kmh))
        .field("is_rainy", is_rainy)
        .time(ts)
    )
    if baseline_trips is not None:
        point = point.field("taxi_baseline_trips", int(baseline_trips))
    if impact_by_cond is not None:
        point = point.field("est_demand_impact_pct", float(impact_by_cond.get(condition, 0.0)))
    return point


def fetch_open_meteo(extra_params: dict) -> dict:
    params = {"latitude": NYC_LAT, "longitude": NYC_LON}
    params.update(extra_params)
    resp = requests.get(OPEN_METEO_URL, params=params, timeout=15)
    resp.raise_for_status()
    return resp.json()


def fetch_current_weather(
    baseline_trips: int | None = None, impact_by_cond: dict[str, float] | None = None
) -> tuple[Point, str]:
    cur = fetch_open_meteo({"current": WEATHER_METRICS})["current"]
    temp_c = cur["temperature_2m"]
    precip_mm = cur["precipitation"]
    wind_kmh = cur["wind_speed_10m"]
    cond = classify_driving(temp_c, precip_mm, wind_kmh)
    impact = impact_by_cond.get(cond, 0.0) if impact_by_cond else 0.0
    summary = f"NYC {temp_c:.1f}C | {cond} | base={baseline_trips or 0}/h ({impact:+.1f}%)"
    point = build_point(
        datetime.now(UTC),
        temp_c,
        cur["relative_humidity_2m"],
        precip_mm,
        wind_kmh,
        baseline_trips=baseline_trips,
        impact_by_cond=impact_by_cond,
    )
    return point, summary


def fetch_past_24h_weather(
    baseline_trips: int | None = None, impact_by_cond: dict[str, float] | None = None
) -> list[Point]:
    hourly = fetch_open_meteo(
        {"hourly": WEATHER_METRICS, "past_days": 1, "forecast_days": 1}
    )["hourly"]
    now_utc = datetime.now(UTC)
    cols = zip(
        hourly["time"],
        hourly["temperature_2m"],
        hourly["relative_humidity_2m"],
        hourly["precipitation"],
        hourly["wind_speed_10m"],
    )
    points = []
    for t_str, tc, hum, pr, ws in cols:
        if None in (tc, hum, pr, ws):
            continue
        ts = datetime.fromisoformat(t_str).replace(tzinfo=UTC)
        if ts <= now_utc:
            points.append(build_point(ts, tc, hum, pr, ws, baseline_trips, impact_by_cond))
    return points


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Stream NYC weather to InfluxDB.")
    parser.add_argument("--interval", type=int, default=30)
    parser.add_argument("--backfill", action="store_true")
    parser.add_argument("--once", action="store_true")
    return parser.parse_args()


def stream_loop(
    write_api,
    bucket: str,
    org: str,
    args: argparse.Namespace,
    baseline_trips: int,
    impact_by_cond: dict[str, float],
):
    print(f"Streaming live NYC weather every {args.interval}s (Ctrl+C to stop)...")
    while True:
        try:
            point, summary = fetch_current_weather(baseline_trips, impact_by_cond)
            write_api.write(bucket=bucket, org=org, record=point)
            stamp = datetime.now().strftime("%H:%M:%S")
            print(f"[{stamp}] {summary} -> InfluxDB '{bucket}'.")
        except (requests.RequestException, ApiException, OSError) as exc:
            print(f"Weather stream error, retrying in {args.interval}s: {exc}")
        if args.once:
            break
        time.sleep(args.interval)


def main():
    load_dotenv(ENV_PATH)
    args = parse_args()
    try:
        baseline_trips, impact_by_cond = load_empirical_baselines()
    except (pyodbc.Error, requests.RequestException, OSError, RuntimeError) as exc:
        raise SystemExit(f"Startup baseline error: {exc}")
    print(f"Loaded baseline: {baseline_trips} avg trips/h, impact={impact_by_cond}")
    url, token = os.environ["INFLUXDB_URL"], os.environ["INFLUXDB_TOKEN"]
    org, bucket = os.environ["INFLUXDB_ORG"], os.environ["INFLUXDB_BUCKET"]
    with InfluxDBClient(url=url, token=token, org=org) as client:
        write_api = client.write_api(write_options=SYNCHRONOUS)
        if args.backfill:
            history = fetch_past_24h_weather(baseline_trips, impact_by_cond)
            write_api.write(bucket=bucket, org=org, record=history)
            print(f"Backfilled {len(history)} hourly NYC weather points.")
        stream_loop(write_api, bucket, org, args, baseline_trips, impact_by_cond)


if __name__ == "__main__":
    main()
