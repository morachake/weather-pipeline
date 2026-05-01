"""AWS Lambda handler that pulls current weather from OpenWeather and lands it in S3.

Triggered hourly by an EventBridge schedule. Each invocation writes one
newline-delimited JSON file under
    s3://<bucket>/raw/weather/year=YYYY/month=MM/day=DD/weather_HHMMSS.json

The Hive-style partitioning keeps Athena scans cheap. After writing the file,
the handler optionally calls Glue to add the new partition so Athena finds the
data without a manual `MSCK REPAIR TABLE`.
"""

from __future__ import annotations

import utils.clients
import utils.http_session
import utils.transport
import utils.session
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import requests

logger = logging.getLogger()
logger.setLevel(logging.INFO)

BASE_URL = "https://api.openweathermap.org/data/2.5/weather"

BUCKET = os.environ["S3_BUCKET"]
API_KEY = os.environ["OPENWEATHER_API_KEY"]
GLUE_DATABASE = os.environ.get("GLUE_DATABASE", "weather_db")
GLUE_TABLE = os.environ.get("GLUE_TABLE", "weather_raw")
REGISTER_PARTITIONS = os.environ.get("REGISTER_PARTITIONS", "true").lower() == "true"

s3 = boto3.client("s3")
glue = boto3.client("glue")

CITIES_FILE = Path(__file__).parent / "cities.json"


def load_cities() -> list[dict[str, Any]]:
    with open(CITIES_FILE, "r", encoding="utf-8") as fh:
        return json.load(fh)


def fetch_weather(city: dict[str, Any], now: datetime) -> dict[str, Any]:
    params = {
        "lat": city["lat"],
        "lon": city["lon"],
        "appid": API_KEY,
        "units": "metric",
    }
    response = requests.get(BASE_URL, params=params, timeout=15)
    response.raise_for_status()
    data = response.json()
    return {
        "city_name": city["name"],
        "temperature_c": data["main"]["temp"],
        "feels_like_c": data["main"]["feels_like"],
        "humidity_pct": data["main"]["humidity"],
        "pressure_hpa": data["main"]["pressure"],
        "wind_speed_ms": data["wind"]["speed"],
        "wind_deg": data["wind"].get("deg"),
        "cloud_cover_pct": data.get("clouds", {}).get("all"),
        "weather_condition": data["weather"][0]["main"],
        "weather_description": data["weather"][0]["description"],
        "ingested_at": now.isoformat(),
    }


def _partition_prefix(now: datetime) -> str:
    return (
        f"raw/weather/"
        f"year={now.year}/month={now.month:02d}/day={now.day:02d}/"
    )


def register_partition_if_needed(now: datetime) -> None:
    """Add today's partition to the Glue table if it doesn't already exist.

    Idempotent — a 409 AlreadyExistsException is treated as success.
    """
    location = f"s3://{BUCKET}/{_partition_prefix(now)}"
    values = [str(now.year), f"{now.month:02d}", f"{now.day:02d}"]

    try:
        glue.get_partition(
            DatabaseName=GLUE_DATABASE,
            TableName=GLUE_TABLE,
            PartitionValues=values,
        )
        return
    except glue.exceptions.EntityNotFoundException:
        pass

    try:
        table = glue.get_table(DatabaseName=GLUE_DATABASE, Name=GLUE_TABLE)["Table"]
        storage_descriptor = dict(table["StorageDescriptor"])
        storage_descriptor["Location"] = location

        glue.create_partition(
            DatabaseName=GLUE_DATABASE,
            TableName=GLUE_TABLE,
            PartitionInput={
                "Values": values,
                "StorageDescriptor": storage_descriptor,
            },
        )
        logger.info("Registered Glue partition %s", values)
    except glue.exceptions.AlreadyExistsException:
        pass
    except Exception:
        logger.exception("Failed to register Glue partition; continuing")


def lambda_handler(event, context):  # noqa: ARG001 - Lambda signature
    now = datetime.now(timezone.utc)
    cities = load_cities()
    records: list[dict[str, Any]] = []

    for city in cities:
        try:
            records.append(fetch_weather(city, now))
        except requests.RequestException:
            logger.exception("Failed to fetch weather for %s", city["name"])

    if not records:
        logger.warning("No records produced; nothing to write to S3")
        return {"statusCode": 204, "records_written": 0}

    key = f"{_partition_prefix(now)}weather_{now.strftime('%H%M%S')}.json"
    body = "\n".join(json.dumps(r) for r in records).encode("utf-8")

    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=body,
        ContentType="application/json",
    )
    logger.info("Wrote %d records to s3://%s/%s", len(records), BUCKET, key)

    if REGISTER_PARTITIONS:
        register_partition_if_needed(now)

    return {
        "statusCode": 200,
        "records_written": len(records),
        "s3_key": key,
    }
