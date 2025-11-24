import json
import os
import csv
import io
import re
from datetime import datetime
import boto3
from botocore.config import Config
from urllib.parse import urlencode

# S3 client with sane timeouts & retries
HTTP = Config(
    retries={"max_attempts": 3, "mode": "standard"},
    read_timeout=15,
    connect_timeout=5,
)
s3 = boto3.client("s3", config=HTTP)


def http_get_json(url: str, params: dict | None = None, headers: dict | None = None) -> dict:
    """Generic HTTP GET returning JSON, with retries and timeouts."""
    from urllib3 import PoolManager
    from urllib3.util.retry import Retry
    from urllib3.util import Timeout

    pm = PoolManager(
        retries=Retry(
            total=3,
            backoff_factor=0.5,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=frozenset(["GET"]),
        ),
        timeout=Timeout(connect=5.0, read=15.0),
    )
    full_url = f"{url}?{urlencode(params, doseq=True)}" if params else url
    r = pm.request("GET", full_url, headers=headers or {})
    if r.status >= 400:
        body = r.data.decode("utf-8", errors="replace")[:500]
        raise RuntimeError(f"HTTP {r.status} for {url}: {body}")
    return json.loads(r.data.decode("utf-8"))


def fetch_open_meteo_current(lat: float, lon: float, tz: str) -> dict:
    """
    Fetch *current* weather from Open-Meteo for a single location.

    Adjust the 'current' parameter to include exactly the variables you need.
    Docs: https://open-meteo.com/en/docs
    """
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat,
        "longitude": lon,
        # Add/remove variables as needed
        "current": ",".join(
            [
                "temperature_2m",
                "precipitation",
                "wind_speed_10m",
                "weather_code",
            ]
        ),
        "timezone": tz,
    }
    return http_get_json(url, params=params, headers={"Accept": "application/json"})


def put_s3_json(bucket: str, key: str, payload: dict):
    """Write a JSON object to S3 with SSE-S3 enabled."""
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
        ServerSideEncryption="AES256",
    )


def load_stations_from_s3(bucket: str, key: str) -> list[dict]:
    """
    Load stations from a CSV in S3 and return a list of dicts.

    Expects columns named 'latitude' and 'longitude'.
    Optionally also uses 'station_id', 'name', 'address', etc.
    """
    obj = s3.get_object(Bucket=bucket, Key=key)
    body = obj["Body"].read().decode("utf-8")
    reader = csv.DictReader(io.StringIO(body))
    stations: list[dict] = []

    for row in reader:
        # Read raw coordinate fields
        lat_raw = row.get("latitude")
        lon_raw = row.get("longitude")

        # Skip rows with missing / blank coordinates
        if lat_raw is None or lon_raw is None or lat_raw == "" or lon_raw == "":
            print(f"Skipping row due to missing latitude/longitude: {row}")
            continue

        try:
            lat = float(lat_raw)
            lon = float(lon_raw)
        except ValueError as e:
            print(f"Skipping row due to invalid latitude/longitude: {row} ({e})")
            continue

        # Normalize to 'lat'/'lon' which the rest of the code uses
        row["lat"] = lat
        row["lon"] = lon
        stations.append(row)

    return stations


def lambda_handler(event, context):
    # Destination for weather snapshots
    bucket = os.environ["BUCKET_NAME"]
    prefix = os.environ.get("S3_PREFIX", "raw/weather/").rstrip("/") + "/"

    # Where the station CSV lives
    stations_bucket = os.environ.get("STATIONS_BUCKET", bucket)
    stations_key = os.environ["TEST_STATIONS_KEY"]  # e.g. "publibike/publibike_stations.csv"

    timezone = os.environ.get("TIMEZONE", "Europe/Zurich")

    # 1) Load station list (with coordinates) from CSV
    stations = load_stations_from_s3(stations_bucket, stations_key)
    if not stations:
        return {
            "statusCode": 500,
            "body": json.dumps({"error": "No stations loaded from CSV"}),
        }

    # 2) Timestamp snapshot (UTC-based; you can also use local if desired)
    now_utc = datetime.utcnow()
    ts = now_utc.strftime("%Y%m%dT%H%M%S")
    date_part = now_utc.strftime("%Y/%m/%d")

    written: list[dict] = []

    # 3) For each station: fetch *current* weather and write to S3
    for st in stations:
        lat = st["lat"]
        lon = st["lon"]

        station_id = st.get("station_id") or "unknown"   # from CSV if you have it
        station_name = st.get("name") or station_id      # fallback to id if no name

        print(f"Fetching current weather for station {station_name} at ({lat}, {lon})")

        current_weather = fetch_open_meteo_current(lat, lon, timezone)

        # Make station_name safe for S3 key (replace spaces/special chars)
        safe_station_name = re.sub(r"[^A-Za-z0-9_.-]+", "_", station_name)

        payload = {
            "station": {
                "station_id": station_id,
                "name": station_name,
                "address": st.get("address"),
                "coordinates": {"lat": lat, "lon": lon},
            },
            "ingest_metadata": {
                "timezone": timezone,
                "source": "open-meteo",
                "type": "current",
                "ingested_at": ts,
            },
            "raw": current_weather,
        }

        # Filename 
        key = f"{prefix}{date_part}/{safe_station_name}_open_meteo_current_{ts}.json"

        put_s3_json(bucket, key, payload)
        written.append({"station_id": station_id, "s3_uri": f"s3://{bucket}/{key}"})

    return {
        "statusCode": 200,
        "body": json.dumps(
            {
                "message": f"Stored current weather for {len(written)} stations (SSE-S3 enabled)",
                "results": written,
            }
        ),
    }
