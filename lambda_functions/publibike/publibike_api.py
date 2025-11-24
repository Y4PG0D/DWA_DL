import json
import os
import csv
import io
import re
from datetime import datetime
from zoneinfo import ZoneInfo
from urllib.parse import urlencode

import boto3
from botocore.config import Config

HTTP = Config(
    retries={"max_attempts": 3, "mode": "standard"},
    read_timeout=15,
    connect_timeout=5,
)

s3 = boto3.client("s3", config=HTTP)

BASE = "https://api.publibike.ch/v1"
HEADERS = {
    "Accept": "application/json",
    "User-Agent": "Publibike-DWH-Lambda/1.0 (+edu)"
}

# ---------- HTTP helper ----------

def http_get_json(url: str, params: dict | None = None, headers: dict | None = None) -> dict:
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

# ---------- Publibike helpers ----------

def fetch_publibike_station_detail(station_id: str) -> dict:
    """Fetch detailed station info, including vehicles, for a single station."""
    detail_url = f"{BASE}/public/stations/{station_id}"
    return http_get_json(detail_url, headers=HEADERS)

# ---------- CSV loader (from S3) ----------

def load_station_ids_from_s3(bucket: str, key: str) -> list[dict]:
    """
    Load Publibike stations from a CSV in S3.

    Expects header like:
      id,name,city,zip,address,latitude,longitude,...
    """
    obj = s3.get_object(Bucket=bucket, Key=key)
    body = obj["Body"].read().decode("utf-8")
    reader = csv.DictReader(io.StringIO(body))

    # Strip UTF-8 BOM from the first column name if present
    if reader.fieldnames and reader.fieldnames[0].startswith("\ufeff"):
        reader.fieldnames[0] = reader.fieldnames[0].lstrip("\ufeff")

    print("CSV columns detected:", reader.fieldnames)

    stations: list[dict] = []

    for row in reader:
        sid_raw = row.get("id")          # first column: 251
        name = row.get("name")           # second column: Kornhausplatz

        if not sid_raw:
            print("Skipping row without id:", row)
            continue

        station_id = str(sid_raw).strip()   # "251" as string, safe for URL

        stations.append({
            "station_id": station_id,
            "name": name,
        })

    print(f"Loaded {len(stations)} stations from CSV")
    return stations

# ---------- S3 helper ----------

def put_s3_json(bucket: str, key: str, payload: dict):
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
        ServerSideEncryption="AES256",
    )

# ---------- Lambda handler ----------

def lambda_handler(event, context):
    bucket = os.environ["BUCKET_NAME"]
    prefix = os.environ.get("S3_PREFIX", "raw/publibike/vehicles/").rstrip("/") + "/"

    # CSV is in the same bucket
    stations_bucket = bucket
    stations_key = os.environ["STATIONS_KEY"]   # or STATIONS_KEY in prod

    timezone = os.environ.get("TIMEZONE", "Europe/Zurich")

    # 1) Load station ids + names from CSV
    csv_stations = load_station_ids_from_s3(stations_bucket, stations_key)
    if not csv_stations:
        return {
            "statusCode": 500,
            "body": json.dumps({"error": "No stations loaded from CSV"}),
        }

    print(f"Loaded {len(csv_stations)} stations from CSV")

    # 2) Timestamp (local)
    now_local = datetime.now(ZoneInfo(timezone))
    ts = now_local.strftime("%Y%m%dT%H%M%S")
    date_part = now_local.strftime("%Y/%m/%d")
    hour_str = f"{now_local.hour:02d}"

    written: list[dict] = []

    # 3) Fetch detail (with vehicles) for each station id and write one JSON per station
    for st in csv_stations:
        sid = st["station_id"]
        name = st.get("name") or sid

        print(f"Fetching Publibike detail for station {sid} ({name})")
        detail = fetch_publibike_station_detail(sid)

        vehicles = detail.get("vehicles") or []
        state = (detail.get("state") or {}).get("name")

        # sanitize name for S3 key
        safe_name = re.sub(r"[^A-Za-z0-9_.-]+", "_", name)

        payload = {
            "station": {
                "id": detail.get("id"),
                "station_id": sid,
                "name": detail.get("name") or name,
                "city": detail.get("city"),
                "zip": detail.get("zip"),
                "coordinates": {
                    "lat": detail.get("latitude"),
                    "lon": detail.get("longitude"),
                },
                "state": state,
                "vehicle_count": len(vehicles),
            },
            "vehicles": vehicles,
            "ingest_metadata": {
                "source": "publibike-api",
                "endpoint": f"{BASE}/public/stations/{sid}",
                "timezone": timezone,
                "ingested_at": ts,
            },
        }

        key = f"{prefix}{date_part}/{hour_str}/{safe_name}_publibike_vehicles_{ts}.json"

        print(f"Writing S3 object: s3://{bucket}/{key}")
        put_s3_json(bucket, key, payload)

        written.append({"station_id": sid, "name": name, "s3_uri": f"s3://{bucket}/{key}"})

    return {
        "statusCode": 200,
        "body": json.dumps(
            {
                "message": f"Stored Publibike vehicles for {len(written)} stations",
                "results": written,
            }
        ),
    }