import json
import os
from datetime import datetime, timedelta
import boto3
from botocore.config import Config
from urllib.parse import urlencode


HTTP = Config(retries={"max_attempts": 3, "mode": "standard"}, read_timeout=15, connect_timeout=5)
s3 = boto3.client("s3", config=HTTP)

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

def geocode(addr: str, contact_email: str | None) -> tuple[float, float, str]:
    url = "https://nominatim.openstreetmap.org/search"
    headers = {"User-Agent": f"DW-Demo/1.0 (edu; contact={contact_email or 'n/a'})"}
    params = {
        "q": addr,
        "format": "jsonv2",
        "addressdetails": 1,
        "countrycodes": "ch",
        "limit": 1,
        **({"email": contact_email} if contact_email else {}),
    }
    data = http_get_json(url, params=params, headers=headers)
    if not data:
        return 46.9480, 7.4474, "Bern (Fallback)"
    lat = float(data[0]["lat"]); lon = float(data[0]["lon"])
    disp = data[0].get("display_name", "Geocoder result")
    return lat, lon, disp

def fetch_open_meteo(lat: float, lon: float, tz: str) -> dict:
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": "temperature_2m,precipitation,wind_speed_10m",
        "timezone": tz,
    }
    return http_get_json(url, params=params, headers={"Accept": "application/json"})

def put_s3_json(bucket: str, key: str, payload: dict):
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
        ServerSideEncryption="AES256",  # SSE-S3
    )

def lambda_handler(event, context):
    bucket = os.environ["BUCKET_NAME"]
    prefix = os.environ.get("S3_PREFIX", "raw/weather/").rstrip("/") + "/"
    address = os.environ["ADDRESS"]
    contact_email = os.environ.get("CONTACT_EMAIL", "contact@example.com")
    timezone = os.environ.get("TIMEZONE", "Europe/Zurich")

    # 1) Geocode → 2) Fetch forecast
    lat, lon, disp = geocode(address, contact_email)
    js = fetch_open_meteo(lat, lon, timezone)

    # 3) Timestamp using API-provided offset for consistent local partitioning
    offset = js.get("utc_offset_seconds", 0)
    now_local = datetime.utcnow() + timedelta(seconds=offset)
    ts = now_local.strftime("%Y%m%dT%H%M%S")
    date_part = now_local.strftime("%Y/%m/%d")

    # 4) Envelope + write to S3
    payload = {
        "ingest_metadata": {
            "address_input": address,
            "address_resolved": disp,
            "coordinates": {"lat": lat, "lon": lon},
            "timezone": timezone,
            "source": "open-meteo",
            "ingested_at": ts,
        },
        "raw": js,
    }
    key = f"{prefix}{date_part}/open_meteo_{ts}.json"
    put_s3_json(bucket, key, payload)

    return {
        "statusCode": 200,
        "body": json.dumps(
            {"message": "Stored to S3 (SSE-S3 enabled)", "s3_uri": f"s3://{bucket}/{key}", "resolved_address": disp}
        ),
    }
