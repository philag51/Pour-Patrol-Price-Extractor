import requests as rq
import time
from dotenv import load_dotenv
import os
import psycopg2
from psycopg2.extras import execute_values

load_dotenv()

dburl = os.getenv("DATABASE_URL")
client_id = os.getenv("CLIENT_ID")
client_secret = os.getenv("CLIENT_SECRET")

if not client_id or not client_secret or not dburl:
    raise ValueError("Missing environment variables")

token_url = "https://www.fuel-finder.service.gov.uk/api/v1/oauth/generate_access_token"


def get_token(retries=5, timeout=90):
    for attempt in range(1, retries + 1):
        try:
            res = rq.post(
                token_url,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                data={
                    "grant_type": "client_credentials",
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "scope": "fuelfinder.read"
                },
                timeout=timeout
            )

            print("Token Status is:", res.status_code)

            if res.status_code == 200:
                return res.json()["data"]["access_token"]

            print("Token error:", res.text[:300])

        except rq.exceptions.RequestException as e:
            print(f"Token request failed attempt {attempt}/{retries}: {e}")

        time.sleep(10)

    raise RuntimeError("Failed to get access token after retries")


def get_with_retry(url, headers, retries=3, timeout=90):
    for attempt in range(1, retries + 1):
        try:
            res = rq.get(url, headers=headers, timeout=timeout)

            if res.status_code == 404:
                return "END"

            res.raise_for_status()
            return res

        except rq.exceptions.ReadTimeout:
            print(f"Timeout attempt {attempt}/{retries}: {url}")
            time.sleep(5)

        except rq.exceptions.RequestException as e:
            print(f"Request error attempt {attempt}/{retries}: {e}")
            time.sleep(5)

    return None


token = get_token()

headers = {
    "Authorization": f"Bearer {token}",
    "Accept": "application/json"
}

fs_rows = []
price_rows = []
batch = 1

while True:
    print(f"Pulling batch {batch}")

    furl = f"https://www.fuel-finder.service.gov.uk/api/v1/pfs?batch-number={batch}"
    purl = f"https://www.fuel-finder.service.gov.uk/api/v1/pfs/fuel-prices?batch-number={batch}"

    fs_res = get_with_retry(furl, headers)
    ps_res = get_with_retry(purl, headers)

    if fs_res == "END" or ps_res == "END":
        print(f"Reached end of batches at batch {batch}")
        break

    if fs_res is None or ps_res is None:
        raise RuntimeError(f"Failed at batch {batch} after repeated failures")

    fs = fs_res.json()
    prices = ps_res.json()

    if not fs:
        print("No more batches.")
        break

    for s in fs:
        loc = s.get("location", {})

        fs_rows.append((
            s.get("node_id"),
            s.get("trading_name"),
            s.get("brand_name"),
            loc.get("address_line_1"),
            loc.get("city"),
            loc.get("postcode"),
            loc.get("latitude"),
            loc.get("longitude")
        ))

    for p in prices:
        node_id = p.get("node_id")

        for fuel in p.get("fuel_prices", []):
            price_rows.append((
                node_id,
                fuel.get("fuel_type"),
                fuel.get("price"),
                fuel.get("price_last_updated")
            ))

    batch += 1
    time.sleep(1)

print("Stations fetched:", len(fs_rows))
print("Prices fetched:", len(price_rows))

station_ids = {row[0] for row in fs_rows}

price_rows = [
    row for row in price_rows
    if row[0] in station_ids
]

print("Filtered prices:", len(price_rows))

conn = psycopg2.connect(dburl)
cur = conn.cursor()

stations_sql = """
INSERT INTO stations (
    node_id,
    trading_name,
    brand_name,
    address_line_1,
    city,
    postcode,
    latitude,
    longitude
)
VALUES %s
ON CONFLICT (node_id) DO UPDATE SET
    trading_name = EXCLUDED.trading_name,
    brand_name = EXCLUDED.brand_name,
    address_line_1 = EXCLUDED.address_line_1,
    city = EXCLUDED.city,
    postcode = EXCLUDED.postcode,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    last_seen = NOW();
"""

prices_sql = """
INSERT INTO fuel_price_history (
    node_id,
    fuel_type,
    price,
    price_last_updated
)
VALUES %s
ON CONFLICT (node_id, fuel_type, price_last_updated) DO NOTHING;
"""

if fs_rows:
    execute_values(cur, stations_sql, fs_rows)

if price_rows:
    execute_values(cur, prices_sql, price_rows)

conn.commit()
cur.close()
conn.close()

print("Saved to PostgreSQL successfully.")