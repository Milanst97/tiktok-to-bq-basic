import os
import json
import time
import random
import datetime as dt
from zoneinfo import ZoneInfo

import requests
from google.cloud import bigquery


TIKTOK_ACCESS_TOKEN = os.environ["TIKTOK_ACCESS_TOKEN"]
TIKTOK_ADVERTISER_IDS = os.environ["TIKTOK_ADVERTISER_IDS"]
TIKTOK_API_BASE = os.getenv("TIKTOK_API_BASE", "https://business-api.tiktok.com/open_api/v1.3")

REPORTING_TZ = os.getenv("REPORTING_TZ", "Etc/GMT-1")
LOOKBACK_DAYS = int(os.getenv("LOOKBACK_DAYS", "28"))

START_DATE = os.getenv("START_DATE", "").strip()
END_DATE = os.getenv("END_DATE", "").strip()

MAX_DAYS_PER_REQUEST = int(os.getenv("MAX_DAYS_PER_REQUEST", "30"))
PAGE_SIZE = int(os.getenv("PAGE_SIZE", "1000"))
REQUEST_DELAY = float(os.getenv("REQUEST_DELAY", "0.5"))

BQ_PROJECT = os.environ["BQ_PROJECT"]
BQ_DATASET = os.environ["BQ_DATASET"]
AD_TABLE = os.getenv("BQ_AD_TABLE", "tiktok_ads_campaign")

SOURCE = "tiktok"

BASE_METRICS = [
    "campaign_id", "campaign_name",
    "adgroup_id", "adgroup_name",
    "ad_name",
    "spend", "impressions", "reach", "clicks",
]

CONVERSION_METRIC_CANDIDATES = {
    "view_content": ["view_content", "product_details_page_browse", "page_browse"],
    "add_to_cart": ["add_to_cart", "on_web_cart", "web_add_to_cart"],
    "initiate_checkout": ["initiate_checkout", "on_web_checkout", "checkout"],
    "purchase": ["complete_payment", "purchase"],
    "lead": ["lead", "onsite_form", "form"],
    "place_an_order": ["on_web_order", "place_an_order"],
    "complete_registration": ["user_registration", "complete_registration", "registration"],
    "subscribe": ["on_web_subscribe", "subscribe"],
    "conversion": ["conversion"],
}

PURCHASE_VALUE_CANDIDATES = ["total_complete_payment_rate", "total_complete_payment_value", "total_purchase_value"]


def parse_ids(v):
    return [a.strip() for a in (v or "").split(",") if a.strip()]


def safe_int(x):
    try:
        return int(float(x))
    except Exception:
        return None


def safe_float(x):
    try:
        return float(x)
    except Exception:
        return None


def safe_str(x):
    if x is None:
        return None
    return str(x)


def get_date_range():
    if START_DATE and END_DATE:
        return dt.date.fromisoformat(START_DATE), dt.date.fromisoformat(END_DATE)
    tz = ZoneInfo(REPORTING_TZ)
    today = dt.datetime.now(tz).date()
    until = today - dt.timedelta(days=1)
    since = until - dt.timedelta(days=LOOKBACK_DAYS - 1)
    return since, until


RETRYABLE_TIKTOK_CODES = {40100, 50000, 50002}


def tt_request(path, params, max_attempts=10):
    url = f"{TIKTOK_API_BASE}{path}"
    headers = {"Access-Token": TIKTOK_ACCESS_TOKEN}
    last_body = None

    for attempt in range(1, max_attempts + 1):
        r = requests.get(url, params=params, headers=headers, timeout=90)

        if r.status_code in (429, 500, 502, 503, 504):
            time.sleep(min(300, 30 * attempt) + random.random())
            continue

        try:
            body = r.json()
        except Exception:
            body = {"code": -1, "message": r.text[:2000]}
        last_body = body

        code = body.get("code")
        if code == 0:
            return body

        if code in RETRYABLE_TIKTOK_CODES and attempt < max_attempts:
            time.sleep(min(600, 30 * attempt) + random.random())
            continue

        return body

    return last_body


def metric_supported(advertiser_id, metric):
    tz = ZoneInfo(REPORTING_TZ)
    probe_date = (dt.datetime.now(tz).date() - dt.timedelta(days=1)).isoformat()
    params = {
        "advertiser_id": advertiser_id,
        "report_type": "BASIC",
        "data_level": "AUCTION_ADVERTISER",
        "dimensions": json.dumps(["stat_time_day"]),
        "metrics": json.dumps([metric]),
        "start_date": probe_date,
        "end_date": probe_date,
        "page": 1,
        "page_size": 1,
    }
    body = tt_request("/report/integrated/get/", params, max_attempts=3)
    return body.get("code") == 0


def resolve_metrics(advertiser_id):
    event_map = {}
    for column, candidates in CONVERSION_METRIC_CANDIDATES.items():
        accepted = None
        for c in candidates:
            if metric_supported(advertiser_id, c):
                accepted = c
                break
            time.sleep(0.3)
        event_map[column] = accepted
        print(f"{advertiser_id} metric {column} -> {accepted}", flush=True)

    purchase_value_field = None
    for c in PURCHASE_VALUE_CANDIDATES:
        if metric_supported(advertiser_id, c):
            purchase_value_field = c
            break
    print(f"{advertiser_id} metric purchase_value -> {purchase_value_field}", flush=True)

    return event_map, purchase_value_field


def daterange_chunks(since, until):
    chunk_start = since
    while chunk_start <= until:
        chunk_end = min(chunk_start + dt.timedelta(days=MAX_DAYS_PER_REQUEST - 1), until)
        yield chunk_start, chunk_end
        chunk_start = chunk_end + dt.timedelta(days=1)


def fetch_report(advertiser_id, since, until, metrics):
    all_rows = []
    for chunk_start, chunk_end in daterange_chunks(since, until):
        page = 1
        chunk_rows = 0
        while True:
            params = {
                "advertiser_id": advertiser_id,
                "report_type": "BASIC",
                "data_level": "AUCTION_AD",
                "dimensions": json.dumps(["ad_id", "stat_time_day"]),
                "metrics": json.dumps(metrics),
                "start_date": chunk_start.isoformat(),
                "end_date": chunk_end.isoformat(),
                "page": page,
                "page_size": PAGE_SIZE,
            }
            body = tt_request("/report/integrated/get/", params)
            if body.get("code") != 0:
                raise RuntimeError(json.dumps(body))

            data = body.get("data", {})
            rows = data.get("list", [])
            all_rows.extend(rows)
            chunk_rows += len(rows)

            page_info = data.get("page_info", {})
            total_page = page_info.get("total_page", 1)
            if page >= total_page:
                break
            page += 1
            time.sleep(REQUEST_DELAY)

        print(f"{advertiser_id} {chunk_start.isoformat()}..{chunk_end.isoformat()}: {chunk_rows} rows", flush=True)
        time.sleep(REQUEST_DELAY)

    return all_rows


def stat_date(dims):
    v = dims.get("stat_time_day", "")
    return v[:10] if v else None


def build_ad_rows(raw, advertiser_id, event_map, purchase_value_field, extracted_at):
    rows = []
    for rec in raw:
        dims = rec.get("dimensions", {})
        mets = rec.get("metrics", {})
        row = {
            "date": stat_date(dims),
            "advertiser_id": advertiser_id,
            "campaign_id": safe_str(mets.get("campaign_id")),
            "campaign_name": mets.get("campaign_name"),
            "adgroup_id": safe_str(mets.get("adgroup_id")),
            "adgroup_name": mets.get("adgroup_name"),
            "ad_id": safe_str(dims.get("ad_id")),
            "ad_name": mets.get("ad_name"),
            "source": SOURCE,
            "spend": safe_float(mets.get("spend")),
            "impressions": safe_int(mets.get("impressions")),
            "reach": safe_int(mets.get("reach")),
            "clicks": safe_int(mets.get("clicks")),
            "extracted_at": extracted_at,
        }
        for column, field in event_map.items():
            row[column] = safe_int(mets.get(field)) if field else None
        row["purchase_value"] = safe_float(mets.get(purchase_value_field)) if purchase_value_field else None
        rows.append(row)
    return rows


def ad_schema():
    return [
        bigquery.SchemaField("date", "DATE"),
        bigquery.SchemaField("advertiser_id", "STRING"),
        bigquery.SchemaField("campaign_id", "STRING"),
        bigquery.SchemaField("campaign_name", "STRING"),
        bigquery.SchemaField("adgroup_id", "STRING"),
        bigquery.SchemaField("adgroup_name", "STRING"),
        bigquery.SchemaField("ad_id", "STRING"),
        bigquery.SchemaField("ad_name", "STRING"),
        bigquery.SchemaField("source", "STRING"),
        bigquery.SchemaField("spend", "FLOAT"),
        bigquery.SchemaField("impressions", "INTEGER"),
        bigquery.SchemaField("reach", "INTEGER"),
        bigquery.SchemaField("clicks", "INTEGER"),
        bigquery.SchemaField("view_content", "INTEGER"),
        bigquery.SchemaField("add_to_cart", "INTEGER"),
        bigquery.SchemaField("initiate_checkout", "INTEGER"),
        bigquery.SchemaField("purchase", "INTEGER"),
        bigquery.SchemaField("purchase_value", "FLOAT"),
        bigquery.SchemaField("lead", "INTEGER"),
        bigquery.SchemaField("place_an_order", "INTEGER"),
        bigquery.SchemaField("complete_registration", "INTEGER"),
        bigquery.SchemaField("subscribe", "INTEGER"),
        bigquery.SchemaField("conversion", "INTEGER"),
        bigquery.SchemaField("extracted_at", "TIMESTAMP"),
    ]


def ensure_table(client, table_id, schema):
    table = bigquery.Table(table_id, schema=schema)
    table.time_partitioning = bigquery.TimePartitioning(field="date")
    client.create_table(table, exists_ok=True)


def delete_window(client, table_id, advertiser_ids, since, until):
    query = f"""
    DELETE FROM `{table_id}`
    WHERE source = @source
      AND advertiser_id IN UNNEST(@advertisers)
      AND `date` BETWEEN @since AND @until
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("source", "STRING", SOURCE),
            bigquery.ArrayQueryParameter("advertisers", "STRING", advertiser_ids),
            bigquery.ScalarQueryParameter("since", "DATE", since),
            bigquery.ScalarQueryParameter("until", "DATE", until),
        ]
    )
    client.query(query, job_config=job_config).result()


def insert_rows(client, table_id, rows, schema):
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema=schema,
    )
    client.load_table_from_json(rows, table_id, job_config=job_config).result()


def write_window(client, table_id, schema, rows, advertiser_ids, since, until):
    ensure_table(client, table_id, schema)
    delete_window(client, table_id, advertiser_ids, since, until)
    if rows:
        insert_rows(client, table_id, rows, schema)


def main():
    advertiser_ids = parse_ids(TIKTOK_ADVERTISER_IDS)
    if not advertiser_ids:
        return

    since, until = get_date_range()
    extracted_at = dt.datetime.now(dt.timezone.utc).isoformat()
    print(f"window {since.isoformat()}..{until.isoformat()} advertisers={advertiser_ids}", flush=True)

    ad_rows = []
    pulled = []
    errors = {}

    for advertiser_id in advertiser_ids:
        try:
            event_map, purchase_value_field = resolve_metrics(advertiser_id)
            metrics = BASE_METRICS + [f for f in event_map.values() if f]
            if purchase_value_field:
                metrics.append(purchase_value_field)

            raw = fetch_report(advertiser_id, since, until, metrics)
            account_ad_rows = build_ad_rows(raw, advertiser_id, event_map, purchase_value_field, extracted_at)
        except Exception as e:
            errors[advertiser_id] = str(e)
            print(f"{advertiser_id} FAILED: {e}", flush=True)
            continue

        ad_rows.extend(account_ad_rows)
        pulled.append(advertiser_id)
        print(f"{advertiser_id} done", flush=True)

    if not pulled:
        raise RuntimeError(f"all advertisers failed: {json.dumps(errors)}")

    client = bigquery.Client(project=BQ_PROJECT)
    table_id = f"{BQ_PROJECT}.{BQ_DATASET}.{AD_TABLE}"

    write_window(client, table_id, ad_schema(), ad_rows, pulled, since, until)

    print(f"finished advertisers={len(pulled)} failed={len(errors)} errors={json.dumps(errors) if errors else 'none'}", flush=True)


if __name__ == "__main__":
    main()
