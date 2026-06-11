# TikTok Ads to BigQuery

Cloud Run Job that pulls daily ad level reporting from the TikTok Marketing API (v1.3 integrated reports) and loads it into BigQuery. This is the base template: no client specific logic. Extend it per client with derived fields (location, store type, currency conversion, audience breakdowns) as needed.

## Table

One wide table in `[PROJECT_ID].[DATASET]`, date partitioned on `date`, carrying `source = "tiktok"`.

| Table | Content |
| --- | --- |
| `tiktok_ads_campaign` | Ad level: spend, impressions, reach, clicks, plus one column per conversion event and `purchase_value` |

Conversion event columns: `view_content`, `add_to_cart`, `initiate_checkout`, `purchase`, `purchase_value`, `lead`, `place_an_order`, `complete_registration`, `subscribe`, plus `conversion` (TikTok's generic metric counting each ad group's optimization event, which is also how custom events surface until they get dedicated columns).

## Metric probing

TikTok rejects an entire request if any metric name in it is invalid, and metric availability varies by account. Each conversion column has a priority list of candidate API field names probed at startup with 1 day requests. The first accepted candidate is used and logged as `metric {column} -> {field}`. Columns with no accepted candidate stay null. To add a metric, add a column, a schema field, and a candidate list.

Known trap: `total_purchase_value` is a valid metric but belongs to the in app event family and returns 0 for web pixel accounts. The web Complete Payment value metric is named `total_complete_payment_rate` despite returning a money value, and it sits first in the candidate list.

## Fetch strategy

Synchronous `/report/integrated/get/` with page number pagination, `report_type BASIC`, `data_level AUCTION_AD`, chunked at `MAX_DAYS_PER_REQUEST` (default 30, TikTok's window cap).

Each advertiser runs inside its own try/except. Failed advertisers are logged as `{advertiser_id} FAILED: ...`, skipped, and listed in the end of run summary, with their existing data untouched. The run only fails hard if every advertiser fails.

## Idempotency

Delete then reinsert per run, scoped by `source`, `advertiser_id IN (pulled advertisers)`, and the date window. Advertisers removed from `TIKTOK_ADVERTISER_IDS` keep their historical rows. Reruns of any window are safe.

## Environment variables

| Variable | Default | Notes |
| --- | --- | --- |
| `TIKTOK_ACCESS_TOKEN` | required | Provide via Secret Manager |
| `TIKTOK_ADVERTISER_IDS` | required | Comma separated |
| `BQ_PROJECT` | required | GCP project ID |
| `BQ_DATASET` | required | BigQuery dataset |
| `TIKTOK_API_BASE` | v1.3 base URL | |
| `REPORTING_TZ` | `Etc/GMT-1` | Window anchored to yesterday in this TZ |
| `LOOKBACK_DAYS` | `28` | Daily repull window, covers TikTok attribution lag |
| `START_DATE` / `END_DATE` | empty | ISO dates, override lookback for backfills |
| `MAX_DAYS_PER_REQUEST` | `30` | Days per API request window |
| `PAGE_SIZE` | `1000` | Report page size |
| `REQUEST_DELAY` | `0.5` | Seconds between paginated requests |
| `BQ_AD_TABLE` | `tiktok_ads_campaign` | |

## Folder layout

```
[FOLDER_NAME]/
  tiktok_to_bq.py
  requirements.txt
  Dockerfile
```

`requirements.txt`:

```
requests
google-cloud-bigquery
```

`Dockerfile`:

```dockerfile
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY tiktok_to_bq.py .
ENTRYPOINT ["python", "tiktok_to_bq.py"]
```

## Deploy

The service account needs Secret Manager Secret Accessor on the token secret and BigQuery Data Editor plus Job User on the target dataset.

```
cd [FOLDER_NAME]

gcloud run jobs deploy [JOB_NAME] \
  --source . \
  --region [REGION] \
  --service-account [SERVICE_ACCOUNT] \
  --set-secrets "TIKTOK_ACCESS_TOKEN=[SECRET_NAME]:latest" \
  --set-env-vars "^##^TIKTOK_ADVERTISER_IDS=[IDS]##BQ_PROJECT=[PROJECT_ID]##BQ_DATASET=[DATASET]" \
  --task-timeout 3600 \
  --memory 2Gi \
  --max-retries 0

gcloud run jobs execute [JOB_NAME] --region [REGION]
```

## Backfill

Run month by month with `--wait` so executions do not overlap:

```
gcloud run jobs execute [JOB_NAME] --region [REGION] --wait --update-env-vars "START_DATE=2024-01-01,END_DATE=2024-01-31"
```

After the last month, clear the override so scheduled runs return to the rolling window:

```
gcloud run jobs update [JOB_NAME] --region [REGION] --remove-env-vars START_DATE,END_DATE
```

## Operational notes

- First run logs to check: the `metric {column} -> {field}` probe lines confirm which conversion fields resolved.
- Probing runs per advertiser, so metric resolution adapts to each account.
- The end of run summary line reports pulled and failed advertiser counts with errors.
- For audience breakdowns (DMA, age, gender, country), use `report_type AUDIENCE`, which supports a limited metric set (spend, impressions, clicks, conversion) and pads with zero rows worth filtering.
