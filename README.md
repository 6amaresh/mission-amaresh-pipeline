# Lyft NYCTLC Data Pipeline

An event-driven AWS data pipeline that ingests NYC TLC High Volume For-Hire Vehicle (HVFHV / Lyft) trip data, transforms it through three layers — **raw → curated → aggregated** — and delivers analysis-ready aggregate tables to S3.

---

## Architecture

```
S3 file lands (landing prefix)
        │
        ▼
Lambda (mission-deh-hof-pipeline-trigger)
        │  starts execution with {source_file}
        ▼
Step Functions (mission-deh-hof-lyft-pipeline)
        │
        ├─ [1] Glue Python Shell → mission-deh-hof-nyctlc-ingestion
        │       Downloads HVFHV parquet from NYC TLC CloudFront → S3 raw/
        │
        ├─ [2] Glue Spark ETL   → mission-deh-hof-raw-to-curated-etl
        │       Data quality filters, derived columns, zone join → S3 curated/
        │
        └─ [3] Glue Spark ETL   → mission-deh-hof-curated-to-aggregated-etl
                3 aggregate tables (daily borough, hourly pattern, route) → S3 aggregated/
                │
                ├─ ✅ Success → SNS email alert
                └─ ❌ Failure → SNS email alert + Step Function FAIL state
```

---

## Repository Structure

```
mission-amaresh-pipeline/
│
├── cloudformation/
│   └── lyft-pipeline.yaml          # Full infrastructure as code (single stack)
│
├── glue-scripts/
│   ├── backup-nyctlc-ingestion.py          # Glue Python Shell — raw ingestion
│   ├── backup-raw-to-curated.py            # Glue Spark ETL  — raw → curated
│   └── backup-curated-to-aggregated.py     # Glue Spark ETL  — curated → aggregated
│
├── lambda-scripts/
│   └── pipeline-trigger/
│       └── lambda_function.py      # S3 event → Step Function trigger
│
├── step-functions/
│   └── pipeline-state-machine.asl.json     # State machine definition (ASL)
│
├── .gitignore
└── README.md
```

---

## Pipeline Layers

| Layer | S3 Prefix | Description |
|---|---|---|
| Raw | `raw/nyctlc/fhvhv_tripdata/` | Raw parquet files downloaded from NYC TLC CloudFront |
| Curated | `curated/nyctlc/fhvhv_trips_curated/` | Cleaned, filtered, enriched with zone data, partitioned by `pickup_date` |
| Aggregated | `aggregated/nyctlc/` | Three summary tables ready for BI/reporting |

### Aggregate tables produced

| Table | S3 Prefix | Partitioned by |
|---|---|---|
| Daily Borough Summary | `aggregated/nyctlc/daily_borough_summary/` | `pickup_date` |
| Hourly Pattern Summary | `aggregated/nyctlc/hourly_pattern_summary/` | — |
| Route Summary | `aggregated/nyctlc/route_summary/` | — |

---

## Glue Jobs

### 1. `mission-deh-hof-nyctlc-ingestion` — Python Shell (G.0625 DPU)
- Hits the NYC TLC CloudFront endpoint to find the latest available HVFHV month
- Streams the parquet file to S3 raw layer via multipart upload
- Downloads the taxi zone lookup CSV
- Writes an `ingestion.done` marker file
- Records job result in the `mission-deh-hof-job-audit` DynamoDB table

### 2. `mission-deh-hof-raw-to-curated-etl` — Spark ETL (Glue 5.1, G.1X × 2)
- Reads raw parquet, filters for Lyft only (`HV0005`)
- Applies data quality rules (trip miles, fare, duration, timestamps, location IDs)
- Writes rejected records to `rejected/nyctlc/fhvhv_trips_rejected/`
- Adds derived columns: `trip_duration_minutes`, `pickup_hour`, `pickup_day_of_week`, `is_weekend`, `speed_mph`, `is_shared_ride`, `wait_time_minutes`
- Joins with zone lookup for pickup and dropoff borough/zone names
- Writes output partitioned by `pickup_date`

### 3. `mission-deh-hof-curated-to-aggregated-etl` — Spark ETL (Glue 5.1, G.1X × 2)
- Reads the curated layer
- Produces three aggregate tables: daily borough summary, hourly pattern summary, route summary
- Writes each table to its own S3 prefix

---

## Infrastructure (CloudFormation)

The stack `lyft-pipeline.yaml` provisions:

| Resource | Name |
|---|---|
| SNS Topic | `mission-deh-hof-pipeline-alerts` |
| Glue Job (ingestion) | `mission-deh-hof-nyctlc-ingestion` |
| Glue Job (raw→curated) | `mission-deh-hof-raw-to-curated-etl` |
| Glue Job (curated→aggregated) | `mission-deh-hof-curated-to-aggregated-etl` |
| Step Functions State Machine | `mission-deh-hof-lyft-pipeline` |
| Lambda Function | `mission-deh-hof-pipeline-trigger` |
| Lambda Permission | Allows S3 to invoke the Lambda |

**Pre-existing resources** (passed as parameters, not created by the stack):

| Parameter | Default |
|---|---|
| `GlueRoleArn` | `mission-deh-hof-glue-role` |
| `LambdaRoleArn` | `mission-deh-hof-lambda-trigger-role` |
| `StepFunctionsRoleArn` | `mission-deh-hof-stepfunctions-role` |
| `DataBucketName` | `mission-deh-hof-nyctlc-<account-id>` |

---

## Deployment

### Prerequisites
- AWS CLI configured with sufficient permissions
- The IAM roles and S3 bucket already created by the Cloud Infra team
- Glue scripts uploaded to `s3://<bucket>/scripts/`

### 1. Upload Glue scripts to S3

```bash
aws s3 cp glue-scripts/backup-nyctlc-ingestion.py      s3://<bucket>/scripts/
aws s3 cp glue-scripts/backup-raw-to-curated.py         s3://<bucket>/scripts/
aws s3 cp glue-scripts/backup-curated-to-aggregated.py  s3://<bucket>/scripts/
```

### 2. Deploy the CloudFormation stack

```bash
aws cloudformation deploy \
  --template-file cloudformation/lyft-pipeline.yaml \
  --stack-name mission-deh-hof-lyft-pipeline \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides \
      DataBucketName=mission-deh-hof-nyctlc-<account-id> \
      AlertEmailAddress=<your-email>
```

### 3. Configure S3 event notification (manual step)

The S3 bucket is not managed by the stack. After deploying, attach a notification on the bucket pointing to the Lambda, scoped to your landing prefix:

```bash
aws s3api put-bucket-notification-configuration \
  --bucket mission-deh-hof-nyctlc-<account-id> \
  --notification-configuration '{
    "LambdaFunctionConfigurations": [{
      "LambdaFunctionArn": "<TriggerFunctionArn from stack outputs>",
      "Events": ["s3:ObjectCreated:*"],
      "Filter": {
        "Key": {
          "FilterRules": [
            {"Name": "prefix", "Value": "landing/"},
            {"Name": "suffix", "Value": ".parquet"}
          ]
        }
      }
    }]
  }'
```

### 4. Confirm SNS email subscription

An email is sent to `AlertEmailAddress` when the stack deploys. Click the confirmation link before the pipeline can send alerts.

---

## How to trigger the pipeline manually

Drop any `.parquet` file into the landing prefix on S3:

```bash
aws s3 cp any-file.parquet s3://<bucket>/landing/test-trigger.parquet
```

The Lambda fires within seconds and starts a Step Functions execution. Monitor progress in the AWS Step Functions console.

---

## Audit Trail

Every Glue job writes a record to the DynamoDB table `mission-deh-hof-job-audit` on both success and failure, capturing:

| Field | Description |
|---|---|
| `job_name` | Glue job name |
| `run_timestamp` | ISO timestamp of the run |
| `layer` | `raw` / `curated` / `aggregated` |
| `records_read` | Input record count |
| `records_written` | Output record count |
| `records_rejected` | Rejected record count |
| `duration_seconds` | Job runtime |
| `status` | `SUCCESS` or `FAILED` |
| `error_message` | Error details if failed |

---

## Alerts

The SNS topic `mission-deh-hof-pipeline-alerts` sends an email on:
- ✅ Pipeline success — all three Glue jobs completed
- ❌ Pipeline failure — any Glue job failed (error cause included in the message)
