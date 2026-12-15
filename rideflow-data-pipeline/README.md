# RideFlow Data Pipeline

An end-to-end data engineering project for a ride-hailing company. It ingests batch CSVs, a JSON event stream and a paginated REST API into **Snowflake**, transforms the data with **dbt** through a **Bronze → Silver → Gold** medallion architecture, validates it with **Great Expectations**, and orchestrates everything with **Apache Airflow**, including a quality gate and Slack alerting.

![Architecture](docs/architecture.jpg)

## Tech stack

| Layer | Tools |
|---|---|
| Orchestration | Apache Airflow 3 (Docker Compose, Celery executor) |
| Warehouse | Snowflake |
| Transformation & testing | dbt Core (`dbt-snowflake`): models, seeds, snapshots, tests, docs |
| Ingestion | Python (`requests`, `snowflake-connector-python`), Flask mock API |
| Data quality | Great Expectations, dbt tests, Airflow quality gate, source freshness |
| Alerting | Slack incoming webhook (optional) |
| CI | GitHub Actions |

## Data sources

| Source | Format | Size | Lands in |
|---|---|---|---|
| Riders | CSV | 600 rows | `bronze_riders` |
| Drivers | CSV | 120 rows | `bronze_drivers` |
| Vehicles | CSV | 400 rows | `bronze_vehicles` |
| Payments | CSV (intentionally dirty) | 4,276 rows | `bronze_payments` |
| Trip events | NDJSON stream | 5,000 events | `bronze_trip_events` (`VARIANT`) |
| Pricing rules | Paginated REST API (mocked locally, 3 pages) | 20 rules | `bronze_pricing_rules` |

## How it works

1. **Bronze: raw and immutable.** Source files are `PUT` to an internal stage and loaded with `COPY INTO`; pricing rules are pulled page by page from the API. Every table carries audit columns (`_source_file`, `_loaded_at`), and the JSON stays as `VARIANT`. No business logic here.
2. **Silver: cleaned and conformed.** dbt staging models type, de-duplicate and repair each source. `int_trips_enriched` joins trips with payments, vehicles and pricing rules, and computes the fare the pricing rules *say* a trip should cost.
3. **Gold: business-ready.** A star schema plus aggregated metric tables (below).
4. **Orchestration.** One Airflow DAG runs the whole flow daily and stops before dbt if the data is bad.

### How the dirty payments are handled

| Problem in `payments.csv` | Silver fix |
|---|---|
| ~2% null amounts, a few negatives | Dropped (never turned into zero revenue) |
| 42 duplicate `payment_id` rows | One row kept; invalid copies are discarded first so a good copy is never lost |
| Currency written `USD`, `US$`, `Usd`, `usd` | Normalised to `USD` |
| Payment method `credit-card`, `CARD `, null | Standardised to `card` / `unknown` |

91 completed trips end up without a valid payment. Their `fare_usd` is null in `fct_trips` (and excluded from revenue), but `expected_fare_usd` is kept so the gap stays visible.

### Gold layer

| Model | Grain / purpose |
|---|---|
| `fct_trips` | One completed trip. Measures: fare, distance, duration, surge. Attributed to the rider's plan **at trip time** |
| `fct_daily_revenue` | City × vehicle type × day: trips, revenue, average fare |
| `dim_rider` | **SCD Type 2** (`valid_from`, `valid_to`, `is_current`), built on the `snap_riders` dbt snapshot |
| `dim_city`, `dim_vehicle`, `dim_driver`, `dim_date` | Conformed dimensions (`dim_city` has country and timezone) |
| `mart_monthly_revenue` | Monthly revenue by city and vehicle type |
| `mart_city_monthly` | Completion, cancellation and no-show rates per city |
| `mart_vehicle_type_summary` | Average fare, distance and duration per vehicle type |
| `mart_rider_ltv_by_plan` | Lifetime value and active riders per membership plan |
| `mart_surge_impact` | Revenue uplift from surge multipliers above 1.0 |

> **SCD2 note.** The source has no history, so each rider's first version is back-dated to 1900-01-01 (the plan we first saw is assumed for all earlier trips). When a plan changes, the next `dbt build` closes the old row and opens a new one at that time; trips before the change keep the old plan.

### Orchestration

`rideflow_orchestrated_pipeline` runs daily at 04:00 UTC:

```
extract_pricing → load_bronze → quality_gate ─┬→ validate_expectations → run_dbt_build ─┬→ finish
                                              └→ send_alert ────────────────────────────┘
```

| Task | What it does |
|---|---|
| `extract_pricing` | Follows `next_page` through the API and passes the rows via XCom |
| `load_bronze` | Stages and loads the CSV/JSON files, inserts the API rows, pushes per-table row counts to XCom |
| `quality_gate` | Branches: continues only if rows were loaded and no Bronze table is empty |
| `validate_expectations` | Great Expectations suites on Bronze (14 checks); fails the run on any failure |
| `run_dbt_build` | `dbt source freshness`, then `dbt build` (seed, snapshot, Silver, Gold, all tests) |
| `send_alert` | Slack message with the reason the gate stopped the pipeline |

Every task retries once, and any failure also posts to Slack (`on_failure_callback`). SLA and breach-response plan: [docs/SLA.md](docs/SLA.md).

| XCom row counts | Alert firing |
|---|---|
| ![XCom](docs/screenshots/xcom_use.jpg) | ![Alert](docs/screenshots/alert.jpg) |

### dbt lineage

![Lineage graph](docs/screenshots/lineage_graph.jpg)

## Data quality

| Layer | Checks |
|---|---|
| Bronze | **14 Great Expectations checks**: trip keys present and unique, status/city/vehicle values in known sets, distance/duration/surge in sane ranges, payments keys present, and at most 5% null amounts (catches a broken extract without failing on the ~2% known dirt) |
| Silver and Gold | **50 dbt tests**: unique, not_null, accepted_values and relationships across all layers, plus four singular tests: no negative fares, **revenue reconciliation** (Gold = Silver payments), **fares match the pricing rules** (checks surge is applied correctly), one pricing rule per city and vehicle type |
| Freshness | `dbt source freshness`: warn after 1 day, error after 2 |
| Orchestration | Quality gate on row counts, retries, Slack alerts, run timeout |

**Try breaking it.** Null out most payment amounts and run the checks; they fail and exit non-zero (in Airflow this stops the run and fires the alert):

```bash
cp -r data /tmp/broken_data
python - <<'EOF'
import pandas as pd
p = pd.read_csv("/tmp/broken_data/payments.csv")
p.loc[p.sample(frac=0.6, random_state=1).index, "amount_usd"] = None
p.to_csv("/tmp/broken_data/payments.csv", index=False)
EOF
python airflow/dags/validate_expectations.py --source local --data-dir /tmp/broken_data
```

## Sample results

Computed from the sample dataset (all numbers come from the Gold layer):

| Question | Answer |
|---|---|
| Total revenue | $103,679.38 from 4,234 completed trips |
| Revenue by city | New York $23.1k, London $21.0k, Berlin $20.0k, Bengaluru $19.9k, San Francisco $19.7k |
| Most profitable vehicle type | `car_premium`: $55.6k at $54.03 average fare (`scooter`: $7.6k at $7.48) |
| Completion rate by city | 83% to 87%; Bengaluru highest (86.5%), San Francisco lowest (83.2%) |
| Lifetime value per rider | premium $200 vs free $170 and plus $170 |
| Surge uplift | $9,862.48 extra revenue from trips at 1.2x, 1.5x and 2.0x |

The queries are in [`rideflow_dbt/analyses/business_questions.sql`](rideflow_dbt/analyses/business_questions.sql).

## Repository structure

```
rideflow-data-pipeline/
├── .github/workflows/ci.yml            # Syntax check, Great Expectations, dbt parse
├── airflow/
│   ├── dags/
│   │   ├── rideflow_pipeline.py        # Orchestration DAG
│   │   ├── validate_expectations.py    # Great Expectations suites
│   │   └── alerts.py                   # Slack alerting
│   ├── docker-compose.yaml             # Airflow stack + mock pricing API
│   └── .env.example                    # Template for credentials
├── data/                               # Sample source data (CSV + NDJSON)
├── docs/                               # Architecture diagram, screenshots, SLA
├── ingestion/
│   ├── mock_pricing_api.py             # Flask mock of the paginated pricing API
│   ├── extract_pricing.py              # Paginated extractor
│   ├── load_to_snowflake.py            # Loads pricing rules into Bronze
│   ├── load_bronze_files.py            # PUT + COPY INTO for the CSV/JSON files
│   └── pricing_api_sample.json
├── rideflow_dbt/
│   ├── models/{staging,intermediate,marts}/
│   ├── snapshots/snap_riders.sql       # SCD2 source for dim_rider
│   ├── seeds/city_reference.csv        # City names, countries, timezones
│   ├── tests/                          # Singular tests
│   ├── analyses/business_questions.sql
│   ├── macros/generate_schema_name.sql # Maps models to SILVER / GOLD
│   └── profiles.yml                    # Credentials come from env vars
├── sql/
│   ├── snowflake_bronze_setup.sql      # Database, schemas, stage, formats, Bronze tables, COPY INTO
│   └── sql_exercises.sql
└── requirements.txt
```

## Getting started

### Prerequisites

Snowflake account (free trial works), Python 3.10+, Docker Desktop (for Airflow).

### 1. Credentials

```bash
cp airflow/.env.example airflow/.env      # fill in your Snowflake details (SNOWFLAKE_SCHEMA stays BRONZE)
pip install -r requirements.txt
export $(grep -v '^#' airflow/.env | xargs)      # PowerShell: set each as $env:NAME = "value"
```

### 2. Create the Bronze layer (once)

Run `sql/snowflake_bronze_setup.sql` in a Snowflake worksheet. It creates the `RIDEFLOW` database, the `BRONZE`, `SILVER` and `GOLD` schemas, the stage, file formats and Bronze tables.

### 3. Load Bronze

```bash
python ingestion/load_bronze_files.py            # CSV + JSON files from data/
python ingestion/mock_pricing_api.py &           # start the mock API on port 5000
python ingestion/load_to_snowflake.py            # pricing rules via the paginated API
```

### 4. Validate, then build Silver and Gold

```bash
python airflow/dags/validate_expectations.py     # Great Expectations on Bronze

cd rideflow_dbt
dbt source freshness
dbt build                                        # seed, snapshot, models and all tests
dbt docs generate && dbt docs serve              # lineage graph
```

### 5. Run it on a schedule with Airflow

```bash
cd airflow
docker compose up airflow-init
docker compose up -d
```

Open <http://localhost:8080>, enable `rideflow_orchestrated_pipeline` and trigger a run. The compose file also starts the `mock-api` service the DAG calls. To get Slack alerts, set `SLACK_WEBHOOK_URL` in `airflow/.env`; without it, alerts are written to the task log.

## Design decisions

- **ELT, not ETL.** Raw data lands in Snowflake first and is transformed inside the warehouse with SQL, so cleaning rules are version-controlled, testable dbt models and Bronze can always be rebuilt.
- **Medallion layers.** Bronze is untouched raw data, Silver holds all cleaning, Gold holds only business-ready models, so dirt never reaches reports.
- **Quality as a gate, not a report.** Bad data stops the run before Gold is rebuilt, so consumers keep yesterday's correct numbers instead of today's wrong ones.
- **Dirty data is dropped, not guessed.** Null or negative payments are excluded rather than imputed; the pricing-rule fare is stored next to the paid fare so differences are auditable.

## Limitations and next steps

- The pricing API is a local mock serving a sample file; point `PRICING_API_URL` at a real endpoint to use a live one.
- Bronze files are reloaded in full each run (truncate and load). Snowpipe auto-ingest and incremental dbt models would be the next step for larger volumes.
- Gold tables are fully rebuilt on each run.
- `profiles.yml` uses the `ACCOUNTADMIN` role for convenience; use a dedicated least-privilege role in production.
- The Airflow image installs its Python packages at startup (`_PIP_ADDITIONAL_REQUIREMENTS`); build a custom image for production.

## Author

**Simran** — data analytics and business analysis.
