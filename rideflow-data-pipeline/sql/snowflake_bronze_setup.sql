-- ============================================================
-- RideFlow Capstone — Snowflake Setup (Bronze layer scaffolding)
-- Run in a Snowflake worksheet. Adjust warehouse/role names as needed.
-- This gives students a correct starting point; they extend Silver & Gold.
-- ============================================================

-- ---------- 0. Warehouse, database, schemas (medallion layers) ----------
CREATE WAREHOUSE IF NOT EXISTS RIDEFLOW_WH
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS RIDEFLOW;
USE DATABASE RIDEFLOW;

CREATE SCHEMA IF NOT EXISTS BRONZE;   -- raw, as-ingested
CREATE SCHEMA IF NOT EXISTS SILVER;   -- cleaned, conformed, joined
CREATE SCHEMA IF NOT EXISTS GOLD;     -- business marts (facts & dims)

USE SCHEMA BRONZE;
USE WAREHOUSE RIDEFLOW_WH;

-- ---------- 1. File formats ----------
CREATE OR REPLACE FILE FORMAT ff_csv
  TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1
  NULL_IF = ('', 'NULL', 'N/A') EMPTY_FIELD_AS_NULL = TRUE;

CREATE OR REPLACE FILE FORMAT ff_json
  TYPE = JSON STRIP_OUTER_ARRAY = FALSE;   -- NDJSON: one object per line

-- ---------- 2. Internal stage ----------
CREATE OR REPLACE STAGE rideflow_stage
  FILE_FORMAT = ff_csv
  COMMENT = 'Landing stage. PUT local files here, then COPY INTO Bronze.';

-- Example (run from SnowSQL, not the web UI):
--   PUT file:///path/to/rideflow_data/riders.csv   @rideflow_stage;
--   PUT file:///path/to/rideflow_data/trips_events.json @rideflow_stage;

-- ---------- 3. Bronze tables (raw + audit columns) ----------
-- Structured sources land as typed columns; the JSON event stream lands as VARIANT.

CREATE OR REPLACE TABLE bronze_riders (
    rider_id         NUMBER,
    full_name        STRING,
    email            STRING,
    city_code        STRING,
    country          STRING,
    signup_date      DATE,
    membership_plan  STRING,
    is_active        BOOLEAN,
    -- audit columns
    _source_file     STRING,
    _loaded_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE bronze_drivers (
    driver_id     NUMBER,
    full_name     STRING,
    city_code     STRING,
    onboard_date  DATE,
    rating        FLOAT,
    status        STRING,
    _source_file  STRING,
    _loaded_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE bronze_vehicles (
    vehicle_id          NUMBER,
    vehicle_type        STRING,
    city_code           STRING,
    assigned_driver_id  NUMBER,
    in_service          BOOLEAN,
    _source_file        STRING,
    _loaded_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE bronze_payments (
    payment_id      NUMBER,
    trip_id         NUMBER,
    rider_id        NUMBER,
    amount_usd      STRING,   -- kept as STRING on purpose: dirty data cleaned in Silver
    currency        STRING,
    payment_method  STRING,
    paid_at         STRING,
    status          STRING,
    _source_file    STRING,
    _loaded_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Semi-structured event stream: land whole JSON object in one VARIANT column.
CREATE OR REPLACE TABLE bronze_trip_events (
    raw           VARIANT,
    _source_file  STRING,
    _loaded_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Pricing rules pulled from the REST API by the Python extractor land here.
CREATE OR REPLACE TABLE bronze_pricing_rules (
    city_code       STRING,
    vehicle_type    STRING,
    base_fare_usd   FLOAT,
    per_minute_usd  FLOAT,
    per_km_usd      FLOAT,
    effective_date  DATE,
    _source_file    STRING,
    _loaded_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ---------- 4. Load csv+json sources into bronze ----------
-- CSV sources:
COPY INTO bronze_riders (rider_id, full_name, email, city_code, country, signup_date, membership_plan, is_active, _source_file)
FROM (
  SELECT $1,$2,$3,$4,$5,$6,$7,$8, METADATA$FILENAME
  FROM @rideflow_stage/riders.csv (FILE_FORMAT => ff_csv)
);

COPY INTO bronze_drivers (driver_id, full_name, city_code, onboard_date, rating, status, _source_file)
FROM (
  SELECT $1,$2,$3,$4,$5,$6, METADATA$FILENAME
  FROM @rideflow_stage/drivers.csv (FILE_FORMAT => ff_csv)
);
 
COPY INTO bronze_vehicles (vehicle_id, vehicle_type, city_code, assigned_driver_id, in_service, _source_file)
FROM (
  SELECT $1,$2,$3,$4,$5, METADATA$FILENAME
  FROM @rideflow_stage/vehicles.csv (FILE_FORMAT => ff_csv)
);
 
COPY INTO bronze_payments (payment_id, trip_id, rider_id, amount_usd, currency, payment_method, paid_at, status, _source_file)
FROM (
  SELECT $1,$2,$3,$4,$5,$6,$7,$8, METADATA$FILENAME
  FROM @rideflow_stage/payments.csv (FILE_FORMAT => ff_csv)
);
 

-- JSON event stream into VARIANT:
COPY INTO bronze_trip_events (raw, _source_file)
FROM (
  SELECT $1, METADATA$FILENAME
  FROM @rideflow_stage/trips_events.json (FILE_FORMAT => ff_json)
);

--audit check
SELECT DISTINCT _source_file FROM bronze_drivers;
SELECT DISTINCT _source_file FROM bronze_vehicles;
SELECT DISTINCT _source_file FROM bronze_payments;

--fix
UPDATE bronze_drivers  SET _source_file = 'drivers.csv'  WHERE _source_file IS NULL;
UPDATE bronze_vehicles SET _source_file = 'vehicles.csv' WHERE _source_file IS NULL;
UPDATE bronze_payments SET _source_file = 'payments.csv' WHERE _source_file IS NULL; 
--run check again

--check
SHOW TABLES IN SCHEMA RIDEFLOW.BRONZE;

--row counts
SELECT 'riders' AS tbl, COUNT(*) FROM bronze_riders
UNION ALL SELECT 'drivers', COUNT(*) FROM bronze_drivers
UNION ALL SELECT 'vehicles', COUNT(*) FROM bronze_vehicles
UNION ALL SELECT 'payments', COUNT(*) FROM bronze_payments
UNION ALL SELECT 'trip_events', COUNT(*) FROM bronze_trip_events
UNION ALL SELECT 'pricing_rules', COUNT(*) FROM bronze_pricing_rules;
-- ---------- 5. Verifying semi-structured access (for the SQL exercises) ----------
-- Flatten a few fields out of the VARIANT to prove the load worked:
SELECT raw:trip.trip_id::NUMBER      AS trip_id,
       raw:trip.city_code::STRING    AS city_code,
       raw:trip.status::STRING       AS status,
       raw:trip.distance_km::FLOAT   AS distance_km,
       raw:device.platform::STRING   AS platform
FROM bronze_trip_events
LIMIT 20;



-- ---------- 6. Time Travel & Task demo (curriculum requirement) ----------
-- Time Travel example:
--   SELECT COUNT(*) FROM bronze_riders AT(OFFSET => -60);   -- 60s ago
-- Scheduled task example (re-COPY new files each hour):
--   CREATE OR REPLACE TASK t_load_bronze_riders
--     WAREHOUSE = RIDEFLOW_WH SCHEDULE = '60 MINUTE'
--     AS COPY INTO bronze_riders FROM @rideflow_stage/riders.csv;
--   ALTER TASK t_load_bronze_riders RESUME;

------scheduled task-----
CREATE OR REPLACE TASK t_load_bronze_riders
  WAREHOUSE = RIDEFLOW_WH
  SCHEDULE = '60 MINUTE'
AS
  COPY INTO bronze_riders (rider_id, full_name, email, city_code, country, signup_date, membership_plan, is_active, _source_file)
  FROM (
    SELECT $1,$2,$3,$4,$5,$6,$7,$8, METADATA$FILENAME
    FROM @rideflow_stage/riders.csv (FILE_FORMAT => ff_csv)
  );

ALTER TASK t_load_bronze_riders RESUME;

EXECUTE TASK t_load_bronze_riders;

SHOW TASKS;

--time travel
SELECT COUNT(*) FROM bronze_riders;
DELETE FROM bronze_riders WHERE city_code = 'NYC';
SELECT COUNT(*) FROM bronze_riders;
SELECT COUNT(*) FROM bronze_riders AT(OFFSET => -60);

INSERT INTO bronze_riders
SELECT * FROM bronze_riders AT(OFFSET => -300)
WHERE city_code = 'NYC';

SELECT COUNT(*) FROM bronze_riders;  -- should be back to 600

--snowpipe note
