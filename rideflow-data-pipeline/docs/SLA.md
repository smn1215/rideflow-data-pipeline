# Pipeline SLA and breach response

## Schedule and SLA

| Item | Target |
|---|---|
| Schedule | Daily at 04:00 UTC (`rideflow_orchestrated_pipeline`) |
| SLA | Gold layer refreshed and all tests passing by **06:00 UTC** |
| Source freshness | Bronze `_loaded_at` less than 1 day old (warn) / 2 days (error), checked by `dbt source freshness` |
| Run timeout | 2 hours (`dagrun_timeout`) |

## How problems surface

| Problem | Where it is caught | What happens |
|---|---|---|
| API or Snowflake load fails | `extract_pricing` / `load_bronze` | One retry after 5 min, then the task fails and a Slack alert fires |
| Nothing loaded, or an empty Bronze table | `quality_gate` branch | Pipeline stops before dbt; `send_alert` posts the reason to Slack |
| Bad source data (broken keys, unknown values, null-heavy payments) | `validate_expectations` (Great Expectations) | Task fails, dbt does not run, Slack alert fires |
| Stale Bronze data | `dbt source freshness` | Task fails before `dbt build`; Slack alert fires |
| A dbt test fails | `run_dbt_build` | Task fails, Slack alert fires; the previous Gold tables stay in place |

## Breach response

1. **Alert received** (or 06:00 UTC passes without a successful run): open the DAG run in Airflow and read the failed task's log.
2. **Data problem** (gate, Great Expectations or dbt test): check the source file or API, fix or re-request it, then clear the failed task and re-run. Do not skip the gate.
3. **Infrastructure problem** (Snowflake, network, API down): retry after the service recovers; check Snowflake `QUERY_HISTORY` for failed or slow statements:
   `select query_text, error_message, total_elapsed_time from snowflake.account_usage.query_history where start_time > dateadd(hour, -6, current_timestamp()) and (error_code is not null or total_elapsed_time > 60000) order by start_time desc;`
4. **Still failing at 06:00 UTC**: tell report consumers that Gold data is from the previous day, and record the cause and fix.
