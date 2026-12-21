# Retail Daily Sales ETL

Source PostgreSQL -> raw CSV -> PySpark transform -> warehouse.daily_sales_summary (Airflow scheduled).

## Run it
1. Install PostgreSQL, then: `createdb retail` and `psql -d retail -f setup_source.sql`
2. Create the ETL user:
   CREATE ROLE etl_user LOGIN PASSWORD 'etl_pass';
   GRANT SELECT ON ALL TABLES IN SCHEMA public TO etl_user;
   CREATE SCHEMA warehouse AUTHORIZATION etl_user;
3. `pip install -r requirements.txt` (Java must be installed for PySpark)
4. Daily run: `python etl_daily_sales.py`
   Backfill:  `python etl_daily_sales.py --start 2026-11-22 --end 2026-12-21`

## Business rules
- Remove duplicate order_id
- Exclude CANCELLED orders
- NULL customer_id -> -1 (Unknown); order is still counted (assumption: confirm with client)
- SLA: data ready by 7 AM (DAG runs 5 AM, 2 retries)

## Support runbook (L1)
- Alert received -> open Airflow UI -> daily_sales_etl -> run_etl -> Logs
- "connection" error -> check DB / VPN, then Clear task to rerun
- "DQ FAIL: zero rows" -> do NOT rerun blindly; escalate to L2 (source may be empty)
- Rerun is safe: the load deletes and reinserts the same dates (idempotent)

## Test results (run in GitHub Codespaces)
- Source: 30,005 orders -> 5 duplicates removed -> 26,270 completed -> 7,450 summary rows loaded
- Reconciliation: warehouse total = source total = 167,711,750.19
- Failure testing:

| Scenario | Error seen | Action |
|---|---|---|
| Wrong DB password | `password authentication failed` | Escalate to L2, check credentials |
| No data for the date | `DQ FAIL: zero rows produced` | Do not rerun, ask source team |
| Database stopped | `Connection refused` | Inform DB team, rerun after restart |
