"""
Retail Daily Sales ETL
Source (PostgreSQL public.*) -> Raw CSV layer -> PySpark transform -> warehouse.daily_sales_summary

Usage:
  python etl_daily_sales.py                       # yesterday's data (daily run)
  python etl_daily_sales.py --start 2026-12-01 --end 2026-12-20   # backfill
"""
import argparse, io, logging, os, sys
from datetime import date, timedelta

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("daily_sales_etl")

DB = dict(
    host=os.getenv("DB_HOST", "localhost"),
    port=int(os.getenv("DB_PORT", 5432)),
    dbname=os.getenv("DB_NAME", "retail"),
    user=os.getenv("DB_USER", "etl_user"),
    password=os.getenv("DB_PASSWORD", "etl_pass"),   # real projects: Vault / Secret Manager
)
RAW_DIR = os.getenv("RAW_DIR", "data/raw")


# ---------------------------------------------------------------- EXTRACT
def extract(start: date, end: date) -> None:
    """Copy source tables to CSV files in the raw layer."""
    os.makedirs(RAW_DIR, exist_ok=True)
    queries = {
        "stores":   "SELECT * FROM stores",
        "products": "SELECT * FROM products",
        "orders":   f"SELECT * FROM orders WHERE order_date BETWEEN '{start}' AND '{end}'",
        "order_items": f"""SELECT oi.* FROM order_items oi
                           WHERE oi.order_id IN (SELECT order_id FROM orders
                                                 WHERE order_date BETWEEN '{start}' AND '{end}')""",
    }
    with psycopg2.connect(**DB) as conn, conn.cursor() as cur:
        for name, q in queries.items():
            buf = io.StringIO()
            cur.copy_expert(f"COPY ({q}) TO STDOUT WITH CSV HEADER", buf)
            path = os.path.join(RAW_DIR, f"{name}.csv")
            with open(path, "w") as f:
                f.write(buf.getvalue())
            log.info("EXTRACT  %-12s -> %s (%d lines)", name, path, buf.getvalue().count("\n") - 1)


# -------------------------------------------------------------- TRANSFORM
def transform(spark: SparkSession):
    rd = lambda n: spark.read.csv(os.path.join(RAW_DIR, f"{n}.csv"), header=True, inferSchema=True)
    stores, products, orders, items = rd("stores"), rd("products"), rd("orders"), rd("order_items")

    n_raw = orders.count()
    orders = orders.dropDuplicates(["order_id"])                       # rule 1: remove duplicates
    n_dedup = orders.count()
    orders = orders.filter(F.col("status") == "COMPLETED")             # rule 2: exclude cancelled
    orders = orders.fillna({"customer_id": -1})                        # rule 3: null customer -> -1 (Unknown)
    log.info("TRANSFORM orders raw=%d  after_dedup=%d  completed=%d", n_raw, n_dedup, orders.count())

    summary = (
        orders.join(items, "order_id")
              .join(products, "product_id")
              .join(stores, "store_id")
              .withColumn("line_amount", F.col("quantity") * F.col("unit_price"))
              .groupBy(F.col("order_date").alias("sales_date"), "store_id", "store_name",
                       "region", "category")
              .agg(F.round(F.sum("line_amount"), 2).alias("total_sales"),
                   F.sum("quantity").alias("total_quantity"),
                   F.countDistinct("order_id").alias("order_count"))
    )
    return summary


# ------------------------------------------------------------ DATA QUALITY
def quality_checks(df) -> None:
    rows = df.count()
    if rows == 0:
        raise ValueError("DQ FAIL: zero rows produced")
    if df.filter(F.col("total_sales").isNull() | (F.col("total_sales") <= 0)).count() > 0:
        raise ValueError("DQ FAIL: null or non-positive total_sales found")
    log.info("DQ PASS  %d summary rows", rows)


# ------------------------------------------------------------------- LOAD
DDL = """
CREATE TABLE IF NOT EXISTS warehouse.daily_sales_summary (
  sales_date DATE, store_id INT, store_name VARCHAR(50), region VARCHAR(20),
  category VARCHAR(30), total_sales NUMERIC(14,2), total_quantity BIGINT, order_count BIGINT,
  loaded_at TIMESTAMP DEFAULT now(),
  PRIMARY KEY (sales_date, store_id, category)
);"""

def load(df, start: date, end: date) -> None:
    rows = [tuple(r) for r in df.select("sales_date", "store_id", "store_name", "region", "category",
                                        "total_sales", "total_quantity", "order_count").collect()]
    with psycopg2.connect(**DB) as conn, conn.cursor() as cur:
        cur.execute(DDL)
        # idempotent: re-running the same dates never creates duplicates
        cur.execute("DELETE FROM warehouse.daily_sales_summary WHERE sales_date BETWEEN %s AND %s", (start, end))
        execute_values(cur, """INSERT INTO warehouse.daily_sales_summary
            (sales_date, store_id, store_name, region, category, total_sales, total_quantity, order_count)
            VALUES %s""", rows)
    log.info("LOAD     %d rows -> warehouse.daily_sales_summary", len(rows))


# ------------------------------------------------------------------- MAIN
def main():
    yday = date.today() - timedelta(days=1)
    p = argparse.ArgumentParser()
    p.add_argument("--start", type=date.fromisoformat, default=yday)
    p.add_argument("--end", type=date.fromisoformat, default=yday)
    a = p.parse_args()
    log.info("START    run for %s to %s", a.start, a.end)

    spark = SparkSession.builder.appName("daily_sales_etl").master("local[2]") \
        .config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        extract(a.start, a.end)
        summary = transform(spark)
        quality_checks(summary)
        load(summary, a.start, a.end)
        log.info("SUCCESS")
    except Exception:
        log.exception("FAILED")
        sys.exit(1)        # non-zero exit => Airflow marks the task failed => alert
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
