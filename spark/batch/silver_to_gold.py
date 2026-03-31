import os
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["JAVA_HOME"] = "C:\\Program Files\\Microsoft\\jdk-17.0.16.8-hotspot"
os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ["PATH"]
# Fix Nepal timezone issue with Spark
os.environ["TZ"] = "UTC"

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, to_date,
    dayofmonth, month, year, quarter,
    dayofweek, when, min as spark_min,
    max as spark_max, count, sum as spark_sum,
    lit
)
from pyspark.sql.functions import to_timestamp


# ─── CONFIG ──────────────────────────────────────────────────────

SILVER_PATH     = "./data/silver"
DEADLETTER_PATH = "./data/deadletter"

# Port 5434 — our Postgres (5432 is taken by another local Postgres)
# ?options=-c%20TimeZone%3DUTC forces UTC timezone on every connection
# This fixes the "invalid value for parameter TimeZone: Asia/Katmandu" error
JDBC_URL = "jdbc:postgresql://127.0.0.1:5434/payments_dw?options=-c%20TimeZone%3DUTC"

JDBC_PROPS = {
    "user":     "payments_user",
    "password": "payments_pass",
    "driver":   "org.postgresql.Driver"
}

# Full path to JDBC jar — must use forward slashes on Windows
JDBC_JAR = "C:/Users/being/OneDrive/Desktop/payments-platform/postgresql-42.6.0.jar"

PG_CONN = {
    "host":     "127.0.0.1",
    "port":     5434,
    "dbname":   "payments_dw",
    "user":     "payments_user",
    "password": "payments_pass",
    "options":  "-c TimeZone=UTC"
}


# ─── STEP 1: CREATE SPARK SESSION ────────────────────────────────

def create_spark_session():
    import subprocess
    # Set JVM timezone to UTC before Spark starts
    # This is the root cause — Java reads Windows timezone (Asia/Katmandu)
    # and passes it to Postgres which doesn't recognize it
    jar_path = "C:/Users/being/OneDrive/Desktop/payments-platform/postgresql-42.6.0.jar"
    return (
        SparkSession.builder
        .appName("SilverToGold")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.extraClassPath", jar_path)
        .config("spark.executor.extraClassPath", jar_path)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .getOrCreate()
    )
    """
    extraClassPath makes the JDBC jar available to Spark driver.
    spark.sql.session.timeZone = UTC fixes the Nepal timezone issue
    when Spark writes timestamps to Postgres.
    """
    return (
        SparkSession.builder
        .appName("SilverToGold")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.extraClassPath", JDBC_JAR)
        .config("spark.executor.extraClassPath", JDBC_JAR)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


# ─── STEP 2: CREATE SCHEMA IN POSTGRES ───────────────────────────

def create_schema():
    """
    Run the DDL SQL file to create all 6 tables.
    Uses psycopg2 directly — no Spark needed for DDL.
    """
    print("  Creating Postgres schema...")
    conn = psycopg2.connect(**PG_CONN)
    cur  = conn.cursor()

    with open("spark/batch/create_schema.sql", "r") as f:
        sql = f.read()

    cur.execute(sql)
    conn.commit()
    cur.close()
    conn.close()
    print("  Schema created — all 6 tables ready")


# ─── STEP 3: READ SILVER ─────────────────────────────────────────

def read_silver(spark):
    print("  Reading Silver layer...")
    df = spark.read.parquet(SILVER_PATH)
    count = df.count()
    print(f"  Silver records: {count}")
    return df


# ─── STEP 4: LOAD DIM_DATE ───────────────────────────────────────

def load_dim_date(spark, silver_df):
    """
    Extract all unique dates from Silver.
    Build date dimension: day, month, year, quarter, weekend flag.
    """
    print("  Loading dim_date...")
    dim_date = (
        silver_df
        .withColumn("full_date", to_date(col("ts_event")))
        .select("full_date").distinct()
        .withColumn("day",         dayofmonth(col("full_date")))
        .withColumn("month",       month(col("full_date")))
        .withColumn("year",        year(col("full_date")))
        .withColumn("quarter",     quarter(col("full_date")))
        .withColumn("day_of_week", dayofweek(col("full_date")))
        .withColumn("is_weekend",
            when(dayofweek(col("full_date")).isin([1, 7]), True)
            .otherwise(False)
        )
    )

    (
        dim_date.write
        .mode("append")
        .jdbc(JDBC_URL, "dim_date", properties=JDBC_PROPS)
    )
    row_count = dim_date.count()
    print(f"  dim_date loaded: {row_count} rows")
    return dim_date


# ─── STEP 5: LOAD DIM_CARD ───────────────────────────────────────

def load_dim_card(silver_df):
    """
    One row per unique card_hash.
    Tracks first and last time each card was seen.
    """
    print("  Loading dim_card...")
    dim_card = (
        silver_df
        .groupBy("card_hash")
        .agg(
            spark_min("ts_event").alias("first_seen"),
            spark_max("ts_event").alias("last_seen")
        )
    )

    (
        dim_card.write
        .mode("append")
        .jdbc(JDBC_URL, "dim_card", properties=JDBC_PROPS)
    )
    print(f"  dim_card loaded: {dim_card.count()} rows")


# ─── STEP 6: LOAD DIM_MERCHANT ───────────────────────────────────

def load_dim_merchant(silver_df):
    """
    One row per unique merchant_id.
    Tracks first/last seen and total transaction count.
    """
    print("  Loading dim_merchant...")
    dim_merchant = (
        silver_df
        .groupBy("merchant_id")
        .agg(
            spark_min("ts_event").alias("first_seen"),
            spark_max("ts_event").alias("last_seen"),
            count("*").alias("total_transactions")
        )
    )

    (
        dim_merchant.write
        .mode("append")
        .jdbc(JDBC_URL, "dim_merchant", properties=JDBC_PROPS)
    )
    print(f"  dim_merchant loaded: {dim_merchant.count()} rows")


# ─── STEP 7: LOAD FACT_TRANSACTIONS ──────────────────────────────

def load_fact_transactions(spark, silver_df):
    """
    Main fact table — one row per transaction.
    Joins with dim_date and dim_card to get surrogate keys.
    """
    print("  Loading fact_transactions...")

    # Read dims back from Postgres to get generated IDs
    dim_date = spark.read.jdbc(JDBC_URL, "dim_date", properties=JDBC_PROPS)
    dim_card = spark.read.jdbc(JDBC_URL, "dim_card", properties=JDBC_PROPS)

    fact = (
        silver_df
        .withColumn("full_date", to_date(col("ts_event")))
        .join(
            dim_date.select("date_id", "full_date"),
            on="full_date",
            how="left"
        )
        .join(
            dim_card.select("card_id", "card_hash"),
            on="card_hash",
            how="left"
        )
        .withColumn("gold_loaded_at", current_timestamp())
        .select(
            "transaction_id", "date_id", "card_id", "merchant_id",
            "amount", "currency", "mcc", "channel",
            "auth_result", "is_declined", "location", "country_code",
            "ts_event", "silver_processed_at", "gold_loaded_at"
        )
    )

    (
        fact.write
        .mode("append")
        .jdbc(JDBC_URL, "fact_transactions", properties=JDBC_PROPS)
    )
    print(f"  fact_transactions loaded: {fact.count()} rows")


# ─── STEP 8: LOAD FACT_SETTLEMENT_DAILY ──────────────────────────

def load_fact_settlement_daily(spark, silver_df):
    """
    Aggregate by date + merchant + currency.
    Powers the daily settlement CSV report.
    """
    print("  Loading fact_settlement_daily...")

    dim_date = spark.read.jdbc(JDBC_URL, "dim_date", properties=JDBC_PROPS)

    settlement = (
        silver_df
        .withColumn("full_date", to_date(col("ts_event")))
        .join(
            dim_date.select("date_id", "full_date"),
            on="full_date",
            how="left"
        )
        .groupBy("date_id", "merchant_id", "currency")
        .agg(
            spark_sum("amount").alias("total_amount"),
            count("*").alias("transaction_count"),
            count(when(col("auth_result") == "APPROVED", 1)).alias("approved_count"),
            count(when(col("auth_result") == "DECLINED", 1)).alias("declined_count")
        )
        .withColumn("gold_loaded_at", current_timestamp())
    )

    (
        settlement.write
        .mode("append")
        .jdbc(JDBC_URL, "fact_settlement_daily", properties=JDBC_PROPS)
    )
    print(f"  fact_settlement_daily loaded: {settlement.count()} rows")


# ─── STEP 9: LOAD FACT_FRAUD_SIGNALS ─────────────────────────────

def load_fact_fraud_signals(spark):
    """
    Load fraud signals from deadletter Parquet files.
    Skips gracefully if no deadletter data exists yet.
    """
    print("  Loading fact_fraud_signals...")

    if not os.path.exists(DEADLETTER_PATH):
        print("  No deadletter data found — skipping fraud signals")
        print("  Run kafka_to_bronze.py to generate fraud data")
        return

    try:
        fraud_df = spark.read.parquet(DEADLETTER_PATH)
        fraud_df=(
            fraud_df
            .withColumn("gold_loaded_at", current_timestamp())
            .withColumn("flagged_at", to_timestamp(col("flagged_at")))
        )
       

        (
            fraud_df.select(
                "transaction_id", "card_hash", "merchant_id",
                "amount", "currency", "rejection_reason",
                "flagged_at", "gold_loaded_at"
            )
            .write
            .mode("append")
            .jdbc(JDBC_URL, "fact_fraud_signals", properties=JDBC_PROPS)
        )
        print(f"  fact_fraud_signals loaded: {fraud_df.count()} rows")
    except Exception as e:
        print(f"  Skipping fraud signals: {e}")


# ─── STEP 10: VERIFY IN POSTGRES ─────────────────────────────────

def verify_gold():
    """Connect to Postgres and show row counts + sample query."""
    print("\n  Verifying Gold layer in Postgres...")
    conn = psycopg2.connect(**PG_CONN)
    cur  = conn.cursor()

    tables = [
        "dim_date", "dim_card", "dim_merchant",
        "fact_transactions", "fact_settlement_daily", "fact_fraud_signals"
    ]

    print(f"\n  {'Table':<30} {'Row Count':>10}")
    print(f"  {'-'*42}")
    for table in tables:
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        row_count = cur.fetchone()[0]
        print(f"  {table:<30} {row_count:>10,}")

    print("\n  Top 5 merchants by revenue:")
    cur.execute("""
        SELECT
            merchant_id,
            currency,
            SUM(total_amount)      AS total_revenue,
            SUM(transaction_count) AS total_txns
        FROM fact_settlement_daily
        GROUP BY merchant_id, currency
        ORDER BY total_revenue DESC
        LIMIT 5
    """)
    rows = cur.fetchall()
    print(f"  {'Merchant':<12} {'Currency':<10} {'Revenue':>15} {'Txns':>10}")
    print(f"  {'-'*50}")
    for row in rows:
        print(f"  {row[0]:<12} {row[1]:<10} {float(row[2]):>15,.2f} {row[3]:>10,}")

    cur.close()
    conn.close()


# ─── MAIN ────────────────────────────────────────────────────────

def main():
    print("=" * 60)
    print("  Silver → Gold Loading Job")
    print("=" * 60)

    # Step 1: Create schema in Postgres
    create_schema()

    # Step 2: Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Step 3: Read Silver Parquet
    silver_df = read_silver(spark)

    # Step 4: Load dimensions FIRST — facts depend on them
    load_dim_date(spark, silver_df)
    load_dim_card(silver_df)
    load_dim_merchant(silver_df)

    # Step 5: Load facts — need dims already in Postgres
    load_fact_transactions(spark, silver_df)
    load_fact_settlement_daily(spark, silver_df)
    load_fact_fraud_signals(spark)

    # Step 6: Verify everything
    verify_gold()

    print("\n" + "=" * 60)
    print("  Silver → Gold complete!")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()