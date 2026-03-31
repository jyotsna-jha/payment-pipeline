import os
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["JAVA_HOME"] = "C:\\Program Files\\Microsoft\\jdk-17.0.16.8-hotspot"
os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, upper, trim,
    when, row_number
)
from pyspark.sql.types import DecimalType
from pyspark.sql.window import Window

# ─── CONFIG ──────────────────────────────────────────────────────────────────

BRONZE_PATH = "./data/bronze"
SILVER_PATH = "./data/silver"

VALID_CURRENCIES = [
    "USD", "EUR", "GBP", "INR",
    "AED", "SGD", "JPY", "CAD", "AUD", "CHF"
]


# ─── STEP 1: CREATE SPARK SESSION ────────────────────────────────────────────

def create_spark_session():
    """
    For batch jobs we don't need the Kafka package.
    Just a simple local Spark session is enough.
    local[*] means use all CPU cores on your laptop.
    """
    return (
        SparkSession.builder
        .appName("BronzeToSilver")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.parquet.mergeSchema", "false")
        .getOrCreate()
    )


# ─── STEP 2: READ BRONZE ─────────────────────────────────────────────────────

def read_bronze(spark):
    """
    Read all Parquet files from the Bronze folder.
    Spark automatically finds all part-*.parquet files.
    This is a batch read — reads everything at once, not streaming.
    """
    print("  Reading Bronze layer...")
    df = spark.read.parquet(BRONZE_PATH)
    count = df.count()
    print(f"  Bronze records loaded: {count}")
    return df


# ─── STEP 3: DEDUPLICATE ─────────────────────────────────────────────────────

def deduplicate(df):
    """
    Remove duplicate transactions based on transaction_id.

    WHY duplicates happen in real systems:
    - Kafka has 'at-least-once' delivery guarantee
    - This means a message CAN be delivered more than once
    - If Spark crashes mid-batch, it may reprocess some messages
    - Result: same transaction_id appears twice in Bronze

    HOW we deduplicate:
    - Window function partitions data by transaction_id
    - row_number() assigns 1 to first occurrence, 2 to second, etc.
    - We keep only row_number == 1 (first occurrence)
    - Order by ts_event so we keep the earliest timestamp
    """
    print("  Deduplicating on transaction_id...")
    before = df.count()

    window_spec = Window.partitionBy("transaction_id").orderBy("ts_event")

    df_deduped = (
        df
        .withColumn("row_num", row_number().over(window_spec))
        .filter(col("row_num") == 1)
        .drop("row_num")
    )

    after = df_deduped.count()
    removed = before - after
    print(f"  Records before dedup: {before}")
    print(f"  Duplicates removed:   {removed}")
    print(f"  Records after dedup:  {after}")
    return df_deduped


# ─── STEP 4: STANDARDIZE TYPES ───────────────────────────────────────────────

def standardize_types(df):
    """
    Enforce correct data types.

    THE MOST IMPORTANT CHANGE — amount: Double → Decimal(18,2)

    Why does this matter for financial data?
    Double is a floating point number. Floating point has precision errors:
        0.1 + 0.2 = 0.30000000000000004   (WRONG!)
        1.005 rounded to 2 decimals = 1.00 (WRONG!)

    Decimal is exact:
        0.1 + 0.2 = 0.3    (CORRECT)
        1.005 rounded = 1.01 (CORRECT)

    Decimal(18, 2) means:
        18 = total digits allowed
         2 = digits after decimal point
    So max value = 9999999999999999.99

    For currency fields: uppercase + trim removes:
        'usd' → 'USD'
        ' EUR ' → 'EUR'
        'gbp ' → 'GBP'
    """
    print("  Standardizing data types...")
    return (
        df
        # Financial amounts must be Decimal, not Double
        .withColumn("amount", col("amount").cast(DecimalType(18, 2)))

        # Enforce uppercase ISO currency codes
        .withColumn("currency", upper(trim(col("currency"))))

        # Standardize string fields
        .withColumn("auth_result",   upper(trim(col("auth_result"))))
        .withColumn("merchant_id",   trim(col("merchant_id")))
        .withColumn("card_hash",     trim(col("card_hash")))
        .withColumn("location",      trim(col("location")))
        .withColumn("country_code",  upper(trim(col("country_code"))))
        .withColumn("transaction_id", trim(col("transaction_id")))
        .withColumn("channel",       upper(trim(col("channel"))))
        .withColumn("mcc",           trim(col("mcc")))
    )


# ─── STEP 5: CLEAN INVALID FIELDS ────────────────────────────────────────────

def clean_invalid_fields(df):
    """
    Drop records that violate business rules.

    These are records that passed the Spark Streaming fraud check
    but still have data quality issues we catch here.

    Rules:
    1. Amount must be > 0 (can't have negative or zero payments)
    2. Currency must be in our accepted ISO list
    3. Critical ID fields cannot be null or empty string
    """
    print("  Cleaning invalid fields...")
    before = df.count()

    df_clean = (
        df
        # Rule 1: Amount must exist and be positive
        .filter(col("amount").isNotNull())
        .filter(col("amount") > 0)

        # Rule 2: Currency must be valid ISO code
        .filter(col("currency").isin(VALID_CURRENCIES))

        # Rule 3: Critical IDs cannot be null
        .filter(col("transaction_id").isNotNull())
        .filter(col("card_hash").isNotNull())
        .filter(col("merchant_id").isNotNull())

        # Rule 4: Critical IDs cannot be empty string
        .filter(col("transaction_id") != "")
        .filter(col("card_hash") != "")
        .filter(col("merchant_id") != "")
    )

    after = df_clean.count()
    print(f"  Invalid records dropped: {before - after}")
    print(f"  Records after cleaning:  {after}")
    return df_clean


# ─── STEP 6: ADD SILVER METADATA ─────────────────────────────────────────────

def add_silver_metadata(df):
    """
    Add Silver-specific columns that don't exist in Bronze.

    silver_processed_at:
        When this record was processed into Silver.
        Useful for debugging — you can see exactly when each
        record moved from Bronze to Silver.

    is_declined:
        Boolean flag for declined transactions.
        Much faster to filter on boolean than string comparison.
        df.filter(col('is_declined') == True)  ← fast
        df.filter(col('auth_result') == 'DECLINED')  ← slower

    This is called 'derived columns' — new columns computed
    from existing data to make downstream queries easier.
    """
    print("  Adding Silver metadata columns...")
    return (
        df
        .withColumn("silver_processed_at", current_timestamp())
        .withColumn(
            "is_declined",
            when(col("auth_result") == "DECLINED", True).otherwise(False)
        )
    )


# ─── STEP 7: WRITE SILVER ────────────────────────────────────────────────────

def write_silver(df):
    """
    Write the cleaned DataFrame to Silver as Parquet.

    mode('overwrite'): Replace everything in Silver on each run.
    This is safe because Bronze is our source of truth.
    If Silver gets corrupted, just delete it and rerun this job.

    Why overwrite instead of append?
    - Append would create duplicates on reruns
    - Bronze already has the raw data safely stored
    - Silver is a derived/computed layer, not a source of truth
    """
    print(f"  Writing Silver to {SILVER_PATH}...")
    (
        df.write
        .mode("overwrite")
        .parquet(SILVER_PATH)
    )
    print("  Silver written successfully!")


# ─── STEP 8: VERIFY ──────────────────────────────────────────────────────────

def verify_silver(spark):
    """Read Silver back and print summary to confirm everything worked."""
    print("\n  Verifying Silver layer...")
    df = spark.read.parquet(SILVER_PATH)

    print(f"\n  Silver record count: {df.count()}")

    print("\n  Amount statistics:")
    df.selectExpr(
        "round(min(amount), 2) as min_amount",
        "round(max(amount), 2) as max_amount",
        "round(avg(amount), 2) as avg_amount",
        "count(*) as total_records"
    ).show()

    print("  Records by currency:")
    df.groupBy("currency").count().orderBy("count", ascending=False).show()

    print("  Records by auth_result:")
    df.groupBy("auth_result").count().show()

    print("  Sample Silver records:")
    df.select(
        "transaction_id", "amount", "currency",
        "merchant_id", "auth_result", "is_declined",
        "silver_processed_at"
    ).show(5, truncate=False)


# ─── MAIN ────────────────────────────────────────────────────────────────────

def main():
    print("=" * 60)
    print("  Bronze → Silver Processing Job")
    print("=" * 60)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Step 1: Read all Bronze Parquet files
    bronze_df = read_bronze(spark)

    # Step 2: Remove duplicates
    deduped_df = deduplicate(bronze_df)

    # Step 3: Fix data types (Double → Decimal for amounts)
    typed_df = standardize_types(deduped_df)

    # Step 4: Drop records violating business rules
    clean_df = clean_invalid_fields(typed_df)

    # Step 5: Add Silver metadata columns
    silver_df = add_silver_metadata(clean_df)

    # Step 6: Write to Silver
    write_silver(silver_df)

    # Step 7: Verify what was written
    verify_silver(spark)

    print("\n" + "=" * 60)
    print("  Bronze → Silver complete!")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()