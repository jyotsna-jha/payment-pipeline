import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, when, lit, current_timestamp,
    unix_timestamp, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, TimestampType
)


os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["JAVA_HOME"] = "C:\\Program Files\\Microsoft\\jdk-17.0.16.8-hotspot"
os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ["PATH"]

# ─── PATHS & CONFIG ──────────────────────────────────────────────────────────

KAFKA_BROKER       = "localhost:9092"
TOPIC_RAW          = "payments.raw"
TOPIC_DEADLETTER   = "payments.deadletter"
BRONZE_PATH        = "./data/bronze"
CHECKPOINT_PATH    = "./data/checkpoints/bronze"
BLACKLIST_PATH     = "./data/blacklist/blacklisted_merchants.csv"

HIGH_AMOUNT_LIMIT  = 10000.0


# ─── STEP 1: CREATE SPARK SESSION ────────────────────────────────────────────
# The SparkSession is the entry point to everything in Spark.
# We need kafka packages so Spark can talk to Kafka.
# These packages are downloaded automatically from Maven on first run.

def create_spark_session():
    return (
        SparkSession.builder
        .appName("PaymentsKafkaToBronze")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1"
        )
        # Keep Spark logs clean — only show warnings and errors
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


# ─── STEP 2: DEFINE THE SCHEMA ───────────────────────────────────────────────
# This tells Spark exactly what fields to expect in each JSON payment event.
# If a field is missing or has wrong type, Spark handles it gracefully.

def get_payment_schema():
    return StructType([
        StructField("transaction_id", StringType(),  True),
        StructField("ts_event",       StringType(),  True),  # read as string first
        StructField("card_hash",      StringType(),  True),
        StructField("merchant_id",    StringType(),  True),
        StructField("amount",         DoubleType(),  True),
        StructField("currency",       StringType(),  True),
        StructField("mcc",            StringType(),  True),
        StructField("channel",        StringType(),  True),
        StructField("auth_result",    StringType(),  True),
        StructField("location",       StringType(),  True),
        StructField("country_code",   StringType(),  True),
    ])


# ─── STEP 3: READ FROM KAFKA ─────────────────────────────────────────────────
# Spark reads Kafka messages as a streaming DataFrame.
# Each row has: key, value, topic, partition, offset, timestamp
# The actual payment JSON is in the 'value' column as bytes.

def read_from_kafka(spark):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", TOPIC_RAW)
        # earliest = read from very beginning (good for development)
        # latest   = only read new messages (use in production)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


# ─── STEP 4: PARSE THE JSON ──────────────────────────────────────────────────
# Kafka gives us raw bytes. We need to:
# 1. Cast bytes → string
# 2. Parse JSON string → proper columns using our schema

def parse_json(raw_df, schema):
    return (
        raw_df
        # Cast binary value to string
        .withColumn("value_str", col("value").cast("string"))
        # Parse JSON into a struct column called 'data'
        .withColumn("data", from_json(col("value_str"), schema))
        # Expand the struct into individual columns
        .select("data.*", col("value_str").alias("raw_json"))
        # Convert ts_event string to proper timestamp
        .withColumn(
            "ts_event",
            to_timestamp(col("ts_event"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
        )
        # Add when Spark processed this record
        .withColumn("bronze_loaded_at", current_timestamp())
    )


# ─── STEP 5: VALIDATE SCHEMA ─────────────────────────────────────────────────
# Check for records that are missing required fields.
# These go to the dead letter queue, not Bronze.

def validate_schema(df):
    # A record is INVALID if any of these critical fields is null
    is_invalid = (
        col("transaction_id").isNull() |
        col("card_hash").isNull()      |
        col("merchant_id").isNull()    |
        col("amount").isNull()         |
        col("currency").isNull()
    )

    valid_df   = df.filter(~is_invalid)
    invalid_df = df.filter(is_invalid).withColumn(
        "rejection_reason", lit("SCHEMA_VALIDATION_FAILED")
    )

    return valid_df, invalid_df


# ─── STEP 6: APPLY FRAUD RULES ───────────────────────────────────────────────
# Apply all fraud detection rules.
# A transaction is flagged if ANY rule fires.
# We also record WHICH rule fired for auditing.

def apply_fraud_rules(df, blacklisted_merchants):
    # Convert blacklist to a Python set for fast lookup
    blacklist_set = set(blacklisted_merchants)

    # Broadcast the blacklist — sends it to all Spark workers efficiently
    from pyspark.sql.functions import array_contains, array
    blacklist_list = list(blacklist_set)

    df = (
        df
        # ── Rule 1: High Amount ──────────────────────────────────────────────
        # Flag if amount > 10,000 for any merchant
        .withColumn(
            "fraud_high_amount",
            when(col("amount") > HIGH_AMOUNT_LIMIT, True).otherwise(False)
        )

        # ── Rule 2: Blacklisted Merchant ─────────────────────────────────────
        # Flag if merchant_id is in our blacklist
        .withColumn(
            "fraud_blacklisted_merchant",
            col("merchant_id").isin(blacklist_list)
        )

        # ── Rule 3: Invalid Currency ─────────────────────────────────────────
        # Flag if currency is not a valid ISO 4217 code we accept
        .withColumn(
            "fraud_invalid_currency",
            ~col("currency").isin(
                ["USD", "EUR", "GBP", "INR", "AED", "SGD",
                 "JPY", "CAD", "AUD", "CHF"]
            )
        )

        # ── Combine: is this record flagged by ANY rule? ──────────────────────
        .withColumn(
            "is_fraud_flagged",
            col("fraud_high_amount") |
            col("fraud_blacklisted_merchant") |
            col("fraud_invalid_currency")
        )

        # ── Record which rule fired first (for the deadletter record) ─────────
        .withColumn(
            "fraud_reason",
            when(col("fraud_high_amount"),           lit("HIGH_AMOUNT"))
            .when(col("fraud_blacklisted_merchant"), lit("BLACKLISTED_MERCHANT"))
            .when(col("fraud_invalid_currency"),     lit("INVALID_CURRENCY"))
            .otherwise(lit(None))
        )
    )

    return df


# ─── STEP 7: SPLIT CLEAN VS FLAGGED ──────────────────────────────────────────

def split_clean_and_flagged(df):
    # Clean records go to Bronze
    clean_df = df.filter(col("is_fraud_flagged") == False).drop(
        "fraud_high_amount",
        "fraud_blacklisted_merchant",
        "fraud_invalid_currency",
        "is_fraud_flagged",
        "fraud_reason",
        "raw_json"
    )

    # Flagged records go to dead letter
    flagged_df = df.filter(col("is_fraud_flagged") == True).select(
        col("transaction_id"),
        col("card_hash"),
        col("merchant_id"),
        col("amount"),
        col("currency"),
        col("auth_result"),
        col("fraud_reason").alias("rejection_reason"),
        col("raw_json"),
        current_timestamp().alias("flagged_at")
    )

    return clean_df, flagged_df


# ─── STEP 8: WRITE TO BRONZE (PARQUET) ───────────────────────────────────────
# Parquet is a columnar file format — much faster than CSV for analytics.
# We partition by date so Spark/dbt can read just one day's data efficiently.

def write_to_bronze(clean_df):
    return (
        clean_df.writeStream
        .format("parquet")
        .outputMode("append")
        # Partition folders: date=2026-03-25/part-0000.parquet
        .option("path", BRONZE_PATH)
        # Checkpoint tracks exactly which Kafka offsets we've processed.
        # If the job crashes and restarts, it picks up from here — no duplicates.
        .option("checkpointLocation", CHECKPOINT_PATH + "/bronze")
        .trigger(processingTime="10 seconds")  # process every 10 seconds
        .start()
    )


# ─── STEP 9: WRITE FLAGGED TO KAFKA DEADLETTER ───────────────────────────────
# Flagged records go back to Kafka as a dead letter queue.
# Other services (fraud analysts, alerts) can read from there.

def write_to_deadletter(flagged_df):
    import pyspark.sql.functions as F

    # Kafka needs the value as a JSON string
    flagged_with_value = flagged_df.withColumn(
        "value",
        F.to_json(F.struct(
            "transaction_id", "card_hash", "merchant_id",
            "amount", "currency", "rejection_reason", "flagged_at"
        ))
    )

    return (
        flagged_with_value.writeStream
        .format("kafka")
        .outputMode("append")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("topic", TOPIC_DEADLETTER)
        .option("checkpointLocation", CHECKPOINT_PATH + "/deadletter")
        .trigger(processingTime="10 seconds")
        .start()
    )


# ─── MAIN ────────────────────────────────────────────────────────────────────

def main():
    print("=" * 60)
    print("  Spark Streaming: Kafka → Bronze")
    print("=" * 60)

    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    print("  Spark session created")

    # Load blacklist from CSV
    blacklist_df = spark.read.csv(BLACKLIST_PATH, header=True)
    blacklisted_merchants = [
        row["merchant_id"]
        for row in blacklist_df.collect()
    ]
    print(f"  Loaded {len(blacklisted_merchants)} blacklisted merchants")

    # Read from Kafka
    raw_df = read_from_kafka(spark)
    print("  Connected to Kafka topic: payments.raw")

    # Parse JSON
    schema    = get_payment_schema()
    parsed_df = parse_json(raw_df, schema)

    # Validate schema
    valid_df, invalid_df = validate_schema(parsed_df)

    # Apply fraud rules to valid records
    checked_df = apply_fraud_rules(valid_df, blacklisted_merchants)

    # Split clean vs flagged
    clean_df, flagged_df = split_clean_and_flagged(checked_df)

    # Also combine schema-invalid records with fraud-flagged for deadletter
    import pyspark.sql.functions as F
    all_bad_df = flagged_df.unionByName(
        invalid_df.select(
            col("transaction_id"),
            col("card_hash"),
            col("merchant_id"),
            col("amount"),
            col("currency"),
            col("auth_result"),
            col("rejection_reason"),
            col("raw_json"),
            current_timestamp().alias("flagged_at")
        ),
        allowMissingColumns=True
    )

    # Write clean data to Bronze
    bronze_query     = write_to_bronze(clean_df)
    deadletter_query = write_to_deadletter(all_bad_df)

    print("  Streaming queries started")
    print("  Writing clean data to:    ./data/bronze/")
    print("  Writing flagged data to:  Kafka payments.deadletter")
    print("  Checkpoint location:      ./data/checkpoints/bronze/")
    print("  Processing every:         10 seconds")
    print("")
    print("  Waiting for data... (Ctrl+C to stop)")
    print("=" * 60)

    # Wait for both queries to finish (they run forever until stopped)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()