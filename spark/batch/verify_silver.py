import os
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["JAVA_HOME"] = "C:\\Program Files\\Microsoft\\jdk-17.0.16.8-hotspot"
os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when

spark = SparkSession.builder \
    .appName("VerifySilver") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n" + "="*60)
print("  SILVER LAYER VERIFICATION")
print("="*60)

# Read both layers for comparison
bronze = spark.read.parquet("./data/bronze")
silver = spark.read.parquet("./data/silver")

bronze_count = bronze.count()
silver_count  = silver.count()

print(f"\n  Bronze records: {bronze_count}")
print(f"  Silver records: {silver_count}")
print(f"  Removed:        {bronze_count - silver_count}")

# Check 1: Amount is Decimal not Double
print("\n  Check 1 — Amount data type:")
amount_type = dict(silver.dtypes)["amount"]
print(f"  Type: {amount_type}")
if "decimal" in amount_type.lower():
    print("  PASS — amount is Decimal (financial safe)")
else:
    print("  FAIL — amount is still Double (fix needed)")

# Check 2: No nulls in critical fields
print("\n  Check 2 — Null counts in critical fields:")
silver.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in ["transaction_id", "card_hash",
              "merchant_id", "amount", "currency"]
]).show()
print("  All zeros above = PASS")

# Check 3: is_declined column exists and is boolean
print("  Check 3 — is_declined column:")
if "is_declined" in silver.columns:
    silver.groupBy("is_declined").count().show()
    print("  PASS — is_declined column exists")
else:
    print("  FAIL — is_declined column missing")

# Check 4: silver_processed_at exists
print("  Check 4 — silver_processed_at column:")
if "silver_processed_at" in silver.columns:
    silver.select("silver_processed_at").show(2)
    print("  PASS — silver_processed_at exists")
else:
    print("  FAIL — silver_processed_at missing")

# Check 5: All currencies are valid
print("  Check 5 — Currency values:")
silver.groupBy("currency").count().orderBy("count", ascending=False).show()

# Full sample
print("  Sample Silver records:")
silver.select(
    "transaction_id", "amount", "currency",
    "merchant_id", "auth_result",
    "is_declined", "silver_processed_at"
).show(5, truncate=False)

print("="*60)
print("  Verification complete!")
print("="*60)

spark.stop()