import os
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["JAVA_HOME"] = "C:\\Program Files\\Microsoft\\jdk-17.0.16.8-hotspot"
os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("VerifyBronze") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n" + "="*60)
print("  BRONZE LAYER VERIFICATION")
print("="*60)

# Read all parquet files from bronze
df = spark.read.parquet("./data/bronze")

print(f"\n  Total records in Bronze: {df.count()}")

print("\n  Schema:")
df.printSchema()

print("\n  Sample records (5):")
df.show(5, truncate=False)

print("\n  Records by currency:")
df.groupBy("currency").count().orderBy("count", ascending=False).show()

print("\n  Records by auth_result:")
df.groupBy("auth_result").count().show()

print("\n  Records by channel:")
df.groupBy("channel").count().orderBy("count", ascending=False).show()

print("\n  Amount statistics:")
df.selectExpr(
    "round(min(amount), 2) as min_amount",
    "round(max(amount), 2) as max_amount",
    "round(avg(amount), 2) as avg_amount",
    "count(*) as total_records"
).show()

print("="*60)
print("  Verification complete!")
print("="*60)

spark.stop()