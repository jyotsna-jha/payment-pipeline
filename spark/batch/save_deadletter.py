import os
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["JAVA_HOME"] = "C:\\Program Files\\Microsoft\\jdk-17.0.16.8-hotspot"
os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("SaveDeadletter") \
    .master("local[*]") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Reading from payments.deadletter topic...")

df = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "payments.deadletter")
    .option("startingOffsets", "earliest")
    .load()
)

from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)

schema = StructType([
    StructField("transaction_id",   StringType(),  True),
    StructField("card_hash",        StringType(),  True),
    StructField("merchant_id",      StringType(),  True),
    StructField("amount",           DoubleType(),  True),
    StructField("currency",         StringType(),  True),
    StructField("rejection_reason", StringType(),  True),
    StructField("flagged_at",       StringType(),  True),
])

parsed = (
    df
    .withColumn("value_str", col("value").cast("string"))
    .withColumn("data", from_json(col("value_str"), schema))
    .select("data.*")
    .filter(col("transaction_id").isNotNull())
)

count = parsed.count()
print(f"Deadletter records found: {count}")

if count > 0:
    parsed.write.mode("overwrite").parquet("./data/deadletter")
    print("Saved to ./data/deadletter/")
else:
    print("No records to save")

spark.stop()