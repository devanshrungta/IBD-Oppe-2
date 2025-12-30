from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, max as spark_max, avg, abs as spark_abs
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder.appName("stock_anomaly_detection").getOrCreate()

checkpoint_location = "gs://ibd_bucket_25t3/oppe2/spark-checkpoints/stock_anomalies"
# -------------------- KAFKA SOURCE --------------------
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "10.128.0.4:9092")
    .option("subscribe", "stock_data")
    .load()
)

schema = StructType([
    StructField("timestamp", StringType()),
    StructField("company", StringType()),
    StructField("close", DoubleType()),
    StructField("volume", DoubleType())
])

parsed = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
       .select("data.*")
       .withColumn("timestamp", to_timestamp("timestamp"))
)

# -------------------- 5-MIN SLIDING WINDOW METRICS --------------------
features = (
    parsed
    .withWatermark("timestamp", "2 minutes")
    .groupBy(
        window(col("timestamp"), "5 minutes", "1 minute"),
        col("company").alias("feature_company")
    )
    .agg(
        spark_max("close").alias("max_price_5min"),
        avg("volume").alias("avg_volume_5min")
    )
)

# -------------------- JOIN WITH UNIQUE NAMES --------------------
joined = parsed.join(
    features,
    (parsed.company == features.feature_company) &
    (parsed.timestamp >= features.window.start) &
    (parsed.timestamp <= features.window.end)
).select(
    parsed["timestamp"].alias("timestamp"),
    parsed["company"].alias("company"),
    parsed["close"],
    parsed["volume"],
    features["max_price_5min"],
    features["avg_volume_5min"]
)

# -------------------- ANOMALY DETECTION --------------------
A1 = spark_abs((col("close") - col("max_price_5min")) / col("max_price_5min")) > 0.01
A2 = col("volume") > col("avg_volume_5min") * 1.02

anomalies = joined.select(
    "timestamp", "company", "close", "volume",
    A1.alias("A1_price_anomaly"),
    A2.alias("A2_volume_anomaly")
).where(A1 | A2)

# -------------------- OUTPUT --------------------
query = (
    anomalies.writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", False)
    .option("checkpointLocation", checkpoint_location)
    .start()
)

query.awaitTermination()