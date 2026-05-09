from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    to_date,
    hour,
    year,
    month,
    dayofmonth,
)

BRONZE_PATH = "data/lake/bronze/taxi_rides"
SILVER_PATH = "data/lake/silver/taxi_rides"

spark = (
    SparkSession.builder
    .appName("silver-transform")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("[SILVER] Lendo camada bronze...")

df = spark.read.parquet(BRONZE_PATH)

total_bronze = df.count()
print(f"[SILVER] Total registros bronze: {total_bronze}")

df_clean = (
    df
    .filter(col("fare_amount") > 0)
    .filter(col("passenger_count") > 0)
    .filter(col("pickup_longitude").isNotNull())
    .filter(col("pickup_latitude").isNotNull())
    .filter(col("dropoff_longitude").isNotNull())
    .filter(col("dropoff_latitude").isNotNull())
)

df_clean = df_clean.withColumn(
    "pickup_timestamp",
    to_timestamp(col("pickup_datetime"))
)

df_clean = df_clean.withColumn(
    "pickup_date",
    to_date(col("pickup_timestamp"))
)

df_clean = df_clean.withColumn(
    "pickup_hour",
    hour(col("pickup_timestamp"))
)

df_clean = df_clean.withColumn(
    "pickup_year",
    year(col("pickup_timestamp"))
)

df_clean = df_clean.withColumn(
    "pickup_month",
    month(col("pickup_timestamp"))
)

df_clean = df_clean.withColumn(
    "pickup_day",
    dayofmonth(col("pickup_timestamp"))
)

total_silver = df_clean.count()
print(f"[SILVER] Total registros válidos: {total_silver}")

(
    df_clean.write
    .mode("overwrite")
    .partitionBy(
        "pickup_year",
        "pickup_month",
        "pickup_day"
    )
    .parquet(SILVER_PATH)
)

print("[SILVER] Camada silver criada com sucesso.")

spark.stop()