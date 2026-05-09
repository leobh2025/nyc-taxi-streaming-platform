from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    avg,
    sum,
    round,
    col,
)

SILVER_PATH = "data/lake/silver/taxi_rides"
GOLD_PATH = "data/lake/gold"

spark = (
    SparkSession.builder
    .appName("gold-aggregations")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("[GOLD] Lendo silver...")

df = spark.read.parquet(SILVER_PATH)

print(f"[GOLD] Total registros silver: {df.count()}")

# ==========================================
# GOLD 1 - MÉTRICAS POR DATA/HORA
# ==========================================

gold_hour = (
    df.groupBy(
        "pickup_date",
        "pickup_hour"
    )
    .agg(
        count("*").alias("total_rides"),
        avg("fare_amount").alias("avg_fare_amount"),
        sum("fare_amount").alias("total_revenue"),
        avg("passenger_count").alias("avg_passenger_count")
    )
)

(
    gold_hour.write
    .mode("overwrite")
    .parquet(f"{GOLD_PATH}/rides_by_hour")
)

print("[GOLD] rides_by_hour criado")

# ==========================================
# GOLD 2 - MÉTRICAS POR LOCALIZAÇÃO
# ==========================================

gold_location = (
    df.withColumn(
        "pickup_latitude_round",
        round(col("pickup_latitude"), 2)
    )
    .withColumn(
        "pickup_longitude_round",
        round(col("pickup_longitude"), 2)
    )
    .groupBy(
        "pickup_latitude_round",
        "pickup_longitude_round"
    )
    .agg(
        count("*").alias("total_rides"),
        avg("fare_amount").alias("avg_fare_amount")
    )
)

(
    gold_location.write
    .mode("overwrite")
    .parquet(f"{GOLD_PATH}/rides_by_location")
)

print("[GOLD] rides_by_location criado")

# ==========================================
# GOLD 3 - RECEITA DIÁRIA
# ==========================================

gold_daily = (
    df.groupBy("pickup_date")
    .agg(
        count("*").alias("total_rides"),
        sum("fare_amount").alias("total_revenue"),
        avg("fare_amount").alias("avg_fare_amount")
    )
)

(
    gold_daily.write
    .mode("overwrite")
    .parquet(f"{GOLD_PATH}/daily_revenue")
)

print("[GOLD] daily_revenue criado")

spark.stop()

print("[GOLD] Processamento finalizado.")