from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_timestamp, window, sum as _sum, expr, avg, when
)
from pyspark.sql.types import StructType, StringType, DoubleType
import os

HOST = "localhost"
PORT = 9999
MARKETS = ["BTC-USD", "ETH-USD"]  # Example, define as needed

def spark_session():
    return (
        SparkSession.builder
        .appName("CoinbaseMarketAnalytics")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

def main():
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Schema for Coinbase ticker JSON
    schema = StructType() \
        .add("type", StringType()) \
        .add("product_id", StringType()) \
        .add("price", StringType()) \
        .add("last_size", StringType()) \
        .add("side", StringType()) \
        .add("time", StringType()) \
        .add("best_bid", StringType()) \
        .add("best_ask", StringType())

    # 1️⃣ Read from socket
    raw = (
        spark.readStream.format("socket")
        .option("host", HOST)
        .option("port", PORT)
        .load()
        .selectExpr("CAST(value AS STRING) as json_str")
    )

    # 2️⃣ Parse JSON
    parsed = (
        raw.select(from_json(col("json_str"), schema).alias("d"))
        .select("d.*")
        .withColumn("price", col("price").cast(DoubleType()))
        .withColumn("size", col("last_size").cast(DoubleType()))
        .withColumn("best_bid", col("best_bid").cast(DoubleType()))
        .withColumn("best_ask", col("best_ask").cast(DoubleType()))
        .withColumn("ts", to_timestamp(col("time")))
        .filter((col("type") == "ticker") & col("product_id").isin(MARKETS))
    )

    buy_vwap = (
        _sum(expr("CASE WHEN side='buy' THEN px_times_sz ELSE 0 END")) /
        when(_sum(expr("CASE WHEN side='buy' THEN size ELSE 0 END")) != 0,
            _sum(expr("CASE WHEN side='buy' THEN size ELSE 0 END"))
        ).otherwise(None)
    ).alias("buy_vwap_raw")

    sell_vwap = (
        _sum(expr("CASE WHEN side='sell' THEN px_times_sz ELSE 0 END")) /
        when(_sum(expr("CASE WHEN side='sell' THEN size ELSE 0 END")) != 0,
            _sum(expr("CASE WHEN side='sell' THEN size ELSE 0 END"))
        ).otherwise(None)
    ).alias("sell_vwap_raw")

    
    # 3️⃣ Compute metrics per 1-min window
    per_minute = (
        parsed.withColumn("px_times_sz", col("price") * col("size"))
        .withWatermark("ts", "2 minutes")
        .groupBy(window(col("ts"), "1 minute"), col("product_id"))
        .agg(
            (_sum("px_times_sz") / _sum("size")).alias("vwap"),

            # Buy/Sell VWAPs with safe division
            (_sum(expr("CASE WHEN side='buy' THEN px_times_sz ELSE 0 END")) /
            when(_sum(expr("CASE WHEN side='buy' THEN size ELSE 0 END")) != 0,
                _sum(expr("CASE WHEN side='buy' THEN size ELSE 0 END"))
            ).otherwise(None)).alias("buy_vwap_raw"),

            (_sum(expr("CASE WHEN side='sell' THEN px_times_sz ELSE 0 END")) /
            when(_sum(expr("CASE WHEN side='sell' THEN size ELSE 0 END")) != 0,
                _sum(expr("CASE WHEN side='sell' THEN size ELSE 0 END"))
            ).otherwise(None)).alias("sell_vwap_raw"),

            # Volumes
            _sum("size").alias("total_volume"),
            _sum(expr("CASE WHEN side='buy' THEN size ELSE 0 END")).alias("buy_volume"),
            _sum(expr("CASE WHEN side='sell' THEN size ELSE 0 END")).alias("sell_volume"),

            # Spread
            avg(col("best_ask") - col("best_bid")).alias("avg_spread")
        )

        )

    # 4️⃣ Clean output
    per_minute_clean = per_minute.select(
        col("window.start").alias("window_start"),
        "product_id", "vwap", "buy_vwap_raw", "sell_vwap_raw",
        "total_volume", "buy_volume", "sell_volume", "avg_spread"
    )

    # Only show intervals with trades
    per_minute_clean_filtered = per_minute_clean.filter(col("total_volume") > 0)

    # 5️⃣ Write to console
    query = (
        per_minute_clean_filtered.writeStream
        .outputMode("update")  # required for aggregates
        .format("console")
        .option("truncate", "false")
        .start()
    )

    os.makedirs("/home/topmanu_col/spark/data_manual", exist_ok=True)

    # 2️⃣ JSON output using foreachBatch (reliable even with empty batches)
    def write_json(batch_df, batch_id):
        # Only write non-empty batches
        batch_df = batch_df.filter(col("total_volume") > 0)
        if batch_df.count() > 0:
            batch_df.coalesce(1).write.mode("append").json("/home/topmanu_col/spark/data_manual")

    query_json = (
        per_minute_clean_filtered.writeStream
        .foreachBatch(write_json)
        .trigger(processingTime="30 seconds")
        .start()
    )

    # Wait for either query to stop
    spark.streams.awaitAnyTermination()

    # query.awaitTermination()

if __name__ == "__main__":
    main()
    
"""    # Write JSON every 10 seconds
    query_json = (
        per_minute_clean.writeStream
        .outputMode("append")
        .format("json")
        .option("path", "/home/topmanu_col/spark/data")
        .option("checkpointLocation", "/tmp/spark/checkpoints")  # required
        .trigger(processingTime="10 seconds")
        .start()
    )"""
