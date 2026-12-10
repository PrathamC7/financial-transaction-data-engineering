from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder\
        .appName("transaction count for continuous window")\
        .getOrCreate()

SILVER_PATH = "hdfs://localhost:9000/data/silver/transactions"

silver_schema = (
    spark.read
    .format("parquet")
    .load(SILVER_PATH)
    .schema
)

silver_df = (
    spark.readStream\
    .format("parquet")
    .schema(silver_schema)
    .load(SILVER_PATH)
)

        
tansaction_count_slide = (
    silver_df
    .withWatermark("transaction_timestamp", "5 minute")
    .groupBy(
        F.window(F.col(
            "transaction_timestamp"
        ), "5 minutes", "1 minutes")
    )
    .count()
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("count").alias("transaction_count")
    )
)

# query = (
#     tansaction_count_slide.writeStream
#     .format("console")
#     .outputMode("update")
#     .option("truncate", "false")
# ).start()

GOLD_PATH = (
    "hdfs://localhost:9000/data/gold/"
    "transaction_count_by_minute_sliding_window"
)

CHECKPOINT_PATH = (
    "hdfs://localhost:9000/data/checkpoint/gold/"
    "transaction_count_by_minute_sliding_window"
)

query = (
    tansaction_count_slide.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", GOLD_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

query.awaitTermination()
        
        
