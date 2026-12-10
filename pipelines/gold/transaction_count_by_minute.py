from pyspark.sql import SparkSession 
from pyspark.sql import functions as F 

spark = SparkSession.builder\
        .appName("transaction count")\
        .getOrCreate()
        
SILVER_PATH = "hdfs://localhost:9000/data/silver/transactions"


## GET THE SILVER LAYER SCHEMA
silver_schema = (
    spark.read
    .format("parquet")
    .load(SILVER_PATH)
    .schema
)
                
silver_df = spark.readStream\
            .format("parquet")\
            .schema(silver_schema)\
            .load(SILVER_PATH)
            
silver_df.printSchema()


transaction_count_df = (
    silver_df  # This tells Spark how late it should tolerate incoming data before considering old aggregation state eligible for cleanup.
        .withWatermark("transaction_timestamp", "2 minutes")\
        .groupBy(
            F.window(
                F.col(
                "transaction_timestamp"
                ),  "1 minute" )
            )
        .count()
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("count").alias("transaction_count")
        )
        
)

# FOR THE DEBUGING PURPOSE

# query = (
#     transaction_count_df.writeStream
#     .format("console")\
#     .outputMode("update")\
#     .option("truncate", False)\
#     .option("checkpointLocation", "hdfs://localhost:9000/data/gold/transaction_count_by_minute_test")
# ).start()

GOLD_PATH = "hdfs://localhost:9000/data/gold/transaction_count_by_minute"

CHECKPOINT_PATH = (
    "hdfs://localhost:9000/data/checkpoint/gold/transaction_count_by_minute"
)

query = (
    transaction_count_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", GOLD_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

query.awaitTermination()