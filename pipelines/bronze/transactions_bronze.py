from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col

# create a spark session
spark = SparkSession.builder\
        .appName("bronze_layer")\
        .config("spark.sql.shuffle.partitions", "3")\
        .config("spark.sql.streaming.metricsEnabled", "true")\
        .getOrCreate()
        
# read data from the kafka
df = spark.readStream\
    .format("kafka")\
    .option("kafka.bootstrap.servers", "localhost:9092")\
    .option("subscribe", "transactions")\
    .option("startingOffsets", "latest")\
    .load()
df.printSchema()


bronze_df = df.select(
    # kafka converts bytes of key value to readable json string
    col("key").cast("string").alias("key"),
    col("value").cast("string").alias("value"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp"),
    col("timestampType"),
    F.current_timestamp().alias("ingestion_timestamp")
)
bronze_df.printSchema()

query = (bronze_df.coalesce(1).writeStream\
        .format("parquet")\
        .outputMode("append")\
        .option(
            "path",
            "hdfs://localhost:9000/data/bronze/transactions"
        )\
        .option(
            "checkpointLocation",
            "hdfs://localhost:9000/data/checkpoint/transactions"
        )\
        .start()
)
query.awaitTermination()
spark.stop()
