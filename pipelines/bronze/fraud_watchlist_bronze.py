from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType
# Directory configuration
BASE_DIR = Path(__file__).resolve().parent

SOURCE_PATH = BASE_DIR / "fraud_watchlist" / "source_data"

spark = SparkSession.builder\
        .appName("fraud watchlist bronze")\
        .getOrCreate()

def main() : 
    watchlist_schema = StructType([
        StructField("watchlist_id", StringType(), True),
        StructField("watch_type", StringType(), True),
        StructField("entity_id", StringType(), True),
        StructField("risk_level", StringType(), True),
        StructField("action", StringType(), True),
        StructField("reason_code", StringType(), True),
        StructField("reason_description", StringType(), True),
        StructField("status", StringType(), True),
        StructField("effective_from", StringType(), True),
        StructField("reported_by", StringType(), True),
        StructField("reported_source", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True)
    ])
    df = spark.readStream\
    .format("json")\
    .option("path",str(SOURCE_PATH))\
    .schema(watchlist_schema)\
    .load()
    df.printSchema()
    
    bronze_df = df.select(
        col("action"),
        col("city"),
        col("country"),
        col("effective_from"),
        col("entity_id"),
        col("reason_code"),
        col("reason_description"),
        col("reported_by"),
        col("reported_source"),
        col("risk_level"),
        col("status"),
        col("watch_type"),
        col("watchlist_id"),
        F.input_file_name().alias("source_file"),
        F.current_timestamp().alias("ingestion_timestamp")
    )
    # print(bronze_df)
    # change the format from parquet to console to debug the code
    query = bronze_df.writeStream\
        .format("parquet")\
        .outputMode("append")\
        .option(
            "path",
            "hdfs://localhost:9000/data/bronze/fraud_watchlist"
        )\
        .option(
            "checkpointLocation",
            "hdfs://localhost:9000/data/checkpoint/fraud_watchlist"
        )\
        .start()
    query.awaitTermination()  
    spark.stop()
    
    
if __name__ == "__main__" :
        main()
