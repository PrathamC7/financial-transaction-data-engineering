
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType,
    BooleanType, IntegerType
)


transaction_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("card_number", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("merchant_name", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("payment_channel", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("country", StringType(), True),
    StructField("transaction_timestamp", StringType(), True),
    StructField("is_international", BooleanType(), True),
    StructField("fraud_score", IntegerType(), True),
    StructField("fraud_reason", StringType(), True),
    StructField("status", StringType(), True)
])

# Create Spark session
spark = (
    SparkSession.builder
    .appName("transactions_silver")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)

BRONZE_PATH = "hdfs://localhost:9000/data/bronze/transactions"

# Read Bronze as a streaming DataFrame
bronze_df = (
    spark.readStream
    .format("parquet")
    .schema(
        spark.read
        .format("parquet")
        .load(BRONZE_PATH)
        .schema
    )
    .load(BRONZE_PATH)
)

print("Bronze transaction schema:")
bronze_df.printSchema()

# Select sample records for inspection
query = (
    bronze_df
    .select("value", "topic", "partition", "offset", "timestamp",
            "ingestion_timestamp")
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .option("numRows", 5)
    .start()
)

parsed_df = bronze_df.withColumn(
    "transaction",
    F.from_json(F.col("value"), transaction_schema)
)

transaction_df = parsed_df.select(
    "transaction.*",
    "topic",
    "partition",
    "offset",
    "timestamp",
    "ingestion_timestamp"
)
transaction_df = transaction_df.withColumn(
    "transaction_timestamp",
    F.to_timestamp("transaction_timestamp")
)
transaction_df = transaction_df.withColumn(
    "silver_ingestion_timestamp",
    F.current_timestamp()
)
query = (
    transaction_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option(
        "path",
        "hdfs://localhost:9000/data/silver/transactions"
    )
    .option(
        "checkpointLocation",
        "hdfs://localhost:9000/data/checkpoint/transactions_silver"
    )
    .start()
)

query.awaitTermination()


query.awaitTermination()
