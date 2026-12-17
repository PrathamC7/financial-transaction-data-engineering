
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .appName("high_value_transactions_alert")
    .getOrCreate()
)


TRANSACTIONS_PATH = "hdfs://localhost:9000/data/silver/transactions"
CUSTOMERS_PATH = "hdfs://localhost:9000/data/silver/customers"

GOLD_PATH = "hdfs://localhost:9000/data/gold/high_value_transactions_alert"
CHECKPOINT_PATH = "hdfs://localhost:9000/data/checkpoint/gold/high_value_transactions_alert"


# Read Silver transactions as a streaming DataFrame
transactions = (
    spark.readStream
    .format("parquet")
    .schema(spark.read.parquet(TRANSACTIONS_PATH).schema)
    .load(TRANSACTIONS_PATH)
)


# Read Silver customers as a static DataFrame
customers = spark.read.parquet(CUSTOMERS_PATH)


joined_df = (
    transactions
    .join(
        customers,
        transactions.customer_id == customers.customer_id,
        "left"
    )
    .filter(
        F.col("amount") > F.col("transaction_limit")
    )
    .select(
        F.concat_ws(
            "-", F.lit("ALERT"), transactions.transaction_id
        ).alias("alert_id"),

        F.lit("HIGH_VALUE_TRANSACTION").alias("alert_type"),
        F.current_timestamp().alias("alert_timestamp"),

        transactions.transaction_id,
        transactions.customer_id,
        customers.email.alias("customer_email"),

        F.concat_ws(
            " ", customers.first_name, customers.last_name
        ).alias("customer_name"),

        transactions.amount.alias("transaction_amount"),
        customers.transaction_limit,
        transactions.currency,
        transactions.merchant_name,
        transactions.merchant_category,
        transactions.transaction_type,
        transactions.payment_channel,
        transactions.city,
        transactions.country,
        transactions.is_international,
        transactions.transaction_timestamp,
        transactions.status
    )
)


# query = (
#     joined_df.writeStream
#     .format("console")
#     .outputMode("append")
#     # .option("path", GOLD_PATH)
#     # .option("checkpointLocation", CHECKPOINT_PATH)
#     .start()
# )
query = (
    joined_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", GOLD_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)
query.awaitTermination()
