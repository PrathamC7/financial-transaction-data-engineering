
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .appName("fraud_card_alert")
    .getOrCreate()
)


# HDFS paths
TRANSACTIONS_PATH = "hdfs://localhost:9000/data/silver/transactions"

WATCHLIST_PATH = "hdfs://localhost:9000/data/silver/fraud_watchlist"

CUSTOMERS_PATH = "hdfs://localhost:9000/data/silver/customers"

GOLD_PATH = "hdfs://localhost:9000/data/gold/fraud_card_alert"

CHECKPOINT_PATH = "hdfs://localhost:9000/data/checkpoint/gold/fraud_card_alert"


# Read schemas
transactions_schema = (
    spark.read
    .parquet(TRANSACTIONS_PATH)
    .schema
)

watchlist_schema = (
    spark.read
    .parquet(WATCHLIST_PATH)
    .schema
)

# transactions_schema = None
# watchlist_schema = None


# Read transactions as streaming DataFrame
transactions = (
    spark.readStream
    .format("parquet")
    .schema(transactions_schema)
    .load(TRANSACTIONS_PATH)
)


# Read fraud watchlist as streaming DataFrame
fraud_watchlist = (
    spark.readStream
    .format("parquet")
    .schema(watchlist_schema)
    .load(WATCHLIST_PATH)
)


# Read customers as static DataFrame
customers = spark.read.parquet(CUSTOMERS_PATH)


# Assign aliases
t = transactions.alias("t")
w = fraud_watchlist.alias("w")
c = customers.alias("c")


# Apply watermarks
transactions_with_watermark = (
    t.withWatermark("transaction_timestamp", "5 minutes")
)

fraud_watchlist_with_watermark = (
    w.withWatermark("effective_from", "5 minutes")
)


# Match transactions against the fraud watchlist
fraud_detected = (
    transactions_with_watermark
    .join(
        fraud_watchlist_with_watermark,
        F.col("t.card_number") == F.col("w.entity_id"),
        "inner"
    )
    .join(
        c,
        F.col("t.customer_id") == F.col("c.customer_id"),
        "left"
    )
    .select(

        # Alert identification
        F.concat_ws(
            "-",
            F.lit("FRAUD"),
            F.col("t.transaction_id"),
            F.col("w.watchlist_id")
        ).alias("alert_id"),

        F.lit("FRAUD_WATCHLIST_MATCH").alias("alert_type"),
        F.current_timestamp().alias("alert_timestamp"),

        # Transaction details
        F.col("t.transaction_id"),
        F.col("t.customer_id"),
        F.col("c.email").alias("customer_email"),

        F.concat_ws(
            " ",
            F.col("c.first_name"),
            F.col("c.last_name")
        ).alias("customer_name"),

        F.col("t.card_number"),
        F.col("t.amount"),
        F.col("t.currency"),
        F.col("t.merchant_id"),
        F.col("t.merchant_name"),
        F.col("t.merchant_category"),
        F.col("t.transaction_type"),
        F.col("t.payment_channel"),
        F.col("t.device_id"),
        F.col("t.city").alias("transaction_city"),
        F.col("t.country").alias("transaction_country"),
        F.col("t.transaction_timestamp"),
        F.col("t.is_international"),
        F.col("t.status").alias("transaction_status"),

        # Fraud watchlist details
        F.col("w.watchlist_id"),
        F.col("w.watch_type"),
        F.col("w.risk_level"),
        F.col("w.action"),
        F.col("w.reason_code"),
        F.col("w.reason_description"),
        F.col("w.effective_from").alias("watchlist_effective_from"),
        F.col("w.reported_by"),
        F.col("w.reported_source"),
        F.col("w.city").alias("watchlist_city"),
        F.col("w.country").alias("watchlist_country")
    )
)


# Write alerts to Gold
query = (
    fraud_detected.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", GOLD_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

query.awaitTermination()
