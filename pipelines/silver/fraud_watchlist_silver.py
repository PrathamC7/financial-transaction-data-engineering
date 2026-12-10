from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, TimestampType
)


spark = SparkSession.builder\
        .appName("fraud watchlist silver")\
        .getOrCreate()

BRONZE_PATH = "hdfs://localhost:9000/data/bronze/fraud_watchlist"

SILVER_PATH = "hdfs://localhost:9000/data/silver/fraud_watchlist"

QUARANTINE_PATH = "hdfs://localhost:9000/data/quarantine/fraud_watchlist"

SILVER_CHECKPOINT = "hdfs://localhost:9000/data/checkpoint/silver/fraud_watchlist"

QUARANTINE_CHECKPOINT = "hdfs://localhost:9000/data/checkpoint/quarantine/fraud_watchlist"


def main() :
    bronze_schema = StructType([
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
        StructField("city", StringType(), True),
        StructField("source_file", StringType(), True),
        StructField("ingestion_timestamp", TimestampType(), True)
    ])
    bronze_df = spark.readStream\
                .format("parquet")\
                .schema(bronze_schema)\
                .load(BRONZE_PATH)
    cleaned_df = bronze_df.select(
        F.upper(F.trim(F.col("watchlist_id"))).alias("watchlist_id"),
        F.upper(F.trim(F.col("watch_type"))).alias("watch_type"),
        F.trim(F.col("entity_id")).alias("entity_id"),
        F.upper(F.trim(F.col("risk_level"))).alias("risk_level"),
        F.upper(F.trim(F.col("action"))).alias("action"),
        F.trim(F.col("reason_code")).alias("reason_code"),
        F.col("reason_description"),
        F.upper(F.trim(F.col("status"))).alias("status"),
        F.to_timestamp(
            F.col("effective_from"),
            "dd-MMM-yyyy HH:mm:ss"
        ).alias("effective_from"),
        F.col("reported_by"),
        F.col("reported_source"),
        F.col("country"),
        F.col("city"),
        F.col("source_file"),
        F.col("ingestion_timestamp").alias(
            "bronze_ingestion_timestamp"
        ),
        F.current_timestamp().alias(
            "silver_ingestion_timestamp"
        )
    )
    ## PREPROCESSING
      # ---------------------------------
    # DATA QUALITY VALIDATION
    # ---------------------------------
    watchlist_id_valid = (
        F.coalesce(F.trim(F.col("watchlist_id")), F.lit("")) != ""
    )

    entity_id_valid = (
        F.coalesce(F.trim(F.col("entity_id")), F.lit("")) != ""
    )

    reason_code_valid = (
        F.coalesce(F.trim(F.col("reason_code")), F.lit("")) != ""
    )
    watch_type_valid = F.coalesce(
        F.col("watch_type") == "CARD",
        F.lit(False)
    )

    risk_level_valid = F.coalesce(
        F.col("risk_level").isin(
            "HIGH", "CRITICAL", "MEDIUM", "LOW"
        ),
        F.lit(False)
    )

    action_valid = F.coalesce(
        F.col("action") == "ADD",
        F.lit(False)
    )

    status_valid = F.coalesce(
        F.col("status") == "ACTIVE",
        F.lit(False)
    )
    
    effective_from_valid = F.col("effective_from").isNotNull()
    
    # Combine all validation conditions
    is_valid = (
        watchlist_id_valid &
        watch_type_valid &
        entity_id_valid &
        risk_level_valid &
        action_valid &
         status_valid &
         effective_from_valid & 
         reason_code_valid
    )
    
    # Generate validation reasons
    validation_reason = F.concat_ws(
        ", ",
        F.when(~watchlist_id_valid, "INVALID_WATCHLIST_ID"),
        F.when(~watch_type_valid, "INVALID_WATCH_TYPE"),
        F.when(~entity_id_valid, "INVALID_ENTITY_ID"),
        F.when(~risk_level_valid, "INVALID_RISK_LEVEL"),
        F.when(~action_valid, "INVALID_ACTION"),
        F.when(~status_valid, "INVALID_STATUS"),
        F.when(~effective_from_valid, "INVALID_EFFECTIVE_FROM"),
        F.when(~reason_code_valid, "INVALID_REASON_CODE")
    )
    
    validated_df = cleaned_df \
        .withColumn("is_valid", is_valid) \
        .withColumn("validation_reason", validation_reason)
        
    # ---------------------------------
    # WRITE SILVER STREAM
    # ---------------------------------
    # Separate valid and invalid records

    valid_df = validated_df.filter(
        F.col("is_valid")
    )

    invalid_df = validated_df.filter(
        ~F.col("is_valid")
    )
    
    silver_df = valid_df.drop(
        "is_valid",
        "validation_reason"
    )
    quarantine_df = invalid_df
    
    def write_silver_batch(batch_df, batch_id):
        if not batch_df.isEmpty():
            batch_df.write \
                .format("parquet") \
                .mode("append") \
                .save(SILVER_PATH)


    def write_quarantine_batch(batch_df, batch_id):
        if not batch_df.isEmpty():
            batch_df.write \
                .format("parquet") \
                .mode("append") \
                .save(QUARANTINE_PATH)


    silver_query = (
        silver_df.writeStream
        .foreachBatch(write_silver_batch)
        .option("checkpointLocation", SILVER_CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )

    quarantine_query = (
        quarantine_df.writeStream
        .foreachBatch(write_quarantine_batch)
        .option("checkpointLocation", QUARANTINE_CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )


    spark.streams.awaitAnyTermination()
    spark.stop()
    
    
    


if __name__ == "__main__" :
    main()