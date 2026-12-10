
import os
import json
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime, timedelta
from pyspark.sql.window import Window
# =====================================================
# Configuration
# =====================================================

JDBC_URL = "jdbc:mysql://localhost:3306/finance"

MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "root")

SILVER_PATH = "hdfs://localhost:9000/data/silver/customers"

SILVER_INVALID_PATH = (
    "hdfs://localhost:9000/data/silver/customers/invalid"
)

WATERMARK_PATH = (
    "hdfs://localhost:9000/data/silver/customers/metadata/customer_watermark.json"
)





def write_customer_data(spark, valid_df, invalid_df):

    hadoop_conf = spark._jsc.hadoopConfiguration()

    silver_path = spark._jvm.org.apache.hadoop.fs.Path(SILVER_PATH)
    fs = silver_path.getFileSystem(hadoop_conf)

    # Check whether actual Parquet data files exist
    has_parquet_data = False

    if fs.exists(silver_path):
        files = fs.listStatus(silver_path)

        has_parquet_data = any(
            status.isFile()
            and status.getPath().getName().startswith("part-")
            and status.getPath().getName().endswith(".parquet")
            for status in files
        )

    if has_parquet_data:
        print("Existing Silver data found.")

        existing_df = spark.read.parquet(SILVER_PATH)
        combined_df = existing_df.unionByName(valid_df)

    else:
        print("No existing Silver Parquet data. Initial load.")

        combined_df = valid_df

    # Keep latest record per customer
    window_spec = (
        Window
        .partitionBy("customer_id")
        .orderBy(F.col("update_timestamp").desc())
    )

    final_silver_df = (
        combined_df
        .withColumn("row_num", F.row_number().over(window_spec))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    final_silver_df.write \
        .format("parquet") \
        .mode("overwrite") \
        .save(SILVER_PATH)

    if invalid_df.limit(1).count() > 0:
        invalid_df.write \
            .format("parquet") \
            .mode("append") \
            .save(SILVER_INVALID_PATH)

    print("Customer Silver data written successfully.")


# =====================================================
# Calculate Overlap Timestamp
# =====================================================

def get_overlap_timestamp(current_watermark):

    if current_watermark is None:
        return None

    watermark_dt = datetime.strptime(
        current_watermark,
        "%Y-%m-%d %H:%M:%S"
    )

    overlap_dt = watermark_dt - timedelta(minutes=5)

    return overlap_dt.strftime("%Y-%m-%d %H:%M:%S")


def validate_customer_records(df):

    valid_condition = (
        # Required string fields
        F.col("customer_id").isNotNull() &
        (F.trim(F.col("customer_id")) != "") &

        F.col("first_name").isNotNull() &
        (F.trim(F.col("first_name")) != "") &

        F.col("last_name").isNotNull() &
        (F.trim(F.col("last_name")) != "") &

        F.col("gender").isNotNull() &
        (F.trim(F.col("gender")) != "") &

        # Age validation
        F.col("age").isNotNull() &
        (F.col("age") > 0) &

        # Financial fields
        F.col("annual_income").isNotNull() &
        (F.col("annual_income") >= 0) &

        # Account details
        F.col("account_open_date").isNotNull() &

        F.col("risk_score").isNotNull() &
        F.col("risk_score").between(0, 100) &

        # Preferred spending range
        F.col("preferred_spending_min").isNotNull() &
        (F.col("preferred_spending_min") >= 0) &

        F.col("preferred_spending_max").isNotNull() &
        (F.col("preferred_spending_max") >= F.col("preferred_spending_min")) &

        # Contact details
        F.col("email").isNotNull() &
        (F.trim(F.col("email")) != "") 
        # & F.col("email").rlike(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$") 
        &

        # Transaction details
        F.col("transaction_limit").isNotNull() &
        (F.col("transaction_limit") > 0) &

        # Update timestamp
        F.col("update_timestamp").isNotNull()
    )

    valid_customers_df = df.filter(valid_condition)
    invalid_customers_df = df.filter(~valid_condition)

    return valid_customers_df, invalid_customers_df

# =====================================================
# Customer Column Casting
# =====================================================

def cast_customer_columns(df):

    customer_silver_df = (
        df
        .withColumn("customer_id", F.col("customer_id").cast("string"))
        .withColumn("first_name", F.col("first_name").cast("string"))
        .withColumn("last_name", F.col("last_name").cast("string"))
        .withColumn("gender", F.col("gender").cast("string"))
        .withColumn("age", F.col("age").cast("integer"))
        .withColumn("city", F.col("city").cast("string"))
        .withColumn("state", F.col("state").cast("string"))
        .withColumn("country", F.col("country").cast("string"))
        .withColumn(
            "annual_income",
            F.col("annual_income").cast("decimal(18,2)")
        )
        .withColumn("customer_segment", F.col("customer_segment").cast("string"))
        .withColumn(
            "account_open_date",
            F.expr("try_cast(account_open_date AS DATE)")
        )
        .withColumn("risk_score", F.col("risk_score").cast("integer"))
        .withColumn(
            "preferred_spending_min",
            F.col("preferred_spending_min").cast("decimal(18,2)")
        )
        .withColumn(
            "preferred_spending_max",
            F.col("preferred_spending_max").cast("decimal(18,2)")
        )
        .withColumn("preferred_city", F.col("preferred_city").cast("string"))
        .withColumn("preferred_country", F.col("preferred_country").cast("string"))
        .withColumn("trusted_device_id", F.col("trusted_device_id").cast("string"))
        .withColumn("card_number", F.col("card_number").cast("string"))
        .withColumn("card_type", F.col("card_type").cast("string"))
        .withColumn("email", F.col("email").cast("string"))
        .withColumn(
            "transaction_limit",
            F.col("transaction_limit").cast("decimal(18,2)")
        )
        .withColumn(
            "update_timestamp",
            F.col("update_timestamp").cast("timestamp")
        )
    )

    return customer_silver_df


# =====================================================
# Read Watermark
# =====================================================

def read_watermark(spark):

    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()

    path = jvm.org.apache.hadoop.fs.Path(WATERMARK_PATH)
    fs = path.getFileSystem(hadoop_conf)

    if not fs.exists(path):
        print("No watermark found. Initial full load required.")
        return None

    watermark_df = spark.read.text(WATERMARK_PATH)

    watermark_json = watermark_df.first()["value"]

    watermark_data = json.loads(watermark_json)

    watermark = watermark_data["last_processed_timestamp"]

    print("Last processed watermark:", watermark)

    return watermark


# =====================================================
# Write Watermark
# =====================================================

def write_watermark(spark, timestamp):

    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()

    target_path = jvm.org.apache.hadoop.fs.Path(WATERMARK_PATH)
    fs = target_path.getFileSystem(hadoop_conf)

    parent_path = target_path.getParent()
    fs.mkdirs(parent_path)

    watermark_data = {
        "last_processed_timestamp": timestamp
    }

    watermark_json = json.dumps(watermark_data)

    temp_dir = WATERMARK_PATH + "_tmp_" + str(uuid.uuid4())

    try:

        watermark_df = spark.createDataFrame(
            [(watermark_json,)],
            ["value"]
        )

        watermark_df.coalesce(1).write.mode("errorifexists").text(temp_dir)

        temp_path = jvm.org.apache.hadoop.fs.Path(temp_dir)

        statuses = fs.listStatus(temp_path)

        part_file = None

        for status in statuses:
            filename = status.getPath().getName()

            if filename.startswith("part-"):
                part_file = status.getPath()
                break

        if part_file is None:
            raise RuntimeError("Watermark file was not generated")

        # Replace existing watermark
        if fs.exists(target_path):
            fs.delete(target_path, False)

        if not fs.rename(part_file, target_path):
            raise RuntimeError("Failed to update watermark")

        print("Watermark successfully updated:", timestamp)

    finally:

        temp_path = jvm.org.apache.hadoop.fs.Path(temp_dir)

        if fs.exists(temp_path):
            fs.delete(temp_path, True)


# =====================================================
# Main Pipeline
# =====================================================

def main():

    if not MYSQL_PASSWORD:
        raise ValueError("Set MYSQL_PASSWORD environment variable.")

    spark = (
        SparkSession.builder
        .appName("mysql_customer_ingestion")
        .config(
            "spark.jars.packages",
            "com.mysql:mysql-connector-j:9.4.0"
        )
        .getOrCreate()
    )

    try:

        connection_properties = {
            "user": MYSQL_USER,
            "password": MYSQL_PASSWORD,
            "driver": "com.mysql.cj.jdbc.Driver"
        }


            
        current_watermark = read_watermark(spark)

        overlap_timestamp = get_overlap_timestamp(current_watermark)

        if overlap_timestamp is None:
            print("Performing initial full load...")

            customer_df = spark.read.jdbc(
                url=JDBC_URL,
                table="customers",
                properties=connection_properties
            )

        else:
            print("Performing incremental load...")

            query = f"""
            (
                SELECT *
                FROM customers
                WHERE update_timestamp >=
                    TIMESTAMP('{overlap_timestamp}')
            ) AS customer_changes
            """

            customer_df = spark.read.jdbc(
                url=JDBC_URL,
                table=query,
                properties=connection_properties
            )


        print("MySQL Source Schema:")
        customer_df.printSchema()
        
        customer_silver_df = cast_customer_columns(customer_df)

        valid_customers_df, invalid_customers_df = (
            validate_customer_records(customer_silver_df)
        )

        print("Valid customers:", valid_customers_df.count())
        print("Invalid customers:", invalid_customers_df.count())

        write_customer_data(
            spark,
            valid_customers_df,
            invalid_customers_df
        )
        
        # Update watermark only after successful writes
        max_timestamp = (
            customer_silver_df
            .agg(F.max("update_timestamp").alias("max_timestamp"))
            .first()["max_timestamp"]
        )
        
        if max_timestamp is not None:
            write_watermark(
                spark,
                max_timestamp.strftime("%Y-%m-%d %H:%M:%S")
            )

            print("Watermark updated:", max_timestamp)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
