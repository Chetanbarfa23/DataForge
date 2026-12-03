import logging
import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    current_timestamp,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)
# ============================================================
# STEP 1: CONFIGURATION
# ============================================================
KAFKA_SERVERS = "localhost:9092"
KAFKA_TOPIC = "products"
AWS_PROFILE = "datafrog"
AWS_REGION = "ap-southeast-2"
S3_BUCKET = "dataforge-bronze-chetan-2026"
SILVER_PATH = (
    f"s3a://{S3_BUCKET}/streaming/silver_products/"
)
CHECKPOINT_PATH = (
    f"s3a://{S3_BUCKET}/streaming/checkpoints/silver/"
)
# ============================================================
# STEP 2: LOGGING
# ============================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
# ============================================================
# STEP 3: PRODUCT EVENT SCHEMA
# ============================================================
product_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("product_name", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("event_timestamp", StringType(), True),
])
# ============================================================
# STEP 4: MAIN FUNCTION
# ============================================================
def main():
    logging.info("Starting DataForge Silver Streaming")
    # --------------------------------------------------------
    # Create Spark Session
    # --------------------------------------------------------
    spark = (
        SparkSession.builder
        .appName("DataForgeStreamingSilver")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,"
            "org.apache.hadoop:hadoop-aws:3.5.0",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        # ----------------------------------------------------
        # STEP 5: AWS CREDENTIALS
        # ----------------------------------------------------
        logging.info("Loading AWS credentials")
        session = boto3.Session(
            profile_name=AWS_PROFILE,
            region_name=AWS_REGION,
        )
        credentials = session.get_credentials()
        if credentials is None:
            raise RuntimeError(
                "AWS credentials not found. "
                "Check your datafrog AWS profile."
            )
        frozen_credentials = credentials.get_frozen_credentials()
        # Configure Hadoop S3A
        hadoop_conf = (
            spark.sparkContext._jsc.hadoopConfiguration()
        )
        hadoop_conf.set(
            "fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        hadoop_conf.set(
            "fs.s3a.endpoint.region",
            AWS_REGION,
        )
        hadoop_conf.set(
            "fs.s3a.access.key",
            frozen_credentials.access_key,
        )
        hadoop_conf.set(
            "fs.s3a.secret.key",
            frozen_credentials.secret_key,
        )
        if frozen_credentials.token:
            hadoop_conf.set(
                "fs.s3a.session.token",
                frozen_credentials.token,
            )
            hadoop_conf.set(
                "fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
        else:
            hadoop_conf.set(
                "fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
        logging.info("AWS credentials configured successfully")
        # ----------------------------------------------------
        # STEP 6: READ EVENTS FROM KAFKA
        # ----------------------------------------------------
        logging.info("Connecting to Kafka")
        events = (
            spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                KAFKA_SERVERS,
            )
            .option(
                "subscribe",
                KAFKA_TOPIC,
            )
            .option(
                "startingOffsets",
                "latest",
            )
            .load()
        )
        # ----------------------------------------------------
        # STEP 7: JSON PARSING AND DATA CLEANING
        # ----------------------------------------------------
        logging.info("Applying Silver transformations")
        silver = (
            events
            # Convert Kafka binary value into a string
            .selectExpr(
                "CAST(value AS STRING) AS json_value"
            )
            # Parse JSON
            .select(
                from_json(
                    col("json_value"),
                    product_schema,
                ).alias("data")
            )
            # Extract product fields
            .select("data.*")
            # Remove invalid records
            .filter(
                col("event_id").isNotNull()
                & col("product_id").isNotNull()
                & col("product_name").isNotNull()
                & col("price").isNotNull()
                & (col("price") > 0)
            )
            # Convert event timestamp
            .withColumn(
                "event_timestamp",
                to_timestamp(col("event_timestamp")),
            )
            # Remove invalid timestamps
            .filter(
                col("event_timestamp").isNotNull()
            )
            # Handle late-arriving events
            .withWatermark(
                "event_timestamp",
                "10 minutes",
            )
            # Remove duplicate event IDs within the watermark
            .dropDuplicates(["event_id"])
            # Add processing timestamp
            .withColumn(
                "processed_at",
                current_timestamp(),
            )
        )
        # ----------------------------------------------------
        # STEP 8: WRITE SILVER DATA TO S3
        # ----------------------------------------------------
        logging.info("Writing Silver data to S3")
        query = (
            silver.writeStream
            .format("parquet")
            .outputMode("append")
            .option(
                "path",
                SILVER_PATH,
            )
            .option(
                "checkpointLocation",
                CHECKPOINT_PATH,
            )
            .start()
        )
        logging.info(
            "DataForge Silver Streaming started successfully"
        )
        logging.info(f"Silver S3 path: {SILVER_PATH}")
        logging.info(
            f"Checkpoint path: {CHECKPOINT_PATH}"
        )
        # ----------------------------------------------------
        # STEP 9: KEEP STREAMING RUNNING
        # ----------------------------------------------------
        query.awaitTermination()
    except KeyboardInterrupt:
        logging.info("Stopping Silver Streaming")
    finally:
        spark.stop()
        logging.info("Spark session stopped")
# ============================================================
# STEP 10: APPLICATION ENTRY POINT
# ============================================================
if __name__ == "__main__":
    main()