import logging
import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    window,
    count,
    avg,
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
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "products"
AWS_PROFILE = "datafrog"
AWS_REGION = "ap-southeast-2"
S3_BUCKET = "dataforge-bronze-chetan-2026"
GOLD_PATH = (
    f"s3a://{S3_BUCKET}/streaming/gold_window_analytics/"
)
CHECKPOINT_PATH = (
    f"s3a://{S3_BUCKET}/streaming/checkpoints/window_analytics/"
)
# ============================================================
# STEP 2: LOGGING
# ============================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
# ============================================================
# STEP 3: MAIN FUNCTION
# ============================================================
def main():
    spark = (
        SparkSession.builder
        .appName("DataForgeProductWindowAnalytics")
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
        # STEP 4: AWS CREDENTIALS
        # ----------------------------------------------------
        logging.info("Loading AWS credentials")
        session = boto3.Session(
            profile_name=AWS_PROFILE,
            region_name=AWS_REGION,
        )
        credentials = session.get_credentials()
        if credentials is None:
            raise RuntimeError("AWS credentials not found")
        frozen_credentials = credentials.get_frozen_credentials()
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
        # STEP 5: DEFINE PRODUCT EVENT SCHEMA
        # ----------------------------------------------------
        schema = StructType([
            StructField("event_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("product_id", IntegerType(), True),
            StructField("product_name", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("event_timestamp", StringType(), True),
        ])
        # ----------------------------------------------------
        # STEP 6: READ EVENTS FROM KAFKA
        # ----------------------------------------------------
        logging.info("Connecting to Kafka")
        kafka_stream = (
            spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                KAFKA_BOOTSTRAP_SERVERS,
            )
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "latest")
            .load()
        )
        # ----------------------------------------------------
        # STEP 7: PARSE JSON EVENTS
        # ----------------------------------------------------
        parsed_events = (
            kafka_stream
            .selectExpr(
                "CAST(value AS STRING) AS json_value"
            )
            .select(
                from_json(
                    col("json_value"),
                    schema,
                ).alias("data")
            )
            .select("data.*")
        )
        # ----------------------------------------------------
        # STEP 8: DATA QUALITY CHECKS
        # ----------------------------------------------------
        events = (
            parsed_events
            .withColumn(
                "event_timestamp",
                to_timestamp(col("event_timestamp")),
            )
        )
        valid_events = events.filter(
            col("event_id").isNotNull()
            & (col("event_id") != "")
            & col("product_id").isNotNull()
            & (col("product_id") > 0)
            & col("product_name").isNotNull()
            & (col("product_name") != "")
            & col("price").isNotNull()
            & (col("price") > 0)
            & col("event_timestamp").isNotNull()
        )
        logging.info("Data quality checks applied")
        # ----------------------------------------------------
        # STEP 9: EVENT-TIME WINDOW AGGREGATION
        # ----------------------------------------------------
        gold_analytics = (
            valid_events
            # Allow events arriving up to 2 minutes late
            .withWatermark(
                "event_timestamp",
                "2 minutes",
            )
            # Create 1-minute product windows
            .groupBy(
                window(
                    col("event_timestamp"),
                    "1 minute",
                ),
                col("product_id"),
                col("product_name"),
            )
            # Calculate analytics
            .agg(
                count("*").alias("total_views"),
                avg("price").alias("average_price"),
            )
            # Extract window boundaries
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("product_id"),
                col("product_name"),
                col("total_views"),
                col("average_price"),
            )
            # Add processing timestamp
            .withColumn(
                "processed_at",
                current_timestamp(),
            )
        )
        # ----------------------------------------------------
        # STEP 10: WRITE GOLD DATA TO S3
        # ----------------------------------------------------
        logging.info("Starting Gold analytics streaming")
        query = (
            gold_analytics.writeStream
            # Append completed windows after watermark passes
            .outputMode("append")
            .format("parquet")
            .option(
                "path",
                GOLD_PATH,
            )
            .option(
                "checkpointLocation",
                CHECKPOINT_PATH,
            )
            .start()
        )
        logging.info("DataForge Gold streaming started")
        logging.info(f"Gold output: {GOLD_PATH}")
        query.awaitTermination()
    except KeyboardInterrupt:
        logging.info("Stopping Gold analytics streaming")
    except Exception:
        logging.exception("Gold analytics failed")
        raise
    finally:
        spark.stop()
        logging.info("Spark session stopped")
# ============================================================
# STEP 11: APPLICATION ENTRY POINT
# ============================================================
if __name__ == "__main__":
    main()