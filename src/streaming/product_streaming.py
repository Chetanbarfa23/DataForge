
import boto3

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)


# ============================================================
# STEP 1: CONFIGURATION - Connection ki details set karo
# ============================================================

# Kafka server ka address jahan se product events milenge
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

# Kafka ka woh topic jahan product events aa rahe hain
KAFKA_TOPIC = "products"

# AWS S3 bucket ka naam jahan processed data save hoga
S3_BUCKET = "dataforge-bronze-chetan-2026"

# S3 bucket ki AWS region (Sydney)
S3_REGION = "ap-southeast-2"

# Yahan actual product data Parquet files mein save hoga
S3_OUTPUT_PATH = (
    f"s3a://{S3_BUCKET}/streaming/products/"
)

# Yahan Spark apni processing progress ka record rakhega
S3_CHECKPOINT_PATH = (
    f"s3a://{S3_BUCKET}/streaming/checkpoints/products/"
)


def main():

    # ========================================================
    # STEP 2: AWS CREDENTIALS - AWS se access lene ki taiyari
    # ========================================================

    # Computer par configured 'datafrog' AWS CLI profile use karo
    session = boto3.Session(
        profile_name="datafrog",
        region_name=S3_REGION,
    )

    # Is profile se AWS credentials nikalo
    credentials = session.get_credentials()

    # Agar credentials nahi mile, toh error dekar program rok do
    if credentials is None:
        raise RuntimeError(
            "AWS credentials nahi mile. "
            "Apna 'datafrog' profile check karo."
        )

    # Credentials ka stable snapshot lo
    frozen_credentials = credentials.get_frozen_credentials()

    # ========================================================
    # STEP 3: SPARK SESSION - Spark engine start karo
    # ========================================================c

    spark = (
        SparkSession.builder
        # Spark application ka naam rakho
        .appName("DataForgeProductStreamingToS3")

        # Kafka aur S3 ke liye required libraries provide karo
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,"
            "org.apache.hadoop:hadoop-aws:3.5.0",
        )

        # Existing Spark session ho toh use karo,
        # warna nayi session create karo
        .getOrCreate()
    )

    # Unnecessary Spark logs kam dikhao
    spark.sparkContext.setLogLevel("WARN")

    # ========================================================
    # STEP 4: S3 CONFIGURATION - Spark ko S3 ka rasta batao
    # ========================================================

    # Spark ke Hadoop configuration settings access karo
    hadoop_conf = (
        spark.sparkContext._jsc.hadoopConfiguration()
    )

    # Batao ki s3a:// path ke liye S3A filesystem use karna hai
    hadoop_conf.set(
        "fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem",
    )

    # AWS access key aur secret key use karne ka provider set karo
    hadoop_conf.set(
        "fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    )

    # AWS access key Spark ko do
    hadoop_conf.set(
        "fs.s3a.access.key",
        frozen_credentials.access_key,
    )

    # AWS secret key Spark ko do
    hadoop_conf.set(
        "fs.s3a.secret.key",
        frozen_credentials.secret_key,
    )

    # Agar temporary credentials ka token mila hai,
    # toh token bhi set karo aur temporary provider use karo
    if frozen_credentials.token:
        hadoop_conf.set(
            "fs.s3a.session.token",
            frozen_credentials.token,
        )

        hadoop_conf.set(
            "fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )

    # Spark ko S3 bucket ki region batao
    hadoop_conf.set(
        "fs.s3a.endpoint.region",
        S3_REGION,
    )

    # ========================================================
    # STEP 5: SCHEMA - Product data ka format define karo
    # ========================================================

    # Spark ko batao ki har product event mein
    # kaunse fields honge aur unka data type kya hoga
    product_schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("event_timestamp", StringType(), True),
    ])

    # ========================================================
    # STEP 6: KAFKA SE DATA READ KARO
    # ========================================================

    kafka_stream = (
        spark.readStream

        # Spark ko batao ki data Kafka se aayega
        .format("kafka")

        # Kafka server ka address set karo
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS,
        )

        # Products topic ko subscribe karo
        .option("subscribe", KAFKA_TOPIC)

        # Initial run par naye messages se start karo
        .option("startingOffsets", "latest")

        # Kafka streaming DataFrame load karo
        .load()
    )

    # ========================================================
    # STEP 7: JSON PARSE KARO AUR DATA FILTER KARO
    # ========================================================

    product_stream = (
        kafka_stream

        # Kafka ka binary message readable string mein convert karo
        # Aur us column ka naam json_value rakho
        .selectExpr(
            "CAST(value AS STRING) AS json_value"
        )

        # JSON string ko schema ke according parse karo
        # Parsed data ko product naam do
        .select(
            from_json(
                col("json_value"),
                product_schema,
            ).alias("product")
        )

        # Product ke andar ke saare fields ko
        # alag-alag DataFrame columns bana do
        .select("product.*")

        # Jis event ki ID missing hai, usko hata do
        .filter(col("event_id").isNotNull())
    )

    # ========================================================
    # STEP 8: PARQUET FILES S3 PAR SAVE KARO
    # ========================================================

    query = (
        product_stream.writeStream

        # Processed data Parquet format mein save karo
        .format("parquet")

        # Naye records ko output mein add karte raho
        .outputMode("append")

        # Actual Parquet files ki S3 location
        .option("path", S3_OUTPUT_PATH)

        # Spark ki progress aur recovery information ki location
        .option(
            "checkpointLocation",
            S3_CHECKPOINT_PATH,
        )

        # Streaming query start karo
        .start()
    )

    # Terminal par batao ki streaming start ho gayi hai
    print(
        "DataForge streaming started. "
        f"Parquet files yahan save hongi: {S3_OUTPUT_PATH}"
    )

    # ========================================================
    # STEP 9: STREAM CHALNE DO AUR SAFELY STOP KARO
    # ========================================================

    try:
        # Naye Kafka messages ka wait karo aur process karte raho
        query.awaitTermination()

    except KeyboardInterrupt:
        # Ctrl+C dabane par streaming ko stop karo
        print("DataForge streaming band ki ja rahi hai...")
        query.stop()

    finally:
        # Kaam khatam hone par Spark session close karo
        spark.stop()


# ============================================================
# STEP 10: PROGRAM KA STARTING POINT
# ============================================================

# Agar ye file directly run hui hai, toh main() chalao
if __name__ == "__main__":
    main()



