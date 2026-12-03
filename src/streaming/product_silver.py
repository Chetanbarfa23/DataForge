import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    to_timestamp,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

BRONZE_PATH = (
    "s3a://dataforge-bronze-chetan-2026/streaming/products/"
)

SILVER_PATH = (
    "s3a://dataforge-bronze-chetan-2026/streaming/silver_products/"
)


def main():
  # creating spark session 
    spark = (
        SparkSession.builder
        .appName("DataForgeStreamingSilver")
        .getOrCreate()
    )

    try:
        logging.info("Reading Bronze streaming data from S3")

        df = spark.read.parquet(BRONZE_PATH)

        logging.info("Applying Silver transformations")

        # Remove duplicate events
        df = df.dropDuplicates(["event_id"])

        # Remove records with missing important values
        df = df.dropna(
            subset=["event_id", "product_id", "product_name", "price"]
        )

        # Keep only valid product prices
        df = df.filter(col("price") > 0)

        # Convert timestamp string into timestamp datatype
        df = df.withColumn(
            "event_timestamp",
            to_timestamp(col("event_timestamp"))
        )

        # Add processing timestamp
        df = df.withColumn(
            "processed_at",
            current_timestamp()
        )

        logging.info("Writing cleaned data to Silver layer")

        df.write \
            .mode("overwrite") \
            .parquet(SILVER_PATH)

        logging.info("Silver transformation completed successfully")

        print("\n========== SILVER DATA SCHEMA ==========")
        df.printSchema()

        print("\n========== CLEANED PRODUCT EVENTS ==========")
        df.show(10, truncate=False)

        print("\n========== TOTAL SILVER RECORDS ==========")
        print(df.count())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()