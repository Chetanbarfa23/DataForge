from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    avg,
    desc,
    current_timestamp
)


def main():

    spark = (
        SparkSession.builder
        .appName("DataForge-Streaming-Gold")
        .getOrCreate()
    )

    # Step 1: Read Silver data from S3
    silver_path = (
        "s3a://dataforge-bronze-chetan-2026/streaming/silver_products/"
    )

    df = spark.read.parquet(silver_path)

    print("Silver data loaded successfully")

    # Step 2: Aggregate product analytics
    gold_df = (
        df.groupBy("product_id", "product_name")
        .agg(
            count("*").alias("total_views"),
            avg("price").alias("average_price")
        )
        .withColumn("processed_at", current_timestamp())
        .orderBy(desc("total_views"))
    )

    # Step 3: Display Gold analytics
    gold_df.show(20, truncate=False)

    # Step 4: Write Gold data to S3
    gold_path = (
        "s3a://dataforge-bronze-chetan-2026/streaming/gold_products/"
    )

    gold_df.write.mode("overwrite").parquet(gold_path)

    print("Gold transformation completed successfully")

    spark.stop()


if __name__ == "__main__":
    main()