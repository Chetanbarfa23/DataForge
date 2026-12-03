from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("VerifyDataForgeStreaming")
    .getOrCreate()
)

s3_path = "s3a://dataforge-bronze-chetan-2026/streaming/products/"

df = spark.read.parquet(s3_path)

print("\n========== DATA SCHEMA ==========")
df.printSchema()

print("\n========== SAMPLE PRODUCT EVENTS ==========")
df.show(10, truncate=False)

print("\n========== TOTAL RECORDS ==========")
print(df.count())

spark.stop()