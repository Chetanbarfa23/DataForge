import logging
from elasticsearch import Elasticsearch, helpers
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)
# Configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "products"
ELASTICSEARCH_URL = "http://localhost:9200"
INDEX_NAME = "dataforge_product_events"
CHECKPOINT_LOCATION = "./data/local/checkpoints/elasticsearch/"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
def main():
    spark = None
    query = None
    try:
        # Create Spark session
        spark = (
            SparkSession.builder
            .appName("DataForgeKafkaToElasticsearch")
            .config(
                "spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0",
            )
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        logging.info("Spark session started successfully.")
        # Define event schema
        schema = StructType([
            StructField("event_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("product_id", IntegerType(), True),
            StructField("product_name", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("event_timestamp", StringType(), True),
        ])
        # Read events from Kafka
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
        # Parse JSON events
        product_stream = (
            kafka_stream
            .selectExpr("CAST(value AS STRING) AS json_value")
            .select(
                from_json(
                    col("json_value"),
                    schema,
                ).alias("product")
            )
            .select("product.*")
            .filter(col("event_id").isNotNull())
        )
        # Send each Spark batch to Elasticsearch
        def upload_to_elasticsearch(batch_df, batch_id):
            es = Elasticsearch(ELASTICSEARCH_URL)
            try:
                if not es.ping():
                    raise ConnectionError(
                        "Elasticsearch connection failed."
                    )
                # Create index if it does not exist
                if not es.indices.exists(index=INDEX_NAME):
                    es.indices.create(
                        index=INDEX_NAME,
                        mappings={
                            "properties": {
                                "event_id": {"type": "keyword"},
                                "event_type": {"type": "keyword"},
                                "product_id": {"type": "integer"},
                                "product_name": {"type": "keyword"},
                                "price": {"type": "double"},
                                "event_timestamp": {"type": "date"},
                            }
                        },
                    )
                # Generate Elasticsearch documents
                def generate_documents():
                    for row in batch_df.toLocalIterator():
                        document = row.asDict(recursive=True)
                        yield {
                            "_index": INDEX_NAME,
                            "_id": document["event_id"],
                            "_source": document,
                        }
                # Bulk indexing
                success, errors = helpers.bulk(
                    es,
                    generate_documents(),
                    raise_on_error=False,
                )
                if errors:
                    raise RuntimeError(
                        f"Elasticsearch errors: {errors[:3]}"
                    )
                logging.info(
                    "Batch %s: Successfully indexed %s events.",
                    batch_id,
                    success,
                )
            except Exception:
                logging.exception(
                    "Failed to process batch %s.",
                    batch_id,
                )
                raise
            finally:
                es.close()
        # Start streaming query
        query = (
            product_stream.writeStream
            .foreachBatch(upload_to_elasticsearch)
            .option(
                "checkpointLocation",
                CHECKPOINT_LOCATION,
            )
            .start()
        )
        logging.info(
            "DataForge Kafka-to-Elasticsearch streaming started."
        )
        # Wait for streaming termination
        query.awaitTermination()
        # If the query stops unexpectedly, report failure
        if not query.isActive:
            raise RuntimeError(
                "Spark streaming query stopped unexpectedly."
            )
    except KeyboardInterrupt:
        logging.info("Shutdown requested by user.")
        if query is not None and query.isActive:
            query.stop()
    except Exception:
        logging.exception(
            "Spark streaming pipeline failed."
        )
        raise
    finally:
        if query is not None and query.isActive:
            logging.info("Stopping Spark streaming query...")
            query.stop()
        if spark is not None:
            logging.info("Stopping Spark session...")
            spark.stop()
        logging.info("Spark streaming application stopped.")
if __name__ == "__main__":
    main()