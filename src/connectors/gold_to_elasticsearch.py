import logging

from pyspark.sql import SparkSession
from elasticsearch import helpers

from src.connectors.elasticsearch_client import (
    get_elasticsearch_client
)


# Configuration
GOLD_PATH = (
    "s3a://dataforge-bronze-chetan-2026/streaming/gold_products/"
)

INDEX_NAME = "dataforge_product_analytics"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)


def main():

    spark = (
        SparkSession.builder
        .appName("DataForgeGoldToElasticsearch")
        .getOrCreate()
    )

    es = None

    try:
        # Step 1: Read Gold data from S3
        logging.info("Reading Gold data from S3")

        df = spark.read.parquet(GOLD_PATH)

        # Step 2: Connect to Elasticsearch
        logging.info("Connecting to Elasticsearch")

        es = get_elasticsearch_client()

        # Step 3: Create Elasticsearch index
        if not es.indices.exists(index=INDEX_NAME):

            es.indices.create(
                index=INDEX_NAME,
                mappings={
                    "properties": {
                        "product_id": {"type": "integer"},
                        "product_name": {"type": "keyword"},
                        "total_views": {"type": "long"},
                        "average_price": {"type": "double"},
                        "processed_at": {"type": "date"}
                    }
                }
            )

            logging.info("Elasticsearch index created")

        # Step 4: Convert Spark rows into Elasticsearch documents
        records = df.toLocalIterator()

        def generate_documents():

            for row in records:

                document = row.asDict(recursive=True)

                yield {
                    "_index": INDEX_NAME,
                    "_id": str(document["product_id"]),
                    "_source": document
                }

        # Step 5: Upload documents
        success, errors = helpers.bulk(
            es,
            generate_documents(),
            raise_on_error=False
        )

        if errors:
            raise RuntimeError(
                f"Elasticsearch indexing errors: {errors[:3]}"
            )

        logging.info(
            "Successfully indexed %s Gold records",
            success
        )

    finally:

        if es is not None:
            es.close()

        spark.stop()


if __name__ == "__main__":
    main()