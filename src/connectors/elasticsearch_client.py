import os

from elasticsearch import Elasticsearch


# Elasticsearch configuration
ELASTICSEARCH_URL = os.getenv(
    "ELASTICSEARCH_URL",
    "http://localhost:9200"
)


def get_elasticsearch_client():
    """
    Create and return an Elasticsearch client.
    """

    es = Elasticsearch(
        ELASTICSEARCH_URL,
        request_timeout=30
    )

    try:
        response = es.info()

        print(
            "Connected to Elasticsearch successfully! "
            f"Version: {response['version']['number']}"
        )

        return es

    except Exception as error:
        es.close()

        raise ConnectionError(
            f"Elasticsearch connection failed: {error}"
        ) from error


if __name__ == "__main__":
    es = get_elasticsearch_client()
    es.close()