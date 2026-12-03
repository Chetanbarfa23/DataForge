from datetime import datetime, timedelta
import boto3
from airflow.sdk import dag, task
BUCKET_NAME = "dataforge-bronze-chetan-2026"


@dag(
    dag_id="dataforge_streaming_analytics",
    description="Automate Streaming Silver and Gold transformations",
    start_date=datetime(2026, 10, 31),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "dataforge",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["dataforge", "streaming", "spark"],
)
def streaming_analytics_pipeline():

    # Task 1: Streaming Bronze to Silver

    @task.bash
    def silver_transformation():

        return """
        set -e

        cd /opt/airflow/project

        export AWS_ACCESS_KEY_ID="$(aws configure get aws_access_key_id --profile datafrog)"
        export AWS_SECRET_ACCESS_KEY="$(aws configure get aws_secret_access_key --profile datafrog)"

        spark-submit \
            --packages org.apache.hadoop:hadoop-aws:3.5.0 \
            --conf spark.hadoop.fs.s3a.endpoint.region=ap-southeast-2 \
            src/streaming/product_silver.py
        """

    # Task 2: Streaming Silver to Gold

    @task.bash
    def gold_transformation():

        return """
        set -e

        cd /opt/airflow/project

        export AWS_ACCESS_KEY_ID="$(aws configure get aws_access_key_id --profile datafrog)"
        export AWS_SECRET_ACCESS_KEY="$(aws configure get aws_secret_access_key --profile datafrog)"

        spark-submit \
            --packages org.apache.hadoop:hadoop-aws:3.5.0 \
            --conf spark.hadoop.fs.s3a.endpoint.region=ap-southeast-2 \
            src/streaming/product_gold.py
        """

    # Task 3: Validate Gold output in S3

    @task
    def validate_gold_output():

        session = boto3.Session(profile_name="datafrog")

        s3 = session.client("s3")

        response = s3.list_objects_v2(
            Bucket=BUCKET_NAME,
            Prefix="streaming/gold_products/",
        )

        parquet_files = [
            obj["Key"]
            for obj in response.get("Contents", [])
            if obj["Key"].endswith(".parquet")
        ]

        if not parquet_files:
            raise ValueError("Gold Parquet files not found in S3!")

        print("Gold validation successful!")
        print(f"Parquet files found: {len(parquet_files)}")
   
    # Task 4: Upload Gold data to Elasticsearch

    @task.bash
    def upload_to_elasticsearch():

        return """
        set -e

        cd /opt/airflow/project

        export AWS_ACCESS_KEY_ID="$(aws configure get aws_access_key_id --profile datafrog)"
        export AWS_SECRET_ACCESS_KEY="$(aws configure get aws_secret_access_key --profile datafrog)"
        export PYTHONPATH=/opt/airflow/project

        spark-submit \
            --packages org.apache.hadoop:hadoop-aws:3.5.0 \
            --conf spark.hadoop.fs.s3a.endpoint.region=ap-southeast-2 \
            src/connectors/gold_to_elasticsearch.py
        """

    
    # Task dependencies

    silver = silver_transformation()

    gold = gold_transformation()

    validation = validate_gold_output()

    elasticsearch = upload_to_elasticsearch()

    silver >> gold >> validation >>  elasticsearch


streaming_analytics_pipeline()

