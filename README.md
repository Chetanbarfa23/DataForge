# DataForge --- Enterprise-Grade Data Engineering & Lakehouse Platform

```{=html}
<p align="center">
```
`<strong>`{=html}Batch data engineering and event-stream processing with
Apache Airflow, Apache Spark, Kafka, AWS, CI/CD, and
monitoring.`</strong>`{=html}
```{=html}
</p>
```
```{=html}
<p align="center">
```
`<img alt="Python" src="https://img.shields.io/badge/Python-3.12%2B-blue">`{=html}
`<img alt="Apache Airflow" src="https://img.shields.io/badge/Apache%20Airflow-3.1.0-017CEE">`{=html}
`<img alt="Apache Spark" src="https://img.shields.io/badge/Apache%20Spark-4.2.0-E25A1C">`{=html}
`<img alt="Apache Kafka" src="https://img.shields.io/badge/Apache%20Kafka-3.9.0-231F20">`{=html}
`<img alt="AWS" src="https://img.shields.io/badge/AWS-S3%20%7C%20ECR%20%7C%20IAM-FF9900">`{=html}
`<img alt="Docker" src="https://img.shields.io/badge/Docker-Compose-2496ED">`{=html}
`<img alt="CI/CD" src="https://img.shields.io/badge/CI%2FCD-GitHub%20Actions%20%7C%20Jenkins-success">`{=html}
```{=html}
</p>
```
**DataForge** is an end-to-end data engineering project demonstrating
batch ingestion, lakehouse-style processing, event streaming, analytics,
search, orchestration, infrastructure as code, CI/CD, and monitoring.

The batch pipeline ingests product data from the DummyJSON Products API,
validates records, transforms them with PySpark, and stores Bronze,
Silver, and Gold datasets in Amazon S3. Separate streaming applications
use Kafka and Spark Structured Streaming to process synthetic
product-view events. Airflow coordinates configured workflows, while
Elasticsearch, Jenkins, GitHub Actions, Prometheus, Grafana, Docker, and
Terraform demonstrate the wider platform engineering workflow.

> **Deployment and cost scope:** Terraform definitions for AWS
> resources, including retained EKS-related module code, are present in
> the repository. An EKS cluster has **not** been provisioned. The
> current Terraform CI workflow runs formatting, initialization, and
> validation; it does not deploy infrastructure or run an infrastructure
> plan. Review AWS costs and any Terraform plan carefully before
> provisioning resources.

## Contents

-   [Highlights](#highlights)
-   [Architecture](#architecture)
-   [Technology Stack](#technology-stack)
-   [Batch Pipeline](#batch-pipeline)
-   [Lakehouse Data Layers](#lakehouse-data-layers)
-   [Kafka and Streaming Components](#kafka-and-streaming-components)
-   [Airflow Orchestration](#airflow-orchestration)
-   [Data Quality and Testing](#data-quality-and-testing)
-   [Elasticsearch](#elasticsearch)
-   [AWS and Terraform](#aws-and-terraform)
-   [CI/CD](#cicd)
-   [Monitoring and Alerting](#monitoring-and-alerting)
-   [Verification Evidence](#verification-evidence)
-   [Repository Layout](#repository-layout)
-   [Run Locally](#run-locally)
-   [Security and Secrets](#security-and-secrets)
-   [Cost Management](#cost-management)
-   [Scope and Limitations](#scope-and-limitations)
-   [Screenshots](#screenshots)
-   [Author](#author)

## Highlights

-   Product ingestion from the [DummyJSON Products
    API](https://dummyjson.com/docs/products).
-   Bronze, Silver, and Gold data layers using JSON and Parquet.
-   PySpark transformations, aggregations, and data-quality checks.
-   Airflow DAGs for batch ingestion and S3-based analytics workflows.
-   Kafka producer for synthetic product-view events.
-   Spark Structured Streaming applications for Kafka-to-S3 and
    Kafka-to-Elasticsearch processing.
-   Event-time window analytics with watermarks.
-   Amazon S3 data lake storage and Elasticsearch indexing.
-   Terraform modules and environment configuration for AWS
    infrastructure.
-   GitHub Actions for application CI, Terraform validation, and AWS
    OIDC authentication.
-   Jenkins pipeline for tests, Docker image build, and Amazon ECR
    publishing.
-   Prometheus, cAdvisor, and Grafana for container metrics, dashboards,
    and alerting.
-   Docker Compose-based local development services.

## Architecture

### Batch product pipeline

``` mermaid
flowchart TD
    A[DummyJSON Products API] --> B[Python Ingestion]
    B --> C[Bronze: Raw JSON]
    C --> D[Airflow DAG]
    D --> E[Data Quality Checks]
    E --> F[PySpark Silver Transformation]
    F --> G[Silver: Parquet]
    G --> H[PySpark Gold Transformation]
    H --> I[Gold: Analytics Parquet]
    F --> J[Amazon S3]
    I --> J
```

### Kafka streaming applications

The repository contains separate streaming applications. They are
independent consumers of the Kafka `products` topic, each with its own
processing purpose and checkpoint path.

``` mermaid
flowchart TD
    A[Python Product Event Producer] --> B[Kafka: products topic]
    B --> C[product_streaming.py]
    C --> D[S3 Streaming Bronze]
    B --> E[product_silver_stream.py]
    E --> F[S3 Streaming Silver]
    B --> G[product_window_analytics.py]
    G --> H[S3 Gold Window Analytics]
    B --> I[product_elasticsearch.py]
    I --> J[Elasticsearch: dataforge_product_events]
```

The direct Kafka-to-Silver, Kafka-to-Gold-window, and
Kafka-to-Elasticsearch jobs are separate from one another. They are
long-running applications and are not automatically launched merely
because an Airflow DAG is triggered.

### Airflow S3 analytics workflow

The `dataforge_streaming_analytics` DAG performs finite transformations
on streaming data already stored in S3. It is not the same process as
the continuous Kafka consumers.

``` mermaid
flowchart TD
    A[S3 Streaming Bronze] --> B[product_silver.py]
    B --> C[S3 Streaming Silver]
    C --> D[product_gold.py]
    D --> E[S3 Streaming Gold Products]
    E --> F[Validate Gold Parquet]
    F --> G[gold_to_elasticsearch.py]
    G --> H[Elasticsearch]
```

### Platform engineering

``` mermaid
flowchart LR
    A[GitHub Repository] --> B[GitHub Actions]
    A --> C[Jenkins]
    B --> D[Application CI]
    B --> E[Terraform Validation]
    B --> F[AWS OIDC Test]
    C --> G[Tests and Docker Build]
    G --> H[Amazon ECR]
    I[Docker Compose] --> J[Airflow]
    I --> K[Prometheus]
    I --> L[cAdvisor]
    I --> M[Grafana]
```

## Technology Stack

  -----------------------------------------------------------------------
  Area                    Technologies            Responsibility
  ----------------------- ----------------------- -----------------------
  Language                Python                  Ingestion, connectors,
                                                  validation, and
                                                  orchestration code

  API source              DummyJSON Products API  Demonstration product
                                                  data source

  Processing              Apache Spark, PySpark   Cleaning,
                                                  transformation,
                                                  aggregation, and
                                                  streaming

  Orchestration           Apache Airflow          Scheduling and
                                                  coordinating configured
                                                  workflows

  Messaging               Apache Kafka            Product-view event
                                                  stream

  Storage                 Amazon S3               Bronze, Silver, Gold,
                                                  and streaming datasets

  Data formats            JSON, Parquet           Raw and columnar data
                                                  storage

  Search                  Elasticsearch           Indexing and querying
                                                  product
                                                  analytics/events

  Containers              Docker, Docker Compose  Local services and
                                                  repeatable development
                                                  environment

  Infrastructure as Code  Terraform               AWS resource
                                                  definitions and
                                                  reusable modules

  CI/CD                   GitHub Actions, Jenkins Automated checks,
                                                  Docker build, and ECR
                                                  publishing

  Monitoring              Prometheus, cAdvisor,   Metrics, dashboards,
                          Grafana                 and alerting

  Testing                 pytest                  Automated tests

  Identity                AWS IAM, GitHub OIDC    Controlled AWS access
                                                  for automation
  -----------------------------------------------------------------------

## Batch Pipeline

The Airflow DAG `dataforge_product_ingestion` contains six sequential
tasks:

  ----------------------------------------------------------------------------
                         Order Task                      Description
  ---------------------------- ------------------------- ---------------------
                             1 `ingest_products`         Fetch product records
                                                         from the API and
                                                         write raw JSON to
                                                         Bronze.

                             2 `validate_product_data`   Validate required
                                                         fields, identifiers,
                                                         duplicates, and
                                                         prices.

                             3 `transform_silver`        Clean and transform
                                                         records using
                                                         PySpark.

                             4 `upload_silver_to_s3`     Upload Silver Parquet
                                                         output to Amazon S3.

                             5 `transform_gold`          Generate
                                                         analytics-ready
                                                         datasets.

                             6 `upload_gold_to_s3`       Upload Gold datasets
                                                         to Amazon S3.
  ----------------------------------------------------------------------------

The DAG is configured with a daily schedule, retries, and failure
logging in the project code.

## Lakehouse Data Layers

  -----------------------------------------------------------------------
  Layer             Contents          Format            Purpose
  ----------------- ----------------- ----------------- -----------------
  Bronze            Original product  JSON              Preserve ingested
                    API responses                       source data

  Silver            Cleaned and       Parquet           Provide
                    deduplicated                        consistent data
                    product records                     for analytics

  Gold              Overall metrics,  Parquet           Support business
                    category metrics,                   analytics
                    and low-stock
                    products

  Streaming Bronze  Product-view      Parquet           Persist streaming
                    events consumed                     events
                    from Kafka

  Streaming Silver  Validated and     Parquet           Store cleaned
                    deduplicated                        streaming records
                    product-view
                    events

  Streaming Gold    Product-level     Parquet           Store event-time
                    window                              analytics
                    aggregations
  -----------------------------------------------------------------------

### Gold datasets

-   **`overall_metrics`** --- overall product statistics, including
    configured product-count, price, rating, and stock metrics.
-   **`category_metrics`** --- product statistics grouped by category.
-   **`low_stock_products`** --- products with stock below the
    configured threshold of 10.

The S3 bucket used during project validation was
`dataforge-bronze-chetan-2026` in `ap-southeast-2`.

Example logical prefixes:

``` text
bronze/
silver/
gold/
streaming/
athena-results/
terraform/
```

Streaming prefixes include:

``` text
streaming/products/
streaming/silver_products/
streaming/gold_products/
streaming/gold_window_analytics/
streaming/checkpoints/
```

## Kafka and Streaming Components

The project includes a Kafka-based product-view event generator and
several Spark Structured Streaming applications.

### Event producer

`src/streaming/product_producer.py`:

-   Generates synthetic product-view events.
-   Adds an event ID, event type, product ID, product name, price, and
    UTC event timestamp.
-   Publishes events to the Kafka `products` topic.
-   Waits between events to simulate a continuous event source.

The local Kafka topic was configured with three partitions during
validation.

### Streaming applications

  --------------------------------------------------------------------------------------------------------
  File                            Input             Processing        Output
  ------------------------------- ----------------- ----------------- ------------------------------------
  `product_streaming.py`          Kafka `products`  Parse event JSON  S3 `streaming/products/`
                                                    and filter
                                                    missing event IDs

  `product_silver_stream.py`      Kafka `products`  Validate fields,  S3 `streaming/silver_products/`
                                                    parse timestamps,
                                                    apply watermark,
                                                    deduplicate event
                                                    IDs

  `product_window_analytics.py`   Kafka `products`  Validate events   S3
                                                    and aggregate     `streaming/gold_window_analytics/`
                                                    product views and
                                                    average prices in
                                                    one-minute
                                                    event-time
                                                    windows

  `product_elasticsearch.py`      Kafka `products`  Parse events and  Elasticsearch
                                                    index them        `dataforge_product_events`
                                                    through
                                                    Elasticsearch
                                                    bulk helpers
  --------------------------------------------------------------------------------------------------------

The streaming applications use checkpoint locations to record Spark
Structured Streaming progress and support recovery. Keep each
application's checkpoint path stable between restarts. Do not delete
checkpoints casually: doing so can cause previously processed Kafka data
to be read again, depending on the configured starting offsets.

**The product-view events are synthetic demonstration events, not live
customer activity.**

## Airflow Orchestration

Airflow provides the workflow interface and coordinates the configured
batch and S3-based analytics tasks.

Local Airflow UI: `http://localhost:8080`

DAGs:

-   `dataforge_product_ingestion`
-   `dataforge_streaming_analytics`

The batch DAG contains six tasks and uses a daily schedule. The
streaming analytics DAG contains four finite tasks:

1.  `silver_transformation` --- runs `product_silver.py` against the S3
    streaming Bronze prefix.
2.  `gold_transformation` --- runs `product_gold.py` against S3
    streaming Silver data.
3.  `validate_gold_output` --- checks for Gold Parquet objects in S3.
4.  `upload_to_elasticsearch` --- runs the Gold-to-Elasticsearch
    connector.

The streaming analytics DAG currently has `schedule=None`, so it is
triggered manually. It processes data already present in S3; it does not
itself start or supervise the continuous Kafka producer or the
long-running Spark Structured Streaming applications.

Both DAGs were observed completing successfully in the local
environment. The batch DAG completed all six tasks. The streaming
analytics DAG completed all four tasks after Elasticsearch connectivity
was restored.

Airflow credentials are configured by the local Airflow setup. Use the
credentials configured for your environment; do not assume a fixed
password.

## Data Quality and Testing

Validation checks include:

-   Empty product datasets.
-   Missing product IDs.
-   Duplicate product IDs.
-   Negative prices.
-   Non-numeric prices.
-   Boolean values incorrectly supplied as prices.
-   Invalid product records.

Run the test suite from the repository root:

``` bash
python -m pytest -v
```

### Verified pytest result

A Jenkins run collected and passed 10 tests:

``` text
tests/test_product_api.py::test_fetch_products_success PASSED
tests/test_product_api.py::test_fetch_products_rejects_missing_id PASSED
tests/test_product_api.py::test_save_raw_products PASSED
tests/test_quality_checks.py::test_valid_products PASSED
tests/test_quality_checks.py::test_missing_product_id PASSED
tests/test_quality_checks.py::test_duplicate_product_ids PASSED
tests/test_quality_checks.py::test_negative_price PASSED
tests/test_quality_checks.py::test_empty_product_list PASSED
tests/test_quality_checks.py::test_non_numeric_price PASSED
tests/test_quality_checks.py::test_boolean_price PASSED

============================== 10 passed in 0.06s ==============================
```

This is a recorded test result from a development run, not a guarantee
that every future environment will produce identical results.

## Elasticsearch

Elasticsearch is used for searchable product analytics and streaming
events.

Two indexing paths are present:

-   The Airflow analytics workflow invokes
    `src/connectors/gold_to_elasticsearch.py` to upload Gold analytics
    documents.
-   The direct Kafka streaming application `product_elasticsearch.py`
    indexes product events in `dataforge_product_events`.

The `dataforge_product_analytics` index was observed containing **927
documents** during an earlier development verification. This is a
point-in-time count, not a current live count.

Local Elasticsearch was verified at `http://localhost:9200`.

## AWS and Terraform

### AWS services

  -----------------------------------------------------------------------
  Service                             Project use
  ----------------------------------- -----------------------------------
  Amazon S3                           Data lake storage

  Amazon ECR                          Store the DataForge Airflow Docker
                                      image

  AWS IAM                             Roles and permissions

  AWS OIDC federation                 Allow GitHub Actions to obtain AWS
                                      credentials without storing
                                      long-lived AWS keys in GitHub
  -----------------------------------------------------------------------

### Terraform structure and validation

Terraform configuration is organized into reusable modules and a
development environment. The repository includes definitions for AWS
resources such as S3, IAM, ECR, VPC, and retained EKS-related
configuration.

The current Terraform GitHub Actions workflow runs:

``` bash
terraform fmt -check -recursive
terraform init -input=false
terraform validate
```

The latest observed GitHub Actions result for **DataForge Terraform CI
was run #16 --- successful**. This workflow validates configuration; it
does not run `terraform plan` or `terraform apply`.

The EKS configuration remains in the repository, but **an EKS cluster
was not deployed** for this demonstration to control cloud costs. VPC
and other resource definitions must not be interpreted as deployed
resources merely because they exist in Terraform code.

## CI/CD

### GitHub Actions

The repository includes these workflows:

  -----------------------------------------------------------------------
  Workflow                Purpose                 Latest observed result
  ----------------------- ----------------------- -----------------------
  DataForge CI            Application checks,     Run #34 --- successful
                          tests, and project
                          validation

  DataForge Terraform CI  Terraform formatting,   Run #16 --- successful
                          initialization, and
                          validation

  AWS OIDC Authentication Verify GitHub Actions   Run #3 --- successful
  Test                    AWS role authentication in an earlier
                                                  verification
  -----------------------------------------------------------------------

[View GitHub Actions
runs](https://github.com/Chetanbarfa23/DataForge/actions)

These run numbers describe the results observed during project
completion. GitHub Actions status may change as new commits are pushed.

### Jenkins

The Jenkins pipeline includes:

1.  Checkout source code from GitHub.
2.  Check Python, Git, Docker, and AWS CLI.
3.  Create a Python virtual environment and install dependencies.
4.  Run pytest.
5.  Verify Docker access.
6.  Build the DataForge Airflow Docker image.
7.  Authenticate with Amazon ECR.
8.  Push the image to ECR.
9.  Report pipeline status.

Local Jenkins UI: `http://localhost:8082`

A successful Jenkins run passed the tests and Docker build, then
completed ECR authentication and image publishing. An earlier run failed
because the `datafrog` AWS profile was unavailable inside the Jenkins
container; the profile mount/configuration was corrected and
subsequently verified.

ECR repository:

``` text
dataforge-airflow
```

The ECR repository was observed containing pushed image tags, including
tag `18`, during project verification.

## Monitoring and Alerting

  Component    Purpose                      Local URL
  ------------ ---------------------------- -------------------------
  Prometheus   Scrape and store metrics     `http://localhost:9090`
  cAdvisor     Expose container metrics     `http://localhost:8081`
  Grafana      Dashboards and alert rules   `http://localhost:3000`

Prometheus scrapes itself and cAdvisor.

### Verified monitoring evidence

-   Prometheus `up` query returned `1` for Prometheus and cAdvisor
    during validation.
-   cAdvisor metrics were available from its metrics endpoint.
-   Grafana dashboards were configured for container CPU, memory,
    network, container count, and monitoring-service health.
-   High CPU and high memory alert rules were created and observed in
    the Normal state during validation.
-   A Grafana email test alert was delivered successfully.

Docker Desktop cAdvisor metrics represent the Docker Linux environment
and containers; they are not a complete hardware-level view of the
physical Mac.

## Verification Evidence

The following results were observed during development validation. They
are point-in-time evidence, not performance guarantees.

  --------------------------------------------------------------------------------------------------
  Component               Evidence observed                                  Result
  ----------------------- -------------------------------------------------- -----------------------
  Python tests            Jenkins pytest run                                 10 passed

  Batch Airflow DAG       Six task instances                                 All successful

  Streaming analytics DAG Four task instances                                All successful after
                                                                             Elasticsearch was
                                                                             available

  Elasticsearch           `dataforge_product_analytics/_count`               927 documents at time
                                                                             checked

  AWS identity            `aws sts get-caller-identity --profile datafrog`   Successful
                          inside Jenkins

  ECR                     `dataforge-airflow` repository                     Repository exists;
                                                                             image tags visible

  Terraform formatting    `terraform fmt -check -recursive`                  Passed

  Terraform validation    `terraform validate`                               Valid configuration

  GitHub OIDC             Authentication test run #3                         Successful

  Terraform CI            Workflow run #16                                   Successful

  DataForge CI            Workflow run #34                                   Successful

  Prometheus              `up` query for Prometheus and cAdvisor             Both returned 1

  Grafana alerting        Alert rules and email test                         Configured; test email
                                                                             delivered
  --------------------------------------------------------------------------------------------------

## Repository Layout

This is a logical overview of the repository; check the project tree for
exact current filenames.

``` text
DataForge/
├── .github/
│   └── workflows/              # GitHub Actions workflows
├── dags/                       # Airflow DAG definitions
├── docker/
│   ├── airflow/                # Airflow image configuration
│   ├── jenkins/                # Jenkins image configuration
│   └── monitoring/             # Prometheus configuration
├── infra/
│   └── terraform/              # Terraform environments and modules
├── src/
│   ├── connectors/             # API, S3, Elasticsearch connectors
│   ├── streaming/              # Kafka producers and streaming jobs
│   └── transformations/        # Quality checks and Spark transforms
├── tests/                      # pytest test suite
├── data/                       # Local development data
├── docker-compose.yaml
├── pyproject.toml
└── README.md
```

## Run Locally

### Prerequisites

-   Git
-   Docker Desktop with Docker Compose
-   Python version compatible with `pyproject.toml`
-   Java version compatible with the configured PySpark version
-   AWS CLI and an AWS profile with the required S3 permissions, if
    using AWS storage

### 1. Clone the repository

``` bash
git clone https://github.com/Chetanbarfa23/DataForge.git
cd DataForge
```

### 2. Create and activate a Python environment

On macOS/Linux:

``` bash
python3 -m venv .venv
source .venv/bin/activate
```

Install the project dependencies using the dependency manager and
instructions defined by the repository's `pyproject.toml`.

Run tests:

``` bash
python -m pytest -v
```

### 3. Configure environment variables

Create a local `.env` file if required by the Compose configuration. Add
only the variables required by the services you intend to run.

Do not commit `.env`.

### 4. Configure AWS access for S3 workflows

Configure a local AWS CLI profile and verify the identity:

``` bash
aws configure --profile datafrog
aws sts get-caller-identity --profile datafrog
```

Use the profile name expected by your code and Compose configuration, or
update the configuration to match your profile. Ensure mounted
credentials are readable inside the relevant container. Grant only the
S3 permissions needed by the workflow.

### 5. Start local services

``` bash
docker compose up -d
docker compose ps
```

### 6. Open service interfaces

-   Airflow: `http://localhost:8080`
-   Jenkins: `http://localhost:8082`
-   Prometheus: `http://localhost:9090`
-   Grafana: `http://localhost:3000`
-   cAdvisor: `http://localhost:8081`

Elasticsearch and Kibana are separate services in the demonstrated
development setup and may need to be started using their own Compose
configuration or existing local containers.

### 7. Trigger Airflow workflows

Open Airflow and trigger the required DAG:

-   `dataforge_product_ingestion`
-   `dataforge_streaming_analytics`

The streaming analytics DAG's Elasticsearch upload task requires
Elasticsearch to be running and reachable at the URL configured for the
Airflow container.

### 8. Run streaming applications

The streaming applications are separate long-running processes. Before
starting one, ensure Kafka is running, the `products` topic exists, AWS
credentials are available for S3 sinks, and the required Spark Kafka/S3
connector packages can be resolved.

For example, from the repository root and with the project Python
environment activated:

``` bash
python -m src.streaming.product_producer
```

In a separate process, start the specific Spark streaming application
you want to test. For example:

``` bash
python src/streaming/product_streaming.py
```

Other independent applications include:

``` text
src/streaming/product_silver_stream.py
src/streaming/product_window_analytics.py
src/streaming/product_elasticsearch.py
```

Do not start multiple copies of the same streaming application with the
same checkpoint path. Each application is long-running and should be
stopped gracefully. Review its configured Kafka topic, S3 destination,
Elasticsearch index, AWS profile, and checkpoint location before running
it.

### 9. Stop local Compose services

``` bash
docker compose down
```

This stops and removes Compose containers but retains named volumes. Use
`docker compose down -v` only if you intentionally want to delete
persistent volume data.

## Security and Secrets

Never commit:

-   AWS access keys, secret keys, or session tokens.
-   Gmail app passwords or SMTP credentials.
-   Elasticsearch passwords or API keys.
-   Jenkins secrets or access tokens.
-   Any `.env` file containing credentials.

Recommended safeguards:

-   Keep `.env` in `.gitignore`.
-   Prefer IAM roles and GitHub OIDC for GitHub Actions.
-   Grant only the permissions required by each workflow.
-   Mount local AWS configuration read-only into development containers
    when required.
-   Rotate credentials exposed in logs, screenshots, source control, or
    chat.
-   Review screenshots before publishing.

## Cost Management

AWS resources can incur charges even in a learning project.

-   Avoid provisioning EKS for this local demonstration.
-   Review ECR image storage and remove obsolete images when
    appropriate.
-   Review S3 storage and remove test data only when no longer required.
-   Check AWS billing, budgets, and active resources.
-   Do not run Terraform apply without reviewing the plan and cost
    impact.
-   Stop local containers when they are not needed.

## Scope and Limitations

-   The batch source is the DummyJSON Products API, a demonstration data
    source rather than a production commerce feed.
-   Product-view streaming events are synthetic.
-   The project demonstrates an end-to-end architecture and local
    integration; it does not claim production-scale throughput or high
    availability.
-   The direct Kafka streaming applications and the Airflow S3 analytics
    DAG are separate execution paths.
-   The Airflow streaming analytics DAG is manually triggered and
    processes data already present in S3; it does not supervise
    continuous Kafka consumers.
-   Elasticsearch must be running and reachable for the Airflow
    Elasticsearch upload task and the direct Elasticsearch streaming
    application.
-   Docker Desktop cAdvisor metrics describe the Docker environment and
    containers, not necessarily all physical host metrics.
-   Terraform configuration is validated, but EKS has intentionally not
    been deployed. The current Terraform CI workflow does not deploy AWS
    resources.
-   AWS costs depend on resource configuration, region, data volume, and
    runtime.

## Screenshots

Add screenshots from your own environment under `docs/screenshots/`.
Suggested evidence:

  ------------------------------------------------------------------------
  Suggested filename                   Evidence
  ------------------------------------ -----------------------------------
  `airflow-batch-success.png`          Batch DAG with all six tasks green

  `airflow-streaming-success.png`      Streaming analytics DAG with all
                                       four tasks green

  `elasticsearch-document-count.png`   Elasticsearch count response

  `jenkins-pipeline-success.png`       Jenkins Stage View with successful
                                       stages

  `github-actions-ci.png`              Successful DataForge CI run

  `github-actions-terraform.png`       Successful Terraform CI run

  `github-actions-oidc.png`            Successful AWS OIDC test

  `ecr-images.png`                     ECR repository with pushed image
                                       tags

  `grafana-dashboard.png`              Monitoring dashboard

  `grafana-alerts.png`                 Grafana alert rules

  `grafana-email-test.png`             Grafana test email, with personal
                                       details hidden
  ------------------------------------------------------------------------

After adding a screenshot, embed it using a relative path, for example:

``` markdown
![Airflow batch DAG](docs/screenshots/airflow-batch-success.png)
```

Review screenshots before publishing. Hide account-sensitive
information, email addresses, identifiers, tokens, and credentials. The
filenames above are recommendations; they do not imply that screenshots
have already been committed.

## Author

**Chetan Barfa**\
B.Tech --- Electronics and Telecommunication Engineering

-   GitHub: [Chetanbarfa23](https://github.com/Chetanbarfa23)
-   Project: [DataForge
    Repository](https://github.com/Chetanbarfa23/DataForge)

```{=html}
<p align="center">
```
`<strong>`{=html}DataForge --- From raw events to analytics-ready
data.`</strong>`{=html}
```{=html}
</p>
```
