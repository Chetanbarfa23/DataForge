# DataForge --- Enterprise-Grade Data Engineering & Lakehouse Platform

```{=html}
<p align="center">
```
`<strong>`{=html}End-to-end batch and streaming data engineering with
Apache Airflow, Spark, Kafka, AWS, CI/CD, and
monitoring.`</strong>`{=html}
```{=html}
</p>
```
```{=html}
<p align="center">
```
`<img alt="Python" src="https://img.shields.io/badge/Python-3.12%2B-blue">`{=html}
`<img alt="Airflow" src="https://img.shields.io/badge/Apache%20Airflow-3.1.0-017CEE">`{=html}
`<img alt="Spark" src="https://img.shields.io/badge/Apache%20Spark-4.x-E25A1C">`{=html}
`<img alt="AWS" src="https://img.shields.io/badge/AWS-S3%20%7C%20ECR%20%7C%20IAM-FF9900">`{=html}
`<img alt="Docker" src="https://img.shields.io/badge/Docker-Compose-2496ED">`{=html}
`<img alt="CI%2FCD" src="https://img.shields.io/badge/CI%2FCD-GitHub%20Actions%20%7C%20Jenkins-success">`{=html}
```{=html}
</p>
```
**DataForge** is an end-to-end data engineering platform that ingests
product data, validates it, transforms it with Apache Spark, and stores
analytics-ready datasets in Amazon S3. It also includes Kafka-based
streaming, Elasticsearch indexing, Airflow orchestration, Terraform
infrastructure definitions, CI/CD automation, and monitoring.

> **Deployment scope:** Terraform configuration for EKS is retained in
> the repository, but an EKS cluster has deliberately **not** been
> provisioned in this cost-conscious demonstration. Terraform validation
> does not mean infrastructure has been deployed. Review all plans and
> potential AWS charges before applying infrastructure.

## Contents

-   [Highlights](#highlights)
-   [Architecture](#architecture)
-   [Technology Stack](#technology-stack)
-   [Batch Pipeline](#batch-pipeline)
-   [Lakehouse Data Layers](#lakehouse-data-layers)
-   [Streaming and Elasticsearch](#streaming-and-elasticsearch)
-   [Data Quality and Testing](#data-quality-and-testing)
-   [Airflow Orchestration](#airflow-orchestration)
-   [AWS and Terraform](#aws-and-terraform)
-   [CI/CD](#cicd)
-   [Monitoring and Alerting](#monitoring-and-alerting)
-   [Verification Evidence](#verification-evidence)
-   [Repository Layout](#repository-layout)
-   [Run Locally](#run-locally)
-   [Security and Secrets](#security-and-secrets)
-   [Cost Management](#cost-management)
-   [Scope and Limitations](#scope-and-limitations)
-   [Author](#author)

## Highlights

-   Product ingestion from the DummyJSON Products API.
-   Bronze, Silver, and Gold data layers.
-   PySpark transformations with Parquet output.
-   Data quality checks and pytest coverage.
-   Airflow DAGs for batch ingestion and analytics workflows.
-   Kafka product-view event streaming.
-   Spark Structured Streaming jobs writing processed data to S3.
-   Elasticsearch indexing for product analytics.
-   Amazon S3 data lake storage.
-   Terraform modules for AWS infrastructure configuration.
-   GitHub Actions workflows for application CI, Terraform CI, and AWS
    OIDC authentication.
-   Jenkins pipeline for tests, Docker image build, and ECR publishing.
-   Prometheus, cAdvisor, and Grafana dashboards and alerts.
-   Docker Compose local development environment.

## Architecture

### Batch data pipeline

``` text
             DummyJSON Products API
                       |
                       v
                Python Ingestion
                       |
                       v
                 Apache Airflow
                       |
                       v
                BRONZE — Raw JSON
                       |
                       v
                Data Quality Checks
                       |
                       v
                Apache Spark / PySpark
                       |
                       v
                SILVER — Clean Parquet
                       |
                       v
                GOLD — Aggregated Parquet
                       |
                       v
                    Amazon S3
```

### Streaming and analytics

``` text
       Product View Event Producer
                    |
                    v
                  Kafka
                    |
                    v
       Spark Structured Streaming
                    |
          +---------+---------+
          |                   |
          v                   v
    S3 Streaming Silver   Window Analytics
          |                   |
          v                   v
    S3 Streaming Gold    S3 Analytics Output

       Airflow analytics workflow
                    |
                    v
              Elasticsearch
```

The Kafka/Spark streaming jobs and the Airflow analytics DAG are
separate execution paths. Airflow coordinates the configured tasks;
Kafka and Spark handle event-stream processing.

### Platform engineering

``` text
 GitHub Repository
     |                  |
     v                  v
GitHub Actions        Jenkins
     |                  |
     v                  v
Tests / Terraform   Docker Build
Validation              |
                        v
                   Amazon ECR

Docker Compose local services:
Airflow | Prometheus | cAdvisor | Grafana
```

## Technology Stack

  -----------------------------------------------------------------------
  Area                    Technologies            Responsibility
  ----------------------- ----------------------- -----------------------
  Language                Python                  Ingestion, validation,
                                                  connectors, pipeline
                                                  logic

  API source              DummyJSON Products API  Product data source

  Processing              Apache Spark, PySpark   Cleaning,
                                                  transformation,
                                                  aggregation, streaming

  Orchestration           Apache Airflow          Scheduling and
                                                  coordinating workflows

  Messaging               Apache Kafka            Product-view event
                                                  stream

  Storage                 Amazon S3               Bronze, Silver, Gold,
                                                  and streaming data

  Formats                 JSON, Parquet           Raw and columnar
                                                  datasets

  Search                  Elasticsearch           Indexing and querying
                                                  analytics documents

  Containers              Docker, Docker Compose  Local services and
                                                  reproducible
                                                  environment

  IaC                     Terraform               AWS resource
                                                  definitions and modules

  CI/CD                   GitHub Actions, Jenkins Automated checks,
                                                  Docker build, ECR
                                                  publishing

  Monitoring              Prometheus, cAdvisor,   Metrics, dashboards,
                          Grafana                 alerting

  Testing                 pytest                  Automated tests

  Identity                AWS IAM, GitHub OIDC    Controlled AWS access
                                                  for automation
  -----------------------------------------------------------------------

## Batch Pipeline

The Airflow DAG is named `dataforge_product_ingestion` and contains six
sequential tasks:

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

The DAG is configured with a daily schedule and retry/failure handling
in the project code.

## Lakehouse Data Layers

  -----------------------------------------------------------------------
  Layer             Contents          Format            Purpose
  ----------------- ----------------- ----------------- -----------------
  Bronze            Original product  JSON              Preserve ingested
                    API responses                       source data

  Silver            Cleaned and       Parquet           Provide
                    deduplicated                        consistent data
                    product records                     

  Gold              Overall metrics,  Parquet           Support analytics
                    category metrics,                   
                    low-stock                           
                    products                            

  Streaming Silver  Processed         Parquet           Store validated
                    product-view                        streaming records
                    events                              

  Streaming Gold    Windowed          Parquet           Store aggregated
                    product-view                        streaming results
                    analytics                           
  -----------------------------------------------------------------------

### Gold datasets

-   **`overall_metrics`** --- overall product statistics, including
    configured product-count, price, rating, and stock metrics.
-   **`category_metrics`** --- product statistics grouped by category.
-   **`low_stock_products`** --- products with stock below the
    configured threshold of 10.

The S3 bucket used during project validation was:

``` text
dataforge-bronze-chetan-2026
```

Example logical prefixes include:

``` text
bronze/
silver/
gold/
streaming/
athena-results/
terraform/
```

## Streaming and Elasticsearch

The project includes a Kafka-based product-view event pipeline.

-   A producer publishes synthetic product-view events to the Kafka
    `products` topic.
-   The demonstrated local Kafka topic uses three partitions.
-   Spark Structured Streaming consumes and parses events, applies
    configured validation, event-time processing and deduplication, and
    writes Parquet output to S3.
-   Separate streaming jobs support Silver event storage and
    window-based Gold analytics.
-   The Elasticsearch connector indexes product analytics documents in
    `dataforge_product_analytics`.

**The product-view events are synthetic demonstration events, not live
customer activity.**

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

A Jenkins run collected and passed **10 tests**:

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

============================== 10 passed in 0.06s ===============================
```

## Airflow Orchestration

Airflow provides the workflow interface and coordinates the configured
batch and analytics tasks.

Local Airflow UI:

``` text
http://localhost:8080
```

DAGs:

-   `dataforge_product_ingestion`
-   `dataforge_streaming_analytics`

Both DAGs were observed completing successfully in the local
environment. The batch DAG completed all six tasks. The streaming
analytics DAG completed all four tasks after Elasticsearch connectivity
was restored.

Airflow credentials are configured by the local Airflow setup. Use the
credentials configured for your environment; do not assume a fixed
password.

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

### Terraform validation

Terraform configuration is organized into reusable modules and a
development environment. It includes definitions for AWS resources such
as S3, IAM, ECR, VPC, and EKS-related configuration.

The following checks completed successfully:

``` bash
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
```

The EKS configuration remains in the repository, but **an EKS cluster
was not deployed** for this demonstration to control cloud costs.

## CI/CD

### GitHub Actions

The repository includes these workflows:

  -----------------------------------------------------------------------
  Workflow                Purpose                 Observed result
  ----------------------- ----------------------- -----------------------
  DataForge CI            Application checks,     Successful run observed
                          tests, and DAG-related  
                          validation              

  DataForge Terraform CI  Terraform checks        Successful run #10
                                                  observed

  AWS OIDC Authentication Verify GitHub Actions   Successful run #3
  Test                    AWS role authentication observed
  -----------------------------------------------------------------------

**[View GitHub Actions
runs](https://github.com/Chetanbarfa23/DataForge/actions)**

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

Local Jenkins UI:

``` text
http://localhost:8082
```

A successful Jenkins run passed the tests and Docker build, then
completed ECR authentication and image publishing. An earlier run failed
because the `datafrog` AWS profile was unavailable inside the Jenkins
container; the profile mount/configuration was corrected and
subsequently verified.

ECR repository:

``` text
dataforge-airflow
```

## Monitoring and Alerting

  Component    Purpose                      Local URL
  ------------ ---------------------------- -----------------------
  Prometheus   Scrape and store metrics     http://localhost:9090
  cAdvisor     Expose container metrics     http://localhost:8081
  Grafana      Dashboards and alert rules   http://localhost:3000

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
  Python tests            Jenkins pytest run                                 **10 passed**

  Batch Airflow DAG       Six task instances                                 **All successful**

  Streaming analytics DAG Four task instances                                **All successful**
                                                                             after Elasticsearch was
                                                                             available

  Elasticsearch           `dataforge_product_analytics/_count`               **927 documents** at
                                                                             time checked

  AWS identity            `aws sts get-caller-identity --profile datafrog`   **Successful**
                          inside Jenkins                                     

  ECR                     `dataforge-airflow` repository                     Repository exists;
                                                                             image tags visible

  Terraform formatting    `terraform fmt -check -recursive`                  **Passed**

  Terraform validation    `terraform validate`                               **Valid configuration**

  GitHub OIDC             Authentication test run #3                         **Success**

  Terraform CI            Workflow run #10                                   **Success**

  DataForge CI            Successful workflow runs, including run #28        **Success**

  Prometheus              `up` query for Prometheus and cAdvisor             **Both returned 1**

  Grafana alerting        Alert rules and email test                         **Configured; test
                                                                             email delivered**
  --------------------------------------------------------------------------------------------------

### Add screenshot proofs

Create `docs/screenshots/` and add screenshots from your own
environment. Suggested filenames:

  ------------------------------------------------------------------------
  Filename                             Evidence
  ------------------------------------ -----------------------------------
  `airflow-batch-success.png`          Batch DAG with all six tasks green

  `airflow-streaming-success.png`      Streaming DAG with all four tasks
                                       green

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

Embed each image after adding it, for example:

``` markdown
![Airflow batch DAG](docs/screenshots/airflow-batch-success.png)
```

Review screenshots before publishing. Hide account-sensitive
information, email addresses, identifiers, tokens, and credentials. The
README does not claim screenshots have already been committed.

## Repository Layout

The project has grown as batch, streaming, infrastructure, and
monitoring components have been added. This is a logical overview; check
the repository for exact current filenames.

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

### 2. Configure environment variables

Create a local `.env` file if required by the Compose configuration. Add
only the variables required by the services you intend to run.

Do not commit `.env`.

### 3. Configure AWS access for S3 workflows

Configure a local AWS CLI profile and verify the identity:

``` bash
aws configure --profile dataforge
aws sts get-caller-identity --profile dataforge
```

Use the profile name expected by your Compose configuration, or update
the configuration to match your profile. Ensure mounted credentials are
readable inside the relevant container.

### 4. Start local services

``` bash
docker compose up -d
docker compose ps
```

### 5. Open service interfaces

-   Airflow: http://localhost:8080
-   Jenkins: http://localhost:8082
-   Prometheus: http://localhost:9090
-   Grafana: http://localhost:3000
-   cAdvisor: http://localhost:8081

Elasticsearch and Kibana are separate services in the demonstrated
development setup and may need to be started using their own Compose
configuration or existing local containers.

### 6. Trigger Airflow workflows

Open Airflow and trigger the required DAG:

-   `dataforge_product_ingestion`
-   `dataforge_streaming_analytics`

The streaming analytics DAG's Elasticsearch upload task requires
Elasticsearch to be running and reachable at the URL configured for the
Airflow container.

### 7. Run tests

``` bash
python -m pytest -v
```

### 8. Stop local Compose services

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
    when needed.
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
-   Elasticsearch must be running and reachable for the Airflow
    Elasticsearch upload task.
-   Docker Desktop cAdvisor metrics describe the Docker environment and
    containers, not necessarily all physical host metrics.
-   Terraform configuration is validated, but EKS has intentionally not
    been deployed.
-   AWS costs depend on resource configuration, region, data volume, and
    runtime.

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
