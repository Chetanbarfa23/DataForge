# DataForge — Enterprise Data Engineering & Lakehouse Platform

<p align="center">
  <strong>Batch and streaming data pipelines built with Apache Airflow, Apache Spark, Kafka, Amazon S3, Elasticsearch, and DevOps automation.</strong>
</p>

<p align="center">
  <img alt="Python" src="https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&logoColor=white">
  <img alt="Apache Airflow" src="https://img.shields.io/badge/Apache%20Airflow-3.1.0-017CEE?logo=apacheairflow&logoColor=white">
  <img alt="Apache Spark" src="https://img.shields.io/badge/Apache%20Spark-4.2.0-E25A1C?logo=apachespark&logoColor=white">
  <img alt="Apache Kafka" src="https://img.shields.io/badge/Apache%20Kafka-3.9.0-231F20?logo=apachekafka&logoColor=white">
  <img alt="AWS" src="https://img.shields.io/badge/AWS-S3%20%7C%20ECR%20%7C%20IAM-FF9900?logo=amazonaws&logoColor=white">
  <img alt="Docker" src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white">
  <img alt="CI/CD" src="https://img.shields.io/badge/CI%2FCD-GitHub%20Actions%20%7C%20Jenkins-success">
</p>

## End-to-End Architecture

<p align="center">
  <img src="docs/architecture/dataforge-architecture.svg" alt="DataForge end-to-end architecture showing batch ingestion, Kafka and Spark streaming, S3 lakehouse storage, Airflow analytics, DevOps, and monitoring" width="100%">
</p>

<p align="center"><em>DataForge architecture: ingestion, processing, storage, analytics, DevOps, and observability.</em></p>

DataForge is an end-to-end data engineering project that demonstrates batch ingestion, lakehouse-style data processing, event streaming, analytics, search, workflow orchestration, infrastructure as code, CI/CD, and observability.

The batch pipeline ingests product records from the [DummyJSON Products API](https://dummyjson.com/docs/products), validates them, transforms them with PySpark, and stores Bronze, Silver, and Gold datasets in Amazon S3. Separate Kafka and Spark Structured Streaming applications process synthetic product-view events. Airflow coordinates the configured batch and S3 analytics workflows. Elasticsearch provides searchable analytics and event indexing, while Jenkins, GitHub Actions, Terraform, Prometheus, cAdvisor, Grafana, and Docker demonstrate the platform engineering workflow.

> [!IMPORTANT]
> **Deployment and cost scope:** Terraform definitions for AWS resources, including retained EKS-related module code, are present in this repository. An EKS cluster has **not** been provisioned. The current Terraform CI workflow performs formatting, initialization, and validation only; it does not deploy infrastructure or run `terraform plan`. Review AWS costs and any Terraform plan carefully before provisioning resources.

---

## Table of Contents

- [1. Project Overview](#1-project-overview)
- [2. Key Capabilities](#2-key-capabilities)
- [3. Architecture](#3-architecture)
- [4. Technology Stack](#4-technology-stack)
- [5. Data Engineering Workflows](#5-data-engineering-workflows)
- [6. Lakehouse Data Model](#6-lakehouse-data-model)
- [7. Streaming Design](#7-streaming-design)
- [8. Data Quality and Testing](#8-data-quality-and-testing)
- [9. Search and Analytics](#9-search-and-analytics)
- [10. AWS and Infrastructure as Code](#10-aws-and-infrastructure-as-code)
- [11. CI/CD and Container Delivery](#11-cicd-and-container-delivery)
- [12. Observability](#12-observability)
- [13. Repository Structure](#13-repository-structure)
- [14. Local Setup](#14-local-setup)
- [15. Configuration and Security](#15-configuration-and-security)
- [16. Cost and Deployment Notes](#16-cost-and-deployment-notes)
- [17. Validation Evidence](#17-validation-evidence)
- [18. Screenshots](#18-screenshots)
- [19. Known Scope and Limitations](#19-known-scope-and-limitations)
- [20. Author](#20-author)

---

## 1. Project Overview

DataForge brings together a set of data engineering and platform engineering components in one repository.

### Batch processing

1. Fetch product records from the DummyJSON Products API.
2. Save raw records in the Bronze layer.
3. Validate required fields, identifiers, duplicates, and prices.
4. Transform and clean records with PySpark.
5. Write Silver and Gold Parquet datasets.
6. Store the resulting data in Amazon S3.

### Event-stream processing

1. Generate synthetic product-view events.
2. Publish events to the Kafka `products` topic.
3. Run independent Spark Structured Streaming applications.
4. Persist streaming data and analytics to configured S3 prefixes.
5. Index selected events in Elasticsearch.

### Platform engineering

- Airflow DAGs coordinate the configured batch and S3 analytics workflows.
- GitHub Actions runs application CI, Terraform validation, and an AWS OIDC authentication test.
- Jenkins runs tests, builds the Airflow Docker image, authenticates with Amazon ECR, and pushes the image.
- Terraform defines reusable AWS infrastructure modules.
- Prometheus and cAdvisor expose metrics for Grafana dashboards and alerting.

## 2. Key Capabilities

| Area | Capability |
|---|---|
| Ingestion | Product data ingestion from a REST API |
| Lakehouse | Bronze, Silver, and Gold data organization |
| Processing | PySpark batch transformations and aggregations |
| Streaming | Kafka producer and Spark Structured Streaming consumers |
| Orchestration | Airflow batch and S3 analytics DAGs |
| Data quality | Validation for missing IDs, duplicates, invalid prices, and empty data |
| Search | Elasticsearch indexing for analytics and streaming events |
| Storage | Amazon S3 JSON and Parquet datasets |
| Infrastructure | Terraform modules for AWS resources |
| CI/CD | GitHub Actions and Jenkins |
| Containerization | Docker and Docker Compose |
| Observability | Prometheus, cAdvisor, and Grafana |

## 3. Architecture

### 3.1 Batch data pipeline

```mermaid
flowchart TD
    A[DummyJSON Products API] --> B[Python Ingestion]
    B --> C[Bronze: Raw JSON]
    C --> D[Airflow Batch DAG]
    D --> E[Data Quality Checks]
    E --> F[PySpark Silver Transformation]
    F --> G[Silver: Parquet]
    G --> H[PySpark Gold Transformation]
    H --> I[Gold: Analytics Parquet]
    F --> J[Amazon S3]
    I --> J
```

### 3.2 Kafka streaming applications

The streaming applications are independent consumers of the Kafka `products` topic. Each application has a separate processing purpose and checkpoint location.

```mermaid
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

The direct Kafka-to-S3 and Kafka-to-Elasticsearch jobs are separate long-running applications. Triggering an Airflow DAG does not automatically launch or supervise these continuous consumers.

### 3.3 Airflow S3 analytics workflow

The `dataforge_streaming_analytics` DAG is a finite workflow that processes streaming data already written to S3. It is separate from the continuous Kafka consumers.

```mermaid
flowchart TD
    A[S3 Streaming Bronze] --> B[product_silver.py]
    B --> C[S3 Streaming Silver]
    C --> D[product_gold.py]
    D --> E[S3 Streaming Gold Products]
    E --> F[Validate Gold Parquet]
    F --> G[gold_to_elasticsearch.py]
    G --> H[Elasticsearch]
```

### 3.4 Platform engineering workflow

```mermaid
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

## 4. Technology Stack

| Category | Technologies | Responsibility |
|---|---|---|
| Language | Python | Ingestion, connectors, validation, and orchestration code |
| API source | DummyJSON Products API | Demonstration product data source |
| Processing | Apache Spark, PySpark | Cleaning, transformation, aggregation, and streaming |
| Orchestration | Apache Airflow | Scheduling and coordinating configured workflows |
| Messaging | Apache Kafka | Product-view event stream |
| Storage | Amazon S3 | Bronze, Silver, Gold, and streaming datasets |
| Data formats | JSON, Parquet | Raw and columnar data storage |
| Search | Elasticsearch | Indexing and querying product analytics and events |
| Containers | Docker, Docker Compose | Local services and repeatable development environment |
| Infrastructure as Code | Terraform | AWS resource definitions and reusable modules |
| CI/CD | GitHub Actions, Jenkins | Automated checks, Docker build, and ECR publishing |
| Monitoring | Prometheus, cAdvisor, Grafana | Metrics, dashboards, and alerting |
| Testing | pytest | Automated tests |
| Identity | AWS IAM, GitHub OIDC | Controlled AWS access for automation |

## 5. Data Engineering Workflows

### 5.1 Batch ingestion DAG

The Airflow DAG `dataforge_product_ingestion` contains six sequential tasks.

| Order | Task | Responsibility |
|---:|---|---|
| 1 | `ingest_products` | Fetch product records and write raw JSON to Bronze |
| 2 | `validate_product_data` | Validate required fields, identifiers, duplicates, and prices |
| 3 | `transform_silver` | Clean and transform records using PySpark |
| 4 | `upload_silver_to_s3` | Upload Silver Parquet output to Amazon S3 |
| 5 | `transform_gold` | Generate analytics-ready datasets |
| 6 | `upload_gold_to_s3` | Upload Gold datasets to Amazon S3 |

The DAG is configured with a daily schedule, retries, and failure logging in the project code.

### 5.2 S3 streaming analytics DAG

The `dataforge_streaming_analytics` DAG contains four finite tasks:

| Order | Task | Responsibility |
|---:|---|---|
| 1 | `silver_transformation` | Run `product_silver.py` against the S3 streaming Bronze prefix |
| 2 | `gold_transformation` | Run `product_gold.py` against S3 streaming Silver data |
| 3 | `validate_gold_output` | Check for Gold Parquet objects in S3 |
| 4 | `upload_to_elasticsearch` | Run the Gold-to-Elasticsearch connector |

This DAG currently has `schedule=None`, so it is triggered manually. It processes data already present in S3; it does not start or supervise the continuous Kafka producer or Spark Structured Streaming applications.

## 6. Lakehouse Data Model

| Layer | Contents | Format | Purpose |
|---|---|---|---|
| Bronze | Original product API responses | JSON | Preserve ingested source data |
| Silver | Cleaned and deduplicated product records | Parquet | Provide consistent data for analytics |
| Gold | Overall metrics, category metrics, and low-stock products | Parquet | Support business analytics |
| Streaming Bronze | Product-view events consumed from Kafka | Parquet | Persist streaming events |
| Streaming Silver | Validated and deduplicated product-view events | Parquet | Store cleaned streaming records |
| Streaming Gold | Product-level window aggregations | Parquet | Store event-time analytics |

### Gold datasets

- **`overall_metrics`** — overall product statistics, including configured product-count, price, rating, and stock metrics.
- **`category_metrics`** — product statistics grouped by category.
- **`low_stock_products`** — products with stock below the configured threshold of 10.

The S3 bucket used during project validation was `dataforge-bronze-chetan-2026` in `ap-southeast-2`.

Example logical prefixes:

```text
bronze/
silver/
gold/
streaming/
athena-results/
terraform/
```

Streaming prefixes:

```text
streaming/products/
streaming/silver_products/
streaming/gold_products/
streaming/gold_window_analytics/
streaming/checkpoints/
```

## 7. Streaming Design

### 7.1 Event producer

`src/streaming/product_producer.py`:

- Generates synthetic product-view events.
- Adds an event ID, event type, product ID, product name, price, and UTC event timestamp.
- Publishes events to the Kafka `products` topic.
- Waits between events to simulate a continuous event source.

The local Kafka topic was configured with three partitions during validation.

### 7.2 Streaming applications

| Application | Input | Processing | Output |
|---|---|---|---|
| `product_streaming.py` | Kafka `products` | Parse event JSON and filter missing event IDs | S3 `streaming/products/` |
| `product_silver_stream.py` | Kafka `products` | Validate fields, parse timestamps, apply watermark, and deduplicate event IDs | S3 `streaming/silver_products/` |
| `product_window_analytics.py` | Kafka `products` | Validate events and aggregate product views and average prices in one-minute event-time windows | S3 `streaming/gold_window_analytics/` |
| `product_elasticsearch.py` | Kafka `products` | Parse events and index them through Elasticsearch bulk helpers | Elasticsearch `dataforge_product_events` |

The streaming applications use checkpoint locations to record Spark Structured Streaming progress and support recovery. Keep each application's checkpoint path stable between restarts. Do not delete checkpoints casually: depending on configured starting offsets, doing so can cause previously processed Kafka data to be read again.

> Product-view events are synthetic demonstration events, not live customer activity.

## 8. Data Quality and Testing

Validation checks include:

- Empty product datasets.
- Missing product IDs.
- Duplicate product IDs.
- Negative prices.
- Non-numeric prices.
- Boolean values incorrectly supplied as prices.
- Invalid product records.

Run the test suite from the repository root:

```bash
python -m pytest -v
```

### Recorded pytest evidence

A Jenkins run collected and passed 10 tests:

```text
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

This is a recorded development result, not a guarantee that every future environment will produce identical results.

## 9. Search and Analytics

Elasticsearch is used for searchable product analytics and streaming events.

Two indexing paths are present:

1. The Airflow analytics workflow invokes `src/connectors/gold_to_elasticsearch.py` to upload Gold analytics documents.
2. The direct Kafka streaming application `product_elasticsearch.py` indexes product events in `dataforge_product_events`.

The `dataforge_product_analytics` index was observed containing **927 documents** during an earlier development verification. This is a point-in-time count, not a current live count.

Local Elasticsearch was verified at `http://localhost:9200`.

## 10. AWS and Infrastructure as Code

### 10.1 AWS services

| Service | Project use |
|---|---|
| Amazon S3 | Data lake storage |
| Amazon ECR | Store the DataForge Airflow Docker image |
| AWS IAM | Roles and permissions |
| AWS OIDC federation | Allow GitHub Actions to obtain AWS credentials without storing long-lived AWS keys in GitHub |

### 10.2 Terraform structure and validation

Terraform configuration is organized into reusable modules and a development environment. The repository includes definitions for AWS resources such as S3, IAM, ECR, VPC, and retained EKS-related configuration.

The current Terraform GitHub Actions workflow runs:

```bash
terraform fmt -check -recursive
terraform init -input=false
terraform validate
```

The Terraform CI workflow validates configuration only. It does not run `terraform plan` or `terraform apply`.

The EKS configuration remains in the repository, but an EKS cluster was not deployed for this demonstration to control cloud costs. VPC and other resource definitions must not be interpreted as deployed resources merely because they exist in Terraform code.

## 11. CI/CD and Container Delivery

### 11.1 GitHub Actions

The repository includes these workflows:

| Workflow | Purpose | Recorded result |
|---|---|---|
| DataForge CI | Application checks, tests, and Airflow DAG validation | Run #36 — successful |
| DataForge Terraform CI | Terraform formatting, initialization, and validation | Run #16 — successful |
| AWS OIDC Authentication Test | Verify GitHub Actions AWS role authentication | Run #3 — successful in an earlier verification |

[View GitHub Actions runs](https://github.com/Chetanbarfa23/DataForge/actions)

Run numbers describe observed development evidence and may change as new commits are pushed.

### 11.2 Jenkins pipeline

The Jenkins pipeline includes:

1. Checkout source code from GitHub.
2. Check Python, Git, Docker, and AWS CLI.
3. Create a Python virtual environment and install dependencies.
4. Run pytest.
5. Verify Docker access.
6. Build the DataForge Airflow Docker image.
7. Authenticate with Amazon ECR.
8. Push the image to ECR.
9. Report pipeline status.

Local Jenkins UI: `http://localhost:8082`

A successful Jenkins run passed tests and the Docker build, then completed ECR authentication and image publishing. An earlier run failed because the `datafrog` AWS profile was unavailable inside the Jenkins container; the profile mount/configuration was corrected and subsequently verified.

ECR repository:

```text
dataforge-airflow
```

The ECR repository was observed containing pushed image tags, including tag `18`, during project verification.

## 12. Observability

| Component | Responsibility | Local URL |
|---|---|---|
| Prometheus | Scrape and store metrics | `http://localhost:9090` |
| cAdvisor | Expose container metrics | `http://localhost:8081` |
| Grafana | Dashboards and alert rules | `http://localhost:3000` |

Prometheus scrapes itself and cAdvisor.

### Verified monitoring evidence

- Prometheus `up` query returned `1` for Prometheus and cAdvisor during validation.
- cAdvisor metrics were available from its metrics endpoint.
- Grafana dashboards were configured for container CPU, memory, network, container count, and monitoring-service health.
- High CPU and high memory alert rules were created and observed in the Normal state during validation.
- A Grafana email test alert was delivered successfully.

Docker Desktop cAdvisor metrics represent the Docker Linux environment and containers; they are not a complete hardware-level view of the physical Mac.

## 13. Repository Structure

The following is a logical overview of the repository. Check the project tree for the exact current filenames.

```text
DataForge/
├── .github/
│   └── workflows/                 # GitHub Actions workflows
├── dags/                          # Airflow DAG definitions
├── docs/
│   └── screenshots/               # Project execution evidence
├── docker/
│   ├── airflow/                   # Airflow image configuration
│   ├── jenkins/                   # Jenkins image configuration
│   └── monitoring/                # Prometheus configuration
├── infra/
│   └── terraform/                 # Terraform environments and modules
├── scripts/                       # Project utility and launcher scripts
├── src/
│   ├── connectors/                # API, S3, and Elasticsearch connectors
│   ├── streaming/                 # Kafka producers and streaming jobs
│   └── transformations/           # Quality checks and Spark transforms
├── tests/                         # pytest test suite
├── data/                          # Local development data, if present
├── docker-compose.yaml
├── Jenkinsfile
├── pyproject.toml
└── README.md
```

## 14. Local Setup

### 14.1 Prerequisites

- Git
- Docker Desktop with Docker Compose
- Python version compatible with `pyproject.toml`
- Java version compatible with the configured PySpark version
- AWS CLI and an AWS profile with the required S3 permissions, if using AWS storage

### 14.2 Clone the repository

```bash
git clone https://github.com/Chetanbarfa23/DataForge.git
cd DataForge
```

### 14.3 Create and activate a Python environment

On macOS/Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Install project dependencies using the dependency manager and instructions defined by `pyproject.toml`.

Run tests:

```bash
python -m pytest -v
```

### 14.4 Configure environment variables

Create a local `.env` file if required by the Compose configuration. Add only the variables required by the services you intend to run.

Do not commit `.env`.

### 14.5 Configure AWS access for S3 workflows

Configure a local AWS CLI profile and verify the identity:

```bash
aws configure --profile datafrog
aws sts get-caller-identity --profile datafrog
```

Use the profile name expected by your code and Compose configuration, or update the configuration to match your profile. Ensure mounted credentials are readable inside the relevant container. Grant only the S3 permissions needed by the workflow.

### 14.6 Start local services

```bash
docker compose up -d
docker compose ps
```

### 14.7 Open service interfaces

- Airflow: `http://localhost:8080`
- Jenkins: `http://localhost:8082`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000`
- cAdvisor: `http://localhost:8081`

Elasticsearch and Kibana are separate services in the demonstrated development setup and may need to be started using their own Compose configuration or existing local containers.

### 14.8 Trigger Airflow workflows

Open Airflow and trigger the required DAGs:

- `dataforge_product_ingestion`
- `dataforge_streaming_analytics`

The streaming analytics DAG's Elasticsearch upload task requires Elasticsearch to be running and reachable at the URL configured for the Airflow container.

### 14.9 Run streaming applications

The streaming applications are separate long-running processes. Before starting one, ensure Kafka is running, the `products` topic exists, AWS credentials are available for S3 sinks, and the required Spark Kafka/S3 connector packages can be resolved.

For example, from the repository root and with the project Python environment activated:

```bash
python -m src.streaming.product_producer
```

In a separate process, start the specific Spark streaming application you want to test:

```bash
python src/streaming/product_streaming.py
```

Other independent applications include:

```text
src/streaming/product_silver_stream.py
src/streaming/product_window_analytics.py
src/streaming/product_elasticsearch.py
```

Do not start multiple copies of the same streaming application with the same checkpoint path. Each application is long-running and should be stopped gracefully. Review its configured Kafka topic, S3 destination, Elasticsearch index, AWS profile, and checkpoint location before running it.

### 14.10 Stop local Compose services

```bash
docker compose down
```

This stops and removes Compose containers but retains named volumes. Use `docker compose down -v` only if you intentionally want to delete persistent volume data.

## 15. Configuration and Security

Never commit:

- AWS access keys, secret keys, or session tokens.
- Gmail app passwords or SMTP credentials.
- Elasticsearch passwords or API keys.
- Jenkins secrets or access tokens.
- Any `.env` file containing credentials.

Recommended safeguards:

- Keep `.env` in `.gitignore`.
- Prefer IAM roles and GitHub OIDC for GitHub Actions.
- Grant only the permissions required by each workflow.
- Mount local AWS configuration read-only into development containers when required.
- Rotate credentials exposed in logs, screenshots, source control, or chat.
- Review screenshots before publishing.

## 16. Cost and Deployment Notes

AWS resources can incur charges even in a learning project.

- Avoid provisioning EKS for this local demonstration.
- Review ECR image storage and remove obsolete images when appropriate.
- Review S3 storage and remove test data only when no longer required.
- Check AWS billing, budgets, and active resources.
- Do not run `terraform apply` without reviewing the plan and cost impact.
- Stop local containers when they are not needed.

## 17. Validation Evidence

The following are point-in-time results observed during development validation, not performance guarantees.

| Component | Evidence | Recorded result |
|---|---|---|
| Python tests | Jenkins pytest run | 10 passed |
| Batch Airflow DAG | Six task instances | All successful |
| Streaming analytics DAG | Four task instances | All successful after Elasticsearch was available |
| Elasticsearch | `dataforge_product_analytics/_count` | 927 documents at time checked |
| AWS identity | `aws sts get-caller-identity --profile datafrog` inside Jenkins | Successful |
| ECR | `dataforge-airflow` repository | Repository exists; image tags visible |
| Terraform formatting | `terraform fmt -check -recursive` | Passed |
| Terraform validation | `terraform validate` | Valid configuration |
| GitHub OIDC | Authentication test run #3 | Successful |
| Terraform CI | Workflow run #16 | Successful |
| DataForge CI | Workflow run #36 | Successful |
| Prometheus | `up` query for Prometheus and cAdvisor | Both returned 1 |
| Grafana alerting | Alert rules and email test | Configured; test email delivered |

## 18. Screenshots

The following screenshots are stored in [`docs/screenshots/`](docs/screenshots/). They provide visual evidence of the workflows and services observed during project validation.

### 18.1 Airflow orchestration

**Batch product ingestion — six successful tasks**

![Airflow batch DAG](docs/screenshots/airflow-batch-success.png)

**Streaming analytics — four successful tasks**

![Airflow streaming analytics DAG](docs/screenshots/airflow-streaming-success.png)

### 18.2 CI/CD and infrastructure automation

**Jenkins pipeline**

![Jenkins pipeline](docs/screenshots/jenkins-pipeline-success.png)

**GitHub Actions — application CI**

![GitHub Actions CI](docs/screenshots/github-actions-ci.png)

**Terraform validation**

![Terraform validation](docs/screenshots/github-actions-terraform.png)

**AWS OIDC authentication**

![AWS OIDC authentication](docs/screenshots/github-actions-oidc.png)

### 18.3 AWS storage and container registry

**Amazon S3 — lakehouse data layers**

![Amazon S3 data layers](docs/screenshots/s3-data-layers.png)

**Amazon ECR — published container images**

![Amazon ECR images](docs/screenshots/ecr-images.png)

### 18.4 Search and analytics

**Elasticsearch product analytics dashboard**

![Elasticsearch analytics](docs/screenshots/elasticsearch-analytics.png)

### 18.5 Monitoring and observability

**Grafana container monitoring dashboard**

![Grafana monitoring dashboard](docs/screenshots/grafana-dashboard.png)

**Grafana notification configuration**

![Grafana notification configuration](docs/screenshots/grafana-notification-config-redacted.png)

**Prometheus target health — Prometheus and cAdvisor UP**

![Prometheus targets](docs/screenshots/prometheus-targets.png)

## 19. Known Scope and Limitations

- The batch source is the DummyJSON Products API, a demonstration data source rather than a production commerce feed.
- Product-view streaming events are synthetic.
- The project demonstrates an end-to-end architecture and local integration; it does not claim production-scale throughput or high availability.
- The direct Kafka streaming applications and the Airflow S3 analytics DAG are separate execution paths.
- The Airflow streaming analytics DAG is manually triggered and processes data already present in S3; it does not supervise continuous Kafka consumers.
- Elasticsearch must be running and reachable for the Airflow Elasticsearch upload task and the direct Elasticsearch streaming application.
- Docker Desktop cAdvisor metrics describe the Docker environment and containers, not necessarily all physical host metrics.
- Terraform configuration is validated, but EKS has intentionally not been deployed. The current Terraform CI workflow does not deploy AWS resources.
- AWS costs depend on resource configuration, region, data volume, and runtime.

## 20. Author

**Chetan Barfa**
B.Tech — Electronics and Telecommunication Engineering

- GitHub: [Chetanbarfa23](https://github.com/Chetanbarfa23)
- Project: [DataForge Repository](https://github.com/Chetanbarfa23/DataForge)

<p align="center">
  <strong>DataForge — From raw events to analytics-ready data.</strong>
</p>
