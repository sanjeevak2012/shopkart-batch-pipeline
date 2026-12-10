# ShopKart E-Commerce Batch Data Pipeline

## Project Overview

ShopKart is an e-commerce batch data engineering project built using Python, Apache Spark (PySpark), and Google Cloud Storage.

The project demonstrates how to ingest source datasets, introduce and identify data-quality issues, clean and transform data, and produce analytical datasets for reporting.

## Technology Stack

- Python 3.11
- Apache Spark / PySpark 3.5.7
- Docker
- Google Cloud Storage
- Google Cloud authentication (ADC)
- Parquet
- SQL

## Project Structure

```text
shopkart-batch-pipeline/
│
├── ingestion/
│   ├── generate_source_data.py
│   └── introduce_data_quality_issues.py
│
├── spark/
│   ├── first_spark_job.py
│   └── transformations/
│       ├── clean_customers.py
│       ├── clean_orders.py
│       ├── clean_payments.py
│       ├── clean_products.py
│       ├── run_silver_pipeline.py
│       └── build_*.py
│
├── tests/
│   ├── profile_source_data.py
│   ├── pyspark_quality_check.py
│   ├── validate_silver_layer.py
│   └── verify_incoming_data.py
│
├── Dockerfile
├── requirements.txt
└── README.md
```

## Pipeline Capabilities

1. Generate e-commerce source datasets.
2. Introduce data-quality issues for testing.
3. Process datasets using PySpark.
4. Clean customer, product, order, and payment records.
5. Validate data quality and identify invalid records.
6. Produce Silver and Gold analytical datasets.
7. Generate category, city, monthly-sales, and payment-performance reports.
8. Support Google Cloud Storage integration.

## Data Quality

The project includes validation for common data-quality problems, including:

- Duplicate records
- Missing values
- Invalid data types
- Invalid prices and quantities
- Referential-integrity issues

## Docker Environment

The Docker image uses Python 3.11 and Java 17, with PySpark 3.5.7 and the Hadoop GCS connector.

Build the image:

```bash
docker build -t shopkart-spark:3.5.7 .
```

Run an interactive container:

```bash
docker run -it --rm shopkart-spark:3.5.7
```

## Local Setup

Create and activate a Python virtual environment:

```bash
python -m venv .venv
```

Install dependencies:

```bash
pip install -r requirements.txt
```

## Security

- Credentials and environment files are excluded from Git.
- Local datasets and generated Spark output are excluded.
- Google Cloud authentication should use Application Default Credentials (ADC).
- Never commit service-account keys, access tokens, or passwords.

## Project Goal

This project demonstrates practical batch data engineering skills, including PySpark transformations, data-quality validation, Docker-based execution, cloud storage integration, and analytical data preparation.