# Insurance Data Platform

[![CI](https://github.com/PiotrWarchol/insurance-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/PiotrWarchol/insurance-data-platform/actions/workflows/ci.yml)

An end-to-end AWS data engineering project: synthetic life-insurance policy and claims
data is migrated from an operational PostgreSQL database into an Apache Iceberg
lakehouse on S3 using AWS Glue (PySpark), modeled into a star schema, validated with
automated data-quality audits, and served through a small data-product API.

All infrastructure is defined in Terraform.

## Architecture (target)

```
RDS PostgreSQL (OLTP source, synthetic data)
        |  AWS Glue PySpark - incremental JDBC extract (updated_at watermark)
        v
S3 + Iceberg  bronze  ->  silver (cleaned, deduped, history)  ->  gold (star schema)
        |                                                          |
        |  data-quality audits -> audit table + SNS alerts         |  Athena / API
```

## Project phases

1. **Foundation** - Terraform: S3 lake + artifacts buckets, Glue Data Catalog databases
2. **Source system** - RDS PostgreSQL + Python/Faker synthetic data generator
3. **Ingestion** - Glue PySpark incremental extract into Iceberg bronze tables
4. **Transform** - silver and gold layers (star schema), Iceberg MERGE upserts
5. **Quality & testing** - pytest unit tests, data-quality audits, GitHub Actions CI
6. **Performance** - PostgreSQL query tuning with EXPLAIN ANALYZE (before/after)
7. **Serve** - Athena queries + FastAPI data-product endpoint

## Getting started

Prerequisites: AWS CLI (profile configured), Terraform >= 1.6, Python 3.11+.

```powershell
cd infra
terraform init
terraform plan
terraform apply
```

Tear everything down when you are not using it:

```powershell
terraform destroy
```

## Local development and tests

Transformation logic lives in `transforms/` as pure PySpark functions, so it can be
unit tested locally and reused unchanged in AWS Glue.

Requirements: Python 3.11 (matches Glue 5.0) and Java 17.

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
pytest
```
