"""
Bronze ingestion job (AWS Glue 5.0 / PySpark).

For each source table in PostgreSQL:
  1. Look up the table's high watermark (the latest updated_at we've ingested).
  2. Extract only rows with updated_at > watermark  (incremental load).
  3. Append them to an Apache Iceberg table in the bronze layer, with audit
     columns (_batch_id, _ingested_at, _source_table).
  4. Record the new watermark.

Bronze is an append-only change log: if a claim changes status three times,
bronze holds three versions of it. The silver layer (Phase 4) keeps only the
latest version of each row.

Delivery guarantee: data is written BEFORE the watermark. If the job dies in
between, the next run re-reads those rows, so bronze may contain duplicates
but never misses data (at-least-once). Silver deduplicates.
"""

import json
import sys
from datetime import datetime, timezone
from uuid import uuid4

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.conf import SparkConf
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

ARGS = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "lake_bucket", "bronze_db", "jdbc_url", "db_secret_arn", "source_tables"],
)

CATALOG = "glue_catalog"
BRONZE_DB = ARGS["bronze_db"]
WATERMARK_TABLE = f"{CATALOG}.{BRONZE_DB}.etl_watermarks"
EARLIEST = datetime(1900, 1, 1)  # watermark used on the very first run

WATERMARK_SCHEMA = StructType([
    StructField("source_table", StringType(), False),
    StructField("high_watermark", TimestampType(), False),
    StructField("rows_extracted", LongType(), False),
    StructField("batch_id", StringType(), False),
    StructField("run_started_at", TimestampType(), False),
])


def build_spark() -> tuple[GlueContext, SparkSession]:
    """Configure Spark to use Iceberg tables registered in the Glue Data Catalog."""
    conf = SparkConf()
    conf.set("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    conf.set(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
    conf.set(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    conf.set(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    conf.set(f"spark.sql.catalog.{CATALOG}.warehouse", f"s3://{ARGS['lake_bucket']}/")
    conf.set("spark.sql.session.timeZone", "UTC")

    sc = SparkContext.getOrCreate(conf=conf)
    glue_context = GlueContext(sc)
    return glue_context, glue_context.spark_session


def get_db_credentials(secret_arn: str) -> dict:
    """Fetch the database username/password from Secrets Manager at runtime."""
    response = boto3.client("secretsmanager").get_secret_value(SecretId=secret_arn)
    return json.loads(response["SecretString"])


def table_exists(spark: SparkSession, database: str, table: str) -> bool:
    tables = spark.sql(f"SHOW TABLES IN {CATALOG}.{database}")
    return tables.filter(F.col("tableName") == table).count() > 0


def ensure_watermark_table(spark: SparkSession) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} (
            source_table   STRING,
            high_watermark TIMESTAMP,
            rows_extracted BIGINT,
            batch_id       STRING,
            run_started_at TIMESTAMP
        ) USING iceberg
    """)


def get_watermark(spark: SparkSession, table: str) -> datetime:
    row = spark.sql(
        f"SELECT max(high_watermark) AS wm FROM {WATERMARK_TABLE} WHERE source_table = '{table}'"
    ).first()
    return row["wm"] or EARLIEST


def extract_incremental(spark: SparkSession, table: str, watermark: datetime, creds: dict) -> DataFrame:
    """Push the WHERE filter down to PostgreSQL so only changed rows cross the network."""
    wm_literal = watermark.strftime("%Y-%m-%d %H:%M:%S.%f")
    query = f"SELECT * FROM public.{table} WHERE updated_at > TIMESTAMPTZ '{wm_literal}+00'"
    return (
        spark.read.format("jdbc")
        .option("url", ARGS["jdbc_url"])
        .option("driver", "org.postgresql.Driver")
        .option("user", creds["username"])
        .option("password", creds["password"])
        .option("query", query)
        .option("fetchsize", "10000")
        .load()
    )


def write_bronze(spark: SparkSession, df: DataFrame, table: str) -> None:
    target = f"{CATALOG}.{BRONZE_DB}.{table}"
    if table_exists(spark, BRONZE_DB, table):
        df.writeTo(target).append()
    else:
        # First run: create the Iceberg table, partitioned by ingestion day.
        (
            df.writeTo(target)
            .using("iceberg")
            .tableProperty("format-version", "2")
            .partitionedBy(F.days("_ingested_at"))
            .create()
        )


def main() -> None:
    glue_context, spark = build_spark()
    job = Job(glue_context)
    job.init(ARGS["JOB_NAME"], ARGS)

    batch_id = str(uuid4())
    run_started_at = datetime.now(timezone.utc).replace(tzinfo=None)
    creds = get_db_credentials(ARGS["db_secret_arn"])
    ensure_watermark_table(spark)

    print(f"Batch {batch_id} started at {run_started_at.isoformat()}Z")

    for table in [t.strip() for t in ARGS["source_tables"].split(",")]:
        watermark = get_watermark(spark, table)
        df = (
            extract_incremental(spark, table, watermark, creds)
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_ingested_at", F.lit(run_started_at).cast("timestamp"))
            .withColumn("_source_table", F.lit(table))
            .cache()
        )

        row_count = df.count()
        if row_count == 0:
            print(f"[{table}] no changes since {watermark}")
            df.unpersist()
            continue

        write_bronze(spark, df, table)

        new_watermark = df.agg(F.max("updated_at")).first()[0]
        spark.createDataFrame(
            [(table, new_watermark, row_count, batch_id, run_started_at)], WATERMARK_SCHEMA
        ).writeTo(WATERMARK_TABLE).append()

        print(f"[{table}] {row_count:,} rows ingested; watermark {watermark} -> {new_watermark}")
        df.unpersist()

    job.commit()


if __name__ == "__main__":
    main()
