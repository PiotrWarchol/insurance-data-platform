output "lake_bucket" {
  description = "S3 bucket holding the Iceberg lakehouse"
  value       = aws_s3_bucket.lake.bucket
}

output "artifacts_bucket" {
  description = "S3 bucket holding Glue scripts and other artifacts"
  value       = aws_s3_bucket.artifacts.bucket
}

output "glue_databases" {
  description = "Glue Data Catalog databases for each lake layer"
  value = {
    bronze = aws_glue_catalog_database.bronze.name
    silver = aws_glue_catalog_database.silver.name
    gold   = aws_glue_catalog_database.gold.name
  }
}

output "db_host" {
  description = "Hostname of the source PostgreSQL database"
  value       = aws_db_instance.source.address
}

output "db_name" {
  description = "Database name"
  value       = aws_db_instance.source.db_name
}

output "db_secret_arn" {
  description = "Secrets Manager ARN holding the database username and password"
  value       = aws_db_instance.source.master_user_secret[0].secret_arn
}

output "glue_job_name" {
  description = "Name of the bronze ingestion Glue job"
  value       = aws_glue_job.bronze_ingest.name
}
