# The Glue Data Catalog is the metastore: it tracks which tables exist,
# their schemas, and where their files live in S3. Iceberg tables created
# by Glue jobs (and queried by Athena) are registered in these databases.

resource "aws_glue_catalog_database" "bronze" {
  name         = replace("${var.project_name}_bronze", "-", "_")
  description  = "Raw data as extracted from the PostgreSQL source"
  location_uri = "s3://${aws_s3_bucket.lake.bucket}/bronze/"
}

resource "aws_glue_catalog_database" "silver" {
  name         = replace("${var.project_name}_silver", "-", "_")
  description  = "Cleaned, typed, deduplicated data with history"
  location_uri = "s3://${aws_s3_bucket.lake.bucket}/silver/"
}

resource "aws_glue_catalog_database" "gold" {
  name         = replace("${var.project_name}_gold", "-", "_")
  description  = "Star schema: fact and dimension tables for analytics"
  location_uri = "s3://${aws_s3_bucket.lake.bucket}/gold/"
}
