# ---------------------------------------------------------------------------
# IAM role the Glue job runs as (least privilege for our resources).
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "${var.project_name}-glue-role"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

# AWS-managed baseline: Glue catalog, CloudWatch logs, creating ENIs in the VPC.
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

data "aws_iam_policy_document" "glue_access" {
  statement {
    sid = "LakeAndArtifactsBuckets"
    actions = [
      "s3:GetObject", "s3:PutObject", "s3:DeleteObject",
      "s3:ListBucket", "s3:GetBucketLocation",
    ]
    resources = [
      aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*",
      aws_s3_bucket.artifacts.arn, "${aws_s3_bucket.artifacts.arn}/*",
    ]
  }

  statement {
    sid       = "ReadSourceDbSecret"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = [aws_db_instance.source.master_user_secret[0].secret_arn]
  }
}

resource "aws_iam_role_policy" "glue_access" {
  name   = "${var.project_name}-glue-access"
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_access.json
}

# ---------------------------------------------------------------------------
# Upload the job script to S3. etag = file hash, so Terraform re-uploads
# whenever the script changes.
# ---------------------------------------------------------------------------
resource "aws_s3_object" "bronze_ingest_script" {
  bucket = aws_s3_bucket.artifacts.id
  key    = "glue/jobs/bronze_ingest.py"
  source = "${path.module}/../glue/jobs/bronze_ingest.py"
  etag   = filemd5("${path.module}/../glue/jobs/bronze_ingest.py")
}

# ---------------------------------------------------------------------------
# The bronze ingestion job: PostgreSQL -> Iceberg (incremental).
# ---------------------------------------------------------------------------
resource "aws_glue_job" "bronze_ingest" {
  name              = "${var.project_name}-bronze-ingest"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2  # smallest Spark job: keeps cost to a few cents per run
  timeout           = 30 # minutes
  max_retries       = 0
  connections       = [aws_glue_connection.vpc.name]

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.artifacts.bucket}/${aws_s3_object.bronze_ingest_script.key}"
  }

  default_arguments = {
    "--datalake-formats"                 = "iceberg"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
    "--job-bookmark-option"              = "job-bookmark-disable" # we manage our own watermarks
    "--TempDir"                          = "s3://${aws_s3_bucket.artifacts.bucket}/glue/temp/"

    # Our own job parameters
    "--lake_bucket"   = aws_s3_bucket.lake.bucket
    "--bronze_db"     = aws_glue_catalog_database.bronze.name
    "--jdbc_url"      = "jdbc:postgresql://${aws_db_instance.source.address}:5432/${aws_db_instance.source.db_name}?sslmode=require"
    "--db_secret_arn" = aws_db_instance.source.master_user_secret[0].secret_arn
    "--source_tables" = "agents,policyholders,policies,premium_payments,claims"
  }

  depends_on = [aws_vpc_endpoint.interface, aws_vpc_endpoint.s3]
}
