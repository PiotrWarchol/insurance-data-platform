locals {
  account_id = data.aws_caller_identity.current.account_id

  # S3 bucket names must be globally unique, so we append the account ID.
  lake_bucket_name      = "${var.project_name}-lake-${local.account_id}"
  artifacts_bucket_name = "${var.project_name}-artifacts-${local.account_id}"
}

# ---------------------------------------------------------------------------
# Data lake bucket: holds bronze / silver / gold Iceberg tables.
# ---------------------------------------------------------------------------
resource "aws_s3_bucket" "lake" {
  bucket = local.lake_bucket_name

  # Allows `terraform destroy` to delete the bucket even if it contains data.
  # Fine for a personal learning project; NOT something you'd do in production.
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  # Failed multipart uploads silently cost money; clean them up after 7 days.
  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

# ---------------------------------------------------------------------------
# Artifacts bucket: Glue job scripts, Python libraries, temp files.
# ---------------------------------------------------------------------------
resource "aws_s3_bucket" "artifacts" {
  bucket        = local.artifacts_bucket_name
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket                  = aws_s3_bucket.artifacts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Versioning on the artifacts bucket lets us roll back a bad Glue script.
resource "aws_s3_bucket_versioning" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id

  versioning_configuration {
    status = "Enabled"
  }
}
