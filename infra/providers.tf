provider "aws" {
  region  = var.aws_region
  profile = var.aws_profile

  # Every resource created by this project gets these tags automatically,
  # which makes cost tracking and cleanup easy.
  default_tags {
    tags = {
      Project   = var.project_name
      ManagedBy = "terraform"
      Owner     = "piotr"
    }
  }
}

# Looks up the AWS account we are deployed into.
# Used to make S3 bucket names globally unique.
data "aws_caller_identity" "current" {}
