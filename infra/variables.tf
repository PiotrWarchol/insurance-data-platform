variable "aws_region" {
  description = "AWS region to deploy into"
  type        = string
  default     = "us-east-2"
}

variable "aws_profile" {
  description = "AWS CLI profile Terraform uses for credentials"
  type        = string
  default     = "piotr-dev"
}

variable "project_name" {
  description = "Short name used as a prefix for all resources"
  type        = string
  default     = "insurance-dp"
}

variable "my_ip_cidr" {
  description = "Your home public IP in CIDR form, e.g. 203.0.113.10/32. Set it in terraform.tfvars."
  type        = string
}

variable "db_instance_class" {
  description = "RDS instance size for the source database"
  type        = string
  default     = "db.t4g.micro"
}

variable "enable_vpc_endpoints" {
  description = "Create the interface VPC endpoints Glue needs (~$21/month while they exist). Set false when idle."
  type        = bool
  default     = true
}
