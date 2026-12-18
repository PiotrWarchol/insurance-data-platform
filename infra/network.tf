# ---------------------------------------------------------------------------
# Networking so AWS Glue can reach the RDS database privately.
#
# When a Glue job uses a VPC connection, Glue places network interfaces (ENIs)
# in our subnet. Those ENIs have NO public IP, so the job can't reach the
# internet. Instead we give it private routes to the AWS services it needs:
#   - S3              -> gateway endpoint (free)
#   - Glue Catalog    -> interface endpoint (~$7/month while it exists)
#   - Secrets Manager -> interface endpoint (~$7/month while it exists)
#   - CloudWatch Logs -> interface endpoint (~$7/month while it exists)
#
# Set enable_vpc_endpoints = false in terraform.tfvars and re-apply when you
# are not running jobs, to remove the interface endpoints and stop the cost.
# ---------------------------------------------------------------------------

# The subnet Glue runs in: the default subnet in availability zone "a".
data "aws_subnet" "glue" {
  vpc_id            = data.aws_vpc.default.id
  availability_zone = "${var.aws_region}a"
  default_for_az    = true
}

data "aws_route_table" "main" {
  vpc_id = data.aws_vpc.default.id

  filter {
    name   = "association.main"
    values = ["true"]
  }
}

# --- Security group for Glue ------------------------------------------------
resource "aws_security_group" "glue" {
  name        = "${var.project_name}-glue-sg"
  description = "Attached to Glue job network interfaces"
  vpc_id      = data.aws_vpc.default.id
}

# Glue REQUIRES a self-referencing rule so its driver and workers can talk.
resource "aws_vpc_security_group_ingress_rule" "glue_self" {
  security_group_id            = aws_security_group.glue.id
  description                  = "Glue workers talk to each other"
  referenced_security_group_id = aws_security_group.glue.id
  ip_protocol                  = "tcp"
  from_port                    = 0
  to_port                      = 65535
}

resource "aws_vpc_security_group_egress_rule" "glue_all_out" {
  security_group_id = aws_security_group.glue.id
  description       = "Allow all outbound"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

# Let Glue reach PostgreSQL. Note we reference the Glue SECURITY GROUP,
# not an IP range: only resources wearing that badge get in.
resource "aws_vpc_security_group_ingress_rule" "rds_from_glue" {
  security_group_id            = aws_security_group.rds.id
  description                  = "PostgreSQL from Glue jobs"
  referenced_security_group_id = aws_security_group.glue.id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}

# --- VPC endpoints -----------------------------------------------------------
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = data.aws_vpc.default.id
  service_name      = "com.amazonaws.${var.aws_region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [data.aws_route_table.main.id]
}

resource "aws_security_group" "vpc_endpoints" {
  name        = "${var.project_name}-vpce-sg"
  description = "Allows HTTPS from Glue to interface VPC endpoints"
  vpc_id      = data.aws_vpc.default.id
}

resource "aws_vpc_security_group_ingress_rule" "vpce_from_glue" {
  security_group_id            = aws_security_group.vpc_endpoints.id
  description                  = "HTTPS from Glue"
  referenced_security_group_id = aws_security_group.glue.id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

locals {
  interface_endpoint_services = var.enable_vpc_endpoints ? toset(["glue", "secretsmanager", "logs"]) : toset([])
}

resource "aws_vpc_endpoint" "interface" {
  for_each = local.interface_endpoint_services

  vpc_id              = data.aws_vpc.default.id
  service_name        = "com.amazonaws.${var.aws_region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = [data.aws_subnet.glue.id]
  security_group_ids  = [aws_security_group.vpc_endpoints.id]
  private_dns_enabled = true
}

# --- Glue network connection ------------------------------------------------
# A NETWORK connection just tells Glue which subnet + security group to use.
# The job itself handles the JDBC details and credentials.
resource "aws_glue_connection" "vpc" {
  name            = "${var.project_name}-vpc"
  connection_type = "NETWORK"

  physical_connection_requirements {
    availability_zone      = data.aws_subnet.glue.availability_zone
    subnet_id              = data.aws_subnet.glue.id
    security_group_id_list = [aws_security_group.glue.id]
  }
}
