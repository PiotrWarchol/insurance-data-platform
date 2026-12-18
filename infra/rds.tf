# ---------------------------------------------------------------------------
# Source system: an operational (OLTP) PostgreSQL database on RDS.
# This plays the role of the "legacy application database" we migrate from.
# ---------------------------------------------------------------------------

# Use the default VPC that every AWS account has, to keep networking simple.
data "aws_vpc" "default" {
  default = true
}

resource "aws_security_group" "rds" {
  name        = "${var.project_name}-rds-sg"
  description = "Controls network access to the source PostgreSQL database"
  vpc_id      = data.aws_vpc.default.id
}

# Only YOUR home IP can reach port 5432. Everyone else is blocked.
resource "aws_vpc_security_group_ingress_rule" "rds_from_home" {
  security_group_id = aws_security_group.rds.id
  description       = "PostgreSQL from my home IP"
  cidr_ipv4         = var.my_ip_cidr
  ip_protocol       = "tcp"
  from_port         = 5432
  to_port           = 5432
}

resource "aws_vpc_security_group_egress_rule" "rds_all_out" {
  security_group_id = aws_security_group.rds.id
  description       = "Allow all outbound"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

resource "aws_db_instance" "source" {
  identifier     = "${var.project_name}-source-pg"
  engine         = "postgres"
  engine_version = "16"
  instance_class = var.db_instance_class

  allocated_storage = 20
  storage_type      = "gp3"
  storage_encrypted = true

  db_name  = "insurance"
  username = "dbadmin"

  # RDS generates the password and stores it in AWS Secrets Manager.
  # The password never appears in our code, our Terraform files, or Git.
  manage_master_user_password = true

  vpc_security_group_ids = [aws_security_group.rds.id]
  publicly_accessible    = true # reachable from home, but locked to my IP above

  # Learning-project settings: cheap and easy to tear down.
  # In production you'd keep backups, enable deletion protection,
  # take a final snapshot, and keep the database in private subnets.
  backup_retention_period = 0
  skip_final_snapshot     = true
  deletion_protection     = false
  apply_immediately       = true
}
