variable "project_name" {
  type        = string
  description = "Project name used in tags and resource naming."
  default     = "bank-ledger-lakehouse"
}

variable "raw_bucket_name" {
  type    = string
  default = "bank-ledger-lakehouse-raw-amon"
}

variable "curated_bucket_name" {
  type        = string
  description = "Name of the curated layer S3 bucket (globally unique)."
  default     = "bank-ledger-lakehouse-curated-amon"
}

variable "environment" {
  type        = string
  description = "Deployment environment tag value."
  default     = "prod"
}

variable "tfstate_bucket_name" {
  type        = string
  description = "Name of the S3 bucket that stores Terraform remote state."
  default     = "tfstate-bank-ledger-amon"
}

variable "aws_region" {
  type        = string
  description = "AWS region for all resources."
  default     = "us-east-1"
}