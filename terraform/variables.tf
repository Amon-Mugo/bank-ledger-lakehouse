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

variable "ingestion_name" {
  description = "Name of the SSO-assumable ingestion role"
  type        = string
  default     = "bank-ledger-lakehouse-ingestion"
}

variable "emr_execution_role_name" {
  description = "Name of the EMR Serverless job execution role"
  type        = string
  default     = "bank-ledger-lakehouse-emr-execution"
}

variable "ecr_repository_name" {
  description = "Name of the ECR repository holding the EMR runtime image"
  type        = string
  default     = "bank-ledger-lakehouse-ecr-name"
}

variable "emr_application_name" {
  description = "Name of the EMR Serverless application"
  type        = string
  default     = "bank-ledger-lakehouse-emr"
}

variable "emr_image_tag" {
  description = "Tag of the runtime image used by the EMR Serverless application"
  type        = string
  default     = "v1"
}

variable "glue_database_name" {
  description = "Glue Data Catalog database for the Iceberg tables"
  type        = string
  default     = "bank_ledger_lakehouse_glue_database"
}

variable "athena_workgroup_name" {
  description = "Name of the Athena workgroup used by dbt and Airflow"
  type        = string
  default     = "bank-ledger-lakehouse-athena-workgroup"
}
variable "glue_database_names" {
  description = "Glue databases, one per Iceberg namespace used by the jobs"
  type        = list(string)
  default     = ["bronze", "silver", "quarantine", "gold"]
}
