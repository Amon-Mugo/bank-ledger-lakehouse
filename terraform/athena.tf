# Used to create an Athena workgroup that dbt and Airflow will run queries through
# Caps data scanned per query at 10 GiB

resource "aws_athena_workgroup" "bank_ledger_lakehouse_athena" {
  name        = var.athena_workgroup_name
  description = "Workgroup for dbt and the airflow queries over the Glue Iceberg Tables"
  state       = "ENABLED"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 10737418240

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${var.curated_bucket_name}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}