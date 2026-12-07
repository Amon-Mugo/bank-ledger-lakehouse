#glue data warehouse used by iceberg catalog

resource "aws_glue_catalog_database" "bank_ledger_lakehouse" {
  name         = var.glue_database_name
  description  = "Iceberg database for bank_ledger_lakehouse for curated bucket"
  location_uri = "s3://${aws_s3_bucket.bank_ledger_lakehouse_curated.bucket}/warehouse"

  tags = {
    Purpose = "Iceberg database catalog"
  }


}