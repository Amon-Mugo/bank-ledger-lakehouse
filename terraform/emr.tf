
resource "aws_emrserverless_application" "bank_ledger_lakehouse_emr" {
  name          = var.emr_application_name
  type          = "SPARK"
  release_label = "emr-spark-8.0.0"

  image_configuration {
    image_uri = "${aws_ecr_repository.bank_ledger_lakehouse_ecr.repository_url}:${var.emr_image_tag}"
  }
  maximum_capacity {
    cpu    = "4 vCPU"
    memory = "16 GB"
  }
  auto_start_configuration {
    enabled = true
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 15
  }

  scheduler_configuration {
    max_concurrent_runs   = 15
    queue_timeout_minutes = 360
  }

  monitoring_configuration {
    s3_monitoring_configuration {
      log_uri = "s3://${aws_s3_bucket.bank_ledger_lakehouse_curated.bucket}/emr-logs/"
    }
  }

  #used for cd pipeline to allow image tag updates
  lifecycle {
    ignore_changes = [image_configuration]
  }
  tags = {
    Purpose = "emr-serveless-applications"
  }


}