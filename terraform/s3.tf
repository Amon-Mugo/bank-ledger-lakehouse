#used to configure the storage configurations

resource "aws_s3_bucket" "bank_ledger_lakehouse_raw" {
  bucket = var.raw_bucket_name
  tags = {
    Project     = var.project_name
    Layer       = "raw"
    Environment = var.environment
  }
}

resource "aws_s3_bucket_ownership_controls" "bank_ledger_lakehouse_raw" {
  bucket = aws_s3_bucket.bank_ledger_lakehouse_raw.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "bank_ledger_lakehouse_raw" {
  bucket                  = aws_s3_bucket.bank_ledger_lakehouse_raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "bank_ledger_lakehouse_raw" {
  bucket = aws_s3_bucket.bank_ledger_lakehouse_raw.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "bank_ledger_lakehouse_raw" {
  bucket = aws_s3_bucket.bank_ledger_lakehouse_raw.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "bank_ledger_lakehouse_raw" {
  depends_on = [aws_s3_bucket_versioning.bank_ledger_lakehouse_raw]
  bucket     = aws_s3_bucket.bank_ledger_lakehouse_raw.id
  rule {
    id     = "raw-data-cleanup"
    status = "Enabled"
    filter {}
    transition {
      days          = 40
      storage_class = "INTELLIGENT_TIERING"
    }
    noncurrent_version_expiration {
      noncurrent_days = 30

    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 6
    }


  }

}

resource "aws_s3_bucket" "bank_ledger_lakehouse_curated" {
  bucket = var.curated_bucket_name
  tags = {
    Project     = var.project_name
    Layer       = "curated"
    Environment = var.environment
  }
}

resource "aws_s3_bucket_ownership_controls" "bank_ledger_lakehouse_curated" {
  bucket = aws_s3_bucket.bank_ledger_lakehouse_curated.id
  rule {
    object_ownership = "BucketOwnerEnforced"

  }
}

resource "aws_s3_bucket_public_access_block" "bank_ledger_lakehouse_curated" {
  bucket                  = aws_s3_bucket.bank_ledger_lakehouse_curated.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "bank_ledger_lakehouse_curated" {
  bucket = aws_s3_bucket.bank_ledger_lakehouse_curated.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "bank_ledger_lakehouse_curated" {
  bucket = aws_s3_bucket.bank_ledger_lakehouse_curated.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "bank_ledger_lakehouse_curated" {
  depends_on = [aws_s3_bucket_versioning.bank_ledger_lakehouse_curated]
  bucket     = aws_s3_bucket.bank_ledger_lakehouse_curated.id
  rule {
    id     = "curated-storage-cleanup"
    status = "Enabled"
    filter {
      prefix = "iceberg/warehouse/"
    }
    transition {
      days          = 40
      storage_class = "INTELLIGENT_TIERING"
    }
    noncurrent_version_expiration {
      noncurrent_days = 30
    }

  }
  #so that they expire rather transiction to cheaper storage
  rule {
    id     = "expired_data"
    status = "Enabled"
    filter {
      prefix = "checkpoints/"

    }
    expiration {
      days = 7
    }
    noncurrent_version_expiration {
      noncurrent_days = 7
    }
  }
  rule {
    id     = "athena-results-expiry"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 7
    }
    noncurrent_version_expiration {
      noncurrent_days = 7
    }
  }
  rule {
    id     = "emr-logs-expiry"
    status = "Enabled"
    filter {
      prefix = "emr-logs/"
    }
    expiration {
      days = 30
    }
  }
}