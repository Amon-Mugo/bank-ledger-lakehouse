data "aws_caller_identity" "current" {}

#used in authentications and contol accessing of which resources in the cloud IAC


resource "aws_iam_role" "bank_ledger_lakehouse_ingestion" {
  name = var.ingestion_name
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"
      }
      Action = "sts:AssumeRole"
      Condition = {
        StringLike = {
          "aws:PrincipalArn" = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/aws-reserved/sso.amazonaws.com/*AWSReservedSSO_AdministratorAccess_*"
        }
      }
    }]
  })
  tags = {
    Project = var.project_name
    Purpose = "Ingestion Role assumed by SSO  administrators"

  }

}


resource "aws_iam_policy" "bank_ledger_lakehouse_ingestion_s3_write" {
  name        = "bank-ledger-lakehouse-ingestion-write-policy"
  description = "Allow writing object into the raw data bucket"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "s3:PutObject"
      Resource = "${aws_s3_bucket.bank_ledger_lakehouse_raw.arn}/*"

    }]
  })
}

resource "aws_iam_role_policy_attachment" "bank_ledger_lakehouse_ingestion_s3_write" {
  role       = aws_iam_role.bank_ledger_lakehouse_ingestion.name
  policy_arn = aws_iam_policy.bank_ledger_lakehouse_ingestion_s3_write.arn
}


#EMR Serveless execution role
resource "aws_iam_role" "bank_ledger_lakehouse_emr_execution" {
  name = var.emr_execution_role_name
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Service = "emr-serverless.amazonaws.com"
      }
      Action = "sts:AssumeRole"

    }]
  })
  tags = {
    Purpose = "EMR Serveless Execution Role"
  }
}


#EMR for to read and write the data and also the iceberg lackehouse and checkpoints
resource "aws_iam_policy" "bank_ledger_lakehouse_emr_s3_access" {
  name        = "bank-ledger-lakehouse-emr-s3-access-policy"
  description = "Allow emr to read the data in the raw bucket and write into the currated bucket"
  policy = jsonencode(
    {
      Version = "2012-10-17"
      Statement = [
        {
          Effect = "Allow"
          Action = [
            "s3:GetObject",
            "s3:ListBucket",
            "s3:GetBucketLocation",
          ]
          Resource = [
            aws_s3_bucket.bank_ledger_lakehouse_raw.arn,
            "${aws_s3_bucket.bank_ledger_lakehouse_raw.arn}/*"
          ]
        },
        {
          Effect = "Allow"
          Action = [
            "s3:ListBucket",
            "s3:GetBucketLocation",
          ]
          Resource = [aws_s3_bucket.bank_ledger_lakehouse_curated.arn]
        },
        {
          Effect = "Allow"
          Action = [
            "s3:GetObject",
            "s3:PutObject",
            "s3:DeleteObject",
          ]
          Resource = ["${aws_s3_bucket.bank_ledger_lakehouse_curated.arn}/*"]
        }
      ]
    }
  )

}

resource "aws_iam_role_policy_attachment" "bank_ledger_lakehouse_emr_s3_access" {
  role       = aws_iam_role.bank_ledger_lakehouse_emr_execution.name
  policy_arn = aws_iam_policy.bank_ledger_lakehouse_emr_s3_access.arn
}


#cloud watching for emr loggs
resource "aws_iam_policy" "bank_ledger_lakehouse_emr_s3_logging" {
  name        = "bank-ledger-lakehouse-emr-s3-logging-policy"
  description = "IAM policy for EMR Serverless to write logs to CloudWatch"
  policy = jsonencode(
    {
      Version = "2012-10-17"
      Statement = [
        {
          Effect = "Allow"
          Action = [
            "logs:CreateLogGroup",
            "logs:CreateLogStream",
            "logs:PutLogEvents",
            "logs:DescribeLogStreams",
            "logs:DescribeLogGroups",
          ]
          Resource = "arn:aws:logs:*:${data.aws_caller_identity.current.account_id}:log-group:/aws/emr-serverless/*"
        }
      ]
    }
  )
}

resource "aws_iam_role_policy_attachment" "bank_ledger_lakehouse_emr_s3_logging" {
  role       = aws_iam_role.bank_ledger_lakehouse_emr_execution.name
  policy_arn = aws_iam_policy.bank_ledger_lakehouse_emr_s3_logging.arn
}

# ECR pull access — required for EMR Serverless to retrieve the runtime
resource "aws_iam_policy" "bank_ledger_lakehouse_emr_ecr_pull" {
  name        = "bank-ledger-lakehouse-emr-ecr-pull-policy"
  description = "IAM policy allowing EMR Serverless execution role to pull the runtime image from ECR"
  policy = jsonencode(
    {
      Version = "2012-10-17"
      Statement = [
        {
          Effect   = "Allow"
          Action   = "ecr:GetAuthorizationToken"
          Resource = "*"
        },
        {
          Effect = "Allow"
          Action = [
            "ecr:BatchGetImage",
            "ecr:GetDownloadUrlForLayer",
            "ecr:BatchCheckLayerAvailability"
          ]
          Resource = "arn:aws:ecr:*:${data.aws_caller_identity.current.account_id}:repository/${var.ecr_repository_name}"
        }
      ]
    }
  )
}

#Glue Catalog access for the iceberg catalog
resource "aws_iam_policy" "bank_ledger_lakehouse_emr_glue_access" {
  name = "bank-ledger-lakehouse-emr-glue-access-policy"
  policy = jsonencode(
    {
      Version = "2012-10-17"
      Statement = [
        {
          Effect = "Allow"
          Action = [
            "glue:GetDatabase",
            "glue:GetDatabases",
          ]
          Resource = concat([
            "arn:aws:glue:*:${data.aws_caller_identity.current.account_id}:catalog",
            "arn:aws:glue:*:${data.aws_caller_identity.current.account_id}:database/${var.glue_database_name}",
          ], [for name in var.glue_database_names : "arn:aws:glue:*:${data.aws_caller_identity.current.account_id}:database/${name}"])
        },
        {
          Effect = "Allow"
          Action = [
            "glue:CreateTable",
            "glue:DeleteTable",
            "glue:GetTable",
            "glue:GetTables",
            "glue:UpdateTable"
          ]
          Resource = concat([
            "arn:aws:glue:*:${data.aws_caller_identity.current.account_id}:catalog",
            "arn:aws:glue:*:${data.aws_caller_identity.current.account_id}:database/${var.glue_database_name}",
            "arn:aws:glue:*:${data.aws_caller_identity.current.account_id}:table/${var.glue_database_name}/*",
          ], [for name in var.glue_database_names : "arn:aws:glue:*:${data.aws_caller_identity.current.account_id}:database/${name}"], [for name in var.glue_database_names : "arn:aws:glue:*:${data.aws_caller_identity.current.account_id}:table/${name}/*"])
        }
      ]
    }
  )
}


resource "aws_iam_role_policy_attachment" "bank_ledger_lakehouse_emr_glue_access" {
  role       = aws_iam_role.bank_ledger_lakehouse_emr_execution.name
  policy_arn = aws_iam_policy.bank_ledger_lakehouse_emr_glue_access.arn
}
resource "aws_iam_role_policy_attachment" "bank_ledger_lakehouse_emr_ecr_pull" {
  role       = aws_iam_role.bank_ledger_lakehouse_emr_execution.name
  policy_arn = aws_iam_policy.bank_ledger_lakehouse_emr_ecr_pull.arn
}
