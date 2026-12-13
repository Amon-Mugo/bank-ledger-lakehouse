variable "github_oidc_sub_prefix" {
  description = "this allows the ci role to access the github repo"
  type        = string
  default     = "repo:Amon-Mugo@205969589/bank-ledger-lakehouse@1462817133"
}

data "aws_iam_openid_connect_provider" "github_actions" {
  url = "https://token.actions.githubusercontent.com"
}

data "aws_iam_policy_document" "ci_plan_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [data.aws_iam_openid_connect_provider.github_actions.arn]

    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]

    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values = [
        "${var.github_oidc_sub_prefix}:ref:refs/heads/main",
        "${var.github_oidc_sub_prefix}:pull_request",
      ]
    }
  }
}

resource "aws_iam_role" "ci_plan_role" {
  name                 = "bank-ledger-lakehouse-ci-plan-role"
  assume_role_policy   = data.aws_iam_policy_document.ci_plan_trust.json
  max_session_duration = 3600
  tags = {
    Project   = var.project_name
    ManagedBy = "terraform"
    Purpose   = "ci-plan-terraform-plan-readonly"
  }
}

data "aws_iam_policy_document" "ci_plan_permission" {
  statement {
    sid    = "AllowStateRead"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:ListBucket",
    ]
    resources = [
      "arn:aws:s3:::${var.tfstate_bucket_name}",
      "arn:aws:s3:::${var.tfstate_bucket_name}/*",
    ]
  }
  statement {
    sid    = "AllowStateLockFile"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:DeleteObject",
    ]
    resources = [
      "arn:aws:s3:::${var.tfstate_bucket_name}/bank-ledger-lakehouse/terraform.tfstate.tflock",
    ]

  }
}

resource "aws_iam_role_policy" "ci_plan_permission" {
  name   = "ci-plan-state-access"
  role   = aws_iam_role.ci_plan_role.id
  policy = data.aws_iam_policy_document.ci_plan_permission.json

}

resource "aws_iam_role_policy_attachment" "ci_plan_readonly" {
  role       = aws_iam_role.ci_plan_role.name
  policy_arn = "arn:aws:iam::aws:policy/ReadOnlyAccess"
}

output "ci_plan_role_arn" {
  description = "ARN to set as AWS_CI_ROLE_ARN Github Actions secrets"
  value       = aws_iam_role.ci_plan_role.arn
}