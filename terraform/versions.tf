#used to keep local run and github actions on same versions
#s3 backend block added after the first apply

terraform {
  required_version = ">= 1.10"

  backend "s3" {
    bucket       = "tfstate-bank-ledger-amon"
    key          = "bank-ledger-lakehouse/terraform.tfstate"
    region       = "us-east-1"
    encrypt      = true
    use_lockfile = true
  }

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}