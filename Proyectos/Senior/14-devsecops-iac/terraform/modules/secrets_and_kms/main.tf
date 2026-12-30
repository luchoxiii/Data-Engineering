terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
  }
}

resource "aws_kms_key" "platform" {
  description             = "KMS Key CMK para plataforma de datos (${var.environment})"
  deletion_window_in_days = var.environment == "prod" ? 30 : 7
  enable_key_rotation     = true

  tags = {
    Environment = var.environment
    Owner       = "data-platform-secops"
    ManagedBy   = "terraform"
  }
}

resource "aws_secretsmanager_secret" "pipeline_runtime" {
  name                    = "${var.project_prefix}/${var.environment}/pipeline-runtime"
  kms_key_id              = aws_kms_key.platform.arn
  recovery_window_in_days = var.environment == "prod" ? 30 : 7

  tags = {
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

data "aws_iam_policy_document" "least_privilege_secret_read" {
  statement {
    sid       = "ReadScopedRuntimeSecret"
    effect    = "Allow"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = [aws_secretsmanager_secret.pipeline_runtime.arn]
  }
  statement {
    sid       = "DecryptScopedKmsKey"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
    resources = [aws_kms_key.platform.arn]
  }
}

resource "aws_iam_policy" "pipeline_secret_reader" {
  name   = "${var.project_prefix}-${var.environment}-secret-reader"
  policy = data.aws_iam_policy_document.least_privilege_secret_read.json
}
