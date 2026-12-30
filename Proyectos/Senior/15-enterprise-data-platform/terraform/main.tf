terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
  }
}

provider "aws" {
  region = var.cloud_region
}

resource "aws_kms_key" "platform_lakehouse" {
  description             = "KMS CMK para Plataforma de Datos Empresarial (${var.environment})"
  deletion_window_in_days = 30
  enable_key_rotation     = true
  tags                    = var.common_tags
}

resource "aws_s3_bucket" "lakehouse" {
  bucket = "${var.bucket_prefix}-${var.environment}"
  tags   = var.common_tags
}

resource "aws_s3_bucket_public_access_block" "lakehouse" {
  bucket                  = aws_s3_bucket.lakehouse.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.platform_lakehouse.arn
    }
    bucket_key_enabled = true
  }
}

data "aws_iam_policy_document" "enforce_tls" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    principals {
      type        = "AWS"
      identifiers = [var.platform_role_arn]
    }
    resources = [
      aws_s3_bucket.lakehouse.arn,
      "${aws_s3_bucket.lakehouse.arn}/*",
    ]
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "enforce_tls" {
  bucket = aws_s3_bucket.lakehouse.id
  policy = data.aws_iam_policy_document.enforce_tls.json
}

data "aws_iam_policy_document" "lakehouse_least_privilege" {
  statement {
    sid    = "MedallionReadWrite"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:ListBucket",
    ]
    resources = [
      aws_s3_bucket.lakehouse.arn,
      "${aws_s3_bucket.lakehouse.arn}/bronze/*",
      "${aws_s3_bucket.lakehouse.arn}/silver/*",
      "${aws_s3_bucket.lakehouse.arn}/gold/*",
    ]
  }
}

resource "aws_iam_policy" "lakehouse_least_privilege" {
  name        = "enterprise-platform-lakehouse-${var.environment}"
  description = "Acceso mínimo privilegiado Medallion Bronze/Silver/Gold"
  policy      = data.aws_iam_policy_document.lakehouse_least_privilege.json
}
