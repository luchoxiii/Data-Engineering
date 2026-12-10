# Módulo AWS Lakehouse: S3 cifrado con KMS, bloqueo público total, lifecycle FinOps y rol IAM least-privilege.

variable "environment" { type = string }
variable "bucket_name" { type = string }

resource "aws_kms_key" "lakehouse" {
  description             = "KMS key para cifrado SSE-KMS del Lakehouse AWS (${var.environment})"
  deletion_window_in_days = 30
  enable_key_rotation     = true
}

resource "aws_s3_bucket" "lakehouse" {
  bucket = var.bucket_name
  tags = {
    Environment = var.environment
    Platform    = "multicloud-lakehouse"
    ManagedBy   = "terraform"
  }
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
      kms_master_key_id = aws_kms_key.lakehouse.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "finops" {
  bucket = aws_s3_bucket.lakehouse.id
  rule {
    id     = "bronze-cold-tier"
    status = "Enabled"
    filter { prefix = "bronze/" }
    transition {
      days          = 90
      storage_class = "GLACIER_IR"
    }
  }
}

resource "aws_iam_role" "lakehouse_compute" {
  name = "role-lakehouse-compute-${var.environment}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_s3_bucket_policy" "enforce_tls" {
  bucket = aws_s3_bucket.lakehouse.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.lakehouse.arn, "${aws_s3_bucket.lakehouse.arn}/*"]
      Condition = {
        Bool = {
          "aws:SecureTransport" = "false"
        }
      }
    }]
  })
}

resource "aws_iam_role_policy" "lakehouse_least_privilege" {
  name = "policy-s3-kms-lakehouse-scoped"
  role = aws_iam_role.lakehouse_compute.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ScopedS3LakehouseAccess"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
        Resource = [aws_s3_bucket.lakehouse.arn, "${aws_s3_bucket.lakehouse.arn}/*"]
      },
      {
        Sid    = "ScopedKmsLakehouseCrypto"
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:Encrypt",
          "kms:ReEncrypt*",
          "kms:GenerateDataKey*",
          "kms:DescribeKey"
        ]
        Resource = [aws_kms_key.lakehouse.arn]
      }
    ]
  })
}

output "bucket_arn" { value = aws_s3_bucket.lakehouse.arn }
output "kms_key_arn" { value = aws_kms_key.lakehouse.arn }
output "lakehouse_role_arn" { value = aws_iam_role.lakehouse_compute.arn }
