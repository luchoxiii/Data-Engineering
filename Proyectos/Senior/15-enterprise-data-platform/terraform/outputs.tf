output "lakehouse_bucket_arn" {
  description = "ARN del bucket Medallion cifrado con KMS"
  value       = aws_s3_bucket.lakehouse.arn
}

output "kms_key_arn" {
  description = "ARN de la clave KMS con rotación anual"
  value       = aws_kms_key.platform_lakehouse.arn
}

output "least_privilege_policy_arn" {
  description = "ARN de la política IAM mínimo privilegio"
  value       = aws_iam_policy.lakehouse_least_privilege.arn
}
