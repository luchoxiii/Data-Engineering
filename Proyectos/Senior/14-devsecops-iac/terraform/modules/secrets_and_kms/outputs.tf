output "kms_key_arn" {
  value = aws_kms_key.platform.arn
}

output "secret_arn" {
  value = aws_secretsmanager_secret.pipeline_runtime.arn
}

output "secret_reader_policy_arn" {
  value = aws_iam_policy.pipeline_secret_reader.arn
}
