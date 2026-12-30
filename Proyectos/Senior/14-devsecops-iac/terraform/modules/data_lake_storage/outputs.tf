output "bucket_id" {
  value       = aws_s3_bucket.data_lake.id
  description = "Nombre del bucket Data Lake endurecido."
}

output "bucket_arn" {
  value       = aws_s3_bucket.data_lake.arn
  description = "ARN del bucket Data Lake endurecido."
}
