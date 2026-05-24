###############################################################################
# Payment Event Sourcing Platform — Terraform Outputs
###############################################################################

output "msk_bootstrap_servers" {
  description = "MSK SASL/IAM bootstrap servers for producer/consumer configuration"
  value       = module.msk.bootstrap_brokers_sasl_iam
  sensitive   = true
}

output "msk_cluster_arn" {
  description = "ARN of the MSK cluster"
  value       = module.msk.cluster_arn
}

output "glue_schema_registry_arn" {
  description = "ARN of the Glue Schema Registry"
  value       = module.glue.schema_registry_arn
}

output "glue_streaming_job_name" {
  description = "Name of the Glue Streaming ETL job"
  value       = module.glue.streaming_job_name
}

output "glue_reconciliation_job_name" {
  description = "Name of the daily reconciliation Glue batch job"
  value       = module.glue.reconciliation_job_name
}

output "redshift_endpoint" {
  description = "Redshift cluster endpoint for BI tool connections"
  value       = module.redshift.endpoint
  sensitive   = true
}

output "redshift_cluster_identifier" {
  description = "Redshift cluster identifier"
  value       = module.redshift.cluster_identifier
}

output "s3_raw_bucket" {
  description = "S3 bucket name for raw Avro payment events"
  value       = module.s3.raw_bucket_name
}

output "s3_transformed_bucket" {
  description = "S3 bucket name for transformed Parquet ledger entries"
  value       = module.s3.transformed_bucket_name
}

output "step_functions_arn" {
  description = "ARN of the Step Functions state machine for pipeline orchestration"
  value       = module.step_functions.state_machine_arn
}

output "ops_alerts_topic_arn" {
  description = "SNS topic ARN for ops alerts (pipeline failures, DQ issues)"
  value       = aws_sns_topic.ops_alerts.arn
}

output "kms_key_arn" {
  description = "KMS key ARN used for encryption across all platform resources"
  value       = aws_kms_key.platform.arn
}

output "pipeline_health_dashboard_url" {
  description = "CloudWatch dashboard URL for pipeline health monitoring"
  value       = "https://${var.aws_region}.console.aws.amazon.com/cloudwatch/home?region=${var.aws_region}#dashboards:name=payment-platform-${var.environment}"
}
