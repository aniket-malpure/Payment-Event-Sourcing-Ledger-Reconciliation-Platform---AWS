###############################################################################
# Payment Event Sourcing Platform — Terraform Variables
###############################################################################

variable "aws_region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment: dev | staging | prod"
  type        = string
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod"
  }
}

variable "vpc_id" {
  description = "VPC ID for MSK, Redshift, and Lambda resources"
  type        = string
}

variable "private_subnet_ids" {
  description = "List of private subnet IDs (min 2 AZs for MSK HA)"
  type        = list(string)
  validation {
    condition     = length(var.private_subnet_ids) >= 2
    error_message = "At least 2 private subnets required for MSK multi-AZ deployment"
  }
}

# --- MSK ---

variable "kafka_version" {
  description = "Apache Kafka version for the MSK cluster"
  type        = string
  default     = "3.5.1"
}

variable "msk_broker_instance_type" {
  description = "MSK broker EC2 instance type"
  type        = string
  default     = "kafka.m5.large"
}

variable "msk_broker_count" {
  description = "Number of MSK broker nodes (must be a multiple of the number of AZs)"
  type        = number
  default     = 3

  validation {
    condition     = var.msk_broker_count % 3 == 0
    error_message = "msk_broker_count must be a multiple of 3 for 3-AZ deployment"
  }
}

variable "msk_lag_alert_threshold" {
  description = "MSK consumer group lag threshold before CloudWatch alarm fires"
  type        = number
  default     = 10000
}

# --- Redshift ---

variable "redshift_node_type" {
  description = "Redshift node type"
  type        = string
  default     = "ra3.4xlarge"
}

variable "redshift_node_count" {
  description = "Number of Redshift nodes (1 for dev, 2+ for prod)"
  type        = number
  default     = 2
}

# --- Glue ---

variable "glue_streaming_worker_type" {
  description = "Glue streaming job worker type: G.1X | G.2X | G.4X"
  type        = string
  default     = "G.2X"
}

variable "glue_streaming_max_workers" {
  description = "Maximum number of Glue DPU workers for streaming job"
  type        = number
  default     = 10
}

variable "glue_reconciliation_max_workers" {
  description = "Maximum DPU workers for the daily reconciliation batch job"
  type        = number
  default     = 20
}

# --- Observability ---

variable "datadog_api_key" {
  description = "Datadog API key for custom metric publishing. Stored in SSM SecureString."
  type        = string
  sensitive   = true
  default     = ""
}

variable "alert_email" {
  description = "Email address for SNS ops alert subscriptions. Leave blank to skip."
  type        = string
  default     = ""
}

# --- Tagging ---

variable "cost_center" {
  description = "Cost center tag applied to all resources"
  type        = string
  default     = "payment-platform"
}
