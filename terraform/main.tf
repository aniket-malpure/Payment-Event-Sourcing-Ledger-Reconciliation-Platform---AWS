###############################################################################
# Payment Event Sourcing & Ledger Reconciliation Platform — Root Terraform
###############################################################################
# Wires together all modules: MSK, EventBridge, S3, Glue, Redshift,
# Step Functions, and Lambda. Each module is independently versioned.
###############################################################################

terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  backend "s3" {
    # Configure via -backend-config or workspace
    bucket         = "payment-platform-terraform-state"
    key            = "payment-event-sourcing/terraform.tfstate"
    region         = "us-east-1"
    encrypt        = true
    dynamodb_table = "terraform-state-lock"
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "payment-event-sourcing-platform"
      Environment = var.environment
      ManagedBy   = "terraform"
      Owner       = "data-engineering"
      CostCenter  = "payment-platform"
    }
  }
}

###############################################################################
# Data sources
###############################################################################

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
  region     = data.aws_region.current.name
  name_prefix = "payment-${var.environment}"
}

###############################################################################
# S3 — Raw + Transformed Data Lake
###############################################################################

module "s3" {
  source = "./modules/s3"

  environment  = var.environment
  name_prefix  = local.name_prefix
  kms_key_arn  = aws_kms_key.platform.arn
}

###############################################################################
# KMS key for encryption at rest
###############################################################################

resource "aws_kms_key" "platform" {
  description             = "Payment Platform encryption key — ${var.environment}"
  deletion_window_in_days = 30
  enable_key_rotation     = true

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "Enable IAM User Permissions"
        Effect = "Allow"
        Principal = { AWS = "arn:aws:iam::${local.account_id}:root" }
        Action   = "kms:*"
        Resource = "*"
      }
    ]
  })
}

resource "aws_kms_alias" "platform" {
  name          = "alias/payment-platform-${var.environment}"
  target_key_id = aws_kms_key.platform.key_id
}

###############################################################################
# MSK Cluster (Kafka)
###############################################################################

module "msk" {
  source = "./modules/msk"

  environment         = var.environment
  name_prefix         = local.name_prefix
  vpc_id              = var.vpc_id
  subnet_ids          = var.private_subnet_ids
  kms_key_arn         = aws_kms_key.platform.arn
  kafka_version       = var.kafka_version
  broker_instance_type = var.msk_broker_instance_type
  broker_count        = var.msk_broker_count
}

###############################################################################
# EventBridge — Payment event routing rules
###############################################################################

module "eventbridge" {
  source = "./modules/eventbridge"

  environment         = var.environment
  name_prefix         = local.name_prefix
  msk_cluster_arn     = module.msk.cluster_arn
  payment_topic_arn   = module.msk.payment_topic_arn
  alert_sns_topic_arn = aws_sns_topic.ops_alerts.arn
}

###############################################################################
# Glue — Schema Registry, ETL Jobs, Crawlers
###############################################################################

module "glue" {
  source = "./modules/glue"

  environment          = var.environment
  name_prefix          = local.name_prefix
  s3_raw_bucket        = module.s3.raw_bucket_name
  s3_transformed_bucket = module.s3.transformed_bucket_name
  s3_scripts_bucket    = module.s3.scripts_bucket_name
  s3_checkpoint_bucket = module.s3.checkpoint_bucket_name
  msk_bootstrap_servers = module.msk.bootstrap_brokers_sasl_iam
  kms_key_arn          = aws_kms_key.platform.arn
  glue_role_arn        = aws_iam_role.glue_execution.arn
  schema_registry_name = "${local.name_prefix}-registry"
}

###############################################################################
# Redshift — OLAP data warehouse
###############################################################################

module "redshift" {
  source = "./modules/redshift"

  environment     = var.environment
  name_prefix     = local.name_prefix
  vpc_id          = var.vpc_id
  subnet_ids      = var.private_subnet_ids
  kms_key_arn     = aws_kms_key.platform.arn
  node_type       = var.redshift_node_type
  node_count      = var.redshift_node_count
  s3_log_bucket   = module.s3.logs_bucket_name
  glue_role_arn   = aws_iam_role.glue_execution.arn
}

###############################################################################
# Lambda functions
###############################################################################

module "lambda" {
  source = "./modules/lambda"

  environment           = var.environment
  name_prefix           = local.name_prefix
  s3_lambda_bucket      = module.s3.scripts_bucket_name
  glue_job_name         = module.glue.streaming_job_name
  msk_cluster_arn       = module.msk.cluster_arn
  redshift_cluster_id   = module.redshift.cluster_identifier
  redshift_secret_arn   = module.redshift.admin_secret_arn
  alert_sns_topic_arn   = aws_sns_topic.ops_alerts.arn
  kms_key_arn           = aws_kms_key.platform.arn
  lambda_role_arn       = aws_iam_role.lambda_execution.arn
  datadog_api_key_param = aws_ssm_parameter.datadog_api_key.name
}

###############################################################################
# Step Functions — Pipeline orchestration
###############################################################################

module "step_functions" {
  source = "./modules/step_functions"

  environment                   = var.environment
  name_prefix                   = local.name_prefix
  state_machine_definition_file = "${path.module}/src/step_functions/pipeline_state_machine.json"
  glue_streaming_job_name       = module.glue.streaming_job_name
  glue_reconciliation_job_name  = module.glue.reconciliation_job_name
  validate_params_lambda_arn    = module.lambda.validate_params_arn
  msk_lag_check_lambda_arn      = module.lambda.msk_lag_check_arn
  schema_validation_lambda_arn  = module.lambda.schema_validation_arn
  recon_accuracy_lambda_arn     = module.lambda.recon_accuracy_arn
  redshift_mv_refresh_lambda_arn = module.lambda.redshift_mv_refresh_arn
  dq_gate_lambda_arn            = module.lambda.dq_gate_arn
  metrics_publisher_lambda_arn  = module.lambda.metrics_publisher_arn
  alert_sns_topic_arn           = aws_sns_topic.ops_alerts.arn
  step_functions_role_arn       = aws_iam_role.step_functions_execution.arn
}

###############################################################################
# SNS — Ops alerting
###############################################################################

resource "aws_sns_topic" "ops_alerts" {
  name              = "${local.name_prefix}-ops-alerts"
  kms_master_key_id = aws_kms_key.platform.key_id
}

resource "aws_sns_topic_subscription" "ops_email" {
  count     = var.alert_email != "" ? 1 : 0
  topic_arn = aws_sns_topic.ops_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

###############################################################################
# SSM Parameters
###############################################################################

resource "aws_ssm_parameter" "datadog_api_key" {
  name        = "/payment-platform/${var.environment}/datadog/api-key"
  description = "Datadog API key for payment platform observability"
  type        = "SecureString"
  value       = var.datadog_api_key
  key_id      = aws_kms_key.platform.key_id
}

resource "aws_ssm_parameter" "msk_bootstrap_servers" {
  name  = "/payment-platform/${var.environment}/msk/bootstrap-servers"
  type  = "String"
  value = module.msk.bootstrap_brokers_sasl_iam
}

###############################################################################
# IAM Roles
###############################################################################

resource "aws_iam_role" "glue_execution" {
  name = "${local.name_prefix}-glue-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_custom" {
  name = "${local.name_prefix}-glue-custom-policy"
  role = aws_iam_role.glue_execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"
        ]
        Resource = [
          module.s3.raw_bucket_arn, "${module.s3.raw_bucket_arn}/*",
          module.s3.transformed_bucket_arn, "${module.s3.transformed_bucket_arn}/*",
          module.s3.checkpoint_bucket_arn, "${module.s3.checkpoint_bucket_arn}/*",
          module.s3.scripts_bucket_arn, "${module.s3.scripts_bucket_arn}/*",
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["kafka:GetBootstrapBrokers", "kafka:DescribeCluster"]
        Resource = [module.msk.cluster_arn]
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = [aws_kms_key.platform.arn]
      },
      {
        Effect   = "Allow"
        Action   = ["glue:GetRegistry", "glue:GetSchema", "glue:GetSchemaVersion"]
        Resource = ["*"]
      },
      {
        Effect   = "Allow"
        Action   = ["redshift-data:ExecuteStatement", "redshift-data:DescribeStatement",
                    "redshift-data:GetStatementResult"]
        Resource = ["*"]
      }
    ]
  })
}

resource "aws_iam_role" "lambda_execution" {
  name = "${local.name_prefix}-lambda-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole"
}

resource "aws_iam_role" "step_functions_execution" {
  name = "${local.name_prefix}-sfn-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "states.amazonaws.com" }
    }]
  })
}

###############################################################################
# CloudWatch Alarms
###############################################################################

resource "aws_cloudwatch_metric_alarm" "pipeline_unhealthy" {
  alarm_name          = "${local.name_prefix}-pipeline-unhealthy"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = 2
  metric_name         = "OverallPipelineHealthy"
  namespace           = "PaymentPlatform"
  period              = 300
  statistic           = "Minimum"
  threshold           = 1
  alarm_description   = "Payment pipeline health check failed for 2 consecutive periods"
  alarm_actions       = [aws_sns_topic.ops_alerts.arn]

  dimensions = {
    Environment = var.environment
  }
}

resource "aws_cloudwatch_metric_alarm" "msk_consumer_lag" {
  alarm_name          = "${local.name_prefix}-msk-consumer-lag-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "ConsumerGroupLag"
  namespace           = "PaymentPlatform/MSK"
  period              = 60
  statistic           = "Maximum"
  threshold           = var.msk_lag_alert_threshold
  alarm_description   = "MSK consumer lag exceeds ${var.msk_lag_alert_threshold} messages"
  alarm_actions       = [aws_sns_topic.ops_alerts.arn]

  dimensions = {
    Environment   = var.environment
    ConsumerGroup = "ledger-processor-cg"
    Topic         = "payment.events.raw"
  }
}

resource "aws_cloudwatch_metric_alarm" "dlq_depth" {
  alarm_name          = "${local.name_prefix}-dlq-depth-critical"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "MessageDepth"
  namespace           = "PaymentPlatform/DLQ"
  period              = 60
  statistic           = "Maximum"
  threshold           = 1000
  alarm_description   = "DLQ depth exceeds 1000 messages — schema or validation failures"
  alarm_actions       = [aws_sns_topic.ops_alerts.arn]

  dimensions = {
    Environment = var.environment
  }
}

###############################################################################
# EventBridge Scheduler — Daily reconciliation trigger
###############################################################################

resource "aws_scheduler_schedule" "daily_reconciliation" {
  name       = "${local.name_prefix}-daily-reconciliation"
  group_name = "default"

  flexible_time_window {
    mode = "OFF"
  }

  schedule_expression = "cron(0 6 * * ? *)"  # 6 AM UTC daily

  target {
    arn      = module.step_functions.state_machine_arn
    role_arn = aws_iam_role.scheduler_execution.arn

    input = jsonencode({
      reconciliation_date = "yesterday"
      environment         = var.environment
      s3_bucket           = module.s3.transformed_bucket_name
    })
  }
}

resource "aws_iam_role" "scheduler_execution" {
  name = "${local.name_prefix}-scheduler-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "scheduler_sfn" {
  name = "${local.name_prefix}-scheduler-sfn-policy"
  role = aws_iam_role.scheduler_execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "states:StartExecution"
      Resource = module.step_functions.state_machine_arn
    }]
  })
}
