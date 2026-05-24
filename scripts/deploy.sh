#!/usr/bin/env bash
# deploy.sh — Upload Glue scripts, Lambda packages, and Avro schemas to AWS
# Usage: ./scripts/deploy.sh [environment] [component]
# Components: all | glue | lambda | schemas

set -euo pipefail

ENVIRONMENT=${1:-dev}
COMPONENT=${2:-all}
AWS_REGION=${AWS_REGION:-us-east-1}

# Fetch bucket names from Terraform outputs or SSM
SCRIPTS_BUCKET=$(aws ssm get-parameter \
  --name "/payment-platform/${ENVIRONMENT}/s3/scripts-bucket" \
  --query "Parameter.Value" --output text 2>/dev/null || echo "payment-${ENVIRONMENT}-scripts")

SCHEMA_REGISTRY=$(aws ssm get-parameter \
  --name "/payment-platform/${ENVIRONMENT}/glue/schema-registry-name" \
  --query "Parameter.Value" --output text 2>/dev/null || echo "payment-${ENVIRONMENT}-registry")

echo "======================================================"
echo " Payment Event Sourcing Platform — Deploy"
echo " Environment : ${ENVIRONMENT}"
echo " Component   : ${COMPONENT}"
echo " Region      : ${AWS_REGION}"
echo " Scripts S3  : s3://${SCRIPTS_BUCKET}"
echo "======================================================"

deploy_glue() {
  echo ""
  echo "▶ Deploying Glue ETL scripts..."
  aws s3 sync src/spark/ \
    "s3://${SCRIPTS_BUCKET}/spark-scripts/" \
    --delete \
    --exclude "*.pyc" \
    --exclude "__pycache__/*"
  aws s3 sync src/glue_jobs/ \
    "s3://${SCRIPTS_BUCKET}/glue-scripts/" \
    --delete \
    --exclude "*.pyc"
  echo "  ✓ Glue scripts uploaded"
}

deploy_lambda() {
  echo ""
  echo "▶ Packaging and deploying Lambda functions..."

  for handler_dir in src/lambda/*/; do
    function_name=$(basename "${handler_dir}")
    zip_file="/tmp/lambda-${function_name}.zip"

    echo "  Packaging lambda: ${function_name}"
    (cd "${handler_dir}" && zip -r "${zip_file}" . -x "*.pyc" -x "__pycache__/*")

    # Upload to S3
    aws s3 cp "${zip_file}" \
      "s3://${SCRIPTS_BUCKET}/lambda/${function_name}.zip"

    # Update Lambda function code
    LAMBDA_FUNCTION_NAME="payment-${ENVIRONMENT}-${function_name}"
    if aws lambda get-function --function-name "${LAMBDA_FUNCTION_NAME}" \
       --region "${AWS_REGION}" > /dev/null 2>&1; then
      aws lambda update-function-code \
        --function-name "${LAMBDA_FUNCTION_NAME}" \
        --s3-bucket "${SCRIPTS_BUCKET}" \
        --s3-key "lambda/${function_name}.zip" \
        --region "${AWS_REGION}"
      echo "  ✓ Lambda updated: ${LAMBDA_FUNCTION_NAME}"
    else
      echo "  ⚠ Lambda not found (will be created by Terraform): ${LAMBDA_FUNCTION_NAME}"
    fi

    rm -f "${zip_file}"
  done
}

deploy_schemas() {
  echo ""
  echo "▶ Registering Avro schemas with Glue Schema Registry..."

  for schema_file in schemas/*.avsc; do
    schema_name=$(basename "${schema_file}" .avsc | tr '_' '-')
    schema_content=$(cat "${schema_file}")

    echo "  Registering schema: ${schema_name}"

    # Try to create; if exists, register new version
    if ! aws glue create-schema \
        --registry-id "RegistryName=${SCHEMA_REGISTRY}" \
        --schema-name "${schema_name}" \
        --data-format AVRO \
        --compatibility BACKWARD \
        --schema-definition "${schema_content}" \
        --region "${AWS_REGION}" > /dev/null 2>&1; then

      echo "    Schema exists — registering new version..."
      aws glue register-schema-version \
        --schema-id "SchemaName=${schema_name},RegistryName=${SCHEMA_REGISTRY}" \
        --schema-definition "${schema_content}" \
        --region "${AWS_REGION}"
    fi

    echo "  ✓ Schema registered: ${schema_name}"
  done
}

case "${COMPONENT}" in
  all)
    deploy_glue
    deploy_lambda
    deploy_schemas
    ;;
  glue)
    deploy_glue
    ;;
  lambda)
    deploy_lambda
    ;;
  schemas)
    deploy_schemas
    ;;
  *)
    echo "Unknown component: ${COMPONENT}"
    echo "Usage: ./scripts/deploy.sh [environment] [all|glue|lambda|schemas]"
    exit 1
    ;;
esac

echo ""
echo "======================================================"
echo " ✅ Deployment complete!"
echo "======================================================"
