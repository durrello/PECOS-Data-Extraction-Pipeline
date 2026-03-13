#!/bin/bash
# ─────────────────────────────────────────────────────────────
# PECOS Pipeline — AWS Bootstrap Script  v1.1.0
#
# This script bootstraps the AWS infrastructure for the PECOS data pipeline.
# It performs the following steps:
# 1. Creates necessary IAM roles and policies for Step Functions and Glue.
# 2. Verifies the S3 bucket exists (creates it if not).
# 3. Uploads Spark job scripts, config, and input data to S3.
# 4. Creates or updates AWS Glue ETL jobs.
# 5. Sets up an SNS topic for pipeline notifications.
# 6. Deploys the Step Functions state machine.
# 7. Starts an execution of the pipeline with a sample input.
#
# Usage:
#   ./bootstrap.sh [environment] [notification_email]
#   - environment: (optional) pipeline environment name (default: "dev")
#   - notification_email: (optional) email to receive SNS notifications (default: "durrell.gemuh.a@gmail.com")
# Example:
#   ./bootstrap.sh prod durrell.gemuh.a@gmail.com
#
# Notes:
# - Ensure you have AWS CLI v2 installed and configured with appropriate permissions.
# - The script is idempotent and can be safely re-run to update resources.
# Author: Durrell Gemuh A.
#
# ─────────────────────────────────────────────────────────────

set -euo pipefail

# ── Configuration ─────────────────────────────────────────────
REGION="us-east-1"
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
BUCKET="durrell-backend-bucket-terraform"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PIPELINE_ENV="${1:-dev}"
EMAIL="${2:-durrell.gemuh.a@gmail.com}"

# Derived ARNs
ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/PECOSStepFunctionsRole"
SNS_TOPIC_ARN="arn:aws:sns:${REGION}:${ACCOUNT_ID}:pecos-pipeline-notifications"
STATE_MACHINE_ARN="arn:aws:states:${REGION}:${ACCOUNT_ID}:stateMachine:PECOS-Extraction-Pipeline"

echo "╔══════════════════════════════════════════════════════╗"
echo "║      PECOS Pipeline Bootstrap  v1.1.0               ║"
echo "╚══════════════════════════════════════════════════════╝"
echo "  Account:     $ACCOUNT_ID"
echo "  Bucket:      $BUCKET"
echo "  Region:      $REGION"
echo "  Environment: $PIPELINE_ENV"
echo "  Email:       $EMAIL"
echo ""

# ── Step 1: IAM Roles ─────────────────────────────────────────
echo "▶  Step 1: Creating IAM roles..."

# Step Functions execution role
aws iam create-role \
  --role-name PECOSStepFunctionsRole \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "states.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }' 2>/dev/null || echo "  ℹ️  PECOSStepFunctionsRole already exists"

# FIX (Bug #2): scoped policy — only the pipeline bucket and SNS topic
aws iam put-role-policy \
  --role-name PECOSStepFunctionsRole \
  --policy-name PECOSStepFunctionsPolicy \
  --policy-document "{
    \"Version\": \"2012-10-17\",
    \"Statement\": [
      {
        \"Effect\": \"Allow\",
        \"Action\": [\"glue:StartJobRun\", \"glue:GetJobRun\", \"glue:GetJobRuns\", \"glue:BatchStopJobRun\"],
        \"Resource\": \"arn:aws:glue:${REGION}:${ACCOUNT_ID}:job/PECOS-*\"
      },
      {
        \"Effect\": \"Allow\",
        \"Action\": [\"sns:Publish\"],
        \"Resource\": \"${SNS_TOPIC_ARN}\"
      },
      {
        \"Effect\": \"Allow\",
        \"Action\": [\"logs:CreateLogDelivery\", \"logs:GetLogDelivery\", \"logs:UpdateLogDelivery\",
                     \"logs:DeleteLogDelivery\", \"logs:ListLogDeliveries\", \"logs:PutResourcePolicy\",
                     \"logs:DescribeResourcePolicies\", \"logs:DescribeLogGroups\"],
        \"Resource\": \"*\"
      },
      {
        \"Effect\": \"Allow\",
        \"Action\": [\"xray:PutTraceSegments\", \"xray:PutTelemetryRecords\"],
        \"Resource\": \"*\"
      }
    ]
  }"

# Glue execution role
aws iam create-role \
  --role-name PECOSGlueRole \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "glue.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }' 2>/dev/null || echo "  ℹ️  PECOSGlueRole already exists"

aws iam attach-role-policy \
  --role-name PECOSGlueRole \
  --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole 2>/dev/null || true

# FIX (Bug #2): scoped S3 access — only the pipeline bucket
aws iam put-role-policy \
  --role-name PECOSGlueRole \
  --policy-name PECOSGlueS3Policy \
  --policy-document "{
    \"Version\": \"2012-10-17\",
    \"Statement\": [
      {
        \"Effect\": \"Allow\",
        \"Action\": [\"s3:ListBucket\"],
        \"Resource\": \"arn:aws:s3:::${BUCKET}\"
      },
      {
        \"Effect\": \"Allow\",
        \"Action\": [\"s3:GetObject\"],
        \"Resource\": [
          \"arn:aws:s3:::${BUCKET}/spark_jobs/*\",
          \"arn:aws:s3:::${BUCKET}/config/*\",
          \"arn:aws:s3:::${BUCKET}/data/input/*\"
        ]
      },
      {
        \"Effect\": \"Allow\",
        \"Action\": [
          \"s3:PutObject\",
          \"s3:DeleteObject\",
          \"s3:AbortMultipartUpload\"
        ],
        \"Resource\": [
          \"arn:aws:s3:::${BUCKET}/data/output/*\",
          \"arn:aws:s3:::${BUCKET}/logs/*\"
        ]
      }
    ]
  }"


echo "  ✅ IAM roles ready"
echo ""

# ── Step 2: S3 Bucket ─────────────────────────────────────────
echo "▶  Step 2: Verifying S3 bucket..."

if aws s3 ls "s3://$BUCKET" 2>/dev/null; then
  echo "  ℹ️  Bucket $BUCKET already exists"
else
  if [ "$REGION" = "us-east-1" ]; then
    aws s3 mb "s3://$BUCKET"
  else
    aws s3api create-bucket \
      --bucket "$BUCKET" \
      --region "$REGION" \
      --create-bucket-configuration LocationConstraint="$REGION"
  fi
  echo "  ✅ Created bucket $BUCKET"
fi
echo ""

# ── Step 3: Upload code and data to S3 ───────────────────────
echo "▶  Step 3: Uploading artifacts to S3..."

cd "$PROJECT_DIR"

# Upload spark job scripts (these are what Glue executes)
aws s3 sync spark_jobs/ "s3://$BUCKET/spark_jobs/" \
  --exclude "*.pyc" --exclude "__pycache__/*" --quiet
echo "  ✅ Spark job scripts uploaded"

# Upload config — Glue jobs download this from S3 at runtime
aws s3 cp config/pipeline_config.yaml "s3://$BUCKET/config/pipeline_config.yaml"
echo "  ✅ Config uploaded"

# Upload input data
aws s3 sync data/input/ "s3://$BUCKET/data/input/" --quiet
echo "  ✅ Input data uploaded"

echo "  ✅ All artifacts uploaded"
echo ""

# ── Step 4: Create / Update Glue Jobs ────────────────────────
echo "▶  Step 4: Creating AWS Glue ETL jobs..."

GLUE_ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/PECOSGlueRole"

# Helper: create or update a Glue job
# FIX (Bug #3): execution_id is NOT in default-arguments here.
# It is injected per-run by Step Functions via the ASL Parameters block.
# Only the static config path lives here.
create_or_update_glue_job() {
  local job_name=$1
  local script_file=$2

  local job_args="{
    \"--config\": \"s3://${BUCKET}/config/pipeline_config.yaml\",
    \"--additional-python-modules\": \"pyyaml\",
    \"--enable-continuous-cloudwatch-log\": \"true\",
    \"--enable-metrics\": \"true\",
    \"--TempDir\": \"s3://${BUCKET}/glue-temp/\"
  }"

  if aws glue get-job --job-name "$job_name" 2>/dev/null; then
    aws glue update-job \
      --job-name "$job_name" \
      --job-update "{
        \"Role\": \"${GLUE_ROLE_ARN}\",
        \"Command\": {
          \"Name\": \"glueetl\",
          \"ScriptLocation\": \"s3://${BUCKET}/spark_jobs/${script_file}\",
          \"PythonVersion\": \"3\"
        },
        \"DefaultArguments\": ${job_args},
        \"GlueVersion\": \"4.0\",
        \"NumberOfWorkers\": 2,
        \"WorkerType\": \"G.1X\",
        \"MaxRetries\": 0,
        \"Timeout\": 60
      }" > /dev/null
    echo "  ✅ Updated $job_name"
  else
    aws glue create-job \
      --name "$job_name" \
      --role "$GLUE_ROLE_ARN" \
      --command "{
        \"Name\": \"glueetl\",
        \"ScriptLocation\": \"s3://${BUCKET}/spark_jobs/${script_file}\",
        \"PythonVersion\": \"3\"
      }" \
      --default-arguments "$job_args" \
      --glue-version "4.0" \
      --number-of-workers 2 \
      --worker-type "G.1X" \
      --max-retries 0 \
      --timeout 60 > /dev/null
    echo "  ✅ Created $job_name"
  fi
}

create_or_update_glue_job "PECOS-Clinicians-ETL"          "glue_clinicians.py"
create_or_update_glue_job "PECOS-Practices-ETL"           "glue_practices.py"
create_or_update_glue_job "PECOS-CanonicalProviders-ETL"  "glue_canonical_providers.py"
create_or_update_glue_job "PECOS-DetailTables-ETL"        "glue_detail_tables.py"

echo "  ✅ All Glue jobs ready"
echo ""

# ── Step 5: SNS Topic ─────────────────────────────────────────
echo "▶  Step 5: Setting up SNS notifications..."

TOPIC_ARN=$(aws sns create-topic \
  --name pecos-pipeline-notifications \
  --query TopicArn \
  --output text)

echo "  Topic ARN: $TOPIC_ARN"

SUBSCRIPTION_OUTPUT=$(aws sns subscribe \
  --topic-arn "$TOPIC_ARN" \
  --protocol email \
  --notification-endpoint "$EMAIL" \
  --query SubscriptionArn \
  --output text 2>&1) || true

if echo "$SUBSCRIPTION_OUTPUT" | grep -q "pending"; then
  echo "  ⚠️  Email subscription pending — check $EMAIL and confirm it"
  echo "      Notifications won't fire until you confirm the link in the email."
else
  echo "  ✅ Subscription: $SUBSCRIPTION_OUTPUT"
fi
echo ""

# ── Step 6: Deploy Step Functions state machine ───────────────
echo "▶  Step 6: Deploying Step Functions state machine..."

# Substitute ${REGION} and ${ACCOUNT_ID} placeholders in the ASL
TEMP_ASL=$(mktemp /tmp/pecos_asl_XXXXXX.json)
sed \
  -e "s/\${REGION}/${REGION}/g" \
  -e "s/\${ACCOUNT_ID}/${ACCOUNT_ID}/g" \
  -e "s/\${BUCKET}/${BUCKET}/g" \
  state_machine/pecos_state_machine.asl.json > "$TEMP_ASL"

if aws stepfunctions describe-state-machine \
    --state-machine-arn "$STATE_MACHINE_ARN" >/dev/null 2>&1; then
  aws stepfunctions update-state-machine \
    --state-machine-arn "$STATE_MACHINE_ARN" \
    --definition "file://$TEMP_ASL" \
    --role-arn "$ROLE_ARN" > /dev/null
  echo "  ✅ State machine updated"
else
  aws stepfunctions create-state-machine \
    --name "PECOS-Extraction-Pipeline" \
    --definition "file://$TEMP_ASL" \
    --role-arn "$ROLE_ARN" \
    --type STANDARD > /dev/null
  echo "  ✅ State machine created"
fi

rm -f "$TEMP_ASL"
echo ""

# ── Step 7: Start pipeline execution ─────────────────────────
echo "▶  Step 7: Starting pipeline execution..."

# Build execution input (dynamic — never committed with stale values)
EXECUTION_INPUT=$(cat << JSONEOF
{
  "trigger_source": "bootstrap",
  "run_date": "$(date +%Y-%m-%d)",
  "environment": "${PIPELINE_ENV}",
  "config_s3_uri": "s3://${BUCKET}/config/pipeline_config.yaml",
  "input_s3_prefix": "s3://${BUCKET}/data/input/",
  "output_s3_prefix": "s3://${BUCKET}/data/output/"
}
JSONEOF
)

EXECUTION_ARN=$(aws stepfunctions start-execution \
  --state-machine-arn "$STATE_MACHINE_ARN" \
  --input "$EXECUTION_INPUT" \
  --query executionArn \
  --output text)

echo "  ✅ Execution started!"
echo ""

# ── Summary ───────────────────────────────────────────────────
echo "╔══════════════════════════════════════════════════════╗"
echo "║              Bootstrap Complete! 🎉                  ║"
echo "╚══════════════════════════════════════════════════════╝"
echo ""
echo "  Execution ARN:"
echo "  $EXECUTION_ARN"
echo ""
echo "  Monitor execution:"
echo "  aws stepfunctions describe-execution \\"
echo "    --execution-arn $EXECUTION_ARN"
echo ""
echo "  View output Parquet files after completion:"
echo "  aws s3 ls s3://${BUCKET}/data/output/ --recursive"
echo ""
echo "  CloudWatch Logs (Glue job output):"
echo "  https://console.aws.amazon.com/cloudwatch/home?region=${REGION}#logsV2:log-groups/log-group/%2Faws-glue%2Fjobs%2Foutput"
echo ""
echo "  Step Functions console:"
echo "  https://console.aws.amazon.com/states/home?region=${REGION}#/executions/details/${EXECUTION_ARN}"
echo ""
if echo "$SUBSCRIPTION_OUTPUT" | grep -q "pending"; then
  echo "  ⚠️  REMINDER: Confirm the SNS subscription email at ${EMAIL}"
fi
