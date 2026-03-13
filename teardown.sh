#!/bin/bash

# PECOS Pipeline AWS Teardown Script
# This script cleans up all AWS resources created by the bootstrap script

set -e

# ----------------------------
# Configuration
# ----------------------------
REGION="us-east-1"
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
BUCKET="durrell-backend-bucket-terraform"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "🗑️  Starting PECOS Pipeline Teardown"
echo "Account: $ACCOUNT_ID"
echo "Bucket: $BUCKET"
echo "Region: $REGION"
echo ""

# ----------------------------
# Confirmation
# ----------------------------
echo "⚠️  WARNING: This will permanently delete all pipeline resources!"
echo "   - Step Functions state machine"
echo "   - AWS Glue ETL jobs"
echo "   - SNS topic and subscriptions"
echo "   - S3 bucket and all contents"
echo "   - IAM role"
echo ""
read -p "Are you sure you want to continue? (type 'yes' to confirm): " CONFIRM
if [ "$CONFIRM" != "yes" ]; then
  echo "Teardown cancelled."
  exit 0
fi
echo ""

# ----------------------------
# Step 1: Delete Step Functions State Machine
# ----------------------------
echo "⚙️  Step 1: Deleting Step Functions state machine..."

STATE_MACHINE_ARN="arn:aws:states:$REGION:$ACCOUNT_ID:stateMachine:PECOS-Extraction-Pipeline"
if aws stepfunctions describe-state-machine --state-machine-arn "$STATE_MACHINE_ARN" 2>/dev/null; then
  aws stepfunctions delete-state-machine --state-machine-arn "$STATE_MACHINE_ARN"
  echo "  ✅ Deleted state machine PECOS-Extraction-Pipeline"
else
  echo "  ℹ️ State machine does not exist"
fi
echo ""

# ----------------------------
# Step 2: Delete Glue Jobs
# ----------------------------
echo "🔧 Step 2: Deleting AWS Glue ETL jobs..."

GLUE_JOBS=(
  "PECOS-Clinicians-ETL"
  "PECOS-Practices-ETL"
  "PECOS-CanonicalProviders-ETL"
  "PECOS-DetailTables-ETL"
)

for job in "${GLUE_JOBS[@]}"; do
  if aws glue get-job --job-name "$job" 2>/dev/null; then
    aws glue delete-job --job-name "$job"
    echo "  ✅ Deleted Glue job $job"
  else
    echo "  ℹ️ Glue job $job does not exist"
  fi
done
echo ""

# ----------------------------
# Step 3: Delete SNS Topic
# ----------------------------
echo "📢 Step 3: Deleting SNS topic..."

TOPIC_ARN=$(aws sns list-topics --query "Topics[?ends_with(TopicArn, ':pecos-pipeline-notifications')].TopicArn" --output text)
if [ -n "$TOPIC_ARN" ]; then
  # Delete subscriptions first
  SUBSCRIPTIONS=$(aws sns list-subscriptions-by-topic --topic-arn "$TOPIC_ARN" --query "Subscriptions[].SubscriptionArn" --output text)
  for sub in $SUBSCRIPTIONS; do
    if [ "$sub" != "None" ]; then
      aws sns unsubscribe --subscription-arn "$sub"
      echo "  ✅ Unsubscribed $sub"
    fi
  done
  
  aws sns delete-topic --topic-arn "$TOPIC_ARN"
  echo "  ✅ Deleted SNS topic pecos-pipeline-notifications"
else
  echo "  ℹ️ SNS topic does not exist"
fi
echo ""

# ----------------------------
# Step 4: Empty and Delete S3 Bucket
# ----------------------------
echo "🪣 Step 4: Emptying and deleting S3 bucket..."

if aws s3 ls "s3://$BUCKET" 2>/dev/null; then
  echo "  🗑️  Emptying bucket $BUCKET..."
  aws s3 rm "s3://$BUCKET" --recursive
  aws s3 rb "s3://$BUCKET"
  echo "  ✅ Deleted bucket $BUCKET"
else
  echo "  ℹ️ Bucket $BUCKET does not exist"
fi
echo ""

## ----------------------------
# Step 5: Delete IAM Role
# ----------------------------
echo "📋 Step 5: Deleting IAM role..."

ROLE_NAMES=("PECOSStepFunctionsRole" "PECOSGlueRole")

if aws iam get-role --role-name "$ROLE_NAME" 2>/dev/null; then
  echo "  🔹 Removing inline policies..."
  INLINE_POLICIES=$(aws iam list-role-policies --role-name "$ROLE_NAME" --query "PolicyNames[]" --output text)
  for policy in $INLINE_POLICIES; do
    aws iam delete-role-policy --role-name "$ROLE_NAME" --policy-name "$policy"
    echo "    ✅ Deleted inline policy $policy"
  done

  echo "  🔹 Detaching managed policies..."
  ATTACHED_POLICIES=$(aws iam list-attached-role-policies --role-name "$ROLE_NAME" --query "AttachedPolicies[].PolicyArn" --output text)
  for policy in $ATTACHED_POLICIES; do
    aws iam detach-role-policy --role-name "$ROLE_NAME" --policy-arn "$policy"
    echo "    ✅ Detached managed policy $policy"
  done

  echo "  🔹 Deleting IAM role..."
  aws iam delete-role --role-name "$ROLE_NAME"
  echo "  ✅ Deleted IAM role $ROLE_NAME"
else
  echo "  ℹ️ IAM role does not exist"
fi
echo ""

# ----------------------------
# Summary
# ----------------------------
echo "🎉 Teardown Complete!"
echo ""
echo "✅ All PECOS Pipeline resources have been deleted."
echo ""
echo "📝 Note: If you had any running executions, they may continue until completion."
echo "   You can check and stop them manually in the AWS console if needed."
