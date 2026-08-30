# PECOS Data Extraction Pipeline

**Enterprise-grade AWS Step Functions + PySpark ETL workflow simulating CMS PECOS healthcare provider data extraction.**

> Portfolio project demonstrating: Step Functions orchestration · parallel Spark processing · Glue serverless ETL · data quality · observability

---

## Architecture Overview

```
                    ┌─────────────────────────────────────┐
                    │         AWS Step Functions           │
                    │      State Machine Orchestrator      │
                    └───────────────┬─────────────────────┘
                                    │
                          [ValidateInput]  ← Pass State
                                    │
                    ┌───────────────▼─────────────────────┐
                    │         ExtractParallel              │ ← Parallel State
                    │  ┌──────┐ ┌──────┐ ┌──────┐ ┌────┐ │
                    │  │Clin. │ │Prac. │ │Canon.│ │Det.│ │ ← Task States
                    │  │ ETL  │ │ ETL  │ │ ETL  │ │ETL │ │
                    │  └──────┘ └──────┘ └──────┘ └────┘ │
                    │   ↺ 3 retries per branch            │
                    └───────────────┬─────────────────────┘
                                    │
                          [AllSucceeded?]  ← Choice State
                         /                         \
               [NotifySuccess]              [NotifyFailure]
                     │                              │
             [PipelineSucceed]            [PipelineFail]
              ← Succeed State              ← Fail State
```

---

## Directory Structure

```
pecos-pipeline/
├── config/
│   └── pipeline_config.yaml        # Master config: paths, Spark, datasets, retries
├── data/
│   ├── input/
│   │   ├── clinicians.csv
│   │   ├── practices.csv
│   │   ├── canonical_providers.csv
│   │   └── detail_tables.csv
│   └── output/
│       ├── clinicians/             # Parquet, partitioned by state
│       ├── practices/              # Parquet, partitioned by state
│       ├── canonical_providers/    # Parquet, partitioned by state
│       └── detail_tables/          # Parquet, partitioned by state + status
├── spark_jobs/
│   ├── utils.py                    # Logging, config, Notifier, decorators
│   ├── base_etl.py                 # Abstract base class (Template Method pattern)
│   ├── etl_clinicians.py           # Clinicians ETL
│   ├── etl_practices.py            # Practices ETL
│   ├── etl_canonical_providers.py  # Canonical Providers ETL
│   └── etl_detail_tables.py        # Enrollment Detail Tables ETL
├── state_machine/
│   ├── pipeline_orchestrator.py    # Local Step Functions simulation
│   ├── pecos_state_machine.asl.json# AWS ASL definition (deploy-ready)
│   └── sample_input.json           # Example execution input
├── notifications/                  # SNS/local notification handlers
├── tests/
│   └── test_etl_jobs.py            # Unit + integration tests (pytest)
├── docs/
│   └── state_machine_diagram.html  # Interactive workflow diagram
├── docker/
│   ├── Dockerfile                  # EMR-like container
│   └── docker-compose.yml
├── logs/                           # Runtime execution logs
├── requirements.txt
├── bootstrap.sh                 # AWS one-command deployment script
├── teardown.sh                  # AWS cleanup script
└── README.md
```

---

## Quick Start

### Option 3 — AWS Bootstrap (one-command deployment)

For a complete AWS deployment, use the bootstrap script:

```bash
# Basic usage (uses default email)
./bootstrap.sh

# Or specify environment and email
./bootstrap.sh production your-email@example.com
```

This script will:
- Create the S3 bucket (if needed)
- Create all required IAM roles with full permissions
- Upload code, config, and data to S3
- Create AWS Glue ETL jobs (4 jobs for parallel processing)
- Deploy the Step Functions state machine
- Create SNS notification topic and subscribe email
- Start the pipeline execution

**Prerequisites**: AWS CLI configured with admin credentials.

**Output**: The script provides:
- Execution ARN for tracking
- Console links for monitoring
- SNS topic ARN for notifications
- S3 bucket location for results

**Email Notifications**: After running the script, check your email for an SNS subscription confirmation and click the link. The script will warn you if the subscription is pending and give you the option to continue without notifications.


## AWS Cleanup (Teardown)

To clean up all AWS resources created by the bootstrap script:

```bash
./teardown.sh
```

**⚠️ WARNING**: This will permanently delete:
- Step Functions state machine (`PECOS-Extraction-Pipeline`)
- AWS Glue ETL jobs (4 jobs)
- SNS topic and email subscriptions
- S3 bucket and all contents
- IAM role (`StepFunctionsExecutionRole`)

### Option 1 — Local Python (recommended for dev)

#### Python Environment Setup

This project uses **Apache Spark and Apache Arrow**, which currently do **not support Python 3.14**.
To ensure compatibility, use **Python 3.11** when creating the virtual environment.

#### Prerequisites

Install Python 3.11.

**macOS (Homebrew):**

```bash
brew install python@3.11
```

Verify installation:

```bash
python3.11 --version
```

Expected output:

```
Python 3.11.x
```

---

## Create Virtual Environment

Remove any existing virtual environment:

```bash
rm -rf .venv
```

Create a new virtual environment using Python 3.11:

```bash
python3.11 -m venv .venv
```

Activate the environment:

```bash
source .venv/bin/activate
```

Verify Python version:

```bash
python --version
```

Expected output:

```
Python 3.11.x
```

## Why Python 3.11?

Some dependencies in this project require versions that are not yet compatible with newer Python releases.

| Package | Version | Notes                              |
| ------- | ------- | ---------------------------------- |
| pyspark | 3.5.1   | Stable with Python 3.10–3.11       |
| pyarrow | 15.0.0  | Wheels available up to Python 3.12 |
| pandas  | 2.2.1   | Fully compatible with Python 3.11  |


```bash
# 1. Clone and install dependencies
pip install -r requirements.txt

# 2. Run the full pipeline
python state_machine/pipeline_orchestrator.py \
  --input state_machine/sample_input.json \
  --config config/pipeline_config.yaml

# 3. Run individual ETL jobs
python spark_jobs/etl_clinicians.py --execution-id DEV-001
python spark_jobs/etl_practices.py --execution-id DEV-001

# 4. Run tests
pytest tests/ -v --tb=short
```

### Option 2 — Docker (EMR simulation)

```bash
# Build the image
docker build -f docker/Dockerfile -t pecos-pipeline .

# Run the pipeline
docker-compose up

```

---

The script requires confirmation before proceeding. Make sure you have backed up any important data from the S3 bucket before running.

---

## State Machine States

| State | Type | Description |
|-------|------|-------------|
| `ValidateInput` | Pass | Enriches input event with execution metadata |
| `ExtractParallel` | Parallel | Runs all 4 ETL jobs concurrently |
| `ExtractCliniciansTask` | Task | Clinicians ETL with 3-retry/2× backoff |
| `ExtractPracticesTask` | Task | Practices ETL with 3-retry/2× backoff |
| `ExtractCanonicalProvidersTask` | Task | Canonical Providers ETL |
| `ExtractDetailTablesTask` | Task | Enrollment Detail Tables ETL |
| `AllSucceeded` | Choice | Routes on `all_succeeded` flag |
| `NotifySuccess` | Task | SNS publish — success payload |
| `NotifyFailure` | Task | SNS publish — error context |
| `PipelineSucceed` | Succeed | Terminal success |
| `PipelineFail` | Fail | Terminal failure |

---

## ETL Transformations per Dataset

### Clinicians
- Filter active providers (`status = A`)
- Zero-pad NPI to 10 digits
- Derive `credential_group` (Physician / Mid-Level / Nursing / Other)
- Compute `years_enrolled` from enrollment date
- Data quality flag: `dq_has_specialty`
- Deduplicate on `(npi, state)`

### Practices
- Filter active practices
- Derive `practice_size_category` (Solo/Small / Medium / Large / Enterprise)
- Map state → US Census region
- Flag multi-specialty groups
- Deduplicate on `practice_id`

### Canonical Providers
- Build golden record using window function (latest per NPI)
- Compute `participation_score` (0–3: Medicare + Medicaid + Telehealth)
- Assign `participation_tier` (Full / Partial / Limited / None)
- Build `display_name` for individuals and organizations

### Detail Tables
- Parse and classify enrollment events
- Compute `enrollment_duration_days`
- Decode `reason_code` to human-readable descriptions
- Classify `termination_type`
- Compute window-based `group_reassignment_rate`
- Flag `is_recent_enrollment` (< 180 days) and `is_stale_record` (> 5 years)

---

## Deploying to AWS

### Prerequisites

Before deploying, ensure you have the following AWS resources and permissions:

1. **S3 Buckets**:
   - Bucket will be created automatically by the bootstrap script (default: `${BUCKET}`)

2. **IAM Roles**:
   - `StepFunctionsExecutionRole`: For Step Functions to invoke Glue, S3, SNS

3. **SNS Topic**: For notifications (created in the steps below)

### 1. Upload Code and Config to S3

The bootstrap script handles this automatically. For manual setup:

```bash
# Create bucket (if needed)
aws s3 mb s3://${BUCKET}

# Upload pipeline code and config
aws s3 sync . s3://${BUCKET}/pecos-pipeline/ \
  --exclude "data/output/*" \
  --exclude "logs/*" \
  --exclude ".venv/*" \
  --exclude ".pytest_cache/*"

# Ensure input data is in S3
aws s3 sync data/input/ s3://${BUCKET}/data/input/
```

### 2. Create Step Functions State Machine

The state machine has been created with ARN: `arn:aws:states:${REGION}:${ACCOUNT_ID}:stateMachine:PECOS-Extraction-Pipeline`

If recreating:

```bash
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REGION="us-east-1"
aws stepfunctions create-state-machine \
  --name "PECOS-Extraction-Pipeline" \
  --definition file://state_machine/pecos_state_machine.asl.json \
  --role-arn arn:aws:iam::${ACCOUNT}:role/StepFunctionsExecutionRole
```

### 3. Create SNS Topic for Notifications

```bash
# Create topic
TOPIC_ARN=$(aws sns create-topic --name pecos-pipeline-notifications --query TopicArn --output text)

# Subscribe to notifications
aws sns subscribe \
  --topic-arn ${TOPIC_ARN} \
  --protocol email \
  --notification-endpoint durrell.gemuh.a@gmail.com
```

### 4. Start Pipeline Execution

```bash
# Prepare input JSON (update bucket names, etc.)
cat > execution_input.json << EOF
{
  "trigger_source": "manual",
  "run_date": "$(date +%Y-%m-%d)",
  "environment": "production",
  "config_s3_uri": "s3://${BUCKET}/config/pipeline_config.yaml",
  "input_s3_prefix": "s3://${BUCKET}/data/input/",
  "output_s3_prefix": "s3://${BUCKET}/data/output/"
}
EOF

# Start execution
EXECUTION_ARN=$(aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:${REGION}:${ACCOUNT_ID}:stateMachine:PECOS-Extraction-Pipeline \
  --input file://execution_input.json \
  --query executionArn --output text)

echo "Execution started: ${EXECUTION_ARN}"
```

**Update the state machine** in Step Functions if any changes have been made.

```bash
aws stepfunctions update-state-machine \
  --state-machine-arn arn:aws:states:us-east-1:${ACCOUNT}:stateMachine:PECOS-Extraction-Pipeline \
  --definition file://state_machine/pecos_state_machine.asl.json
```

2. **Create your execution input JSON** (if not done already):

```bash
cat > execution_input.json << EOF
{
  "trigger_source": "manual",
  "run_date": "$(date +%Y-%m-%d)",
  "environment": "production",
  "config_s3_uri": "s3://${BUCKET}/config/pipeline_config.yaml",
  "input_s3_prefix": "s3://${BUCKET}/data/input/",
  "output_s3_prefix": "s3://${BUCKET}/data/output/"
}
EOF
```

3. **Start a new execution**:
```bash
EXECUTION_ARN=$(aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:${REGION}:${ACCOUNT_ID}:stateMachine:PECOS-Extraction-Pipeline \
  --input file://execution_input.json \
  --query executionArn --output text)

echo "Execution started: ${EXECUTION_ARN}"
```

### 5. Monitor Execution

```bash
aws stepfunctions describe-execution --execution-arn ${EXECUTION_ARN}
```

- **Step Functions Console**: Go to [AWS Step Functions](https://console.aws.amazon.com/states/home) → State machines → PECOS-Extraction-Pipeline → Executions
- **Glue Console**: Check job runs at [AWS Glue](https://console.aws.amazon.com/glue/home) → ETL jobs → Job runs
- **CloudWatch Logs**: View detailed logs in the `/aws/states/PECOS-Extraction-Pipeline` and `/aws-glue/jobs/logs-v2/` log groups

### 6. View Results

**Processed Data**:
- Output Parquet files in `s3://${BUCKET}/data/output/`
- Partitioned by state: `clinicians/state=CA/`, `practices/state=NY/`, etc.

**Execution Logs**:
- Summary logs in `s3://${BUCKET}/logs/`
- Detailed CloudWatch logs for each step

**Notifications**:
- Success/failure emails sent to subscribed addresses
- Check SNS topic for message history

### Troubleshooting

- **SNS notification fails**: After running `./bootstrap.sh`, check your email for subscription confirmation and click the link
- **Execution fails at NotifySuccess**: Confirm the SNS email subscription, then redrive the execution
- **Glue job creation fails**: Verify IAM roles have Glue permissions
- **ETL jobs fail**: Check Glue job logs in CloudWatch Logs (`/aws-glue/jobs/logs-v2/`)
- **No output data**: Ensure S3 permissions allow Glue to write to output bucket
- **Bootstrap script fails**: 
  - Ensure AWS CLI is configured: `aws sts get-caller-identity`
  - Check AWS credentials have admin permissions
  - Verify region is `${REGION}`: `aws configure get region`

---

## Output Format

All datasets write **Snappy-compressed Parquet** with pipeline metadata columns:

| Column | Description |
|--------|-------------|
| `_pipeline_execution_id` | Unique run identifier |
| `_pipeline_ingested_at` | UTC timestamp of ingestion |
| `_pipeline_source_file` | Source file path |

Logs are written to `logs/{execution_id}_{dataset}.log` with structured format:
```
2025-03-09T14:32:11 | INFO     | pecos.etl.clinicians | STEP_START | execution_id=PECOS-... | step=ExtractCSV
```

---

## Design Patterns

| Pattern | Where Used |
|---------|-----------|
| Template Method | `BaseETL` → subclasses override only `transform()` |
| Strategy | `Notifier` swaps local/SNS without changing callers |
| Context Object | `execution_context` dict passed through every step |
| Decorator | `@timed_step` wraps any function with logging/timing |
| Retry with Exponential Backoff | Both local simulator and ASL definition |

---

## Recent Updates (March 10, 2026)

- ✅ **ETL Success**: All 4 Glue jobs executed successfully in parallel (Clinicians, Practices, Canonical Providers, Detail Tables)
- ✅ **Bootstrap Script**: Enhanced with complete AWS setup, email notifications, and progress tracking
- ✅ **Glue Migration**: Fully functional serverless ETL processing via AWS Glue
- ✅ **SNS Integration**: Email notifications for pipeline success/failure
- ✅ **IAM Roles**: Proper permissions for all AWS services (Glue, SNS, S3, Logs)
- ✅ **Latest Execution**: 4/4 ETL jobs completed, SNS notification pending proper topic configuration

Next execution will include working email notifications after SNS topic confirmation.

---

- **Orchestration**: AWS Step Functions (ASL) + local Python simulation
- **Processing**: PySpark 3.5 (Glue-compatible)
- **Storage**: Parquet (Snappy) — S3-ready
- **Notifications**: AWS SNS (or local stdout)
- **Container**: Docker + docker-compose (Java 17 + PySpark)
- **Testing**: pytest
- **Config**: YAML — fully parameterized, environment-aware


---

<div align="center">

### Built by

**Durrell Gemuh** - Founder @ NextGen Playground | DevOps & Cloud Infrastructure Engineer | AWS Community Builder

[![Portfolio](https://img.shields.io/badge/Portfolio-durrellgemuh.com-000?style=flat-square&logo=vercel)](https://durrellgemuh.com)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-durrello-0A66C2?style=flat-square&logo=linkedin)](https://www.linkedin.com/in/durrello/)
[![Dev.to](https://img.shields.io/badge/Dev.to-durrello-0A0A0A?style=flat-square&logo=devdotto)](https://dev.to/durrello)
[![X](https://img.shields.io/badge/X-@durrelloo-000?style=flat-square&logo=x)](https://x.com/durrelloo)
[![GitHub](https://img.shields.io/badge/GitHub-durrello-181717?style=flat-square&logo=github)](https://github.com/durrello)
[![Email](https://img.shields.io/badge/Email-durrell.gemuh.a@gmail.com-EA4335?style=flat-square&logo=gmail)](mailto:durrell.gemuh.a@gmail.com)

---

⭐ **Star this repo** if you found it useful - it helps others discover it!

</div>
