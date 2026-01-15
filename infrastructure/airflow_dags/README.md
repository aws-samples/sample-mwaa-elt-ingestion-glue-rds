# Airflow DAGs for Healthcare Data Pipeline

This folder contains Airflow DAGs for processing healthcare patient admission data from S3 to PostgreSQL RDS with sequential transformations.

## Architecture Overview

```
S3 Bucket (CSV files uploaded)
    ↓
S3 Event Notification
    ↓
Lambda Function (triggers Airflow)
    ↓
Airflow DAG (queued if another running)
    ├── Validate Configuration
    ├── Extract & Load: S3 → PostgreSQL Staging
    ├── Transform 1: Data Cleansing (pl/pgsql)
    └── Transform 2: Business Aggregations (pl/pgsql)
    ↓
Archive processed file
```

## DAGs

### 1. s3_to_postgres_elt_dag.py (Main Processing Pipeline)
**Purpose**: Complete ELT pipeline from S3 to PostgreSQL with transformations

**Workflow**:
1. **Validate**: Verify DAG was triggered with required S3 parameters
2. **Load**: Read CSV from S3 → Load to `staging.stg_patient_admissions`
3. **Validate**: Verify record count matches
4. **Transform 1**: Call `staging.sp_cleanse_patient_admissions()` - Data cleansing
5. **Transform 2**: Call `analytics.sp_aggregate_admission_metrics()` - Aggregations
6. **Archive**: Move processed file to S3 archive folder

**Sequential Processing**:
- `max_active_runs=1` ensures only one DAG run executes at a time
- Additional runs are automatically queued by Airflow (FIFO)
- Pool `sequential_processing` with 1 slot enforces task-level ordering
- Lambda can trigger multiple times - Airflow handles the queuing

## Setup Instructions

### 1. Prerequisites

**Airflow Connections**:
```bash
# AWS Connection
airflow connections add 'aws_default' \
    --conn-type 'aws' \
    --conn-login 'YOUR_AWS_ACCESS_KEY' \
    --conn-password 'YOUR_AWS_SECRET_KEY' \
    --conn-extra '{"region_name": "us-east-1"}'

# PostgreSQL Connection
airflow connections add 'postgres_rds' \
    --conn-type 'postgres' \
    --conn-host 'your-rds-endpoint.region.rds.amazonaws.com' \
    --conn-schema 'healthcare_db' \
    --conn-login 'airflow_user' \
    --conn-password 'your_password' \
    --conn-port '5432'
```

**Airflow Pool** (for sequential processing):
```bash
airflow pools set sequential_processing 1 "Pool for sequential file processing"
```

**Lambda Function** (for S3 event triggering):
```bash
cd lambda
./deploy_lambda.sh
```

### 2. Database Setup

Run the PostgreSQL setup script:
```bash
psql -h your-rds-endpoint.region.rds.amazonaws.com \
     -U postgres \
     -d healthcare_db \
     -f ../sql/postgres_setup.sql
```

This creates:
- Schemas: `staging`, `analytics`, `audit`
- Tables: staging tables, cleansed tables, metrics tables
- Stored procedures: `sp_cleanse_patient_admissions()`, `sp_aggregate_admission_metrics()`

### 3. Deploy DAGs

Copy DAG files to Airflow DAGs folder:
```bash
# For MWAA (Managed Workflows for Apache Airflow)
aws s3 cp s3_to_postgres_elt_dag.py s3://your-mwaa-bucket/dags/

# For self-hosted Airflow
cp *.py $AIRFLOW_HOME/dags/
```

### 4. Deploy Lambda Function

Deploy the Lambda function that triggers Airflow on S3 events:
```bash
cd lambda
# Edit deploy_lambda.sh with your AWS resources
./deploy_lambda.sh
```

See [lambda/README.md](lambda/README.md) for detailed Lambda setup instructions.

### 5. Upload Sample Data

Upload sample CSV files to S3 (this will automatically trigger the pipeline):
```bash
aws s3 cp sample_data/admissions_2024-12-01_10-00.csv \
    s3://your-healthcare-data-bucket/admissions/

aws s3 cp sample_data/admissions_2024-12-01_14-00.csv \
    s3://your-healthcare-data-bucket/admissions/
```

## File Naming Convention

Files must follow this naming pattern for proper ordering:
```
admissions_YYYY-MM-DD_HH-MM.csv
```

Examples:
- `admissions_2024-12-01_10-00.csv` (processed first)
- `admissions_2024-12-01_14-00.csv` (processed second)
- `admissions_2024-12-02_08-00.csv` (processed third)

## Running the Pipeline

### Option 1: Automatic (Event-Driven) - Recommended

Simply upload a file to S3:
```bash
aws s3 cp your_file.csv s3://your-healthcare-data-bucket/admissions/
```

The pipeline automatically:
1. S3 triggers Lambda function
2. Lambda calls Airflow API to create DAG run
3. DAG processes the file
4. If another file is uploaded while processing, it's queued

### Option 2: Manual Trigger

Trigger DAG manually via Airflow CLI:
```bash
airflow dags trigger s3_healthcare_to_postgres_elt \
    --conf '{"s3_bucket": "your-healthcare-data-bucket", "s3_key": "admissions/admissions_2024-12-01_10-00.csv"}'
```

Or via Airflow UI:
1. Navigate to DAGs
2. Click on `s3_healthcare_to_postgres_elt`
3. Click "Trigger DAG"
4. Add configuration JSON:
```json
{
  "s3_bucket": "your-healthcare-data-bucket",
  "s3_key": "admissions/admissions_2024-12-01_10-00.csv"
}
```

## Monitoring

### Check DAG Status
```bash
airflow dags list
airflow dags state s3_healthcare_to_postgres_elt
```

### View Task Logs
```bash
airflow tasks logs s3_healthcare_to_postgres_elt load_csv_to_postgres <execution_date>
```

### Query Processing Status
```sql
-- Check staging data
SELECT COUNT(*), processed FROM staging.stg_patient_admissions GROUP BY processed;

-- Check cleansed data
SELECT COUNT(*) FROM analytics.patient_admissions_clean;

-- Check metrics
SELECT * FROM analytics.daily_admission_metrics ORDER BY metric_date DESC;

-- Check audit logs
SELECT * FROM audit.processing_log ORDER BY created_at DESC LIMIT 10;
```

## Sequential Processing Guarantees

The pipeline ensures sequential processing through multiple mechanisms:

### How It Works

When multiple files are uploaded simultaneously:

```
Time    Event                           Airflow State
------  ------------------------------  ---------------------------
10:00   File A uploaded                 
10:00   Lambda triggers DAG run A       DAG run A: queued → running
10:05   File B uploaded                 
10:05   Lambda triggers DAG run B       DAG run B: queued (waiting)
10:10   File C uploaded                 
10:10   Lambda triggers DAG run C       DAG run C: queued (waiting)
10:30   DAG run A completes             DAG run B: queued → running
10:50   DAG run B completes             DAG run C: queued → running
11:10   DAG run C completes             All complete
```

### Enforcement Mechanisms

1. **DAG Configuration**: `max_active_runs=1`
   - Only one DAG run can be in "running" state
   - Additional runs are automatically queued by Airflow
   - Runs execute in FIFO (First In, First Out) order

2. **Airflow Pool**: `sequential_processing` with 1 slot
   - Tasks use this pool to prevent parallel execution
   - Provides additional safety at task level

3. **Lambda Function**: Stateless triggers
   - Each S3 event triggers Lambda independently
   - Lambda doesn't need to track order - Airflow handles it
   - Multiple Lambda invocations are fine - they just create queued runs

4. **No Manual Ordering Required**
   - Airflow's built-in queuing handles everything
   - Files are processed in the order DAG runs are created
   - No custom logic needed for sequential processing

## Transformation Details

### Transform 1: Data Cleansing (`sp_cleanse_patient_admissions`)
- Validates and standardizes data types
- Cleans gender values (M/F → Male/Female)
- Validates age range (0-120)
- Standardizes admission types
- Calculates length of stay
- Removes duplicates based on admission_id
- Marks staging records as processed

### Transform 2: Business Aggregations (`sp_aggregate_admission_metrics`)
- Calculates daily admission metrics
- Aggregates by admission type (Emergency, Elective, Urgent)
- Computes averages (age, length of stay, charges)
- Identifies top department per day
- Counts unique patients and departments
- Updates existing metrics or inserts new ones

## Error Handling

All stored procedures include:
- Transaction management
- Error logging to `audit.processing_log`
- Detailed error messages
- Execution time tracking

Check errors:
```sql
SELECT * FROM audit.processing_log WHERE status = 'failed' ORDER BY created_at DESC;
```

## Troubleshooting

**DAG not triggering automatically**:
- Check Lambda function logs: `aws logs tail /aws/lambda/trigger-airflow-on-s3-upload --follow`
- Verify S3 event notification is configured: `aws s3api get-bucket-notification-configuration --bucket your-bucket`
- Check Lambda has permission to invoke Airflow API
- Verify DAG is unpaused: `airflow dags unpause s3_healthcare_to_postgres_elt`
- Test Lambda manually: See [lambda/README.md](lambda/README.md)

**Database connection errors**:
- Test connection: `airflow connections get postgres_rds`
- Verify RDS security group allows Airflow access
- Check database credentials

**Sequential processing not working**:
- Verify pool exists and has 1 slot: `airflow pools list`
- Check max_active_runs=1 in DAG definition
- View queued runs: `airflow dags list-runs -d s3_healthcare_to_postgres_elt --state queued`
- Ensure tasks use the pool: check task definition

## Best Practices

1. **File Naming**: Use timestamp in filename for easy identification (admissions_YYYY-MM-DD_HH-MM.csv)
2. **Monitoring**: Set up CloudWatch alarms for Lambda failures and DAG failures
3. **Archiving**: Processed files moved to archive folder automatically
4. **Idempotency**: Stored procedures handle duplicates gracefully (upsert logic)
5. **Testing**: Test Lambda and DAG separately before end-to-end testing
6. **Error Handling**: Lambda logs errors but doesn't fail - check CloudWatch logs
7. **Rate Limiting**: Consider S3 event rate limits for high-volume scenarios
