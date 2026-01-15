# Event-Driven ELT Pipeline with AWS MWAA and AWS Glue

An event-driven ELT (Extract, Load, Transform) pipeline using AWS Managed Workflows for Apache Airflow (MWAA) and AWS Glue that automatically processes healthcare data from S3 to PostgreSQL RDS with distributed processing and database transformations.

![ELT Flow Diagram](docs/elt-flow-diagram.drawio.png)

## Overview

This project demonstrates a production-ready, event-driven data pipeline that:

- **Automatically triggers** when CSV files are uploaded to S3 via event notifications
- **Batch processes** multiple files using AWS Glue's distributed computing capabilities
- **Loads raw data** into PostgreSQL RDS Aurora Serverless v2 using scalable Glue jobs
- **Transforms data** using PostgreSQL stored procedures for data cleansing and business aggregations
- **Ensures sequential processing** of batches while maximizing throughput within each batch
- **Includes complete Infrastructure as Code** using AWS CDK with security best practices

## Architecture

![AWS Architecture Diagram](docs/aws-architecture-diagram.drawio.png)

The architecture implements an event-driven ELT pattern that combines:

- **Amazon S3** - Entry point for CSV files with event notifications
- **AWS Lambda** - Bridges S3 events to MWAA with directory-level batching
- **Amazon MWAA** - Orchestrates the entire pipeline with sequential batch processing
- **AWS Glue** - Provides scalable, distributed data processing for multiple files
- **Amazon RDS Aurora PostgreSQL** - Stores raw and transformed data with stored procedures
- **AWS Secrets Manager** - Manages database credentials with automatic rotation
- **Amazon CloudWatch** - Comprehensive logging and monitoring

### Key Features

- **Event-Driven Processing**: No polling or scheduled jobs - processes files immediately upon arrival
- **Batch Processing**: Handles multiple files efficiently in a single Glue job execution
- **Sequential Batches**: Ensures data consistency with `max_active_runs=1` while allowing concurrent file processing within batches
- **Scalable Processing**: AWS Glue distributes processing across multiple workers for large datasets
- **Database-Native Transformations**: Uses PostgreSQL stored procedures for optimal performance
- **Infrastructure as Code**: Complete AWS CDK stack with security best practices and CDK Nag compliance
- **Cost Optimized**: Aurora Serverless v2, minimal MWAA configuration, and lifecycle policies

## Pipeline Flow

![Pipeline Execution](docs/pipeline.png)

1. **File Upload**: CSV files uploaded to S3 `admissions/` directory
2. **Event Trigger**: S3 event notification invokes Lambda function
3. **DAG Trigger**: Lambda triggers MWAA DAG with directory-level parameters
4. **File Discovery**: DAG discovers all unprocessed CSV files in the directory
5. **Batch Processing**: Single Glue job processes all discovered files using Spark
6. **Data Loading**: Glue performs upsert operations into PostgreSQL staging tables
7. **Data Cleansing**: First stored procedure cleanses and validates data
8. **Business Aggregations**: Second stored procedure creates analytics tables
9. **File Archival**: Processed files moved to archive directory

## Monitoring and Observability

### Airflow Web Interface

The MWAA web interface provides comprehensive monitoring capabilities:

**Gantt Chart View** - Visualize task execution times and dependencies:
![Gantt Chart](docs/gantt.png)

**Task Duration Monitoring** - Compare execution times across DAG runs:
![Task Monitoring](docs/monitor.png)

**Real-time Logs** - Access detailed logs for troubleshooting:
![Logs View](docs/logs.png)

### CloudWatch Integration

- **DAG Execution Logs**: Complete workflow execution history
- **Task Logs**: Individual task output and error details
- **Lambda Logs**: S3 event processing and DAG trigger responses
- **Glue Job Logs**: Distributed processing metrics and performance data
- **RDS Performance Insights**: Database query performance and optimization

## Quick Start

### Prerequisites

- AWS Account with appropriate permissions
- AWS CLI configured with credentials
- Node.js 18+ and npm (for CDK)
- Make (usually pre-installed on macOS/Linux)

### Deployment

```bash
# 1. Clone the repository
git clone <repository-url>
cd airflow-s3-ingestion

# 2. Install dependencies and bootstrap CDK
make setup

# 3. Deploy infrastructure (20-30 minutes)
make deploy

# 4. Setup database schema and stored procedures
make setup-db

# 5. Configure Airflow connections (manual step)
make get-db-connection  # Get connection details
make open-mwaa         # Open MWAA web interface
# Create connections: aws_default, postgres_rds

# 6. Test the pipeline
make test
```

**All-in-one deployment:**
```bash
make deploy-all  # Deploys infrastructure, sets up DB, and uploads DAGs
```

**View all available commands:**
```bash
make help
```

### Manual Configuration Required

After deployment, configure Airflow connections in the MWAA web interface:

1. **AWS Connection** (`aws_default`):
   - Connection Type: Amazon Web Services
   - Use IAM role for authentication (recommended)

2. **PostgreSQL Connection** (`postgres_rds`):
   - Connection Type: Postgres
   - Host: `<RDS_ENDPOINT>` (from `make get-db-connection`)
   - Database: `healthcare_db`
   - Username: `postgres`
   - Password: `<SECRET_VALUE>` (from AWS Secrets Manager)

## Data Schema

### Input Data Format

The pipeline processes healthcare admission data in CSV format:

```csv
admission_id,patient_id,patient_name,age,gender,admission_date,discharge_date,diagnosis_code,diagnosis_description,department,attending_physician,admission_type,insurance_provider,total_charges,length_of_stay_days,readmission_30_days
ADM001,PT1001,John Smith,45,Male,2024-01-15 08:30:00,2024-01-18 14:00:00,I21.9,Acute myocardial infarction,Cardiology,Dr. Johnson,Emergency,BlueCross,15420.50,3,false
```

### Database Tables

**Raw Data Table** (`admissions`):
```sql
CREATE TABLE admissions (
    admission_id VARCHAR(50) PRIMARY KEY,
    patient_id VARCHAR(50) NOT NULL,
    patient_name VARCHAR(200),
    age INTEGER,
    gender VARCHAR(20),
    admission_date TIMESTAMP NOT NULL,
    discharge_date TIMESTAMP,
    diagnosis_code VARCHAR(20),
    diagnosis_description TEXT,
    department VARCHAR(100),
    attending_physician VARCHAR(200),
    admission_type VARCHAR(50),
    insurance_provider VARCHAR(50),
    total_charges DECIMAL(10, 2),
    length_of_stay_days INTEGER,
    readmission_30_days BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

**Analytics Table** (`daily_admission_metrics`):
```sql
CREATE TABLE analytics.daily_admission_metrics (
    admission_date DATE,
    admission_type VARCHAR(50),
    department VARCHAR(100),
    total_admissions INTEGER,
    avg_age NUMERIC(4,1),
    avg_length_of_stay NUMERIC(4,1),
    avg_charges NUMERIC(12,2),
    unique_patients INTEGER,
    unique_physicians INTEGER
);
```

## Data Transformations

### Transform 1: Data Cleansing (`sp_cleanse_patient_admissions`)

- Standardizes gender values (M/F → Male/Female)
- Validates age range (0-120 years)
- Ensures charges are non-negative
- Calculates length of stay from admission/discharge dates
- Removes duplicates based on admission_id (keeps latest)

### Transform 2: Business Aggregations (`sp_aggregate_admission_metrics`)

- Calculates daily admission metrics by department and type
- Computes averages for age, length of stay, and charges
- Counts unique patients and attending physicians
- Creates analytics tables optimized for reporting and dashboards

## Sequential Processing with Batching

The pipeline ensures data consistency through sequential batch processing:

**How it works:**
1. Multiple files uploaded simultaneously → Multiple S3 events → Multiple Lambda invocations
2. Each Lambda triggers a DAG run with directory-level parameters
3. MWAA's `max_active_runs=1` queues additional runs automatically
4. Each DAG run discovers and processes ALL unprocessed files in the directory
5. Runs execute sequentially, but each run processes multiple files in parallel using Glue

**Example Timeline:**
```
10:00 - Files A, B, C uploaded → 3 Lambda invocations → 3 DAG triggers
10:01 - DAG Run 1 starts, discovers files A, B, C → Glue processes all 3 files
10:05 - Files D, E uploaded → 2 more Lambda invocations → DAG Run 2 queued
10:15 - DAG Run 1 completes → DAG Run 2 starts, discovers files D, E → Glue processes both
```

This approach maximizes throughput while maintaining data consistency and order.

## Project Structure

```
.
├── infrastructure/                     # AWS CDK Infrastructure
│   ├── lib/
│   │   ├── infrastructure-stack.ts     # Main CDK stack definition
│   │   └── cdk-nag-suppressions.ts     # Security compliance suppressions
│   ├── bin/infrastructure.ts           # CDK app entry point
│   ├── airflow_dags/                   # Airflow DAGs and resources
│   ├── lambda/                         # Lambda functions
│   ├── glue/                          # AWS Glue ETL scripts
│   └── lambda-layer/                   # Python dependencies layer
│
├── docs/                              # Documentation and diagrams
│   ├── BLOG.md                        # Detailed technical blog post
│   ├── *.png                          # Architecture and monitoring images
│   └── *.drawio                       # Editable diagrams
│
├── Makefile                           # Deployment and management commands
├── DATABASE_ACCESS.md                 # Database connection guide
└── README.md                          # This file
```

## Monitoring Commands

```bash
# View infrastructure status
make status
make get-outputs

# Monitor logs
make logs-lambda              # Lambda function logs
make logs-mwaa-dag           # MWAA DAG processing logs
make logs-mwaa-scheduler     # MWAA scheduler logs
make logs-mwaa-task          # MWAA task execution logs

# Database operations
make verify-db               # Check processed data
make get-db-connection       # Get RDS connection details
make get-db-password         # Retrieve database password

# Testing
make test                    # Upload sample files and trigger pipeline
make test-single             # Test with single file
make test-batch              # Test with multiple files
```

## Security Features

- **VPC Isolation**: All resources deployed in private subnets with no public access
- **IAM Least Privilege**: Minimal permissions for each service with specific resource ARNs
- **Secrets Management**: Database credentials stored in AWS Secrets Manager with automatic rotation
- **Encryption**: S3 server-side encryption, RDS encryption at rest, and SSL/TLS in transit
- **Access Logging**: S3 server access logs stored in dedicated bucket with lifecycle policies
- **CDK Nag Compliance**: Security best practices enforced with appropriate suppressions for development environment

## Cost Estimate

Monthly cost estimate for us-east-1 region:

| Component | Cost (USD) | Notes |
|-----------|------------|-------|
| **Amazon MWAA** (mw1.small) | ~$292 | Minimum managed environment cost |
| **RDS Aurora Serverless v2** (0.5-1 ACU) | ~$43-90 | Auto-scaling based on workload |
| **NAT Gateway** | ~$32 | Single gateway for cost optimization |
| **AWS Glue** | ~$5-20 | Based on job execution frequency |
| **AWS Lambda** | <$1 | Event-driven invocations |
| **Amazon S3** | ~$1-5 | Storage and requests |
| **Secrets Manager** | ~$1 | Secret storage and rotation |
| **CloudWatch Logs** | ~$5-10 | Log storage and retention |
| **Total Estimated** | **~$380-460** | **Production workload** |

*Costs may vary based on actual usage patterns, data volume, and selected AWS region.*

## Cleanup

```bash
# Clean S3 buckets only (preserves infrastructure)
make clean-s3

# Destroy all infrastructure (WARNING: deletes everything)
make destroy
```

**⚠️ Warning**: `make destroy` permanently deletes all data, databases, and configurations.

## Use Cases and Extensions

This architecture pattern can be adapted for various scenarios:

- **Financial Services**: Transaction processing, regulatory reporting
- **IoT Applications**: Sensor data ingestion, real-time analytics
- **E-commerce**: Order processing, inventory updates
- **Healthcare**: Patient data, clinical trial results
- **Manufacturing**: Quality control data, production metrics

### Potential Extensions

- **Multi-format Support**: Add support for JSON, Parquet, or other data formats
- **Data Validation**: Implement schema validation and data quality checks
- **Real-time Streaming**: Combine with Kinesis for real-time data processing
- **Machine Learning**: Integrate with SageMaker for predictive analytics
- **Data Lake**: Extend to include S3 data lake with Glue Catalog
- **Cross-Region Replication**: Add disaster recovery capabilities

## Contributing

This project serves as a reference implementation for event-driven data pipelines. Feel free to adapt the architecture for your specific use cases and requirements.

## License

This project is provided as an educational example for building event-driven data pipelines on AWS.