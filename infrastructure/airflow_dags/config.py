"""
Configuration file for Airflow Healthcare ELT Pipeline
Update these values for your environment
"""

# S3 Configuration
S3_BUCKET = 'your-healthcare-data-bucket'
S3_INPUT_PREFIX = 'admissions/'
S3_ARCHIVE_PREFIX = 'admissions/archive/'

# PostgreSQL RDS Configuration
POSTGRES_CONN_ID = 'postgres_rds'
POSTGRES_DATABASE = 'healthcare_db'

# AWS Configuration
AWS_CONN_ID = 'aws_default'
AWS_REGION = 'us-east-1'

# Airflow Configuration
SEQUENTIAL_POOL = 'sequential_processing'
POOL_SLOTS = 1

# Email Configuration
ALERT_EMAIL = ['data-engineering@example.com']

# Processing Configuration
BATCH_SIZE = 1000  # Records per batch for database insert
POKE_INTERVAL = 60  # Seconds between S3 checks
TIMEOUT = 1800  # Task timeout in seconds (30 minutes)

# File Pattern
FILE_PATTERN = 'admissions_*.csv'
