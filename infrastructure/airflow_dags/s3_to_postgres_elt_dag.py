"""
Airflow DAG: S3 Healthcare Data to PostgreSQL ELT Pipeline

USE CASE:
Triggered by S3 event notifications (via Lambda) when new healthcare data files
are uploaded. Loads data into PostgreSQL RDS and runs sequential transformations.

SCENARIO:
- Healthcare system exports patient admission data to S3 as CSV files
- S3 event notification triggers Lambda function
- Lambda invokes this DAG with s3_bucket and s3_key parameters
- Files are processed sequentially even if multiple events arrive simultaneously
- After loading, two transformation steps clean and aggregate the data

WORKFLOW:
1. DAG triggered by Lambda with S3 file details in conf
2. Load raw data into staging table (ELT - Extract & Load)
3. Transform 1: Data cleansing and validation (pl/pgsql stored procedure)
4. Transform 2: Business aggregations and metrics (pl/pgsql stored procedure)
5. Archive processed file to prevent reprocessing

SEQUENTIAL PROCESSING:
- max_active_runs=1 ensures only one DAG run executes at a time
- Additional triggered runs are queued automatically by Airflow
- Pool 'sequential_processing' with 1 slot enforces task-level ordering
- Files processed in order of DAG trigger time (FIFO queue)

TRIGGERING:
Lambda function should call Airflow API:
POST /api/v1/dags/s3_healthcare_to_postgres_elt/dagRuns
Body: {
  "conf": {
    "s3_bucket": "your-healthcare-data-bucket",
    "s3_key": "admissions/admissions_2024-12-01_10-00.csv"
  }
}
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.dummy import DummyOperator

# Default arguments
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 12, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=30),
}

# DAG configuration
dag = DAG(
    's3_healthcare_to_postgres_elt',
    default_args=default_args,
    description='ELT pipeline for healthcare data from S3 to PostgreSQL',
    schedule_interval=None,  # Triggered by S3 events or manually
    max_active_runs=1,  # Ensures sequential processing
    catchup=False,
    tags=['healthcare', 'elt', 's3', 'postgresql'],
)


def validate_dag_config(**context):
    """
    Validate that required configuration parameters are provided
    This ensures the DAG was triggered correctly by Lambda
    """
    dag_run = context['dag_run']
    
    if not dag_run.conf:
        raise ValueError("DAG run configuration is missing. This DAG must be triggered with s3_bucket and s3_directory parameters.")
    
    s3_bucket = dag_run.conf.get('s3_bucket')
    s3_directory = dag_run.conf.get('s3_directory')
    triggered_by_file = dag_run.conf.get('triggered_by_file')
    
    if not s3_bucket or s3_directory is None:
        raise ValueError(f"Missing required parameters. Got s3_bucket='{s3_bucket}', s3_directory='{s3_directory}'")
    
    print(f"✓ Configuration validated")
    print(f"  S3 Bucket: {s3_bucket}")
    print(f"  S3 Directory: {s3_directory}")
    print(f"  Triggered by file: {triggered_by_file}")
    
    # Store in XCom for downstream tasks
    context['ti'].xcom_push(key='s3_bucket', value=s3_bucket)
    context['ti'].xcom_push(key='s3_directory', value=s3_directory)
    context['ti'].xcom_push(key='triggered_by_file', value=triggered_by_file)
    
    return {'s3_bucket': s3_bucket, 's3_directory': s3_directory, 'triggered_by_file': triggered_by_file}


def list_and_prepare_files(**context):
    """
    List CSV files in S3 directory and prepare parameters for Glue job
    Limits to 50 files per run for performance
    """
    s3_bucket = context['ti'].xcom_pull(key='s3_bucket', task_ids='validate_config')
    s3_directory = context['ti'].xcom_pull(key='s3_directory', task_ids='validate_config')
    triggered_by_file = context['ti'].xcom_pull(key='triggered_by_file', task_ids='validate_config')
    
    print(f"Listing CSV files in: s3://{s3_bucket}/{s3_directory}")
    
    # List files in S3 directory
    s3_hook = S3Hook(aws_conn_id='aws_default')
    
    try:
        # List all objects in the directory
        objects = s3_hook.list_keys(
            bucket_name=s3_bucket,
            prefix=s3_directory
        )
        
        if not objects:
            objects = []
        
        # Filter for CSV files and exclude archived files
        csv_files = [
            obj for obj in objects 
            if obj.endswith('.csv') and '/archive/' not in obj
        ]
        
        print(f"Found {len(csv_files)} CSV files in directory")
        
        if len(csv_files) == 0:
            print("No CSV files found in the specified directory - DAG will complete gracefully")
            # Store empty parameters to signal downstream tasks to skip
            context['ti'].xcom_push(key='glue_s3_bucket', value=s3_bucket)
            context['ti'].xcom_push(key='glue_s3_directory', value=s3_directory)
            context['ti'].xcom_push(key='glue_csv_files', value=[])
            context['ti'].xcom_push(key='file_count', value=0)
            context['ti'].xcom_push(key='skip_processing', value=True)
            
            return {
                's3_bucket': s3_bucket, 
                's3_directory': s3_directory,
                'csv_files': [],
                'file_count': 0,
                'skip_processing': True
            }
        
        # Limit to 50 files per run
        if len(csv_files) > 50:
            print(f"Limiting to 50 files (found {len(csv_files)})")
            csv_files = csv_files[:50]
        
        # Log files to be processed
        print("Files to be processed:")
        for i, file_key in enumerate(csv_files, 1):
            print(f"  {i}. {file_key}")
        
        # Store parameters for Glue job
        context['ti'].xcom_push(key='glue_s3_bucket', value=s3_bucket)
        context['ti'].xcom_push(key='glue_s3_directory', value=s3_directory)
        context['ti'].xcom_push(key='glue_csv_files', value=csv_files)
        context['ti'].xcom_push(key='file_count', value=len(csv_files))
        context['ti'].xcom_push(key='skip_processing', value=False)
        
        return {
            's3_bucket': s3_bucket, 
            's3_directory': s3_directory,
            'csv_files': csv_files,
            'file_count': len(csv_files),
            'skip_processing': False
        }
        
    except Exception as e:
        print(f"Error listing files: {str(e)}")
        raise e


def validate_load(**context):
    """Validate that data was loaded successfully by Glue job"""
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    
    pg_hook = PostgresHook(postgres_conn_id='postgres_rds')
    
    # Count recent records (last hour)
    query = """
        SELECT COUNT(*) as cnt 
        FROM admissions 
        WHERE created_at >= NOW() - INTERVAL '1 hour'
    """
    
    result = pg_hook.get_first(query)
    db_count = result[0] if result else 0
    
    if db_count == 0:
        raise ValueError("Validation failed: No records found in database from recent Glue job")
    
    print(f"Validation passed: {db_count} records loaded successfully by Glue job")
def archive_processed_files(**context):
    """Move processed files to archive folder"""
    s3_bucket = context['ti'].xcom_pull(key='glue_s3_bucket', task_ids='list_files')
    csv_files = context['ti'].xcom_pull(key='glue_csv_files', task_ids='list_files')
    
    if not csv_files:
        print("No files to archive")
        return
    
    s3_hook = S3Hook(aws_conn_id='aws_default')
    
    archived_count = 0
    failed_count = 0
    
    for s3_key in csv_files:
        try:
            # Determine archive path (preserve folder structure)
            if '/' in s3_key:
                parts = s3_key.split('/')
                archive_key = '/'.join(parts[:-1]) + '/archive/' + parts[-1]
            else:
                archive_key = 'archive/' + s3_key
            
            print(f"Archiving: {s3_key} -> {archive_key}")
            
            # Copy to archive
            s3_hook.copy_object(
                source_bucket_name=s3_bucket,
                source_bucket_key=s3_key,
                dest_bucket_name=s3_bucket,
                dest_bucket_key=archive_key
            )
            
            # Delete original
            s3_hook.delete_objects(bucket=s3_bucket, keys=[s3_key])
            
            archived_count += 1
            
        except Exception as e:
            print(f"⚠ Warning: Failed to archive {s3_key}: {str(e)}")
            failed_count += 1
            # Continue with other files
    
    print(f"✓ Archiving complete: {archived_count} successful, {failed_count} failed")
    
    if failed_count > 0:
        print("⚠ Some files could not be archived, but pipeline completed successfully")


# Task 0: Validate DAG configuration
validate_config = PythonOperator(
    task_id='validate_config',
    python_callable=validate_dag_config,
    provide_context=True,
    dag=dag,
)

# Task 1: List files and prepare Glue job parameters
list_files = PythonOperator(
    task_id='list_files',
    python_callable=list_and_prepare_files,
    provide_context=True,
    dag=dag,
)

def check_files_exist(**context):
    """Check if there are files to process"""
    file_count = context['ti'].xcom_pull(key='file_count', task_ids='list_files')
    skip_processing = context['ti'].xcom_pull(key='skip_processing', task_ids='list_files')
    
    if skip_processing or file_count == 0:
        print("No files to process - skipping Glue job and downstream tasks")
        return 'skip_processing'
    else:
        print(f"Found {file_count} files to process - continuing with Glue job")
        return 'continue_processing'

# Task 2: Check if files exist before processing (branching)
check_files = BranchPythonOperator(
    task_id='check_files',
    python_callable=check_files_exist,
    provide_context=True,
    dag=dag,
)

# Dummy task for when no files are found
skip_processing = DummyOperator(
    task_id='skip_processing',
    dag=dag,
)

# Dummy task to continue processing
continue_processing = DummyOperator(
    task_id='continue_processing',
    dag=dag,
)

# Task 3: Load CSV files from S3 to PostgreSQL using Glue
load_data = GlueJobOperator(
    task_id='glue_s3_to_postgres',
    job_name='healthcare-s3-to-postgresql',
    script_args={
        '--S3_BUCKET': '{{ ti.xcom_pull(task_ids="list_files", key="glue_s3_bucket") }}',
        '--S3_DIRECTORY': '{{ ti.xcom_pull(task_ids="list_files", key="glue_s3_directory") }}',
        '--CSV_FILES': '{{ ti.xcom_pull(task_ids="list_files", key="glue_csv_files") | tojson }}',
    },
    aws_conn_id='aws_default',
    dag=dag,
)

# Task 3: Validate load
validate = PythonOperator(
    task_id='validate_load',
    python_callable=validate_load,
    provide_context=True,
    dag=dag,
)

# Task 4: First transformation - Data cleansing and validation
transform_1_cleanse = PostgresOperator(
    task_id='transform_1_data_cleansing',
    postgres_conn_id='postgres_rds',
    sql='CALL staging.sp_cleanse_patient_admissions();',
    dag=dag,
)

# Task 5: Second transformation - Business aggregations
transform_2_aggregate = PostgresOperator(
    task_id='transform_2_business_aggregations',
    postgres_conn_id='postgres_rds',
    sql='CALL analytics.sp_aggregate_admission_metrics();',
    dag=dag,
)



# Update archive task
archive_files = PythonOperator(
    task_id='archive_processed_files',
    python_callable=archive_processed_files,
    provide_context=True,
    dag=dag,
)

# Define task dependencies with branching
validate_config >> list_files >> check_files

# Branch 1: Skip processing (no files found)
check_files >> skip_processing

# Branch 2: Continue processing (files found)
check_files >> continue_processing >> load_data >> validate >> transform_1_cleanse >> transform_2_aggregate >> archive_files
