"""
AWS Glue Job: S3 to PostgreSQL ETL
Reads CSV files from S3 and loads them into PostgreSQL RDS
"""
import sys
import boto3
import json
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import DataFrame
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Get job parameters
args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'S3_BUCKET',
    'S3_DIRECTORY',
    'CSV_FILES',
    'DATABASE_SECRET_NAME',
    'DATABASE_HOST',
    'DATABASE_NAME'
])

# Initialize Glue context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Get database credentials from Secrets Manager
secrets_client = boto3.client('secretsmanager')
secret_response = secrets_client.get_secret_value(SecretId=args['DATABASE_SECRET_NAME'])
secret_data = json.loads(secret_response['SecretString'])

# Database connection properties
db_properties = {
    "user": secret_data['username'],
    "password": secret_data['password'],
    "driver": "org.postgresql.Driver"
}

jdbc_url = f"jdbc:postgresql://{args['DATABASE_HOST']}:5432/{args['DATABASE_NAME']}"

# Parse CSV files list from JSON string
csv_files = json.loads(args['CSV_FILES'])
print(f"Processing {len(csv_files)} CSV files from s3://{args['S3_BUCKET']}/{args['S3_DIRECTORY']}")

# Handle case where no files are provided
if len(csv_files) == 0:
    print("No CSV files to process - job completing successfully")
    job.commit()
    sys.exit(0)

try:
    # Read multiple CSV files from S3
    file_paths = [f"s3://{args['S3_BUCKET']}/{file_key}" for file_key in csv_files]
    
    print("Reading CSV files:")
    for i, path in enumerate(file_paths, 1):
        print(f"  {i}. {path}")
    
    # Read all CSV files at once
    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(file_paths)
    
    total_records = df.count()
    print(f"Read {total_records} total records from {len(csv_files)} CSV files")
    
    # Data type conversions and transformations
    df_transformed = df \
        .withColumn("admission_date", to_timestamp(col("admission_date"), "yyyy-MM-dd HH:mm:ss")) \
        .withColumn("discharge_date", to_timestamp(col("discharge_date"), "yyyy-MM-dd HH:mm:ss")) \
        .withColumn("total_charges", col("total_charges").cast("decimal(10,2)")) \
        .withColumn("age", col("age").cast("integer")) \
        .withColumn("length_of_stay_days", col("length_of_stay_days").cast("integer")) \
        .withColumn("readmission_30_days", 
                   when(lower(col("readmission_30_days")).isin("true", "1", "yes"), True)
                   .otherwise(False)) \
        .withColumn("created_at", current_timestamp())
    
    print("Data transformations completed")
    
    # Create staging table with timestamp to avoid conflicts
    import time
    staging_table = f"admissions_staging_{int(time.time())}"
    
    print(f"Loading data to staging table: {staging_table}")
    
    # Write all data to staging table first
    df_transformed.write \
        .mode("overwrite") \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", staging_table) \
        .option("user", db_properties["user"]) \
        .option("password", db_properties["password"]) \
        .option("driver", db_properties["driver"]) \
        .save()
    
    record_count = df_transformed.count()
    print(f"Loaded {record_count} records to staging table")
    
    print("Executing upsert operation...")
    
    try:
        # Use Spark's JVM to create a direct JDBC connection
        print("Creating JDBC connection using Spark's JVM...")
        
        # Get the JVM from Spark context
        jvm = spark.sparkContext._jvm
        
        # Create JDBC connection using Java DriverManager
        connection = jvm.java.sql.DriverManager.getConnection(
            jdbc_url,
            db_properties["user"],
            db_properties["password"]
        )
        
        # Create statement for executing SQL
        statement = connection.createStatement()
        
        # Step 1: Delete existing records that match staging data
        print("Step 1: Removing existing records that will be updated...")
        delete_sql = "DELETE FROM admissions WHERE admission_id IN (SELECT admission_id FROM " + staging_table + ")"
        delete_stmt = connection.prepareStatement(delete_sql)
        deleted_count = delete_stmt.executeUpdate()
        delete_stmt.close()
        print(f"Deleted {deleted_count} existing records")
        
        # Step 2: Insert all records from staging table
        print("Step 2: Inserting records from staging table...")
        insert_sql = "INSERT INTO admissions SELECT * FROM " + staging_table
        insert_stmt = connection.prepareStatement(insert_sql)
        inserted_count = insert_stmt.executeUpdate()
        insert_stmt.close()
        print(f"Inserted {inserted_count} records")
        
        # Step 3: Clean up staging table
        print("Step 3: Cleaning up staging table...")
        drop_sql = "DROP TABLE " + staging_table
        drop_stmt = connection.prepareStatement(drop_sql)
        drop_stmt.executeUpdate()
        drop_stmt.close()
        
        # Close connections
        statement.close()
        connection.close()
        
        print(f"Successfully upserted {record_count} records ({deleted_count} updated, {inserted_count - deleted_count} new)")
        
    except Exception as e:
        print(f"Error during upsert operation: {str(e)}")
        # Try to clean up staging table in case of error
        try:
            print("Attempting to clean up staging table after error...")
            jvm = spark.sparkContext._jvm
            cleanup_conn = jvm.java.sql.DriverManager.getConnection(
                jdbc_url,
                db_properties["user"],
                db_properties["password"]
            )
            cleanup_stmt = cleanup_conn.createStatement()
            cleanup_stmt.executeUpdate(f"DROP TABLE IF EXISTS {staging_table}")
            cleanup_stmt.close()
            cleanup_conn.close()
            print("Staging table cleaned up successfully")
        except Exception as cleanup_error:
            print(f"Could not clean up staging table: {str(cleanup_error)}")
        raise e
    
except Exception as e:
    print(f"Error processing file: {str(e)}")
    raise e

job.commit()