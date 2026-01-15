"""
Lambda function to setup database schema and stored procedures.
This runs inside the VPC and can access the private RDS instance.
"""
import json
import os
import psycopg2
import boto3
from pathlib import Path

def load_sql_file(filename):
    """Load SQL file from sql directory"""
    sql_dir = Path(__file__).parent / 'sql'
    sql_file = sql_dir / filename
    
    if not sql_file.exists():
        raise FileNotFoundError(f"SQL file not found: {sql_file}")
    
    with open(sql_file, 'r', encoding='utf-8') as f:
        return f.read()

def get_db_credentials():
    """Get database credentials from Secrets Manager"""
    secret_name = os.environ['DB_SECRET_NAME']
    region = os.environ['AWS_REGION']
    
    client = boto3.client('secretsmanager', region_name=region)
    response = client.get_secret_value(SecretId=secret_name)
    secret = json.loads(response['SecretString'])
    
    return secret['username'], secret['password']

def execute_sql_file(cursor, sql_content):
    """Execute SQL statements from file content"""
    import re
    
    # Split by delimiter and remove comments
    statements = [
        re.sub(r'^\s*--.*$', '', stmt, flags=re.MULTILINE).strip()
        for stmt in sql_content.split('-- COMMAND_SEPARATOR')
        if stmt.strip()
    ]
    
    # Execute each statement
    for i, stmt in enumerate(statements, 1):
        if not stmt:
            continue
        print(f"Executing {i}/{len(statements)}: {stmt.replace(chr(10), ' ')[:80]}...")
        try:
            cursor.execute(stmt)
        except Exception as e:
            print(f"Error: {str(e)}\nStatement: {stmt[:300]}")
            raise
    
    print(f"✓ Executed {len(statements)} statements")

def verify_database(cursor):
    """Verify database setup"""
    results = {}
    
    # Check tables exist
    cursor.execute("""
        SELECT table_name 
        FROM information_schema.tables 
        WHERE table_schema = 'public' 
        AND table_type = 'BASE TABLE'
        ORDER BY table_name
    """)
    tables = [row[0] for row in cursor.fetchall()]
    results['tables'] = tables
    results['tables_count'] = len(tables)
    
    # Check admissions table structure
    cursor.execute("""
        SELECT column_name, data_type 
        FROM information_schema.columns 
        WHERE table_name = 'admissions'
        ORDER BY ordinal_position
    """)
    admissions_columns = [{'name': row[0], 'type': row[1]} for row in cursor.fetchall()]
    results['admissions_columns'] = admissions_columns
    results['admissions_columns_count'] = len(admissions_columns)
    
    # Check elt_metadata table structure
    cursor.execute("""
        SELECT column_name, data_type 
        FROM information_schema.columns 
        WHERE table_name = 'elt_metadata'
        ORDER BY ordinal_position
    """)
    elt_columns = [{'name': row[0], 'type': row[1]} for row in cursor.fetchall()]
    results['elt_metadata_columns'] = elt_columns
    results['elt_metadata_columns_count'] = len(elt_columns)
    
    # Check stored procedure exists
    cursor.execute("""
        SELECT routine_name 
        FROM information_schema.routines 
        WHERE routine_schema = 'public' 
        AND routine_type = 'FUNCTION'
        AND routine_name = 'process_admission_data'
    """)
    functions = [row[0] for row in cursor.fetchall()]
    results['stored_procedures'] = functions
    results['has_process_function'] = 'process_admission_data' in functions
    
    # Check indexes
    cursor.execute("""
        SELECT indexname 
        FROM pg_indexes 
        WHERE schemaname = 'public' 
        AND tablename IN ('admissions', 'elt_metadata')
        ORDER BY indexname
    """)
    indexes = [row[0] for row in cursor.fetchall()]
    results['indexes'] = indexes
    results['indexes_count'] = len(indexes)
    
    # Count records
    cursor.execute("SELECT COUNT(*) FROM admissions")
    results['admissions_record_count'] = cursor.fetchone()[0]
    
    cursor.execute("SELECT COUNT(*) FROM elt_metadata")
    results['elt_metadata_record_count'] = cursor.fetchone()[0]
    
    # Overall status
    results['status'] = 'SUCCESS' if (
        len(tables) >= 2 and
        'admissions' in tables and
        'elt_metadata' in tables and
        results['has_process_function']
    ) else 'INCOMPLETE'
    
    return results

def lambda_handler(event, context):
    """Lambda handler to setup or verify database"""
    action = event.get('action', 'setup')
    print(f"Action: {action}")
    
    db_host = os.environ['DB_HOST']
    db_name = os.environ['DB_NAME']
    username, password = get_db_credentials()
    
    try:
        # Connect to database
        print(f"Connecting to database: {db_host}/{db_name}")
        conn = psycopg2.connect(
            host=db_host,
            database=db_name,
            user=username,
            password=password,
            connect_timeout=10
        )
        conn.autocommit = True
        cursor = conn.cursor()
        
        if action == 'verify':
            # Verify database setup
            print("Verifying database setup...")
            results = verify_database(cursor)
            
            cursor.close()
            conn.close()
            
            return {
                'statusCode': 200 if results['status'] == 'SUCCESS' else 500,
                'body': json.dumps({
                    'message': f"Database verification {results['status'].lower()}",
                    'verification': results
                }, indent=2)
            }
        else:
            # Load and execute setup SQL
            print("Loading setup SQL from file...")
            setup_sql = load_sql_file('setup.sql')
            
            print("Setting up database...")
            execute_sql_file(cursor, setup_sql)
            
            # Verify setup
            results = verify_database(cursor)
            print(f"✓ Setup completed: {results['tables']}")
            
            cursor.close()
            conn.close()
            
            return {
                'statusCode': 200,
                'body': json.dumps({
                    'message': 'Database setup completed successfully',
                    'verification': results
                }, indent=2)
            }
        
    except Exception as e:
        print(f"✗ Error: {str(e)}")
        import traceback
        traceback.print_exc()
        return {
            'statusCode': 500,
            'body': json.dumps({
                'message': f'Database {action} failed',
                'error': str(e)
            })
        }
