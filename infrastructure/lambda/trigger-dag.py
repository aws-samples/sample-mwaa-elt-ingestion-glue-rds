"""
Lambda function to trigger MWAA DAG via CLI token
Triggered by S3 events when CSV files are uploaded
"""
import json
import urllib.parse
import os
import boto3
import http.client
import base64
import ast

def lambda_handler(event, context):
    """Lambda handler triggered by S3 events"""
    print(f"Received event: {json.dumps(event)}")
    
    mwaa_env_name = os.environ['MWAA_ENVIRONMENT_NAME']
    dag_id = os.environ['AIRFLOW_DAG_ID']
    
    # Initialize MWAA client
    mwaa_client = boto3.client('mwaa', region_name=os.environ['AWS_REGION'])
    
    results = []
    
    for record in event.get('Records', []):
        s3_info = record.get('s3', {})
        s3_bucket = s3_info.get('bucket', {}).get('name')
        s3_key = urllib.parse.unquote_plus(s3_info.get('object', {}).get('key'))
        
        print(f"Processing: s3://{s3_bucket}/{s3_key}")
        
        # Skip non-CSV files and archived files
        if not s3_key.endswith('.csv') or '/archive/' in s3_key:
            print(f"Skipping file: {s3_key}")
            continue
        
        try:
            # Get CLI token
            cli_token_response = mwaa_client.create_cli_token(Name=mwaa_env_name)
            
            # Extract directory from the uploaded file
            s3_directory = '/'.join(s3_key.split('/')[:-1]) + '/' if '/' in s3_key else ''
            
            # Build DAG trigger command with directory configuration
            dag_conf = json.dumps({
                's3_bucket': s3_bucket,
                's3_directory': s3_directory,
                'triggered_by_file': s3_key
            })
            
            # MWAA CLI command to trigger DAG with configuration
            # Use double quotes for JSON and escape inner quotes
            dag_conf_escaped = dag_conf.replace('"', '\\"')
            cli_command = f'dags trigger {dag_id} --conf "{dag_conf_escaped}"'
            
            # Connect to MWAA CLI endpoint
            conn = http.client.HTTPSConnection(cli_token_response['WebServerHostname'])
            
            headers = {
                'Authorization': f"Bearer {cli_token_response['CliToken']}",
                'Content-Type': 'text/plain'
            }
            
            # Execute CLI command
            conn.request("POST", "/aws_mwaa/cli", cli_command, headers)
            response = conn.getresponse()
            data = response.read()
            
            # Parse response
            dict_str = data.decode("UTF-8")
            response_data = ast.literal_eval(dict_str)
            stdout = base64.b64decode(response_data['stdout']).decode('utf-8')
            stderr = base64.b64decode(response_data.get('stderr', '')).decode('utf-8') if response_data.get('stderr') else ''
            
            print(f"CLI Response stdout: {stdout}")
            if stderr:
                print(f"CLI Response stderr: {stderr}")
            
            # Check if trigger was successful
            # Success indicators: "Created", "triggered", or successful auth without errors
            success_indicators = ['Created', 'triggered', 'Loaded API auth backend']
            has_success = any(indicator in stdout for indicator in success_indicators)
            has_error = 'Error' in stdout or 'Failed' in stdout or 'Exception' in stdout
            
            if has_success and not has_error:
                print(f"✓ DAG triggered successfully for {s3_key}")
                results.append({
                    'file': s3_key,
                    'status': 'success',
                    'output': stdout
                })
            else:
                print(f"✗ DAG trigger may have failed: {stdout}")
                results.append({
                    'file': s3_key,
                    'status': 'warning',
                    'output': stdout,
                    'error': stderr
                })
            
            conn.close()
            
        except Exception as e:
            print(f"Error triggering DAG: {str(e)}")
            results.append({
                'file': s3_key,
                'status': 'error',
                'error': str(e)
            })
    
    success_count = sum(1 for r in results if r['status'] == 'success')
    error_count = sum(1 for r in results if r['status'] == 'error')
    
    return {
        'statusCode': 200 if error_count == 0 else 207,
        'body': json.dumps({
            'message': f'Processed {len(results)} files: {success_count} success, {error_count} errors',
            'results': results
        })
    }
