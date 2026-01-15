#!/bin/bash

# Script to upload DAG files to MWAA S3 bucket

set -e

echo "=========================================="
echo "Uploading DAG Files to MWAA"
echo "=========================================="

# Get DAGs bucket name from stack outputs
DAGS_BUCKET=$(aws cloudformation describe-stacks \
  --stack-name MWAAStack \
  --query 'Stacks[0].Outputs[?OutputKey==`DagsBucketName`].OutputValue' \
  --output text)

if [ -z "$DAGS_BUCKET" ]; then
    echo "✗ Could not find DAGs bucket. Is the stack deployed?"
    exit 1
fi

echo "DAGs Bucket: $DAGS_BUCKET"
echo ""

# Upload DAG files
echo "Uploading DAG files..."

aws s3 cp ../../airflow_dags/s3_to_postgres_elt_dag.py s3://${DAGS_BUCKET}/dags/
echo "✓ Uploaded s3_to_postgres_elt_dag.py"

aws s3 cp ../../airflow_dags/config.py s3://${DAGS_BUCKET}/dags/
echo "✓ Uploaded config.py"

echo ""
echo "Listing files in DAGs bucket:"
aws s3 ls s3://${DAGS_BUCKET}/dags/

echo ""
echo "=========================================="
echo "DAG Upload Complete!"
echo "=========================================="
echo ""
echo "Wait 2-3 minutes for MWAA to detect the new DAGs."
echo "Then check the Airflow UI to see the DAG."
echo ""
