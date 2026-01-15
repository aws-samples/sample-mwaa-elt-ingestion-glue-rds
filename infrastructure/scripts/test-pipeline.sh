#!/bin/bash

# Script to test the complete pipeline end-to-end

set -e

echo "=========================================="
echo "Testing MWAA Healthcare Pipeline"
echo "=========================================="

# Get data bucket name
DATA_BUCKET=$(aws cloudformation describe-stacks \
  --stack-name MWAAStack \
  --query 'Stacks[0].Outputs[?OutputKey==`DataBucketName`].OutputValue' \
  --output text)

if [ -z "$DATA_BUCKET" ]; then
    echo "✗ Could not find data bucket. Is the stack deployed?"
    exit 1
fi

echo "Data Bucket: $DATA_BUCKET"
echo ""

# Upload test file
echo "Step 1: Uploading test file..."
aws s3 cp ../../airflow_dags/sample_data/admissions_2024-12-01_10-00.csv \
  s3://${DATA_BUCKET}/admissions/

echo "✓ Test file uploaded"
echo ""

# Wait a moment
echo "Step 2: Waiting for Lambda to trigger..."
sleep 5

# Check Lambda logs
echo ""
echo "Step 3: Checking Lambda logs..."
aws logs tail /aws/lambda/trigger-airflow-on-s3-upload --since 2m

echo ""
echo "=========================================="
echo "Test Complete!"
echo "=========================================="
echo ""
echo "Next steps:"
echo "1. Check MWAA UI for DAG run"
echo "2. Monitor task logs in Airflow"
echo "3. Verify data in database"
echo ""
echo "MWAA URL:"
aws cloudformation describe-stacks \
  --stack-name MWAAStack \
  --query 'Stacks[0].Outputs[?OutputKey==`MWAAWebserverUrl`].OutputValue' \
  --output text
echo ""
