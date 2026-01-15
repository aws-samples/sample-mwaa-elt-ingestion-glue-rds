#!/bin/bash

# Script to retrieve database password from Secrets Manager

set -e

echo "Retrieving database credentials..."
echo ""

# Get secret ARN from stack outputs
SECRET_ARN=$(aws cloudformation describe-stacks \
  --stack-name MWAAStack \
  --query 'Stacks[0].Outputs[?OutputKey==`DatabaseSecretArn`].OutputValue' \
  --output text)

if [ -z "$SECRET_ARN" ]; then
    echo "✗ Could not find database secret. Is the stack deployed?"
    exit 1
fi

# Get database endpoint
DB_ENDPOINT=$(aws cloudformation describe-stacks \
  --stack-name MWAAStack \
  --query 'Stacks[0].Outputs[?OutputKey==`DatabaseEndpoint`].OutputValue' \
  --output text)

# Retrieve secret
SECRET=$(aws secretsmanager get-secret-value \
  --secret-id healthcare-db-credentials \
  --query SecretString \
  --output text)

USERNAME=$(echo $SECRET | jq -r .username)
PASSWORD=$(echo $SECRET | jq -r .password)

echo "Database Credentials:"
echo "===================="
echo "Endpoint: $DB_ENDPOINT"
echo "Database: healthcare_db"
echo "Username: $USERNAME"
echo "Password: $PASSWORD"
echo ""
echo "Connection String:"
echo "postgresql://${USERNAME}:${PASSWORD}@${DB_ENDPOINT}:5432/healthcare_db"
echo ""
echo "psql Command:"
echo "psql -h ${DB_ENDPOINT} -U ${USERNAME} -d healthcare_db"
echo ""
