#!/bin/bash

# Deployment script for MWAA Healthcare Pipeline Infrastructure
# This script deploys the CDK stack and performs post-deployment setup

set -e

echo "=========================================="
echo "MWAA Healthcare Pipeline Deployment"
echo "=========================================="

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check prerequisites
echo ""
echo "Checking prerequisites..."

# Check AWS CLI
if ! command -v aws &> /dev/null; then
    echo -e "${RED}✗ AWS CLI not found${NC}"
    echo "Install: https://aws.amazon.com/cli/"
    exit 1
fi
echo -e "${GREEN}✓ AWS CLI found${NC}"

# Check Node.js
if ! command -v node &> /dev/null; then
    echo -e "${RED}✗ Node.js not found${NC}"
    exit 1
fi
echo -e "${GREEN}✓ Node.js found ($(node --version))${NC}"

# Check AWS credentials
if ! aws sts get-caller-identity &> /dev/null; then
    echo -e "${RED}✗ AWS credentials not configured${NC}"
    echo "Run: aws configure"
    exit 1
fi
echo -e "${GREEN}✓ AWS credentials configured${NC}"

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REGION=$(aws configure get region || echo "eu-west-1")
echo "  Account: $ACCOUNT_ID"
echo "  Region: $REGION"

# Install dependencies
echo ""
echo "Installing dependencies..."
npm install
echo -e "${GREEN}✓ Dependencies installed${NC}"

# Bootstrap CDK (if needed)
echo ""
echo "Checking CDK bootstrap..."
if ! aws cloudformation describe-stacks --stack-name CDKToolkit &> /dev/null; then
    echo -e "${YELLOW}⚠ CDK not bootstrapped, bootstrapping now...${NC}"
    npx cdk bootstrap aws://${ACCOUNT_ID}/${REGION}
    echo -e "${GREEN}✓ CDK bootstrapped${NC}"
else
    echo -e "${GREEN}✓ CDK already bootstrapped${NC}"
fi

# Show diff
echo ""
echo "Reviewing changes..."
npx cdk diff || true

# Deploy stack
echo ""
echo "Deploying infrastructure..."
echo -e "${YELLOW}⏳ This will take approximately 20-30 minutes...${NC}"
npx cdk deploy --require-approval never

# Get stack outputs
echo ""
echo "=========================================="
echo "Deployment Complete!"
echo "=========================================="
echo ""
echo "Stack Outputs:"
aws cloudformation describe-stacks \
  --stack-name MWAAStack \
  --query 'Stacks[0].Outputs[*].[OutputKey,OutputValue]' \
  --output table

# Save outputs to file
aws cloudformation describe-stacks \
  --stack-name MWAAStack \
  --query 'Stacks[0].Outputs' \
  --output json > stack-outputs.json

echo ""
echo -e "${GREEN}✓ Stack outputs saved to stack-outputs.json${NC}"

# Extract key values
DAGS_BUCKET=$(aws cloudformation describe-stacks \
  --stack-name MWAAStack \
  --query 'Stacks[0].Outputs[?OutputKey==`DagsBucketName`].OutputValue' \
  --output text)

DATA_BUCKET=$(aws cloudformation describe-stacks \
  --stack-name MWAAStack \
  --query 'Stacks[0].Outputs[?OutputKey==`DataBucketName`].OutputValue' \
  --output text)

DB_ENDPOINT=$(aws cloudformation describe-stacks \
  --stack-name MWAAStack \
  --query 'Stacks[0].Outputs[?OutputKey==`DatabaseEndpoint`].OutputValue' \
  --output text)

MWAA_URL=$(aws cloudformation describe-stacks \
  --stack-name MWAAStack \
  --query 'Stacks[0].Outputs[?OutputKey==`MWAAWebserverUrl`].OutputValue' \
  --output text)

# Next steps
echo ""
echo "=========================================="
echo "Next Steps"
echo "=========================================="
echo ""
echo "1. Wait for MWAA environment to be ready (check AWS Console)"
echo ""
echo "2. Upload DAG files:"
echo "   aws s3 cp ../../airflow_dags/s3_to_postgres_elt_dag.py s3://${DAGS_BUCKET}/dags/"
echo "   aws s3 cp ../../airflow_dags/config.py s3://${DAGS_BUCKET}/dags/"
echo ""
echo "3. Setup database schema:"
echo "   ./setup-database.sh"
echo ""
echo "4. Configure Airflow connections:"
echo "   Open: ${MWAA_URL}"
echo "   Run: ./configure-airflow.sh"
echo ""
echo "5. Test the pipeline:"
echo "   aws s3 cp ../../airflow_dags/sample_data/admissions_2024-12-01_10-00.csv s3://${DATA_BUCKET}/admissions/"
echo ""
echo "=========================================="
echo ""
